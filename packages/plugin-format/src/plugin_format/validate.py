"""Validate a plugin bundle directory against the Claude Code plugin shape.

``validate_bundle(path)`` is the entry point task B2 calls before versioning and
storing a bundle. It returns a ValidationResult with actionable, path-qualified
errors instead of raising, so the caller can surface every problem at once.
"""

import enum
import json
import re
from collections.abc import Callable, Mapping
from importlib.resources import files
from pathlib import Path
from typing import Any, NamedTuple, Protocol
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

import yaml
from pydantic import BaseModel, TypeAdapter, ValidationError

from . import connector_lock
from .approval_policy import (
    PLATFORM_PUBLISH_TOOL_NAME,
    _stdio_server_names,
    _wrap_mcp_payload,
    connector_tool_prefix,
    declared_mcp_server_names,
    declared_stdio_server_names,
    effective_tool_prefix,
    grantable_routes,
)
from .connector_lock import (
    CONNECTOR_LOCK_FILE,
    ConnectorLockFile,
    resolve_context,
    source_digest_of,
    validate_connector_lock,
)
from .connectors import (
    CHANNEL_READ_SERVER_NAME,
    CONNECTORS_FILE,
    ConnectorsFile,
    validate_connectors,
)
from .connectors import _is_valid_name as _is_valid_connector_name
from .deploy_targets import DeployTargetsFile, validate_deploy_targets
from .gate_summary import check_gate_summary_template
from .manifest import resolve_manifest
from .models import (
    _TRIGGER_TYPES,
    ApprovalPolicy,
    HookMatcherConfig,
    McpConfig,
    McpServer,
    PluginManifest,
    SkillFrontmatter,
    ToolPolicy,
    TriggerDeclaration,
)
from .reserved_env import SECRET_NAME_RE, is_reserved_boot_env_name
from .skills import (
    PROFILE_AGENT_SKILLS_STRICT,
    PROFILE_CLAUDE_PLUGIN,
    PROFILES,
    SKILL_NAME_RE,
    SPEC_FIELDS,
    allowed_tools_style,
    parse_allowed_tools,
    unserializable_entries,
)
from .tool_policy import (
    TOOL_POLICY_ENFORCEMENT,
    check_policy_patterns,
    literal_server_segment,
    policy_patterns,
)
from .yaml_loader import DuplicateKeyError, safe_load_unique

# The hooks field is a mapping of event name -> list of matcher entries. Reused
# to validate both the inline object and a declared hooks file.
_HOOKS_ADAPTER = TypeAdapter(dict[str, list[HookMatcherConfig]])
_TRIGGERS_ADAPTER = TypeAdapter(list[TriggerDeclaration])
_WAKE_HOOK_NAME = re.compile(r"[a-z0-9][a-z0-9._-]{0,62}")

# The two existing platform exemptions are separate from the reserved names.
# The reserved channel read server remains subject to toolPolicy when granted.
_TOOL_POLICY_EXEMPT_PLATFORM_SERVERS = frozenset({"curie", "curie-state"})

# Claude Code plugin names are kebab-case: lowercase alphanumerics and hyphens.
_NAME_RE = re.compile(r"^[a-z0-9]+(-[a-z0-9]+)*$")
_TZDATA_ZONES = frozenset(
    files("tzdata").joinpath("zones").read_text(encoding="utf-8").splitlines()
)


class ValidationIssue(BaseModel):
    code: str
    message: str
    location: str


class ValidationResult(BaseModel):
    valid: bool
    errors: list[ValidationIssue] = []
    warnings: list[ValidationIssue] = []


class _UnsetType(enum.Enum):
    UNSET = enum.auto()


_UNSET = _UnsetType.UNSET


class _ConnectorsLoad(NamedTuple):
    """Result of reading and validating ``connectors.yaml`` once per bundle check."""

    present: bool
    parsed: ConnectorsFile | None
    errors: list[tuple[str, str]]


def _load_connectors(root: Path) -> _ConnectorsLoad:
    path = root / CONNECTORS_FILE
    if not path.is_file():
        return _ConnectorsLoad(present=False, parsed=None, errors=[])
    try:
        data = safe_load_unique(path.read_text(encoding="utf-8"))
    except DuplicateKeyError as exc:
        return _ConnectorsLoad(
            present=True,
            parsed=None,
            errors=[
                (
                    "connectors.duplicate_connector",
                    f"{CONNECTORS_FILE}: duplicate connector key {exc.key!r}",
                )
            ],
        )
    except (OSError, yaml.YAMLError) as exc:
        return _ConnectorsLoad(
            present=True,
            parsed=None,
            errors=[("connectors.unreadable", f"{CONNECTORS_FILE}: {exc}")],
        )
    parsed, errors = validate_connectors(data)
    return _ConnectorsLoad(present=True, parsed=parsed, errors=errors)


def _connector_server_names_from_load(load: _ConnectorsLoad) -> set[str] | None:
    if not load.present:
        return set()
    if load.parsed is None or load.errors:
        return None
    return set(load.parsed.connectors)


class _Collector:
    def __init__(self) -> None:
        self.errors: list[ValidationIssue] = []
        self.warnings: list[ValidationIssue] = []

    def error(self, code: str, message: str, location: str) -> None:
        self.errors.append(ValidationIssue(code=code, message=message, location=location))

    def warn(self, code: str, message: str, location: str) -> None:
        self.warnings.append(ValidationIssue(code=code, message=message, location=location))

    def result(self) -> ValidationResult:
        return ValidationResult(valid=not self.errors, errors=self.errors, warnings=self.warnings)


def validate_bundle(
    path: str | Path,
    *,
    enforces_tool_policy: str | None = None,
    profile: str = PROFILE_CLAUDE_PLUGIN,
) -> ValidationResult:
    """Validate the plugin bundle at ``path`` and return a ValidationResult.

    ``enforces_tool_policy`` is the CALLER's statement of which vanilla MCP
    tool-policy contract it enforces at runtime. It is the enforcement handshake,
    and it is the point of the ``toolPolicy`` extension: a bundle that declares a
    ``toolPolicy`` is REJECTED (``tool_policy.unenforced``) unless the caller
    passes ``tool_policy.TOOL_POLICY_ENFORCEMENT``, which it may only do once it
    actually applies the policy.

    Without that rule the field would be worse than absent. It is tempting to
    argue that a non-enforcing runtime "cannot obtain a parsed policy" because
    ``load_tool_policy`` raises -- but nothing forces a consumer to call that
    function. ``apps/api``'s bundle intake and the runner's plugin loader both
    call ``validate_bundle(root)`` and neither reads ``toolPolicy`` at all, so
    without this check both would accept a policy-bearing bundle and apply
    nothing: a bundle that looks fenced and runs unfenced. With it, both REFUSE
    such a bundle until the runtime lane exists to pass the id.

    The keyword-only ``None`` default keeps every existing call site
    source-compatible, and a bundle that declares no ``toolPolicy`` is entirely
    unaffected -- it yields the same ``valid``/``errors``/``warnings`` as before.

    Profiles (ADR-0135)
    -------------------
    ``profile`` selects which conformance contract the skill checks report
    against. One rule set, two verdicts:

    - ``"claude-plugin"`` (the DEFAULT, and the ingestion contract) keeps today's
      leniency exactly. Every Agent Skills divergence is a
      ``skill.spec_nonconformant.*`` WARNING, so no bundle that deploys today
      stops deploying. Runner boot and deploy ingestion pass no ``profile`` and
      stay on this permanently.
    - ``"agent-skills-strict"`` is a PUBLISHABILITY gate: the same findings are
      errors, because a bundle the reference validator rejects must not clear it.
      It is never the ingestion default anywhere.

    An unrecognized ``profile`` raises ``ValueError`` naming both valid ids. That
    is a deliberate exception to this function's otherwise absolute "returns
    errors instead of raising" contract: a typo'd ``"agent-skills-strct"``
    silently falling back to the lenient profile would report a bundle as
    publishable that was never strictly checked -- a false PASS on a gate, the
    same "a typo becomes permission widening" shape ``ToolPolicy`` refuses. It is
    a CALLER error rather than a bundle error, and neither production caller
    passes a profile, so neither can trigger it.
    """

    if profile not in PROFILES:
        raise ValueError(
            f"unknown validation profile {profile!r}: expected "
            f"{PROFILE_CLAUDE_PLUGIN!r} (the ingestion default, which reports every "
            f"specification divergence as a warning) or {PROFILE_AGENT_SKILLS_STRICT!r} "
            "(the publishability gate, which reports them as errors)"
        )

    root = Path(path)
    c = _Collector()

    if not root.is_dir():
        c.error("bundle.missing", f"bundle path is not a directory: {root}", str(root))
        return c.result()

    manifest = _validate_manifest(root, c)
    if manifest is not None:
        _validate_skills(root, c, profile)
        mcp_server_map = _validate_mcp(root, manifest, c)
        mcp_servers = None if mcp_server_map is None else set(mcp_server_map)
        _validate_hooks(root, manifest, c)
        _validate_triggers(manifest, c)
        # Parse connectors.yaml once and thread the result through the
        # cross-checks and sub-validators below so every check sees the same
        # snapshot (#453) without re-reading or re-parsing the file.
        connectors_load = _load_connectors(root)
        connector_servers = _connector_server_names_from_load(connectors_load)
        _validate_approval_policy(manifest, mcp_servers, connector_servers, c)
        _validate_tool_policy(manifest, mcp_servers, connector_servers, enforces_tool_policy, c)
        _validate_secrets(manifest, c)
        _validate_scripts(root, c)
        _validate_connectors(root, c, connectors_load=connectors_load, mcp_servers=mcp_server_map)
        _validate_connector_lock(root, c, connectors_load=connectors_load)
        _validate_deploy_targets(root, c, connectors_load=connectors_load)

    return c.result()


DEPLOY_FILE = "deploy.yaml"


def _validate_deploy_targets(
    root: Path,
    c: _Collector,
    *,
    connectors_load: _ConnectorsLoad | None = None,
) -> None:
    """Validate ``deploy.yaml`` if present (ADR-0089).

    Optional: a bundle that passes routing as flags simply omits it. When
    present it must parse, because every error it can raise is one that would
    otherwise deploy SUCCESSFULLY to the wrong place -- a mistyped agent mints a
    new agent, a mistyped channel binds a channel nobody watches, and neither
    reports anything.
    """

    path = root / DEPLOY_FILE
    if not path.is_file():
        return
    try:
        data = safe_load_unique(path.read_text(encoding="utf-8"))
    except DuplicateKeyError as exc:
        c.error(
            "deploy.duplicate_target",
            f"{DEPLOY_FILE}: duplicate target key {exc.key!r}",
            DEPLOY_FILE,
        )
        return
    except (OSError, yaml.YAMLError) as exc:
        c.error("deploy.unreadable", f"{DEPLOY_FILE}: {exc}", DEPLOY_FILE)
        return
    parsed, errors = validate_deploy_targets(data)
    for code, message in errors:
        c.error(code, message, DEPLOY_FILE)
    # `parsed` is None whenever any target error was reported. When the file
    # still has the right shape, re-read the model so the cross-check below is
    # reported in the same pass instead of after the author fixes the rest.
    if parsed is None and not {code for code, _ in errors} & _DEPLOY_SHAPE_ERRORS:
        parsed = DeployTargetsFile.model_validate(data)
    if parsed is not None:
        _reject_unknown_target_connectors(root, parsed, c, connectors_load=connectors_load)


# The deploy.yaml codes after which no model exists to cross-check.
_DEPLOY_SHAPE_ERRORS = frozenset({"deploy.not_object", "deploy.invalid"})


def _reject_unknown_target_connectors(
    root: Path,
    targets: DeployTargetsFile,
    c: _Collector,
    *,
    connectors_load: _ConnectorsLoad | None = None,
) -> None:
    """Refuse a target connector allowlist entry the bundle does not declare.

    Here rather than in ``validate_deploy_targets`` because it needs both files.
    An absent ``connectors.yaml`` declares nothing. A present one that did not
    validate is skipped: ``_validate_connectors`` has reported it, and calling
    every entry unknown would point the author at the wrong file.
    """

    if connectors_load is None:
        if (root / CONNECTORS_FILE).is_file():
            declared_file = _read_connectors(root)
            if declared_file is None:
                return
            declared = set(declared_file.connectors)
        else:
            declared = set()
    elif connectors_load.present:
        if connectors_load.parsed is None or connectors_load.errors:
            return
        declared = set(connectors_load.parsed.connectors)
    else:
        declared = set()
    for name, target in targets.targets.items():
        for connector in dict.fromkeys(target.connectors or ()):
            # A malformed name already has `deploy.bad_connector_name`.
            if connector not in declared and _is_valid_connector_name(connector):
                c.error(
                    "deploy.unknown_connector",
                    f"targets.{name}: connectors lists `{connector}`, which "
                    f"{CONNECTORS_FILE} does not declare",
                    DEPLOY_FILE,
                )


def _validate_connectors(
    root: Path,
    c: _Collector,
    *,
    connectors_load: _ConnectorsLoad | None = None,
    mcp_servers: Mapping[str, McpServer] | None | _UnsetType = _UNSET,
) -> None:
    """Validate ``connectors.yaml`` if present (ADR-0086).

    Optional: a bundle with no hosted connectors simply omits it. When present
    it must parse, because every error it can raise would otherwise surface as
    an opaque Kubernetes apply failure long after the author stopped looking.
    """

    load = _load_connectors(root) if connectors_load is None else connectors_load
    if not load.present:
        return
    for code, message in load.errors:
        c.error(code, message, CONNECTORS_FILE)
    if load.parsed is not None:
        _reject_connector_name_collisions(root, load.parsed, c, mcp_servers=mcp_servers)
        _check_route_callers(root, load.parsed, c, mcp_servers=mcp_servers)


def _read_connectors(root: Path) -> ConnectorsFile | None:
    """The bundle's parsed ``connectors.yaml``, or None when it is absent or bad.

    ``_validate_connectors`` has already reported whatever made it bad, so the
    lock arm stays silent about a declaration it cannot trust rather than
    reporting a second, confusing error about the same file.
    """

    path = root / CONNECTORS_FILE
    if not path.is_file():
        return None
    try:
        data = yaml.safe_load(path.read_text(encoding="utf-8"))
    except (OSError, yaml.YAMLError):
        return None
    parsed, errors = validate_connectors(data)
    return None if errors else parsed


def _validate_connector_lock(
    root: Path,
    c: _Collector,
    *,
    connectors_load: _ConnectorsLoad | None = None,
) -> None:
    """Validate ``connectors.lock.yaml`` and the bundle's builds against it (ADR 0113).

    ``validate_bundle`` is the ONE gate a bundle passes through whatever entry
    point it arrives by -- the CLI upload, the console's create-agent modal, and
    the git push path all route through it -- so these rules live here and cover
    all three with one implementation.

    Delivery is deliberately NOT checked. ``curie local deploy`` legitimately
    uploads a bundle carrying a ``local-daemon`` lock; the registry-only rule
    belongs to the cluster deploy preflight, the only path that needs an
    artifact a Kubernetes node can pull.
    """

    lock: ConnectorLockFile | None = None
    path = root / CONNECTOR_LOCK_FILE
    if path.is_file():
        try:
            data = yaml.safe_load(path.read_text(encoding="utf-8"))
        except (OSError, yaml.YAMLError) as exc:
            c.error(
                "connectors.lock_unreadable",
                f"{CONNECTOR_LOCK_FILE}: {exc}",
                CONNECTOR_LOCK_FILE,
            )
            return
        lock, errors = validate_connector_lock(data)
        for code, message in errors:
            c.error(code, message, CONNECTOR_LOCK_FILE)
        if lock is None:
            return

    if connectors_load is None:
        declared = _read_connectors(root)
    else:
        declared = connectors_load.parsed if not connectors_load.errors else None
    if declared is None:
        return

    complete = True
    for name, spec in sorted(declared.connectors.items()):
        if spec.build is None:
            continue
        try:
            # Resolved, not merely joined: `source_digest_of` hashes whatever
            # tree this names, so a symlinked context would let a bundle pin
            # bytes it does not contain -- and the CLI (`resolve_context` in
            # cli/src/connector_build.rs) already refuses that before it builds.
            # Intake accepting what the builder refuses is the seam this closes.
            context = resolve_context(root, spec.build.context)
        except ValueError as exc:
            complete = False
            c.error(
                "connectors.build_context_escapes",
                f"connectors.{name}: {exc}",
                CONNECTORS_FILE,
            )
            continue
        if not context.is_dir():
            # Refused here rather than skipped: a bundle whose declared build
            # input is not in it can never be built, and letting it through
            # means the version is created, the deployment goes active, and the
            # failure surfaces at render time far from its cause.
            complete = False
            c.error(
                "connectors.build_context_missing",
                f"connectors.{name}: `build.context` is {spec.build.context!r}, which this "
                "bundle does not contain, so there is nothing to build or to hash. Add the "
                "build context to the bundle or correct the path.",
                CONNECTORS_FILE,
            )
            continue
        entry = lock.connectors.get(name) if lock is not None else None
        if entry is None:
            complete = False
            c.error(
                "connectors.lock_missing",
                f"connectors.{name}: declares `build:` but {CONNECTOR_LOCK_FILE} has no entry "
                "for it, so nothing pins what would be deployed. Run `curie build --plugin-dir "
                "<dir>` and commit the lock it writes.",
                CONNECTOR_LOCK_FILE,
            )
            continue
        # Pure hashing over the already-extracted tree: no docker, no registry,
        # no network, so the API stays a pure renderer under ADR-0087. Without
        # it a git push after a source or `platforms` edit activates the
        # PREVIOUS digest and the deployed connector silently stops matching the
        # reviewed source.
        if source_digest_of(context, spec.build) != entry.source_digest:
            complete = False
            c.error(
                "connectors.lock_stale",
                f"connectors.{name}: {CONNECTOR_LOCK_FILE} records a source digest that no "
                "longer matches this bundle's build input, so the recorded image was built "
                "from something else. Rebuild it with `curie build --plugin-dir <dir>`.",
                CONNECTOR_LOCK_FILE,
            )

    if declared.runner is not None and not _validate_runner_lock(root, declared, lock, c):
        complete = False

    if complete and lock is not None:
        # The last rule the model cannot express: an image that is not a digest
        # of its delivery's shape. `apply_lock` owns that refusal, so intake
        # asks it rather than carrying a second copy -- a hand-edited lock
        # reaches here exactly as a generated one does, and a version whose
        # connector can never render must not be stored.
        try:
            connector_lock.apply_lock(declared, lock, portable=False)
            connector_lock.resolve_runner_image(declared, lock, portable=False)
        except ValueError as exc:
            c.error("connectors.lock_invalid", f"{CONNECTOR_LOCK_FILE}: {exc}", CONNECTOR_LOCK_FILE)


def _validate_runner_lock(
    root: Path, declared: ConnectorsFile, lock: ConnectorLockFile | None, c: _Collector
) -> bool:
    """The runner layer's intake rules (ADR 0173); True when all of them pass.

    The same containment, presence and freshness rules a built connector gets,
    plus the base-as-argument rule on its Dockerfile.
    """

    runner = declared.runner
    assert runner is not None
    build = runner.build
    try:
        context = resolve_context(root, build.context)
    except ValueError as exc:
        c.error("connectors.build_context_escapes", f"runner: {exc}", CONNECTORS_FILE)
        return False
    if not context.is_dir():
        c.error(
            "connectors.build_context_missing",
            f"runner: `build.context` is {build.context!r}, which this bundle does not "
            "contain, so there is nothing to build or to hash. Add the runner build context "
            "to the bundle or correct the path.",
            CONNECTORS_FILE,
        )
        return False
    ok = True
    dockerfile = context / build.dockerfile
    try:
        text = dockerfile.read_text(encoding="utf-8") if dockerfile.is_file() else None
    except OSError:
        text = None
    refusal = (
        connector_lock.check_runner_dockerfile(text)
        if text is not None
        else f"the runner Dockerfile {build.dockerfile!r} is missing from the build context, "
        f"so nothing can declare `ARG {connector_lock.RUNNER_BASE_ARG}`"
    )
    if refusal is not None:
        ok = False
        c.error("connectors.runner_base_not_arg", f"runner: {refusal}", CONNECTORS_FILE)
    entry = lock.runner if lock is not None else None
    if entry is None:
        c.error(
            "connectors.lock_missing",
            f"runner: {CONNECTORS_FILE} declares a runner layer but {CONNECTOR_LOCK_FILE} "
            "has no runner entry for it, so nothing pins what would be deployed. Run "
            "`curie build --plugin-dir <dir>` and commit the lock it writes.",
            CONNECTOR_LOCK_FILE,
        )
        return False
    if source_digest_of(context, build) != entry.source_digest:
        c.error(
            "connectors.lock_stale",
            f"runner: {CONNECTOR_LOCK_FILE} records a runner source digest that no longer "
            "matches this bundle's runner build input, so the recorded image was built from "
            "something else. Rebuild it with `curie build --plugin-dir <dir>`.",
            CONNECTOR_LOCK_FILE,
        )
        return False
    return ok


def _reject_connector_name_collisions(
    root: Path,
    parsed: ConnectorsFile,
    c: _Collector,
    *,
    mcp_servers: Mapping[str, McpServer] | None | _UnsetType = _UNSET,
) -> None:
    """Reject a server name declared in BOTH ``connectors.yaml`` and MCP config.

    Curie injects the connector's entry into the agent's MCP configuration
    (ADR-0086) alongside whatever the bundle declares. When both name the same
    server, which one the agent ends up talking to is decided downstream, and
    the loser is overridden with no diagnostic -- so the author's committed
    ``.mcp.json`` entry could be silently ignored, or could silently win over
    the objects Curie actually created.

    Neither outcome should be discoverable only at turn time, and a precedence
    rule would just be a thing to remember. One name, one owner: say so here,
    where the fix is a one-line edit.
    """

    if mcp_servers is _UNSET:
        declared = declared_mcp_server_names(root)
    else:
        declared = None if mcp_servers is None else set(mcp_servers)
    if declared is None:
        # A declaration exists but is unreadable. `_validate_mcp` already errors
        # on that; cross-checking a partial set would add a confusing second
        # error about a name we cannot actually confirm.
        return
    for name in sorted(set(parsed.connectors) & declared):
        c.error(
            "connectors.duplicate_server",
            f"connectors.{name}: `{name}` is declared in both {CONNECTORS_FILE} and the "
            "bundle's MCP config. Curie derives this server's URL from the Service it "
            f"creates, so remove the `{name}` entry from the MCP config and let "
            f"{CONNECTORS_FILE} own it.",
            CONNECTORS_FILE,
        )


def _check_route_callers(
    root: Path,
    parsed: ConnectorsFile,
    c: _Collector,
    *,
    mcp_servers: Mapping[str, McpServer] | None | _UnsetType = _UNSET,
) -> None:
    """Each route caller is a stdio server this bundle declares (ADR 0240 decision 1).

    The runner hosts a caller itself and hands it the route token, which it can
    do only for a process it starts from the bundle's own declaration.
    """

    wanted = [
        (name, index, caller)
        for name, spec in sorted(parsed.connectors.items())
        for index, route in enumerate(spec.routes)
        for caller in route.callers
        if caller
    ]
    if not wanted:
        return
    if mcp_servers is _UNSET:
        declared = declared_mcp_server_names(root)
        stdio = declared_stdio_server_names(root)
    else:
        declared = None if mcp_servers is None else set(mcp_servers)
        stdio = _stdio_server_names(mcp_servers)
    if declared is None or stdio is None:
        # `_validate_mcp` already refuses an unreadable declaration.
        return
    for name, index, caller in wanted:
        if caller in stdio:
            continue
        code = (
            "connectors.route_caller_not_stdio"
            if caller in declared
            else "connectors.route_caller_undeclared"
        )
        detail = (
            "is not a stdio server, and only a stdio server the runner starts can "
            "receive a route token"
            if caller in declared
            else "is not a server the bundle's MCP config declares"
        )
        c.error(
            code,
            f"connectors.{name}.routes[{index}]: caller `{caller}` {detail}",
            CONNECTORS_FILE,
        )


def _validate_manifest(root: Path, c: _Collector) -> PluginManifest | None:
    manifest_path = resolve_manifest(root)
    if manifest_path is None:
        c.error(
            "manifest.missing",
            "no plugin manifest found at .claude-plugin/plugin.json or plugin.json",
            str(root),
        )
        return None

    rel = str(manifest_path.relative_to(root))
    try:
        data = json.loads(manifest_path.read_text(encoding="utf-8"))
    except json.JSONDecodeError as exc:
        c.error("manifest.invalid_json", f"manifest is not valid JSON: {exc}", rel)
        return None

    try:
        manifest = PluginManifest.model_validate(data)
    except ValidationError as exc:
        for issue in _explain(exc):
            c.error("manifest.invalid", issue, rel)
        return None

    if not _NAME_RE.match(manifest.name):
        c.error(
            "manifest.name_invalid",
            f"plugin name {manifest.name!r} must be kebab-case "
            "(lowercase letters, digits, hyphens)",
            rel,
        )
    return manifest


def _validate_skills(root: Path, c: _Collector, profile: str) -> None:
    skills_dir = root / "skills"
    if not skills_dir.is_dir():
        return

    skill_files = sorted(skills_dir.rglob("SKILL.md"))
    if not skill_files:
        c.warn("skills.empty", "skills/ exists but contains no SKILL.md files", "skills")
        return

    for skill_file in skill_files:
        rel = str(skill_file.relative_to(root))
        read = _read_frontmatter(skill_file, rel, c)
        if read is None:
            continue
        frontmatter, raw = read
        _check_tools_confusable(frontmatter, rel, c)
        try:
            SkillFrontmatter.model_validate(frontmatter)
        except ValidationError as exc:
            for issue in _explain(exc):
                c.error("skill.frontmatter_invalid", issue, rel)
        # Runs in BOTH profiles and always after the two checks above, so every
        # error code and ordering this file produced before the profiles existed
        # is unchanged; the conformance findings are strictly additive.
        _check_spec_conformance(frontmatter, raw, skill_file, rel, profile, c)


# Keys an author reaches for instead of the verbatim Claude Code ``allowed-tools``.
# ``tools`` is silently dropped by ``extra="allow"``; ``allowed_tools`` populates
# the field via ``populate_by_name`` but will not survive a round-trip through
# real Claude Code. Both are rejected, but only when ``allowed-tools`` is absent:
# an author who already has the right key is not confused, whatever else the
# frontmatter carries.
_CONFUSABLE_TOOLS_KEYS = ("tools", "allowed_tools", "allowedTools")


def _check_tools_confusable(frontmatter: dict[str, Any], rel: str, c: _Collector) -> None:
    if "allowed-tools" in frontmatter:
        return
    for key in _CONFUSABLE_TOOLS_KEYS:
        if key in frontmatter:
            c.error(
                "skill.tools_confusable",
                f"skill frontmatter key {key!r} is not the Claude Code key: use "
                "'allowed-tools'. As written the skill declares no tools.",
                rel,
            )
            return


# Every conformance finding shares this prefix, so a consumer can filter the
# whole tier with one startswith and no existing code is renamed or removed.
_SPEC_NONCONFORMANT = "skill.spec_nonconformant"

# The specification's bounds. Named rather than inlined so a finding's message
# and its test can quote the same number.
_MAX_SKILL_NAME = 64
_MAX_DESCRIPTION = 1024
_MAX_COMPATIBILITY = 500


class _ReportFn(Protocol):
    """Emits one conformance finding at the profile's severity.

    ``always_warning`` is the block-list carve-out: a finding the strict profile
    reports as a warning too, because the reference validator accepts the shape.
    """

    def __call__(self, suffix: str, message: str, *, always_warning: bool = False) -> None: ...


def _check_spec_conformance(
    frontmatter: dict[str, Any],
    raw: str,
    skill_file: Path,
    rel: str,
    profile: str,
    c: _Collector,
) -> None:
    """Report every Agent Skills divergence, as a warning or an error (ADR-0135).

    ONE rule set, two verdicts. Under ``claude-plugin`` each finding is a warning
    so the ingestion path keeps accepting everything it accepts today; under
    ``agent-skills-strict`` the same finding is an error, because that profile
    answers "would the reference validator publish this bundle".

    The one deliberate exception is the block list, which stays a WARNING in both
    profiles: ``skills-ref`` accepts it while the specification prose names the
    string canonical, so erroring on it would fail bundles the reference
    validator passes.

    These checks read the RAW frontmatter mapping rather than a validated
    ``SkillFrontmatter``, which is what lets the strict profile apply strict types
    to ``license``/``compatibility``/``metadata`` without adding fields to the
    lenient model (D2) -- but it also means every value here is unvalidated, so
    each check guards its own type before it reads.
    """

    strict = profile == PROFILE_AGENT_SKILLS_STRICT

    def report(suffix: str, message: str, *, always_warning: bool = False) -> None:
        code = f"{_SPEC_NONCONFORMANT}.{suffix}"
        if strict and not always_warning:
            c.error(code, message, rel)
        else:
            c.warn(code, message, rel)

    # An ALLOWLIST, not a denylist of the known Claude Code extras: a denylist
    # goes stale the next time Claude Code adds a field, and a publishability
    # gate that silently passes an unknown field is a false PASS.
    for key in frontmatter:
        if key not in SPEC_FIELDS:
            report(
                "unknown_field",
                f"frontmatter key {str(key)!r} is not one of the Agent Skills fields "
                f"{list(SPEC_FIELDS)}. Claude Code accepts it, but the specification's "
                "field set is closed, so a strictly conformant skill cannot carry it.",
            )

    name = frontmatter.get("name")
    if isinstance(name, str):
        if not 1 <= len(name) <= _MAX_SKILL_NAME:
            report(
                "name_length",
                f"skill name is {len(name)} characters; the specification allows "
                f"1-{_MAX_SKILL_NAME}.",
            )
        if not SKILL_NAME_RE.match(name):
            report(
                "name_charset",
                f"skill name {name!r} must be lowercase letters and digits separated by "
                "single hyphens.",
            )
        # The IMMEDIATE parent directory: the specification pairs a skill with its
        # own directory, and `rglob` accepts a skill at any depth.
        if name != skill_file.parent.name:
            report(
                "name_dir_mismatch",
                f"skill name {name!r} does not match its directory "
                f"{skill_file.parent.name!r}; the specification pairs a skill with the "
                "directory it lives in.",
            )

    # A missing or non-string `description` is already a
    # `skill.frontmatter_invalid` error from the model, so only the bounds are
    # this check's to report.
    description = frontmatter.get("description")
    if isinstance(description, str) and not 1 <= len(description) <= _MAX_DESCRIPTION:
        report(
            "description_length",
            f"skill description is {len(description)} characters; the specification "
            f"allows 1-{_MAX_DESCRIPTION}.",
        )

    if "license" in frontmatter and not isinstance(frontmatter["license"], str):
        report("license_type", "`license` must be a string (an SPDX identifier).")

    if "compatibility" in frontmatter:
        compatibility = frontmatter["compatibility"]
        if not isinstance(compatibility, str) or len(compatibility) > _MAX_COMPATIBILITY:
            report(
                "compatibility_length",
                f"`compatibility` must be a string of at most {_MAX_COMPATIBILITY} characters.",
            )

    if "metadata" in frontmatter:
        metadata = frontmatter["metadata"]
        if not isinstance(metadata, dict) or not all(
            isinstance(key, str) and isinstance(value, str) for key, value in metadata.items()
        ):
            report(
                "metadata_shape",
                "`metadata` must be a mapping of string keys to STRING values; the "
                "specification does not allow a number, a boolean or a nested object "
                "as a value.",
            )

    _check_spec_allowed_tools(frontmatter, raw, report)


def _check_spec_allowed_tools(
    frontmatter: dict[str, Any],
    raw: str,
    report: _ReportFn,
) -> None:
    """The ``allowed-tools`` half of the conformance checks (D3/D4)."""

    if "allowed-tools" not in frontmatter:
        return
    declared = frontmatter["allowed-tools"]
    style = allowed_tools_style(raw, declared)
    if style == "absent":
        # `allowed-tools: null` declares no tools exactly as an absent key does,
        # so there is no authored shape to report on.
        return

    if style == "block":
        # A warning in BOTH profiles: the reference validator accepts a block
        # list, so erroring here would fail a bundle skills-ref publishes.
        report(
            "allowed_tools_block_list",
            "`allowed-tools` is a YAML block list. The Agent Skills specification's "
            "canonical shape is one space-separated string (the reference validator "
            "accepts the list, so this is advisory).",
            always_warning=True,
        )
    elif style == "flow":
        report(
            "allowed_tools_flow_list",
            "`allowed-tools` is a YAML flow sequence. The Agent Skills specification's "
            "canonical shape is one space-separated string.",
        )

    # Applies to the STRING form too, not only to lists: an entry with unbalanced
    # parens is one `_entry_tool` cannot read, so it contributes nothing to the
    # #1852 gate-shadow check while looking like a declared tool.
    #
    # A LIST is checked against its AUTHORED entries, not `parse_allowed_tools`'s
    # normalized ones: that helper strips whitespace and drops empties before this
    # check would ever see them, so `[" Read "]` looked clean even though it does
    # not survive the canonical `parse_allowed_tools(" ".join(entries)) == entries`
    # round-trip (it normalizes to `["Read"]`). A string, by contrast, decomposes
    # into entries that round-trip by construction, so `parse_allowed_tools` is
    # still the right input there.
    if isinstance(declared, list):
        candidates = [entry for entry in declared if isinstance(entry, str)]
    else:
        candidates = parse_allowed_tools(declared)
    offenders = unserializable_entries(candidates)
    if offenders:
        report(
            "allowed_tools_unserializable",
            f"`allowed-tools` entries {offenders} cannot survive the canonical "
            "space-separated form: an entry may not be empty, carry a comma or "
            "whitespace outside a `(...)` specifier, or leave a paren unbalanced. "
            "`Bash(git commit:*)` is fine; `Bash(git` and `Read,Write` are not.",
        )


def _validate_mcp(
    root: Path, manifest: PluginManifest, c: _Collector
) -> dict[str, McpServer] | None:
    """Validate every MCP declaration: the manifest field and root .mcp.json.

    The manifest ``mcpServers`` must be an inline object. The path-string form
    parses but the real loader ignores it, so the servers never register; it is
    rejected outright rather than validating a file that never loads (#540).

    Returns the map of declared servers across every declaration it read (with
    root ``.mcp.json`` taking precedence over inline manifest entries, matching
    ``declared_mcp_servers``), so downstream cross-checks reuse the parsed
    declarations without re-reading ``plugin.json`` or ``.mcp.json``. ``None``
    means a declaration existed but could not be read (invalid JSON, a path
    pointer, or a config that failed to validate); it poisons the union,
    because a single unreadable source makes the declared-server set unknowable.
    An empty dict is a different fact: a declaration was read and named no
    servers.
    """

    servers: dict[str, McpServer] = {}
    unreadable = False

    declared = manifest.mcpServers
    if isinstance(declared, dict):
        inline = _validate_mcp_object(declared, "plugin.json (mcpServers)", c)
        if inline is None:
            unreadable = True
        else:
            servers.update(inline)
    elif isinstance(declared, str):
        c.error(
            "mcp.declared_pointer",
            f"manifest mcpServers is the path {declared!r}, a form the loader "
            "ignores: the servers never register. Declare them as an inline "
            'object instead: "mcpServers": {"<name>": {"command": "..."}}.',
            "plugin.json",
        )
        unreadable = True

    root_mcp = root / ".mcp.json"
    if root_mcp.is_file():
        file_servers = _validate_mcp_file(root_mcp, ".mcp.json", c)
        if file_servers is None:
            unreadable = True
        else:
            servers.update(file_servers)

    return None if unreadable else servers


def _validate_mcp_file(path: Path, location: str, c: _Collector) -> dict[str, McpServer] | None:
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except json.JSONDecodeError as exc:
        c.error("mcp.invalid_json", f"{location} is not valid JSON: {exc}", location)
        return None
    return _validate_mcp_object(data, location, c)


def _validate_mcp_object(obj: object, location: str, c: _Collector) -> dict[str, McpServer] | None:
    # Accept both a full config object ({"mcpServers": {...}}) and a bare servers
    # map ({name: server}), sharing the wrapper with approval_policy._mcp_servers.
    payload = _wrap_mcp_payload(obj)
    try:
        config = McpConfig.model_validate(payload)
    except ValidationError as exc:
        for issue in _explain(exc):
            c.error("mcp.invalid", issue, location)
        return None

    for name, server in config.mcpServers.items():
        if name == CHANNEL_READ_SERVER_NAME:
            c.error(
                "mcp.reserved_name",
                f"mcp server {name!r} is reserved for the platform owned channel read "
                "capability. A bundle cannot declare it; grant it with channelRead, "
                "canvasList, canvasRead or canvasEdit set to true, and restrict its "
                "tools with toolPolicy.",
                location,
            )
        if server.command is None and server.url is None:
            c.error(
                "mcp.server_incomplete",
                f"mcp server {name!r} must define either 'command' (stdio) or 'url' (remote)",
                location,
            )

    return dict(config.mcpServers)


def _validate_hooks(root: Path, manifest: PluginManifest, c: _Collector) -> None:
    """Validate the manifest ``hooks`` declaration (deploy-time gate, #272).

    ``hooks`` may be an inline object or a path to a hooks JSON file; either form
    must parse as ``{event: [ {matcher?, hooks: [{type, command}]} ]}``. A
    ``command`` hook must carry a non-empty ``command`` so a malformed guardrail
    is rejected before it ships (the runner enforces PreToolUse at run time).
    """

    declared = manifest.hooks
    if declared is None:
        return

    if isinstance(declared, str):
        hooks_path = root / declared
        if not hooks_path.is_file():
            c.error(
                "hooks.declared_missing",
                f"manifest hooks path {declared!r} was not found",
                "plugin.json",
            )
            return
        location = str(Path(declared))
        try:
            data: object = json.loads(hooks_path.read_text(encoding="utf-8"))
        except json.JSONDecodeError as exc:
            c.error("hooks.invalid_json", f"{location} is not valid JSON: {exc}", location)
            return
    elif isinstance(declared, dict):
        location = "plugin.json (hooks)"
        data = declared
    else:
        c.error("hooks.invalid", "hooks must be an object or a path string", "plugin.json")
        return

    try:
        parsed = _HOOKS_ADAPTER.validate_python(data)
    except ValidationError as exc:
        for issue in _explain(exc):
            c.error("hooks.invalid", issue, location)
        return

    # Each command-type hook must actually declare a command.
    for event, matchers in parsed.items():
        for m_i, matcher in enumerate(matchers):
            for h_i, hook in enumerate(matcher.hooks):
                if hook.type == "command" and not (hook.command and hook.command.strip()):
                    c.error(
                        "hooks.command_missing",
                        f"{event}[{m_i}].hooks[{h_i}]: a 'command' hook must define a "
                        "non-empty command",
                        location,
                    )


_MONTH_NAMES: dict[str, int] = {
    "jan": 1,
    "feb": 2,
    "mar": 3,
    "apr": 4,
    "may": 5,
    "jun": 6,
    "jul": 7,
    "aug": 8,
    "sep": 9,
    "oct": 10,
    "nov": 11,
    "dec": 12,
}
_DOW_NAMES: dict[str, int] = {
    "sun": 0,
    "mon": 1,
    "tue": 2,
    "wed": 3,
    "thu": 4,
    "fri": 5,
    "sat": 6,
}
# name, low, high, value names. Fields run minute, hour, day of month, month, day
# of week. Names only on the last two.
_CRON_FIELDS: tuple[tuple[str, int, int, Mapping[str, int] | None], ...] = (
    ("minute", 0, 59, None),
    ("hour", 0, 23, None),
    ("day-of-month", 1, 31, None),
    ("month", 1, 12, _MONTH_NAMES),
    ("day-of-week", 0, 7, _DOW_NAMES),
)
_CRON_PART_RE = re.compile(
    r"^(?:\*|(?P<start>[A-Za-z]+|[0-9]+)(?:-(?P<end>[A-Za-z]+|[0-9]+))?)(?:/(?P<step>[0-9]+))?$"
)


def _stripped(value: object) -> str:
    if not isinstance(value, str):
        return ""
    return value.strip()


class _CronCheck(enum.Enum):
    """Outcome of checking one cron part or field."""

    OK = enum.auto()
    OUT_OF_RANGE = enum.auto()
    MALFORMED = enum.auto()


def _cron_value(token: str, names: Mapping[str, int] | None) -> int | None:
    """The number a bound token stands for, or None when it is not a number or known name."""

    if token.isdigit():
        # Cron fields are at most two digits. A longer digit string is not a
        # field, and int() raises ValueError past the interpreter digit cap.
        if len(token) > 4:
            return None
        try:
            return int(token)
        except ValueError:
            return None
    if names is None:
        return None
    return names.get(token.lower())


def _cron_part_check(part: str, low: int, high: int, names: Mapping[str, int] | None) -> _CronCheck:
    match = _CRON_PART_RE.fullmatch(part)
    if match is None:
        return _CronCheck.MALFORMED
    step_text = match.group("step")
    if step_text is not None:
        if len(step_text) > 4:
            return _CronCheck.MALFORMED
        try:
            step = int(step_text)
        except ValueError:
            return _CronCheck.MALFORMED
        if step < 1:
            return _CronCheck.MALFORMED
    start_text = match.group("start")
    if start_text is None:
        return _CronCheck.OK
    bounds = [_cron_value(start_text, names)]
    end_text = match.group("end")
    if end_text is not None:
        bounds.append(_cron_value(end_text, names))
    values = [value for value in bounds if value is not None]
    if len(values) != len(bounds):
        return _CronCheck.MALFORMED
    if any(value < low or value > high for value in values):
        return _CronCheck.OUT_OF_RANGE
    if values != sorted(values):
        return _CronCheck.MALFORMED
    return _CronCheck.OK


def _cron_field_check(
    field: str, low: int, high: int, names: Mapping[str, int] | None
) -> _CronCheck:
    # Reject empty fields and leading, trailing, or doubled commas before parts.
    if not field or field.startswith(",") or field.endswith(",") or ",," in field:
        return _CronCheck.MALFORMED
    checks = {_cron_part_check(part, low, high, names) for part in field.split(",")}
    # A malformed part wins over an out-of-range one: fix the syntax first.
    if _CronCheck.MALFORMED in checks:
        return _CronCheck.MALFORMED
    if _CronCheck.OUT_OF_RANGE in checks:
        return _CronCheck.OUT_OF_RANGE
    return _CronCheck.OK


def _cron_schedule_error(expression: str) -> str | None:
    """Why ``expression`` is not a five-field cron schedule, or None when it is.

    The field count is checked first, then each field in order (minute, hour,
    day-of-month, month, day-of-week). Only the first failing field is reported,
    as out of range when it is well formed but a number falls outside the field's
    bounds, and as malformed for any other fault. Aliases and quartz forms fail
    the count check.
    """

    prefix = "a 'cron' trigger 'schedule'"
    fields = expression.split()
    if len(fields) != len(_CRON_FIELDS):
        names = " ".join(name for name, *_ in _CRON_FIELDS)
        return f"{prefix} must have five fields ({names}); got {len(fields)}"
    for field, (name, low, high, value_names) in zip(fields, _CRON_FIELDS, strict=True):
        check = _cron_field_check(field, low, high, value_names)
        if check is _CronCheck.OUT_OF_RANGE:
            return f"{prefix} field {name} `{field}` is outside {low}-{high}"
        if check is _CronCheck.MALFORMED:
            return f"{prefix} field {name} `{field}` is not a valid cron field"
    return None


def _target_acceptable(value: object) -> bool:
    """A nonblank channel address string."""

    return isinstance(value, str) and bool(value.strip())


def _iana_timezone(value: object) -> bool:
    if not isinstance(value, str) or not value or value != value.strip():
        return False
    if value not in _TZDATA_ZONES:
        return False
    try:
        ZoneInfo(value)
    except (ZoneInfoNotFoundError, ValueError):
        return False
    return True


def _validate_triggers(manifest: PluginManifest, c: _Collector) -> None:
    """Validate the manifest ``triggers`` declarations (deploy-time gate, #273).

    ``triggers`` is a list of ``{type, ...}``. ``type`` is ``cron`` or
    ``webhook``. A ``cron`` trigger needs a non-empty ``name``, a non-empty
    ``prompt``, and a five-field ``schedule`` (ADR-0099). ``timezone`` is an
    IANA name and is legal only with a non-empty schedule; a missing key means
    UTC and is not written back. ``target``, when present, is a nonblank
    channel address string.
    ``schedule`` on any other known type is forbidden. A ``webhook`` still needs
    a non-empty ``path``. Presence is raw key membership, so an explicit JSON
    null is present. The parsed model collapses an omitted key and null to
    ``None``. One trigger may emit more than one code. Names are unique after
    strip, case-sensitive, and a blank name is not a duplicate.
    """

    declared = manifest.triggers
    if declared is None:
        return
    if not isinstance(declared, list):
        c.error("triggers.invalid", "triggers must be a list of declarations", "plugin.json")
        return

    try:
        parsed = _TRIGGERS_ADAPTER.validate_python(declared)
    except ValidationError as exc:
        for issue in _explain(exc):
            c.error("triggers.invalid", issue, "plugin.json (triggers)")
        return

    seen_names: set[str] = set()
    for i, trigger in enumerate(parsed):
        loc = f"plugin.json (triggers[{i}])"
        if trigger.type not in _TRIGGER_TYPES:
            c.error(
                "triggers.unknown_type",
                f"trigger type {trigger.type!r} is not one of {list(_TRIGGER_TYPES)}",
                loc,
            )
            continue
        raw_item = declared[i]
        if not isinstance(raw_item, dict):
            c.error("triggers.invalid", "each trigger must be an object", loc)
            continue
        # Key presence is membership on the original object. Explicit JSON null
        # is present; the model collapses that and an omitted key to None.
        schedule_text = _stripped(trigger.schedule)
        name_text = _stripped(trigger.name)
        if trigger.wake:
            if trigger.type != "webhook":
                c.error("triggers.wake_type_invalid", "wake requires type 'webhook'", loc)
            if trigger.name is None or _WAKE_HOOK_NAME.fullmatch(trigger.name) is None:
                c.error(
                    "triggers.wake_invalid_name",
                    "a wake requires a hook name matching [a-z0-9][a-z0-9._-]{0,62}",
                    loc,
                )
            if not _stripped(trigger.prompt):
                c.error("triggers.wake_missing_prompt", "a wake requires a standing prompt", loc)
            if "target" in raw_item:
                c.error("triggers.wake_target_forbidden", "a wake must not define target", loc)
        if trigger.type != "cron" and "schedule" in raw_item:
            c.error(
                "triggers.schedule_forbidden",
                f"a {trigger.type!r} trigger must not define a 'schedule'",
                loc,
            )
        if "timezone" in raw_item and not schedule_text:
            c.error(
                "triggers.timezone_without_schedule",
                "a 'timezone' requires a non-empty 'schedule'",
                loc,
            )
        if trigger.type == "cron":
            if not schedule_text:
                c.error(
                    "triggers.cron_missing_schedule",
                    "a 'cron' trigger must define a non-empty 'schedule'",
                    loc,
                )
            elif (schedule_error := _cron_schedule_error(schedule_text)) is not None:
                c.error("triggers.cron_invalid_schedule", schedule_error, loc)
            if not name_text:
                c.error(
                    "triggers.cron_missing_name",
                    "a 'cron' trigger must define a non-empty 'name'",
                    loc,
                )
            if not _stripped(trigger.prompt):
                c.error(
                    "triggers.cron_missing_prompt",
                    "a 'cron' trigger must define a non-empty 'prompt'",
                    loc,
                )
            if "timezone" in raw_item and schedule_text and not _iana_timezone(trigger.timezone):
                c.error(
                    "triggers.timezone_invalid",
                    "a 'cron' trigger 'timezone' must be an IANA time zone name",
                    loc,
                )
        if "target" in raw_item and not _target_acceptable(trigger.target):
            c.error(
                "triggers.target_invalid",
                "a trigger 'target', when set, must be a nonblank channel address string",
                loc,
            )
        if trigger.type == "webhook" and not _stripped(trigger.path):
            c.error(
                "triggers.webhook_missing_path",
                "a 'webhook' trigger must define a non-empty 'path'",
                loc,
            )
        if name_text:
            if name_text in seen_names:
                c.error(
                    "triggers.duplicate_name",
                    f"trigger 'name' {name_text!r} duplicates an earlier trigger 'name'",
                    loc,
                )
            else:
                seen_names.add(name_text)


def load_wake_triggers(manifest: PluginManifest) -> dict[str, TriggerDeclaration]:
    """Resolve explicit wake declarations using the deploy-time trigger rules."""

    collector = _Collector()
    _validate_triggers(manifest, collector)
    if collector.errors:
        raise ValueError("invalid triggers: " + ", ".join(issue.code for issue in collector.errors))
    return {
        trigger.name: trigger
        for trigger in _TRIGGERS_ADAPTER.validate_python(manifest.triggers or [])
        if trigger.wake and trigger.name is not None
    }


def _validate_approval_policy(
    manifest: PluginManifest,
    mcp_servers: set[str] | None,
    connector_servers: set[str] | None,
    c: _Collector,
) -> None:
    """Validate the manifest ``approvalPolicy`` declaration (deploy-time, #273).

    Shape ``{gates: [{gate, route}]}``: each gate names a pause point and the
    route that decides. A malformed policy or a gate missing its ``gate``/``route``
    is rejected at deploy.

    ``mcp_servers`` is the set of MCP server names the bundle declares (from
    ``_validate_mcp``). A gate that carries the ``mcp__`` prefix must be a live,
    fully-namespaced tool name (``mcp__plugin_<bundle>_<server>__<tool>``); the
    runner matches a gate by exact string equality, so the natural
    ``mcp__<server>__<tool>`` shape arms nothing and silently never fires. We
    reject it here. ``None`` means the MCP declaration could not be read, so the
    cross-check stays silent rather than stacking a misleading error on top of the
    MCP error that already fired.

    ``connector_servers`` is the ``connectors.yaml`` half of the same tool surface
    (#1495). A connector is mounted on the SDK's ``mcp_servers`` map rather than
    loaded as a plugin, so its live tool name is ``mcp__<connector>__<tool>`` with
    NO ``plugin_<bundle>_`` infix -- a DIFFERENT namespacing rule, which is why the
    two sets stay separate and each builds its own prefix
    (``connector_tool_prefix`` vs ``effective_tool_prefix``). Without this source a
    bundle that declares its whole tool surface through ``connectors.yaml`` has an
    empty accepted set, so every gate it could write is rejected here and no
    connector tool can be gated at all. ``None`` carries the same
    read-it-or-stay-silent meaning as ``mcp_servers``.
    """

    declared = manifest.approvalPolicy
    if declared is None:
        return
    if not isinstance(declared, dict):
        c.error(
            "approval_policy.invalid",
            "approvalPolicy must be an object with a 'gates' list",
            "plugin.json",
        )
        return

    try:
        policy = ApprovalPolicy.model_validate(declared)
    except ValidationError as exc:
        for issue in _explain(exc):
            c.error("approval_policy.invalid", issue, "plugin.json (approvalPolicy)")
        return

    # Construct the valid prefixes from what the bundle declares rather than
    # parsing the gate to extract a server name: a bundle name cannot contain '_'
    # (_NAME_RE) but a server key can, so parsing mcp__plugin_a_b_c__t is
    # ambiguous. Constructing and testing startswith sidesteps that entirely.
    # Each source contributes its OWN prefix form: a plugin-loaded server gets
    # mcp__plugin_<bundle>_<server>__, a connectors.yaml server gets the bare
    # mcp__<connector>__ the SDK produces for a directly-mounted server (#1495).
    # A single unreadable source makes the accepted set unknowable, so either
    # being None suppresses the check rather than asserting against half of it.
    expected_prefixes: set[str] | None = (
        {effective_tool_prefix(manifest.name, s) for s in mcp_servers}
        | {connector_tool_prefix(s) for s in connector_servers}
        if mcp_servers is not None and connector_servers is not None
        else None
    )

    for i, gate in enumerate(policy.gates):
        loc = f"plugin.json (approvalPolicy.gates[{i}])"
        if not (gate.gate and gate.gate.strip()) or not (gate.route and gate.route.strip()):
            c.error(
                "approval_policy.incomplete",
                "an approval gate must define a non-empty 'gate' and 'route'",
                loc,
            )
            continue

        # A gate without the mcp__ prefix names a built-in tool (Bash, Write,
        # PreToolUse); it is armed by raw name and never touched here. Evaluate
        # the STRIPPED value: the runner strips the gate before matching
        # (approval.py load_approval_policy), so a leading-space "mcp__..." that
        # looks built-in on the raw string would arm a mis-namespaced tool at
        # runtime and silently never fire (#453).
        stripped_gate = gate.gate.strip()
        if gate.summary is not None:
            summary_err = check_gate_summary_template(gate.summary)
            if summary_err is not None:
                c.error("approval_policy.summary_invalid", summary_err, loc)
        if expected_prefixes is None or not stripped_gate.startswith("mcp__"):
            continue
        # The platform publication tool is mounted by the runner, not declared
        # by the bundle; accept its exact live name only, so a misspelled
        # platform tool is still refused (#2776).
        if stripped_gate == PLATFORM_PUBLISH_TOOL_NAME:
            continue

        # A live tool name needs a non-empty tool suffix after the matched
        # prefix; the bare "mcp__plugin_<bundle>_<server>__" arms nothing (#453).
        if not any(
            stripped_gate.startswith(prefix) and len(stripped_gate) > len(prefix)
            for prefix in expected_prefixes
        ):
            c.error(
                "approval_policy.gate_not_namespaced",
                _gate_not_namespaced_message(
                    stripped_gate,
                    manifest.name,
                    mcp_servers or set(),
                    connector_servers or set(),
                ),
                loc,
            )

    # #558: an operator-opted grantable route claimed by more than one distinct
    # tool would validate green yet arm no grant (the ambiguous route is excluded
    # by the shared normalizer), so reject it here. grantable_routes is the SAME
    # helper the runtime loader uses, so the validator and loader agree on which
    # routes are grantable by construction (#453).
    _, ambiguous = grantable_routes(policy.gates)
    for route in sorted(ambiguous):
        c.error(
            "approval_policy.grant_route_ambiguous",
            f"more than one grantableViaPolicy gate claims route {route!r} with a"
            " different tool; it is ambiguous which tool a policy approval would"
            " grant, so the route would validate but arm no grant. Make the"
            " grantable gates on this route name the same tool, or drop the opt-in.",
            "plugin.json (approvalPolicy)",
        )


def _gate_not_namespaced_message(
    gate: str, bundle: str, mcp_servers: set[str], connector_servers: set[str]
) -> str:
    """Actionable message for a gate whose mcp__ name is not a live tool name."""

    expected = sorted(
        [f"{effective_tool_prefix(bundle, s)}<tool>" for s in mcp_servers]
        + [f"{connector_tool_prefix(s)}<tool>" for s in connector_servers]
    )
    if expected:
        declared = "Expected one of: " + ", ".join(expected)
    else:
        declared = f"This bundle declares no MCP servers and no {CONNECTORS_FILE} connectors"
    return (
        f"approval gate {gate!r} is not a live MCP tool name. A bundle-declared "
        f"MCP tool's live name is mcp__plugin_{bundle}_<server>__<tool>. A "
        f"{CONNECTORS_FILE} connector is mounted directly instead of loaded as a "
        "plugin, so ITS live name is mcp__<connector>__<tool>, with no "
        f"plugin_{bundle}_ infix. "
        f"{declared}. A built-in tool gate (e.g. Bash) carries no mcp__ prefix. "
        "A MANIFEST approvalPolicy gate must be the fully-namespaced live name "
        "(this deploy gate does not normalize it). The per-agent "
        "CURIE_APPROVAL_REQUIRED_TOOLS env knob is more lenient (#703): the runner "
        "normalizes a bare mcp__<server>__<tool> shorthand for a DECLARED server to "
        "its effective name, and also accepts an already-namespaced "
        "mcp__plugin_<bundle>_<server>__<tool> or a built-in name -- but only for a "
        "server the bundle declares; it never arms a name that names no declared "
        "server. Namespace this manifest gate to its live name."
    )


def _validate_tool_policy(
    manifest: PluginManifest,
    mcp_servers: set[str] | None,
    connector_servers: set[str] | None,
    enforces: str | None,
    c: _Collector,
) -> None:
    """Validate the manifest ``toolPolicy`` declaration (deploy-time).

    Shape ``{enforcement, allow, approvalRequired, deny}``: glob collections over
    canonical ``"<server>/<tool>"`` tool names. Every grammar, duplicate and
    conflict rule lives in ``tool_policy`` and is CALLED from here, never
    reimplemented -- ``approval_policy.py`` exists precisely because a deploy
    validator and a runtime loader that normalize separately silently disagree
    and ship a fail-open (#453/#544), and the runtime lane for this contract is
    still to be written.

    ``mcp_servers`` and ``connector_servers`` are the same two sets
    ``_validate_approval_policy`` receives, from the same locals, so the two
    checks provably see an identical view of the bundle. Unlike the approval
    check the union here is of bare server NAMES rather than live tool prefixes,
    because the canonical form is transport-independent and carries the same
    server name for both mount styles. ``None`` on either side means a
    declaration existed but could not be read, so the accepted set is unknowable
    and the cross-check stays silent rather than stacking a misleading second
    error on top of the ``mcp.*`` / ``connectors.*`` error that already fired.

    Nothing here early-returns past work it owes once the policy has parsed: a
    wrong ``enforcement`` id and three bad globs are four errors in one pass, not
    four ``curie build`` round-trips.
    """

    declared = manifest.toolPolicy
    if declared is None:
        # The backward-compatible path every bundle shipped to date takes.
        return

    # The enforcement HANDSHAKE, and the reason this extension is safe to add at
    # all. Declaring a policy that no consumer applies is strictly worse than
    # declaring none: the bundle reads as fenced and runs unfenced. So a
    # policy-bearing bundle is refused outright until its validating caller
    # states which contract it enforces. Reported before the shape checks and
    # WITHOUT returning, so an author sees both this and any real defects.
    if enforces != TOOL_POLICY_ENFORCEMENT:
        c.error(
            "tool_policy.unenforced",
            f"this bundle declares a toolPolicy, but the caller validating it enforces "
            f"{enforces!r} rather than {TOOL_POLICY_ENFORCEMENT!r}. Accepting the bundle "
            "here would apply NO policy at all, leaving the agent's tool surface "
            "completely unfenced while the manifest claims otherwise. Runtime "
            "enforcement of the tool policy is a separate, blocking follow-up; until "
            "it lands and passes enforces_tool_policy="
            f"{TOOL_POLICY_ENFORCEMENT!r}, no bundle may ship a toolPolicy.",
            "plugin.json (toolPolicy)",
        )

    if not isinstance(declared, dict):
        c.error(
            "tool_policy.invalid",
            "toolPolicy must be an object with an 'enforcement' id and the "
            "'allow'/'approvalRequired'/'deny' glob collections",
            "plugin.json",
        )
        return

    try:
        policy = ToolPolicy.model_validate(declared)
    except ValidationError as exc:
        for issue in _tool_policy_invalid_messages(exc):
            c.error("tool_policy.invalid", issue, "plugin.json (toolPolicy)")
        return

    # Compared EXACTLY -- deliberately NOT stripped, matching
    # ``load_tool_policy``. The id is a wire constant a bundle writes verbatim,
    # so " curie/mcp-tool-policy@1 " is not it; refusing it here is fail-CLOSED,
    # where accepting it would silently apply v1 rules to a string that is not
    # the v1 id. This differs on purpose from the approval-gate check above,
    # which strips GATE names so the validator and the runtime loader agree on
    # one tool name: a version discriminator is not a tool name. Do not "fix"
    # this back to a ``.strip()``.
    enforcement = policy.enforcement
    if enforcement != TOOL_POLICY_ENFORCEMENT:
        c.error(
            "tool_policy.enforcement_unsupported",
            f"toolPolicy.enforcement is {enforcement!r}, which this build does not "
            f"implement; it implements {TOOL_POLICY_ENFORCEMENT!r}. The id is a "
            "versioned discriminator: a bundle asking for different semantics is "
            "rejected rather than reinterpreted under this build's rules.",
            "plugin.json (toolPolicy)",
        )

    # The SHARED rule set: this is the same ``check_policy_patterns`` call
    # ``tool_policy.load_tool_policy`` makes, and the ONLY difference between the
    # two paths is the rendering. Here each issue becomes its own
    # ``ValidationIssue`` with a code and a location, so an author fixes every
    # typo in one ``curie build``; the loader has no per-issue surface and
    # collapses them into a single ``ToolPolicyInvalid``. Never inline a rule
    # here -- a validator and a runtime loader that own separate copies of a
    # grammar silently diverge and ship a fail-open (#453/#544).
    for defect in check_policy_patterns(policy):
        c.error(
            f"tool_policy.{defect.code}",
            defect.message,
            f"plugin.json (toolPolicy.{defect.collection}[{defect.index}])",
        )

    # The declared-server cross-check. A pattern whose server segment is a
    # LITERAL name (``literal_server_segment`` returns ``None`` for a wildcarded
    # or malformed one) must name a declared server or the granted channel read
    # capability. An unknown literal names an inert rule the author believes
    # is live. A wildcard segment is the deliberate escape
    # hatch for a bundle whose servers are not statically declared and is never
    # cross-checked; that makes this check advisory, which is accepted, because
    # the property that actually defends the capability is classify_tool's
    # unmatched-is-DENY default, not this check.
    expected_servers: set[str] | None = (
        mcp_servers | connector_servers
        if mcp_servers is not None and connector_servers is not None
        else None
    )
    slack_granted = bool(manifest.platform_slack_grants())
    if expected_servers is not None and slack_granted:
        expected_servers.add(CHANNEL_READ_SERVER_NAME)
    if expected_servers is not None:
        for collection, i, pattern in policy_patterns(policy):
            server = literal_server_segment(pattern)
            if server == CHANNEL_READ_SERVER_NAME and not slack_granted:
                c.error(
                    "channel_read.grant_required",
                    f"tool pattern {pattern!r} names {CHANNEL_READ_SERVER_NAME!r}, but "
                    "none of channelRead, canvasList, canvasRead or canvasEdit is true. "
                    "Grant one of them with a literal true before declaring a policy for "
                    "its tools. Its server name is reserved and cannot be declared by "
                    "the bundle.",
                    f"plugin.json (toolPolicy.{collection}[{i}])",
                )
                continue
            if server is None or server in expected_servers:
                continue
            # Only the existing two exempt identities use this diagnostic.
            # A bundle may plugin mount either name with the plugin infix and
            # full policy scope; those declarations pass the guard above.
            # An undeclared literal cannot become a connector, so generic
            # advice to declare it would contradict the reserved name check.
            if server in _TOOL_POLICY_EXEMPT_PLATFORM_SERVERS:
                c.error(
                    "tool_policy.platform_server",
                    _platform_tool_policy_server_message(pattern, server),
                    f"plugin.json (toolPolicy.{collection}[{i}])",
                )
                continue
            c.error(
                "tool_policy.unknown_server",
                _unknown_tool_policy_server_message(pattern, server, expected_servers),
                f"plugin.json (toolPolicy.{collection}[{i}])",
            )

    if not policy.deny and not policy.approvalRequired and not policy.allow:
        # Coherent, not vacuous: with three empty collections every tool falls
        # through to the DENY default, so the agent may call no MCP tool at all.
        # A WARNING rather than an error because that is fail-CLOSED and
        # rejecting it would make "fence this agent out entirely" inexpressible
        # -- but it is far more often a half-finished edit.
        c.warn(
            "tool_policy.denies_everything",
            "toolPolicy declares no patterns in 'allow', 'approvalRequired' or "
            "'deny', so every MCP tool falls through to the deny-by-default rule "
            "and the agent can call none of them. That is coherent if it is what "
            "you meant; otherwise the collections are unfinished.",
            "plugin.json (toolPolicy)",
        )


def _tool_policy_invalid_messages(exc: ValidationError) -> list[str]:
    """``_explain`` for a toolPolicy, with a pointed message for an unknown key.

    ``ToolPolicy`` is the one strict model reached from the manifest, so pydantic's
    generic "Extra inputs are not permitted" is the message an author is most
    likely to hit -- and the case where a bare restatement helps least. A
    misspelled collection (``"denny"``) is a typo that would otherwise become
    permission widening, so the message names the offending key and the three
    collections it was probably meant to be.

    Only that one case is special-cased; every other error keeps ``_explain``'s
    generic rendering, from ``_explain`` itself, so toolPolicy's locations cannot
    drift from the rest of the file's.
    """

    def rewrite(err: Mapping[str, Any], loc: str) -> str | None:
        if err["type"] != "extra_forbidden":
            return None
        return (
            f"{loc}: unknown key in toolPolicy. A tool policy is a Curie-owned "
            "authorization object, so unknown keys are rejected rather than "
            "ignored: a misspelled collection would silently drop the rules it "
            "was meant to carry. Valid keys are 'enforcement', 'allow', "
            "'approvalRequired' and 'deny'."
        )

    return _explain(exc, rewrite=rewrite)


def _platform_tool_policy_server_message(pattern: str, server: str) -> str:
    """Message for a pattern naming one of Curie's own platform servers (#2286).

    Deliberately NOT a variant of the unknown-server advice. That advice ends in
    "declare the server", which is the one fix this author is forbidden to
    apply: ``connectors.reserved_name`` refuses the very declaration it asks
    for, so the author fixes the typo, re-runs the build, and gets a different
    error pointing back at the first. Both halves have to be said here, where
    the author is still looking: the pattern cannot be made live, and the thing
    it was reaching for was never in danger.

    Only the two existing exempt platform servers use this diagnostic.
    Reservation does not imply exemption: the channel read capability remains
    policy governed and has its own unavailable grant diagnostic.
    """

    return (
        f"tool pattern {pattern!r} names {server!r}, which is one of Curie's own "
        "platform owned MCP servers (the approval server and the durable state "
        "server). Those servers are mounted by the platform, not by a bundle, and "
        "they are outside toolPolicy scope entirely: a bundle policy neither grants "
        "nor removes the platform paths they carry (approval, publication and "
        "channel memory). Whether one of those paths is mounted at all is the "
        "platform's decision and not this policy's -- channel memory needs a state "
        "URL, and the generic approval pager is omitted when a permission gate "
        "already pages. This pattern is therefore inert at "
        "runtime and the bundle does not declare a server by that name, so remove "
        "it. If you meant one of your own MCP servers, give it a different name and "
        f"add it to the manifest's mcpServers map, because {CONNECTORS_FILE} reserves "
        f"{server!r} for the platform."
    )


def _unknown_tool_policy_server_message(
    pattern: str, server: str, expected_servers: set[str]
) -> str:
    """Actionable message for a pattern naming a server the bundle does not declare."""

    if expected_servers:
        declared = "This bundle declares: " + ", ".join(sorted(expected_servers))
    else:
        declared = f"This bundle declares no MCP servers and no {CONNECTORS_FILE} connectors"
    return (
        f"tool pattern {pattern!r} names server {server!r}, which this bundle does "
        f"not declare. {declared}. A canonical tool name is '<server>/<tool>', where "
        "<server> is the bare server name from the manifest's mcpServers map or "
        f"from {CONNECTORS_FILE} -- NOT the live mcp__... SDK name, whose namespacing "
        "differs between the two mount styles. Fix the server name, declare the "
        "server, or use a wildcard segment (e.g. '*/<tool>') if the server is not "
        "statically declared."
    )


def _validate_secrets(manifest: PluginManifest, c: _Collector) -> None:
    """Validate the manifest secret policy (deploy-time gate, ADR-0009 / #429, ADR 0210).

    ``secrets`` lists the named connector secrets the bundle requires and
    ``optionalSecrets`` the ones it can use but does not need (the NAMES only,
    never values). Each must be an environment-variable-style name
    (``^[A-Z_][A-Z0-9_]*$``) so it can be forwarded into the sandbox env and
    consumed by ``.mcp.json`` ``${VAR}`` expansion; a malformed name is rejected
    at deploy before an agent ships expecting a secret that can never bind. A
    name may not be both required and optional.
    """

    required = _validate_secret_names(manifest.secrets, "secrets", c)
    optional = _validate_secret_names(manifest.optionalSecrets, "optionalSecrets", c)
    for name in sorted(set(required) & set(optional)):
        c.error(
            "secrets.optional_overlap",
            f"secret name {name!r} is declared in both `secrets` and `optionalSecrets`; "
            "declare it once, as required or as optional",
            "plugin.json (optionalSecrets)",
        )


def _validate_secret_names(declared: object, field: str, c: _Collector) -> list[str]:
    """Validate one secret NAME list and return its string entries."""

    if declared is None:
        return []
    if not isinstance(declared, list):
        c.error("secrets.invalid", f"{field} must be a list of names", "plugin.json")
        return []

    names: list[str] = []
    for i, name in enumerate(declared):
        loc = f"plugin.json ({field}[{i}])"
        if not isinstance(name, str) or not SECRET_NAME_RE.match(name):
            c.error(
                "secrets.name_invalid",
                f"secret name {name!r} must be an env-var-style name "
                "(uppercase letters, digits, underscore; not starting with a digit)",
                loc,
            )
            continue
        names.append(name)
        if is_reserved_boot_env_name(name):
            # Reserved sandbox boot-env / model-credential keys (#457, #445):
            # the whole CURIE_* namespace plus the runner's non-prefixed
            # credential keys (ANTHROPIC_BASE_URL etc). A connector secret must
            # not declare one -- it would clobber or be dropped by the worker
            # binding at delivery time, or silently redirect the model session.
            c.error(
                "secrets.name_reserved",
                f"secret name {name!r} is reserved: it is a platform boot-env, "
                "model-credential, or redirect/capture-capable key and cannot be "
                "used for a connector secret",
                loc,
            )
    return names


def _validate_scripts(root: Path, c: _Collector) -> None:
    scripts = root / "scripts"
    if scripts.exists() and not scripts.is_dir():
        c.error("scripts.not_a_directory", "scripts must be a directory", "scripts")


def _read_frontmatter(
    skill_file: Path, rel: str, c: _Collector
) -> tuple[dict[str, Any], str] | None:
    """The parsed frontmatter mapping AND the raw text it was parsed from.

    The raw half is what ``allowed_tools_style`` needs: pyyaml parses a flow
    sequence and a block list into the same list, so the authored shape survives
    only in the source text (D3). It is ``parts[1]``, which is exactly the
    frontmatter even when the body contains its own ``---`` rule, because the
    split below is bounded at 2.

    Every error code and message here is unchanged; only the success shape moved.
    """

    text = skill_file.read_text(encoding="utf-8")
    if not text.startswith("---"):
        c.error("skill.frontmatter_missing", "SKILL.md has no YAML frontmatter block", rel)
        return None

    parts = text.split("---", 2)
    if len(parts) < 3:
        c.error(
            "skill.frontmatter_unterminated",
            "SKILL.md frontmatter is not closed by '---'",
            rel,
        )
        return None

    try:
        loaded = yaml.safe_load(parts[1])
    except yaml.YAMLError as exc:
        c.error("skill.frontmatter_invalid_yaml", f"frontmatter is not valid YAML: {exc}", rel)
        return None

    if not isinstance(loaded, dict):
        c.error("skill.frontmatter_invalid", "frontmatter must be a YAML mapping", rel)
        return None
    return loaded, parts[1]


def _explain(
    exc: ValidationError,
    *,
    rewrite: Callable[[Mapping[str, Any], str], str | None] | None = None,
) -> list[str]:
    """One ``"<loc>: <message>"`` line per pydantic error, in pydantic's order.

    ``rewrite`` lets a caller replace the line for errors it can explain better,
    returning ``None`` to keep the generic one. It is handed the already-rendered
    ``loc`` so no caller re-derives the location format: a second copy of the
    join-and-``(root)`` rule is how one validator's messages silently start
    pointing at locations differently from every other validator's.
    """

    out: list[str] = []
    for err in exc.errors():
        loc = ".".join(str(p) for p in err["loc"]) or "(root)"
        replacement = rewrite(err, loc) if rewrite is not None else None
        out.append(replacement if replacement is not None else f"{loc}: {err['msg']}")
    return out
