"""Plugin bundle intake: detect archive format, extract safely, validate.

The upload path is: bytes -> detect zip/tar(.gz) -> extract into a temp dir
(guarding against path traversal) -> locate the bundle root -> validate via the
frozen ``plugin_format.validate_bundle``. Storage and DB wiring live in the
router; this module is pure intake logic.
"""

import io
import json
import os
import posixpath
import tarfile
import tempfile
import zipfile
from collections.abc import Mapping
from fnmatch import fnmatchcase
from pathlib import Path
from typing import Any

from curie_internal.sealing_key import (
    custody_reason,
    is_sealing_key_name,
    sealing_key_references,
)
from plugin_format import (
    DEFAULT_MAX_COMPRESSION_RATIO,
    DEFAULT_MAX_MEMBERS,
    DEFAULT_MAX_UNCOMPRESSED_BYTES,
    MANIFEST_LOCATIONS,
    PLATFORM_SLACK_GRANT_FIELDS,
    TOOL_POLICY_ENFORCEMENT,
    ApprovalPolicy,
    PluginManifest,
    TriggerDeclaration,
    UnsupportedArchive,
    ValidationIssue,
    ValidationResult,
    bundle_root,
    connector_render,
    resolve_manifest,
    safe_extract,
    validate_bundle,
)
from plugin_format.connector_lock import (
    CONNECTOR_LOCK_FILE,
    ConnectorLockFile,
    validate_connector_lock,
)
from plugin_format.connectors import CONNECTORS_FILE, ConnectorsFile, validate_connectors
from plugin_format.deploy_targets import DeployTargetsFile, validate_deploy_targets
from plugin_format.validate import DEPLOY_FILE, load_wake_triggers
from plugin_format.yaml_loader import safe_load_unique

from curie_api.e2e_connector import (
    CONNECTOR_NAME,
    E2EInstall,
    pin_server_command,
    prepare_connectors,
)

# Re-exported so existing catchers (gitflow.py, routers/bundles.py, tests) keep
# resolving ``bundles.UnsupportedArchive`` after the extraction logic moved to
# plugin_format; safe_extract raises this single error for unsafe/unrecognized
# archives.
__all__ = [
    "BundleEditRefused",
    "UnsupportedArchive",
    "apply_skill_edits",
    "bundle_root",
    "declared_approval_route_map",
    "declared_approval_routes",
    "detect_format",
    "extract_and_validate",
    "extract_stored_bundle",
    "read_bundle_text_files",
]

# Detected format -> (stored key extension, content type). Detection sniffs the
# bytes rather than trusting the upload filename.
_ZIP = (".zip", "application/zip")
_TAR_GZ = (".tar.gz", "application/gzip")
_TAR = (".tar", "application/x-tar")


def detect_format(data: bytes) -> tuple[str, str]:
    """Return (extension, content_type) for the archive, sniffing the bytes."""

    if zipfile.is_zipfile(io.BytesIO(data)):
        return _ZIP
    try:
        with tarfile.open(fileobj=io.BytesIO(data), mode="r:gz"):
            return _TAR_GZ
    except tarfile.TarError:
        pass
    try:
        with tarfile.open(fileobj=io.BytesIO(data), mode="r:"):
            return _TAR
    except tarfile.TarError:
        pass
    raise UnsupportedArchive("upload is not a zip or tar(.gz) archive")


def extract_and_validate(
    data: bytes,
    dest: Path,
    *,
    max_uncompressed_bytes: int = DEFAULT_MAX_UNCOMPRESSED_BYTES,
    max_compression_ratio: float = DEFAULT_MAX_COMPRESSION_RATIO,
    max_members: int = DEFAULT_MAX_MEMBERS,
) -> tuple[str, str, ValidationResult]:
    """Detect, extract, and validate. Returns (extension, content_type, result).

    Extraction (with the traversal/symlink/special-file, size/ratio, and
    member-count guards) and the single-wrapper-dir unwrap live in
    ``plugin_format``; this only adds the storage-key/content-type detection the
    upload path needs. The caps default to ``plugin_format``'s generous
    fallbacks; ``deploy.py`` passes the operator-configured ``Settings`` values
    instead.
    """

    extension, content_type = detect_format(data)
    extract_stored_bundle(
        data,
        dest,
        max_uncompressed_bytes=max_uncompressed_bytes,
        max_compression_ratio=max_compression_ratio,
        max_members=max_members,
    )
    # Ingestion states the PLATFORM's contract, not this process's: the API does
    # not run tool calls, the runner does, and the runner in this release applies
    # a declared `toolPolicy` at both of its interception points. Refusing here
    # instead would mean no policy-bearing bundle could ever be stored, which
    # makes the extension undeployable rather than safe.
    #
    # Safe under skew, and only in one direction: a runner without the
    # classification code passes no enforcement id to its own `validate_bundle`,
    # so it refuses to BOOT a policy-bearing bundle. The failure mode of an old
    # runner meeting a new bundle is "will not start", never "starts unfenced".
    root = bundle_root(dest)
    result = validate_bundle(root, enforces_tool_policy=TOOL_POLICY_ENFORCEMENT)
    # API-only issues on top of the frozen package: sealing key custody, then
    # the retired result declaration (#5804).
    extra = [*sealing_key_custody_issues(root), *retired_result_declaration_issues(root)]
    if extra:
        result = ValidationResult(
            valid=False, errors=[*result.errors, *extra], warnings=result.warnings
        )
    return extension, content_type, result


RETIRED_RESULT_DECLARATION_FILE = "workflow/result.json"
RETIRED_RESULT_DECLARATION_CODE = "bundle.result_declaration_retired"
RETIRED_RESULT_DECLARATION_DOCS_HEADING = "Before upgrading: an existing triage binding"
RETIRED_RESULT_DECLARATION_MESSAGE = (
    "workflow/result.json is no longer supported: the separate triage flow was removed."
    " An agent that is already deployed with this declaration must have its binding"
    " removed or replaced first, or it would run as an implementation agent on its old"
    f" trigger label; see {RETIRED_RESULT_DECLARATION_DOCS_HEADING} in docs/operations.md."
    " For a new upload, delete the file and deploy again."
)


def retired_result_declaration_issues(root: Path) -> list[ValidationIssue]:
    """One issue when the bundle still carries ``workflow/result.json``, else none.

    The file declared the separate triage flow, which no longer exists. A
    bundle that still carries it is refused rather than silently deployed as an
    implementation agent. Presence alone decides, file or directory, whatever
    it contains; nothing is read, so the message never echoes bundle content.
    """

    if not os.path.lexists(root / RETIRED_RESULT_DECLARATION_FILE):
        return []
    return [
        ValidationIssue(
            code=RETIRED_RESULT_DECLARATION_CODE,
            message=RETIRED_RESULT_DECLARATION_MESSAGE,
            location=RETIRED_RESULT_DECLARATION_FILE,
        )
    ]


SEALING_KEY_CODE = "secrets.sealing_key_custody"


def sealing_key_custody_issues(root: Path) -> list[ValidationIssue]:
    """Every declaration of a reserved sealing key name other than a SecretRef.

    @spec ACTION-EXECUTOR-16. ``SNAPSHOT_SEALING_KEY`` and
    ``SNAPSHOT_SEALING_KEYS_RETAINED`` may reach only the hosted connector, so
    the one accepted form is a ``SecretRef`` in ``connectors.yaml``. A plain
    ``secrets`` name (Curie resolves and owns the value), a literal ``env``
    value, a ``secret_files`` entry (the same per-agent Secret, as a file), a
    ``sealed_secrets`` blob (the bundle carries the value), a ``config`` name
    (the same per-agent Secret, as a setting) and a ``plugin.json``
    ``secrets`` name (a sandbox secret) are each refused, naming the key. So
    is naming the key for the sandbox to expand without declaring it: a
    ``bearer_secret`` (the derived ``Authorization: Bearer ${NAME}`` header), or
    a reference to it (``$NAME``, ``${NAME}`` and their variants, see
    ``sealing_key_references``) in a remote connector's ``url`` or
    ``headers``, or in a hosted connector's ``unhosted_url``. Each is expanded
    from the sandbox environment by the MCP client, so each declares that the
    sandbox holds the key.

    Applied at API intake on top of the frozen ``validate_bundle``, so the
    package's contract is unchanged. Reads the raw files leniently: a file that
    does not parse is ``validate_bundle``'s to report, and this adds nothing.
    """

    issues: list[ValidationIssue] = []

    def refuse(name: str, location: str) -> None:
        issues.append(
            ValidationIssue(code=SEALING_KEY_CODE, message=custody_reason(name), location=location)
        )

    manifest_path = resolve_manifest(root)
    if manifest_path is not None:
        try:
            manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
        except (json.JSONDecodeError, OSError, UnicodeDecodeError):
            manifest = None
        declared = manifest.get("secrets") if isinstance(manifest, dict) else None
        if isinstance(declared, list):
            for i, name in enumerate(declared):
                if isinstance(name, str) and is_sealing_key_name(name):
                    refuse(name, f"plugin.json (secrets[{i}])")

    path = root / CONNECTORS_FILE
    if not path.is_file():
        return issues
    try:
        parsed = ConnectorsFile.model_validate(
            safe_load_unique(path.read_text(encoding="utf-8")) or {}
        )
    except Exception:  # noqa: BLE001 - validate_bundle reports a malformed file
        return issues
    for connector, spec in parsed.connectors.items():
        where = f"{CONNECTORS_FILE} (connectors.{connector}"
        for declared_secret in spec.secrets:
            if isinstance(declared_secret, str) and is_sealing_key_name(declared_secret):
                refuse(declared_secret, f"{where}.secrets)")
        for form, names in (
            ("env", spec.env),
            ("secret_files", spec.secret_files),
            ("sealed_secrets", spec.sealed_secrets),
            ("config", spec.config),
        ):
            for name in names:
                if is_sealing_key_name(name):
                    refuse(name, f"{where}.{form})")
        if spec.bearer_secret is not None:
            bearer = spec.bearer_secret
            named = [bearer] if is_sealing_key_name(bearer) else sealing_key_references(bearer)
            for name in named:
                refuse(name, f"{where}.bearer_secret)")
        expanded = [(f"headers.{key}", value) for key, value in spec.headers.items()]
        if spec.url is not None:
            # `connector_render` writes it verbatim into `.mcp.json`, and the
            # MCP client expands it like `headers`.
            expanded.append(("url", spec.url))
        if spec.unhosted_url is not None:
            expanded.append(("unhosted_url", spec.unhosted_url))
        for field, text in expanded:
            for name in sealing_key_references(text):
                refuse(name, f"{where}.{field})")
    return issues


def extract_stored_bundle(
    data: bytes,
    dest: Path,
    *,
    max_uncompressed_bytes: int = DEFAULT_MAX_UNCOMPRESSED_BYTES,
    max_compression_ratio: float = DEFAULT_MAX_COMPRESSION_RATIO,
    max_members: int = DEFAULT_MAX_MEMBERS,
) -> None:
    """Extract bytes that already passed ``validate_bundle`` at store time.

    Bounded extraction under the caller's caps, and nothing else: no
    ``detect_format``, no ``validate_bundle``. Re-validation is not so much
    skipped here as already done -- the storage key is immutable and write-once
    (see ``storage.ObjectStore``), so the object cannot have changed since it
    was validated on the delivery that stored it. The part that CAN have moved
    since is the operator's caps, and ``safe_extract`` re-applies them here:
    the same backward-compatibility commitment ``deploy.revalidate_stored_bundle``
    makes (ADR-0059 decision 3).

    Raises ``UnsupportedArchive`` when a cap is exceeded. Mapping that onto the
    caller's own error contract is the caller's job -- ``gitflow.process_push``
    re-raises it as ``deploy.BundleTooLarge`` so an over-cap legacy bundle keeps
    reporting ``bundle.too_large`` rather than the vaguer ``bundle.unsupported``.

    Named sibling of ``read_bundle_text_files``, which does the same
    bounded-extract-without-validate for the bundle-files read endpoint, and the
    shared bounded-extract primitive ``extract_and_validate`` itself calls, so
    the caps argument list has one home rather than two copies. The "stored" in
    the name describes the caller whose contract this docstring records, not a
    property this function re-checks.
    """

    safe_extract(
        data,
        dest,
        max_uncompressed_bytes=max_uncompressed_bytes,
        max_compression_ratio=max_compression_ratio,
        max_members=max_members,
    )


def declared_approval_routes(root: Path) -> set[str] | None:
    """The approval routes a bundle DECLARES, or ``None`` when it declares poison.

    Exactly the values of ``declared_approval_route_map`` (ADR 0271 decision 2),
    so the declared set and the per-tool gate map cannot drift apart.
    """

    route_map = declared_approval_route_map(root)
    return None if route_map is None else set(route_map.values())


def declared_approval_route_map(root: Path) -> dict[str, str] | None:
    """The effective ``{stripped gate: stripped route}`` map, or ``None`` for poison.

    The deploy-time half of the declared/bound approval-route join (#2436). The
    runtime counterpart is
    ``runner/src/curie_runner/approval.py::resolve_approval_policy``, and this
    reader reproduces it step for step. Code cannot be shared across that seam --
    ``packages/plugin-format`` is a frozen interface and ``curie_api`` must not
    import ``curie_runner`` -- so the rule is frozen in
    ``tests/vectors/approval-route-normalization.json`` and EXECUTED from both
    sides. Drift here is the #453/#544 fail-open shape: a bundle passes the
    configuration gate and then boots with a different set of gates.

    The declared set (``declared_approval_routes``) is the values of this
    LAST-WINS map, deliberately NOT the union of every gate's route value, and
    the per-tool lookup ADR 0271 registrations are judged against is the map
    itself. Two gates naming one tool are a last-wins duplicate
    ``validate_bundle`` accepts and the runner boots, and the earlier route can
    never be raised at runtime -- so unioning would refuse a deploy over a route
    that does not exist.

    ``None`` is the poison value, returned on exactly the condition the runner
    raises ``ApprovalPolicyError`` and refuses to boot: a declared gate name that
    arms no tool, which is what a blank stripped ``gate`` or a blank stripped
    ``route`` produces. An unreadable manifest or an ``approvalPolicy`` that does
    not parse is poison too, for the same reason ``resolve_approval_policy``
    treats it as one -- once a policy is declared, a parse error cannot revoke
    the intent, and reading it as "declares nothing" would accept, at
    configuration time, a bundle the runner will not run. The caller turns
    ``None`` into a refusal (``deploy.check_routes_from_bytes``).

    An empty map is reserved for the honest cases AC4 rests on: no manifest, no
    ``approvalPolicy``, or an explicitly empty ``gates`` list.
    """

    manifest_path = resolve_manifest(bundle_root(root))
    if manifest_path is None:
        # `validate_bundle` already refuses a manifestless bundle at every
        # storage entry point, so this is the defensive branch, not a real one.
        return {}
    try:
        raw = json.loads(manifest_path.read_text(encoding="utf-8"))
    except (json.JSONDecodeError, OSError):
        # A manifest that will not parse cannot prove it declares no policy.
        return None
    if not isinstance(raw, dict) or raw.get("approvalPolicy") is None:
        return {}
    try:
        manifest = PluginManifest.model_validate(raw)
        policy = ApprovalPolicy.model_validate(manifest.approvalPolicy)
    except (ValueError, TypeError):
        return None
    routes = {
        gate.gate.strip(): gate.route.strip()
        for gate in policy.gates
        if gate.gate and gate.gate.strip() and gate.route and gate.route.strip()
    }
    # Compare DISTINCT declared names against armed names, not counts, exactly as
    # the loader does: two entries for one tool are the last-wins duplicate
    # above, while a gate whose name survives here but armed nothing is the
    # partially armed policy the runner refuses to boot.
    declared_names = {gate.gate.strip() for gate in policy.gates if isinstance(gate.gate, str)}
    if declared_names - set(routes):
        return None
    return routes


def read_connectors(root: Path) -> ConnectorsFile:
    """Parse a validated bundle's ``connectors.yaml``, or an empty set.

    Safe to call only after ``validate_bundle`` has passed: every malformed
    shape is already rejected there, so this cannot be the place a bad
    declaration first surfaces.
    """

    path = bundle_root(root) / CONNECTORS_FILE
    if not path.is_file():
        return ConnectorsFile()
    parsed, errors = validate_connectors(safe_load_unique(path.read_text(encoding="utf-8")))
    if errors or parsed is None:  # pragma: no cover -- validate_bundle gates this
        return ConnectorsFile()
    return parsed


def read_manifest_wake_triggers(root: Path) -> dict[str, TriggerDeclaration]:
    """Read required wake authority, refusing missing or malformed declarations."""

    try:
        manifest_path = resolve_manifest(bundle_root(root))
        if manifest_path is None:
            raise ValueError("wake declaration manifest is missing")
        manifest = PluginManifest.model_validate_json(manifest_path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        raise ValueError("wake declaration manifest could not be read") from None
    return load_wake_triggers(manifest)


def read_manifest_triggers(root: Path) -> list[Any]:
    """Return ``plugin.json`` ``triggers`` as stored, or an empty list.

    A missing key, JSON null, or a non-list value becomes ``[]``. The list is
    not validated and its objects are not rewritten.
    """

    manifest_path = resolve_manifest(bundle_root(root))
    if manifest_path is None:
        return []
    try:
        raw = json.loads(manifest_path.read_text(encoding="utf-8"))
    except (json.JSONDecodeError, OSError):
        return []
    if not isinstance(raw, dict):
        return []
    triggers = raw.get("triggers")
    if isinstance(triggers, list):
        return triggers
    return []


def read_connector_lock(root: Path) -> ConnectorLockFile | None:
    """Parse a validated bundle's ``connectors.lock.yaml``, or None (ADR 0113).

    None is not an error and is the common case: an ordinary ``image:`` bundle
    carries no lock and never will. Safe to call only after ``validate_bundle``
    has passed, exactly like ``read_connectors`` -- a malformed lock, a lockless
    ``build:`` bundle, and a stale digest are all already rejected there, so this
    cannot be the place a bad lock first surfaces.
    """

    path = bundle_root(root) / CONNECTOR_LOCK_FILE
    if not path.is_file():
        return None
    parsed, errors = validate_connector_lock(safe_load_unique(path.read_text(encoding="utf-8")))
    if errors or parsed is None:  # pragma: no cover -- validate_bundle gates this
        return None
    return parsed


def read_deploy_targets(root: Path) -> DeployTargetsFile | None:
    """Parse a validated bundle's ``deploy.yaml``, or None when the file is ABSENT.

    None is not an error. A bundle without ``deploy.yaml`` predates ADR-0089
    and still deploys to the single agent its repository binds -- the caller
    must keep working for it, not reject it. A present file that declares no
    targets is a different case: it returns a non null ``DeployTargetsFile``
    with an empty ``targets`` map, not None.
    """

    path = bundle_root(root) / DEPLOY_FILE
    if not path.is_file():
        return None
    parsed, errors = validate_deploy_targets(
        safe_load_unique(path.read_text(encoding="utf-8"))
    )
    if errors or parsed is None:  # pragma: no cover -- validate_bundle gates this
        return None
    return parsed


def _manifest_object(root: Path) -> dict[str, Any]:
    """``plugin.json`` as an object, or ``{}`` when it is missing or unusable.

    A missing policy is not an error: the connector route still renders.
    """

    path = resolve_manifest(bundle_root(root))
    if path is None or not path.is_file():
        return {}
    try:
        raw = json.loads(path.read_text(encoding="utf-8"))
    except (json.JSONDecodeError, OSError):
        return {}
    if isinstance(raw, dict):
        return raw
    return {}


def declared_platform_slack_grants(root: Path) -> frozenset[str]:
    """The platform Slack grants the bundle declares (ADR 0100, ADR 0200).

    Only a literal true grants.
    """

    manifest = _manifest_object(root)
    return frozenset(name for name in PLATFORM_SLACK_GRANT_FIELDS if manifest.get(name) is True)


def approval_tool_patterns(root: Path, agent_tools: list[str] | None) -> tuple[str, ...]:
    """Approval tool names from the bundle and the agent row.

    Sources are ``toolPolicy.approvalRequired``, ``approvalPolicy`` gates, and
    ``agent.approval_required_tools``. Absent or malformed policy contributes
    nothing and does not fail the caller.
    """

    found: list[str] = []
    manifest = _manifest_object(root)
    tool_policy = manifest.get("toolPolicy")
    if isinstance(tool_policy, dict):
        required = tool_policy.get("approvalRequired")
        if isinstance(required, list):
            found.extend(item for item in required if isinstance(item, str) and item)
    approval = manifest.get("approvalPolicy")
    if isinstance(approval, dict):
        gates = approval.get("gates")
        if isinstance(gates, list):
            for gate in gates:
                if isinstance(gate, dict):
                    name = gate.get("gate")
                    if isinstance(name, str) and name:
                        found.append(name)
                elif isinstance(gate, str) and gate:
                    found.append(gate)
    if agent_tools:
        found.extend(tool for tool in agent_tools if isinstance(tool, str) and tool)
    return tuple(found)


def gated_tools_for_connector(
    connector: str, patterns: tuple[str, ...] | list[str]
) -> tuple[str, ...]:
    """Patterns this connector's proxy can attribute to itself.

    Kept: ``{connector}/...``, ``mcp__{connector}__...``, and an exact live
    name whose server segment is this connector or ends with ``_{connector}``
    (the ``mcp__plugin_<plugin>_<server>__<tool>`` form). Anything else is
    another server's tool and is dropped.
    """

    canonical = f"{connector}/"
    live = f"mcp__{connector}__"
    kept: list[str] = []
    for pattern in patterns:
        if pattern.startswith(canonical) or pattern.startswith(live):
            attributed = True
        elif pattern.startswith("mcp__"):
            server, separator, tool = pattern[len("mcp__") :].partition("__")
            attributed = bool(
                separator and tool and (server == connector or server.endswith(f"_{connector}"))
            )
        elif "/" in pattern:
            # `*/merge_pull_request` is a real approvalRequired pattern. The
            # server segment is a glob, matched the same way the runner matches
            # a canonical name, so a wildcard is not dropped as "another server".
            server, separator, tool = pattern.partition("/")
            attributed = bool(separator and tool and fnmatchcase(connector, server))
        else:
            attributed = False
        if attributed and pattern not in kept:
            kept.append(pattern)
    return tuple(kept)


def render_connector_manifests(
    connectors: ConnectorsFile,
    *,
    release: str,
    agent: str,
    namespace: str,
    app_name: str,
    secret_name: str,
    proxy: connector_render.ConnectorProxy | None = None,
    grant_store: connector_render.GrantStore | None = None,
    gated_tools: Mapping[str, tuple[str, ...]] | None = None,
    e2e: E2EInstall | None = None,
    service_accounts: Mapping[str, str] | None = None,
    priority_class: str | None = None,
    proofs: Mapping[str, connector_render.ConnectorProof] | None = None,
) -> list[dict[str, Any]]:
    """Kubernetes objects for a bundle's hosted connectors (ADR-0086, #1063).

    ``priority_class`` names the PriorityClass every connector pod template
    carries (ADR-0059 decision 5): a hosted connector must outrank the
    sandboxes whose turns call it, or a full node preempts it to admit one.
    ``None`` or empty leaves the pod template without a class.

    ``service_accounts`` is the operator's connector-to-ServiceAccount mapping
    for this agent; an entry for a connector the bundle does not declare is
    ignored, since one installation-wide list serves every agent.

    The API renders but never applies. Rendering is a pure function, so it needs
    no cluster access, and the API's RBAC stays the deliberately read-only
    `pods: list` + `pods/log: get` it has today -- which matters because this is
    the component that receives webhooks from the internet. The CLI applies the
    result with the operator's own kubectl credentials, so cluster-write
    authority stays where it already was.
    """

    install = e2e or E2EInstall()
    connectors = prepare_connectors(connectors, install)
    objects: list[dict[str, Any]] = []
    for name, spec in sorted(connectors.connectors.items()):
        tools = tuple(gated_tools.get(name, ())) if gated_tools is not None else ()
        objects.extend(
            connector_render.render(
                release=release,
                agent=agent,
                namespace=namespace,
                app_name=app_name,
                connector=name,
                spec=spec,
                secret_name=secret_name,
                proxy=proxy,
                gated_tools=tools,
                grant_store=grant_store if proxy is not None else None,
                service_account=(service_accounts or {}).get(name),
                proof=(proofs or {}).get(name),
            )
        )
    if install.enabled and CONNECTOR_NAME in connectors.connectors:
        pin_server_command(objects, install)
    if priority_class:
        for obj in objects:
            if obj.get("kind") == "Deployment":
                obj["spec"]["template"]["spec"]["priorityClassName"] = priority_class
    return objects


def owned_secret_keys(connectors: ConnectorsFile) -> list[str]:
    """Declared secrets whose VALUE the caller must supply (#1163).

    Excludes any that reference a Secret provisioned out of band: resolving
    those would defeat the purpose, and the caller may well not have access to
    them -- which is exactly why the reference form exists (ADR-0090).
    """

    keys: list[str] = []
    for spec in connectors.connectors.values():
        for name in spec.resolved_secrets():
            if name not in keys:
                keys.append(name)
    return sorted(keys)


def connector_mcp_entries(
    connectors: ConnectorsFile, *, release: str, agent: str, namespace: str
) -> dict[str, Any]:
    """The `.mcp.json` entries for declared connectors, keyed by name.

    Derived from the Service the manifests define, so an author never writes a
    URL that resolves in one tier and not another.
    """

    return {
        name: connector_render.mcp_entry(release, agent, namespace, name, spec)
        for name, spec in sorted(connectors.connectors.items())
    }


def _collect_text_files(root: Path) -> list[tuple[str, str]]:
    """The bundle's known text files as (bundle-relative posix path, content).

    Deliberately an allowlist of the bundle's structured text surfaces -- the
    manifest, `.mcp.json`, skill docs, agent definitions, and the .json and .md
    files directly under evals/ -- so binaries and other files are skipped, not
    just filtered by a guessed encoding. It is for display only: it is not the
    whole bundle, so never build an archive from it (``apply_skill_edits`` does
    that from the stored bytes). Paths are relative to the bundle root and posix
    so the UI reads a stable shape.
    """

    candidates: list[Path] = []
    for fixed in MANIFEST_LOCATIONS:
        if (root / fixed).is_file():
            candidates.append(root / fixed)
    for pattern in (".mcp.json", "evals/*.json", "evals/*.md"):
        candidates.extend(p for p in root.glob(pattern) if p.is_file())
    candidates.extend(p for p in root.glob("skills/**/SKILL.md") if p.is_file())
    candidates.extend(p for p in root.glob("agents/*.md") if p.is_file())

    files: list[tuple[str, str]] = []
    for path in candidates:
        try:
            content = path.read_text("utf-8")
        except UnicodeDecodeError:
            continue
        files.append((path.relative_to(root).as_posix(), content))
    return sorted(files, key=lambda item: item[0])


def read_bundle_text_files(
    data: bytes,
    *,
    max_uncompressed_bytes: int = DEFAULT_MAX_UNCOMPRESSED_BYTES,
    max_compression_ratio: float = DEFAULT_MAX_COMPRESSION_RATIO,
    max_members: int = DEFAULT_MAX_MEMBERS,
) -> list[tuple[str, str]]:
    """Extract an archive's bytes and return its known text files.

    Mirrors the upload path (detect -> extract into a temp dir, guarding path
    traversal -> unwrap to the bundle root) but reads the text surfaces instead of
    validating. Returns (path, content) pairs; the caller shapes the response.
    The caps default to ``plugin_format``'s generous fallbacks; the router passes
    the operator-configured ``Settings`` values so this path honors the same
    bounds as ingestion (#815) rather than the library defaults.
    """

    with tempfile.TemporaryDirectory() as tmp:
        dest = Path(tmp)
        safe_extract(
            data,
            dest,
            max_uncompressed_bytes=max_uncompressed_bytes,
            max_compression_ratio=max_compression_ratio,
            max_members=max_members,
        )
        return _collect_text_files(bundle_root(dest))


class BundleEditRefused(Exception):
    """An edit names a path the console's skill editor may not change."""


# An archive may hold a path more than once; the last one wins when it is unpacked.
# An edited path is written once, or a small edit could grow with every repeat.
def _rewrite_zip(data: bytes, replaced: Mapping[str, bytes], out: io.BytesIO) -> None:
    with zipfile.ZipFile(io.BytesIO(data)) as src, zipfile.ZipFile(out, "w") as dst:
        dst.comment = src.comment
        written: set[str] = set()
        for old in src.infolist():
            name = posixpath.normpath(old.filename)
            if name in written:
                continue
            new = zipfile.ZipInfo(old.filename, old.date_time)
            new.compress_type = old.compress_type
            new.create_system = old.create_system
            new.external_attr = old.external_attr
            new.internal_attr = old.internal_attr
            new.extra, new.comment = old.extra, old.comment
            edit = replaced.get(name)
            if edit is not None:
                written.add(name)
            dst.writestr(new, src.read(old) if edit is None else edit)


def _rewrite_tar(
    data: bytes, replaced: Mapping[str, bytes], out: io.BytesIO, *, gzipped: bool
) -> None:
    with (
        tarfile.open(fileobj=io.BytesIO(data), mode="r:*") as src,
        tarfile.open(
            fileobj=out, mode="w:gz" if gzipped else "w:", pax_headers=src.pax_headers
        ) as dst,
    ):
        # What the writer put at the front; a later archive wide record changes
        # src.pax_headers, and goes to each member it applies to instead.
        shared = dict(src.pax_headers)
        written: set[str] = set()
        for old in src:
            name = posixpath.normpath(old.name)
            if name in written:
                continue
            new = tarfile.TarInfo(old.name)
            new.type = tarfile.DIRTYPE if old.isdir() else tarfile.REGTYPE
            new.mode, new.mtime, new.size = old.mode, old.mtime, old.size
            new.uid, new.gid, new.uname, new.gname = old.uid, old.gid, old.uname, old.gname
            # The writer sets a size record when one is needed, a sparse file is
            # written out in full, and the archive wide records are written once.
            new.pax_headers = {
                key: value
                for key, value in old.pax_headers.items()
                if key != "size"
                and not key.startswith("GNU.sparse.")
                and shared.get(key) != value
            }
            edit = replaced.get(name)
            if edit is None:
                dst.addfile(new, src.extractfile(old))
            else:
                written.add(name)
                new.size = len(edit)
                dst.addfile(new, io.BytesIO(edit))


def apply_skill_edits(
    data: bytes,
    edits: Mapping[str, str],
    *,
    max_uncompressed_bytes: int = DEFAULT_MAX_UNCOMPRESSED_BYTES,
    max_compression_ratio: float = DEFAULT_MAX_COMPRESSION_RATIO,
    max_members: int = DEFAULT_MAX_MEMBERS,
) -> bytes:
    """Return the stored archive ``data`` with the edited skill docs replaced.

    ``edits`` maps a bundle relative path to its new text. A path is accepted only
    when it is exactly a ``SKILL.md`` that ``read_bundle_text_files`` lists for
    these bytes, so a new file, any other file and a traversal all raise
    ``BundleEditRefused``. Every other member is copied from the archive itself,
    not from an extracted tree, because extracting a zip loses its file modes. The
    archive format is kept. The caller validates the result like an upload.
    """

    with tempfile.TemporaryDirectory() as tmp:
        dest = Path(tmp)
        safe_extract(
            data,
            dest,
            max_uncompressed_bytes=max_uncompressed_bytes,
            max_compression_ratio=max_compression_ratio,
            max_members=max_members,
        )
        root = bundle_root(dest)
        prefix = root.relative_to(dest).as_posix()
        editable = {
            path
            for path, _ in _collect_text_files(root)
            if posixpath.basename(path) == "SKILL.md"
        }
    refused = sorted(set(edits) - editable)
    if refused:
        raise BundleEditRefused(
            "only the SKILL.md files of the deployed bundle can be edited here, not "
            + ", ".join(repr(path) for path in refused)
        )

    replaced = {
        posixpath.normpath(f"{prefix}/{path}"): text.encode("utf-8")
        for path, text in edits.items()
    }
    out = io.BytesIO()
    extension, _ = detect_format(data)
    if extension == ".zip":
        _rewrite_zip(data, replaced, out)
    else:
        _rewrite_tar(data, replaced, out, gzipped=extension == ".tar.gz")
    return out.getvalue()
