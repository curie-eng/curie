"""Both factory reviewer roles run on the configured reviewer model (#5373, AC 3).

The dark factory's ``plan-reviewer`` and ``diff-reviewer`` declare ``model:
opus``. The CLI resolves that alias through ``ANTHROPIC_DEFAULT_OPUS_MODEL``
(https://code.claude.com/docs/en/env-vars), which personal mode must set from
the explicit ``reviewer_model`` and from nothing else. These cases build a
bundle from the real role files, read at test time from
``examples/dark-factory/agents/`` and never changed here, and drive the real
bundled CLI through ``SessionRunner``.

The scripted stand-in makes the implementer call each role the way the
``implement-issue`` skill does (``Agent`` with ``subagent_type
dark-factory:<role>`` and ``run_in_background: false``), answers each role with
a verdict, then ends the turn. Each request is attributed to its role by the
role file's own first body line in the request's system text.

Ambient service defaults conflict on purpose: the process env carries a
different ``ANTHROPIC_DEFAULT_OPUS_MODEL``, a service ``CURIE_CREDENTIALS`` and a
service ``ANTHROPIC_API_KEY``. For two different explicit reviewer models, each
role's native request must carry that model, the implementer its own model,
and every request the owner grant alone.

Subagent model routing can replace a role's ``model:`` without touching the
alias. Observed on CLI 2.1.301 with these role files:
``CLAUDE_CODE_SUBAGENT_MODEL_FORCE=1`` with ``CLAUDE_CODE_SUBAGENT_MODEL=<id>``
runs every role on ``<id>``; ``CLAUDE_CODE_SUBAGENT_MODEL_FORCE=1`` alone makes
each role inherit the implementer's model; ``CLAUDE_CODE_SUBAGENT_MODEL`` alone
changes nothing; and an ``availableModels`` that leaves the role's model out
makes it inherit the implementer's model. The service controls exercise these
routes through the installation env and user settings. Personal mode removes
the env routes (D5), and both modes refuse workspace settings that reroute a
role (D2, D3). The workflow sibling
``CLAUDE_CODE_WORKFLOW_SUBAGENT_MODEL`` did not change an ``Agent`` role's model
on CLI 2.1.301, so it is pinned by the classifier, the env readback and the
settings refusals in ``test_personal_claude_auth.py`` instead.
"""

from __future__ import annotations

import datetime
import json
import os
import subprocess
import sys
from collections.abc import Callable, Iterator, Mapping
from pathlib import Path

import anyio
import pytest
from aci_protocol import SessionStatus
from curie_runner import personal_auth
from curie_runner.adapter import (
    ClaudeAgentSession,
    build_structured_resume,
    model_message_to_conversation,
)
from curie_runner.history import ConversationMessage, HarnessReplayState
from curie_runner.personal_auth import AUTH_MODE_ENV, AuthMode, WorkspaceSettingsRefusedError
from personal_auth_support import (
    FORCED_SUBAGENT_MODEL,
    IMPLEMENTER_MARKER,
    IMPLEMENTER_MODEL,
    OWNER_GRANT,
    REVIEWER_MODEL,
    SERVICE_API_KEY,
    SERVICE_OAUTH,
    ErrorReply,
    Installation,
    RecordedRequest,
    Reply,
    Responder,
    TextReply,
    ToolCall,
    assert_cli_never_started,
    assert_owner_grant_only,
    connect_session,
    installed,
    requires_cli,
    run_turn,
    wire_session,
    write_bundle,
    write_json,
)

_FACTORY = Path(__file__).resolve().parents[2] / "examples" / "dark-factory"
_ROLES = ("plan-reviewer", "diff-reviewer")
# Ambient defaults no personal session may use.
_AMBIENT_OPUS_DEFAULT = "claude-opus-4-1-20250805"
# The env route that replaces a role's ``model:`` (observed, see the docstring).
_FORCING = {
    "CLAUDE_CODE_SUBAGENT_MODEL_FORCE": "1",
    "CLAUDE_CODE_SUBAGENT_MODEL": FORCED_SUBAGENT_MODEL,
}


@pytest.fixture(autouse=True)
def managed_dir(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """An empty stand-in for ``/etc/claude-code``.

    Tests cannot write ``/etc/claude-code``, and a host policy there must not
    decide these cases. ``test_personal_claude_live.py`` proves the real path.
    """

    path = tmp_path / "managed"
    path.mkdir()
    monkeypatch.setattr(personal_auth, "MANAGED_SETTINGS_DIR", path)
    return path


@pytest.fixture
def install(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[Installation]:
    with installed(tmp_path, monkeypatch) as installation:
        yield installation


def _role_text(role: str) -> str:
    return (_FACTORY / "agents" / f"{role}.md").read_text(encoding="utf-8")


def _first_body_line(text: str) -> str:
    """The first line after the role file's frontmatter."""

    _, _, body = text.split("---", 2)
    return next(line for line in body.splitlines() if line.strip())


def _plugin_name() -> str:
    manifest = json.loads((_FACTORY / ".claude-plugin" / "plugin.json").read_text("utf-8"))
    name = manifest["name"]
    assert isinstance(name, str)
    return name


class _ReviewScript:
    """The implementer calls each role in turn, each role approves, then the turn ends."""

    def __init__(self, plugin: str) -> None:
        self.subagent_types = [f"{plugin}:{role}" for role in _ROLES]
        self.role_lines = {role: _first_body_line(_role_text(role)) for role in _ROLES}

    def role_of(self, request: RecordedRequest) -> str:
        if IMPLEMENTER_MARKER in request.system:
            return "implementer"
        for role, line in self.role_lines.items():
            if line in request.system:
                return role
        return "unattributed"

    def __call__(self, request: RecordedRequest) -> Reply:
        role = self.role_of(request)
        if role == "implementer":
            done = len(request.tool_results())
            if done < len(self.subagent_types):
                subagent_type = self.subagent_types[done]
                return ToolCall(
                    "Agent",
                    {
                        "subagent_type": subagent_type,
                        "description": f"Review round {done + 1}",
                        "prompt": "Review the change for issue 1.",
                        "run_in_background": False,
                    },
                    f"toolu_review_{done + 1}",
                )
            return TextReply("done")
        if role in _ROLES:
            return TextReply(f"REVIEWER: {role}\nVERDICT: approve")
        return TextReply("done")


def _review_bundle(install: Installation) -> tuple[str, _ReviewScript]:
    plugin = _plugin_name()
    bundle = write_bundle(
        install.root / "bundle",
        name=plugin,
        agents={f"{role}.md": _role_text(role) for role in _ROLES},
    )
    script = _ReviewScript(plugin)
    install.proxy.responder = script
    return bundle, script


def _review_turn(
    install: Installation,
    *,
    reviewer_model: str,
    explicit_env: Mapping[str, str] | None = None,
    respond: Callable[[_ReviewScript], Responder] | None = None,
) -> tuple[_ReviewScript, dict[str, list[RecordedRequest]]]:
    """One implementer turn that calls both roles; the model requests by role.

    ``respond`` wraps the review script when a case changes some answers.
    """

    bundle, script = _review_bundle(install)
    if respond is not None:
        install.proxy.responder = respond(script)
    outcome = run_turn(
        wire_session(
            install,
            reviewer_model=reviewer_model,
            plugin_dir=bundle,
            max_turns=8,
            explicit_env=explicit_env,
        )
    )
    assert outcome.final.status is SessionStatus.DONE, outcome.errors
    by_role: dict[str, list[RecordedRequest]] = {}
    for request in install.proxy.model_requests():
        by_role.setdefault(script.role_of(request), []).append(request)
    assert sorted(by_role) == sorted(["implementer", *_ROLES]), sorted(by_role)
    # Both verdicts came back to the implementer, so each role finished in turn.
    returned = by_role["implementer"][-1].tool_result_text()
    for role in _ROLES:
        assert f"REVIEWER: {role}" in returned, f"the {role} verdict never returned"
    return script, by_role


def _role_models(by_role: Mapping[str, list[RecordedRequest]]) -> dict[str, set[str | None]]:
    return {role: {request.model for request in by_role[role]} for role in ("implementer", *_ROLES)}


def _personal(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv(AUTH_MODE_ENV, "personal")
    monkeypatch.setenv("CLAUDE_CODE_OAUTH_TOKEN", OWNER_GRANT)


@requires_cli
@pytest.mark.parametrize("reviewer_model", ["claude-opus-5-5", "claude-fable-5-1"])
def test_both_reviewer_roles_use_the_configured_model_and_the_owner_grant(
    install: Installation, monkeypatch: pytest.MonkeyPatch, reviewer_model: str
) -> None:
    _personal(monkeypatch)
    monkeypatch.setenv("ANTHROPIC_DEFAULT_OPUS_MODEL", _AMBIENT_OPUS_DEFAULT)
    monkeypatch.setenv("CURIE_CREDENTIALS", SERVICE_OAUTH)
    monkeypatch.setenv("ANTHROPIC_API_KEY", SERVICE_API_KEY)

    script, by_role = _review_turn(install, reviewer_model=reviewer_model)

    # The CLI names a plugin agent ``<plugin>:<file stem>``, the name the
    # implement-issue skill passes as subagent_type (observed on CLI 2.1.301 in
    # the implementer's agent listing).
    listing = json.dumps(by_role["implementer"][0].body)
    for subagent_type in script.subagent_types:
        assert subagent_type in listing, f"the CLI does not list {subagent_type}"
    for role in _ROLES:
        assert len(by_role[role]) == 1, f"{role} sent {len(by_role[role])} requests"
    assert _role_models(by_role) == {
        "implementer": {IMPLEMENTER_MODEL},
        **{role: {reviewer_model} for role in _ROLES},
    }
    assert_owner_grant_only(install.proxy)


# --- D5: subagent model forcing in the env -------------------------------------------------


@requires_cli
@pytest.mark.parametrize("source", ["inherited", "options-env"])
def test_subagent_model_forcing_reroutes_both_reviewer_roles_in_service_mode(
    install: Installation, monkeypatch: pytest.MonkeyPatch, source: str
) -> None:
    # The positive control for the case below: mode absent, the same explicit
    # reviewer, so only the forcing differs from the configured route.
    monkeypatch.setenv("CLAUDE_CODE_OAUTH_TOKEN", OWNER_GRANT)
    explicit: dict[str, str] | None = None
    if source == "inherited":
        for name, value in _FORCING.items():
            monkeypatch.setenv(name, value)
    else:
        explicit = dict(_FORCING)

    _, by_role = _review_turn(install, reviewer_model=REVIEWER_MODEL, explicit_env=explicit)

    assert _role_models(by_role) == {
        "implementer": {IMPLEMENTER_MODEL},
        **{role: {FORCED_SUBAGENT_MODEL} for role in _ROLES},
    }


@requires_cli
@pytest.mark.parametrize("source", ["inherited", "options-env"])
def test_personal_mode_removes_subagent_model_forcing(
    install: Installation, monkeypatch: pytest.MonkeyPatch, source: str
) -> None:
    _personal(monkeypatch)
    explicit: dict[str, str] | None = None
    if source == "inherited":
        for name, value in _FORCING.items():
            monkeypatch.setenv(name, value)
    else:
        explicit = dict(_FORCING)

    _, by_role = _review_turn(install, reviewer_model=REVIEWER_MODEL, explicit_env=explicit)

    assert _role_models(by_role) == {
        "implementer": {IMPLEMENTER_MODEL},
        **{role: {REVIEWER_MODEL} for role in _ROLES},
    }
    assert_owner_grant_only(install.proxy)


# --- D2, D3: workspace settings that reroute a reviewer role ---------------------------------
#
# Project and local settings (``<cwd>/.claude/settings.json`` and
# ``settings.local.json``, ADR 0189) are agent writable. Each case maps the
# settings files to the model the control observes on both roles.

# Each case maps the settings files to the models the control observes: the
# implementer's, then both roles'.
REROUTING_SETTINGS: dict[str, tuple[dict[str, object], str, str]] = {
    "env-subagent-model-force": (
        {"settings.json": {"env": _FORCING}},
        IMPLEMENTER_MODEL,
        FORCED_SUBAGENT_MODEL,
    ),
    "local-env-subagent-model-force": (
        {"settings.local.json": {"env": _FORCING}},
        IMPLEMENTER_MODEL,
        FORCED_SUBAGENT_MODEL,
    ),
    "env-subagent-model-force-alone": (
        {"settings.json": {"env": {"CLAUDE_CODE_SUBAGENT_MODEL_FORCE": "1"}}},
        IMPLEMENTER_MODEL,
        IMPLEMENTER_MODEL,
    ),
    # Observed on CLI 2.1.301: a role whose model is not in the allowlist
    # inherits the parent's model ("Subagent model ... is not in the
    # availableModels allowlist; ... inheriting the parent model instead").
    "available-models": (
        {"settings.json": {"availableModels": [IMPLEMENTER_MODEL]}},
        IMPLEMENTER_MODEL,
        IMPLEMENTER_MODEL,
    ),
    # Observed on CLI 2.1.301 on the first-party endpoint: ``modelOverrides``
    # rewrites the outgoing request model of whichever role resolves to a mapped
    # ID, and an ``availableModels`` that lists both configured models does not
    # stop it. Workspace ``modelOverrides`` was already refused; these cases are
    # also the CLI-side control for the managed ``modelOverrides`` refusals in
    # test_personal_claude_auth.py, since the pinned CLI reads managed policy
    # only at /etc/claude-code.
    "model-overrides-reviewer": (
        {"settings.json": {"modelOverrides": {REVIEWER_MODEL: FORCED_SUBAGENT_MODEL}}},
        IMPLEMENTER_MODEL,
        FORCED_SUBAGENT_MODEL,
    ),
    "model-overrides-reviewer-with-allowlist": (
        {
            "settings.json": {
                "availableModels": [IMPLEMENTER_MODEL, REVIEWER_MODEL],
                "modelOverrides": {REVIEWER_MODEL: FORCED_SUBAGENT_MODEL},
            }
        },
        IMPLEMENTER_MODEL,
        FORCED_SUBAGENT_MODEL,
    ),
    "local-model-overrides-implementer": (
        {"settings.local.json": {"modelOverrides": {IMPLEMENTER_MODEL: FORCED_SUBAGENT_MODEL}}},
        FORCED_SUBAGENT_MODEL,
        REVIEWER_MODEL,
    ),
}


def _plant_workspace(install: Installation, files: Mapping[str, object]) -> None:
    for name, content in files.items():
        write_json(install.workspace / ".claude" / name, content)


@requires_cli
@pytest.mark.parametrize("case", list(REROUTING_SETTINGS))
def test_rerouting_user_settings_are_live_in_service_mode(
    install: Installation, monkeypatch: pytest.MonkeyPatch, case: str
) -> None:
    files, implementer, roles = REROUTING_SETTINGS[case]
    monkeypatch.setenv("CLAUDE_CODE_OAUTH_TOKEN", OWNER_GRANT)
    content, = files.values()
    write_json(install.home / ".claude" / "settings.json", content)

    _, by_role = _review_turn(install, reviewer_model=REVIEWER_MODEL)

    assert _role_models(by_role) == {
        "implementer": {implementer},
        **{role: {roles} for role in _ROLES},
    }


@pytest.mark.parametrize("case", list(REROUTING_SETTINGS))
@pytest.mark.parametrize("mode", list(AuthMode))
def test_rerouting_workspace_settings_are_refused_before_the_cli_starts(
    install: Installation, monkeypatch: pytest.MonkeyPatch, case: str, mode: AuthMode
) -> None:
    files, _, _ = REROUTING_SETTINGS[case]
    monkeypatch.setenv(AUTH_MODE_ENV, mode.value)
    monkeypatch.setenv("CLAUDE_CODE_OAUTH_TOKEN", OWNER_GRANT)
    _plant_workspace(install, files)
    bundle, _ = _review_bundle(install)
    wiring = wire_session(install, reviewer_model=REVIEWER_MODEL, plugin_dir=bundle, max_turns=8)

    with pytest.raises(WorkspaceSettingsRefusedError):
        connect_session(wiring)

    assert_cli_never_started(install.proxy)


@requires_cli
def test_workspace_settings_without_a_rerouting_key_still_run_both_reviewers(
    install: Installation, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Inert settings keep both roles on the configured reviewer model.
    _personal(monkeypatch)
    _plant_workspace(
        install,
        {
            "settings.json": {"showTurnDuration": False},
            "settings.local.json": {"spinnerTipsEnabled": False},
        },
    )

    _, by_role = _review_turn(install, reviewer_model=REVIEWER_MODEL)

    assert _role_models(by_role) == {
        "implementer": {IMPLEMENTER_MODEL},
        **{role: {REVIEWER_MODEL} for role in _ROLES},
    }
    assert_owner_grant_only(install.proxy)


@requires_cli
def test_a_managed_allowlist_naming_both_models_keeps_both_roles_on_the_reviewer(
    install: Installation, monkeypatch: pytest.MonkeyPatch, managed_dir: Path
) -> None:
    # Liveness for the managed ``availableModels``, ``modelOverrides`` and
    # ``deniedModels`` refusals in test_personal_claude_auth.py (an empty
    # mapping and an empty deny list are allowed).
    # The pinned CLI reads managed policy only at /etc/claude-code, so this
    # proves the guard's decision offline; the CLI-side effect of an allowlist
    # or a mapping is the user settings control above.
    _personal(monkeypatch)
    write_json(
        managed_dir / "managed-settings.json",
        {
            "availableModels": [IMPLEMENTER_MODEL, REVIEWER_MODEL, FORCED_SUBAGENT_MODEL],
            "modelOverrides": {},
            "deniedModels": [],
        },
    )

    _, by_role = _review_turn(install, reviewer_model=REVIEWER_MODEL)

    assert _role_models(by_role) == {
        "implementer": {IMPLEMENTER_MODEL},
        **{role: {REVIEWER_MODEL} for role in _ROLES},
    }
    assert_owner_grant_only(install.proxy)


# --- fallbackModel ------------------------------------------------------------
#
# The CLI's settings schema (CLI 2.1.301 binary): ``fallbackModel`` is "Fallback
# model(s) tried in order when the primary model is overloaded or unavailable",
# and subagents inherit it. Observed on CLI 2.1.301 with these role files: a
# reviewer request answered 404 ``not_found_error`` is retried once on the
# fallback model; one answered 529 ``overloaded_error`` is retried on the
# reviewer model until three have failed, then sent on the fallback model.

_FALLBACK_ERRORS = {
    "model-not-found": ErrorReply(404, "not_found_error", f"model: {REVIEWER_MODEL}"),
    "overloaded": ErrorReply(529, "overloaded_error", "Overloaded"),
}
_FALLBACK_SETTINGS = {
    "project": {"settings.json": {"fallbackModel": [FORCED_SUBAGENT_MODEL]}},
    "local": {"settings.local.json": {"fallbackModel": [FORCED_SUBAGENT_MODEL]}},
}


def _fail_reviewer_model(error: ErrorReply) -> Callable[[_ReviewScript], Responder]:
    """Every reviewer-role request on the configured reviewer model gets ``error``."""

    def wrap(script: _ReviewScript) -> Responder:
        def respond(request: RecordedRequest) -> Reply:
            if script.role_of(request) in _ROLES and request.model == REVIEWER_MODEL:
                return error
            return script(request)

        return respond

    return wrap


@requires_cli
@pytest.mark.parametrize("error", list(_FALLBACK_ERRORS))
def test_a_user_fallback_model_takes_over_a_failed_reviewer_request_in_service_mode(
    install: Installation, monkeypatch: pytest.MonkeyPatch, error: str
) -> None:
    monkeypatch.setenv("CLAUDE_CODE_OAUTH_TOKEN", OWNER_GRANT)
    write_json(
        install.home / ".claude" / "settings.json", _FALLBACK_SETTINGS["project"]["settings.json"]
    )

    _, by_role = _review_turn(
        install,
        reviewer_model=REVIEWER_MODEL,
        respond=_fail_reviewer_model(_FALLBACK_ERRORS[error]),
    )

    assert _role_models(by_role)["implementer"] == {IMPLEMENTER_MODEL}
    for role in _ROLES:
        *failed, answered = [request.model for request in by_role[role]]
        assert failed and set(failed) == {REVIEWER_MODEL}, f"{role} sent {failed}"
        assert answered == FORCED_SUBAGENT_MODEL, f"{role} fell back to {answered}"


@pytest.mark.parametrize("settings", list(_FALLBACK_SETTINGS))
@pytest.mark.parametrize("mode", list(AuthMode))
def test_a_workspace_fallback_model_is_refused_before_the_cli_starts(
    install: Installation, monkeypatch: pytest.MonkeyPatch, settings: str, mode: AuthMode
) -> None:
    monkeypatch.setenv(AUTH_MODE_ENV, mode.value)
    monkeypatch.setenv("CLAUDE_CODE_OAUTH_TOKEN", OWNER_GRANT)
    _plant_workspace(install, _FALLBACK_SETTINGS[settings])
    bundle, _ = _review_bundle(install)
    wiring = wire_session(install, reviewer_model=REVIEWER_MODEL, plugin_dir=bundle, max_turns=8)

    with pytest.raises(WorkspaceSettingsRefusedError):
        connect_session(wiring)

    assert_cli_never_started(install.proxy)


# --- ADR 0278 section 5: reviewer context isolation (#5592) ---------------------------------
#
# Only the implementer applies the requester's coding instructions. These cases
# give the implementer a system prompt carrying a requester section and user
# text of its own, then drive both reviewer roles through the real bundled CLI on
# a fresh session, a native resume and a portable replay whose native checkpoint
# was dropped. Every reviewer request must carry its role file and the control
# token the review gate hook delivered in its rewritten prompt, and nothing that
# exists only in the implementer's system prompt or transcript. The implementer's
# own requests carry every canary, which is the proof this test would see a leak.

_SECTION_CANARY = "REQUESTER-CANARY-7f3c: prefer early returns over nested branches."
_PRIOR_CANARY = "PRIOR-TURN-CANARY-41d9"
_TURN_CANARY = "THIS-TURN-CANARY-c02e"
_CONTROL = "REVIEW-CONTROL-TOKEN-9a1b"
_REVIEW_GATE = _FACTORY / "hooks" / "review_gate.py"
_CONTRACT = _FACTORY / "verification" / "contract.md"
_ISSUE_READ = "mcp__curie__get_issue"


def _implementer_prompt(section: str) -> str:
    return f"{IMPLEMENTER_MARKER}\n\n{section}"


def _git(cwd: Path, *args: str) -> None:
    subprocess.run(
        [
            "git",
            "-c",
            "user.email=factory@example.com",
            "-c",
            "user.name=Factory Test",
            "-c",
            "commit.gpgsign=false",
            *args,
        ],
        cwd=cwd,
        env={k: v for k, v in os.environ.items() if not k.startswith("GIT_")},
        check=True,
        capture_output=True,
    )


class _ReviewGate:
    """The factory's real review gate hook, driven over its stdin contract.

    It rewrites each reviewer call the way the bundle's PreToolUse hook does in
    a pod: the verification contract appended, and for the diff reviewer the
    ``CANDIDATE:`` block naming the rendered patch.
    """

    def __init__(self, root: Path, workspace: Path) -> None:
        self.workspace = workspace
        self.env = {
            **{
                k: v
                for k, v in os.environ.items()
                if not k.startswith("GIT_") and k not in ("CURIE_SESSION_ID",)
            },
            "DARK_FACTORY_STATE_DIR": str(root / "review-state"),
            "DARK_FACTORY_PROGRESS_LOG": str(root / "review-progress.log"),
        }

    def send(self, event: str, **fields: object) -> dict[str, object] | None:
        payload = {
            "session_id": "review-isolation",
            "hook_event_name": event,
            "cwd": str(self.workspace),
            **fields,
        }
        done = subprocess.run(
            [sys.executable, str(_REVIEW_GATE)],
            input=json.dumps(payload),
            capture_output=True,
            text=True,
            env=self.env,
            check=True,
        )
        return json.loads(done.stdout) if done.stdout.strip() else None

    def rewritten_prompts(self, plugin: str) -> dict[str, str]:
        """Each role's prompt after the hook's PreToolUse rewrite."""

        deadline = (
            datetime.datetime.now(datetime.UTC).replace(microsecond=0) + datetime.timedelta(hours=2)
        ).isoformat()
        self.send("UserPromptSubmit", prompt="Implement the issue.")
        issue = {
            "issue": "#1",
            "url": "https://github.com/example/repo/issues/1",
            "ticket": "example",
            "execution_deadline": deadline,
            "execution_seconds": 7200,
        }
        self.send(
            "PostToolUse",
            tool_name=_ISSUE_READ,
            tool_input={},
            tool_response=[{"type": "text", "text": json.dumps(issue)}],
        )
        prompts: dict[str, str] = {}
        for role in _ROLES:
            kind = f"{plugin}:{role}"
            out = self.send(
                "PreToolUse",
                tool_name="Agent",
                tool_input={
                    "subagent_type": kind,
                    "description": role,
                    "prompt": f"Review the change for issue 1. {_CONTROL}",
                },
            )
            assert isinstance(out, dict), out
            decision = out["hookSpecificOutput"]
            assert isinstance(decision, dict) and decision["permissionDecision"] == "allow", out
            updated = decision["updatedInput"]
            assert isinstance(updated, dict)
            prompts[role] = str(updated["prompt"])
            self.send(
                "PostToolUse",
                tool_name="Agent",
                tool_input=updated,
                tool_response={
                    "content": [{"type": "text", "text": f"REVIEWER: {role}\nVERDICT: APPROVE"}]
                },
            )
            if role == "plan-reviewer":
                # A change for the diff reviewer's candidate to render.
                (self.workspace / "notes.txt").write_text("changed\n", encoding="utf-8")
        return prompts


class _IsolationScript(_ReviewScript):
    """Primes one implementer turn, then calls each role with the hook's prompt."""

    def __init__(self, plugin: str, prompts: Mapping[str, str]) -> None:
        super().__init__(plugin)
        self.prompts = dict(prompts)
        self.priming = False

    def __call__(self, request: RecordedRequest) -> Reply:
        role = self.role_of(request)
        if role == "implementer":
            if self.priming:
                return TextReply("primed")
            done = len(request.tool_results())
            if done < len(_ROLES):
                return ToolCall(
                    "Agent",
                    {
                        "subagent_type": self.subagent_types[done],
                        "description": f"Review round {done + 1}",
                        "prompt": self.prompts[_ROLES[done]],
                        "run_in_background": False,
                    },
                    f"toolu_review_{done + 1}",
                )
            return TextReply("done")
        if role in _ROLES:
            return TextReply(f"REVIEWER: {role}\nVERDICT: APPROVE")
        return TextReply("done")


def _prime(
    install: Installation, script: _IsolationScript, bundle: str, system_prompt: str
) -> tuple[list[ConversationMessage], HarnessReplayState | None]:
    """One earlier implementer turn; its portable messages and native checkpoint."""

    resume = build_structured_resume(
        (), curie_session_id=_ISOLATION_SESSION, cwd=str(install.workspace)
    )
    wiring = wire_session(
        install,
        reviewer_model=REVIEWER_MODEL,
        plugin_dir=bundle,
        system_prompt=system_prompt,
        resume=resume,
    )

    async def scenario() -> tuple[list[ConversationMessage], HarnessReplayState | None]:
        session = ClaudeAgentSession(wiring.options)
        await session.connect()
        try:
            await session.query(f"Start on the issue. {_PRIOR_CANARY}")
            messages = [
                projected
                for message in [m async for m in session.receive_turn()]
                if (projected := model_message_to_conversation(message)) is not None
            ]
            return messages, await session.export_replay_state()
        finally:
            await session.close()

    script.priming = True
    try:
        return anyio.run(scenario)
    finally:
        script.priming = False


_ISOLATION_SESSION = "curie-thread-review-isolation"
_ISOLATION_PATHS = ("fresh", "native-resume", "replay-without-checkpoint")


def _isolation_turn(
    install: Installation, path: str, section: str
) -> tuple[_IsolationScript, dict[str, list[RecordedRequest]]]:
    _git(install.workspace, "init", "-q")
    (install.workspace / "README.md").write_text("fixture\n", encoding="utf-8")
    _git(install.workspace, "add", "-A")
    _git(install.workspace, "commit", "-q", "-m", "init")
    plugin = _plugin_name()
    prompts = _ReviewGate(install.root, install.workspace).rewritten_prompts(plugin)
    bundle = write_bundle(
        install.root / "bundle",
        name=plugin,
        agents={f"{role}.md": _role_text(role) for role in _ROLES},
    )
    script = _IsolationScript(plugin, prompts)
    install.proxy.responder = script
    system_prompt = _implementer_prompt(section)
    resume = None
    if path != "fresh":
        prior, checkpoint = _prime(install, script, bundle, system_prompt)
        assert checkpoint is not None and checkpoint.kind == "checkpoint"
        prior_user = ConversationMessage(
            role="user", content=f"Start on the issue. {_PRIOR_CANARY}"
        )
        resume = build_structured_resume(
            (prior_user, *prior),
            curie_session_id=_ISOLATION_SESSION,
            cwd=str(install.workspace),
            harness_replay=checkpoint if path == "native-resume" else None,
            system_prompt=system_prompt,
        )
        assert resume.resume is not None
    primed = len(install.proxy.model_requests())
    outcome = run_turn(
        wire_session(
            install,
            reviewer_model=REVIEWER_MODEL,
            plugin_dir=bundle,
            max_turns=8,
            system_prompt=system_prompt,
            resume=resume,
        ),
        prompt=f"Implement the issue. {_TURN_CANARY}",
    )
    assert outcome.final.status is SessionStatus.DONE, outcome.errors
    by_role: dict[str, list[RecordedRequest]] = {}
    for request in install.proxy.model_requests()[primed:]:
        by_role.setdefault(script.role_of(request), []).append(request)
    assert sorted(by_role) == sorted(["implementer", *_ROLES]), sorted(by_role)
    return script, by_role


def _contract_line() -> str:
    return next(line for line in _CONTRACT.read_text("utf-8").splitlines() if line.strip())


@requires_cli
@pytest.mark.parametrize("path", _ISOLATION_PATHS)
def test_reviewer_requests_never_carry_the_implementer_context(
    install: Installation, monkeypatch: pytest.MonkeyPatch, path: str
) -> None:
    monkeypatch.setenv("CLAUDE_CODE_OAUTH_TOKEN", OWNER_GRANT)

    script, by_role = _isolation_turn(install, path, _SECTION_CANARY)

    implementer_only = [_SECTION_CANARY, IMPLEMENTER_MARKER, _TURN_CANARY, _PRIOR_CANARY]
    # Positive control: the implementer's own requests carry every canary the
    # reviewers must not, so a leak would be seen.
    first = by_role["implementer"][0]
    assert _SECTION_CANARY in first.system and IMPLEMENTER_MARKER in first.system
    implementer_body = json.dumps(first.body)
    assert _TURN_CANARY in implementer_body
    assert (_PRIOR_CANARY in implementer_body) is (path != "fresh")
    for role in _ROLES:
        assert by_role[role], f"{role} sent no request"
        for request in by_role[role]:
            body = json.dumps(request.body)
            assert script.role_lines[role] in request.system
            # The hook-rewritten prompt reached the reviewer: the control token
            # and the appended verification contract.
            assert _CONTROL in body, f"{role} never saw its own prompt"
            assert _contract_line() in body, f"{role} prompt was not the hook's rewrite"
            leaked = [token for token in implementer_only if token in body]
            assert leaked == [], f"{role} request on {path} carried {leaked}"
