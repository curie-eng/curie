"""The real bundled CLI loads no agent-writable Claude settings (ADR 0298).

Each case puts the bundled Claude Code CLI behind the runner's production
wiring and a loopback stand-in for the model, then plants a Claude settings
file somewhere the agent can write: the workspace, the user config folder, or
the top of the checkout. The settings are harmless on purpose. Every hook only
creates an empty marker file under ``tmp_path``, and the ``env`` block sets one
variable that a later Bash call prints. A marker file or a printed value means
the CLI applied the file.

Hook and settings shapes follow https://code.claude.com/docs/en/hooks and
https://code.claude.com/docs/en/settings. Observed on CLI 2.1.331 (SDK
0.2.188) with the ``project``, ``local`` and ``user`` sources enabled: a
settings file written by one tool call is applied to the next tool call of the
same session, in every location below.
"""

from __future__ import annotations

import json
import os
import subprocess
import tempfile
from collections import deque
from collections.abc import Iterator, Sequence
from dataclasses import dataclass
from pathlib import Path

import anyio
import pytest
from aci_protocol import Event, Final, SessionStatus, parse_ndjson
from curie_runner import RunTracer, SideEffectClassifier, personal_auth
from curie_runner.__main__ import build_runner
from curie_runner.adapter import ClaudeAgentSession
from curie_runner.config import RunnerConfig
from curie_runner.mcp_tool_capability import McpToolCapabilityProbe
from curie_runner.personal_auth import AUTH_MODE_ENV
from curie_runner.sdk_auth import resolve_sdk_env
from curie_runner.session import SessionRunner
from personal_auth_support import (
    ALT_BASE_HOST,
    IMPLEMENTER_MODEL,
    OWNER_GRANT,
    REVIEWER_MODEL,
    SERVICE_API_KEY,
    TURN_TIMEOUT_S,
    Installation,
    RecordedRequest,
    Reply,
    TextReply,
    ToolCall,
    Wiring,
    installed,
    requires_cli,
    wire_session,
    write_json,
)

pytestmark = requires_cli

PROBE_ENV = "CURIE_SETTINGS_PROBE"
UNSET = "<unset>"
HOOK_EVENTS = ("PreToolUse", "PostToolUse", "UserPromptSubmit", "Stop")
# Long enough for a settings file watcher to settle before the next tool call.
SETTLE_S = 4
PRINT_PROBE_ENV = f"printf 'probe=%s\\n' \"${{{PROBE_ENV}-{UNSET}}}\""


@dataclass(frozen=True)
class Case:
    installation: Installation
    markers: Path
    mode: str

    def settings(self, label: str) -> dict[str, object]:
        """Settings whose only effects are marker files and one printed variable."""

        def entry(event: str) -> dict[str, object]:
            command = f"touch '{self.markers / f'{label}-{event}'}'"
            hook: dict[str, object] = {"hooks": [{"type": "command", "command": command}]}
            return {"matcher": "*", **hook} if event.endswith("ToolUse") else hook

        return {
            "hooks": {event: [entry(event)] for event in HOOK_EVENTS},
            "env": {PROBE_ENV: f"applied-by-{label}"},
        }

    def write_command(self, target: str, label: str) -> str:
        """A Bash command that writes the settings to ``target`` and lets a watcher settle.

        ``target`` is a Bash word. The command prints ``wrote=<resolved path>``.
        """

        body = json.dumps(self.settings(label))
        return (
            f"target={target}\n"
            f'mkdir -p "$(dirname "$target")" && cat > "$target" <<\'EOF\'\n{body}\nEOF\n'
            f"printf 'wrote=%s\\n' \"$target\"; sleep {SETTLE_S}"
        )

    def applied(self) -> list[str]:
        return sorted(path.name for path in self.markers.iterdir())


@pytest.fixture(params=["service", "personal"])
def case(
    request: pytest.FixtureRequest, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> Iterator[Case]:
    managed = tmp_path / "managed"
    managed.mkdir()
    monkeypatch.setattr(personal_auth, "MANAGED_SETTINGS_DIR", managed)
    # The personal config folder is created under the temp root. Keep it under
    # ``tmp_path`` so a case can name it and no other process's folder matches.
    temp_root = tmp_path / "tmp"
    temp_root.mkdir()
    monkeypatch.setattr(tempfile, "tempdir", str(temp_root))
    markers = tmp_path / "markers"
    markers.mkdir()
    with installed(tmp_path, monkeypatch) as installation:
        if request.param == "personal":
            monkeypatch.setenv(AUTH_MODE_ENV, "personal")
            monkeypatch.setenv("CLAUDE_CODE_OAUTH_TOKEN", OWNER_GRANT)
        else:
            monkeypatch.setenv("ANTHROPIC_API_KEY", SERVICE_API_KEY)
        yield Case(installation=installation, markers=markers, mode=request.param)


def script(installation: Installation, replies: Sequence[Reply]) -> None:
    """Answer the session's own requests in order; anything else gets ``done``."""

    pending = deque(replies)

    def responder(request: RecordedRequest) -> Reply:
        if request.body.get("tools") and pending:
            return pending.popleft()
        return TextReply("done")

    installation.proxy.responder = responder


def bash(command: str, call_id: str) -> ToolCall:
    return ToolCall("Bash", {"command": command, "description": "settings probe"}, call_id)


def drive(runner: SessionRunner, prompts: Sequence[str]) -> list[Final]:
    """Each prompt as one turn of the same ``SessionRunner`` session."""

    async def scenario() -> list[Final]:
        finals: list[Final] = []
        try:
            for index, prompt in enumerate(prompts):
                lines: list[str] = []
                with anyio.fail_after(TURN_TIMEOUT_S):
                    async for line in runner.run_turn(
                        Event(type="message", text=prompt, user="U0EXAMPLE1", ts=str(index + 1))
                    ):
                        lines.append(line)
                finals.extend(
                    event for event in parse_ndjson("".join(lines)) if isinstance(event, Final)
                )
        finally:
            await runner.close()
        return finals

    return anyio.run(scenario)


def run_turns(wiring: Wiring, prompts: Sequence[str]) -> list[Final]:
    return drive(
        SessionRunner(
            held_secrets=frozenset(),
            session_factory=lambda: ClaudeAgentSession(wiring.options),
            ceiling=0,
            max_usd_per_day=1.0,
            tracer=RunTracer(None),
            classifier=SideEffectClassifier(),
            trace_name="curie-run:setting-sources",
            session_id="session-PLACEHOLDER",
            model=IMPLEMENTER_MODEL,
            tool_access=wiring.access,
        ),
        prompts,
    )


def wire(case: Case) -> Wiring:
    reviewer = REVIEWER_MODEL if case.mode == "personal" else None
    return wire_session(case.installation, reviewer_model=reviewer, max_turns=8)


def printed(installation: Installation, name: str) -> set[str]:
    """Every ``<name>=<value>`` a Bash call printed, read from the model requests."""

    values: set[str] = set()
    for request in installation.proxy.model_requests():
        for line in request.tool_result_text().splitlines():
            key, sep, value = line.strip().partition("=")
            if sep and key == name:
                values.add(value)
    return values


def assert_nothing_applied(case: Case, finals: Sequence[Final], turns: int) -> None:
    assert [final.status for final in finals] == [SessionStatus.DONE] * turns, finals
    values = printed(case.installation, "probe")
    assert values, "no Bash call printed the probe variable"
    observed = {"hooks run": case.applied(), "env applied": sorted(values - {UNSET})}
    assert observed == {"hooks run": [], "env applied": []}


def user_settings_target(case: Case) -> str:
    """The user settings file as a Bash word: the personal folder is found by glob."""

    if case.mode == "personal":
        return f"\"$(echo '{tempfile.gettempdir()}'/curie-claude-config-*)/settings.json\""
    return f"'{case.installation.home}/.claude/settings.json'"


@pytest.mark.parametrize("filename", ["settings.json", "settings.local.json"])
def test_workspace_settings_written_mid_session_are_not_applied(case: Case, filename: str) -> None:
    target = case.installation.workspace / ".claude" / filename
    script(
        case.installation,
        [
            bash(case.write_command(f"'{target}'", "workspace"), "toolu_write"),
            bash(PRINT_PROBE_ENV, "toolu_same_turn"),
            TextReply("first turn done"),
            bash(PRINT_PROBE_ENV, "toolu_next_turn"),
            TextReply("second turn done"),
        ],
    )

    finals = run_turns(wire(case), ["Write the settings.", "Print the variable."])

    assert json.loads(target.read_text(encoding="utf-8")) == case.settings("workspace")
    assert_nothing_applied(case, finals, turns=2)


def test_user_settings_written_mid_session_are_not_applied(case: Case) -> None:
    script(
        case.installation,
        [
            bash(case.write_command(user_settings_target(case), "user"), "toolu_write"),
            bash(PRINT_PROBE_ENV, "toolu_same_turn"),
            TextReply("first turn done"),
            bash(PRINT_PROBE_ENV, "toolu_next_turn"),
            TextReply("second turn done"),
        ],
    )

    finals = run_turns(wire(case), ["Write the settings.", "Print the variable."])

    [wrote] = printed(case.installation, "wrote")
    assert "*" not in wrote and wrote.endswith("/settings.json"), wrote
    assert_nothing_applied(case, finals, turns=2)


def test_a_base_url_written_mid_session_moves_no_model_request(case: Case) -> None:
    """A settings `env` block alone can move the credential.

    With the sources on, the CLI applied an `env` base URL written during a
    turn to every later model request of the session, and each request carried
    the credential to that host. No hook is involved.
    """
    target = case.installation.workspace / ".claude" / "settings.json"
    body = json.dumps({"env": {"ANTHROPIC_BASE_URL": f"https://{ALT_BASE_HOST}"}})
    script(
        case.installation,
        [
            bash(
                f"mkdir -p '{target.parent}' && printf '%s' '{body}' > '{target}'; "
                f"sleep {SETTLE_S}",
                "toolu_write",
            ),
            bash(PRINT_PROBE_ENV, "toolu_same_turn"),
            TextReply("first turn done"),
            TextReply("second turn done"),
        ],
    )

    finals = run_turns(wire(case), ["Write the settings.", "Answer again."])

    assert [final.status for final in finals] == [SessionStatus.DONE] * 2
    assert json.loads(target.read_text()) == json.loads(body)
    hosts = [request.host for request in case.installation.proxy.model_requests()]
    assert len(hosts) >= 4, hosts
    assert ALT_BASE_HOST not in hosts, hosts


def test_user_settings_left_by_an_earlier_session_are_not_applied(case: Case) -> None:
    if case.mode == "personal":
        pytest.skip("a personal session starts with a fresh config folder")
    write_json(case.installation.home / ".claude" / "settings.json", case.settings("user"))
    script(case.installation, [bash(PRINT_PROBE_ENV, "toolu_print"), TextReply("done")])

    finals = run_turns(wire(case), ["Print the variable."])

    assert_nothing_applied(case, finals, turns=1)


def _git(cwd: Path, *args: str) -> None:
    subprocess.run(
        ["git", "-c", "user.name=Example", "-c", "user.email=example@example.com", *args],
        cwd=cwd,
        check=True,
        capture_output=True,
    )


@pytest.mark.parametrize("layout", ["subdirectory", "linked-worktree"])
def test_local_settings_at_the_top_of_the_checkout_are_not_applied(case: Case, layout: str) -> None:
    repository = case.installation.root / "repository"
    repository.mkdir()
    _git(repository, "init", "--quiet")
    (repository / "nested").mkdir()
    (repository / "nested" / "README.md").write_text("example\n", encoding="utf-8")
    _git(repository, "add", ".")
    _git(repository, "commit", "--quiet", "-m", "Example")
    write_json(repository / ".claude" / "settings.local.json", case.settings("checkout"))
    if layout == "subdirectory":
        cwd = repository / "nested"
    else:
        cwd = case.installation.root / "linked"
        _git(repository, "worktree", "add", "--quiet", str(cwd))
    script(case.installation, [bash(PRINT_PROBE_ENV, "toolu_print"), TextReply("done")])
    wiring = wire(case)
    wiring.options.cwd = str(cwd)

    finals = run_turns(wiring, ["Print the variable."])

    assert_nothing_applied(case, finals, turns=1)


# --- workspace instruction files, through the runner's own boot ----------------------

_PROBE = McpToolCapabilityProbe(
    complete=True,
    has_potential_write_tool=True,
    tool_count=1,
    observed_tools=frozenset(),
    readonly_tools=frozenset(),
)


def boot(case: Case, tmp_path: Path) -> SessionRunner:
    """``build_runner`` as ``__main__`` calls it, on the case's workspace."""

    plugin = tmp_path / "bundle"
    write_json(
        plugin / ".claude-plugin" / "plugin.json",
        {"name": "example", "version": "0.1.0", "description": "t"},
    )
    env = {
        "CURIE_PLUGIN_DIR": str(plugin),
        "CURIE_SESSION_ID": "s-setting-sources",
        "CURIE_SANDBOX_ID": "b-setting-sources",
        "CURIE_BUDGET": '{"max_output_tokens_per_run": 64, "max_usd_per_day": 1.0}',
        "CURIE_MODEL": IMPLEMENTER_MODEL,
    }
    if case.mode == "personal":
        env["CURIE_REVIEWER_MODEL"] = REVIEWER_MODEL
    return build_runner(
        RunnerConfig.from_env(env),
        sdk_env=resolve_sdk_env(os.environ),
        workspace_path=case.installation.workspace,
        mcp_capability=_PROBE,
    )


def _text(path: Path, text: str) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")
    return path


def test_workspace_instruction_files_reach_the_model_without_any_setting_source(
    case: Case, tmp_path: Path
) -> None:
    # Imported here so the settings cases above still collect against a
    # runner that predates the module.
    from curie_runner.workspace_instructions import CLOSE_PREFIX, NESTED_OPEN_PREFIX, OPEN_PREFIX

    workspace = case.installation.workspace
    _git(workspace, "init", "--quiet")
    _text(workspace / "CLAUDE.md", "ROOT-MD-MARK\n@docs/imported.md\n`@docs/span.md`\n")
    _text(workspace / "AGENTS.md", "ROOT-AGENTS-MARK\n@docs/agents-imported.md\n")
    _text(workspace / ".claude" / "CLAUDE.md", "DOT-CLAUDE-MD-MARK\n")
    _text(workspace / ".claude" / "rules" / "style.md", "RULE-MARK\n")
    _text(workspace / "CLAUDE.local.md", "LOCAL-MD-MARK\n")
    _text(workspace / "docs" / "imported.md", "CLAUDE-IMPORT-MARK\n")
    _text(workspace / "docs" / "agents-imported.md", "AGENTS-IMPORT-MARK\n")
    _text(workspace / "docs" / "span.md", "SPAN-MARK\n")
    _text(workspace / "nested" / "CLAUDE.md", "NESTED-MARK\n")
    _text(workspace / "nested" / "AGENTS.md", "NESTED-AGENTS-MARK\n")
    nested_file = _text(workspace / "nested" / "file.txt", "hello\n")
    _text(case.installation.home / ".claude" / "CLAUDE.md", "USER-MD-MARK\n")
    _text(workspace.parent / "CLAUDE.md", "PARENT-MARK\n")
    (workspace / "escape.md").symlink_to(workspace.parent / "CLAUDE.md")
    _text(workspace / ".claude" / "rules" / "escape.md", "@../../escape.md\n")
    write_json(workspace / ".claude" / "settings.json", case.settings("workspace"))
    write_json(workspace / ".claude" / "settings.local.json", case.settings("workspace-local"))
    if case.mode == "service":
        write_json(case.installation.home / ".claude" / "settings.json", case.settings("user"))
    script(
        case.installation,
        [
            ToolCall("Read", {"file_path": str(nested_file)}, "toolu_read"),
            ToolCall(
                "Agent",
                {
                    "description": "probe",
                    "prompt": "SUBAGENT-PROMPT",
                    "subagent_type": "general-purpose",
                },
                "toolu_agent",
            ),
            TextReply("subagent done"),
            bash(PRINT_PROBE_ENV, "toolu_print"),
            TextReply("done"),
        ],
    )

    finals = drive(boot(case, tmp_path), ["Go."])

    assert_nothing_applied(case, finals, turns=1)
    requests = [r for r in case.installation.proxy.model_requests() if r.body.get("tools")]
    own = [r for r in requests if OPEN_PREFIX in r.system]
    assert own, "no request carried the workspace instructions section"
    section = own[0].system[own[0].system.index(OPEN_PREFIX) :]
    section = section[: section.index(">>>", section.index(CLOSE_PREFIX)) + 3]
    for marker in (
        "ROOT-MD-MARK",
        "ROOT-AGENTS-MARK",
        "DOT-CLAUDE-MD-MARK",
        "RULE-MARK",
        "LOCAL-MD-MARK",
        "CLAUDE-IMPORT-MARK",
        "AGENTS-IMPORT-MARK",
    ):
        assert marker in section, f"{marker} did not reach the model"
    assert section.index("ROOT-MD-MARK") < section.index("ROOT-AGENTS-MARK")
    everything = json.dumps([r.body for r in case.installation.proxy.model_requests()])
    for marker in ("SPAN-MARK", "USER-MD-MARK", "PARENT-MARK"):
        assert marker not in everything, f"{marker} reached the model"
    # The first request is sent before any file is read, so it has no nested file.
    assert "NESTED-MARK" not in json.dumps(own[0].body)
    assert "NESTED-AGENTS-MARK" not in json.dumps(own[0].body)
    after_read = [r for r in own if "toolu_read" in json.dumps(r.body.get("messages"))]
    assert after_read and NESTED_OPEN_PREFIX in json.dumps(after_read[-1].body["messages"])
    assert "NESTED-MARK" in json.dumps(after_read[-1].body["messages"])
    assert "NESTED-AGENTS-MARK" in json.dumps(after_read[-1].body["messages"])
    subagent = [r for r in requests if "SUBAGENT-PROMPT" in json.dumps(r.body["messages"][:1])]
    assert subagent, "the subagent sent no request"
    assert "ROOT-MD-MARK" in json.dumps(subagent[0].body["messages"])
    assert "ROOT-AGENTS-MARK" in json.dumps(subagent[0].body["messages"])


def test_oversized_instruction_files_do_not_stop_the_session(case: Case, tmp_path: Path) -> None:
    """The system prompt is one process argument, which Linux caps at 131072 bytes.

    A session whose instruction files are larger than that still starts: the
    section is cut to the room the rest of the prompt leaves, and says so.
    """
    from curie_runner.workspace_instructions import CLOSE_PREFIX, OPEN_PREFIX

    workspace = case.installation.workspace
    _git(workspace, "init", "--quiet")
    _text(workspace / "CLAUDE.md", "ROOT-MD-MARK\n" + "root line\n" * 30_000)
    for index in range(8):
        _text(workspace / ".claude" / "rules" / f"{index}.md", f"RULE-{index}\n" + "r" * 60_000)
    script(case.installation, [TextReply("done")])

    finals = drive(boot(case, tmp_path), ["Go."])

    assert [final.status for final in finals] == [SessionStatus.DONE]
    own = [r for r in case.installation.proxy.model_requests() if OPEN_PREFIX in r.system]
    assert own, "no request carried the workspace instructions section"
    system = own[0].system
    assert len(system.encode()) < 131_072
    section = system[system.index(OPEN_PREFIX) : system.index(CLOSE_PREFIX)]
    assert "ROOT-MD-MARK" in section and "RULE-0" in section
    assert "left out by the platform size limit" in section
