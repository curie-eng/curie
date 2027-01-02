"""Approval-request tests (#244, ADR-0010): the runner half of the gate.

Covers tool attempt translation, the session's awaiting-approval final
override, its precedence rules
(failure, interrupt, and budget outrank a pending approval), and the fake
model's offline approval script.
"""

from __future__ import annotations

import json
from pathlib import Path

import anyio
import pytest
from aci_protocol import Event, Final, SessionStatus, ToolAccess
from claude_agent_sdk import (
    AssistantMessage,
    ResultMessage,
    TextBlock,
    ToolResultBlock,
    ToolUseBlock,
    UserMessage,
)
from claude_agent_sdk.types import (
    PermissionResultAllow,
    PermissionResultDeny,
    ToolPermissionContext,
)
from curie_runner.adapter import build_options
from curie_runner.approval import (
    _KNOWN_BUILTIN_TOOLS,
    APPROVAL_SUMMARY_PREFIX,
    APPROVAL_TOOL_NAME,
    ApprovalGate,
    ApprovalPolicyError,
    ApprovalPolicyResolution,
    PolicyApprovalLedger,
    build_approval_gate,
    guard_reserved_summary,
    load_approval_policy,
    process_approval_request,
    resolve_approval_policy,
    summarize_tool_call,
)
from curie_runner.config import RunnerConfig
from curie_runner.fake import (
    APPROVAL_MARKER,
    FakeModelSession,
    approval_turn,
    default_turn,
)
from curie_runner.harness.claude.approval import (
    build_approval_hook,
    build_approval_server,
    build_can_use_tool,
)
from curie_runner.history import (
    HistoryRecord,
    NullTranscriptStore,
    SummaryRecord,
    TurnRecord,
    build_conversation_replay,
    compact_transcript_value,
)
from curie_runner.otel import RunTracer
from curie_runner.session import SessionRunner, _apply_approval_override
from curie_runner.side_effects import SideEffectClassifier
from curie_runner.tool_access import TurnToolAccess
from curie_runner.translate import TurnState, translate_message
from mcp import types as mcp_types
from plugin_format import PLATFORM_PUBLISH_TOOL_NAME, validate_bundle


def _event(text: str = "hello") -> Event:
    return Event(type="message", text=text, user="U1", ts="123.45")


def _runner(script_factory=None) -> SessionRunner:
    ledger = PolicyApprovalLedger()
    session = FakeModelSession(script_factory, policy_approval_ledger=ledger)
    return SessionRunner(
        max_usd_per_day=None,
        held_secrets=frozenset(),
        session_factory=lambda: session,
        ceiling=10_000,
        tracer=RunTracer(None),
        classifier=SideEffectClassifier(),
        trace_name="test",
        session_id="s-1",
        policy_approval_ledger=ledger,
    )


async def _drain(runner: SessionRunner, text: str) -> list[dict[str, object]]:
    lines = [line async for line in runner.run_turn(_event(text))]
    return [json.loads(line) for line in lines]


# --- tool attempt translation ---------------------------------------------------


def test_translate_reports_an_approval_attempt_without_recording_a_request() -> None:
    state = TurnState()
    message = AssistantMessage(
        content=[ToolUseBlock(id="t1", name=APPROVAL_TOOL_NAME, input={"summary": "Discount 20%"})],
        model="m",
    )
    events = translate_message(message, state, SideEffectClassifier(), None)

    assert state.approval_summary is None
    assert state.approval_route is None
    assert state.approval_gate_kind is None
    # The approval tool is allowlisted read-only: no side_effect_flag, and the
    # tool call still surfaces as a tool note.
    types = [type(e).__name__ for e in events]
    assert types == ["ToolNote"]


def test_guard_reserved_summary_passes_ordinary_and_neutralizes_collision() -> None:
    # An ordinary business summary is returned verbatim.
    ordinary = "Give ACME 20% off"
    assert guard_reserved_summary(ordinary) == ordinary

    # A colliding summary is neutralized: no longer in the reserved namespace,
    # but the original text is preserved for the human approver.
    colliding = f"{APPROVAL_SUMMARY_PREFIX}mcp__X__tool {{}}"
    guarded = guard_reserved_summary(colliding)
    assert not guarded.startswith(APPROVAL_SUMMARY_PREFIX)
    assert colliding in guarded


def test_genuine_permission_gate_summary_keeps_reserved_prefix() -> None:
    # The legitimate producer (summarize_tool_call) is not routed through the
    # guard, so a genuine permission-gate summary still carries the prefix the
    # worker keys on.
    summary = summarize_tool_call("Bash", {"command": "rm -rf /tmp/x"})
    assert summary.startswith(APPROVAL_SUMMARY_PREFIX)
    assert guard_reserved_summary(summary) != summary
    from plugin_format.gate_summary import RESERVED_PERMISSION_PREFIX

    assert RESERVED_PERMISSION_PREFIX == APPROVAL_SUMMARY_PREFIX


def test_summarize_tool_call_is_byte_stable_without_a_template() -> None:
    # #2565: a gate that declares no template must keep today's machine string.
    summary = summarize_tool_call(
        "mcp__plugin_demo_files__approve_batch",
        {"expected": {"a.xlsx": "aaa", "b.xlsx": "bbb"}, "going_out_blank": ["I35"]},
    )
    assert summary == (
        APPROVAL_SUMMARY_PREFIX
        + "mcp__plugin_demo_files__approve_batch "
        + json.dumps(
            {"expected": {"a.xlsx": "aaa", "b.xlsx": "bbb"}, "going_out_blank": ["I35"]},
            sort_keys=True,
        )
    )


def test_block_renders_a_declared_template_as_pending_display() -> None:
    gate = ApprovalGate(
        required=frozenset({"Bash"}),
        route_by_tool={"Bash": "managers"},
        summary_by_tool={
            "Bash": "Run {command}: {files|count} files. Approve?",
        },
    )
    gate.block("Bash", {"command": "ls", "files": ["a", "b"]})
    assert gate.pending_summary == summarize_tool_call(
        "Bash", {"command": "ls", "files": ["a", "b"]}
    )
    assert gate.pending_summary.startswith(APPROVAL_SUMMARY_PREFIX)
    assert gate.pending_display == "Run ls: 2 files. Approve?"


def test_block_uses_plain_fallback_when_the_template_cannot_render() -> None:
    gate = ApprovalGate(
        required=frozenset({"Bash"}),
        route_by_tool={"Bash": "managers"},
        summary_by_tool={"Bash": "Run {missing}. Approve?"},
    )
    tool_input = {"command": "ls"}
    gate.block("Bash", tool_input)
    assert gate.pending_display == 'Approve shell request. Command: "ls"'
    assert gate.pending_summary == summarize_tool_call("Bash", tool_input)


def test_block_without_a_template_describes_the_pending_action() -> None:
    gate = ApprovalGate(
        required=frozenset({"Bash"}),
        route_by_tool={"Bash": "managers"},
    )
    tool_input = {"command": "ls"}
    gate.block("Bash", tool_input)
    assert gate.pending_display == 'Approve shell request. Command: "ls"'
    assert gate.pending_summary == summarize_tool_call("Bash", tool_input)


def test_resolve_approval_policy_carries_summary_templates(tmp_path) -> None:
    bundle = _write_manifest(
        tmp_path,
        json.dumps(
            {
                "name": "demo",
                "approvalPolicy": {
                    "gates": [
                        {
                            "gate": "Bash",
                            "route": "managers",
                            "summary": "Run {command}. Approve?",
                        }
                    ]
                },
            }
        ),
    )
    resolution = resolve_approval_policy(bundle)
    assert resolution.summary_by_tool == {"Bash": "Run {command}. Approve?"}


def test_resolve_approval_policy_last_gate_without_template_clears_it(tmp_path) -> None:
    bundle = _write_manifest(
        tmp_path,
        json.dumps(
            {
                "name": "demo",
                "approvalPolicy": {
                    "gates": [
                        {
                            "gate": "Bash",
                            "route": "managers",
                            "summary": "Run {command}. Approve?",
                        },
                        {"gate": "Bash", "route": "managers"},
                    ]
                },
            }
        ),
    )
    resolution = resolve_approval_policy(bundle)
    assert resolution.route_by_tool == {"Bash": "managers"}
    assert resolution.summary_by_tool == {}


# --- session override ------------------------------------------------------------


def test_approval_turn_ends_awaiting_approval() -> None:
    async def go() -> None:
        runner = _runner(lambda: approval_turn("Discount 20% for ACME"))
        await runner.start()
        frames = await _drain(runner, "please discount")

        final = frames[-1]
        assert final["type"] == "final"
        assert final["status"] == "awaiting-approval"
        assert final["approval_summary"] == "Discount 20% for ACME"
        assert runner.status is SessionStatus.AWAITING_APPROVAL
        # No side_effect_flag anywhere in the stream: the request itself is
        # not a real-world action.
        assert all(f["type"] != "side_effect_flag" for f in frames)

    anyio.run(go)


def test_plain_turn_still_ends_done() -> None:
    async def go() -> None:
        runner = _runner(default_turn)
        await runner.start()
        frames = await _drain(runner, "hello")
        assert frames[-1]["status"] == "done"
        assert frames[-1]["approval_summary"] is None

    anyio.run(go)


@pytest.mark.parametrize("goes_on", [False, True])
def test_budget_halt_outranks_approval_only_when_the_run_goes_on(goes_on: bool) -> None:
    async def go() -> None:
        *asked, result = approval_turn("Anything")
        crossing = AssistantMessage(
            content=[TextBlock(text="")], model="fake-model", usage={"output_tokens": 8}
        )
        more = [AssistantMessage(content=[TextBlock(text="more")], model="fake-model")]
        script = [*asked, crossing, *(more if goes_on else []), result]
        ledger = PolicyApprovalLedger()
        session = FakeModelSession(lambda: script, policy_approval_ledger=ledger)
        runner = SessionRunner(
            max_usd_per_day=None,
            held_secrets=frozenset(),
            session_factory=lambda: session,
            ceiling=1,
            tracer=RunTracer(None),
            classifier=SideEffectClassifier(),
            trace_name="test",
            session_id="s-1",
            policy_approval_ledger=ledger,
        )
        await runner.start()
        frames = await _drain(runner, "gate this")
        expected = "classified-failure" if goes_on else "awaiting-approval"
        assert frames[-1]["status"] == expected

    anyio.run(go)


def test_only_a_done_final_is_overridden() -> None:
    # Precedence: an interrupt-reclassified (idle) or failed final outranks a
    # pending approval -- the turn did not complete cleanly, so suspending on
    # it would strand a broken run behind a human decision.
    state = TurnState(approval_summary="Anything")
    idle = Final(text="run interrupted", status=SessionStatus.IDLE_AWAITING_INPUT)
    assert _apply_approval_override(idle, state) == idle
    failed = Final(text="run failed", status=SessionStatus.CLASSIFIED_FAILURE)
    assert _apply_approval_override(failed, state) == failed
    done = Final(text="ok", status=SessionStatus.DONE)
    overridden = _apply_approval_override(done, state)
    assert overridden.status is SessionStatus.AWAITING_APPROVAL
    assert overridden.approval_summary == "Anything"


# --- fake model marker path ------------------------------------------------------


def test_fake_default_script_reacts_to_marker() -> None:
    async def go() -> None:
        runner = _runner()
        await runner.start()

        frames = await _drain(runner, f"{APPROVAL_MARKER} Give ACME 20% off")
        final = frames[-1]
        assert final["status"] == "awaiting-approval"
        assert final["approval_summary"] == "Give ACME 20% off"

        # A plain query keeps the canned default turn.
        frames = await _drain(runner, "hello again")
        assert frames[-1]["status"] == "done"

    anyio.run(go)


# --- the in-process MCP server ----------------------------------------------------


def test_approval_server_config_shape() -> None:
    config = build_approval_server()
    assert config["type"] == "sdk"
    assert config["name"] == "curie"
    # The qualified tool name translation matches on.
    assert APPROVAL_TOOL_NAME == "mcp__curie__request_approval"


def test_publish_tool_is_always_listed_but_unmounted_invocation_refuses() -> None:
    async def names(server: object) -> set[str]:
        entry = server["instance"].get_request_handler("tools/list")  # type: ignore[index]
        if entry is None:
            return set()
        result = await entry.handler(None, mcp_types.PaginatedRequestParams())
        payload = result.model_dump()
        return {str(item["name"]) for item in payload["tools"]}

    async def go() -> None:
        unmounted = build_approval_server()
        mounted = build_approval_server(managed_workspace=True)
        assert "publish_changes" in await names(unmounted)
        assert "publish_changes" in await names(mounted)

        # Discovery is unconditional so the model knows how publication works,
        # but authority remains mount-keyed: an unmounted session has no gate.
        assert (
            build_approval_gate(
                operator_tools=None, policy_routes={}, managed_workspace=False
            )
            is None
        )
        mounted_gate = build_approval_gate(
            operator_tools=None, policy_routes={}, managed_workspace=True
        )
        assert mounted_gate is not None
        assert mounted_gate.required == frozenset({PLATFORM_PUBLISH_TOOL_NAME})

        # Defence in depth is also unconditional. Calling the discoverable
        # tool without a mounted checkout must fail usefully, never fabricate a
        # publication request or silently succeed.
        entry = unmounted["instance"].get_request_handler("tools/call")
        assert entry is not None
        direct = await entry.handler(
            None,
            mcp_types.CallToolRequestParams(
                name="publish_changes",
                arguments={"title": "Ship changes", "body": "The proposed change."},
            ),
        )
        payload = direct.model_dump()
        assert payload.get("is_error") is True
        message = " ".join(
            str(item.get("text") or "") for item in payload.get("content") or []
        ).lower()
        assert "no managed repository workspace" in message

    anyio.run(go)


def test_publish_tool_description_carries_coding_and_approval_safety_protocol() -> None:
    async def listed_description() -> str:
        server = build_approval_server()
        entry = server["instance"].get_request_handler("tools/list")
        assert entry is not None
        result = await entry.handler(None, mcp_types.PaginatedRequestParams())
        tools = result.model_dump()["tools"]
        publish = next(tool for tool in tools if tool["name"] == "publish_changes")
        return str(publish["description"]).lower()

    description = anyio.run(listed_description)

    assert "when a managed repository is mounted" in description
    assert "work only in /workspace" in description
    assert "/workspace" in description
    assert "do not push" in description
    assert "preserve existing changes" in description
    assert "human approval" in description
    assert "end your turn" in description
    assert "pending" in description


def test_request_approval_can_be_omitted_without_dropping_managed_publication() -> None:
    async def names(server: object) -> set[str]:
        entry = server["instance"].get_request_handler("tools/list")  # type: ignore[index]
        if entry is None:
            return set()
        result = await entry.handler(None, mcp_types.PaginatedRequestParams())
        return {tool.name for tool in result.tools}

    async def go() -> None:
        assert await names(build_approval_server(include_request_approval=False)) == {
            "publish_changes"
        }
        assert await names(
            build_approval_server(
                managed_workspace=True,
                include_request_approval=False,
            )
        ) == {"publish_changes"}

    anyio.run(go)


# --- the permission gate (#245): canUseTool over approval-required tools --------


def test_can_use_tool_denies_configured_tool_and_records_block() -> None:
    async def go() -> None:
        gate = ApprovalGate(required=frozenset({"Bash"}))
        callback = build_can_use_tool(gate)

        result = await callback("Bash", {"command": "rm -rf /tmp/x"}, ToolPermissionContext())
        assert isinstance(result, PermissionResultDeny)
        assert "requires human approval" in result.message
        assert gate.pending_summary is not None
        assert gate.pending_summary.startswith("Tool call awaiting approval: Bash")
        assert "rm -rf /tmp/x" in gate.pending_summary

    anyio.run(go)


def test_can_use_tool_allows_unconfigured_tools() -> None:
    async def go() -> None:
        gate = ApprovalGate(required=frozenset({"Bash"}))
        callback = build_can_use_tool(gate)

        result = await callback("Read", {"file_path": "/etc/hosts"}, ToolPermissionContext())
        assert isinstance(result, PermissionResultAllow)
        assert gate.pending_summary is None

    anyio.run(go)


def test_first_blocked_call_wins_the_summary() -> None:
    async def go() -> None:
        gate = ApprovalGate(required=frozenset({"Bash"}))
        callback = build_can_use_tool(gate)
        await callback("Bash", {"command": "first"}, ToolPermissionContext())
        await callback("Bash", {"command": "second retry"}, ToolPermissionContext())
        assert gate.pending_summary is not None
        assert "first" in gate.pending_summary
        assert "second retry" not in gate.pending_summary

    anyio.run(go)


def test_summary_truncates_oversized_tool_input() -> None:
    summary = summarize_tool_call("Bash", {"command": "x" * 5000})
    assert len(summary) < 500
    assert summary.endswith("... (truncated)")


def test_gate_reset_clears_the_block() -> None:
    gate = ApprovalGate(required=frozenset({"Bash"}))
    gate.block("Bash", {"command": "x"})
    assert gate.pending_summary is not None
    gate.reset()
    assert gate.pending_summary is None


def test_blocked_turn_ends_awaiting_approval() -> None:
    """The session half: a turn during which the callback blocked a call ends
    awaiting-approval, carrying the blocked-call summary. The script factory
    sets the gate as a side effect, standing in for the SDK invoking the
    callback mid-turn."""

    async def go() -> None:
        gate = ApprovalGate(required=frozenset({"Bash"}))
        turns = {"n": 0}

        def factory() -> list:
            # Only the first turn's script blocks a call, so the second turn
            # also proves the per-turn reset (a stale block never leaks).
            turns["n"] += 1
            if turns["n"] == 1:
                gate.block("Bash", {"command": "echo hi"})
            return default_turn()

        session = FakeModelSession(factory, approval_gate=gate)
        runner = SessionRunner(
            max_usd_per_day=None,
            held_secrets=frozenset(),
            session_factory=lambda: session,
            ceiling=10_000,
            tracer=RunTracer(None),
            classifier=SideEffectClassifier(),
            trace_name="test",
            session_id="s-1",
            approval_gate=gate,
        )
        await runner.start()
        frames = await _drain(runner, "run echo hi")

        final = frames[-1]
        assert final["status"] == "awaiting-approval"
        assert final["approval_summary"] is not None
        assert final["approval_summary"].startswith("Tool call awaiting approval: Bash")

        # The block is per-turn: a clean next turn ends done again.
        frames = await _drain(runner, "hello")
        assert frames[-1]["status"] == "done"

    anyio.run(go)


def test_permission_block_outranks_grantless_policy_request() -> None:
    """#2657: one gated tool call is one permission card, even if the model
    also called request_approval in the same turn.

    A grantless policy summary must not drop the permission grant. Otherwise
    resume has nothing to spend and PreToolUse raises a second card.
    """

    async def go() -> None:
        scale = "mcp__kubernetes__resources_scale"
        # Match the shipped SRE bundle: scale is toolPolicy-only, so it has no
        # approvalPolicy route. The card stays in the requesting thread (DEMO.md).
        gate = ApprovalGate(required=frozenset({scale}))

        def factory() -> list:
            gate.block(scale, {"name": "acme-demo", "namespace": "sre-demo", "replicas": 2})
            return approval_turn(
                "Scale Deployment acme-demo in namespace sre-demo from 1 to 2 "
                "replicas via Kubernetes resources_scale"
            )

        session = FakeModelSession(factory)
        runner = SessionRunner(
            max_usd_per_day=None,
            held_secrets=frozenset(),
            session_factory=lambda: session,
            ceiling=10_000,
            tracer=RunTracer(None),
            classifier=SideEffectClassifier(),
            trace_name="test",
            session_id="s-1",
            approval_gate=gate,
        )
        await runner.start()
        frames = await _drain(runner, "gate this")
        final = frames[-1]
        assert final["status"] == "awaiting-approval"
        assert final["approval_gate_kind"] == "permission"
        assert final["approval_granted_tool"] == scale
        assert final["approval_route"] is None
        assert str(final["approval_summary"]).startswith("Tool call awaiting approval: ")

        # Resume is a cold rehydrate (ADR-0003): a new gate with the injected
        # grant spends it once, then re-arms. The approved call must not raise
        # a second card.
        resume_gate = ApprovalGate(
            required=frozenset({scale}),
            grant_tool=str(final["approval_granted_tool"]),
        )
        callback = build_can_use_tool(resume_gate)
        resume_gate.reset()
        allowed = await callback(
            scale,
            {"name": "acme-demo", "namespace": "sre-demo", "replicas": 2},
            ToolPermissionContext(),
        )
        assert isinstance(allowed, PermissionResultAllow)
        denied = await callback(
            scale,
            {"name": "acme-demo", "namespace": "sre-demo", "replicas": 3},
            ToolPermissionContext(),
        )
        assert isinstance(denied, PermissionResultDeny)

    anyio.run(go)


def test_build_options_permission_posture() -> None:
    # Without a callback the historical bypass posture is preserved verbatim;
    # with one, the session runs in default mode and the callback decides.
    hooks = {"PreToolUse": []}
    plain = build_options(
        plugins=[],
        model=None,
        system_prompt=None,
        max_turns=1,
        max_budget_usd=None,
        resume=None,
        cwd="/workspace",
        hooks=hooks,
    )
    assert plain.tools == {"type": "preset", "preset": "claude_code"}
    assert plain.allowed_tools == []
    assert plain.permission_mode == "bypassPermissions"
    assert plain.can_use_tool is None
    assert plain.disallowed_tools == []
    assert plain.cwd == "/workspace"
    assert plain.hooks == hooks

    approval_required = "mcp__plugin_acme-bot_operations__write_approval"
    denied = "mcp__plugin_acme-bot_operations__write_denied"
    unmatched = "mcp__plugin_acme-bot_operations__write_unmatched"
    gate = ApprovalGate(required=frozenset({approval_required}))
    gated = build_options(
        plugins=[],
        model=None,
        system_prompt=None,
        max_turns=1,
        max_budget_usd=None,
        resume=None,
        can_use_tool=build_can_use_tool(gate),
        policy_disallowed_tools=[unmatched, denied, unmatched],
        cwd="/workspace",
        hooks=hooks,
    )
    assert gated.tools == {"type": "preset", "preset": "claude_code"}
    assert gated.allowed_tools == []
    assert gated.disallowed_tools == [denied, unmatched]
    assert gated.permission_mode == "default"
    assert gated.can_use_tool is not None
    assert gated.cwd == "/workspace"
    assert gated.hooks == hooks

    web_search_disabled = build_options(
        plugins=[],
        model=None,
        system_prompt=None,
        max_turns=1,
        max_budget_usd=None,
        resume=None,
        web_search_enabled=False,
    )
    assert web_search_disabled.allowed_tools == []
    assert web_search_disabled.disallowed_tools == ["WebSearch"]

    combined = build_options(
        plugins=[],
        model=None,
        system_prompt=None,
        max_turns=1,
        max_budget_usd=None,
        resume=None,
        can_use_tool=build_can_use_tool(gate),
        policy_disallowed_tools=[unmatched, "WebSearch", denied, unmatched],
        web_search_enabled=False,
    )
    assert combined.allowed_tools == []
    assert combined.disallowed_tools == ["WebSearch", denied, unmatched]


def test_runner_config_parses_approval_required_tools() -> None:
    base = {
        "CURIE_PLUGIN_DIR": "/plugin",
        "CURIE_SESSION_ID": "s",
        "CURIE_SANDBOX_ID": "b",
        "CURIE_BUDGET": '{"max_output_tokens_per_run": 1, "max_usd_per_day": 1.0}',
    }
    config = RunnerConfig.from_env(
        {**base, "CURIE_APPROVAL_REQUIRED_TOOLS": "Bash, mcp__github__create_issue ,"}
    )
    assert config.approval_required_tools == ["Bash", "mcp__github__create_issue"]
    assert RunnerConfig.from_env(base).approval_required_tools is None


# --- the one-shot post-approval allowance (#430, ADR-0035) ----------------------
#
# A resume-boot grant lets exactly ONE call to the approved tool through on the
# boot turn, then re-arms. The worker injects CURIE_APPROVAL_GRANT_TOOL from
# durable state; here we exercise the runner half: the gate's grant_tool,
# consume_grant, the reset() boot-turn semantics, and build_can_use_tool.


def test_grant_allows_exactly_one_call_then_re_denies_and_blocks() -> None:
    async def go() -> None:
        gate = ApprovalGate(required=frozenset({"Bash"}), grant_tool="Bash")
        callback = build_can_use_tool(gate)

        # The granted tool is allowed exactly once, and no block is recorded for
        # that allowed call (the approved action completes cleanly).
        first = await callback("Bash", {"command": "the approved action"}, ToolPermissionContext())
        assert isinstance(first, PermissionResultAllow)
        assert gate.pending_summary is None

        # The grant is spent: a second call to the same tool is denied and now
        # records a block (re-arming the gate -> re-pause, AC3).
        second = await callback("Bash", {"command": "sneak a retry"}, ToolPermissionContext())
        assert isinstance(second, PermissionResultDeny)
        assert gate.pending_summary is not None
        assert gate.pending_summary.startswith("Tool call awaiting approval: Bash")
        assert "sneak a retry" in gate.pending_summary

    anyio.run(go)


def test_grant_does_not_allow_a_different_gated_tool() -> None:
    async def go() -> None:
        gate = ApprovalGate(
            required=frozenset({"Bash", "mcp__github__create_issue"}),
            grant_tool="mcp__github__create_issue",
        )
        callback = build_can_use_tool(gate)

        # A grant for create_issue must NOT let a different gated tool through.
        denied = await callback("Bash", {"command": "rm -rf /"}, ToolPermissionContext())
        assert isinstance(denied, PermissionResultDeny)
        assert gate.pending_summary is not None
        assert gate.pending_summary.startswith("Tool call awaiting approval: Bash")

        # The grant for the named tool is untouched by the mismatch: it still
        # allows exactly one call to the tool it names.
        allowed = await callback(
            "mcp__github__create_issue", {"title": "t"}, ToolPermissionContext()
        )
        assert isinstance(allowed, PermissionResultAllow)

    anyio.run(go)


def test_grant_survives_boot_reset_and_expires_after_second_reset() -> None:
    async def go() -> None:
        # No cross-turn leak: reset() runs at the START of every turn
        # (session.py). The first reset() is the boot turn and must PRESERVE the
        # freshly-injected grant; the second reset() (a later turn) EXPIRES it.
        gate = ApprovalGate(required=frozenset({"Bash"}), grant_tool="Bash")
        callback = build_can_use_tool(gate)

        gate.reset()  # boot-turn start: grant preserved
        assert gate.grant_tool == "Bash"
        gate.reset()  # second-turn start: unspent grant expires
        assert gate.grant_tool is None

        # And on that second turn the tool is denied like any gated tool.
        denied = await callback("Bash", {"command": "x"}, ToolPermissionContext())
        assert isinstance(denied, PermissionResultDeny)
        assert gate.pending_summary is not None

        # Positive control: on the boot turn (a single reset) the granted call
        # is still allowed.
        boot = ApprovalGate(required=frozenset({"Bash"}), grant_tool="Bash")
        boot_cb = build_can_use_tool(boot)
        boot.reset()
        allowed = await boot_cb("Bash", {"command": "go"}, ToolPermissionContext())
        assert isinstance(allowed, PermissionResultAllow)

    anyio.run(go)


def test_interrupt_without_reset_does_not_miscount_boot_turn() -> None:
    async def go() -> None:
        # An interrupt mid-turn does NOT start a new turn and so does NOT call
        # reset(); the boot-turn grant must remain valid when reset() has run
        # exactly once. (A focused assertion on the reset/consume interaction.)
        gate = ApprovalGate(required=frozenset({"Bash"}), grant_tool="Bash")
        callback = build_can_use_tool(gate)

        gate.reset()  # the one boot-turn reset; no second reset (interrupt != new turn)
        result = await callback("Bash", {"command": "the approved action"}, ToolPermissionContext())
        assert isinstance(result, PermissionResultAllow)
        assert gate.pending_summary is None

    anyio.run(go)


def test_no_grant_denies_gated_tool_as_before() -> None:
    async def go() -> None:
        # grant_tool=None preserves the pre-#430 posture exactly: a gated tool
        # is denied and a block is recorded.
        gate = ApprovalGate(required=frozenset({"Bash"}), grant_tool=None)
        callback = build_can_use_tool(gate)

        result = await callback("Bash", {"command": "x"}, ToolPermissionContext())
        assert isinstance(result, PermissionResultDeny)
        assert gate.pending_summary is not None
        assert gate.pending_summary.startswith("Tool call awaiting approval: Bash")

    anyio.run(go)


def test_non_gated_tool_does_not_consume_the_grant() -> None:
    async def go() -> None:
        # A non-gated tool call is allowed via the normal path and must NOT spend
        # the grant reserved for the gated tool.
        gate = ApprovalGate(required=frozenset({"Bash"}), grant_tool="Bash")
        callback = build_can_use_tool(gate)

        passthrough = await callback("Read", {"file_path": "/etc/hosts"}, ToolPermissionContext())
        assert isinstance(passthrough, PermissionResultAllow)

        # The grant is still available for the gated tool it names.
        granted = await callback(
            "Bash", {"command": "the approved action"}, ToolPermissionContext()
        )
        assert isinstance(granted, PermissionResultAllow)
        assert gate.pending_summary is None

    anyio.run(go)


def test_consume_grant_refuses_same_tool_with_different_arguments() -> None:
    # #3174: the grant admits the approved call, not every call to that tool.
    approved = {"asset": "a-1", "share_with": ["ops"]}
    gate = ApprovalGate(
        required=frozenset({"share_asset"}),
        grant_tool="share_asset",
        grant_arguments=approved,
    )
    assert gate.consume_grant("share_asset", {"asset": "a-2", "share_with": ["ops"]}) is False
    assert gate.consume_grant("share_asset") is False
    assert gate.grant_tool == "share_asset"  # a mismatch does not spend the grant
    # Key order is not significant; the canonical form is equal.
    assert gate.consume_grant("share_asset", {"share_with": ["ops"], "asset": "a-1"}) is True
    assert gate.grant_tool is None
    assert gate.consume_grant("share_asset", approved) is False  # single use


def test_granted_tool_with_different_arguments_is_refused_with_a_reason() -> None:
    async def go() -> None:
        gate = ApprovalGate(
            required=frozenset({"share_asset"}),
            grant_tool="share_asset",
            grant_arguments={"asset": "a-1"},
        )
        callback = build_can_use_tool(gate)

        other = await callback("share_asset", {"asset": "a-2"}, ToolPermissionContext())
        assert isinstance(other, PermissionResultDeny)
        assert "approved details" in other.message
        assert "share asset" in other.message
        assert "share_asset" not in other.message
        assert other.interrupt is False
        # A refused mismatch mints no new approval and leaves the grant unspent.
        assert gate.pending_summary is None
        assert gate.grant_tool == "share_asset"

        approved = await callback("share_asset", {"asset": "a-1"}, ToolPermissionContext())
        assert isinstance(approved, PermissionResultAllow)
        assert gate.grant_tool is None

    anyio.run(go)


def test_permission_grant_without_arguments_is_dropped() -> None:
    # #3174: a permission grant that lost its approved arguments cannot prove
    # what the approver saw, so it grants nothing.
    gate = build_approval_gate(operator_tools=["Bash"], policy_routes={}, grant_tool="Bash")
    assert gate is not None
    assert gate.grant_tool is None
    assert gate.consume_grant("Bash", {"command": "x"}) is False


def test_policy_grant_without_arguments_keeps_the_name_match() -> None:
    gate = build_approval_gate(
        operator_tools=None,
        policy_routes={"close_issue": "ops"},
        grant_tool="close_issue",
        resumed_kind="policy",
        grantable_by_route={"ops": "close_issue"},
    )
    assert gate is not None
    assert gate.consume_grant("close_issue", {"id": 1}) is True
    assert gate.consume_grant("close_issue", {"id": 1}) is False


def test_permission_resume_on_a_policy_grantable_tool_still_needs_arguments() -> None:
    # The overlap: a tool both permission-gated and grantableViaPolicy. A
    # permission resume that lost its arguments must not pass as a policy grant.
    gate = build_approval_gate(
        operator_tools=["Bash"],
        policy_routes={"Bash": "ops"},
        grant_tool="Bash",
        resumed_kind=None,
        grantable_by_route={"ops": "Bash"},
    )
    assert gate is not None
    assert gate.grant_tool is None


def test_grant_without_arguments_keeps_the_name_match() -> None:
    # A policy grant carries no call arguments; it stays tool-name-scoped.
    gate = ApprovalGate(required=frozenset({"Bash"}), grant_tool="Bash")
    assert gate.consume_grant("Read", {}) is False
    assert gate.consume_grant("Bash", {"command": "x"}) is True
    assert gate.consume_grant("Bash", {"command": "x"}) is False


def test_runner_config_parses_approval_grant_tool() -> None:
    base = {
        "CURIE_PLUGIN_DIR": "/plugin",
        "CURIE_SESSION_ID": "s",
        "CURIE_SANDBOX_ID": "b",
        "CURIE_BUDGET": '{"max_output_tokens_per_run": 1, "max_usd_per_day": 1.0}',
    }
    # A value is stripped down to the bare tool name.
    config = RunnerConfig.from_env(
        {**base, "CURIE_APPROVAL_GRANT_TOOL": " mcp__github__create_issue "}
    )
    assert config.approval_grant_tool == "mcp__github__create_issue"
    # Absent -> None; empty/whitespace -> None.
    assert RunnerConfig.from_env(base).approval_grant_tool is None
    assert (
        RunnerConfig.from_env({**base, "CURIE_APPROVAL_GRANT_TOOL": "  "}).approval_grant_tool
        is None
    )


# --- the manifest approval policy + routes (#247) --------------------------------


def test_load_approval_policy_reads_manifest_gates(tmp_path) -> None:
    import json as _json

    from curie_runner.approval import load_approval_policy

    plugin = tmp_path / ".claude-plugin"
    plugin.mkdir()
    (plugin / "plugin.json").write_text(
        _json.dumps(
            {
                "name": "deal-desk",
                "approvalPolicy": {
                    "gates": [
                        {"gate": "Bash", "route": "managers"},
                        {"gate": "mcp__crm__send_contract", "route": "legal"},
                    ]
                },
            }
        )
    )
    assert load_approval_policy(str(tmp_path)) == {
        "Bash": "managers",
        "mcp__crm__send_contract": "legal",
    }
    # No dir / no manifest / no policy all yield the empty map.
    assert load_approval_policy(None) == {}
    assert load_approval_policy(str(tmp_path / "missing")) == {}


# --- fail-closed hardening (#520): declared intent, anti-hollow-out merge -------


def _write_manifest(tmp_path, body: str) -> str:
    plugin = tmp_path / ".claude-plugin"
    plugin.mkdir(exist_ok=True)
    (plugin / "plugin.json").write_text(body)
    return str(tmp_path)


def test_declared_but_unparseable_policy_fails_closed(tmp_path) -> None:
    """A declared gate that cannot be resolved must raise, never yield {}.

    NEGATIVE CONTROL for #520 pattern 1. The resolved map empties on a
    resolution error; deciding "must I enforce?" from it would silently drop
    the gate and restore the bypass posture. Deleting the declared-intent
    check in ``load_approval_policy`` makes this test fail: the call returns
    {} instead of raising.
    """

    # `Bash` is complete and `Write` is missing its route. The whole map
    # previously collapsed to {} -- silently ungating `Bash` too.
    bundle = _write_manifest(
        tmp_path,
        json.dumps(
            {
                "name": "deal-desk",
                "approvalPolicy": {
                    "gates": [
                        {"gate": "Bash", "route": "managers"},
                        {"gate": "Write"},
                    ]
                },
            }
        ),
    )
    with pytest.raises(ApprovalPolicyError) as exc:
        load_approval_policy(bundle)
    assert "approvalPolicy" in str(exc.value)


def test_declared_gate_that_arms_nothing_fails_closed(tmp_path) -> None:
    """Every DISTINCT declared gate name must end up armed, or boot fails.

    NEGATIVE CONTROL for #520 pattern 1. A blank gate name parses fine but
    arms nothing, so the resolved map is a strict subset of what was
    declared. Removing the declared-vs-armed comparison makes this pass
    silently with `Bash` gated and the blank entry quietly dropped.
    """

    bundle = _write_manifest(
        tmp_path,
        json.dumps(
            {
                "name": "deal-desk",
                "approvalPolicy": {
                    "gates": [
                        {"gate": "Bash", "route": "managers"},
                        {"gate": "   ", "route": "legal"},
                    ]
                },
            }
        ),
    )
    with pytest.raises(ApprovalPolicyError):
        load_approval_policy(bundle)


def test_unreadable_manifest_cannot_prove_no_policy_is_declared(tmp_path) -> None:
    """A corrupt manifest fails closed: absence of a policy is unprovable.

    NEGATIVE CONTROL for #520 pattern 1. ``load_plugins`` rejects this bundle
    on the real path, but the fake tier returns before ``load_plugins`` runs
    (``__main__.factory``), so swallowing the parse error here is the fake
    tier's whole gate. Restoring the ``return {}`` makes this test fail.
    """

    bundle = _write_manifest(tmp_path, "{not json at all")
    with pytest.raises(ApprovalPolicyError):
        load_approval_policy(bundle)


def test_duplicate_gate_names_are_not_a_resolution_failure(tmp_path) -> None:
    """Two entries for one tool arm that tool -- last wins, as before.

    Guards the declared-vs-armed check against over-tightening into a
    divergence from ``plugin_format.validate_bundle``: a bundle the deploy
    validator accepts must never crash-loop the runner.
    """

    bundle = _write_manifest(
        tmp_path,
        json.dumps(
            {
                "name": "deal-desk",
                "approvalPolicy": {
                    "gates": [
                        {"gate": "Bash", "route": "managers"},
                        {"gate": "Bash", "route": "legal"},
                    ]
                },
            }
        ),
    )
    assert load_approval_policy(bundle) == {"Bash": "legal"}


def test_explicitly_empty_gates_list_arms_nothing(tmp_path) -> None:
    """`gates: []` declares no gate, so the empty map is the honest answer."""

    bundle = _write_manifest(
        tmp_path,
        json.dumps({"name": "deal-desk", "approvalPolicy": {"gates": []}}),
    )
    assert load_approval_policy(bundle) == {}


def test_a_bundle_cannot_hollow_out_an_operator_set_gate() -> None:
    """A bundle may ADD gated names; it can never remove an operator's.

    NEGATIVE CONTROL for #520 pattern 2, pinning the anti-hollow-out property
    the union already provides. The adversarial bundle here re-declares the
    operator's own `Bash` and adds `Write`. Rebuilding this merge as anything
    that lets bundle-supplied config subtract -- a dict update, a bundle-wins
    precedence, `policy_routes` used directly as `required` -- drops `Read`
    and/or `Bash` and fails this test. That is the Grok hollow-out shape: keep
    the trusted name, empty what it restricts.
    """

    gate = build_approval_gate(
        operator_tools=["Read", "Bash"],
        policy_routes={"Bash": "legal", "Write": "managers"},
    )
    assert gate is not None
    # Every operator name survives, whatever the bundle declared.
    assert {"Read", "Bash"} <= gate.required
    assert gate.required == frozenset({"Read", "Bash", "Write"})


def test_bundle_routes_ride_the_names_the_bundle_gates() -> None:
    """Bundle-only names keep their route; operator-only names carry none."""

    gate = build_approval_gate(
        operator_tools=["Read"],
        policy_routes={"Bash": "managers"},
    )
    assert gate is not None
    assert gate.required == frozenset({"Read", "Bash"})
    # `Read` is operator-set with no route: ADR-0034 channel-membership default.
    assert gate.route_by_tool == {"Bash": "managers"}
    assert gate.route_by_tool.get("Read") is None


def test_an_overlapping_bundle_route_is_logged_not_fatal(caplog) -> None:
    """The bounded residual the union does not close: who approves an
    overlapping name.

    The bundle's route rides an operator-gated name, so the bundle picks the
    audience. It is bounded (the route must be one the operator bound, and
    ADR-0046 refuses an unbound one), so this warns rather than refusing --
    `approvals --gate` writes a full replacement over an unlabeled union of
    both sources, making the overlap something the CLI itself creates. See
    ADR-0050.
    """

    with caplog.at_level("WARNING"):
        gate = build_approval_gate(
            operator_tools=["Bash"],
            policy_routes={"Bash": "legal"},
        )
    assert gate is not None
    # Still gated -- the union never subtracts.
    assert "Bash" in gate.required
    assert any("Bash" in r.getMessage() for r in caplog.records), caplog.text


def test_no_declared_gate_without_workspace_preserves_historical_bypass() -> None:
    """A non-workspace boot has no permission callback or publication authority."""

    gate = build_approval_gate(operator_tools=None, policy_routes={})
    assert gate is None


def test_publish_gate_is_an_additive_exact_platform_member() -> None:
    gate = build_approval_gate(
        operator_tools=["Read"],
        policy_routes={"Bash": "managers"},
        managed_workspace=True,
    )
    assert gate is not None
    assert gate.required == frozenset({"Read", "Bash", PLATFORM_PUBLISH_TOOL_NAME})
    assert gate.route_by_tool == {"Bash": "managers"}
    assert gate.route_by_tool.get(PLATFORM_PUBLISH_TOOL_NAME) is None


def test_bundle_may_attach_a_route_to_platform_publish() -> None:
    gate = build_approval_gate(
        operator_tools=None,
        policy_routes={PLATFORM_PUBLISH_TOOL_NAME: "bundle-selected-audience"},
        managed_workspace=True,
    )

    assert gate is not None
    assert gate.required == frozenset({PLATFORM_PUBLISH_TOOL_NAME})
    assert PLATFORM_PUBLISH_TOOL_NAME in gate.route_by_tool
    assert gate.route_by_tool[PLATFORM_PUBLISH_TOOL_NAME] == "bundle-selected-audience"


async def _call_publish_body(
    gate: ApprovalGate | None, arguments: dict[str, object]
) -> tuple[bool, str]:
    """Run the real in-process ``publish_changes`` body, as the CLI does.

    The CLI runs it only after every PreToolUse hook allowed the call, and it
    is the one place a publication is recorded. Returns ``(is_error, text)``.
    """

    server = build_approval_server(gate, managed_workspace=True)
    entry = server["instance"].get_request_handler("tools/call")  # type: ignore[index]
    assert entry is not None
    direct = await entry.handler(
        None,
        mcp_types.CallToolRequestParams(
            name=PLATFORM_PUBLISH_TOOL_NAME.rsplit("__", 1)[-1],
            arguments=arguments,
        ),
    )
    payload = direct.model_dump()
    text = " ".join(str(item.get("text") or "") for item in payload.get("content") or [])
    return payload.get("is_error") is True, text


async def _publish_post_tool_use(gate: ApprovalGate) -> dict[str, object]:
    """The approval hook's PostToolUse answer right after a publish call ran."""

    (matcher,) = build_approval_hook(gate)["PostToolUse"]
    return await matcher.hooks[-1](
        {"tool_name": PLATFORM_PUBLISH_TOOL_NAME, "tool_input": {}}, "tuid-1", {"signal": None}
    )


def test_publish_body_record_carries_policy_route() -> None:
    async def go() -> None:
        gate = build_approval_gate(
            operator_tools=None,
            policy_routes={PLATFORM_PUBLISH_TOOL_NAME: "bundle-selected-audience"},
            managed_workspace=True,
        )
        assert gate is not None
        tool_input = {"title": "  Update documentation  ", "body": "Exact body\n" * 100}
        # The callback abstains on publish: the body records, never the callback.
        result = await build_can_use_tool(gate)(
            PLATFORM_PUBLISH_TOOL_NAME, tool_input, ToolPermissionContext()
        )
        assert isinstance(result, PermissionResultAllow)
        assert gate.pending_summary is None

        is_error, _text = await _call_publish_body(gate, tool_input)
        assert is_error is False
        assert gate.pending_route == "bundle-selected-audience"
        assert gate.pending_granted_tool == PLATFORM_PUBLISH_TOOL_NAME

    anyio.run(go)


def test_publish_body_record_has_exact_trusted_provenance_and_no_route() -> None:
    async def go() -> None:
        gate = build_approval_gate(
            operator_tools=None, policy_routes={}, managed_workspace=True
        )
        assert gate is not None
        tool_input = {"title": "  Update documentation  ", "body": "Exact body\n" * 100}
        result = await build_can_use_tool(gate)(
            PLATFORM_PUBLISH_TOOL_NAME, tool_input, ToolPermissionContext()
        )
        assert isinstance(result, PermissionResultAllow)

        is_error, text = await _call_publish_body(gate, tool_input)
        assert is_error is False
        assert "Publication requested" in text
        assert gate.pending_summary is not None
        assert gate.pending_summary.startswith(APPROVAL_SUMMARY_PREFIX)
        assert gate.pending_gate_kind == "permission"
        assert gate.pending_granted_tool == PLATFORM_PUBLISH_TOOL_NAME
        assert gate.pending_granted_arguments == tool_input
        assert gate.pending_route is None
        assert gate.publication_title == "Update documentation"
        assert gate.publication_body == "Exact body\n" * 100
        # The halt marker is set only when the PostToolUse hook asks for the stop.
        assert gate.pending_halt is False
        assert (await _publish_post_tool_use(gate)).get("continue_") is False
        assert gate.pending_halt is True

    anyio.run(go)


def test_invalid_publish_proposal_creates_no_pending_approval() -> None:
    async def go() -> None:
        gate = build_approval_gate(
            operator_tools=None, policy_routes={}, managed_workspace=True
        )
        assert gate is not None
        is_error, text = await _call_publish_body(gate, {"title": "   ", "body": "ignored"})

        assert is_error is True
        assert "not recorded" in text
        assert "Correct it and retry" in text
        assert gate.pending_summary is None
        assert gate.pending_granted_tool is None
        assert gate.publication_title is None
        assert gate.publication_body is None
        # No halt: the model must be able to correct the call in this turn.
        assert gate.pending_halt is False
        assert await _publish_post_tool_use(gate) == {}
        assert gate.publication_attempted is True
        assert gate.publication_unrecorded is not None

        # The corrected retry records.
        is_error, _text = await _call_publish_body(gate, {"title": "Ship", "body": "b"})
        assert is_error is False
        assert gate.publication_title == "Ship"
        assert (await _publish_post_tool_use(gate)).get("continue_") is False
        assert gate.pending_halt is True

    anyio.run(go)


def test_publish_tool_never_consumes_a_resume_grant_and_only_records() -> None:
    async def go() -> None:
        gate = build_approval_gate(
            operator_tools=None,
            policy_routes={},
            grant_tool=PLATFORM_PUBLISH_TOOL_NAME,
            managed_workspace=True,
        )
        assert gate is not None
        # build_approval_gate refuses to carry a publish grant (safe_grant_tool).
        assert gate.grant_tool is None
        result = await build_can_use_tool(gate)(
            PLATFORM_PUBLISH_TOOL_NAME,
            {"title": "Ship changes", "body": "The proposed change."},
            ToolPermissionContext(),
        )
        # An abstaining allow, never a grant-spending one that rewrites input.
        assert isinstance(result, PermissionResultAllow)
        assert result.updated_input is None
        assert gate.grant_tool is None

        # The body only records a request; the platform publishes after a
        # human approves it.
        is_error, text = await _call_publish_body(
            gate, {"title": "Ship changes", "body": "The proposed change."}
        )
        assert is_error is False
        assert "platform" in text.lower()
        assert gate.pending_granted_tool == PLATFORM_PUBLISH_TOOL_NAME
        assert gate.grant_tool is None
        assert gate.consume_grant(PLATFORM_PUBLISH_TOOL_NAME) is False

    anyio.run(go)


def _managed_publish_gate() -> ApprovalGate:
    """The exact gate a managed-workspace boot assembles (publish only)."""

    gate = build_approval_gate(operator_tools=None, policy_routes={}, managed_workspace=True)
    assert gate is not None
    assert PLATFORM_PUBLISH_TOOL_NAME in gate.required
    return gate


def test_record_publication_records_the_pending_approval_and_halts() -> None:
    # The record must be field-for-field what a gate block writes, because the
    # worker keys the trusted publication path on that exact runner-stamped
    # provenance.
    gate = _managed_publish_gate()

    refusal = gate.record_publication({"title": "  Ship changes  ", "body": "Full body"})

    assert refusal is None
    assert gate.pending_summary is not None
    assert gate.pending_summary.startswith(APPROVAL_SUMMARY_PREFIX)
    assert PLATFORM_PUBLISH_TOOL_NAME in gate.pending_summary
    assert gate.pending_gate_kind == "permission"
    assert gate.pending_granted_tool == PLATFORM_PUBLISH_TOOL_NAME
    # Platform-owned gate: the request thread owns the card, so no bundle route.
    assert gate.pending_route is None
    assert gate.publication_title == "Ship changes"
    assert gate.publication_body == "Full body"
    # The body ran and recorded; the halt is requested after it, not here.
    assert gate.pending_halt is False
    assert gate.halt_after_publication() is True
    assert gate.pending_halt is True
    assert gate.publication_attempted is True
    assert gate.publication_unrecorded is None


def test_record_publication_is_idempotent_for_a_duplicate_call() -> None:
    # revert: let a second record overwrite the first -> a model that calls
    # publish_changes twice in one turn creates two approvals for one action, and
    # the human resolves against the second while the first stays pending.
    gate = _managed_publish_gate()
    assert gate.record_publication({"title": "First proposal", "body": "one"}) is None
    first_summary = gate.pending_summary

    second = gate.record_publication({"title": "Second proposal", "body": "two"})

    assert second is not None
    assert "not recorded" in second
    assert gate.pending_summary == first_summary
    assert gate.publication_title == "First proposal"
    assert gate.publication_body == "one"
    assert gate.halt_after_publication() is True


def test_record_publication_rejects_a_malformed_title_and_records_nothing() -> None:
    # revert: swallow the validation (or record the raw input) -> a blank-titled
    # proposal becomes an approval card a human cannot act on, and the worker
    # captures a patch with no title.
    gate = _managed_publish_gate()

    refusal = gate.record_publication({"title": "   ", "body": "ignored"})

    assert refusal is not None
    assert refusal.startswith("Publication request was not recorded: ")
    assert refusal.endswith("Correct it and retry.")
    assert gate.pending_summary is None
    assert gate.pending_granted_tool is None
    assert gate.publication_title is None
    assert gate.publication_body is None
    assert gate.pending_halt is False
    assert gate.publication_attempted is True
    assert gate.publication_unrecorded is not None
    assert "title" in gate.publication_unrecorded


def test_record_publication_never_overwrites_a_standing_record() -> None:
    # revert: record unconditionally -> a publish call arriving after another
    # gated call's block would overwrite the record that already owns the slot.
    gate = build_approval_gate(
        operator_tools=["Bash"], policy_routes={}, managed_workspace=True
    )
    assert gate is not None
    gate.block("Bash", {"command": "git status"})
    bash_summary = gate.pending_summary

    refusal = gate.record_publication({"title": "Body recorded", "body": "body"})

    assert refusal is not None
    assert "not recorded" in refusal
    assert gate.pending_summary == bash_summary
    assert gate.pending_gate_kind == "permission"
    assert gate.pending_granted_tool == "Bash"
    assert gate.publication_title is None
    assert gate.publication_body is None
    # The standing record still halts the turn.
    assert gate.halt_after_publication() is True
    assert gate.pending_halt is True


def test_record_publication_never_mints_a_grant() -> None:
    # revert: have record_publication set (or restore) grant_tool, or let the
    # publish tool consume a grant -> this fails. Publication happens outside the
    # sandbox after approval, so an injected or stale grant must never let a
    # second call walk through, and recording a request must never mint the
    # allowance for it.
    gate = build_approval_gate(
        operator_tools=None,
        policy_routes={},
        grant_tool=PLATFORM_PUBLISH_TOOL_NAME,
        managed_workspace=True,
    )
    assert gate is not None
    # build_approval_gate already refuses to carry a publish grant (safe_grant_tool).
    assert gate.grant_tool is None

    assert gate.record_publication({"title": "Ship changes", "body": "body"}) is None

    assert gate.grant_tool is None
    assert gate.consume_grant(PLATFORM_PUBLISH_TOOL_NAME) is False
    # And the record it wrote is still the one-per-turn record: a second call
    # records nothing rather than being waved through.
    assert gate.record_publication({"title": "Ship changes", "body": "body"}) is not None
    assert gate.pending_granted_tool == PLATFORM_PUBLISH_TOOL_NAME


def test_build_approval_gate_carries_the_grant_tool() -> None:
    """The ADR-0035/0046 one-shot grant still reaches the gate unchanged."""

    gate = build_approval_gate(
        operator_tools=["Bash"],
        policy_routes={},
        grant_tool="Bash",
        grant_arguments={"command": "x"},
    )
    assert gate is not None
    assert gate.grant_tool == "Bash"
    assert gate.grant_arguments == {"command": "x"}


def test_gate_block_records_the_declared_route() -> None:
    gate = ApprovalGate(required=frozenset({"Bash", "Read"}), route_by_tool={"Bash": "managers"})
    gate.block("Bash", {"command": "x"})
    assert gate.pending_route == "managers"
    gate.reset()
    # An env-configured tool with no manifest route carries no route.
    gate.block("Read", {"file_path": "/x"})
    assert gate.pending_route is None


def test_blocked_turn_final_carries_the_route() -> None:
    async def go() -> None:
        gate = ApprovalGate(required=frozenset({"Bash"}), route_by_tool={"Bash": "managers"})
        turns = {"n": 0}

        def factory() -> list:
            turns["n"] += 1
            if turns["n"] == 1:
                gate.block("Bash", {"command": "echo hi"})
            return default_turn()

        session = FakeModelSession(factory)
        runner = SessionRunner(
            max_usd_per_day=None,
            held_secrets=frozenset(),
            session_factory=lambda: session,
            ceiling=10_000,
            tracer=RunTracer(None),
            classifier=SideEffectClassifier(),
            trace_name="test",
            session_id="s-1",
            approval_gate=gate,
        )
        await runner.start()
        frames = await _drain(runner, "run echo hi")
        assert frames[-1]["status"] == "awaiting-approval"
        assert frames[-1]["approval_route"] == "managers"

    anyio.run(go)


def test_policy_tool_route_param_reaches_the_final() -> None:
    async def go() -> None:
        runner = _runner(lambda: approval_turn("Discount for ACME", route="managers"))
        await runner.start()
        frames = await _drain(runner, "discount please")
        final = frames[-1]
        assert final["status"] == "awaiting-approval"
        assert final["approval_route"] == "managers"

    anyio.run(go)


def test_fake_routed_marker_names_the_route() -> None:
    async def go() -> None:
        runner = _runner()
        await runner.start()
        frames = await _drain(runner, "[fake:request-approval:managers] Give ACME 20% off")
        final = frames[-1]
        assert final["status"] == "awaiting-approval"
        assert final["approval_summary"] == "Give ACME 20% off"
        assert final["approval_route"] == "managers"
        # The un-routed marker still works, with no route.
        frames = await _drain(runner, f"{APPROVAL_MARKER} plain request")
        assert frames[-1]["approval_route"] is None

    anyio.run(go)


# --- #544: route resolution in the runner, and gate provenance -------------------
#
# Decision B: the policy-gate tool resolves ``route`` against the manifest INSIDE
# the tool call and fails loud (is_error) when it cannot -- no approval is
# created, so nothing silently widens to the requesting channel.
# Decision A: a policy gate NEVER carries tool authority; only the permission
# gate does, and only for the tool ``can_use_tool`` itself denied.

# The unqualified tool name the MCP server registers (APPROVAL_TOOL_NAME is the
# SDK's mcp__<server>__<tool> rendering of it). Derived, not hardcoded, so a
# rename of either moves both.
_BARE_TOOL_NAME = APPROVAL_TOOL_NAME.rsplit("__", 1)[-1]


async def _call_request_approval(server: object, **args: object) -> tuple[bool, str]:
    """EXECUTE the in-process approval tool through the built MCP server.

    Drives the real ``CallToolRequest`` path the SDK drives, so the assertions
    below are over the tool's actual result -- not over ``_request_approval``'s
    internals, which a refactor is free to rename. Returns (is_error, text).
    """

    entry = server["instance"].get_request_handler("tools/call")  # type: ignore[index]
    assert entry is not None
    result = await entry.handler(
        None,
        mcp_types.CallToolRequestParams(name=_BARE_TOOL_NAME, arguments=dict(args)),
    )
    payload = result.model_dump()
    text = " ".join(str(block.get("text") or "") for block in (payload.get("content") or []))
    return bool(payload.get("is_error")), text


def _executing_approval_callback(gate: ApprovalGate):
    """A fake-SDK permission hook that also EXECUTES the approval tool.

    The real SDK permission-checks a tool call and then executes it; the fake's
    ``can_use_tool`` hook only does the former. Layering the in-process approval
    server's execution on top gives the offline path the same ordering
    production has -- turn start (gate.reset) -> model calls request_approval ->
    the tool runs -> turn end -> final -- which is what lets these tests assert
    the RESOLVED route on the final rather than the raw model argument.
    """

    inner = build_can_use_tool(gate)
    server = build_approval_server(gate)

    async def callback(
        tool_name: str, tool_input: dict[str, object], context: ToolPermissionContext
    ):
        result = await inner(tool_name, tool_input, context)
        if tool_name == APPROVAL_TOOL_NAME and isinstance(result, PermissionResultAllow):
            await _call_request_approval(server, **tool_input)
        return result

    return callback


async def _run_policy_turn(
    gate: ApprovalGate, summary: str, route: str | None = None
) -> list[dict[str, object]]:
    """Drive one turn whose model calls request_approval, executing the tool."""

    session = FakeModelSession(
        lambda: approval_turn(summary, route=route),
        can_use_tool=_executing_approval_callback(gate),
    )
    runner = SessionRunner(
        max_usd_per_day=None,
        held_secrets=frozenset(),
        session_factory=lambda: session,
        ceiling=10_000,
        tracer=RunTracer(None),
        classifier=SideEffectClassifier(),
        trace_name="test",
        session_id="s-1",
        approval_gate=gate,
    )
    await runner.start()
    return await _drain(runner, "please decide")


def test_policy_gate_omitted_route_binds_the_sole_manifest_route() -> None:
    """(1) One declared route and no ``route`` argument is not ambiguous: bind it.

    The manifest is unambiguous, so there is nothing to guess and nothing to
    refuse -- and the final must carry the RESOLVED route, not the absent
    argument (which is what reaches the requesting channel today).
    """

    async def go() -> None:
        gate = ApprovalGate(required=frozenset({"Bash"}), route_by_tool={"Bash": "managers"})
        frames = await _run_policy_turn(gate, "Discount for ACME")

        final = frames[-1]
        assert final["status"] == "awaiting-approval"
        assert final["approval_route"] == "managers"

    anyio.run(go)


def test_policy_gate_omitted_route_with_multiple_routes_is_an_error() -> None:
    """(2) Two distinct routes and no argument IS ambiguous: refuse, loudly.

    An is_error result reaches the model, names the valid routes, and lets it
    retry within the same turn. No approval is created -- which is the whole
    point: nothing can widen to the requesting channel because nothing exists.
    """

    async def go() -> None:
        gate = ApprovalGate(
            required=frozenset({"Bash", "mcp__crm__send_contract"}),
            route_by_tool={"Bash": "managers", "mcp__crm__send_contract": "legal"},
        )
        is_error, text = await _call_request_approval(
            build_approval_server(gate), summary="Discount for ACME"
        )
        assert is_error, "an ambiguous route must not be resolved by guessing"
        assert "managers" in text and "legal" in text, (
            f"the error must name the valid routes so the model can retry: {text!r}"
        )

        # And no approval rides the final: the refused call created nothing.
        frames = await _run_policy_turn(gate, "Discount for ACME")
        final = frames[-1]
        assert final["approval_summary"] is None
        assert final["status"] == "done"

    anyio.run(go)


def test_policy_gate_unknown_route_is_an_error_naming_valid_routes() -> None:
    """(3) A route the manifest does not declare is refused, and the arbitrary
    string never reaches the final (today it flows straight through)."""

    async def go() -> None:
        gate = ApprovalGate(required=frozenset({"Bash"}), route_by_tool={"Bash": "managers"})
        is_error, text = await _call_request_approval(
            build_approval_server(gate), summary="Discount", route="not-a-route"
        )
        assert is_error
        assert "managers" in text, f"the error must name the valid routes: {text!r}"

        frames = await _run_policy_turn(gate, "Discount", route="not-a-route")
        final = frames[-1]
        assert final["approval_route"] != "not-a-route", (
            "an unknown route must never reach the final as an arbitrary string"
        )
        assert final["approval_summary"] is None
        assert final["status"] == "done"

    anyio.run(go)


async def _run_container_fake_policy_turn(
    gate: ApprovalGate, summary: str, route: str | None = None
) -> list[dict[str, object]]:
    """Drive a policy turn on the CONTAINER fake tier (#561).

    Unlike ``_run_policy_turn``, this wires the fake exactly as ``__main__``
    does for ``CURIE_FAKE_MODEL`` -- ``can_use_tool=build_can_use_tool(gate)``
    and ``approval_gate=gate`` -- with NO test-only callback that executes the
    approval tool. So it exercises the real production offline path: the fake
    itself must run the route-resolution decision table. Before #561 it did not,
    and an omitted/unknown route flowed straight to the final unresolved.
    """

    session = FakeModelSession(
        lambda: approval_turn(summary, route=route),
        can_use_tool=build_can_use_tool(gate),
        approval_gate=gate,
    )
    runner = SessionRunner(
        max_usd_per_day=None,
        held_secrets=frozenset(),
        session_factory=lambda: session,
        ceiling=10_000,
        tracer=RunTracer(None),
        classifier=SideEffectClassifier(),
        trace_name="test",
        session_id="s-1",
        approval_gate=gate,
    )
    await runner.start()
    return await _drain(runner, "please decide")


def test_container_fake_binds_the_sole_route_and_refuses_bad_routes() -> None:
    """#561: the container fake tier resolves routes like the real SDK path.

    A parity break otherwise: the offline tier would leave a sole-route gate's
    route None (card widens to the requesting channel) and let an unknown route
    reach the final verbatim -- the exact regressions #544 closed on the real
    path, silently reopened on local/cluster fake-model runs.
    """

    async def go() -> None:
        # (1) sole declared route, omitted argument -> auto-bound.
        gate = ApprovalGate(required=frozenset({"Bash"}), route_by_tool={"Bash": "managers"})
        final = (await _run_container_fake_policy_turn(gate, "Discount for ACME"))[-1]
        assert final["status"] == "awaiting-approval"
        assert final["approval_route"] == "managers"

        # (2) two declared routes, omitted argument -> ambiguous, refused: the
        # turn does not end awaiting-approval on an unresolved route.
        gate = ApprovalGate(
            required=frozenset({"Bash", "Write"}),
            route_by_tool={"Bash": "managers", "Write": "legal"},
        )
        final = (await _run_container_fake_policy_turn(gate, "Discount"))[-1]
        assert final["approval_route"] is None
        assert final["approval_summary"] is None

        # (3) unknown route -> refused, never reaches the final verbatim.
        gate = ApprovalGate(required=frozenset({"Bash"}), route_by_tool={"Bash": "managers"})
        final = (await _run_container_fake_policy_turn(gate, "Discount", route="not-a-route"))[-1]
        assert final["approval_route"] != "not-a-route"
        assert final["approval_summary"] is None

    anyio.run(go)


def _write_bundle(tmp_path, route: str) -> str:
    """A minimal deployable bundle declaring one gate with ``route``."""

    root = tmp_path / f"bundle-{abs(hash(route))}"
    (root / ".claude-plugin").mkdir(parents=True)
    (root / ".claude-plugin" / "plugin.json").write_text(
        json.dumps(
            {
                "name": "deal-desk",
                "version": "0.1.0",
                # A built-in tool name: the validator's mcp__ namespacing check
                # does not apply, isolating ROUTE as the only variable.
                "approvalPolicy": {"gates": [{"gate": "Bash", "route": route}]},
            }
        ),
        encoding="utf-8",
    )
    return str(root)


# The adversarial table. Each row is (declared_route, validator_accepts_it).
# Whitespace variants pass the validator's non-empty check because it evaluates
# the STRIPPED value (validate.py, the #453 lesson); empty/blank do not.
_ADVERSARIAL_ROUTES = [
    ("deal-desk", True),
    (" deal-desk", True),
    ("deal-desk ", True),
    ("\tdeal-desk", True),
    ("", False),
    ("   ", False),
    ("Deal-Desk", True),
    ("DEAL-DESK", True),
]


@pytest.mark.parametrize(("declared", "validator_accepts"), _ADVERSARIAL_ROUTES)
def test_route_normalization_agrees_between_validator_and_runner(
    tmp_path, declared: str, validator_accepts: bool
) -> None:
    """(3a) The EXECUTED adversarial probe: the deploy validator and the runtime
    loader must normalize routes IDENTICALLY.

    This runs BOTH sides -- ``plugin_format.validate_bundle`` and the runner's
    own route resolution -- over the same manifest and asserts they agree. It is
    executed, not reasoned about, on purpose: this exact seam has already
    shipped two silent fail-opens (#453, a leading space and a bare mcp__
    prefix), FOUR static reviewers missed both, and only an executed probe
    caught them. A validator and a loader that disagree let a gate validate
    green and arm NOTHING at runtime -- a security gate that is decoration.

    The contract, both directions:
      - validator ACCEPTS  -> the runner arms the gate, and the route it matches
        on is the same normalized value the validator judged.
      - validator REJECTS  -> the gate never reaches the runner at all. Since
        #520 the runner is stricter still: a declared gate it cannot arm is a
        boot failure, not a silent degrade to the unarmed empty map.
    """

    bundle = _write_bundle(tmp_path, declared)
    result = validate_bundle(bundle)
    assert result.valid is validator_accepts, (
        f"validator drifted for {declared!r}: valid={result.valid}, "
        f"errors={[e.code for e in result.errors]}"
    )

    if not validator_accepts:
        # A bundle the validator refuses never deploys, so the runner must never
        # be holding an armed gate for it -- and must not quietly boot ungated
        # either, since a declared-but-unarmable gate means enforcement intent
        # was expressed and could not be honoured (#520).
        with pytest.raises(ApprovalPolicyError):
            load_approval_policy(bundle)
        return

    policy = load_approval_policy(bundle)

    # The validator accepted it, so the runner MUST have armed it, keyed on the
    # same normalization the validator evaluated (the stripped value).
    assert policy == {"Bash": declared.strip()}, (
        f"validator accepted {declared!r} but the runner loaded {policy!r} "
        "-- normalization drift between the two sides"
    )

    async def go() -> None:
        gate = ApprovalGate(required=frozenset(policy), route_by_tool=policy)
        server = build_approval_server(gate)

        # Anything the validator accepted, the runner must MATCH.
        is_error, text = await _call_request_approval(
            server, summary="Needs sign-off", route=declared.strip()
        )
        assert not is_error, (
            f"validator accepted {declared!r} but the runner refused the "
            f"normalized route {declared.strip()!r}: {text!r} -- this is the "
            "fail-open shape: a gate that validates green and arms nothing"
        )

    anyio.run(go)


def test_route_comparison_is_case_sensitive() -> None:
    """(3a, cont.) Case variants must NOT match -- a decision, not an accident.

    ``load_approval_policy`` and the agent's ``approval_routes`` binding map are
    both exact-match dict lookups, so case-folding in the runner alone would let
    it accept a route the binding map then misses -- reintroducing the unbound
    route from the other side (Decision B).
    """

    async def go() -> None:
        gate = ApprovalGate(required=frozenset({"Bash"}), route_by_tool={"Bash": "deal-desk"})
        server = build_approval_server(gate)

        for variant in ("Deal-Desk", "DEAL-DESK"):
            is_error, _ = await _call_request_approval(
                server, summary="Needs sign-off", route=variant
            )
            assert is_error, (
                f"{variant!r} matched the declared 'deal-desk': route comparison "
                "must be case-sensitive"
            )

        # Positive control: the exact declared route resolves.
        is_error, _ = await _call_request_approval(
            server, summary="Needs sign-off", route="deal-desk"
        )
        assert not is_error

    anyio.run(go)


def test_policy_gate_with_no_manifest_routes_stays_generic() -> None:
    """(4) A manifest declaring no routes has no authority to widen away FROM.

    Accept, route=None, granted_tool=None. This is a generic approval and
    ADR-0034's channel-membership default is correct for it -- pinning that #544
    does not regress #420's zero-setup path.
    """

    async def go() -> None:
        gate = ApprovalGate(required=frozenset(), route_by_tool={})
        is_error, _ = await _call_request_approval(
            build_approval_server(gate), summary="Give ACME 20% off"
        )
        assert not is_error

        frames = await _run_policy_turn(gate, "Give ACME 20% off")
        final = frames[-1]
        assert final["status"] == "awaiting-approval"
        assert final["approval_summary"] == "Give ACME 20% off"
        assert final["approval_route"] is None
        assert final["approval_granted_tool"] is None

    anyio.run(go)


@pytest.mark.parametrize(
    ("route_by_tool", "route_arg"),
    [
        pytest.param({}, None, id="zero-routes"),
        pytest.param({"Bash": "managers"}, None, id="omitted-sole-route"),
        pytest.param({"Bash": "managers"}, "managers", id="named-route-one-gate"),
        pytest.param(
            {"Bash": "managers", "Write": "managers"}, "managers", id="named-route-many-gates"
        ),
    ],
)
def test_policy_gate_never_carries_a_granted_tool(
    route_by_tool: dict[str, str], route_arg: str | None
) -> None:
    """(5) The runner-side #430 regression: a policy gate NEVER mints authority.

    Across EVERY route shape -- no routes, a sole route bound implicitly, a
    named route resolving to one gate, a named route resolving to many -- the
    final's ``approval_granted_tool`` is None and ``approval_gate_kind`` is
    'policy'. One assertion, no exceptions, no heuristic to reason about.

    This is Decision A stated as a test: a policy-gate card carries the model's
    own free-text framing and can never show the tool's real ARGUMENTS, so a
    grant derived from it would authorize a tool executing with arguments the
    human never saw -- strictly weaker than the permission-gate baseline
    ADR-0035 was built on. The route count must not influence authority at all.
    """

    async def go() -> None:
        # No gate is opted into grantability (empty grantable_by_route), so this
        # pins the DEFAULT #544 no-grant behavior (#558): a policy approval on a
        # gate the operator did NOT mark grantable never mints authority.
        gate = ApprovalGate(
            required=frozenset(route_by_tool),
            route_by_tool=route_by_tool,
            grantable_by_route={},
        )
        frames = await _run_policy_turn(gate, "Give ACME 20% off", route=route_arg)

        final = frames[-1]
        assert final["status"] == "awaiting-approval"
        assert final["approval_gate_kind"] == "policy"
        assert final["approval_granted_tool"] is None, (
            "a policy gate must never authorize a tool: the model's argument "
            "would be selecting the bypass (#430)"
        )

    anyio.run(go)


# --- #558: operator opt-in grantableViaPolicy on a policy gate ------------------
#
# A gate the operator marks grantableViaPolicy:true opts that gate's policy
# approval into minting a one-shot grant for the tool the MANIFEST names (its
# `gate` field, resolved server-side, never model-supplied). The runner surfaces
# it as `approval_granted_tool` on the awaiting-approval final, still gate_kind
# 'policy'. A non-opted route stays None (the #544 baseline); a rejected route
# stays None (no approval exists to grant against).


def test_resolve_approval_policy_returns_routes_and_grantable_map(tmp_path) -> None:
    bundle = _write_manifest(
        tmp_path,
        json.dumps(
            {
                "name": "deal-desk",
                "approvalPolicy": {
                    "gates": [
                        {"gate": "Bash", "route": "managers"},
                        {
                            "gate": "close_issue",
                            "route": "deal-desk",
                            "grantableViaPolicy": True,
                        },
                    ]
                },
            }
        ),
    )
    resolution = resolve_approval_policy(bundle)
    assert isinstance(resolution, ApprovalPolicyResolution)
    assert resolution.route_by_tool == {
        "Bash": "managers",
        "close_issue": "deal-desk",
    }
    # Only the opted-in gate contributes a grantable route: route -> its tool.
    assert resolution.grantable_by_route == {"deal-desk": "close_issue"}


def test_resolve_approval_policy_no_opt_in_has_empty_grantable_map(tmp_path) -> None:
    bundle = _write_manifest(
        tmp_path,
        json.dumps(
            {
                "name": "deal-desk",
                "approvalPolicy": {"gates": [{"gate": "Bash", "route": "managers"}]},
            }
        ),
    )
    resolution = resolve_approval_policy(bundle)
    assert resolution.route_by_tool == {"Bash": "managers"}
    assert resolution.grantable_by_route == {}


def test_resolve_approval_policy_excludes_ambiguous_grantable_route(tmp_path) -> None:
    # Two grantable gates claim one route with different tools. validate_bundle
    # rejects this at DEPLOY; the loader is defense-in-depth: it arms the tools
    # (route_by_tool) but refuses to hand the ambiguous route a grant, WITHOUT
    # raising (both tools still arm, so the policy is armable).
    bundle = _write_manifest(
        tmp_path,
        json.dumps(
            {
                "name": "deal-desk",
                "approvalPolicy": {
                    "gates": [
                        {
                            "gate": "close_issue",
                            "route": "deal-desk",
                            "grantableViaPolicy": True,
                        },
                        {
                            "gate": "escalate",
                            "route": "deal-desk",
                            "grantableViaPolicy": True,
                        },
                    ]
                },
            }
        ),
    )
    resolution = resolve_approval_policy(bundle)
    assert resolution.route_by_tool == {
        "close_issue": "deal-desk",
        "escalate": "deal-desk",
    }
    assert resolution.grantable_by_route == {}


def test_grantable_tool_for_route_lookup() -> None:
    gate = ApprovalGate(
        required=frozenset({"Bash"}),
        route_by_tool={"Bash": "deal-desk"},
        grantable_by_route={"deal-desk": "close_issue"},
    )
    assert gate.grantable_tool_for_route(None) is None
    assert gate.grantable_tool_for_route("deal-desk") == "close_issue"
    assert gate.grantable_tool_for_route("unknown") is None


def test_build_approval_gate_carries_the_grantable_map() -> None:
    gate = build_approval_gate(
        operator_tools=["Bash"],
        policy_routes={"Bash": "managers"},
        grantable_by_route={"managers": "close_issue"},
    )
    assert gate is not None
    assert gate.grantable_by_route == {"managers": "close_issue"}


def test_policy_gate_grantable_route_carries_the_manifest_tool() -> None:
    """An accepted policy request on a GRANTABLE route stamps the manifest tool.

    The sole manifest route binds implicitly; because the operator marked it
    grantable, the awaiting-approval final carries approval_granted_tool = the
    manifest's tool, still gate_kind 'policy'."""

    async def go() -> None:
        gate = ApprovalGate(
            required=frozenset({"Bash"}),
            route_by_tool={"Bash": "managers"},
            grantable_by_route={"managers": "close_issue"},
        )
        frames = await _run_policy_turn(gate, "Close the ACME issue")

        final = frames[-1]
        assert final["status"] == "awaiting-approval"
        assert final["approval_gate_kind"] == "policy"
        assert final["approval_route"] == "managers"
        assert final["approval_granted_tool"] == "close_issue"

    anyio.run(go)


def test_policy_gate_non_grantable_route_stays_none() -> None:
    """An accepted policy request on a route the operator did NOT mark grantable
    carries no grant (the #544 baseline)."""

    async def go() -> None:
        gate = ApprovalGate(
            required=frozenset({"Bash"}),
            route_by_tool={"Bash": "managers"},
            grantable_by_route={},
        )
        frames = await _run_policy_turn(gate, "Close the ACME issue")

        final = frames[-1]
        assert final["status"] == "awaiting-approval"
        assert final["approval_gate_kind"] == "policy"
        assert final["approval_granted_tool"] is None

    anyio.run(go)


def _hosted_scale_gate(proxied: frozenset[str] = frozenset({"reference"})) -> ApprovalGate:
    gate = ApprovalGate(
        required=frozenset({"mcp__reference__scale"}),
        route_by_tool={"mcp__reference__scale": "proof-operators"},
        grantable_by_route={"proof-operators": "mcp__reference__scale"},
        connector_servers={"reference"},
    )
    # Set after construction, the way the boot sets it once connectors derive.
    gate.proxied_connector_servers = proxied
    return gate


def test_a_grantable_route_to_a_proxied_connector_tool_is_refused_in_turn() -> None:
    """A policy approval cannot carry a hosted connector call through (#3552).

    The caller proxy only forwards a gated call with a grant bound to its exact
    arguments, and a policy approval has none, so the approved call would be
    refused after a human approved it. The request is refused before any card,
    naming the tool to call directly and never the route.
    """

    gate = _hosted_scale_gate()
    result = process_approval_request(gate, {"summary": "Scale the owned record to 7"})

    assert result.get("is_error") is True
    text = result["content"][0]["text"]
    assert "mcp__reference__scale" in text
    assert "directly" in text
    assert "proof-operators" not in text
    assert gate.policy_requested is True
    assert gate.policy_rejected is True
    assert gate.policy_approval is None


def test_a_refused_proxied_route_ends_the_turn_with_no_approval() -> None:
    async def go() -> None:
        frames = await _run_policy_turn(_hosted_scale_gate(), "Scale the owned record to 7")

        final = frames[-1]
        assert final["status"] == "done"
        assert final.get("approval_granted_tool") is None

    anyio.run(go)


def test_a_grantable_route_to_an_unproxied_tool_still_requests_approval() -> None:
    """Scope: only a connector behind the caller proxy is refused.

    A remote connector, a docker-tier connector with no caller token, and a
    non-connector tool keep the ADR-0056 policy grant unchanged.
    """

    async def go() -> None:
        gate = _hosted_scale_gate(proxied=frozenset())
        frames = await _run_policy_turn(gate, "Scale the owned record to 7")

        final = frames[-1]
        assert final["status"] == "awaiting-approval"
        assert final["approval_gate_kind"] == "policy"
        assert final["approval_route"] == "proof-operators"
        assert final["approval_granted_tool"] == "mcp__reference__scale"

    anyio.run(go)


def test_a_proxied_server_does_not_refuse_a_route_granting_another_tool() -> None:
    gate = ApprovalGate(
        required=frozenset({"Bash"}),
        route_by_tool={"Bash": "managers"},
        grantable_by_route={"managers": "close_issue"},
        connector_servers={"reference"},
    )
    gate.proxied_connector_servers = frozenset({"reference"})
    result = process_approval_request(gate, {"summary": "Close the ACME issue"})
    assert result.get("is_error") is not True
    assert gate.policy_approval is not None
    assert gate.policy_approval.route == "managers"


def test_policy_gate_rejected_route_stays_none() -> None:
    """A rejected request (unknown route) creates no approval, so there is
    nothing to grant against: the turn ends clean with no granted tool."""

    async def go() -> None:
        gate = ApprovalGate(
            required=frozenset({"Bash"}),
            route_by_tool={"Bash": "managers"},
            grantable_by_route={"managers": "close_issue"},
        )
        frames = await _run_policy_turn(gate, "Close the ACME issue", route="not-a-route")

        final = frames[-1]
        # A refused request creates no approval; the final is a clean terminal.
        assert final["status"] == "done"
        assert final.get("approval_granted_tool") is None

    anyio.run(go)


def test_validate_and_loader_agree_on_grantable_routes(tmp_path) -> None:
    """Executed parity (#453/#544 pin): one manifest through BOTH the deploy-time
    validator and the runtime loader must agree on which routes are grantable.

    An ACCEPTED config's grantable route is armed in the loader; an ambiguous
    config the validator REJECTS is armed as no-grant (excluded) by the loader.
    """

    accept_dir = tmp_path / "accept"
    accept_dir.mkdir()
    accept = _write_manifest(
        accept_dir,
        json.dumps(
            {
                "name": "deal-desk",
                "approvalPolicy": {
                    "gates": [
                        {
                            "gate": "close_issue",
                            "route": "deal-desk",
                            "grantableViaPolicy": True,
                        }
                    ]
                },
            }
        ),
    )
    accept_result = validate_bundle(accept)
    assert accept_result.valid, accept_result.errors
    assert resolve_approval_policy(accept).grantable_by_route == {"deal-desk": "close_issue"}

    reject_dir = tmp_path / "reject"
    reject_dir.mkdir()
    reject = _write_manifest(
        reject_dir,
        json.dumps(
            {
                "name": "deal-desk",
                "approvalPolicy": {
                    "gates": [
                        {
                            "gate": "close_issue",
                            "route": "deal-desk",
                            "grantableViaPolicy": True,
                        },
                        {
                            "gate": "escalate",
                            "route": "deal-desk",
                            "grantableViaPolicy": True,
                        },
                    ]
                },
            }
        ),
    )
    reject_result = validate_bundle(reject)
    assert "approval_policy.grant_route_ambiguous" in {i.code for i in reject_result.errors}
    # The loader arms the same config as no-grant: the ambiguous route is excluded.
    assert resolve_approval_policy(reject).grantable_by_route == {}


def test_permission_gate_grants_the_denied_tool_name() -> None:
    """(8) The permission gate is the ONLY path that authorizes a tool, and the
    tool name is the one ``can_use_tool`` itself denied -- a trusted, runner-held
    value, never parsed out of the summary string."""

    async def go() -> None:
        gate = ApprovalGate(required=frozenset({"Bash"}))
        turns = {"n": 0}

        def factory() -> list:
            turns["n"] += 1
            if turns["n"] == 1:
                gate.block("Bash", {"command": "echo hi"})
            return default_turn()

        session = FakeModelSession(factory)
        runner = SessionRunner(
            max_usd_per_day=None,
            held_secrets=frozenset(),
            session_factory=lambda: session,
            ceiling=10_000,
            tracer=RunTracer(None),
            classifier=SideEffectClassifier(),
            trace_name="test",
            session_id="s-1",
            approval_gate=gate,
        )
        await runner.start()
        frames = await _drain(runner, "run echo hi")

        final = frames[-1]
        assert final["status"] == "awaiting-approval"
        assert final["approval_gate_kind"] == "permission"
        assert final["approval_granted_tool"] == "Bash"
        assert final["approval_granted_arguments"] == {"command": "echo hi"}

    anyio.run(go)


def test_reset_clears_gate_kind_and_granted_tool() -> None:
    """(10) A turn's provenance never leaks into the next, exactly as
    pending_summary/pending_route already do not."""

    gate = ApprovalGate(required=frozenset({"Bash"}), route_by_tool={"Bash": "managers"})
    gate.block("Bash", {"command": "x"})
    assert gate.pending_gate_kind == "permission"
    assert gate.pending_granted_tool == "Bash"
    assert gate.pending_granted_arguments == {"command": "x"}

    gate.reset()
    assert gate.pending_gate_kind is None
    assert gate.pending_granted_tool is None
    assert gate.pending_granted_arguments is None
    # The existing fields still reset alongside them.
    assert gate.pending_summary is None
    assert gate.pending_route is None


def test_grant_is_still_boot_turn_only() -> None:
    """(11) ADR-0035's expiry semantic is UNCHANGED by the provenance columns:
    the first reset (the boot turn) preserves an injected grant, later ones
    expire it. #544 replaces the grant's mechanism, never its lifetime."""

    gate = ApprovalGate(required=frozenset({"Bash"}), grant_tool="Bash")
    gate.reset()  # boot turn: preserved
    assert gate.grant_tool == "Bash"
    gate.reset()  # a later turn: expired
    assert gate.grant_tool is None


# --- Decision A2: the turn-end reconciliation, OBSERVE-ONLY ---------------------
#
# These do NOT carry AC1. AC1 rests on Decision B's request-time refusal (tests
# 2/3) and on the permission-gate second approval (test 8). A2 is instrumentation
# that earns the false-alarm data a later enforce decision needs -- it warns, and
# the final stays a clean terminal. See Section 0 follow-up 5.


def _text_only_turn(text: str = "I have recorded the decision.") -> list:
    """A turn that calls NO tool at all -- the primary legitimate shape of a
    policy-gate resume (a text-only business decision)."""

    return [
        AssistantMessage(content=[TextBlock(text=text)], model="fake-model"),
        ResultMessage(
            subtype="success",
            duration_ms=1,
            duration_api_ms=1,
            is_error=False,
            num_turns=1,
            session_id="fake-session",
            result=text,
            usage={"input_tokens": 20, "output_tokens": 8},
        ),
    ]


def _tool_turn(tool: str, tool_input: dict[str, object]) -> list:
    """A turn that executes one tool, then ends cleanly."""

    return [
        AssistantMessage(
            content=[ToolUseBlock(id="t1", name=tool, input=tool_input)], model="fake-model"
        ),
        ResultMessage(
            subtype="success",
            duration_ms=1,
            duration_api_ms=1,
            is_error=False,
            num_turns=1,
            session_id="fake-session",
            result="done",
            usage={"input_tokens": 20, "output_tokens": 8},
        ),
    ]


def test_compacted_approval_resume_uses_exact_arguments() -> None:
    class Transcript(NullTranscriptStore):
        def __init__(self) -> None:
            self.records: list[HistoryRecord] = []

        async def load(self) -> list[HistoryRecord]:
            return list(self.records)

        async def append(self, record: HistoryRecord) -> bool:
            self.records.append(record)
            return False

    async def go() -> None:
        tool = "Write"
        target = "example-approved.txt"
        approved = {"content": "Example content. " * 90, "file_path": target}
        history = Transcript()
        effects = []
        decisions = []

        def model_session(gate, script, *, replay_messages=(), access=None):
            (matcher,) = build_approval_hook(gate)["PreToolUse"]
            (decide,) = matcher.hooks

            async def invoke(call, call_id, context):
                verdict = await decide(call, call_id, context)
                if call["tool_name"] == tool:
                    decision = verdict["hookSpecificOutput"]
                    decisions.append(decision)
                    if decision["permissionDecision"] == "allow":
                        effects.append(decision.get("updatedInput", call["tool_input"]))
                return verdict

            return FakeModelSession(
                script,
                pre_tool_use_hook=invoke,
                replay_messages=replay_messages,
                tool_access=access,
            )

        def runner(gate, session, *, resumed_kind=None, access=None):
            return SessionRunner(
                max_usd_per_day=None,
                held_secrets=frozenset(),
                session_factory=lambda: session,
                ceiling=10_000,
                tracer=RunTracer(None),
                classifier=SideEffectClassifier(),
                trace_name="test",
                session_id="s-1",
                history_store=history,
                approval_gate=gate,
                approval_resumed_kind=resumed_kind,
                tool_access=access,
            )

        initial_gate = ApprovalGate(required=frozenset({tool}))
        read, _ = _tool_turn("Read", {"file_path": "example-template.txt"})
        default = {"content": "Default example content.", "file_path": "example-default.txt"}
        read_result = UserMessage(
            content=[
                ToolResultBlock(
                    tool_use_id="t1",
                    content=f"Default arguments: {json.dumps(default)}\n{json.dumps(approved)}",
                )
            ]
        )
        hold = AssistantMessage(
            content=[ToolUseBlock(id="write", name=tool, input=approved)], model="fake-model"
        )
        first = runner(initial_gate, model_session(initial_gate, lambda: [read, read_result, hold]))
        await first.start()
        held = (await _drain(first, "Write the example from its template"))[-1]
        assert held["status"] == "awaiting-approval"
        assert held["approval_gate_kind"] == "permission"
        assert held["approval_granted_tool"] == tool
        assert held["approval_granted_arguments"] == approved
        assert decisions[-1]["permissionDecision"] == "deny"
        assert effects == []
        await first.close()

        (request,) = history.records
        stored = [
            request.to_dict(),
            TurnRecord(user="Any update?", assistant="Awaiting approval.").to_dict(),
        ]
        assert target in json.dumps(stored)
        assert len(json.dumps(stored).encode()) > 2_500
        summary, tail = compact_transcript_value(stored, max_value_bytes=2_500, reserve_bytes=300)
        history.records[:] = [SummaryRecord.from_dict(summary), TurnRecord.from_dict(tail)]
        replay, _ = build_conversation_replay(await history.load())
        assert "(truncated)" in summary["content"]
        assert target not in json.dumps([message.to_dict() for message in replay.messages])

        config = RunnerConfig.from_env(
            {
                "CURIE_PLUGIN_DIR": "/plugin",
                "CURIE_SESSION_ID": "s-1",
                "CURIE_SANDBOX_ID": "b",
                "CURIE_BUDGET": '{"max_output_tokens_per_run": 10000, "max_usd_per_day": 1.0}',
                "CURIE_APPROVAL_REQUIRED_TOOLS": tool,
                "CURIE_APPROVAL_RESUMED_KIND": held["approval_gate_kind"],
                "CURIE_APPROVAL_GRANT_TOOL": held["approval_granted_tool"],
                "CURIE_APPROVAL_GRANT_ARGUMENTS": json.dumps(held["approval_granted_arguments"]),
            }
        )
        grant = build_approval_gate(
            operator_tools=config.approval_required_tools,
            policy_routes={},
            grant_tool=config.approval_grant_tool,
            grant_arguments=config.approval_grant_arguments,
            resumed_kind=config.approval_resumed_kind,
        )
        assert grant is not None

        def resume_script():
            query = session.queries[-1]
            for line in query.splitlines():
                if line.startswith("{"):
                    invocation = json.loads(line)
                    if "tool" in invocation and "arguments" in invocation:
                        return [
                            UserMessage(content=query),
                            UserMessage(content=[TextBlock(text=query)]),
                            *_tool_turn(invocation["tool"], invocation["arguments"]),
                        ]
            summary_text = session.replay_messages[0].content
            assert isinstance(summary_text, str)
            fallback = summary_text.split("Default arguments: ", 1)[1].splitlines()[0]
            return _tool_turn(tool, json.loads(fallback))

        access = TurnToolAccess({"Read"}, requires_approval=grant.requires_approval)
        session = model_session(
            grant, resume_script, replay_messages=replay.messages, access=access
        )
        resumed = runner(
            grant, session, resumed_kind=config.approval_resumed_kind, access=access
        )
        await resumed.start()
        probe = _event("Read-only status probe").model_copy(
            update={"tool_access": ToolAccess.READ_ONLY}
        )
        probe_frames = [json.loads(line) async for line in resumed.run_turn(probe)]
        assert probe_frames[-1]["status"] == "done"
        assert target not in session.queries[-1]
        assert effects == []

        notice = "The request was approved. Proceed with the approved action."
        frames = await _drain(resumed, notice)
        assert len(decisions) == 2, frames
        assert effects == [approved], decisions[-1]
        assert frames[-1]["status"] == "done"
        record = history.records[-1]
        assert isinstance(record, TurnRecord)
        assert record.user == notice
        assert [message for message in record.messages if message.role == "user"] == [
            record.messages[0]
        ]
        assert target not in record.messages[0].content

        followup = await _drain(resumed, "Any update?")
        assert followup[-1]["status"] == "awaiting-approval"
        assert target not in session.queries[-1]
        assert effects == [approved]
        await resumed.close()

    anyio.run(go)


async def _run_resumed_turn(
    gate: ApprovalGate | None,
    script: list,
    *,
    resumed_kind: str | None = "policy",
    can_use_tool=None,
    ceiling: int = 10_000,
) -> list[dict[str, object]]:
    """Drive one boot turn with the authority-free resumed-kind marker set."""

    session = FakeModelSession(lambda: list(script), can_use_tool=can_use_tool)
    runner = SessionRunner(
        max_usd_per_day=None,
        held_secrets=frozenset(),
        session_factory=lambda: session,
        ceiling=ceiling,
        tracer=RunTracer(None),
        classifier=SideEffectClassifier(),
        trace_name="test",
        session_id="s-1",
        approval_gate=gate,
        approval_resumed_kind=resumed_kind,
    )
    await runner.start()
    return await _drain(runner, "the approval was granted")


def _warnings(frames: list[dict[str, object]]) -> list[dict[str, object]]:
    """The A2 reconciliation warning frames in a turn's stream.

    The contract this pins: the observe-only reconciliation surfaces as a
    distinct, queryable frame carrying a stable ``classification`` -- the same
    module-constant shape session.py already uses for AUTH_REJECTED_CLASSIFICATION
    and the budget halt. "Turns an invisible failure into a queryable one"
    requires a stable identifier, so the implementer exports
    ``APPROVAL_NOT_ACTED_CLASSIFICATION`` from session.py and tags the warning
    frame with it. It must NOT be the terminal final (the final stays clean).
    """

    from curie_runner.session import APPROVAL_NOT_ACTED_CLASSIFICATION

    return [
        f
        for f in frames
        if f["type"] != "final" and f.get("classification") == APPROVAL_NOT_ACTED_CLASSIFICATION
    ]


def test_resumed_policy_turn_with_no_action_emits_a_warning_and_a_clean_final() -> None:
    """(20) The observed real-world case: approved, resumed, and the model just
    talked -- it never re-called the gated tool.

    BOTH halves are load-bearing. The warning turns an invisible failure into a
    queryable one. The CLEAN final pins observe-only: an implementer who
    "helpfully" ships the enforcing version (a non-clean terminal status) fails
    here, and rightly -- ``side_effect_emitted`` is far too weak a signal to
    hard-fail on (see test 21a), and a day-one hard failure would recreate the
    alert fatigue that killed the disclosure line in Decision A.
    """

    async def go() -> None:
        gate = ApprovalGate(required=frozenset({"Bash"}))
        frames = await _run_resumed_turn(gate, _text_only_turn())

        assert len(_warnings(frames)) == 1, (
            f"the unfulfilled approval must be made visible: {frames!r}"
        )

        final = frames[-1]
        assert final["type"] == "final"
        assert final["status"] == "done", (
            "A2 is OBSERVE-ONLY: the final must stay a clean terminal. Promoting "
            "it to a non-clean status is Section 0 follow-up 5, gated on "
            "collected false-alarm data -- not on an implementer's confidence."
        )

    anyio.run(go)


def test_resumed_policy_turn_does_not_warn_for_an_agent_with_no_gates() -> None:
    """(21) The scope guard: an agent with no gates armed has no gated tool to
    have failed to call, so a text-only resume is simply a text-only resume."""

    async def go() -> None:
        gate = ApprovalGate(required=frozenset())
        frames = await _run_resumed_turn(gate, _text_only_turn())

        assert _warnings(frames) == []
        assert frames[-1]["status"] == "done"

    anyio.run(go)


def test_incidental_tool_use_suppresses_the_warning_KNOWN_LIMITATION() -> None:
    """(21a) Pins A2's false PASS as known, accepted, and deliberate.

    ``side_effect_emitted`` is a proxy for "SOME tool ran" -- NOT for "the
    approved action ran". It comes from ``side_effects.py``'s deny-by-default
    read-only allowlist, so any incidental non-allowlisted call (a scratch
    ``Write``, an unrelated MCP call) flips it True and suppresses the warning
    even though the approved action never executed. That is exactly what happens
    below, and the check stays silent.

    This blind spot is WHY A2 ships observe-only, and it is why A2 must not be
    read as AC1 coverage: AC1 rests on Decision B's request-time refusal and on
    the permission-gate second approval, both of which are real controls. A2 is
    instrumentation earning the data for a later enforce decision.

    Deliberate -- see Section 0 follow-up 5. Do NOT "fix" this by widening the
    signal; that decision needs the data, not intuition.
    """

    async def go() -> None:
        gate = ApprovalGate(required=frozenset({"Bash"}))
        # A scratch Write: not the approved action, not allowlisted read-only.
        frames = await _run_resumed_turn(
            gate, _tool_turn("Write", {"file_path": "/tmp/scratch", "content": "x"})
        )

        assert any(f["type"] == "side_effect_flag" for f in frames), (
            "precondition: the incidental tool must have flipped side_effect_emitted"
        )
        assert _warnings(frames) == [], (
            "KNOWN LIMITATION: an incidental tool suppresses the warning even "
            "though the approved action never ran"
        )
        assert frames[-1]["status"] == "done"

    anyio.run(go)


def test_resumed_policy_turn_that_exercised_the_gate_does_not_warn() -> None:
    """(22) The two mechanisms must not double-report.

    The model DID re-call the gated tool, the permission gate blocked it, and
    the normal awaiting-approval path owns the final -- a second, argument-
    bearing approval, which is the control that actually completes the action.
    A2 has nothing to add, so it stays quiet.

    Also pins edge case 11a explicitly rather than relying on it: the marker and
    a real grant are mutually exclusive by construction (the marker is only
    injected for gate_kind='policy'), so this gate carries no grant_tool.
    """

    async def go() -> None:
        gate = ApprovalGate(required=frozenset({"Bash"}))
        assert gate.grant_tool is None, (
            "edge 11a: a resumed POLICY turn never carries a grant; the two boot "
            "signals are mutually exclusive by construction"
        )

        frames = await _run_resumed_turn(
            gate,
            _tool_turn("Bash", {"command": "the approved action"}),
            can_use_tool=build_can_use_tool(gate),
        )

        assert _warnings(frames) == []
        final = frames[-1]
        assert final["status"] == "awaiting-approval"
        assert final["approval_gate_kind"] == "permission"

    anyio.run(go)


def test_resumed_policy_turn_with_a_side_effecting_tool_does_not_warn() -> None:
    """(23) The approved action ran as an ungated tool: a side effect was
    emitted, so the turn did something. Clean final, no warning."""

    async def go() -> None:
        gate = ApprovalGate(required=frozenset({"Bash"}))
        frames = await _run_resumed_turn(
            gate, _tool_turn("mcp__crm__send_contract", {"account": "ACME"})
        )

        assert _warnings(frames) == []
        assert frames[-1]["status"] == "done"

    anyio.run(go)


def test_resumed_kind_marker_grants_nothing() -> None:
    """(24) The marker is a FACT about the past, not a capability.

    ``CURIE_APPROVAL_RESUMED_KIND=policy`` says "the approval you are resuming
    from was a policy gate". It confers no authority -- contrast
    ``CURIE_APPROVAL_GRANT_TOOL``, which does. With the marker set and no
    grant, a gated tool is still denied. This is what keeps #430 and #410 closed
    while A2 gets its instrumentation.
    """

    base = {
        "CURIE_PLUGIN_DIR": "/plugin",
        "CURIE_SESSION_ID": "s",
        "CURIE_SANDBOX_ID": "b",
        "CURIE_BUDGET": '{"max_output_tokens_per_run": 1, "max_usd_per_day": 1.0}',
    }
    config = RunnerConfig.from_env({**base, "CURIE_APPROVAL_RESUMED_KIND": "policy"})
    assert config.approval_resumed_kind == "policy"
    assert config.approval_grant_tool is None, (
        "the marker must not be mistaken for, or imply, a grant"
    )
    assert RunnerConfig.from_env(base).approval_resumed_kind is None

    async def go() -> None:
        # A gate built from that config: marker present, grant absent.
        gate = ApprovalGate(required=frozenset({"Bash"}), grant_tool=config.approval_grant_tool)
        callback = build_can_use_tool(gate)
        gate.reset()  # the boot turn

        result = await callback("Bash", {"command": "x"}, ToolPermissionContext())
        assert isinstance(result, PermissionResultDeny), (
            "the resumed-kind marker must never let a gated tool through"
        )
        assert gate.pending_summary is not None

    anyio.run(go)


def _request_approval_message(tool_id: str, summary: str, route: str) -> AssistantMessage:
    """A scripted assistant message that calls request_approval with a route."""

    return AssistantMessage(
        content=[
            ToolUseBlock(
                id=tool_id,
                name=APPROVAL_TOOL_NAME,
                input={"summary": summary, "route": route},
            )
        ],
        model="fake-model",
    )


def test_policy_route_retry_after_rejection_creates_the_approval() -> None:
    """P1 (#544): a same-turn retry with a VALID route must not stay rejected.

    The model calls request_approval twice in one turn: first with an unknown
    route (the tool refuses with is_error, which is exactly what the error text
    tells it to recover from), then with a valid route. Each invocation must
    fully determine the per-request outcome, so the second call clears the
    rejection the first recorded. Otherwise ``_merge_gate_block`` sees a sticky
    ``policy_rejected`` and DROPS the approval the retry created -- the silent
    no-op #544 exists to kill, reintroduced on the Decision-B recovery path.

    Against the pre-fix code this fails: the final ends ``done`` with a null
    summary. After the top-of-call reset it ends ``awaiting-approval`` carrying
    the manifest-resolved route.
    """

    async def go() -> None:
        gate = ApprovalGate(required=frozenset({"Bash"}), route_by_tool={"Bash": "managers"})
        script = [
            _request_approval_message("t1", "Discount for ACME", "not-a-route"),
            _request_approval_message("t2", "Discount for ACME", "managers"),
            ResultMessage(
                subtype="success",
                duration_ms=1,
                duration_api_ms=1,
                is_error=False,
                num_turns=1,
                session_id="fake-session",
                result="done",
                usage={"input_tokens": 20, "output_tokens": 8},
            ),
        ]
        frames = await _run_resumed_turn(
            gate,
            script,
            resumed_kind=None,
            can_use_tool=_executing_approval_callback(gate),
        )

        final = frames[-1]
        assert final["status"] == "awaiting-approval", (
            "the valid retry must create the approval, not be dropped as rejected"
        )
        assert final["approval_summary"] == "Discount for ACME"
        assert final["approval_route"] == "managers", (
            "the final must carry the manifest-resolved route from the retry"
        )

    anyio.run(go)


def test_resumed_policy_turn_that_halted_on_budget_does_not_warn() -> None:
    """(11b) A resumed policy turn ending on a NON-clean final is not reconciled.

    The A2 observe-only warning guards on ``final.status is SessionStatus.DONE``
    (session.py). A budget halt returns before the reconciliation runs, so a
    resumed policy turn that armed gates, took no action, and then tripped the
    output-token ceiling emits the budget halt's classified-failure final and
    NO ``approval-not-acted`` warning -- the turn did not end cleanly, so there
    is nothing to reconcile.
    """

    async def go() -> None:
        gate = ApprovalGate(required=frozenset({"Bash"}))
        # The first answer's 8 output tokens cross the ceiling and the run goes on.
        crossing = AssistantMessage(
            content=[TextBlock(text="thinking")], model="fake-model", usage={"output_tokens": 8}
        )
        frames = await _run_resumed_turn(gate, [crossing, *_text_only_turn()], ceiling=1)

        assert frames[-1]["status"] == "classified-failure", (
            "precondition: the budget ceiling must halt this turn non-cleanly"
        )
        assert _warnings(frames) == [], (
            "a non-DONE terminal is not reconciled: no observe-only warning"
        )

    anyio.run(go)


# --- #703: operator gate-name normalization + fail-closed ------------------------
#
# CURIE_APPROVAL_REQUIRED_TOOLS is taken verbatim, but the SDK plugin-prefixes a
# bundle MCP tool to mcp__plugin_<bundle>_<server>__<tool>. So an operator who
# writes the natural shorthand mcp__<server>__<tool> never matches the effective
# runtime name and the guarded call runs UNAPPROVED (a fail-open). build_approval_gate
# gains bundle_name/mcp_servers and normalizes each operator name to its effective
# form against the bundle's declared servers, failing closed (ApprovalPolicyError)
# on any mcp__-shaped name that is not already mcp__plugin_-prefixed AND names an
# undeclared server. The plugin-prefix shape is the exact form the deploy validator
# asserts (validate.py:
#   expected_prefixes = {f"mcp__plugin_{manifest.name}_{s}__" for s in mcp_servers}
# ), so operator and manifest halves normalize identically by construction (#453).


def test_operator_shorthand_gate_denies_the_effective_runtime_name() -> None:
    """AC-703-1: an operator gate written as the mcp__<server>__<tool> shorthand
    must intercept the SDK's plugin-prefixed effective runtime name.

    The operator shorthand mcp__github__update_issue must normalize to
    mcp__plugin_b_github__update_issue and DENY the effective call. Today the gate
    arms the un-prefixed literal, the effective name never matches, and the call
    runs unapproved (PermissionResultAllow) -- the fail-open this closes. Driven
    through the public can_use_tool callback, not a set-membership peek.
    """

    async def go() -> None:
        gate = build_approval_gate(
            operator_tools=["mcp__github__update_issue"],
            policy_routes={},
            bundle_name="b",
            mcp_servers={"github"},
            connector_servers=set(),
        )
        assert gate is not None
        callback = build_can_use_tool(gate)
        result = await callback(
            "mcp__plugin_b_github__update_issue",
            {"issue": 1},
            ToolPermissionContext(),
        )
        assert isinstance(result, PermissionResultDeny)

    anyio.run(go)


def test_operator_mcp_gate_naming_undeclared_server_fails_closed() -> None:
    """AC-703-2: an mcp__-shaped operator gate that cannot resolve to a declared
    bundle server must RAISE ApprovalPolicyError, never build a silently-unarming
    gate.

    Fail closed on the unresolvable, matching resolve_approval_policy's #520
    posture. Covered both when the bundle declares no matching server
    (mcp_servers=set()) and when no MCP declaration was readable (mcp_servers=None,
    the _validate_mcp poison). Today build_approval_gate silently builds a gate
    whose literal name never fires.
    """

    for servers in (set(), None):
        with pytest.raises(ApprovalPolicyError):
            build_approval_gate(
                operator_tools=["mcp__github__update_issue"],
                policy_routes={},
                bundle_name="b",
                mcp_servers=servers,
            )


def test_builtin_and_already_effective_operator_gates_pass_verbatim() -> None:
    """AC-703-4: names that need no rewrite arm verbatim and never raise.

    (a) a built-in (Bash) carries no mcp__ prefix -> armed by raw name;
    (b) an already-effective mcp__plugin_<bundle>_<server>__<tool> name is passed
        through unchanged (mirrors validate.py, which only asserts the
        mcp__plugin_ prefix; the tool suffix is unknowable without the server) and
        does NOT raise.
    """

    async def go() -> None:
        # (a) built-in passes verbatim and denies the raw call.
        builtin = build_approval_gate(
            operator_tools=["Bash"],
            policy_routes={},
            bundle_name="b",
            mcp_servers={"github"},
            connector_servers=set(),
        )
        assert builtin is not None
        assert isinstance(
            await build_can_use_tool(builtin)("Bash", {"command": "x"}, ToolPermissionContext()),
            PermissionResultDeny,
        )

        # (b) already-effective passes verbatim, denies, and does not raise.
        effective = build_approval_gate(
            operator_tools=["mcp__plugin_b_github__update_issue"],
            policy_routes={},
            bundle_name="b",
            mcp_servers={"github"},
            connector_servers=set(),
        )
        assert effective is not None
        assert isinstance(
            await build_can_use_tool(effective)(
                "mcp__plugin_b_github__update_issue",
                {"issue": 1},
                ToolPermissionContext(),
            ),
            PermissionResultDeny,
        )

    anyio.run(go)


def test_issue_4424_repro_bare_operator_gate_fails_closed() -> None:
    """The verbatim #4424 repro: on main this exact call warned and armed
    `['upgrade_platform']`; a bare name that is not a Claude Code built-in
    matches no live tool call (MCP tools are reported as `mcp__...`), so it
    must now refuse boot (ADR-0050) instead of arming a silent no-op."""
    with pytest.raises(ApprovalPolicyError):
        build_approval_gate(
            operator_tools=["upgrade_platform"],
            policy_routes={},
            bundle_name="sre-bot",
            mcp_servers={"self-upgrade"},
        )


@pytest.mark.parametrize("gate_name", ["upgrade_platform", "resolve_leak"])
def test_bare_non_builtin_operator_gate_fails_closed(gate_name: str) -> None:
    """#4424 (ADR-0050): a bare (non-mcp__) operator gate name that is not a
    Claude Code built-in would arm a literal the SDK's `can_use_tool`
    callback can never match, with zero signal that the gate does nothing --
    the exact silent fail-open #712's warning was built to surface. A warning
    cannot defend a security-relevant control, so the gate now refuses boot,
    mirroring the unresolvable-mcp__ refusal in the same loop. BOTH of the
    issue's example bare names must be refused, and the message must carry
    the whole diagnostic an operator needs to fix it: the gate name, the
    would-arm-nothing explanation, both live naming forms, and BOTH declared
    inventories.

    #736 also relies on this test as its anti-hollow-out guard: widening the
    known-built-in set must not amount to deleting the check.
    """
    with pytest.raises(ApprovalPolicyError) as exc:
        build_approval_gate(
            operator_tools=[gate_name],
            policy_routes={},
            bundle_name="sre-bot",
            mcp_servers={"self-upgrade"},
            connector_servers={"kubernetes-admin"},
        )
    message = str(exc.value)
    assert gate_name in message  # the gate, by name
    assert "arm nothing" in message  # the explanation, not just the refusal
    # Both live naming forms, so the operator can rewrite the gate either way.
    assert "mcp__plugin_<bundle>_<server>__<tool>" in message
    assert "mcp__<connector>__<tool>" in message
    # Both declared inventories, so the operator can see what was declared.
    assert "self-upgrade" in message
    assert "kubernetes-admin" in message


def test_known_builtin_operator_gate_arms_without_refusal() -> None:
    """#712 (no false positives): a real built-in tool name (Bash) must keep
    arming verbatim -- it is a legitimate, common gate target, and the #4424
    refusal is only for names that can never match a live tool call."""
    gate = build_approval_gate(
        operator_tools=["Bash"],
        policy_routes={},
        bundle_name="revenue-leak",
        mcp_servers={"revenue-leak-engine"},
    )
    assert gate is not None
    assert gate.required == frozenset({"Bash"})


# Provenance and inclusion criterion for these names (#736): see the comment
# above `_KNOWN_BUILTIN_TOOLS` in runner/src/curie_runner/approval.py.
@pytest.mark.parametrize(
    "builtin",
    [
        "Skill",
        "AskUserQuestion",
        "ListMcpResourcesTool",
        "ReadMcpResourceTool",
        "MultiEdit",
        "NotebookRead",
        "CronDelete",
        "CronList",
        "StructuredOutput",
    ],
)
def test_real_builtin_operator_gates_arm_without_refusal(builtin: str) -> None:
    """#736: the built-in list drifted behind the bundled CLI, so correctly
    configured gates on real built-ins (Skill, AskUserQuestion, the canonical
    MCP-resource tools) were falsely flagged as probable no-ops. #4424 made
    the flag a boot refusal, so the false-positive guard is now the arming
    itself: a real built-in must ARM verbatim, never be refused.
    MultiEdit/NotebookRead have no registry entry in CLI 2.1.206 but are still
    recognized by its permission matcher, so gating them is not an operator
    mistake either."""
    gate = build_approval_gate(
        operator_tools=[builtin],
        policy_routes={},
        bundle_name="revenue-leak",
        mcp_servers={"revenue-leak-engine"},
    )
    assert gate is not None
    assert gate.required == frozenset({builtin})


# The COMPLETE set, not a curated subset (#4424, AC2): every member of
# `_KNOWN_BUILTIN_TOOLS` must arm verbatim, so a name the provenance procedure
# above adds to the set can never silently strand a legitimate gate behind the
# new refusal.
@pytest.mark.parametrize("builtin", sorted(_KNOWN_BUILTIN_TOOLS))
def test_every_known_builtin_operator_gate_arms(builtin: str) -> None:
    gate = build_approval_gate(
        operator_tools=[builtin],
        policy_routes={},
        bundle_name="revenue-leak",
        mcp_servers={"revenue-leak-engine"},
    )
    assert gate is not None
    assert gate.required == frozenset({builtin})


def test_connector_qualified_operator_gate_arms_verbatim() -> None:
    """AC2's already-qualified half for the connector form: a declared
    connectors.yaml connector's `mcp__<connector>__<tool>` name arms verbatim
    -- no plugin prefix, no #4424 refusal -- exactly as it did before the bare
    names started refusing. An UNdeclared connector name stays refused
    (test_operator_gate_naming_an_undeclared_connector_still_fails_closed)."""
    gate = build_approval_gate(
        operator_tools=["mcp__kubernetes-admin__list_pods"],
        policy_routes={},
        bundle_name="sre-bot",
        mcp_servers={"self-upgrade"},
        connector_servers={"kubernetes-admin"},
    )
    assert gate is not None
    assert gate.required == frozenset({"mcp__kubernetes-admin__list_pods"})


@pytest.mark.parametrize(
    "alias",
    ["Task", "BashOutput", "KillShell", "ListMcpResources"],
)
def test_cli_alias_operator_gates_are_refused(alias: str) -> None:
    """#736 anti-regression guard, #4424: CLI alias names must KEEP being
    refused; they must never arm.

    These names live in the bundled CLI's alias-to-canonical map (Task -> Agent,
    BashOutput -> TaskOutput, KillShell -> TaskStop, ListMcpResources ->
    ListMcpResourcesTool). The CLI normalizes them only on its permission-RULE
    parsing path (the settings.json allow/deny path), which this approval gate
    does not use: build_approval_gate arms the name verbatim and
    build_can_use_tool compares the SDK-reported tool name by exact equality,
    and the SDK reports the CANONICAL name. So a gate armed with an alias
    matches nothing at all: the refusal is a true positive, and adding these
    names back to _KNOWN_BUILTIN_TOOLS would restore a silent fail-open.
    """
    with pytest.raises(ApprovalPolicyError):
        build_approval_gate(
            operator_tools=[alias],
            policy_routes={},
            bundle_name="revenue-leak",
            mcp_servers={"revenue-leak-engine"},
        )


def test_manifest_gate_half_stays_fail_closed_after_operator_normalization(
    tmp_path,
) -> None:
    """AC-703-3 (sibling / #453 no-regression): normalizing the OPERATOR half must
    not weaken the MANIFEST half.

    (1) A manifest approvalPolicy gate already in the effective form
        mcp__plugin_b_github__update_issue still arms and denies unchanged when
        build_approval_gate is called with the new bundle_name/mcp_servers params
        (the manifest half is deploy-validated to effective form and rides
        policy_routes verbatim, never re-normalized).
    (2) A manifest gate carrying the bare mcp__github__update_issue shorthand still
        FAILS validate_bundle (the deploy gate), proving the manifest half stays
        fail-closed. Reuses the #453 validator pattern
        (validate.py: approval_policy.gate_not_namespaced).
    """

    # (2) the deploy validator still rejects the bare shorthand manifest gate.
    bundle = _write_manifest(
        tmp_path,
        json.dumps(
            {
                "name": "b",
                "mcpServers": {"github": {"command": "gh-server"}},
                "approvalPolicy": {
                    "gates": [{"gate": "mcp__github__update_issue", "route": "legal"}]
                },
            }
        ),
    )
    result = validate_bundle(bundle)
    assert not result.valid
    assert "approval_policy.gate_not_namespaced" in {i.code for i in result.errors}

    # (1) the effective manifest gate arms and denies, unchanged by normalization.
    async def go() -> None:
        gate = build_approval_gate(
            operator_tools=None,
            policy_routes={"mcp__plugin_b_github__update_issue": "legal"},
            bundle_name="b",
            mcp_servers={"github"},
        )
        assert gate is not None
        denied = await build_can_use_tool(gate)(
            "mcp__plugin_b_github__update_issue",
            {"issue": 1},
            ToolPermissionContext(),
        )
        assert isinstance(denied, PermissionResultDeny)

    anyio.run(go)


def test_already_prefixed_operator_gate_naming_wrong_bundle_fails_closed() -> None:
    """AC-703-2 (residual fail-open): an already mcp__plugin_-prefixed operator
    gate is NOT trusted verbatim -- it must name a DECLARED server's expected
    prefix, else it arms a literal the runtime name never matches (fail OPEN).

    A typo'd mcp__plugin_wrongbundle_wrongserver__tool against a bundle "b"
    declaring only "github" must RAISE ApprovalPolicyError, not silently build a
    gate that arms nothing. Mirrors validate.py's expected_prefixes assertion.
    """

    with pytest.raises(ApprovalPolicyError):
        build_approval_gate(
            operator_tools=["mcp__plugin_wrongbundle_wrongserver__tool"],
            policy_routes={},
            bundle_name="b",
            mcp_servers={"github"},
        )


# --- connectors.yaml tools are gateable end to end (#1495) ----------------------
#
# A connector rides ClaudeAgentOptions.mcp_servers (curie_runner.connectors), so
# the SDK hands can_use_tool the bare mcp__<connector>__<tool>. The gate must arm
# that exact literal: rewriting it to the plugin form would arm a name the SDK
# never produces and the call would run unapproved.

_K8S_TOOL = "mcp__kubernetes-admin__resources_create_or_update"


def _connector_bundle(tmp_path, manifest: str, connectors: str) -> str:
    plugin = tmp_path / ".claude-plugin"
    plugin.mkdir(exist_ok=True)
    (plugin / "plugin.json").write_text(manifest, encoding="utf-8")
    (tmp_path / "connectors.yaml").write_text(connectors, encoding="utf-8")
    return str(tmp_path)


_K8S_CONNECTORS = "connectors:\n  kubernetes-admin:\n    image: ghcr.io/example/k8s-mcp:1.0.0\n"


def test_resolution_carries_connector_server_names(tmp_path) -> None:
    root = _connector_bundle(tmp_path, json.dumps({"name": "sre-bot"}), _K8S_CONNECTORS)
    resolution = resolve_approval_policy(root)
    assert resolution.connector_servers == {"kubernetes-admin"}


def test_manifest_gate_on_a_connector_tool_denies_the_live_call(tmp_path) -> None:
    """The end-to-end property: a manifest gate naming a connector tool blocks it.

    Driven through the public can_use_tool callback with the exact name the SDK
    emits for a directly-mounted server, not a set-membership peek.
    """

    root = _connector_bundle(
        tmp_path,
        json.dumps(
            {
                "name": "sre-bot",
                "approvalPolicy": {"gates": [{"gate": _K8S_TOOL, "route": "sre-oncall"}]},
            }
        ),
        _K8S_CONNECTORS,
    )

    async def go() -> None:
        resolution = resolve_approval_policy(root)
        gate = build_approval_gate(
            operator_tools=None,
            policy_routes=resolution.route_by_tool,
            bundle_name=resolution.bundle_name,
            mcp_servers=resolution.mcp_servers,
            connector_servers=resolution.connector_servers,
        )
        assert gate is not None
        result = await build_can_use_tool(gate)(
            _K8S_TOOL, {"manifest": "..."}, ToolPermissionContext()
        )
        assert isinstance(result, PermissionResultDeny)
        # And the blocked call carries the manifest route to the approving audience.
        assert gate.route_by_tool[_K8S_TOOL] == "sre-oncall"

    anyio.run(go)


def test_operator_gate_on_a_connector_tool_arms_the_bare_name(tmp_path) -> None:
    """The operator env-knob half: armed VERBATIM, never plugin-prefixed.

    Before #1495 this raised ApprovalPolicyError (the connector is not a declared
    MCP server), so an operator could not gate a connector tool at all. Rewriting
    it to mcp__plugin_<bundle>_<connector>__<tool> would be worse: the gate would
    arm green and the live call would sail through.
    """

    root = _connector_bundle(tmp_path, json.dumps({"name": "sre-bot"}), _K8S_CONNECTORS)

    async def go() -> None:
        resolution = resolve_approval_policy(root)
        gate = build_approval_gate(
            operator_tools=[_K8S_TOOL],
            policy_routes={},
            bundle_name=resolution.bundle_name,
            mcp_servers=resolution.mcp_servers,
            connector_servers=resolution.connector_servers,
        )
        assert gate is not None
        assert gate.required == frozenset({_K8S_TOOL})
        result = await build_can_use_tool(gate)(
            _K8S_TOOL, {"manifest": "..."}, ToolPermissionContext()
        )
        assert isinstance(result, PermissionResultDeny)

    anyio.run(go)


def test_operator_gate_naming_an_undeclared_connector_still_fails_closed(tmp_path) -> None:
    root = _connector_bundle(tmp_path, json.dumps({"name": "sre-bot"}), _K8S_CONNECTORS)
    resolution = resolve_approval_policy(root)
    with pytest.raises(ApprovalPolicyError):
        build_approval_gate(
            operator_tools=["mcp__ghost__do_it"],
            policy_routes={},
            bundle_name=resolution.bundle_name,
            mcp_servers=resolution.mcp_servers,
            connector_servers=resolution.connector_servers,
        )


# --- a connector must not shadow a plugin server it prefixes (#1564) -------------
#
# A connectors.yaml connector and a plugin-loaded MCP server produce the SAME
# mcp__<server>__ prefix shape, so one operator gate name can match both -- but
# only one of the two live tool names is real. build_can_use_tool compares by
# exact string equality, so arming the wrong one is a total fail-open: the SDK
# hands over the live name, it is not in gate.required, and the call is ALLOWED
# with no block recorded and nothing logged.

_GIT_CONNECTORS = "connectors:\n  git:\n    image: ghcr.io/example/git-mcp:1.0.0\n"


def test_connector_does_not_shadow_a_plugin_server_it_prefixes(tmp_path) -> None:
    """Connector `git` + plugin MCP server `git__hub`, gate mcp__git__hub__create_pr.

    Both declared servers match the one gate name and nothing says which hosts the
    tool, so BOTH live forms are armed and either real call is denied. Arming only
    the connector's bare form arms a literal the SDK never emits when the tool
    lives on the plugin server.
    """

    root = _connector_bundle(tmp_path, json.dumps({"name": "acme-bot"}), _GIT_CONNECTORS)
    (tmp_path / ".mcp.json").write_text(
        json.dumps({"mcpServers": {"git__hub": {"command": "gh-server"}}}), encoding="utf-8"
    )
    live = "mcp__plugin_acme-bot_git__hub__create_pr"

    async def go() -> None:
        resolution = resolve_approval_policy(root)
        gate = build_approval_gate(
            operator_tools=["mcp__git__hub__create_pr"],
            policy_routes={},
            bundle_name=resolution.bundle_name,
            mcp_servers=resolution.mcp_servers,
            connector_servers=resolution.connector_servers,
        )
        assert gate is not None
        assert gate.required == frozenset({live, "mcp__git__hub__create_pr"})
        result = await build_can_use_tool(gate)(live, {"title": "..."}, ToolPermissionContext())
        assert isinstance(result, PermissionResultDeny)

    anyio.run(go)


def test_connector_tool_with_double_underscore_is_denied_alongside_its_plugin_twin(
    tmp_path,
) -> None:
    """The fail-open a length tiebreak leaves behind, driven end to end.

    Connector `deploy` exposes a tool named `prod__apply`, so
    mcp__deploy__prod__apply is ALREADY the live name -- and MCP server
    `deploy__prod` is merely the LONGER matched name. Preferring the longer match
    rewrote the gate into mcp__plugin_acme-bot_deploy__prod__apply, which the SDK
    never emits for the connector, and build_can_use_tool's exact-string match let
    the real connector call run unapproved with nothing logged. Neither name's
    length says which server hosts the tool, so both live forms must be armed and
    both calls must be denied.
    """

    root = _connector_bundle(
        tmp_path,
        json.dumps({"name": "acme-bot"}),
        "connectors:\n  deploy:\n    image: ghcr.io/example/deploy-mcp:1.0.0\n",
    )
    (tmp_path / ".mcp.json").write_text(
        json.dumps({"mcpServers": {"deploy__prod": {"command": "deploy-server"}}}),
        encoding="utf-8",
    )
    connector_live = "mcp__deploy__prod__apply"
    plugin_live = "mcp__plugin_acme-bot_deploy__prod__apply"

    async def go() -> None:
        resolution = resolve_approval_policy(root)
        gate = build_approval_gate(
            operator_tools=[connector_live],
            policy_routes={},
            bundle_name=resolution.bundle_name,
            mcp_servers=resolution.mcp_servers,
            connector_servers=resolution.connector_servers,
        )
        assert gate is not None
        callback = build_can_use_tool(gate)
        for live in (connector_live, plugin_live):
            result = await callback(live, {"env": "prod"}, ToolPermissionContext())
            assert isinstance(result, PermissionResultDeny), live

    anyio.run(go)


def test_connector_gate_on_a_connector_tool_still_denies_alongside_a_prefixed_server(
    tmp_path,
) -> None:
    """The #1495 property survives in the very bundle that triggers the contest.

    Gate mcp__git__status names a genuine connector tool: no declared MCP server
    matches it, so it stays the bare live name and the real call is denied.
    """

    root = _connector_bundle(tmp_path, json.dumps({"name": "acme-bot"}), _GIT_CONNECTORS)
    (tmp_path / ".mcp.json").write_text(
        json.dumps({"mcpServers": {"git__hub": {"command": "gh-server"}}}), encoding="utf-8"
    )

    async def go() -> None:
        resolution = resolve_approval_policy(root)
        gate = build_approval_gate(
            operator_tools=["mcp__git__status"],
            policy_routes={},
            bundle_name=resolution.bundle_name,
            mcp_servers=resolution.mcp_servers,
            connector_servers=resolution.connector_servers,
        )
        assert gate is not None
        assert gate.required == frozenset({"mcp__git__status"})
        result = await build_can_use_tool(gate)(
            "mcp__git__status", {"manifest": "..."}, ToolPermissionContext()
        )
        assert isinstance(result, PermissionResultDeny)

    anyio.run(go)


def test_ambiguous_connector_and_server_gate_refuses_to_boot(tmp_path) -> None:
    """Connector `git` and MCP server `git` both match mcp__git__create_pr.

    The two live forms differ and neither is more specific, so there is no
    principled winner. validate_bundle rejects this bundle at deploy, but the
    operator env knob is never deploy-validated -- the runtime must refuse on its
    own, loudly and with a message that names the ambiguity rather than claiming
    the gate resolved to nothing.
    """

    root = _connector_bundle(tmp_path, json.dumps({"name": "acme-bot"}), _GIT_CONNECTORS)
    (tmp_path / ".mcp.json").write_text(
        json.dumps({"mcpServers": {"git": {"command": "git-server"}}}), encoding="utf-8"
    )
    resolution = resolve_approval_policy(root)
    with pytest.raises(ApprovalPolicyError, match="ambiguous"):
        build_approval_gate(
            operator_tools=["mcp__git__create_pr"],
            policy_routes={},
            bundle_name=resolution.bundle_name,
            mcp_servers=resolution.mcp_servers,
            connector_servers=resolution.connector_servers,
        )


def test_route_normalization_vector_matches_the_runtime_loader(tmp_path) -> None:
    """F4 parity seam: the frozen route vector IS the runtime loader's behavior.

    The runner half of the two-sided probe (`#2436`). The deploy-time reader
    `curie_api.bundles.declared_approval_routes` must derive the same declared
    route set this loader arms, or a bundle passes the new configuration-time
    join and then boots with a different set of gates. Code cannot be shared
    across that seam -- `packages/plugin-format` is frozen and the API must not
    import `curie_runner` -- so `tests/vectors/approval-route-normalization.json`
    is the rule and BOTH sides execute it, exactly as
    `test_route_normalization_agrees_between_validator_and_runner` above
    executes the validator/loader pair rather than reasoning about it.

    Two properties the vector pins, both of which have already shipped as
    fail-opens on adjacent code:

    - the declared set is `set(route_by_tool.values())`, a LAST-WINS map per
      tool, not the union of every gate's route. A repeated tool's earlier route
      is discarded here and can never be raised at runtime, so a deploy-time
      reader that unioned the values would refuse a deploy-valid bundle over a
      route that does not exist.
    - a `"rejected"` row asserts a RAISE, not an empty map. That is what keeps
      the vector from being satisfiable by weakening this loader's #520
      fail-closed posture: a loader that quietly returned `{}` for a gate it
      cannot arm would satisfy an equality-only vector while booting ungated.
    """

    from pathlib import Path

    vector_path = (
        Path(__file__).resolve().parents[2]
        / "tests"
        / "vectors"
        / "approval-route-normalization.json"
    )
    cases = json.loads(vector_path.read_text(encoding="utf-8"))["cases"]
    assert cases, "the frozen vector must carry cases, or this test proves nothing"

    for case in cases:
        root = tmp_path / str(case["id"])
        (root / ".claude-plugin").mkdir(parents=True)
        # Built-in tool names ("Bash", "Write") throughout: they carry no mcp__
        # prefix, so the namespacing rules are out of the picture and the ROUTE
        # normalization is the only variable, the same isolation `_write_bundle`
        # above uses.
        manifest: dict[str, object] = {"name": "route-vector", "version": "0.1.0"}
        if case["gates"] is not None:
            manifest["approvalPolicy"] = {"gates": case["gates"]}
        (root / ".claude-plugin" / "plugin.json").write_text(
            json.dumps(manifest), encoding="utf-8"
        )

        if case["expected"] == "rejected":
            with pytest.raises(ApprovalPolicyError):
                resolve_approval_policy(str(root))
            continue

        resolved = sorted(set(resolve_approval_policy(str(root)).route_by_tool.values()))
        assert resolved == case["expected"], (
            f"case {case['id']!r}: the runtime loader declares {resolved!r} but the "
            f"frozen vector says {case['expected']!r} -- normalization drift between "
            "the deploy-time reader and the loader is the #453/#544 fail-open shape"
        )



# --- #3077: the platform report_progress tool -----------------------------------


def test_report_progress_is_a_platform_owned_tool_name() -> None:
    from curie_runner.approval import (
        APPROVAL_SERVER_NAME,
        PROGRESS_TOOL_NAME,
        is_platform_owned_tool,
        platform_tool_names,
    )

    assert PROGRESS_TOOL_NAME == f"mcp__{APPROVAL_SERVER_NAME}__report_progress"
    for mounted in (False, True):
        assert PROGRESS_TOOL_NAME in platform_tool_names(state_server_mounted=mounted)
        assert is_platform_owned_tool(PROGRESS_TOOL_NAME, state_server_mounted=mounted)
    # Exact names only (#2286): a lookalike on a curie-shaped prefix is not exempt.
    assert not is_platform_owned_tool(
        "mcp__curie__report_progress_extra", state_server_mounted=False
    )


def test_approval_server_lists_report_progress_only_when_a_tool_is_passed() -> None:
    from curie_runner.progress import (
        PROGRESS_TOKEN_ENV,
        PROGRESS_URL_ENV,
        ProgressActivity,
        build_progress_tool,
        resolve_progress,
    )

    bundle = Path(__file__).resolve().parents[2] / "examples" / "dark-factory"
    resolved = resolve_progress(
        {
            PROGRESS_URL_ENV: "http://api:8000/v1/work-item-progress/example",
            PROGRESS_TOKEN_ENV: "sbx.example.token",
        },
        bundle,
    )
    assert resolved is not None
    client, declaration = resolved
    progress_tool = build_progress_tool(declaration, client, ProgressActivity())

    async def names(server: object) -> set[str]:
        entry = server["instance"].get_request_handler("tools/list")  # type: ignore[index]
        assert entry is not None
        result = await entry.handler(None, mcp_types.PaginatedRequestParams())
        return {tool.name for tool in result.tools}

    async def go() -> None:
        assert "report_progress" not in await names(build_approval_server())
        assert "report_progress" in await names(
            build_approval_server(progress_tool=progress_tool)
        )
        assert await names(
            build_approval_server(include_request_approval=False, progress_tool=progress_tool)
        ) == {"publish_changes", "report_progress"}

    anyio.run(go)


# --- ADR 0130: the platform progress tool --------------------------------------


def test_the_turn_progress_tool_is_a_platform_owned_tool_name() -> None:
    from curie_runner.approval import (
        APPROVAL_SERVER_NAME,
        TURN_PROGRESS_TOOL_NAME,
        is_platform_owned_tool,
        platform_tool_names,
    )

    assert TURN_PROGRESS_TOOL_NAME == f"mcp__{APPROVAL_SERVER_NAME}__progress"
    for mounted in (False, True):
        assert TURN_PROGRESS_TOOL_NAME in platform_tool_names(state_server_mounted=mounted)
        assert is_platform_owned_tool(TURN_PROGRESS_TOOL_NAME, state_server_mounted=mounted)
    # Exact names only (#2286): a lookalike on a curie-shaped prefix is not exempt.
    assert not is_platform_owned_tool("mcp__curie__progress_extra", state_server_mounted=False)
    assert not is_platform_owned_tool("mcp__curie__progressx", state_server_mounted=True)


def test_the_turn_progress_tool_is_never_mounted_beside_report_progress() -> None:
    from curie_runner.progress import (
        PROGRESS_TOKEN_ENV,
        PROGRESS_URL_ENV,
        ProgressActivity,
        build_progress_tool,
        resolve_progress,
    )
    from curie_runner.turn_progress import TurnProgress, build_turn_progress_tool

    bundle = Path(__file__).resolve().parents[2] / "examples" / "dark-factory"
    resolved = resolve_progress(
        {
            PROGRESS_URL_ENV: "http://api:8000/v1/work-item-progress/example",
            PROGRESS_TOKEN_ENV: "sbx.example.token",
        },
        bundle,
    )
    assert resolved is not None
    client, declaration = resolved
    report = build_progress_tool(declaration, client, ProgressActivity())
    progress = build_turn_progress_tool(TurnProgress())

    async def names(server: object) -> set[str]:
        entry = server["instance"].get_request_handler("tools/list")  # type: ignore[index]
        assert entry is not None
        result = await entry.handler(None, mcp_types.PaginatedRequestParams())
        return {tool.name for tool in result.tools}

    async def go() -> None:
        assert "progress" not in await names(build_approval_server())
        assert await names(
            build_approval_server(include_request_approval=False, turn_progress_tool=progress)
        ) == {"publish_changes", "progress"}
        # A factory execution keeps its own tool, and only its own.
        assert await names(
            build_approval_server(
                include_request_approval=False,
                progress_tool=report,
                turn_progress_tool=progress,
            )
        ) == {"publish_changes", "report_progress"}

    anyio.run(go)


def test_permission_display_keeps_values_without_showing_internal_identifiers() -> None:
    tool = "mcp__plugin_acme_files__file_attachment"
    arguments = {"file_name": "example.pdf", "destination": "Approved"}
    gate = ApprovalGate(required=frozenset({tool}))
    gate.block(tool, arguments)
    assert gate.pending_display == (
        'Approve file attachment. Destination: "Approved"; File name: "example.pdf"'
    )
    assert gate.pending_summary == summarize_tool_call(tool, arguments)
    assert gate.pending_granted_tool == tool
    assert gate.pending_granted_arguments == arguments


def test_permission_display_preserves_argument_content_even_if_it_names_a_tool() -> None:
    tool = "mcp__plugin_acme_files__file_attachment"
    arguments = {"file_name": "mcp__example__read.txt"}
    gate = ApprovalGate(required=frozenset({tool}))
    gate.block(tool, arguments)
    assert "mcp__example__read.txt" in gate.pending_display
    assert tool not in gate.pending_display


@pytest.mark.parametrize(
    "name,label",
    [
        ("mcp__acme__shareAsset", "share asset"),
        ("Bash", "shell request"),
        ("Skill", "instruction request"),
        ("mcp__acme__", "action"),
    ],
)
def test_mismatch_feedback_uses_action_words(name: str, label: str) -> None:
    async def go() -> None:
        gate = ApprovalGate(
            required=frozenset({name}), grant_tool=name, grant_arguments={"asset": "a-1"}
        )
        refusal = await build_can_use_tool(gate)(name, {"asset": "a-2"}, ToolPermissionContext())
        assert isinstance(refusal, PermissionResultDeny)
        assert f"The approval for {label}" in refusal.message
        assert "mcp__" not in refusal.message
        assert "was not run" in refusal.message
        assert gate.grant_tool == name
        assert gate.pending_summary is None

    anyio.run(go)


def test_declared_gate_summary_sentence_boundaries_preserve_exact_request() -> None:
    """@spec plain-approval-wording: declared gate summaries share all boundaries."""
    import json
    from pathlib import Path

    cases = json.loads(
        (Path(__file__).resolve().parents[2] / "tests/vectors/user-action-wording.json").read_text()
    )["metadata_references"]
    for case in cases:
        tool = case["tool"]
        arguments = {"file_name": tool + ".json"}
        gate = ApprovalGate(
            required=frozenset({tool}), summary_by_tool={tool: case["summary"]}
        )
        gate.block(tool, arguments)
        assert gate.pending_display == case["display"], case
        assert gate.pending_summary == summarize_tool_call(tool, arguments)
        assert gate.pending_granted_tool == tool
        assert gate.pending_granted_arguments == arguments


def test_permission_gate_pending_display_shows_request_id_and_keeps_stored_arguments() -> None:
    tool = "mcp__acme__apply_grant"
    request_id = "11111111-1111-4111-8111-111111111111"
    ticket = "cat1.payload.sig"
    arguments = {
        "account_id": "acct-example-1",
        "approval_ticket": ticket,
        "duration": "24 hours",
        "grantee": "grantee@example.com",
        "level": "read",
        "request_id": request_id,
    }
    gate = ApprovalGate(required=frozenset({tool}))
    gate.block(tool, arguments)
    assert gate.pending_display == (
        'Approve apply grant. Account id: "acct-example-1"; Duration: "24 hours"; '
        f'Grantee: "grantee@example.com"; Level: "read"; Request id: "{request_id}"'
    )
    assert ticket not in gate.pending_display
    assert gate.pending_granted_tool == tool
    assert gate.pending_granted_arguments == arguments
    assert gate.pending_summary == summarize_tool_call(tool, arguments)
