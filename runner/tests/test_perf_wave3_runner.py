"""Unit tests for Wave 3C runner performance optimizations.

Covers:
1. Concurrent turn-end usage reporting and history persistence with error isolation.
2. Single-pass OTel observation redaction preserving fail-closed backstop invariants.
3. Single-parse boot YAML (connectors.yaml and deploy.yaml) and concurrent context gate waits.
"""

from __future__ import annotations

import json
import math
import types
import uuid
from collections.abc import AsyncIterator
from pathlib import Path
from typing import Any

import anyio
import pytest
from aci_protocol import Event, SessionStatus, parse_ndjson
from claude_agent_sdk import AssistantMessage, ResultMessage, TextBlock
from curie_internal.connector_endpoints import (
    BINDING_ENV,
    UPLOADS_ENV,
    ConnectorEndpoint,
    ConnectorEndpointBinding,
)
from curie_runner import __main__ as boot
from curie_runner import connectors as connectors_mod
from curie_runner import memory_rules_context as mrc_module
from curie_runner import otel as otel_mod
from curie_runner.completion_contract import (
    CONTRACT_IMPLEMENTATION,
    BoundContract,
    CompletionContract,
)
from curie_runner.config import RunnerConfig
from curie_runner.history import HistoryCapacityError, NullTranscriptStore, TurnRecord
from curie_runner.mcp_tool_capability import McpToolCapabilityProbe
from curie_runner.memory_rules_context import (
    PREFLIGHT_BLOCKED as RULES_PREFLIGHT_BLOCKED,
)
from curie_runner.memory_rules_context import (
    MemoryRulesContextGate,
)
from curie_runner.memory_rules_context import (
    NoneSelected as RulesNoneSelected,
)
from curie_runner.memory_rules_context import (
    attached_gate as attached_rules_gate,
)
from curie_runner.otel import RunTracer, SpanAttributeKey, _SchemaValidatingSpanProcessor, _set
from curie_runner.requester_context import (
    BLOCKED_EXPLANATION as REQUESTER_BLOCKED_EXPLANATION,
)
from curie_runner.requester_context import (
    ExecutionBinding,
    RequesterContextGate,
)
from curie_runner.requester_context import (
    Failed as RequesterFailed,
)
from curie_runner.requester_context import (
    NoneSelected as RequesterNoneSelected,
)
from curie_runner.requester_context import (
    attached_gate as attached_requester_gate,
)
from curie_runner.session import SessionRunner
from curie_runner.side_effects import SideEffectClassifier
from curie_telemetry import redact as telemetry_redact
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter


def _result(text: str = "done") -> ResultMessage:
    return ResultMessage(
        subtype="success",
        duration_ms=5,
        duration_api_ms=4,
        is_error=False,
        num_turns=1,
        session_id="sdk-session-wave3",
        result=text,
        usage={"input_tokens": 10, "output_tokens": 5},
    )


class _SingleTurnSession:
    def __init__(self, messages: list[object]) -> None:
        self._messages = messages

    async def connect(self) -> None:
        return None

    async def query(self, _text: str) -> None:
        return None

    def receive_turn(self) -> AsyncIterator[object]:
        async def _stream() -> AsyncIterator[object]:
            for item in self._messages:
                yield item

        return _stream()

    async def interrupt(self) -> None:
        return None

    async def close(self) -> None:
        return None


# ---------------------------------------------------------------------------
# 1. Concurrent turn-end usage report + history persistence
# ---------------------------------------------------------------------------


def test_turn_end_overlaps_usage_report_and_history_persistence() -> None:
    """Usage reporting and history append overlap concurrently before Final is yielded."""

    usage_entered = anyio.Event()
    history_entered = anyio.Event()
    order: list[str] = []

    class _BarrierReporter:
        def observe(self, _message: object) -> None:
            return None

        async def report(self, _message: object, _primary_model: str | None) -> None:
            order.append("usage:start")
            usage_entered.set()
            with anyio.fail_after(2):
                await history_entered.wait()
            order.append("usage:done")

        async def report_unfinished(self, _primary_model: str | None) -> None:
            return None

        def absorb(self, _message: object) -> None:
            return None

    class _BarrierHistory(NullTranscriptStore):
        async def append(self, _record: TurnRecord) -> bool:
            order.append("history:start")
            history_entered.set()
            with anyio.fail_after(2):
                await usage_entered.wait()
            order.append("history:done")
            return True

    messages: list[object] = [
        AssistantMessage(
            content=[TextBlock(text="hello")],
            model="example-model",
            usage={"input_tokens": 10, "output_tokens": 5},
        ),
        _result("hello"),
    ]
    runner = SessionRunner(
        max_usd_per_day=None,
        held_secrets=frozenset(),
        session_factory=lambda: _SingleTurnSession(messages),
        ceiling=0,
        tracer=RunTracer(None),
        classifier=SideEffectClassifier(),
        trace_name="wave3-overlap",
        history_store=_BarrierHistory(),
        usage_reporter=_BarrierReporter(),  # type: ignore[arg-type]
        primary_model="example-model",
    )

    lines: list[str] = []

    async def go() -> None:
        await runner.start()
        try:
            async for line in runner.run_turn(
                Event(type="message", text="go", user="U0EXAMPLE1", ts="1")
            ):
                lines.append(line)
        finally:
            await runner.close()

    anyio.run(go)
    events = parse_ndjson("".join(lines))
    assert events[-1].type == "final"
    assert events[-1].status is SessionStatus.DONE
    assert "usage:done" in order
    assert "history:done" in order


def test_turn_end_usage_report_error_does_not_cancel_history_persistence() -> None:
    """An unexpected usage reporter failure never cancels or drops history persistence."""

    appended: list[TurnRecord] = []

    class _ExplodingReporter:
        def observe(self, _message: object) -> None:
            return None

        async def report(self, _message: object, _primary_model: str | None) -> None:
            raise RuntimeError("usage transport crashed")

        async def report_unfinished(self, _primary_model: str | None) -> None:
            return None

        def absorb(self, _message: object) -> None:
            return None

    class _SlowHistory(NullTranscriptStore):
        async def append(self, record: TurnRecord) -> bool:
            await anyio.lowlevel.checkpoint()
            await anyio.lowlevel.checkpoint()
            appended.append(record)
            return True

    runner = SessionRunner(
        max_usd_per_day=None,
        held_secrets=frozenset(),
        session_factory=lambda: _SingleTurnSession([_result("ok")]),
        ceiling=0,
        tracer=RunTracer(None),
        classifier=SideEffectClassifier(),
        trace_name="wave3-usage-err",
        history_store=_SlowHistory(),
        usage_reporter=_ExplodingReporter(),  # type: ignore[arg-type]
        primary_model="example-model",
    )

    lines: list[str] = []

    async def go() -> None:
        await runner.start()
        try:
            async for line in runner.run_turn(
                Event(type="message", text="go", user="U0EXAMPLE1", ts="1")
            ):
                lines.append(line)
        finally:
            await runner.close()

    anyio.run(go)
    events = parse_ndjson("".join(lines))
    assert events[-1].type == "final"
    assert events[-1].status is SessionStatus.DONE
    assert len(appended) == 1
    assert runner.history_durable is True


def test_turn_end_history_capacity_error_still_completes_usage_report() -> None:
    """A HistoryCapacityError from persistence does not cancel the concurrent usage report."""

    reported: list[object] = []

    class _SlowReporter:
        def observe(self, _message: object) -> None:
            return None

        async def report(self, message: object, _primary_model: str | None) -> None:
            await anyio.lowlevel.checkpoint()
            await anyio.lowlevel.checkpoint()
            reported.append(message)

        async def report_unfinished(self, _primary_model: str | None) -> None:
            return None

        def absorb(self, _message: object) -> None:
            return None

    class _CapacityHistory(NullTranscriptStore):
        async def append(self, _record: TurnRecord) -> bool:
            raise HistoryCapacityError(status=413, detail="transcript limit reached")

    runner = SessionRunner(
        max_usd_per_day=None,
        held_secrets=frozenset(),
        session_factory=lambda: _SingleTurnSession([_result("ok")]),
        ceiling=0,
        tracer=RunTracer(None),
        classifier=SideEffectClassifier(),
        trace_name="wave3-history-cap",
        history_store=_CapacityHistory(),
        usage_reporter=_SlowReporter(),  # type: ignore[arg-type]
        primary_model="example-model",
    )

    lines: list[str] = []

    async def go() -> None:
        await runner.start()
        try:
            async for line in runner.run_turn(
                Event(type="message", text="go", user="U0EXAMPLE1", ts="1")
            ):
                lines.append(line)
        finally:
            await runner.close()

    anyio.run(go)
    events = parse_ndjson("".join(lines))
    assert len(reported) == 1
    assert events[-1].type == "final"
    assert events[-1].status is SessionStatus.CLASSIFIED_FAILURE


# ---------------------------------------------------------------------------
# 2. Single-pass OTel redaction with preserved security backstop
# ---------------------------------------------------------------------------


def test_observation_output_is_redacted_once_across_generation_export(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """OBSERVATION_OUTPUT is redacted once in _observation_text, not re-scanned in _set/on_end."""

    exporter = InMemorySpanExporter()
    provider = TracerProvider()
    provider.add_span_processor(_SchemaValidatingSpanProcessor())
    provider.add_span_processor(SimpleSpanProcessor(exporter))

    real_redact = otel_mod.redact_text
    large_calls: list[int] = []

    def counting_redact(text: str) -> str:
        if len(text) >= 1000:
            large_calls.append(len(text))
        return real_redact(text)

    monkeypatch.setattr(otel_mod, "redact_text", counting_redact)
    monkeypatch.setattr(
        otel_mod,
        "redact_span_attribute",
        lambda value: counting_redact(value) if isinstance(value, str) else value,
    )

    gh_pat = "gh" + "p_" + "A1b2C3d4" * 5
    api_key = "sk-" + "abcdefghijklmnopqrstuvwx"
    slack_tok = "xoxb-" + "1234567890-abcdef"
    payload = f"{'output ' * 400}{gh_pat} {api_key} {slack_tok} Bearer my-secret-token"

    with RunTracer(provider).run_span("curie-run:wave3", "example-model", session_id="s1") as gen:
        gen.query_observed()
        gen.observe_output(payload)
        gen.result_boundary_observed(failed=False, terminal_reason=None)

    finished = exporter.get_finished_spans()
    generation = next(span for span in finished if span.name == "llm.generation")
    exported = generation.attributes[SpanAttributeKey.OBSERVATION_OUTPUT.value]
    assert isinstance(exported, str)
    assert gh_pat not in exported
    assert api_key not in exported
    assert slack_tok not in exported
    assert "my-secret-token" not in exported
    assert "[REDACTED:github_pat]" in exported
    assert "[REDACTED:api_key]" in exported
    assert "[REDACTED:slack_token]" in exported
    assert "[REDACTED:bearer_token]" in exported
    assert len(large_calls) == 1


def test_validator_strips_direct_bypass_overwrite_and_late_held_secret(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Direct set_attribute bypasses and late-registered held secrets are still caught on_end."""

    exporter = InMemorySpanExporter()
    provider = TracerProvider()
    provider.add_span_processor(_SchemaValidatingSpanProcessor())
    provider.add_span_processor(SimpleSpanProcessor(exporter))
    tracer = provider.get_tracer("test")

    # 1. Overwriting a _set-stamped attribute directly with a secret still gets stripped.
    with tracer.start_as_current_span("agent.run") as span:
        _set(span, SpanAttributeKey.TRACE_NAME, "clean-trace")
        span.set_attribute(
            SpanAttributeKey.TRACE_NAME.value,
            "gh" + "p_" + "Z9y8X7w6" * 5,
        )

    # 2. A held secret registered AFTER _set() advances held_secrets_version() and triggers
    # re-validation in on_end(), stripping the attribute instead of exporting it.
    late_secret = f"late-held-secret-{uuid.uuid4().hex}"
    orig_values = telemetry_redact._held_values
    orig_literals = telemetry_redact._held_literals
    try:
        with tracer.start_as_current_span("agent.run") as span:
            _set(span, SpanAttributeKey.TRACE_NAME, f"prefix-{late_secret}")
            telemetry_redact.register_held_secrets([late_secret])
    finally:
        monkeypatch.setattr(telemetry_redact, "_held_values", orig_values)
        monkeypatch.setattr(telemetry_redact, "_held_literals", orig_literals)

    first, second = exporter.get_finished_spans()
    assert SpanAttributeKey.TRACE_NAME.value not in first.attributes
    assert SpanAttributeKey.TRACE_NAME.value not in second.attributes


# ---------------------------------------------------------------------------
# 3. Single-parse boot YAML + concurrent gate waits
# ---------------------------------------------------------------------------


def _write_connector_bundle(root: Path) -> Path:
    bundle = root / "bundle"
    (bundle / ".claude-plugin").mkdir(parents=True)
    (bundle / ".claude-plugin" / "plugin.json").write_text(
        json.dumps({"name": "acme-bot", "version": "0.1.0"}), encoding="utf-8"
    )
    (bundle / "connectors.yaml").write_text(
        "connectors:\n"
        "  reviewer:\n"
        "    image: ghcr.io/acme-corp/reviewer:v1\n"
        "    port: 8080\n"
        "    secrets:\n"
        "      - ACME_REVIEWER_TOKEN\n"
        "    routes:\n"
        "      - path: /v1/review\n"
        "        max_body_bytes: 67108864\n"
        "        callers:\n"
        "          - review-tools\n",
        encoding="utf-8",
    )
    (bundle / "deploy.yaml").write_text(
        "targets:\n"
        "  dev:\n"
        "    agent: acme-dev\n"
        "    connectors:\n"
        "      - reviewer\n",
        encoding="utf-8",
    )
    (bundle / ".mcp.json").write_text(
        json.dumps(
            {
                "mcpServers": {
                    "review-tools": {
                        "command": "/bin/true",
                        "args": [],
                    }
                }
            }
        ),
        encoding="utf-8",
    )
    return bundle


def test_build_runner_parses_connectors_and_deploy_yaml_once(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """build_runner parses connectors.yaml and deploy.yaml once across all five boot consumers."""

    bundle = _write_connector_bundle(tmp_path)
    endpoints = ConnectorEndpointBinding(
        version=1,
        agent="acme-dev",
        connectors={
            "reviewer": ConnectorEndpoint(
                base_url="https://reviewer.example.com",
                upload_url="https://reviewer.example.com/upload",
            )
        },
    )
    env = {
        "CURIE_PLUGIN_DIR": str(bundle),
        "CURIE_SESSION_ID": "sess-wave3",
        "CURIE_SANDBOX_ID": "sbx-wave3",
        "CURIE_BUDGET": json.dumps({"max_output_tokens_per_run": 1000, "max_usd_per_day": 10.0}),
        "CURIE_CONNECTOR_AGENT": "acme-dev",
        "CURIE_CONNECTOR_CALLER_TOKEN": "cct.placeholder.caller",
        BINDING_ENV: endpoints.model_dump_json(),
        "ACME_REVIEWER_TOKEN": "placeholder-reviewer-token",
    }
    for key, value in env.items():
        monkeypatch.setenv(key, value)

    orig_read = connectors_mod._read
    orig_allowlist = connectors_mod._allowlist
    read_calls = 0
    allowlist_calls = 0

    def spy_read(plugin_dir: str | Path) -> Any:
        nonlocal read_calls
        read_calls += 1
        return orig_read(plugin_dir)

    def spy_allowlist(plugin_dir: str | Path, agent: str) -> frozenset[str] | None:
        nonlocal allowlist_calls
        allowlist_calls += 1
        return orig_allowlist(plugin_dir, agent)

    monkeypatch.setattr(connectors_mod, "_read", spy_read)
    monkeypatch.setattr(connectors_mod, "_allowlist", spy_allowlist)

    mounted_urls: dict[str, str] = {}

    def fake_mount_route_callers(
        _bundle_servers: Any, *, connector_urls: dict[str, str], **_kwargs: Any
    ) -> dict[str, Any]:
        mounted_urls.update(connector_urls)
        return {}

    monkeypatch.setattr(boot, "mount_route_callers", fake_mount_route_callers)
    monkeypatch.setattr(boot, "route_caller_lock_library", lambda _env: "/tmp/lock.so")

    config = RunnerConfig.from_env(env)
    boot.build_runner(
        config,
        fake_model=False,
        sdk_env={"ANTHROPIC_API_KEY": "placeholder-key", "ACME_REVIEWER_TOKEN": "placeholder-tok"},
        mcp_capability=McpToolCapabilityProbe(
            complete=True,
            has_potential_write_tool=False,
            tool_count=0,
            readonly_tools=frozenset(),
            connector_failures=(),
        ),
    )

    assert read_calls == 1
    assert allowlist_calls == 1
    assert mounted_urls == {"reviewer": "https://reviewer.example.com"}
    assert json.loads(boot.os.environ[UPLOADS_ENV]) == {
        "reviewer": "https://reviewer.example.com/upload"
    }
    # Restored cleanly after the boot context exits.
    assert connectors_mod._read is spy_read
    assert connectors_mod._allowlist is spy_allowlist


def _minimal_bundle(root: Path) -> Path:
    bundle = root / "minimal"
    (bundle / ".claude-plugin").mkdir(parents=True)
    (bundle / ".claude-plugin" / "plugin.json").write_text(
        json.dumps({"name": "acme-bot", "version": "0.1.0"}), encoding="utf-8"
    )
    return bundle


def _bound_contract_with_execution() -> BoundContract:
    binding = ExecutionBinding(
        tenant_id="tenant-1",
        work_item_id="wi-1",
        execution_request_id="req-1",
        execution_fence=1,
    )
    return BoundContract(
        contract=CompletionContract(kind=CONTRACT_IMPLEMENTATION, execution=binding)
    )


def test_initialize_session_waits_for_requester_and_rules_gates_concurrently(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """requester_gate.wait() and rules_gate.wait() overlap instead of blocking sequentially."""

    bundle = _minimal_bundle(tmp_path)
    env = {
        "CURIE_PLUGIN_DIR": str(bundle),
        "CURIE_SESSION_ID": "sess-gates",
        "CURIE_SANDBOX_ID": "sbx-gates",
        "CURIE_BUDGET": json.dumps({"max_output_tokens_per_run": 1000, "max_usd_per_day": 10.0}),
        "CURIE_ISSUE_READ_URL": "https://api.example.com/issue-read",
        "CURIE_ISSUE_READ_TOKEN": "placeholder-issue-token",
    }
    for key, value in env.items():
        monkeypatch.setenv(key, value)

    async def fake_bind(*_args: Any, **_kwargs: Any) -> BoundContract:
        return _bound_contract_with_execution()

    monkeypatch.setattr(boot, "bind_completion_contract", fake_bind)

    requester_entered = anyio.Event()
    rules_entered = anyio.Event()

    async def barrier_requester_wait(
        self: RequesterContextGate, _deadline_s: float = 120.0
    ) -> RequesterNoneSelected:
        requester_entered.set()
        with anyio.fail_after(2):
            await rules_entered.wait()
        self._decide(RequesterNoneSelected("none"))
        return RequesterNoneSelected("none")

    async def barrier_rules_wait(
        self: MemoryRulesContextGate, _deadline_s: float | None = None
    ) -> RulesNoneSelected:
        rules_entered.set()
        with anyio.fail_after(2):
            await requester_entered.wait()
        self._decide(RulesNoneSelected("none"))
        return RulesNoneSelected("none")

    monkeypatch.setattr(RequesterContextGate, "wait", barrier_requester_wait)
    monkeypatch.setattr(MemoryRulesContextGate, "wait", barrier_rules_wait)

    runner = boot.build_runner(RunnerConfig.from_env(env), fake_model=True)

    async def go() -> None:
        await runner.start()
        try:
            assert requester_entered.is_set()
            assert rules_entered.is_set()
        finally:
            await runner.close()

    anyio.run(go)


class _SimulatedDeadlines:
    """A manual clock for ``anyio.move_on_after``: a deadline fires only when the
    test advances time past it, so the test runs no real sleeps."""

    def __init__(self) -> None:
        self.now = 0.0
        self._scopes: list[tuple[float, anyio.CancelScope]] = []

    def move_on_after(self, delay: float | None) -> anyio.CancelScope:
        scope = anyio.CancelScope()
        if delay is not None and delay != math.inf:
            self._scopes.append((self.now + delay, scope))
        return scope

    async def advance(self, seconds: float) -> None:
        self.now += seconds
        for deadline, scope in self._scopes:
            if deadline <= self.now:
                scope.cancel()
        await anyio.wait_all_tasks_blocked()


def test_rules_deadline_runs_from_the_requester_outcome_not_the_start_of_the_wait(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A slow requester leg must not eat the rules envelope's delivery window.

    The worker delivers the requester envelope, then the rules one. On a simulated
    clock the requester outcome arrives at t=100 s and the rules envelope at
    t=200 s: past the 120 s deadline when counted from the start of the wait, but
    100 s inside it when counted from the requester outcome.
    """

    clock = _SimulatedDeadlines()
    monkeypatch.setattr(
        mrc_module,
        "anyio",
        types.SimpleNamespace(Event=anyio.Event, move_on_after=clock.move_on_after),
    )
    bundle = _minimal_bundle(tmp_path)
    env = {
        "CURIE_PLUGIN_DIR": str(bundle),
        "CURIE_SESSION_ID": "sess-slow-requester",
        "CURIE_SANDBOX_ID": "sbx-slow-requester",
        "CURIE_BUDGET": json.dumps({"max_output_tokens_per_run": 1000, "max_usd_per_day": 10.0}),
        "CURIE_ISSUE_READ_URL": "https://api.example.com/issue-read",
        "CURIE_ISSUE_READ_TOKEN": "placeholder-issue-token",
    }
    for key, value in env.items():
        monkeypatch.setenv(key, value)

    binding = ExecutionBinding(
        tenant_id="0b6f6a52-2d4e-4f0a-9a43-3f1d8f6c1a01",
        work_item_id="5d0e3c9b-8a7f-4b62-9e15-6c2a7b9d4e02",
        execution_request_id="9a1c2e4f-6b8d-4e0a-8c3f-1d5e7a9b2c03",
        execution_fence=1,
    )

    async def fake_bind(*_args: Any, **_kwargs: Any) -> BoundContract:
        return BoundContract(
            contract=CompletionContract(kind=CONTRACT_IMPLEMENTATION, execution=binding)
        )

    monkeypatch.setattr(boot, "bind_completion_contract", fake_bind)

    release_requester = anyio.Event()

    async def slow_requester_wait(
        self: RequesterContextGate, _deadline_s: float = 120.0
    ) -> RequesterNoneSelected:
        await release_requester.wait()
        self._decide(RequesterNoneSelected("none"))
        return RequesterNoneSelected("none")

    monkeypatch.setattr(RequesterContextGate, "wait", slow_requester_wait)

    runner = boot.build_runner(RunnerConfig.from_env(env), fake_model=True)
    rules_gate = attached_rules_gate(runner)
    assert rules_gate is not None
    envelope = json.dumps(
        {
            "envelope_version": 1,
            "tenant_id": binding.tenant_id,
            "work_item_id": binding.work_item_id,
            "execution_request_id": binding.execution_request_id,
            "execution_fence": 1,
            "selection": {"kind": "absent", "reason": "no_rules"},
        }
    ).encode()

    async def go() -> None:
        async with anyio.create_task_group() as tg:
            tg.cancel_scope.deadline = anyio.current_time() + 10
            tg.start_soon(runner.start)
            await anyio.wait_all_tasks_blocked()
            await clock.advance(100)  # the requester leg is slow
            release_requester.set()
            await anyio.wait_all_tasks_blocked()
            await clock.advance(100)  # t=200: 100 s after the requester outcome
            status, _body = await rules_gate.deliver(envelope)
            assert status == 200
        try:
            assert rules_gate.outcome == RulesNoneSelected("no_rules")
            lines = [
                line
                async for line in runner.run_turn(
                    Event(type="message", text="go", user="U0EXAMPLE1", ts="1")
                )
            ]
            final = parse_ndjson("".join(lines))[-1]
            assert final.type == "final"
            assert "missing_envelope" not in final.text
        finally:
            await runner.close()

    anyio.run(go)


def test_initialize_session_cancels_rules_wait_when_requester_gate_fails(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A failed requester envelope immediately blocks rules_gate and cancels its wait."""

    bundle = _minimal_bundle(tmp_path)
    env = {
        "CURIE_PLUGIN_DIR": str(bundle),
        "CURIE_SESSION_ID": "sess-gates-fail",
        "CURIE_SANDBOX_ID": "sbx-gates-fail",
        "CURIE_BUDGET": json.dumps({"max_output_tokens_per_run": 1000, "max_usd_per_day": 10.0}),
        "CURIE_ISSUE_READ_URL": "https://api.example.com/issue-read",
        "CURIE_ISSUE_READ_TOKEN": "placeholder-issue-token",
    }
    for key, value in env.items():
        monkeypatch.setenv(key, value)

    async def fake_bind(*_args: Any, **_kwargs: Any) -> BoundContract:
        return _bound_contract_with_execution()

    monkeypatch.setattr(boot, "bind_completion_contract", fake_bind)

    async def fail_requester_wait(
        self: RequesterContextGate, _deadline_s: float = 120.0
    ) -> RequesterFailed:
        self._decide(RequesterFailed("digest_mismatch"))
        return RequesterFailed("digest_mismatch")

    monkeypatch.setattr(RequesterContextGate, "wait", fail_requester_wait)

    runner = boot.build_runner(RunnerConfig.from_env(env), fake_model=True)
    req_gate = attached_requester_gate(runner)
    rules_gate = attached_rules_gate(runner)
    assert req_gate is not None and rules_gate is not None

    async def go() -> None:
        with anyio.fail_after(2):
            await runner.start()
        try:
            # rules_gate must be blocked (never acknowledged) and never marked missing_envelope.
            status, body = await rules_gate.deliver(b"{}")
            assert status == 409
            assert body == {"error": RULES_PREFLIGHT_BLOCKED}
            assert rules_gate.outcome is None
            lines = [
                line
                async for line in runner.run_turn(
                    Event(type="message", text="go", user="U0EXAMPLE1", ts="1")
                )
            ]
            events = parse_ndjson("".join(lines))
            assert events[-1].type == "final"
            assert events[-1].text == REQUESTER_BLOCKED_EXPLANATION
        finally:
            await runner.close()

    anyio.run(go)
