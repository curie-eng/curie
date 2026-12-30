"""Causal worker telemetry and bounded operational metrics (#1817/#1818)."""

from __future__ import annotations

import asyncio
import sys
import time
import uuid
from collections.abc import Callable
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest
from aci_protocol import (
    Attachment,
    ErrorEvent,
    Event,
    Final,
    QueuedTurn,
    SessionStatus,
    SideEffectFlag,
    TextDelta,
    TurnSource,
)
from curie_telemetry import (
    TRACEPARENT_STREAM_FIELD,
    extract_trace_context,
    inject_trace_context,
    operation_span,
    record_metric,
)
from curie_telemetry.metrics import record_metric as validate_record_metric
from curie_worker import consumer as consumer_module
from curie_worker import runner_client as runner_client_module
from curie_worker import stream_consumer as stream_consumer_module
from curie_worker import threadlock as threadlock_module
from curie_worker.approvals import ApprovalRequest, CreatedApproval
from curie_worker.attachments import AttachmentResolutionError
from curie_worker.behaviorpacks import BehaviorPacks
from curie_worker.binding import HttpIdentityBinding
from curie_worker.consumer import Consumer, refuse_unconfigured_reminder
from curie_worker.delivery_lease import DeliveryLeaseStore
from curie_worker.kernel import constants as kernel_constants
from curie_worker.kernel import log as kernel_log
from curie_worker.kernel import routing as kernel_routing
from curie_worker.reply_sink import TargetRoute
from curie_worker.sandbox import MissingAgentPoolError, QuotaRejection
from curie_worker.sandbox import substrate as substrate_module
from opentelemetry.trace import (
    SpanKind,
    StatusCode,
)

# importlib import mode does not add the tests directory to sys.path.
sys.path.insert(0, str(Path(__file__).parent.parent))

from otel_fixtures import (  # noqa: E402
    REMOTE_TRACE_ID,
    Metric,
    Probe,
    SpanCall,
    install,
)
from queue_fixtures import qevent  # noqa: E402

DONE = SessionStatus.DONE
AWAITING = SessionStatus.AWAITING_APPROVAL
_REMOTE_SPAN_ID = int("3123456789abcdef", 16)
_TRACEPARENT = "00-3123456789abcdef0123456789abcdef-3123456789abcdef-01"
_BOUNDED_KEYS = {
    "service.name",
    "operation",
    "role",
    "source",
    "outcome",
    "retry_class",
    "agent",
}


def _install(monkeypatch: pytest.MonkeyPatch) -> Probe:
    return install(
        monkeypatch,
        consumer_module,
        stream_consumer_module,
        kernel_log,
        threadlock_module,
        runner_client_module,
        substrate_module,
    )


def _qevent(text: str, **overrides: Any) -> QueuedTurn:
    # received_at is evaluated per call: a module-level partial would freeze it.
    overrides.setdefault("thread", "thread-otel")
    return qevent(
        text,
        channel="C0EXAMPLE1",
        received_at=datetime.now(UTC).isoformat(),
        **overrides,
    )


async def _deliver(consumer: Consumer, h, fields: dict[str, str]) -> str:
    entry_id = await h.async_redis.xadd(h.config.stream, fields)
    rows = await h.async_redis.xreadgroup(
        h.config.consumer_group,
        h.config.consumer_name,
        {h.config.stream: ">"},
        count=1,
    )
    assert rows and rows[0][1]
    delivered_id, delivered_fields = rows[0][1][0]
    assert delivered_id == entry_id
    await consumer._dispatch(delivered_id, delivered_fields)
    await asyncio.gather(*list(consumer._inflight))
    return entry_id


def _metrics(probe: Probe, name: str) -> list[Metric]:
    return probe.points(name)


def _spans(probe: Probe, name: str) -> list[SpanCall]:
    return [span for span in probe.spans if span.name == name]


@pytest.mark.parametrize(
    "carrier",
    [None, "not-a-valid-traceparent"],
    ids=["missing", "malformed"],
)
def test_missing_or_malformed_carrier_runs_and_acks_under_a_safe_root(
    make_harness,
    monkeypatch: pytest.MonkeyPatch,
    carrier: str | None,
) -> None:
    async def go() -> None:
        probe = _install(monkeypatch)
        async with make_harness() as h:
            h.runner.default_script = [Final(text="safe", status=DONE)]
            consumer = Consumer(
                redis=h.async_redis,
                kernel=h.kernel,
                config=h.config,
                leases=DeliveryLeaseStore(h.async_redis, h.config),
                reminders=refuse_unconfigured_reminder,
            )
            await consumer.ensure_group()
            fields = {"payload": _qevent("safe root").model_dump_json()}
            if carrier is not None:
                fields[TRACEPARENT_STREAM_FIELD] = carrier

            await _deliver(consumer, h, fields)
            # Inventory is sampled by the maintenance cadence, not while the
            # message handler still owns a concurrency slot.
            await consumer._observe_queue_state()

            assert h.runner.opened == ["safe root"]
            pending = await h.async_redis.xpending(h.config.stream, h.config.consumer_group)
            assert pending["pending"] == 0
            process = _spans(probe, "curie.queue.process")
            assert len(process) == 1
            assert process[0].parent_trace_id == 0
            assert process[0].parent_span_id == 0
            turn_process = _spans(probe, "curie.turn.process")
            assert turn_process[-1].attributes["outcome"] == "done"
            assert turn_process[-1].status is StatusCode.OK
            assert _metrics(probe, "curie.queue.settle")[-1].attributes["outcome"] == "ack"
            for name in (
                "curie.queue.wait.duration",
                "curie.queue.process.duration",
                "curie.queue.message.age",
            ):
                points = _metrics(probe, name)
                assert points and all(point.value >= 0 for point in points)
            for name in (
                "curie.queue.pending",
                "curie.queue.lag",
                "curie.queue.depth",
            ):
                assert _metrics(probe, name)
            assert {
                point.attributes["outcome"] for point in _metrics(probe, "curie.turn.accepted")
            } == {"accepted"}
            assert {
                point.attributes["outcome"] for point in _metrics(probe, "curie.turn.completed")
            } == {"done"}
            for point in probe.metrics:
                assert set(point.attributes) <= _BOUNDED_KEYS

    asyncio.run(go())


def test_platform_completion_reply_is_observed_once_at_the_kernel_sink_seam(
    make_harness,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A non-stream completion crosses the same observed reply boundary once."""

    async def go() -> None:
        probe = _install(monkeypatch)
        async with make_harness() as h:
            event = _qevent("completion telemetry", thread="thread-completion-telemetry")

            await h.kernel._complete(
                event,
                TargetRoute(),
                "delivered",
                telemetry_outcome="done",
            )

            delivery = _metrics(probe, "curie.reply.delivery")
            assert len(delivery) == 1
            assert delivery[0].attributes == {
                "service.name": "curie-worker",
                "operation": "update",
                "role": "client",
                "outcome": "success",
            }
            spans = _spans(probe, "curie.reply.update")
            assert len(spans) == 1
            assert spans[0].attributes == {
                "service.name": "curie-worker",
                "operation": "update",
                "role": "client",
            }
            assert [reply.event for reply, _route, _best_effort in h.sink.events] == [
                "turn.completed"
            ]

    asyncio.run(go())


@pytest.mark.parametrize(
    ("classification", "terminal_outcome"),
    [
        ("model-error", "classified_failure"),
        ("budget-exceeded", "budget_halted"),
    ],
)
def test_turn_process_span_exports_bounded_terminal_failures_as_error(
    make_harness,
    monkeypatch: pytest.MonkeyPatch,
    classification: str,
    terminal_outcome: str,
) -> None:
    async def go() -> None:
        probe = _install(monkeypatch)
        async with make_harness(max_attempts=1) as h:
            h.runner.default_script = [
                ErrorEvent(message="failed", classification=classification),
                Final(text="failed", status=SessionStatus.CLASSIFIED_FAILURE),
            ]
            await h.kernel.process_event(_qevent("fail", thread=f"thread-{classification}"))

            span = _spans(probe, "curie.turn.process")[-1]
            assert span.attributes["outcome"] == terminal_outcome
            assert span.status is StatusCode.ERROR
            assert ("turn.processing.completed", {"outcome": terminal_outcome}) in span.events

    asyncio.run(go())


class _MetricResolved:
    def __init__(self, agent_name: str = "acme-bot") -> None:
        self.agent_id = uuid.UUID("22222222-2222-4222-8222-222222222222")
        self.agent_name = agent_name
        self.endpoint = None
        self.adapter = None


class _MetricBinding:
    def __init__(self, agent_name: str = "acme-bot") -> None:
        self.agent_name = agent_name

    async def identity_binding(
        self, kind: str, adapter: str | None, address: str,
    ) -> HttpIdentityBinding | None:
        """@spec HTTP-INVOCATION-EXECUTION-18: explicit local fixture classification."""
        agent_id = _MetricResolved().agent_id
        return HttpIdentityBinding(
            tenant_id=uuid.UUID("00000000-0000-4000-8000-000000000001"),
            agent_id=agent_id,
            binding_id=uuid.uuid5(uuid.NAMESPACE_URL, repr((kind, adapter, address))),
            binding_generation=1, http_identity_required=False,
        )

    async def resolve(self, _kind: str, _adapter: str | None, _channel: str) -> _MetricResolved:
        return _MetricResolved(self.agent_name)

    async def approval_agent_name(self, event_id: str) -> str | None:
        return self.agent_name

    def boot_env(
        self,
        _resolved: object,
        thread_key: str,
        *,
        kind: str | None = None,
        address: str | None = None,
        **_: object,
    ) -> dict[str, str]:
        del kind, address
        return {
            "CURIE_HISTORY_REF": f"https://api.example.com/state/transcript/{thread_key}",
            "CURIE_RUNNER_TOKEN": f"token-{thread_key}",
        }

    def packs_for(self, _resolved: object) -> BehaviorPacks:
        return BehaviorPacks()


@pytest.mark.usefixtures("fresh_agent_metric_labels")
@pytest.mark.parametrize(
    ("agent_name", "expected"),
    [("acme-bot", "acme-bot"), ("other", "other"), ("unbound", "other"),
     ("not a slug", "other"), ("x" * 64, "other")],
)
def test_turn_duration_uses_the_agent_turn_counter_label(
    make_harness,
    monkeypatch: pytest.MonkeyPatch,
    agent_name: str,
    expected: str,
) -> None:
    """Duration and the agent counter share the normalized agent label."""

    async def go() -> None:
        probe = _install(monkeypatch)
        async with make_harness() as unbound:
            await unbound.kernel.process_event(_qevent("plain", thread="thread-unbound-agent"))
            unlabeled = _metrics(probe, "curie.turn.completed")
            assert unlabeled
            assert "agent" not in unlabeled[-1].attributes
            agent_points = _metrics(probe, "curie.agent.turn.completed")
            assert agent_points[-1].attributes["agent"] == "unbound"
            assert agent_points[-1].attributes["outcome"] == "done"
            duration = _metrics(probe, "curie.turn.duration")[-1]
            assert duration.attributes == agent_points[-1].attributes
            assert duration.value >= 0

        probe.metrics.clear()
        async with make_harness(binding=_MetricBinding(agent_name)) as named:
            await named.kernel.process_event(_qevent("named", thread="thread-named-agent"))
            fleet = _metrics(probe, "curie.turn.completed")
            assert fleet and "agent" not in fleet[-1].attributes
            named_points = _metrics(probe, "curie.agent.turn.completed")
            assert named_points[-1].attributes["agent"] == expected
            duration = _metrics(probe, "curie.turn.duration")[-1]
            assert duration.attributes == named_points[-1].attributes
            validate_record_metric(
                "curie.turn.duration", duration.value, attributes=duration.attributes
            )
            assert named_points[-1].attributes["service.name"] == "curie-worker"
            # The probe stores attributes. The real recorder must accept them.
            validate_record_metric(
                "curie.agent.turn.completed",
                attributes=named_points[-1].attributes,
            )
            validate_record_metric(
                "curie.turn.completed",
                attributes=fleet[-1].attributes,
            )
            token = kernel_constants._TURN_AGENT.set("unbound")
            try:
                named.kernel._record_agent_turn("done")
            finally:
                kernel_constants._TURN_AGENT.reset(token)
            assert _metrics(probe, "curie.agent.turn.completed")[-1].attributes["agent"] == "other"

    asyncio.run(go())


def test_side_effect_failure_has_its_own_terminal_metric_and_span_class(
    make_harness,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def go() -> None:
        probe = _install(monkeypatch)
        async with make_harness(max_attempts=3) as h:
            h.runner.default_script = [
                SideEffectFlag(tool="deploy"),
                ErrorEvent(message="failed", classification="runner-error"),
                Final(text="failed", status=SessionStatus.CLASSIFIED_FAILURE),
            ]
            await h.kernel.process_event(_qevent("act", thread="thread-side-effect"))

            assert h.runner.opened == ["act"], "a side effect must prevent automatic retry"
            span = _spans(probe, "curie.turn.process")[-1]
            assert span.attributes["outcome"] == "side_effect_halted"
            assert span.status is StatusCode.ERROR
            assert {
                point.attributes["outcome"] for point in _metrics(probe, "curie.turn.completed")
            } == {"side_effect_halted"}

    asyncio.run(go())


_Refusal = Callable[[Any, pytest.MonkeyPatch], tuple[QueuedTurn, str]]


def _refuse_missing_agent_pool(h: Any, monkeypatch: pytest.MonkeyPatch) -> tuple[QueuedTurn, str]:
    error = MissingAgentPoolError("acme-bot", "curie-agent-acme-bot-runner-pool")

    def refuse(thread_key: str, **_kwargs: object) -> object:
        raise error

    monkeypatch.setattr(h.substrate, "claim", refuse)
    return (
        _qevent("hello", thread="thread-refused-pool"),
        f"This agent cannot start: {error}. An operator has to make that change.",
    )


class _UnavailableAttachments:
    """An attachment lane that refuses every download."""

    def resolve(self, **_kwargs: object) -> object:
        raise AttachmentResolutionError("fetch", "source refused the download")


def _refuse_unavailable_attachment(
    h: Any, monkeypatch: pytest.MonkeyPatch
) -> tuple[QueuedTurn, str]:
    monkeypatch.setattr(h.kernel, "_attachments", _UnavailableAttachments())
    return (
        _qevent(
            "read this",
            thread="thread-refused-file",
            attachments=[Attachment(id="F0EXAMPLE1", name="report.txt")],
        ),
        "I could not make that file available to the agent. "
        "Please send the message again with the file attached.",
    )


def _refuse_capacity(h: Any, monkeypatch: pytest.MonkeyPatch) -> tuple[QueuedTurn, str]:
    # Only a Slack turn waits for capacity; any other source is answered at once.
    h.fake_k8s.quota_rejection = QuotaRejection(
        quota_name="curie-sandbox-quota",
        requested={"pods": "1"},
        used={"pods": "2"},
        hard={"pods": "2"},
    )
    return (
        _qevent("job output", thread="thread-refused-capacity", source=TurnSource.WEBHOOK),
        "This agent is at capacity right now. Please try again shortly.",
    )


@pytest.mark.parametrize(
    "refusal",
    [_refuse_missing_agent_pool, _refuse_unavailable_attachment, _refuse_capacity],
    ids=["missing-agent-pool", "unavailable-attachment", "capacity"],
)
def test_a_turn_the_worker_refuses_to_start_completes_as_classified_failure(
    make_harness,
    monkeypatch: pytest.MonkeyPatch,
    refusal: _Refusal,
) -> None:
    """A refusal is a failure to alerting and the same one reply to the person.

    Each path answers with the worker's own text and never opens the runner. It
    completed exactly as a real answer does, outcome ``done``, so an alert on
    ``classified_failure`` could not see an agent that refused every turn.
    """

    async def go() -> None:
        probe = _install(monkeypatch)
        async with make_harness(max_attempts=3, claim_timeout_seconds=0.05) as h:
            event, reply = refusal(h, monkeypatch)

            await h.kernel.process_event(event)

            assert h.runner.opened == []
            texts = [text for _address, _ref, text in h.sink.updates]
            assert texts.count(reply) == 1
            assert texts[-1] == reply
            assert [
                completion.outcome
                for completion in h.sink.completions
                if completion.event_id == event.event_id
            ] == ["delivered"]
            assert {
                point.attributes["outcome"] for point in _metrics(probe, "curie.turn.completed")
            } == {"classified_failure"}
            [span] = _spans(probe, "curie.turn.process")
            assert span.attributes["outcome"] == "classified_failure"
            assert span.status is StatusCode.ERROR
            assert (
                "turn.processing.completed",
                {"outcome": "classified_failure"},
            ) in span.events

    asyncio.run(go())


def test_worker_process_parent_flows_to_exact_runner_http_client_boundary(
    make_harness,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Exact continuity stops at the client boundary; runner internals are separate."""

    async def go() -> None:
        probe = _install(monkeypatch)
        async with make_harness() as h:
            h.runner.default_script = [Final(text="traced", status=DONE)]
            consumer = Consumer(
                redis=h.async_redis,
                kernel=h.kernel,
                config=h.config,
                leases=DeliveryLeaseStore(h.async_redis, h.config),
                reminders=refuse_unconfigured_reminder,
            )
            await consumer.ensure_group()
            event = _qevent("trace me", event_id="Ev0EXAMPLETRACE1")
            fields = {
                "payload": event.model_dump_json(),
                TRACEPARENT_STREAM_FIELD: _TRACEPARENT,
            }

            await _deliver(consumer, h, fields)

            process = _spans(probe, "curie.queue.process")
            assert len(process) == 1
            assert process[0].parent_trace_id == REMOTE_TRACE_ID
            assert process[0].parent_span_id == _REMOTE_SPAN_ID

            rpc = _spans(probe, "curie.runner.rpc")
            assert rpc, "the HTTP client boundary must own a CLIENT span"
            headers = {key.lower(): value for key, value in h.runner.event_headers[-1].items()}
            header = headers["traceparent"]
            version, trace_hex, parent_hex, flags = header.split("-")
            assert version == "00" and flags == "01"
            assert int(trace_hex, 16) == REMOTE_TRACE_ID
            assert int(parent_hex, 16) == rpc[-1].span_id
            durations = _metrics(probe, "curie.runner.rpc.request.duration")
            results = _metrics(probe, "curie.runner.rpc.result")
            assert durations and all(point.value >= 0 for point in durations)
            assert any(
                point.attributes.get("operation") == "event"
                and point.attributes.get("outcome") == "success"
                for point in results
            )

    asyncio.run(go())


def test_queue_success_retry_and_dead_letter_emit_bounded_outcomes_and_keep_carrier(
    make_harness,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def go() -> None:
        probe = _install(monkeypatch)
        async with make_harness(max_delivery=2, reclaim_min_idle_ms=0) as h:
            consumer = Consumer(
                redis=h.async_redis,
                kernel=h.kernel,
                config=h.config,
                leases=DeliveryLeaseStore(h.async_redis, h.config),
                reminders=refuse_unconfigured_reminder,
            )
            await consumer.ensure_group()

            async def fail(_turn: QueuedTurn, *, lease: Any) -> None:
                raise RuntimeError("injected processing failure")

            h.kernel.process_event = fail  # type: ignore[method-assign]
            event = _qevent("poison", event_id="Ev0EXAMPLEPOISON1")
            fields = {
                "payload": event.model_dump_json(),
                TRACEPARENT_STREAM_FIELD: _TRACEPARENT,
            }
            entry_id = await _deliver(consumer, h, fields)
            await consumer._reclaim_once()
            await asyncio.gather(*list(consumer._inflight))
            await consumer._reclaim_once()
            await asyncio.gather(*list(consumer._inflight))

            dead = await h.async_redis.xrange(h.config.dead_letter_stream_name())
            assert len(dead) == 1
            graveyard = dead[0][1]
            assert graveyard["dl_original_id"] == entry_id
            assert graveyard["payload"] == event.model_dump_json()
            assert graveyard[TRACEPARENT_STREAM_FIELD] == _TRACEPARENT

            settle_outcomes = {
                point.attributes["outcome"] for point in _metrics(probe, "curie.queue.settle")
            }
            assert settle_outcomes >= {
                "pending",
                "dead-letter",
            }
            assert {
                point.attributes["retry_class"] for point in _metrics(probe, "curie.queue.retry")
            } == {"redelivery"}
            assert {
                point.attributes["outcome"] for point in _metrics(probe, "curie.queue.dead_letter")
            } == {
                "success",
            }
            for point in probe.metrics:
                assert set(point.attributes) <= _BOUNDED_KEYS
                assert event.event_id not in point.attributes.values()
                assert event.conversation_id not in point.attributes.values()
            await h.async_redis.delete(h.config.dead_letter_stream_name())

    asyncio.run(go())


def test_turn_lifecycle_covers_lock_start_steer_reply_and_retry(
    make_harness,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def go() -> None:
        probe = _install(monkeypatch)
        async with make_harness() as h:
            hold = asyncio.Event()
            h.runner.hold = hold
            h.runner.default_script = [TextDelta(text="working")]
            h.runner.tail = [Final(text="done", status=DONE)]

            first_event = _qevent("first", thread="thread-route")
            first = asyncio.create_task(h.kernel.process_event(first_event))
            deadline = time.monotonic() + 5
            while not h.runner.turn_active and time.monotonic() < deadline:
                await asyncio.sleep(0.01)
            assert h.runner.turn_active
            await h.kernel.process_event(_qevent("second", thread="thread-route"))
            hold.set()
            await first
            h.runner.hold = None
            h.runner.tail = []

            h.runner.default_script = [Final(text="fresh", status=DONE)]
            await h.kernel.process_event(_qevent("third", thread="thread-route"))

            h.runner.turn_scripts = [
                [
                    ErrorEvent(message="limited", classification="rate-limit"),
                    Final(text="limited", status=SessionStatus.CLASSIFIED_FAILURE),
                ],
                [Final(text="recovered", status=DONE)],
            ]
            await h.kernel.process_event(_qevent("retry", thread="thread-retry"))
            await h.kernel.reap_orphans()
            await h.kernel.release_thread(kernel_routing._thread_key_for(first_event))
            await h.kernel.reap_orphans()

            route = {p.attributes["outcome"] for p in _metrics(probe, "curie.thread.route")}
            assert route >= {"start", "steer"}
            assert "finish-race" not in route
            lock_wait = _metrics(probe, "curie.thread.lock.wait.duration")
            assert lock_wait and all(p.value >= 0 for p in lock_wait)
            assert {p.attributes["outcome"] for p in lock_wait} == {"acquired"}
            assert {p.attributes["outcome"] for p in _metrics(probe, "curie.reply.delivery")} <= {
                "success",
                "best-effort",
            }
            assert _metrics(probe, "curie.reply.delivery")
            assert {p.attributes["retry_class"] for p in _metrics(probe, "curie.queue.retry")} >= {
                "rate-limit"
            }
            assert not _metrics(probe, "curie.reply.retry"), (
                "a model rate-limit retry is a queue retry, not a reply-sink retry"
            )
            # thread-route and thread-retry remain live sibling routes after
            # their turns complete. Releasing only thread-route must report one,
            # not the per-event last value zero that erases thread-retry.
            active_routes = _metrics(probe, "curie.thread.route.active")
            assert max(point.value for point in active_routes) == 2
            assert active_routes[-1].value == 1

            event_names = {event for span in probe.spans for event, _attributes in span.events}
            assert {
                "thread.lock.acquired",
                "runner.turn.started",
                "runner.turn.steered",
            } <= event_names
            assert "runner.finish_race" not in event_names

    asyncio.run(go())


def test_fresh_claim_failed_steer_is_not_reported_as_a_finish_race(
    make_harness,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def go() -> None:
        probe = _install(monkeypatch)
        async with make_harness() as h:
            h.runner.default_script = [Final(text="fresh", status=DONE)]

            await h.kernel.process_event(_qevent("first", thread="thread-fresh-route"))

            # A newly claimed runner has no active turn, so the kernel skips the
            # guaranteed-409 steer probe and goes straight to start_turn. Neither
            # a steer request nor a finish race is recorded on a fresh claim.
            assert len(h.runner.steer_headers) == 0
            assert h.runner.opened == ["first"]
            route_outcomes = [
                point.attributes["outcome"] for point in _metrics(probe, "curie.thread.route")
            ]
            assert route_outcomes == ["start"]
            lifecycle_events = [name for span in probe.spans for name, _attributes in span.events]
            assert lifecycle_events.count("runner.finish_race") == 0
            assert lifecycle_events.count("runner.turn.started") == 1

    asyncio.run(go())


def test_idle_retained_route_is_not_reported_as_a_finish_race(
    make_harness,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def go() -> None:
        probe = _install(monkeypatch)
        async with make_harness() as h:
            h.runner.default_script = [Final(text="first", status=DONE)]
            await h.kernel.process_event(_qevent("first", thread="thread-existing-route"))

            # Isolate the follow-up. The sandbox route remains live, but its
            # first turn was already observably idle before the rejected steer.
            probe.metrics.clear()
            probe.spans.clear()
            steer_attempts = len(h.runner.steer_headers)
            status_reads = len(h.runner.status_headers)
            h.runner.default_script = [Final(text="second", status=DONE)]

            await h.kernel.process_event(_qevent("second", thread="thread-existing-route"))

            assert len(h.runner.status_headers) == status_reads + 1
            assert len(h.runner.steer_headers) == steer_attempts + 1
            assert h.runner.opened == ["first", "second"]
            route_outcomes = [
                point.attributes["outcome"] for point in _metrics(probe, "curie.thread.route")
            ]
            assert route_outcomes == ["start"]
            lifecycle_events = [name for span in probe.spans for name, _attributes in span.events]
            assert lifecycle_events.count("runner.finish_race") == 0
            assert lifecycle_events.count("runner.turn.started") == 1

    asyncio.run(go())


def test_observed_active_turn_that_ends_before_steer_reports_one_finish_race(
    make_harness,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def go() -> None:
        probe = _install(monkeypatch)
        async with make_harness() as h:
            h.runner.default_script = [Final(text="first", status=DONE)]
            await h.kernel.process_event(_qevent("first", thread="thread-finish-race"))

            probe.metrics.clear()
            probe.spans.clear()
            steer_attempts = len(h.runner.steer_headers)
            status_reads = 0

            async def active_before_steer(_base_url: str, **_kwargs: object) -> dict[str, object]:
                nonlocal status_reads
                status_reads += 1
                return {"turn_active": True}

            monkeypatch.setattr(h.kernel._runner, "status", active_before_steer)
            h.runner.default_script = [Final(text="second", status=DONE)]

            # The liveness observation says active, while the real fake runner
            # is idle by the time /v1/steer arrives and therefore returns 409.
            await h.kernel.process_event(_qevent("second", thread="thread-finish-race"))

            assert status_reads == 1
            assert len(h.runner.steer_headers) == steer_attempts + 1
            assert h.runner.opened == ["first", "second"]
            route_outcomes = [
                point.attributes["outcome"] for point in _metrics(probe, "curie.thread.route")
            ]
            assert route_outcomes == ["finish-race", "start"]
            lifecycle_events = [name for span in probe.spans for name, _attributes in span.events]
            assert lifecycle_events.count("runner.finish_race") == 1
            assert lifecycle_events.count("runner.turn.started") == 1

    asyncio.run(go())


def test_cancellation_is_interrupted_error_not_completed_success(
    make_harness,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def go() -> None:
        probe = _install(monkeypatch)
        async with make_harness() as h:
            entered = asyncio.Event()
            release = asyncio.Event()

            async def cancelled_process(_qevent: QueuedTurn) -> None:
                entered.set()
                await release.wait()

            monkeypatch.setattr(h.kernel, "_process_event", cancelled_process)
            task = asyncio.create_task(h.kernel.process_event(_qevent("cancelled")))
            await entered.wait()
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task

            turn = next(span for span in probe.spans if span.name == "curie.turn.process")
            assert turn.attributes["outcome"] == "interrupted"
            assert turn.status is StatusCode.ERROR
            assert ("turn.processing.interrupted", {"outcome": "interrupted"}) in turn.events
            assert (
                "turn.processing.completed",
                {"outcome": "interrupted"},
            ) in turn.events

    asyncio.run(go())


class _Approvals:
    def __init__(self) -> None:
        self.requests: list[ApprovalRequest] = []

    async def create(self, request: ApprovalRequest, *, budget_s: float = 120) -> CreatedApproval:
        self.requests.append(request)
        return CreatedApproval(id=f"appr-example-{len(self.requests)}", status="pending")


@pytest.mark.usefixtures("fresh_agent_metric_labels")
@pytest.mark.parametrize("agent_name", [None, "acme-bot", "unbound"])
def test_approval_suspend_and_resume_have_bounded_lifecycle_outcomes(
    make_harness,
    monkeypatch: pytest.MonkeyPatch,
    agent_name: str | None,
) -> None:
    async def go() -> None:
        probe = _install(monkeypatch)
        approvals = _Approvals()
        binding = None if agent_name is None else _MetricBinding(agent_name)
        async with make_harness(approvals=approvals, binding=binding) as h:
            h.runner.default_script = [
                TextDelta(text="Requesting sign-off"),
                Final(
                    text="Requesting sign-off",
                    status=AWAITING,
                    approval_summary="Publish the report",
                ),
            ]
            await h.kernel.process_event(
                _qevent("publish", thread="thread-approval", event_id="Ev0EXAMPLEAPPROVAL1")
            )
            assert len(approvals.requests) == 1

            h.runner.default_script = [Final(text="continued", status=DONE)]
            await h.kernel.process_event(
                _qevent(
                    "[approval resolved] approved",
                    thread="thread-approval",
                    event_id="approval-appr-example-1-resolved",
                )
            )

            outcomes = {
                point.attributes["outcome"] for point in _metrics(probe, "curie.approval.lifecycle")
            }
            assert outcomes >= {"requested", "suspended", "resumed"}
            raised = [
                point for point in _metrics(probe, "curie.approval.lifecycle")
                if point.attributes["operation"] == "request"
                and point.attributes["outcome"] == "requested"
            ]
            assert len(raised) == 1
            assert {
                "curie.approval.suspend",
                "curie.approval.resume",
            } <= {span.name for span in probe.spans}
            process_spans = _spans(probe, "curie.turn.process")
            assert process_spans[0].attributes["outcome"] == "awaiting_approval"
            assert process_spans[0].status is StatusCode.ERROR
            assert process_spans[1].attributes["outcome"] == "done"
            assert process_spans[1].status is StatusCode.OK
            for point in _metrics(probe, "curie.approval.lifecycle"):
                expected = "unbound" if agent_name is None else (
                    "other" if agent_name == "unbound" else agent_name
                )
                assert point.attributes["agent"] == expected
                validate_record_metric(point.name, point.value, attributes=point.attributes)
                assert set(point.attributes) <= _BOUNDED_KEYS
                assert "thread-approval" not in point.attributes.values()

    asyncio.run(go())


def test_worker_does_not_fabricate_global_pending_approval_inventory(
    make_harness,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def go() -> None:
        probe = _install(monkeypatch)
        approvals = _Approvals()
        async with make_harness(approvals=approvals) as h:
            for index in (1, 2):
                h.runner.default_script = [
                    Final(
                        text=f"approval {index}",
                        status=AWAITING,
                        approval_summary=f"Approve request {index}",
                    )
                ]
                await h.kernel.process_event(
                    _qevent(
                        f"request {index}",
                        thread=f"thread-pending-{index}",
                        event_id=f"Ev0EXAMPLEPENDING{index}",
                    )
                )

            h.runner.default_script = [Final(text="continued", status=DONE)]
            await h.kernel.process_event(
                _qevent(
                    "[approval resolved] approved",
                    thread="thread-pending-1",
                    event_id="approval-appr-example-1-resolved",
                )
            )

            assert not _metrics(probe, "curie.approval.pending")
            assert not _metrics(probe, "curie.approval.pending.age")
            assert _metrics(probe, "curie.approval.lifecycle"), (
                "the worker still owns lifecycle telemetry; only global DB inventory "
                "is reserved for the API's authoritative pending query"
            )

    asyncio.run(go())


def test_planned_shared_telemetry_api_is_the_runtime_dependency() -> None:
    """Collection-level guard against app-local copies of the shared contract."""

    assert TRACEPARENT_STREAM_FIELD == "traceparent"
    assert callable(inject_trace_context)
    assert callable(extract_trace_context)
    assert callable(operation_span)
    assert callable(record_metric)


def test_stream_timeout_emits_a_timeout_rpc_result_and_a_failed_span(
    make_harness,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """#2011: the runner RPC boundary must produce terminal evidence when the
    streaming budget expires.

    ``start_turn``'s span closes as soon as the response headers arrive, so a
    budget that expires while the NDJSON body is being read currently emits
    nothing here at all: the only ``curie.runner.rpc.result`` point for the turn
    says ``outcome="success"``. The stream boundary must record its own
    ``outcome="timeout"`` point and mark its span ERROR, or a timed-out turn is
    invisible in the RPC telemetry."""

    async def go() -> None:
        probe = _install(monkeypatch)
        async with make_harness() as h:
            hold = asyncio.Event()  # never set: the response hangs after a prefix
            h.runner.hold = hold
            h.runner.default_script = [TextDelta(text="x")]
            handle = await asyncio.to_thread(h.substrate.claim, "thread-stream-timeout")
            client = runner_client_module.RunnerClient(total_timeout_s=0.5)
            try:
                turn = await client.start_turn(
                    handle.base_url, Event(type="message", text="hi", user="U", ts="1")
                )
                with pytest.raises(TimeoutError):
                    async with turn:
                        async for _frame in turn:
                            pass

                results = _metrics(probe, "curie.runner.rpc.result")
                timeouts = [
                    point for point in results if point.attributes.get("outcome") == "timeout"
                ]
                assert timeouts, [point.attributes for point in results]
                attributes = timeouts[-1].attributes
                assert attributes["service.name"] == "curie-worker"
                assert attributes["operation"] == "event"
                assert attributes["role"] == "client"
                assert set(attributes) <= _BOUNDED_KEYS

                failed = [
                    span
                    for span in _spans(probe, "curie.runner.rpc")
                    if span.status is StatusCode.ERROR
                ]
                assert failed, "the stream boundary must mark its span failed"
            finally:
                hold.set()
                await client.close()

    asyncio.run(go())


# --- #2622: the channel event id on request-path spans ------------------------
#
# R3: the probe stores CALLER keys (``stamp_event_id`` returns caller
# spellings, and ``ProbeSpan.set_attribute`` writes ``name`` raw), so every
# assertion below names ``event_id``. The EXPORTED name
# (``curie.channel.event_id``) is pinned exactly once, in
# ``packages/telemetry/tests/test_event_id_scope.py``; a rename must fail there.

_REQUEST_PATH_SPANS = (
    "curie.queue.process",
    "curie.sandbox.claim",
    "curie.runner.rpc",
    "curie.reply.update",
)


def _event_ids(probe: Probe, name: str) -> list[str | None]:
    return [span.attributes.get("event_id") for span in _spans(probe, name)]


def test_every_named_request_path_span_carries_the_delivered_event_id(
    make_harness,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """T4 (AC 1, AC 2): one turn stamps all four named spans with one id."""

    async def go() -> None:
        probe = _install(monkeypatch)
        async with make_harness() as h:
            h.runner.default_script = [Final(text="stamped", status=DONE)]
            consumer = Consumer(
                redis=h.async_redis,
                kernel=h.kernel,
                config=h.config,
                leases=DeliveryLeaseStore(h.async_redis, h.config),
                reminders=refuse_unconfigured_reminder,
            )
            await consumer.ensure_group()
            event = _qevent("stamp me", event_id="Ev0EXAMPLEKNOWN1")

            await _deliver(consumer, h, {"payload": event.model_dump_json()})

            for name in _REQUEST_PATH_SPANS:
                observed = _event_ids(probe, name)
                assert observed, f"{name} was never opened; the turn did not run"
                assert set(observed) == {"Ev0EXAMPLEKNOWN1"}, (
                    f"{name} spans carried {observed!r}, not the delivered event id"
                )
            # The consequence sites (§2 #6-#9) are inside the scope too.
            assert set(_event_ids(probe, "curie.turn.process")) == {"Ev0EXAMPLEKNOWN1"}
            for point in probe.metrics:
                assert set(point.attributes) <= _BOUNDED_KEYS
                assert "Ev0EXAMPLEKNOWN1" not in point.attributes.values()

    asyncio.run(go())


def test_failed_processing_keeps_the_event_id_on_the_span_and_off_the_metrics(
    make_harness,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """T5a (AC 1): the ``queue.processing.failed`` branch is inside the span."""

    async def go() -> None:
        probe = _install(monkeypatch)
        async with make_harness() as h:
            consumer = Consumer(
                redis=h.async_redis,
                kernel=h.kernel,
                config=h.config,
                leases=DeliveryLeaseStore(h.async_redis, h.config),
                reminders=refuse_unconfigured_reminder,
            )
            await consumer.ensure_group()

            async def fail(_turn: QueuedTurn, *, lease: Any) -> None:
                raise RuntimeError("injected processing failure")

            h.kernel.process_event = fail  # type: ignore[method-assign]
            event = _qevent("failing", event_id="Ev0EXAMPLEFAILED1")

            await _deliver(consumer, h, {"payload": event.model_dump_json()})

            process = _spans(probe, "curie.queue.process")
            assert len(process) == 1
            assert process[0].attributes.get("event_id") == "Ev0EXAMPLEFAILED1"
            assert any(name == "queue.processing.failed" for name, _a in process[0].events), (
                "the failure branch did not run; this test proved nothing"
            )
            assert {
                point.attributes["outcome"] for point in _metrics(probe, "curie.queue.settle")
            } == {"pending"}
            for point in probe.metrics:
                assert set(point.attributes) <= _BOUNDED_KEYS
                assert "Ev0EXAMPLEFAILED1" not in point.attributes.values()

    asyncio.run(go())


def test_lease_loss_pending_path_keeps_the_event_id_on_the_span(
    make_harness,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """T5b (AC 1): the pre-ack lease-loss branch shares the same span object."""

    async def go() -> None:
        from curie_worker.delivery_lease import LeaseLostError

        probe = _install(monkeypatch)
        async with make_harness() as h:
            h.runner.default_script = [Final(text="pending", status=DONE)]
            consumer = Consumer(
                redis=h.async_redis,
                kernel=h.kernel,
                config=h.config,
                leases=DeliveryLeaseStore(h.async_redis, h.config),
                reminders=refuse_unconfigured_reminder,
            )
            await consumer.ensure_group()

            class _LostLease:
                def raise_if_lost(self) -> None:
                    raise LeaseLostError("the delivery lease moved to a replacement")

            class _LostLeaseCM:
                def __init__(self, *_args: Any, **_kwargs: Any) -> None:
                    pass

                async def __aenter__(self) -> _LostLease:
                    return _LostLease()

                async def __aexit__(self, *_exc: Any) -> bool:
                    return False

            monkeypatch.setattr(consumer, "_delivery_lease", _LostLeaseCM)
            event = _qevent("lease loss", event_id="Ev0EXAMPLEPENDING1")

            await _deliver(consumer, h, {"payload": event.model_dump_json()})

            process = _spans(probe, "curie.queue.process")
            assert len(process) == 1
            assert process[0].attributes.get("event_id") == "Ev0EXAMPLEPENDING1"
            assert not any(name == "queue.message.acked" for name, _a in process[0].events), (
                "the entry was acked; the lease-loss pending branch did not run"
            )
            assert "pending" in {
                point.attributes["outcome"] for point in _metrics(probe, "curie.queue.settle")
            }
            for point in probe.metrics:
                assert "Ev0EXAMPLEPENDING1" not in point.attributes.values()

    asyncio.run(go())


class _Rendezvous:
    """A barrier shaped like ``FakeRunner.hold`` (it is awaited as ``.wait()``).

    The fake runner parks on it AFTER writing its prefix frame and BEFORE its
    terminal frame -- i.e. mid-turn, inside the event-id scope -- so every turn
    that reaches it is provably still in flight. ``admitted`` is what the test
    asserts on: without that assertion a harness change that serialized the
    deliveries would silently reduce T6 to N sequential turns, which cannot
    distinguish a contextvar from a process global.
    """

    def __init__(self, parties: int, timeout: float = 20.0) -> None:
        self._barrier = asyncio.Barrier(parties)
        self._timeout = timeout
        self.arrived = 0
        self.admitted = 0

    async def wait(self) -> None:
        self.arrived += 1
        try:
            await asyncio.wait_for(self._barrier.wait(), self._timeout)
        except (TimeoutError, asyncio.BrokenBarrierError):
            # Return rather than raise: the turn then completes normally and the
            # test fails on ``admitted``, naming the real problem (no overlap),
            # instead of on a runner error that looks like something else.
            return
        self.admitted += 1


def _root_of(probe: Probe, span: SpanCall) -> SpanCall | None:
    """The ``curie.queue.process`` ancestor of ``span``, by span-id linkage."""

    by_id = {call.span_id: call for call in probe.spans}
    seen: set[int] = set()
    current: SpanCall | None = span
    while current is not None and current.name != "curie.queue.process":
        if current.span_id in seen:
            return None
        seen.add(current.span_id)
        current = by_id.get(current.parent_span_id)
    return current


def test_twelve_overlapping_turns_keep_their_event_ids_on_their_own_subtrees(
    make_harness,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """T6 (AC 5), the centrepiece.

    NOT written with ``_deliver``: that helper gathers all of
    ``consumer._inflight`` before returning, so N concurrent ``_deliver`` calls
    run strictly sequentially and the test would pass against a process-global
    id. Here all N entries are XADDed, read in ONE ``xreadgroup``, dispatched,
    and only then awaited.

    > Why disjointness alone is TAUTOLOGICAL -- do not "simplify" this back.
    > Grouping spans by their own event id and asserting the groups are
    > pairwise disjoint is true by construction of the grouping. It cannot fail
    > even under a process-global id, because the post-hoc
    > ``span.set_attribute`` gives each ``curie.queue.process`` root the correct
    > id regardless of the stamping mechanism, and every other check is
    > satisfied by any labelling at all. MEMBERSHIP is what breaks under a
    > global: with N overlapping turns a turn's nested spans collapse onto the
    > last writer's id. So the primary assertion below joins each child span to
    > its root by span-id linkage and compares the two ids. Coverage and the
    > negative checks are secondary.
    """

    turns = 12

    async def go() -> None:
        probe = _install(monkeypatch)
        async with make_harness(per_sandbox_runners=turns) as h:
            rendezvous = _Rendezvous(turns)
            for runner in (h.runner, *h.runners.values()):
                runner.default_script = [TextDelta(text="working")]
                runner.tail = [Final(text="done", status=DONE)]
                runner.hold = rendezvous

            consumer = Consumer(
                redis=h.async_redis,
                kernel=h.kernel,
                config=h.config,
                leases=DeliveryLeaseStore(h.async_redis, h.config),
                reminders=refuse_unconfigured_reminder,
            )
            await consumer.ensure_group()
            assert consumer._max_concurrency >= turns, (
                "the consumer semaphore must admit every turn at once, or the "
                "deliveries cannot overlap and T6 tests nothing"
            )

            events = [
                _qevent(
                    f"concurrent {index}",
                    thread=f"thread-concurrent-{index}",
                    event_id=f"Ev0EXAMPLECONCURRENT{index:02d}",
                )
                for index in range(turns)
            ]
            delivered_ids = {event.event_id for event in events}
            assert len(delivered_ids) == turns

            for event in events:
                await h.async_redis.xadd(h.config.stream, {"payload": event.model_dump_json()})
            rows = await h.async_redis.xreadgroup(
                h.config.consumer_group,
                h.config.consumer_name,
                {h.config.stream: ">"},
                count=turns,
            )
            entries = rows[0][1]
            assert len(entries) == turns, f"expected {turns} entries, got {len(entries)}"
            for entry_id, fields in entries:
                await consumer._dispatch(entry_id, fields)
            await asyncio.wait_for(asyncio.gather(*list(consumer._inflight)), timeout=120)

            # PRECONDITION, not decoration: all N were parked mid-turn, inside
            # their own scope, at the same instant.
            assert rendezvous.admitted == turns, (
                f"only {rendezvous.admitted} of {turns} turns were simultaneously "
                f"in flight ({rendezvous.arrived} reached the barrier); the "
                "deliveries serialized and this test cannot distinguish a "
                "contextvar from a process-global id"
            )

            roots = _spans(probe, "curie.queue.process")
            assert len(roots) == turns
            by_event_id: dict[str, SpanCall] = {}
            for root in roots:
                event_id = root.attributes.get("event_id")
                assert event_id is not None, "a queue.process root was not stamped"
                assert event_id not in by_event_id, f"two roots claim {event_id!r}"
                by_event_id[event_id] = root
            assert set(by_event_id) == delivered_ids

            # 1. MEMBERSHIP (primary). Every stamped span belongs to the subtree
            #    of the root carrying the same id. This is the assertion that
            #    fails under a process-global.
            stamped = [span for span in probe.spans if span.attributes.get("event_id") is not None]
            assert stamped
            for span in stamped:
                root = _root_of(probe, span)
                assert root is not None, (
                    f"{span.name} carries an event id but descends from no curie.queue.process root"
                )
                assert span.attributes["event_id"] == root.attributes.get("event_id"), (
                    f"{span.name} carries {span.attributes['event_id']!r} but "
                    f"descends from the turn for {root.attributes.get('event_id')!r}"
                )

            # Each id's group holds that turn's OWN four named spans.
            for event_id, root in by_event_id.items():
                group = {
                    span.name
                    for span in stamped
                    if span.attributes["event_id"] == event_id and _root_of(probe, span) is root
                }
                assert set(_REQUEST_PATH_SPANS) <= group, (
                    f"turn {event_id} is missing {set(_REQUEST_PATH_SPANS) - group}"
                )

            # 2. COVERAGE (secondary). Includes the post-hoc-stamped roots.
            assert {span.attributes["event_id"] for span in stamped} == delivered_ids

            # 3. NEGATIVE (secondary).
            for span in probe.spans:
                value = span.attributes.get("event_id")
                assert value is None or value in delivered_ids, (
                    f"{span.name} carries an undelivered event id {value!r}"
                )
            for point in probe.metrics:
                assert delivered_ids.isdisjoint(point.attributes.values())

    asyncio.run(go())


def test_no_event_id_survives_a_turn_or_crosses_into_the_next_one(
    make_harness,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """T8 (E4b, AC 5): the scope is entered by token and always reset."""

    async def go() -> None:
        probe = _install(monkeypatch)
        async with make_harness() as h:
            h.runner.default_script = [Final(text="a", status=DONE)]
            consumer = Consumer(
                redis=h.async_redis,
                kernel=h.kernel,
                config=h.config,
                leases=DeliveryLeaseStore(h.async_redis, h.config),
                reminders=refuse_unconfigured_reminder,
            )
            await consumer.ensure_group()
            first = _qevent("first", thread="thread-leak-a", event_id="Ev0EXAMPLELEAKA1")
            await _deliver(consumer, h, {"payload": first.model_dump_json()})

            # Between turns, on the very task that just ran one.
            with probe.operation_span("curie.queue.process", kind=SpanKind.CONSUMER):
                pass
            between = probe.spans[-1]
            assert "event_id" not in between.attributes, (
                f"a context-free span inherited {between.attributes.get('event_id')!r}; "
                "the scope leaked past the turn"
            )

            probe.spans.clear()
            second = _qevent("second", thread="thread-leak-b", event_id="Ev0EXAMPLELEAKB1")
            await _deliver(consumer, h, {"payload": second.model_dump_json()})

            observed = {
                span.attributes["event_id"] for span in probe.spans if "event_id" in span.attributes
            }
            assert observed == {"Ev0EXAMPLELEAKB1"}, (
                f"the second turn's spans carried {observed!r}; a stale id crossed "
                "from the first turn"
            )

    asyncio.run(go())


def test_thread_reset_drain_spans_are_not_stamped_with_the_turns_event_id(
    make_harness,
    monkeypatch: pytest.MonkeyPatch,
    thread_reset_keys,
) -> None:
    """T9 (R1, AC 3/AC 5): the wrong-correlation pin for the scope placement.

    Keyed on ``curie.sandbox.release`` ONLY. ``release_thread`` always opens it
    (kernel.py:1966) and the turn path does not open it on this route.
    ``curie.thread.lock`` and ``curie.runner.rpc`` are unusable as drain
    identifiers: the turn path opens both names, and AC 2 REQUIRES the rpc one
    stamped, so keying on either would false-fail a correct implementation.
    (``_rpc("interrupt")`` is also not emitted at all unless the reset thread
    already has a live sandbox, which is the second reason.)
    """

    async def go() -> None:
        probe = _install(monkeypatch)
        async with make_harness() as h:
            h.runner.default_script = [Final(text="drained", status=DONE)]
            consumer = Consumer(
                redis=h.async_redis,
                kernel=h.kernel,
                config=h.config,
                leases=DeliveryLeaseStore(h.async_redis, h.config),
                reminders=refuse_unconfigured_reminder,
            )
            await consumer.ensure_group()
            # A DIFFERENT thread than the turn's: the drain tears down thread B
            # while turn A is in flight on the same handler task.
            await h.async_redis.sadd(thread_reset_keys.requests, "thread-reset-victim")
            event = _qevent(
                "turn under a drain",
                thread="thread-drain-turn",
                event_id="Ev0EXAMPLEDRAIN1",
            )
            await _deliver(consumer, h, {"payload": event.model_dump_json()})

            releases = _spans(probe, "curie.sandbox.release")
            # (a) Fail loudly rather than pass vacuously: no release span
            #     means the drain never ran and (b) below proves nothing.
            assert releases, (
                "the thread-reset drain did not run, so this test could not "
                "observe whether its spans were wrongly stamped"
            )
            # (b) The drain describes ANOTHER thread; a Tempo query for this
            #     turn must not return it.
            assert [span.attributes.get("event_id") for span in releases] == [None] * len(
                releases
            ), (
                "a thread-reset teardown span was stamped with the in-flight "
                "turn's event id: the scope opens before the drain"
            )
            # The turn's own spans are stamped, so this is not passing
            # because stamping is broken everywhere.
            for name in _REQUEST_PATH_SPANS:
                assert set(_event_ids(probe, name)) == {"Ev0EXAMPLEDRAIN1"}, (
                    f"{name} lost the event id"
                )

    asyncio.run(go())


def test_claim_latency_log_line_is_unchanged(request: pytest.FixtureRequest) -> None:
    """T7 (AC 6): a no-change pin on the kernel's claim-latency log line.

    The other half of D8 -- an EMPTY ``git diff origin/main`` for ``kernel.py``
    -- belongs to the done-check, not to a unit test that would shell out.
    """

    from pathlib import Path

    kernel_dir = Path(__file__).resolve().parents[2] / "src" / "curie_worker" / "kernel"
    kernel_source = "\n".join(path.read_text() for path in sorted(kernel_dir.glob("*.py")))
    line = 'logger.info("claim latency for %s: %d ms", thread_key, claim_ms)'
    assert kernel_source.count(line) == 1, (
        "AC 6 is a no-change assertion: the claim-latency log line must stay "
        "exactly as it is, and kernel.py must not be edited by this ticket"
    )
