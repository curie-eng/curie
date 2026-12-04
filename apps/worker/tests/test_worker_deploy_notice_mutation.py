"""Mutation-focused unit tests for ``curie_worker.deploy_notice``.

These pin the rendered copy, the notice model's validation contract, the
consumer's wiring of its shared delivery spec, and the handler's branch/ack
behavior, so a small source mutation (flipped operator, changed constant,
altered string or call argument) is caught. Everything here is offline: a fake
broker and a fake sink stand in for Valkey and Slack.
"""

from __future__ import annotations

import asyncio
import json
import logging
import uuid
from contextlib import asynccontextmanager
from typing import Any

import pytest
from channel_protocol import MESSAGE_VERSION
from channel_protocol.reply import PROGRESS_REPLY_WIRE_VERSION
from curie_worker import deploy_notice as deploy_notice_module
from curie_worker.config import WorkerConfig
from curie_worker.deploy_notice import DeployNotice, DeployNoticeConsumer, render_notice
from pydantic import ValidationError

_SHA40 = "a" * 40
_SHA64 = "0123456789abcdef" * 4
_NOTICE_KEY = "b" * 64


class _FakeRedis:
    """Records the only two broker verbs the deploy-notice consumer uses here."""

    def __init__(self) -> None:
        self.acks: list[tuple[Any, ...]] = []
        self.xadds: list[tuple[str, dict[str, str], dict[str, Any]]] = []

    async def xack(self, *args: Any) -> int:
        self.acks.append(args)
        return 1

    async def xadd(self, target: str, payload: dict[str, str], **kwargs: Any) -> str:
        self.xadds.append((target, payload, kwargs))
        return "1-0"


class _FakeSink:
    def __init__(self, *, raises: bool = False) -> None:
        self.calls: list[tuple[Any, Any]] = []
        self._raises = raises

    async def emit(self, event: Any, *, route: Any, **kwargs: Any) -> None:
        self.calls.append((event, route))
        if self._raises:
            raise RuntimeError("transport down")


def _notice(**overrides: Any) -> DeployNotice:
    base: dict[str, Any] = {
        "address": "channel-address",
        "identity": "ops",
        "agent_name": "acme-dev",
        "status": "deployed",
        "sha": _SHA40,
        "environment": "dev",
        "codes": [],
    }
    base.update(overrides)
    return DeployNotice(**base)


def _config(**overrides: Any) -> WorkerConfig:
    values: dict[str, Any] = {
        "read_block_ms": 137,
        "max_delivery": 7,
        "dead_letter_maxlen": 777,
        "read_count": 13,
        "reclaim_min_idle_ms": 600000,
        "consumer_heartbeat_ttl_ms": 60000,
        "consumer_capability_ttl_ms": 700000,
        "dead_consumer_idle_ms": 999,
        "reclaim_interval_s": 2.0,
    }
    values.update(overrides)
    return WorkerConfig(**values)


# --------------------------------------------------------------------------
# render_notice
# --------------------------------------------------------------------------


def test_render_deployed_uses_first_eight_sha_chars_and_environment() -> None:
    text = render_notice(_notice(sha=_SHA64, environment="prod", status="deployed"))
    assert text == f":rocket: acme-dev deployed {_SHA64[:8]} (prod)"


def test_render_promoted_says_promoted() -> None:
    text = render_notice(_notice(status="promoted", environment=None))
    assert text == f":rocket: acme-dev promoted {_SHA40[:8]}"


def test_render_omits_environment_parenthetical_when_none() -> None:
    deployed = render_notice(_notice(status="deployed", environment=None))
    rejected = render_notice(_notice(status="rejected", environment=None, codes=["x"]))
    assert deployed == f":rocket: acme-dev deployed {_SHA40[:8]}"
    assert "(" not in deployed
    assert rejected == (
        f":warning: acme-dev push {_SHA40[:8]} rejected: x\n"
        "Check the GitHub webhook delivery response and API logs."
    )


def test_render_rejected_joins_codes_with_comma_space() -> None:
    text = render_notice(
        _notice(status="rejected", codes=["git.archive_failed", "git.push_failed"])
    )
    head, _, _guidance = text.partition("\n")
    assert head == (
        f":warning: acme-dev push {_SHA40[:8]} rejected: git.archive_failed, git.push_failed (dev)"
    )


def test_render_rejected_without_codes_says_unknown_reason() -> None:
    head = render_notice(_notice(status="rejected", codes=[])).partition("\n")[0]
    assert head == (f":warning: acme-dev push {_SHA40[:8]} rejected: unknown reason (dev)")


def test_render_rejected_archive_failure_guidance_names_the_clone_credential() -> None:
    text = render_notice(_notice(status="rejected", codes=["git.archive_failed"]))
    assert text.partition("\n")[2] == (
        "Check the API's repository clone credential and repository access."
    )


def test_render_rejected_ignores_archive_guidance_for_other_codes() -> None:
    text = render_notice(_notice(status="rejected", codes=["git.push_failed"]))
    assert text.partition("\n")[2] == ("Check the GitHub webhook delivery response and API logs.")


# --------------------------------------------------------------------------
# DeployNotice model
# --------------------------------------------------------------------------


def test_notice_ignores_unknown_fields_during_a_roll() -> None:
    notice = DeployNotice.model_validate(
        {
            "address": "channel-address",
            "identity": "ops",
            "agent_name": "acme-dev",
            "status": "deployed",
            "sha": _SHA40,
            "environment": "dev",
            "codes": [],
            "a_field_from_a_newer_api": "ignored",
        }
    )
    assert notice.agent_name == "acme-dev"
    assert not hasattr(notice, "a_field_from_a_newer_api")


def test_notice_is_strict_about_types() -> None:
    with pytest.raises(ValidationError):
        _notice(codes="not-a-list")  # type: ignore[arg-type]
    with pytest.raises(ValidationError):
        _notice(agent_name=7)  # type: ignore[arg-type]


def test_notice_status_and_environment_are_literal() -> None:
    assert _notice(status="promoted").status == "promoted"
    assert _notice(status="rejected").status == "rejected"
    assert _notice(environment=None).environment is None
    with pytest.raises(ValidationError):
        _notice(status="deploying")
    with pytest.raises(ValidationError):
        _notice(environment="staging")


def test_notice_address_and_identity_bounds() -> None:
    assert _notice(address="x").address == "x"
    assert _notice(identity="i" * 64).identity == "i" * 64

    with pytest.raises(ValidationError):
        _notice(address="")
    with pytest.raises(ValidationError):
        _notice(identity="")
    with pytest.raises(ValidationError):
        _notice(identity="i" * 65)


def test_notice_sha_accepts_40_and_64_hex_only() -> None:
    assert _notice(sha=_SHA40).sha == _SHA40
    assert _notice(sha=_SHA64).sha == _SHA64

    for bad in ("a" * 39, "a" * 41, "A" * 40, "g" * 40):
        with pytest.raises(ValidationError):
            _notice(sha=bad)


def test_notice_key_is_optional_but_must_be_64_lower_hex() -> None:
    assert _notice().notice_key is None
    assert _notice(notice_key=_NOTICE_KEY).notice_key == _NOTICE_KEY

    for bad in ("b" * 63, "b" * 65, "B" * 64, "z" * 64):
        with pytest.raises(ValidationError):
            _notice(notice_key=bad)


def test_notice_validates_from_json_strictly() -> None:
    payload = json.dumps(
        {
            "address": "channel-address",
            "identity": "ops",
            "agent_name": "acme-dev",
            "status": "deployed",
            "sha": _SHA40,
            "environment": "prod",
            "codes": ["x"],
        }
    )
    notice = DeployNotice.model_validate_json(payload)
    assert notice.environment == "prod"
    assert notice.codes == ["x"]


# --------------------------------------------------------------------------
# Consumer construction and shared delivery spec wiring
# --------------------------------------------------------------------------


def test_consumer_names_come_from_config_and_use_deploy_notice_suffixes() -> None:
    config = _config(installation_id="inst-1")
    consumer = DeployNoticeConsumer(redis=_FakeRedis(), sink=_FakeSink(), config=config)

    assert consumer._stream == config.deploy_notice_stream_name()
    assert consumer._stream.endswith(":inst-1")
    assert consumer._group == config.deploy_notice_group_name()
    assert consumer._consumer == f"{config.consumer_name}-deploy-notices"


def test_consumer_explicit_names_override_config() -> None:
    consumer = DeployNoticeConsumer(
        redis=_FakeRedis(),
        sink=_FakeSink(),
        config=_config(),
        stream="other-stream",
        group="other-group",
        consumer="other-consumer",
    )
    assert consumer._stream == "other-stream"
    assert consumer._group == "other-group"
    assert consumer._consumer == "other-consumer"


def test_consumer_delivery_spec_is_built_from_config_and_constants() -> None:
    config = _config()
    consumer = DeployNoticeConsumer(redis=_FakeRedis(), sink=_FakeSink(), config=config)
    spec = consumer._delivery

    assert spec.stream == consumer._stream
    assert spec.group == consumer._group
    assert spec.consumer == consumer._consumer
    assert spec.dead_letter_target == f"{consumer._stream}:dead"
    assert spec.over_cap_reason == "max-delivery-exceeded"
    assert spec.max_delivery == 7
    assert spec.dead_letter_maxlen == 777
    assert spec.reclaim_min_idle_ms == 600000
    assert spec.dead_consumer_idle_ms == 999
    assert spec.heartbeat_ttl_ms == 60000
    assert spec.capability_ttl_ms == 700000
    assert spec.read_count == 13
    assert spec.lease_expired_idle_ms == config.lease_expired_idle_ms_value()
    assert spec.cap_scan_page == 1000
    assert spec.telemetry_source == "worker"
    assert spec.handler == consumer._dispatch
    assert spec.logger is deploy_notice_module.logger
    assert deploy_notice_module.logger.name == "curie_worker.deploy_notice"
    assert spec.dead_letter_log == ("dead-lettered deploy notice %s after %d deliveries (%s) -> %s")
    assert spec.dead_letter_fail_log == ("dead-lettering deploy notice %s failed; left pending")


def test_consumer_wires_a_liveness_store_and_forwards_leases_and_drain() -> None:
    from curie_worker.consumer_liveness import ConsumerLivenessStore

    redis = _FakeRedis()
    leases = object()
    drain = object()
    consumer = DeployNoticeConsumer(
        redis=redis, sink=_FakeSink(), config=_config(), leases=leases, drain=drain
    )

    assert isinstance(consumer._liveness_store, ConsumerLivenessStore)
    assert consumer._leases is leases
    assert consumer._drain is drain


def test_transfer_capacity_is_one_free_slot_and_never_negative() -> None:
    consumer = DeployNoticeConsumer(redis=_FakeRedis(), sink=_FakeSink(), config=_config())

    assert consumer._transfer_capacity() == 1
    consumer._inflight_ids.add("1-0")
    assert consumer._transfer_capacity() == 0
    consumer._inflight_ids.add("2-0")
    assert consumer._transfer_capacity() == 0


def test_generation_inflight_tasks_returns_a_copy_and_reset_clears_it() -> None:
    consumer = DeployNoticeConsumer(redis=_FakeRedis(), sink=_FakeSink(), config=_config())

    async def fake() -> None:
        return None

    async def go() -> None:
        task = asyncio.ensure_future(fake())
        consumer._inflight.add(task)
        snapshot = consumer._generation_inflight_tasks()
        assert snapshot == {task}
        snapshot.clear()
        assert consumer._inflight == {task}
        consumer._reset_generation_resources()
        assert consumer._inflight == set()
        await task

    asyncio.run(go())


# --------------------------------------------------------------------------
# Loops
# --------------------------------------------------------------------------


class _ReadLoopProbe(DeployNoticeConsumer):
    def __init__(self, **kwargs: Any) -> None:
        super().__init__(**kwargs)
        self.specs: list[tuple[Any, Any]] = []

    async def _consume(self, spec: Any, handler: Any) -> None:
        self.specs.append((spec, handler))


def test_read_loop_reads_one_at_a_time_with_configured_block_and_messages() -> None:
    consumer = _ReadLoopProbe(
        redis=_FakeRedis(), sink=_FakeSink(), config=_config(read_block_ms=137)
    )
    asyncio.run(consumer._read_loop())

    assert len(consumer.specs) == 1
    spec, handler = consumer.specs[0]
    assert spec.stream == consumer._stream
    assert spec.group == consumer._group
    assert spec.consumer == consumer._consumer
    assert spec.count == 1
    assert spec.block_ms == 137
    assert spec.backoff_s == 0.5
    assert spec.timeout_msg == "deploy notice read timed out (idle): %s"
    assert spec.connection_msg == "deploy notice read failed transiently: %s"
    assert spec.logger is deploy_notice_module.logger
    assert handler == consumer._dispatch


class _RunProbe(DeployNoticeConsumer):
    def __init__(self, **kwargs: Any) -> None:
        super().__init__(**kwargs)
        self.ensured: list[tuple[str, str, str]] = []
        self.generations: list[dict[str, Any]] = []

    async def _ensure_group(self, stream: str, group: str, *, start_id: str) -> None:
        self.ensured.append((stream, group, start_id))

    async def _run_consumer_generation(self, factories: dict[str, Any], **kwargs: Any) -> None:
        self.generations.append(factories)


def test_run_creates_group_from_zero_and_supervises_three_loops() -> None:
    consumer = _RunProbe(redis=_FakeRedis(), sink=_FakeSink(), config=_config())
    asyncio.run(consumer.run())

    assert consumer.ensured == [(consumer._stream, consumer._group, "0")]
    assert len(consumer.generations) == 1
    factories = consumer.generations[0]
    assert set(factories) == {"read", "maintenance", "prompt-reclaim"}
    assert factories["read"] == consumer._read_loop
    assert factories["maintenance"] == consumer._reclaim_loop
    assert factories["prompt-reclaim"] == consumer._prompt_reclaim_loop


class _ReclaimLoopProbe(DeployNoticeConsumer):
    def __init__(self, **kwargs: Any) -> None:
        super().__init__(**kwargs)
        self.ticks = 0
        self.sleeps: list[float] = []
        self.fail_first = False

    async def _reclaim_once(self) -> int:
        self.ticks += 1
        if self.fail_first and self.ticks == 1:
            raise RuntimeError("tick failed")
        return 0

    async def _sleep_or_stop(self, seconds: float) -> None:
        self.sleeps.append(seconds)
        self.request_stop()


def test_reclaim_loop_ticks_then_sleeps_the_configured_interval() -> None:
    consumer = _ReclaimLoopProbe(
        redis=_FakeRedis(), sink=_FakeSink(), config=_config(reclaim_interval_s=2.0)
    )
    asyncio.run(consumer._reclaim_loop())

    assert consumer.ticks == 1
    assert consumer.sleeps == [2.0]


def test_reclaim_loop_survives_a_failing_tick(caplog: pytest.LogCaptureFixture) -> None:
    consumer = _ReclaimLoopProbe(
        redis=_FakeRedis(), sink=_FakeSink(), config=_config(reclaim_interval_s=2.0)
    )
    consumer.fail_first = True

    with caplog.at_level(logging.ERROR, logger="curie_worker.deploy_notice"):
        asyncio.run(consumer._reclaim_loop())

    assert consumer.ticks == 1
    assert consumer.sleeps == [2.0]
    assert "deploy notice reclaim tick failed" in caplog.text


# --------------------------------------------------------------------------
# Dispatch
# --------------------------------------------------------------------------


class _DispatchProbe(DeployNoticeConsumer):
    def __init__(self, **kwargs: Any) -> None:
        super().__init__(**kwargs)
        self.handled: list[tuple[str, dict[str, str]]] = []

    async def _handle(self, entry_id: str, fields: dict[str, str]) -> None:
        self.handled.append((entry_id, fields))


def test_dispatch_skips_an_entry_already_in_flight() -> None:
    consumer = _DispatchProbe(redis=_FakeRedis(), sink=_FakeSink(), config=_config())
    consumer._inflight_ids.add("1-0")

    asyncio.run(consumer._dispatch("1-0", {"payload": "{}"}))

    assert consumer.handled == []
    assert consumer._inflight_ids == {"1-0"}


def test_dispatch_handles_and_clears_the_entry() -> None:
    consumer = _DispatchProbe(redis=_FakeRedis(), sink=_FakeSink(), config=_config())

    asyncio.run(consumer._dispatch("1-0", {"payload": "{}"}))

    assert consumer.handled == [("1-0", {"payload": "{}"})]
    # Dispatch registers the id; the real ``_handle`` clears it in its finally
    # (asserted by the handle tests below). This doubles as the in-flight guard.
    assert consumer._inflight_ids == {"1-0"}


# --------------------------------------------------------------------------
# _handle
# --------------------------------------------------------------------------


class _NoLeaseProbe(DeployNoticeConsumer):
    @asynccontextmanager
    async def _delivery_lease(self, entry_id: str, fields: dict[str, str]):
        yield None


def test_handle_returns_without_delivery_when_the_lease_is_refused() -> None:
    redis = _FakeRedis()
    sink = _FakeSink()
    consumer = _NoLeaseProbe(redis=redis, sink=sink, config=_config())

    asyncio.run(consumer._handle("1-0", {"payload": "not-json"}))

    assert sink.calls == []
    assert redis.acks == []
    assert redis.xadds == []


def test_handle_dead_letters_an_unparseable_notice_then_acks() -> None:
    redis = _FakeRedis()
    sink = _FakeSink()
    consumer = DeployNoticeConsumer(redis=redis, sink=sink, config=_config())

    asyncio.run(consumer._handle("1-0", {"payload": "not-json"}))

    assert sink.calls == []
    assert len(redis.xadds) == 1
    target, payload, kwargs = redis.xadds[0]
    assert target == f"{consumer._stream}:dead"
    assert payload["payload"] == "not-json"
    assert payload["dl_original_id"] == "1-0"
    assert payload["dl_delivery_count"] == "1"
    assert payload["dl_reason"] == "unparseable"
    assert kwargs == {"maxlen": 777, "approximate": True}
    assert redis.acks == [(consumer._stream, consumer._group, "1-0")]


def test_handle_dead_letters_a_schema_invalid_notice_as_unparseable() -> None:
    redis = _FakeRedis()
    consumer = DeployNoticeConsumer(redis=redis, sink=_FakeSink(), config=_config())
    payload = json.dumps(
        {
            "address": "channel-address",
            "identity": "ops",
            "agent_name": "acme-dev",
            "status": "deployed",
            "sha": "not-a-sha",
            "environment": "dev",
            "codes": [],
        }
    )

    asyncio.run(consumer._handle("2-0", {"payload": payload}))

    assert redis.xadds[0][1]["dl_reason"] == "unparseable"
    assert redis.acks == [(consumer._stream, consumer._group, "2-0")]


def test_handle_emits_the_rendered_notice_on_the_bound_identity_then_acks() -> None:
    redis = _FakeRedis()
    sink = _FakeSink()
    consumer = DeployNoticeConsumer(redis=redis, sink=sink, config=_config())
    notice = {
        "address": "channel-address",
        "identity": "ops",
        "agent_name": "acme-dev",
        "status": "promoted",
        "sha": _SHA40,
        "environment": "prod",
        "codes": [],
        "notice_key": _NOTICE_KEY,
    }

    asyncio.run(consumer._handle("1-0", {"payload": json.dumps(notice)}))

    assert len(sink.calls) == 1
    event, route = sink.calls[0]
    assert event.version == PROGRESS_REPLY_WIRE_VERSION
    assert event.event == "reply.post"
    assert event.requested_by == "git-flow"
    assert event.target.kind == "slack"
    assert event.target.address == "channel-address"
    assert event.target.conversation_id is None
    assert event.target.reply_ref is None
    assert event.message.version == MESSAGE_VERSION
    assert event.message.text == f":rocket: acme-dev promoted {_SHA40[:8]} (prod)"
    assert event.delivery_id == str(
        uuid.uuid5(uuid.NAMESPACE_URL, f"curie:deploy-notice:{_NOTICE_KEY}")
    )
    assert route.adapter == "ops"
    assert route.endpoint is None
    assert redis.acks == [(consumer._stream, consumer._group, "1-0")]
    assert "1-0" not in consumer._inflight_ids


def test_handle_keys_delivery_id_on_stream_and_entry_without_notice_key() -> None:
    sink = _FakeSink()
    consumer = DeployNoticeConsumer(redis=_FakeRedis(), sink=sink, config=_config())
    notice = {
        "address": "channel-address",
        "identity": "ops",
        "agent_name": "acme-dev",
        "status": "deployed",
        "sha": _SHA40,
        "environment": "dev",
        "codes": [],
    }

    asyncio.run(consumer._handle("7-0", {"payload": json.dumps(notice)}))
    asyncio.run(consumer._handle("8-0", {"payload": json.dumps(notice)}))

    expected = [
        str(
            uuid.uuid5(
                uuid.NAMESPACE_URL,
                f"curie:deploy-notice:{consumer._stream}:{entry}",
            )
        )
        for entry in ("7-0", "8-0")
    ]
    assert [call[0].delivery_id for call in sink.calls] == expected


def test_handle_leaves_the_entry_pending_when_emit_fails(
    caplog: pytest.LogCaptureFixture,
) -> None:
    redis = _FakeRedis()
    sink = _FakeSink(raises=True)
    consumer = DeployNoticeConsumer(redis=redis, sink=sink, config=_config())
    notice = {
        "address": "channel-address",
        "identity": "ops",
        "agent_name": "acme-dev",
        "status": "deployed",
        "sha": _SHA40,
        "environment": "dev",
        "codes": [],
    }
    consumer._inflight_ids.add("1-0")

    with caplog.at_level(logging.ERROR, logger="curie_worker.deploy_notice"):
        asyncio.run(consumer._handle("1-0", {"payload": json.dumps(notice)}))

    assert redis.acks == []
    assert redis.xadds == []
    assert "1-0" not in consumer._inflight_ids
    assert "deploy notice 1-0 could not be delivered; left pending" in caplog.text


def test_handle_logs_malformed_notices_with_their_entry_id(
    caplog: pytest.LogCaptureFixture,
) -> None:
    consumer = DeployNoticeConsumer(redis=_FakeRedis(), sink=_FakeSink(), config=_config())

    with caplog.at_level(logging.ERROR, logger="curie_worker.deploy_notice"):
        asyncio.run(consumer._handle("9-0", {"payload": "}{"}))

    assert "malformed deploy notice 9-0; dead-lettering" in caplog.text
