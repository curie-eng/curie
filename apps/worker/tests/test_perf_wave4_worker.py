"""Unit tests for Wave 4B worker hot-path batching and pipelining optimizations."""

from __future__ import annotations

import asyncio
import logging
import ssl
import uuid
from datetime import UTC, datetime, timedelta
from typing import Any, cast

import pytest
from curie_worker.config import WorkerConfig
from curie_worker.delivery_lease import DeliveryLeaseStore
from curie_worker.sandbox.static import StaticPoolSandboxClient, StaticShellSlot
from curie_worker.stream_consumer import DeliverySpec, StreamConsumer
from curie_worker.threadlock import _RELEASE_LUA, _RENEW_LUA, LockLeaseLost, ThreadLock

from .sandbox.conftest import _FakeBundleStore, _RecordingDocker

# ---------------------------------------------------------------------------
# Target 1: ThreadLock.hold single-RTT atomic release
# ---------------------------------------------------------------------------


class _FakeAsyncLockRedis:
    """Minimal in-memory async Redis stub executing ThreadLock Lua semantics."""

    def __init__(self) -> None:
        self.kv: dict[str, str] = {}
        self.eval_calls: list[tuple[str, int, tuple[Any, ...]]] = []
        self.fail_next_eval: Exception | None = None

    async def set(self, key: str, value: str, *, nx: bool = False, px: int | None = None) -> bool:
        del px
        if nx and key in self.kv:
            return False
        self.kv[key] = value
        return True

    async def get(self, key: str) -> str | None:
        return self.kv.get(key)

    async def eval(self, script: str, numkeys: int, *keys_and_args: Any) -> int:
        self.eval_calls.append((script, numkeys, keys_and_args))
        if self.fail_next_eval is not None:
            exc = self.fail_next_eval
            self.fail_next_eval = None
            raise exc
        key = str(keys_and_args[0])
        token = str(keys_and_args[1])
        if script == _RELEASE_LUA:
            if self.kv.get(key) == token:
                del self.kv[key]
                return 1
            return 0
        if script == _RENEW_LUA:
            return 1 if self.kv.get(key) == token else 0
        raise AssertionError(f"unexpected Lua script: {script!r}")


def _make_lock(redis_client: _FakeAsyncLockRedis) -> ThreadLock:
    return ThreadLock(
        cast("Any", redis_client),
        ttl_ms=60_000,
        acquire_timeout_s=1.0,
        poll_interval_s=0.01,
    )


def test_threadlock_hold_exits_in_single_eval_rtt() -> None:
    async def go() -> None:
        fake = _FakeAsyncLockRedis()
        lock = _make_lock(fake)
        async with lock.hold("lock:t1") as lease:
            assert fake.kv["lock:t1"] == lease.token
            assert lease.token in lock._held_tokens
        assert "lock:t1" not in fake.kv
        assert lease.lost is False
        assert lock._held_tokens == set()
        assert len(fake.eval_calls) == 1
        assert fake.eval_calls[0][0] == _RELEASE_LUA

    asyncio.run(go())


def test_threadlock_hold_lost_lock_raises_in_single_eval_rtt() -> None:
    async def go() -> None:
        fake = _FakeAsyncLockRedis()
        lock = _make_lock(fake)
        captured_lease = None
        with pytest.raises(LockLeaseLost, match="lock:t2"):
            async with lock.hold("lock:t2") as lease:
                captured_lease = lease
                fake.kv["lock:t2"] = "successor-token"
        assert captured_lease is not None
        assert captured_lease.lost is True
        assert fake.kv["lock:t2"] == "successor-token"
        assert lock._held_tokens == set()
        assert len(fake.eval_calls) == 1
        assert fake.eval_calls[0][0] == _RELEASE_LUA

    asyncio.run(go())


def test_threadlock_hold_eval_error_raises_lock_lease_lost_and_clears_held_token() -> None:
    async def go() -> None:
        fake = _FakeAsyncLockRedis()
        lock = _make_lock(fake)
        boom = ConnectionError("valkey unreachable")
        captured_lease = None
        with pytest.raises(LockLeaseLost) as exc_info:
            async with lock.hold("lock:t3") as lease:
                captured_lease = lease
                fake.fail_next_eval = boom
        assert exc_info.value.__cause__ is boom
        assert captured_lease is not None
        assert captured_lease.lost is True
        assert lock._held_tokens == set()
        assert len(fake.eval_calls) == 1

    asyncio.run(go())


def test_threadlock_hold_already_lost_still_releases_and_raises() -> None:
    async def go() -> None:
        fake = _FakeAsyncLockRedis()
        lock = _make_lock(fake)
        with pytest.raises(LockLeaseLost, match="lock:t4"):
            async with lock.hold("lock:t4") as lease:
                # Simulates background renewer marking lost on a transient error
                # while Valkey still holds our token.
                lease.mark_lost()
        assert "lock:t4" not in fake.kv
        assert lock._held_tokens == set()
        assert len(fake.eval_calls) == 1
        assert fake.eval_calls[0][0] == _RELEASE_LUA

    asyncio.run(go())


def test_threadlock_hold_body_exception_releases_without_raising_lease_lost() -> None:
    async def go() -> None:
        fake = _FakeAsyncLockRedis()
        lock = _make_lock(fake)
        with pytest.raises(RuntimeError, match="body boom"):
            async with lock.hold("lock:t5"):
                fake.kv["lock:t5"] = "successor-token"
                raise RuntimeError("body boom")
        assert fake.kv["lock:t5"] == "successor-token"
        assert lock._held_tokens == set()
        assert len(fake.eval_calls) == 1
        assert fake.eval_calls[0][0] == _RELEASE_LUA

    asyncio.run(go())


def test_threadlock_lease_ensure_owned_remains_intact_mid_turn() -> None:
    async def go() -> None:
        fake = _FakeAsyncLockRedis()
        lock = _make_lock(fake)
        async with lock.hold("lock:t6") as lease:
            await lease.ensure_owned()
            assert len(fake.eval_calls) == 1
            assert fake.eval_calls[0][0] == _RENEW_LUA
            fake.kv["lock:t6"] = "other-worker"
            with pytest.raises(LockLeaseLost, match="lock:t6"):
                await lease.ensure_owned()
            assert lease.lost is True
            # Swallow inside body to verify exit still raises LockLeaseLost.
            break_free = True
            assert break_free
        # Unreachable because exit raises LockLeaseLost when lease.lost is True.

    with pytest.raises(LockLeaseLost, match="lock:t6"):
        asyncio.run(go())


# ---------------------------------------------------------------------------
# Target 2: StreamConsumer pipelined pending-page Valkey checks
# ---------------------------------------------------------------------------


class _FakeAsyncPipeline:
    def __init__(self, client: _FakeAsyncLeaseRedis) -> None:
        self._client = client
        self._keys: list[str] = []

    async def __aenter__(self) -> _FakeAsyncPipeline:
        return self

    async def __aexit__(self, *args: object) -> None:
        return None

    def exists(self, key: str) -> _FakeAsyncPipeline:
        self._keys.append(key)
        return self

    async def execute(self) -> list[int]:
        self._client.pipeline_executions += 1
        self._client.pipelined_exists_batches.append(list(self._keys))
        if self._client.pipeline_error is not None:
            raise self._client.pipeline_error
        return [1 if key in self._client.existing_keys else 0 for key in self._keys]


class _FakeAsyncLeaseRedis:
    """Async Redis stub for DeliveryLeaseStore with pipeline instrumentation."""

    def __init__(self, existing_keys: set[str] | None = None) -> None:
        self.existing_keys: set[str] = set(existing_keys or ())
        self.exists_calls: list[str] = []
        self.delete_calls: list[tuple[str, ...]] = []
        self.pipeline_executions = 0
        self.pipelined_exists_batches: list[list[str]] = []
        self.pipeline_error: Exception | None = None

    async def exists(self, key: str) -> int:
        self.exists_calls.append(key)
        return 1 if key in self.existing_keys else 0

    async def delete(self, *keys: str) -> int:
        self.delete_calls.append(keys)
        removed = 0
        for key in keys:
            if key in self.existing_keys:
                self.existing_keys.remove(key)
                removed += 1
        return removed

    def pipeline(self, *, transaction: bool = False) -> _FakeAsyncPipeline:
        assert transaction is False
        return _FakeAsyncPipeline(self)


class _NoPipelineAsyncLeaseRedis:
    """Async Redis stub intentionally lacking ``pipeline()`` to verify fallback."""

    def __init__(self, existing_keys: set[str] | None = None) -> None:
        self.existing_keys: set[str] = set(existing_keys or ())
        self.exists_calls: list[str] = []

    async def exists(self, key: str) -> int:
        self.exists_calls.append(key)
        return 1 if key in self.existing_keys else 0

    async def delete(self, *keys: str) -> int:
        for key in keys:
            self.existing_keys.discard(key)
        return len(keys)


class _FakeStreamBroker:
    """Minimal StreamBroker stub driving pending-page scans and XCLAIM/dead-letter."""

    def __init__(
        self,
        pending_rows: list[dict[str, Any]],
        payloads: dict[str, dict[str, str]],
    ) -> None:
        self._pending_rows = pending_rows
        self._payloads = payloads
        self.xadd_calls: list[tuple[str, dict[str, str]]] = []
        self.xack_calls: list[tuple[str, str, tuple[str, ...]]] = []
        self.xclaim_calls: list[tuple[int, list[str]]] = []

    async def xpending_range(
        self,
        name: str,
        groupname: str,
        min: str,
        max: str,
        count: int,
        consumername: str | None = None,
        idle: int | None = None,
    ) -> list[dict[str, Any]]:
        del name, groupname, max, count, consumername, idle
        if min == "-":
            return list(self._pending_rows)
        return []

    async def xrange(
        self,
        name: str,
        min: str = "-",
        max: str = "+",
        count: int | None = None,
    ) -> list[tuple[str, dict[str, str]]]:
        del name, max, count
        if min in self._payloads:
            return [(min, dict(self._payloads[min]))]
        return []

    async def xadd(
        self,
        name: str,
        fields: dict[str, str],
        *,
        maxlen: int | None = None,
        approximate: bool = True,
    ) -> str:
        del maxlen, approximate
        self.xadd_calls.append((name, dict(fields)))
        return f"dl-{len(self.xadd_calls)}"

    async def xack(self, name: str, groupname: str, *ids: str) -> int:
        self.xack_calls.append((name, groupname, ids))
        return len(ids)

    async def xclaim(
        self,
        name: str,
        groupname: str,
        consumername: str,
        min_idle_time: int,
        message_ids: list[str],
    ) -> list[tuple[str, dict[str, str]]]:
        del name, groupname, consumername
        self.xclaim_calls.append((min_idle_time, list(message_ids)))
        return [(eid, dict(self._payloads[eid])) for eid in message_ids if eid in self._payloads]


def _make_stream_consumer(
    broker: _FakeStreamBroker,
    lease_redis: Any,
    *,
    max_delivery: int = 3,
    cap_scan_page: int = 50,
) -> tuple[StreamConsumer, WorkerConfig]:
    config = WorkerConfig(
        stream="curie:runs",
        consumer_group="curie-workers",
        consumer_name="worker-a",
        max_delivery=max_delivery,
    )
    leases = DeliveryLeaseStore(cast("Any", lease_redis), config)

    async def _noop_handler(entry_id: str, fields: dict[str, str]) -> None:
        del entry_id, fields

    spec = DeliverySpec(
        stream=config.stream,
        group=config.consumer_group,
        consumer=config.consumer_name,
        dead_letter_target=f"{config.stream}:dead",
        over_cap_reason="max-delivery-exceeded",
        max_delivery=max_delivery,
        dead_letter_maxlen=1000,
        reclaim_min_idle_ms=60_000,
        dead_consumer_idle_ms=60_000,
        heartbeat_ttl_ms=15_000,
        capability_ttl_ms=60_000,
        read_count=10,
        cap_scan_page=cap_scan_page,
        telemetry_source="worker",
        handler=_noop_handler,
        logger=logging.getLogger("test.perf_wave4.stream_consumer"),
        dead_letter_log="dead-lettered %s (deliveries=%d, reason=%s, target=%s)",
        dead_letter_fail_log="dead-letter failed %s",
        lease_expired_idle_ms=45_000,
    )
    return StreamConsumer(cast("Any", broker), spec, leases=leases), config


def test_dead_letter_over_cap_pipelines_lease_checks_in_one_rtt() -> None:
    async def go() -> None:
        pending = [
            {
                "message_id": "1-0",
                "consumer": "worker-a",
                "times_delivered": 5,
                "time_since_delivered": 90_000,
            },
            {
                "message_id": "2-0",
                "consumer": "peer-b",
                "times_delivered": 1,
                "time_since_delivered": 90_000,
            },
            {
                "message_id": "3-0",
                "consumer": "peer-b",
                "times_delivered": 4,
                "time_since_delivered": 90_000,
            },
            {
                "message_id": "4-0",
                "consumer": "peer-b",
                "times_delivered": 3,
                "time_since_delivered": 90_000,
            },
            {
                "message_id": "5-0",
                "consumer": "peer-b",
                "times_delivered": 6,
                "time_since_delivered": 90_000,
            },
        ]
        payloads = {str(row["message_id"]): {"event": str(row["message_id"])} for row in pending}
        broker = _FakeStreamBroker(pending, payloads)
        lease_redis = _FakeAsyncLeaseRedis()
        consumer, config = _make_stream_consumer(broker, lease_redis, max_delivery=3)
        # 1-0 is in-flight locally; 3-0 has a live peer lease.
        consumer._inflight_ids.add("1-0")
        lease_redis.existing_keys.add(
            config.delivery_lease_key(config.stream, config.consumer_group, "3-0")
        )

        over_cap = await consumer._dead_letter_over_cap()

        assert over_cap == {"4-0", "5-0"}
        assert lease_redis.pipeline_executions == 1
        # Only over-cap, non-inflight entries (3-0, 4-0, 5-0) are checked in the batch.
        assert lease_redis.pipelined_exists_batches == [
            [
                config.delivery_lease_key(config.stream, config.consumer_group, "3-0"),
                config.delivery_lease_key(config.stream, config.consumer_group, "4-0"),
                config.delivery_lease_key(config.stream, config.consumer_group, "5-0"),
            ]
        ]
        # Direct EXISTS calls are only the fresh _dead_letter_refusal fence for 4-0 and 5-0.
        assert lease_redis.exists_calls == [
            config.delivery_lease_key(config.stream, config.consumer_group, "4-0"),
            config.delivery_lease_key(config.stream, config.consumer_group, "5-0"),
        ]
        assert [fields["dl_original_id"] for _target, fields in broker.xadd_calls] == ["4-0", "5-0"]

    asyncio.run(go())


def test_dead_letter_over_cap_pipeline_error_fails_closed_as_owned(
    caplog: pytest.LogCaptureFixture,
) -> None:
    async def go() -> None:
        pending = [
            {
                "message_id": "1-0",
                "consumer": "peer-b",
                "times_delivered": 4,
                "time_since_delivered": 90_000,
            },
            {
                "message_id": "2-0",
                "consumer": "peer-b",
                "times_delivered": 4,
                "time_since_delivered": 90_000,
            },
        ]
        payloads = {str(row["message_id"]): {"event": str(row["message_id"])} for row in pending}
        broker = _FakeStreamBroker(pending, payloads)
        lease_redis = _FakeAsyncLeaseRedis()
        lease_redis.pipeline_error = ConnectionError("valkey down")
        consumer, _config = _make_stream_consumer(broker, lease_redis, max_delivery=3)

        with caplog.at_level(logging.WARNING, logger="test.perf_wave4.stream_consumer"):
            over_cap = await consumer._dead_letter_over_cap()

        assert over_cap == set()
        assert broker.xadd_calls == []
        assert broker.xack_calls == []
        assert any("treating them as OWNED" in msg for msg in caplog.messages)

    asyncio.run(go())


def test_claim_pending_page_pipelines_lease_and_state_checks_in_one_rtt() -> None:
    async def go() -> None:
        rows = [
            {
                "message_id": "1-0",
                "consumer": "peer-b",
                "times_delivered": 1,
                "time_since_delivered": 50_000,
            },
            {
                "message_id": "2-0",
                "consumer": "peer-b",
                "times_delivered": 1,
                "time_since_delivered": 50_000,
            },
            {
                "message_id": "3-0",
                "consumer": "peer-b",
                "times_delivered": 1,
                "time_since_delivered": 50_000,
            },
            {
                "message_id": "4-0",
                "consumer": "peer-b",
                "times_delivered": 3,
                "time_since_delivered": 50_000,
            },
        ]
        payloads = {str(row["message_id"]): {"event": str(row["message_id"])} for row in rows}
        broker = _FakeStreamBroker(rows, payloads)
        lease_redis = _FakeAsyncLeaseRedis()
        consumer, config = _make_stream_consumer(broker, lease_redis, max_delivery=3)
        # 1-0: live lease + state -> skip
        # 2-0: no lease + no state (legacy) -> skip
        # 3-0: expired lease + state + under cap -> XCLAIM
        # 4-0: expired lease + state + at cap -> dead-letter
        lease_redis.existing_keys.update(
            {
                config.delivery_lease_key(config.stream, config.consumer_group, "1-0"),
                config.delivery_state_key(config.stream, config.consumer_group, "1-0"),
                config.delivery_state_key(config.stream, config.consumer_group, "3-0"),
                config.delivery_state_key(config.stream, config.consumer_group, "4-0"),
            }
        )

        over_cap: set[str] = set()
        selected = await consumer._claim_pending_page(
            rows,
            over_cap,
            min_idle_ms=45_000,
            require_delivery_state=True,
        )

        assert [entry_id for entry_id, _fields in selected] == ["3-0"]
        assert over_cap == {"4-0"}
        assert broker.xclaim_calls == [(45_000, ["3-0"])]
        assert [fields["dl_original_id"] for _target, fields in broker.xadd_calls] == ["4-0"]
        # All 4 rows' (lease_key, state_key) checks ran in ONE pipeline execution.
        assert lease_redis.pipeline_executions == 1
        assert len(lease_redis.pipelined_exists_batches[0]) == 8
        # Direct EXISTS calls are only the post-XCLAIM check for 3-0 and dead-letter fence for 4-0.
        assert lease_redis.exists_calls == [
            config.delivery_lease_key(config.stream, config.consumer_group, "3-0"),
            config.delivery_lease_key(config.stream, config.consumer_group, "4-0"),
        ]

    asyncio.run(go())


def test_claim_pending_page_pipeline_error_fails_closed(
    caplog: pytest.LogCaptureFixture,
) -> None:
    async def go() -> None:
        rows = [
            {
                "message_id": "1-0",
                "consumer": "peer-b",
                "times_delivered": 1,
                "time_since_delivered": 50_000,
            },
            {
                "message_id": "2-0",
                "consumer": "peer-b",
                "times_delivered": 4,
                "time_since_delivered": 50_000,
            },
        ]
        payloads = {str(row["message_id"]): {"event": str(row["message_id"])} for row in rows}
        broker = _FakeStreamBroker(rows, payloads)
        lease_redis = _FakeAsyncLeaseRedis()
        lease_redis.pipeline_error = ConnectionError("valkey down")
        consumer, _config = _make_stream_consumer(broker, lease_redis, max_delivery=3)

        with caplog.at_level(logging.WARNING, logger="test.perf_wave4.stream_consumer"):
            selected = await consumer._claim_pending_page(
                rows,
                set(),
                min_idle_ms=45_000,
                require_delivery_state=True,
            )

        assert selected == []
        assert broker.xclaim_calls == []
        assert broker.xadd_calls == []
        assert any("failing closed" in msg for msg in caplog.messages)

    asyncio.run(go())


def test_stream_consumer_falls_back_when_redis_client_has_no_pipeline() -> None:
    async def go() -> None:
        rows = [
            {
                "message_id": "1-0",
                "consumer": "peer-b",
                "times_delivered": 1,
                "time_since_delivered": 50_000,
            },
            {
                "message_id": "2-0",
                "consumer": "peer-b",
                "times_delivered": 3,
                "time_since_delivered": 50_000,
            },
        ]
        payloads = {str(row["message_id"]): {"event": str(row["message_id"])} for row in rows}
        broker = _FakeStreamBroker(rows, payloads)
        lease_redis = _NoPipelineAsyncLeaseRedis()
        consumer, config = _make_stream_consumer(broker, lease_redis, max_delivery=3)
        lease_redis.existing_keys.update(
            {
                config.delivery_state_key(config.stream, config.consumer_group, "1-0"),
                config.delivery_state_key(config.stream, config.consumer_group, "2-0"),
            }
        )

        over_cap: set[str] = set()
        selected = await consumer._claim_pending_page(
            rows,
            over_cap,
            min_idle_ms=45_000,
            require_delivery_state=True,
        )

        assert [entry_id for entry_id, _fields in selected] == ["1-0"]
        assert over_cap == {"2-0"}
        assert len(lease_redis.exists_calls) >= 4

    asyncio.run(go())


# ---------------------------------------------------------------------------
# Target 3: Batched docker inspect / docker volume inspect
# ---------------------------------------------------------------------------


def _add_runner_container(client: _RecordingDocker, name: str, *, stack: str) -> None:
    attempt = uuid.uuid4().hex
    client._docker(
        [
            "create",
            "--name",
            name,
            "--label",
            "curietech.ai/managed-by=curie-sandbox-substrate",
            "--label",
            f"curietech.ai/stack={stack}",
            "--label",
            f"curietech.ai/claim={name}",
            "--label",
            "curietech.ai/component=claim-runner",
            "--label",
            f"curietech.ai/claim-attempt={attempt}",
            "curie-runner",
        ],
        request_timeout_seconds=1.0,
    )


def test_docker_list_claims_batches_container_inspect() -> None:
    client = _RecordingDocker(
        image="curie-runner", network="batch-stack", bundle_store=_FakeBundleStore()
    )
    for cname in ("claim-1", "claim-2", "claim-3"):
        _add_runner_container(client, cname, stack="batch-stack")
        # Mark running so _attempt_is_seeding is skipped cleanly and inspect counts stay crisp.
        client.container_status[cname] = "running"

    client.calls.clear()
    views = client.list_claims(label_selector="curietech.ai/managed-by=curie-sandbox-substrate")

    assert [view.name for view in views] == ["claim-1", "claim-2", "claim-3"]
    status_inspects = [
        call
        for call in client.calls
        if call[0] == "inspect" and "{{.State.Status}}" in " ".join(call)
    ]
    assert len(status_inspects) == 1
    assert status_inspects[0][-3:] == ["claim-1", "claim-2", "claim-3"]


def test_docker_list_claims_falls_back_when_container_vanishes_mid_batch() -> None:
    class _VanishingDocker(_RecordingDocker):
        def __init__(self, **kwargs: object) -> None:
            super().__init__(**kwargs)
            self._vanished = False

        def _docker(
            self,
            args: list[str],
            *,
            request_timeout_seconds: float,
            check: bool = True,
        ) -> str:
            if (
                not self._vanished
                and args[0] == "inspect"
                and "{{.State.Status}}" in " ".join(args)
                and len(args) > 4
            ):
                self._vanished = True
                # Simulate claim-2 disappearing between `docker ps` and `docker inspect`.
                self.containers.pop("claim-2", None)
            return super()._docker(
                args, request_timeout_seconds=request_timeout_seconds, check=check
            )

    client = _VanishingDocker(
        image="curie-runner", network="vanish-stack", bundle_store=_FakeBundleStore()
    )
    for cname in ("claim-1", "claim-2", "claim-3"):
        _add_runner_container(client, cname, stack="vanish-stack")
        client.container_status[cname] = "running"

    client.calls.clear()
    views = client.list_claims(label_selector="curietech.ai/managed-by=curie-sandbox-substrate")

    assert [view.name for view in views] == ["claim-1", "claim-3"]
    status_inspects = [
        call
        for call in client.calls
        if call[0] == "inspect" and "{{.State.Status}}" in " ".join(call)
    ]
    # 1 failed batch + 3 single-name fallback calls.
    assert len(status_inspects) == 4
    assert status_inspects[0][-3:] == ["claim-1", "claim-2", "claim-3"]


def test_docker_reap_claim_templates_batches_volume_inspect_and_handles_vanished_volume() -> None:
    cutoff = datetime(2026, 10, 1, 12, tzinfo=UTC)
    old = (cutoff - timedelta(hours=1)).isoformat()
    recent = (cutoff + timedelta(hours=1)).isoformat()

    def populate(client: _RecordingDocker) -> None:
        for volume, claim, created in (
            ("vol-kept", "claim-kept", old),
            ("vol-recent", "claim-recent", recent),
            ("vol-orphan", "claim-orphan", old),
        ):
            labels = {
                "curietech.ai/managed-by": "curie-sandbox-substrate",
                "curietech.ai/stack": "vol-stack",
                "curietech.ai/claim": claim,
                "curietech.ai/component": "claim-bundle",
                "curietech.ai/claim-attempt": uuid.uuid4().hex,
            }
            label_args = [
                arg for key, value in labels.items() for arg in ("--label", f"{key}={value}")
            ]
            client._docker(["volume", "create", *label_args, volume], request_timeout_seconds=1.0)
            client.volume_created_at[volume] = created

    # Happy path: all 3 volumes inspected in one subprocess call.
    batch_client = _RecordingDocker(
        image="curie-runner", network="vol-stack", bundle_store=_FakeBundleStore()
    )
    populate(batch_client)
    batch_client.calls.clear()
    removed = batch_client.reap_claim_templates(keep={"claim-kept"}, created_before=cutoff)
    assert removed == ["claim-orphan"]
    vol_inspects = [
        call
        for call in batch_client.calls
        if call[:2] == ["volume", "inspect"] and "{{.CreatedAt}}" in " ".join(call)
    ]
    assert len(vol_inspects) == 1
    assert vol_inspects[0][-3:] == ["vol-kept", "vol-recent", "vol-orphan"]

    # Vanished volume mid-batch: batch fails -> falls back per volume -> orphan still reaped.
    class _VanishingVolumeDocker(_RecordingDocker):
        def __init__(self, **kwargs: object) -> None:
            super().__init__(**kwargs)
            self._vanished = False

        def _docker(
            self,
            args: list[str],
            *,
            request_timeout_seconds: float,
            check: bool = True,
        ) -> str:
            if (
                not self._vanished
                and args[:2] == ["volume", "inspect"]
                and "{{.CreatedAt}}" in " ".join(args)
                and len(args) > 5
            ):
                self._vanished = True
                self.volumes.pop("vol-recent", None)
            return super()._docker(
                args, request_timeout_seconds=request_timeout_seconds, check=check
            )

    vanish_client = _VanishingVolumeDocker(
        image="curie-runner", network="vol-stack", bundle_store=_FakeBundleStore()
    )
    populate(vanish_client)
    vanish_client.calls.clear()
    removed_after_vanish = vanish_client.reap_claim_templates(
        keep={"claim-kept"}, created_before=cutoff
    )
    assert removed_after_vanish == ["claim-orphan"]
    fallback_inspects = [
        call
        for call in vanish_client.calls
        if call[:2] == ["volume", "inspect"] and "{{.CreatedAt}}" in " ".join(call)
    ]
    # 1 failed batch + 3 single-volume fallback inspects.
    assert len(fallback_inspects) == 4


# ---------------------------------------------------------------------------
# Target 4: StaticPoolSandboxClient pipelined pool_has_headroom / list_claims
# ---------------------------------------------------------------------------


class _FakeSyncPipeline:
    def __init__(self, client: _FakeSyncRedis) -> None:
        self._client = client
        self._ops: list[tuple[str, tuple[Any, ...]]] = []

    def __enter__(self) -> _FakeSyncPipeline:
        return self

    def __exit__(self, *args: object) -> None:
        return None

    def hget(self, key: str, field: str) -> _FakeSyncPipeline:
        self._ops.append(("hget", (key, field)))
        return self

    def hgetall(self, key: str) -> _FakeSyncPipeline:
        self._ops.append(("hgetall", (key,)))
        return self

    def execute(self) -> list[Any]:
        self._client.pipeline_executions += 1
        results: list[Any] = []
        for op, args in self._ops:
            if op == "hget":
                key, field = args
                results.append(self._client.hashes.get(key, {}).get(field.encode()))
            elif op == "hgetall":
                (key,) = args
                results.append(dict(self._client.hashes.get(key, {})))
        return results


class _FakeSyncRedis:
    def __init__(self) -> None:
        self.hashes: dict[str, dict[bytes, bytes]] = {}
        self.sets: dict[str, set[bytes]] = {}
        self.hget_calls = 0
        self.hgetall_calls = 0
        self.pipeline_executions = 0

    def register_script(self, script: str) -> Any:
        del script
        return lambda *, keys, args: None

    def hget(self, key: str, field: str) -> bytes | None:
        self.hget_calls += 1
        return self.hashes.get(key, {}).get(field.encode())

    def hgetall(self, key: str) -> dict[bytes, bytes]:
        self.hgetall_calls += 1
        return dict(self.hashes.get(key, {}))

    def smembers(self, key: str) -> set[bytes]:
        return set(self.sets.get(key, set()))

    def pipeline(self, *, transaction: bool = False) -> _FakeSyncPipeline:
        assert transaction is False
        return _FakeSyncPipeline(self)


def _make_static_client(
    fake_redis: _FakeSyncRedis, slots: list[StaticShellSlot]
) -> StaticPoolSandboxClient:
    return StaticPoolSandboxClient(
        slots=slots,
        redis_client=cast("Any", fake_redis),
        control_token="x" * 32,
        ssl_context=ssl.create_default_context(),
        bundle_store=_FakeBundleStore(),
        key_prefix="test-static",
    )


def test_static_pool_has_headroom_and_exhausted_pools_use_single_pipeline_rtt() -> None:
    fake = _FakeSyncRedis()
    slots = [
        StaticShellSlot("s0", "s0.example.com", 8443, "pool-a"),
        StaticShellSlot("s1", "s1.example.com", 8443, "pool-a"),
        StaticShellSlot("s2", "s2.example.com", 8443, "pool-b"),
        StaticShellSlot("s3", "s3.example.com", 8443, "pool-b"),
    ]
    fake.hashes["test-static:static:slot:s0"] = {b"state": b"leased"}
    fake.hashes["test-static:static:slot:s1"] = {b"state": b"quarantined"}
    fake.hashes["test-static:static:slot:s2"] = {b"state": b"leased"}
    # s3 has no hash yet -> implicitly free.

    client = _make_static_client(fake, slots)

    assert client.pool_has_headroom("pool-a") is False
    assert fake.pipeline_executions == 1
    assert fake.hgetall_calls == 0

    assert client.pool_has_headroom("pool-b") is True
    assert fake.pipeline_executions == 2
    assert fake.hgetall_calls == 0

    assert client.exhausted_pools() == frozenset({"pool-a"})
    assert fake.pipeline_executions == 3
    assert fake.hgetall_calls == 0


def test_static_list_claims_batches_claim_hashes_in_one_pipeline_rtt() -> None:
    fake = _FakeSyncRedis()
    slots = [StaticShellSlot("s0", "s0.example.com", 8443, "pool-a")]
    client = _make_static_client(fake, slots)

    fake.sets["test-static:static:claims"] = {b"c1", b"c2", b"c3"}
    created = datetime(2026, 10, 1, 12, tzinfo=UTC).isoformat().encode()
    fake.hashes["test-static:static:claim:c1"] = {
        b"slot": b"s0",
        b"generation": b"1",
        b"pool": b"pool-a",
        b"labels": b'{"curietech.ai/managed-by": "curie-sandbox-substrate"}',
        b"created_at": created,
        b"state": b"active",
        b"incarnation": b"inc-1",
    }
    fake.hashes["test-static:static:claim:c2"] = {
        b"slot": b"s0",
        b"generation": b"2",
        b"pool": b"pool-a",
        b"labels": b'{"curietech.ai/managed-by": "other"}',
        b"created_at": created,
        b"state": b"active",
        b"incarnation": b"inc-2",
    }
    fake.hashes["test-static:static:claim:c3"] = {
        b"slot": b"s0",
        b"generation": b"3",
        b"pool": b"pool-a",
        b"labels": b'{"curietech.ai/managed-by": "curie-sandbox-substrate"}',
        b"created_at": created,
        b"state": b"active",
        b"incarnation": b"",
    }

    views = client.list_claims(label_selector="curietech.ai/managed-by=curie-sandbox-substrate")

    assert [(v.name, v.ready) for v in views] == [("c1", True), ("c3", False)]
    assert fake.pipeline_executions == 1
    assert fake.hgetall_calls == 0
