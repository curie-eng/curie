"""Unit tests for Wave 4D worker startup, warm-pool probe cache, and progress pump optimizations."""

from __future__ import annotations

import asyncio
import logging
import time
from typing import Any, cast

import pytest
from channel_protocol.progress import ProgressCommand, ProgressState
from channel_protocol.reply import ReplyTarget
from curie_worker import run
from curie_worker.config import WorkerConfig
from curie_worker.progress import ProgressOutcome
from curie_worker.reply_sink import TargetRoute
from curie_worker.sandbox import k8s as k8s_module
from curie_worker.sandbox.k8s import KubernetesSandboxClient
from curie_worker.turn_progress import ProgressPump
from curie_worker.worker_lifecycle import WorkerResources
from kubernetes import client as k8s_client

_ROUTE = TargetRoute(adapter="slack-bot")
_TARGET = ReplyTarget(
    kind="slack",
    address="C0EXAMPLE1",
    conversation_id="1700000000.000100",
    reply_ref=None,
)


def _command_fields(update_id: str, *, generation: int = 1, seq: int = 1) -> dict[str, str]:
    cmd = ProgressCommand(
        version="1.0",
        update_id=update_id,
        state=ProgressState.INVESTIGATING,
        summary=f"step {update_id}",
    )
    return {
        "command": cmd.model_dump_json(exclude_none=True),
        "generation": str(generation),
        "seq": str(seq),
    }


# ---------------------------------------------------------------------------
# Target 1: Concurrent startup boot tasks in _run_runtime
# ---------------------------------------------------------------------------


class _RecordingTask:
    def __init__(self, events: list[str], name: str) -> None:
        self._events = events
        self._name = name

    async def run(self) -> None:
        self._events.append(self._name)

    def request_stop(self) -> None:
        pass


class _BootFakeCardStore:
    def __init__(
        self,
        events: list[str],
        *,
        on_migrate: Any = None,
    ) -> None:
        self._events = events
        self._on_migrate = on_migrate

    async def migrate_legacy_thread_keyed_refs(self) -> None:
        self._events.append("migrate:start")
        if self._on_migrate is not None:
            await self._on_migrate()
        self._events.append("migrate:done")

    async def run_retention(self, reader: Any, shutdown: asyncio.Event) -> None:
        del reader, shutdown
        self._events.append("approval-reference-retention")


class _BootFakeSweeper:
    def __init__(
        self,
        events: list[str],
        *,
        on_sweep: Any = None,
    ) -> None:
        self._events = events
        self._on_sweep = on_sweep

    async def sweep(self) -> int:
        self._events.append("sweep:start")
        if self._on_sweep is not None:
            await self._on_sweep()
        self._events.append("sweep:done")
        return 0

    async def run_forever(self, shutdown: asyncio.Event) -> None:
        del shutdown
        self._events.append("work-item-orphans")


class _BootFakeRuntime:
    def __init__(
        self,
        events: list[str],
        card_store: _BootFakeCardStore,
        sweeper: _BootFakeSweeper | None,
    ) -> None:
        self.card_store = card_store
        self.approval_reference_reader = object()
        self.consumer = _RecordingTask(events, "runs")
        self.killswitch = _RecordingTask(events, "killswitch")
        self.eval_consumer = _RecordingTask(events, "evals")
        self.deploy_notice_consumer = None
        self.connector_loop = None
        self.factory_tool_observer = None
        self.cron_loop = None
        self.orphan_sweeper = sweeper
        self.attachment_broker = None


def _run_boot_runtime(
    monkeypatch: pytest.MonkeyPatch,
    events: list[str],
    card_store: _BootFakeCardStore,
    sweeper: _BootFakeSweeper | None,
) -> None:
    async def fake_heartbeat(*_args: Any, **_kwargs: Any) -> None:
        events.append("heartbeat")

    monkeypatch.setattr(run, "run_heartbeat", fake_heartbeat)
    rt = _BootFakeRuntime(events, card_store, sweeper)
    resources = WorkerResources()

    async def go() -> None:
        try:
            await asyncio.wait_for(
                run._run_runtime(cast("Any", rt), WorkerConfig(), resources),
                timeout=5.0,
            )
        finally:
            await resources.aclose()

    asyncio.run(go())


def test_run_runtime_runs_card_migration_and_orphan_sweep_concurrently_before_consumers(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Target 1: both boot tasks overlap (barrier rendezvous) and finish before consumers."""

    events: list[str] = []
    migrate_entered = asyncio.Event()
    sweep_entered = asyncio.Event()

    async def wait_for_sweep() -> None:
        migrate_entered.set()
        await sweep_entered.wait()

    async def wait_for_migrate() -> None:
        sweep_entered.set()
        await migrate_entered.wait()

    _run_boot_runtime(
        monkeypatch,
        events,
        _BootFakeCardStore(events, on_migrate=wait_for_sweep),
        _BootFakeSweeper(events, on_sweep=wait_for_migrate),
    )

    assert "migrate:done" in events
    assert "sweep:done" in events
    assert "runs" in events
    runs_idx = events.index("runs")
    assert events.index("migrate:done") < runs_idx
    assert events.index("sweep:done") < runs_idx
    # Both started before either finished, proving concurrent execution.
    assert events.index("migrate:start") < events.index("sweep:done")
    assert events.index("sweep:start") < events.index("migrate:done")


def test_run_runtime_isolates_boot_task_errors_and_timeouts(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Target 1: a timeout or failure in one boot task does not cancel or block the other."""

    events: list[str] = []
    monkeypatch.setattr(run, "_ORPHAN_SWEEP_BUDGET_S", 0.01)

    async def fail_migrate() -> None:
        raise RuntimeError("migration boom")

    async def hang_sweep() -> None:
        await asyncio.Event().wait()

    with caplog.at_level(logging.WARNING, logger="curie_worker.run"):
        _run_boot_runtime(
            monkeypatch,
            events,
            _BootFakeCardStore(events, on_migrate=fail_migrate),
            _BootFakeSweeper(events, on_sweep=hang_sweep),
        )

    assert "migrate:start" in events
    assert "sweep:start" in events
    assert "runs" in events
    assert events.index("migrate:start") < events.index("runs")
    assert events.index("sweep:start") < events.index("runs")
    messages = [r.getMessage() for r in caplog.records if r.name == "curie_worker.run"]
    assert any("legacy approval card migration failed; continuing boot" in m for m in messages)
    assert any(
        "work-item orphan boot sweep exceeded its budget; the loop resumes it" in m
        for m in messages
    )


def test_run_runtime_logs_dependency_not_ready_for_both_boot_tasks(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Target 1: dependency-not-ready errors keep exact warning logs for both boot tasks."""

    events: list[str] = []

    async def dep_err() -> None:
        raise ConnectionRefusedError("dependency starting")

    with caplog.at_level(logging.WARNING, logger="curie_worker.run"):
        _run_boot_runtime(
            monkeypatch,
            events,
            _BootFakeCardStore(events, on_migrate=dep_err),
            _BootFakeSweeper(events, on_sweep=dep_err),
        )

    assert "runs" in events
    warnings = [
        r.getMessage()
        for r in caplog.records
        if r.name == "curie_worker.run" and r.levelno == logging.WARNING
    ]
    assert any(
        "legacy approval card migration skipped: a dependency is not ready" in m for m in warnings
    )
    assert any(
        "work-item orphan boot sweep deferred to its loop: a dependency is not ready" in m
        for m in warnings
    )


def test_run_runtime_handles_none_orphan_sweeper(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Target 1: when orphan_sweeper is None, card migration still runs before consumers."""

    events: list[str] = []
    _run_boot_runtime(monkeypatch, events, _BootFakeCardStore(events), None)

    assert events.index("migrate:done") < events.index("runs")
    assert "work-item-orphans" not in events


# ---------------------------------------------------------------------------
# Target 2: Short-TTL cache for KubernetesSandboxClient.warm_pool_exists
# ---------------------------------------------------------------------------


class _FakeWarmPoolApi:
    def __init__(self, pools: set[str] | None = None) -> None:
        self.pools: set[str] = set(pools or ())
        self.gets: list[str] = []
        self.error: Exception | None = None

    def get_namespaced_custom_object(
        self,
        group: str,
        version: str,
        namespace: str,
        plural: str,
        name: str,
        **_kwargs: Any,
    ) -> dict[str, Any]:
        del group, version, namespace
        assert plural == "sandboxwarmpools"
        self.gets.append(name)
        if self.error is not None:
            raise self.error
        if name not in self.pools:
            raise k8s_client.ApiException(status=404, reason="Not Found")
        return {"metadata": {"name": name}}

    def create_namespaced_custom_object(
        self,
        group: str,
        version: str,
        namespace: str,
        plural: str,
        body: dict[str, Any],
        **_kwargs: Any,
    ) -> dict[str, Any]:
        del group, version, namespace
        if plural == "sandboxwarmpools":
            self.pools.add(str(body["metadata"]["name"]))
        return body

    def patch_namespaced_custom_object(
        self,
        group: str,
        version: str,
        namespace: str,
        plural: str,
        name: str,
        body: dict[str, Any],
        **_kwargs: Any,
    ) -> dict[str, Any]:
        del group, version, namespace, plural, name
        return body


def _make_k8s_client(api: _FakeWarmPoolApi) -> KubernetesSandboxClient:
    # Construct via __new__ (no __init__) to prove lazy cache init works on test doubles.
    client = KubernetesSandboxClient.__new__(KubernetesSandboxClient)
    client._api = cast("Any", api)
    client._namespace = "curie"
    return client


def test_warm_pool_exists_caches_positive_and_negative_with_distinct_ttls(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Target 2: positive (30s) and 404 negative (5s) probes hit cache until TTL expires."""

    now = [1000.0]
    monkeypatch.setattr(time, "monotonic", lambda: now[0])

    api = _FakeWarmPoolApi(pools={"pool-a"})
    client = _make_k8s_client(api)

    # Positive lookup caches for _WARM_POOL_EXISTS_TTL_S.
    assert client.warm_pool_exists("pool-a") is True
    assert client.warm_pool_exists("pool-a") is True
    assert api.gets == ["pool-a"]

    # Negative (404) lookup caches for _WARM_POOL_MISSING_TTL_S independently.
    assert client.warm_pool_exists("pool-b") is False
    assert client.warm_pool_exists("pool-b") is False
    assert api.gets == ["pool-a", "pool-b"]

    # After negative TTL expires (before positive TTL expires), pool-b refreshes
    # while pool-a stays cached.
    now[0] += k8s_module._WARM_POOL_MISSING_TTL_S + 0.1
    api.pools.add("pool-b")
    api.pools.discard("pool-a")
    assert client.warm_pool_exists("pool-b") is True
    assert client.warm_pool_exists("pool-a") is True  # still within positive TTL
    assert api.gets == ["pool-a", "pool-b", "pool-b"]

    # After positive TTL expires, pool-a re-reads and observes removal.
    now[0] += k8s_module._WARM_POOL_EXISTS_TTL_S + 0.1
    assert client.warm_pool_exists("pool-a") is False
    assert api.gets == ["pool-a", "pool-b", "pool-b", "pool-a"]


def test_warm_pool_exists_never_caches_non_404_api_errors(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Target 2: transient and non-404 API errors propagate and never enter the cache."""

    now = [2000.0]
    monkeypatch.setattr(time, "monotonic", lambda: now[0])

    api = _FakeWarmPoolApi(pools={"pool-flaky"})
    client = _make_k8s_client(api)

    api.error = k8s_client.ApiException(status=503, reason="Service Unavailable")
    with pytest.raises(k8s_client.ApiException) as exc_info:
        client.warm_pool_exists("pool-flaky")
    assert exc_info.value.status == 503

    # Recovery is immediate without advancing the clock.
    api.error = None
    assert client.warm_pool_exists("pool-flaky") is True
    assert api.gets == ["pool-flaky", "pool-flaky"]

    # Non-5xx non-404 errors (e.g. 403) are also never cached.
    now[0] += k8s_module._WARM_POOL_EXISTS_TTL_S + 1.0
    api.error = k8s_client.ApiException(status=403, reason="Forbidden")
    with pytest.raises(k8s_client.ApiException) as exc_info_403:
        client.warm_pool_exists("pool-flaky")
    assert exc_info_403.value.status == 403

    api.error = None
    assert client.warm_pool_exists("pool-flaky") is True
    assert api.gets == ["pool-flaky", "pool-flaky", "pool-flaky", "pool-flaky"]


def test_put_extension_invalidates_cached_warm_pool_entry(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Target 2: creating a warm pool via _put_extension clears any negative cache entry."""

    now = [3000.0]
    monkeypatch.setattr(time, "monotonic", lambda: now[0])

    api = _FakeWarmPoolApi()
    client = _make_k8s_client(api)

    assert client.warm_pool_exists("pool-new") is False
    client._put_extension(
        "sandboxwarmpools",
        "pool-new",
        "SandboxWarmPool",
        {"replicas": 0},
        deadline=now[0] + 10.0,
    )
    assert client.warm_pool_exists("pool-new") is True


# ---------------------------------------------------------------------------
# Target 3: ProgressPump skips redundant release_inbox_if_drained on idle polls
# ---------------------------------------------------------------------------


class _FakeProgressStore:
    def __init__(self) -> None:
        self.queued_batches: list[list[tuple[str, dict[str, str]]] | Exception] = []
        self.release_results: list[bool] = []
        self.renew_calls: int = 0
        self.read_calls: int = 0
        self.release_calls: int = 0
        self.applied: list[tuple[str, int, int, bool]] = []
        self.cursors: list[str] = []
        self.on_read: Any = None

    async def renew_turn(self, progress_id: str, generation: int) -> bool:
        del progress_id, generation
        self.renew_calls += 1
        return True

    async def read_inbox(
        self, progress_id: str, *, after: str, count: int
    ) -> list[tuple[str, dict[str, str]]]:
        del progress_id, after, count
        self.read_calls += 1
        if self.on_read is not None:
            self.on_read(self.read_calls)
        if not self.queued_batches:
            return []
        nxt = self.queued_batches.pop(0)
        if isinstance(nxt, Exception):
            raise nxt
        return nxt

    async def apply_model_command(
        self,
        progress_id: str,
        command: ProgressCommand,
        *,
        epoch: int,
        seq: int,
        route: TargetRoute,
        target: ReplyTarget,
        enqueue_deliveries: bool = True,
    ) -> ProgressOutcome:
        del progress_id, route, target
        self.applied.append((command.update_id, epoch, seq, enqueue_deliveries))
        return ProgressOutcome(status="applied", revision=len(self.applied))

    async def advance_cursor(self, progress_id: str, entry_id: str) -> bool:
        del progress_id
        self.cursors.append(entry_id)
        return True

    async def release_inbox_if_drained(self, progress_id: str) -> bool:
        del progress_id
        self.release_calls += 1
        if self.release_results:
            return self.release_results.pop(0)
        return True


def _make_pump(
    store: _FakeProgressStore,
    *,
    render: bool = True,
    batch: int = 64,
    interval_s: float = 0.0,
) -> ProgressPump:
    return ProgressPump(
        cast("Any", store),
        progress_id="pid-wave4d",
        generation=1,
        route=_ROUTE,
        target=lambda: _TARGET,
        render=render,
        cursor="",
        interval_s=interval_s,
        batch=batch,
    )


def test_progress_pump_skips_redundant_release_on_consecutive_empty_polls() -> None:
    """Target 3: first empty poll releases; consecutive empty polls skip release."""

    async def go() -> None:
        store = _FakeProgressStore()
        pump = _make_pump(store)

        assert await pump._pump_once() == 0
        assert store.release_calls == 1

        # Consecutive empty polls do not call release_inbox_if_drained again.
        assert await pump._pump_once() == 0
        assert await pump._pump_once() == 0
        assert await pump._pump_once() == 0
        assert store.read_calls == 4
        assert store.release_calls == 1

    asyncio.run(go())


def test_progress_pump_rearms_release_when_entries_arrive_and_in_shadow_mode() -> None:
    """Target 3: new entries re-arm release; render=False shadow mode still applies commands."""

    async def go() -> None:
        store = _FakeProgressStore()
        pump = _make_pump(store, render=False)

        # Initial empty poll confirms drained.
        assert await pump._pump_once() == 0
        assert store.release_calls == 1

        # Idle poll skips release.
        assert await pump._pump_once() == 0
        assert store.release_calls == 1

        # New entry arrives: applied with enqueue_deliveries=False, cursor advances, release runs.
        store.queued_batches.append([("1-0", _command_fields("u1", seq=1))])
        assert await pump._pump_once() == 1
        assert store.applied == [("u1", 1, 1, False)]
        assert store.cursors == ["1-0"]
        assert store.release_calls == 2

        # Next empty poll skips release again.
        assert await pump._pump_once() == 0
        assert store.release_calls == 2

    asyncio.run(go())


def test_progress_pump_retries_release_when_racing_append_returns_false() -> None:
    """Target 3: a False return from release_inbox_if_drained keeps drain unconfirmed."""

    async def go() -> None:
        store = _FakeProgressStore()
        store.release_results = [False, True]
        pump = _make_pump(store)

        assert await pump._pump_once() == 0
        assert store.release_calls == 1

        # Because the previous release returned False, the next empty poll must call release again.
        assert await pump._pump_once() == 0
        assert store.release_calls == 2

        # Now confirmed drained -> third empty poll skips release.
        assert await pump._pump_once() == 0
        assert store.release_calls == 2

    asyncio.run(go())


def test_progress_pump_full_batch_defers_release_until_drained() -> None:
    """Target 3: full batch does not release; subsequent empty poll calls release once."""

    async def go() -> None:
        store = _FakeProgressStore()
        pump = _make_pump(store, batch=2)

        store.queued_batches.append(
            [
                ("1-0", _command_fields("u1", seq=1)),
                ("2-0", _command_fields("u2", seq=2)),
            ]
        )
        assert await pump._pump_once() == 2
        assert store.release_calls == 0

        # Following empty poll confirms drained and releases once.
        assert await pump._pump_once() == 0
        assert store.release_calls == 1

        # Subsequent empty poll skips release.
        assert await pump._pump_once() == 0
        assert store.release_calls == 1

    asyncio.run(go())


def test_progress_pump_shutdown_drain_releases_only_when_not_confirmed_drained() -> None:
    """Target 3: stop() skips redundant release if already drained, but releases after error."""

    async def go() -> None:
        # Case 1: multiple idle polls then stop -> exactly 1 release total.
        store_idle = _FakeProgressStore()
        three_polls = asyncio.Event()

        def mark_idle_polls(count: int) -> None:
            if count >= 3:
                three_polls.set()

        store_idle.on_read = mark_idle_polls
        pump_idle = _make_pump(store_idle, interval_s=0.0)
        pump_idle.start()
        await asyncio.wait_for(three_polls.wait(), timeout=2.0)
        await pump_idle.stop()
        assert store_idle.read_calls >= 3
        assert store_idle.release_calls == 1

        # Case 2: transient error after drain resets drained flag so shutdown drain re-confirms.
        store_err = _FakeProgressStore()
        store_err.queued_batches = [[], ConnectionError("valkey blip")]
        error_happened = asyncio.Event()

        def mark_err(count: int) -> None:
            if count == 2:
                error_happened.set()

        store_err.on_read = mark_err
        pump_err = _make_pump(store_err, interval_s=0.0)
        pump_err.start()
        await asyncio.wait_for(error_happened.wait(), timeout=2.0)
        await pump_err.stop()
        # Poll 1 released (1), poll 2 failed and cleared _inbox_drained,
        # shutdown/next poll released (2).
        assert store_err.release_calls == 2

    asyncio.run(go())
