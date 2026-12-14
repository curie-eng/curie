"""A cancel aimed at a waiting task must survive the wait on its cancelled child (#6312).

Three worker sites cancel a helper task and then await it. A bare
``suppress(CancelledError)`` around that await also swallows a cancel aimed at the
waiting task. Each site now joins through ``join_cancelled`` and re-raises the
outer cancel once its own cleanup is done. The child here is slow to finish after
its cancel, so the outer task is parked inside the join when the outer cancel lands.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Callable, Coroutine
from types import SimpleNamespace
from typing import Any

import pytest
from curie_e2e_connector.reaper import Scope
from curie_worker.cancel_join import join_cancelled
from curie_worker.e2e_reaper import E2EReaperLoop
from curie_worker.kernel import claim
from curie_worker.stream_consumer import StreamConsumer


async def _park() -> None:
    """Yield until every other ready task has had a turn."""

    for _ in range(5):
        await asyncio.sleep(0)


def _slow_to_cancel(
    entered: asyncio.Event, release: asyncio.Event, started: asyncio.Event | None = None
) -> Callable[..., Coroutine[Any, Any, bool]]:
    """A coroutine that, once cancelled, lingers until ``release`` before ending."""

    async def run(*_args: Any, **_kwargs: Any) -> bool:
        if started is not None:
            started.set()
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            entered.set()
            await release.wait()
            raise
        return True

    return run


# join_cancelled


def test_join_cancelled_absorbs_the_childs_own_cancel() -> None:
    async def scenario() -> asyncio.CancelledError | None:
        child = asyncio.create_task(asyncio.Event().wait())
        await _park()
        child.cancel()
        return await join_cancelled(child)

    assert asyncio.run(scenario()) is None


def test_join_cancelled_returns_an_outer_cancel() -> None:
    async def scenario() -> asyncio.CancelledError | None:
        entered = asyncio.Event()
        release = asyncio.Event()
        child: asyncio.Task[bool] = asyncio.create_task(_slow_to_cancel(entered, release)())
        await _park()
        child.cancel()

        async def waiter() -> asyncio.CancelledError | None:
            return await join_cancelled(child)

        outer = asyncio.create_task(waiter())
        await entered.wait()
        await _park()
        outer.cancel()
        release.set()
        return await outer

    result = asyncio.run(scenario())
    assert isinstance(result, asyncio.CancelledError)


# Kernel._keep_route_alive


def _keepalive_owner() -> Any:
    return SimpleNamespace(
        _route_ttl_seconds=60,
        _substrate=SimpleNamespace(touch_live=lambda *_args: True),
        _workspace=None,
    )


def test_keep_route_alive_propagates_an_outer_cancel(monkeypatch: pytest.MonkeyPatch) -> None:
    entered = asyncio.Event()
    release = asyncio.Event()
    real_create_task = asyncio.create_task

    def slow_create_task(coro: Any, **kwargs: Any) -> asyncio.Task[Any]:
        coro.close()
        return real_create_task(_slow_to_cancel(entered, release)(), **kwargs)

    async def scenario() -> None:
        monkeypatch.setattr(asyncio, "create_task", slow_create_task)

        async def body() -> None:
            async with claim._keep_route_alive(_keepalive_owner(), "thread", "claim"):
                await _park()

        outer = real_create_task(body())
        await entered.wait()
        await _park()
        outer.cancel()
        release.set()
        with pytest.raises(asyncio.CancelledError):
            await outer

    asyncio.run(scenario())


def test_keep_route_alive_ends_quietly_without_an_outer_cancel() -> None:
    async def scenario() -> None:
        async with claim._keep_route_alive(_keepalive_owner(), "thread", "claim"):
            await _park()

    asyncio.run(scenario())


# StreamConsumer._delivery_lease


class _FakeLeases:
    def __init__(self, held: dict[str, Any], events: list[str]) -> None:
        self._held = held
        self._events = events
        self.lease = SimpleNamespace(owner="owner-1", resume_event_id=None)

    async def acquire(self, *_args: Any, **_kwargs: Any) -> Any:
        return self.lease

    async def release(self, *_args: Any, **_kwargs: Any) -> None:
        self._events.append(f"release registered={'entry-1' in self._held}")


def _consumer(events: list[str]) -> StreamConsumer:
    consumer = StreamConsumer.__new__(StreamConsumer)
    consumer._held_leases = {}
    consumer._leases = _FakeLeases(consumer._held_leases, events)  # type: ignore[assignment]
    consumer._delivery = SimpleNamespace(  # type: ignore[assignment]
        stream="stream",
        group="group",
        consumer="consumer",
        logger=logging.getLogger("test_cancel_swallow_sites"),
    )
    return consumer


def test_delivery_lease_propagates_an_outer_cancel_after_cleanup() -> None:
    events: list[str] = []
    entered = asyncio.Event()
    release = asyncio.Event()
    consumer = _consumer(events)
    consumer._heartbeat_lease = _slow_to_cancel(entered, release)  # type: ignore[assignment]

    async def scenario() -> None:
        async def body() -> None:
            async with consumer._delivery_lease("entry-1", {}):
                await _park()

        outer = asyncio.create_task(body())
        await entered.wait()
        await _park()
        outer.cancel()
        release.set()
        with pytest.raises(asyncio.CancelledError):
            await outer

    asyncio.run(scenario())

    assert events == ["release registered=False"]
    assert "entry-1" not in consumer._held_leases


def test_delivery_lease_ends_quietly_without_an_outer_cancel() -> None:
    events: list[str] = []
    consumer = _consumer(events)
    consumer._heartbeat_lease = _quiet_heartbeat  # type: ignore[method-assign]

    async def scenario() -> None:
        async with consumer._delivery_lease("entry-1", {}):
            await _park()

    asyncio.run(scenario())

    assert events == ["release registered=False"]
    assert "entry-1" not in consumer._held_leases


async def _quiet_heartbeat(*_args: Any, **_kwargs: Any) -> None:
    await asyncio.Event().wait()


# E2EReaperLoop._run_pass


def _reaper(
    monkeypatch: pytest.MonkeyPatch, sweep: Callable[[], Coroutine[Any, Any, bool]]
) -> E2EReaperLoop:
    loop = E2EReaperLoop(
        clusters=lambda: [],
        request_status=lambda _request_id: asyncio.sleep(0, result=None),
        scope=Scope(namespace_prefix="curie-e2e-", owner_label_key="owner", owner_label_value="x"),
        interval_s=0.01,
    )
    monkeypatch.setattr(loop, "sweep_once", sweep)
    return loop


def test_reaper_stop_propagates_an_outer_cancel(monkeypatch: pytest.MonkeyPatch) -> None:
    started = asyncio.Event()
    entered = asyncio.Event()
    release = asyncio.Event()

    async def scenario() -> None:
        loop = _reaper(monkeypatch, _slow_to_cancel(entered, release, started))
        stop = asyncio.Event()
        stopping = asyncio.create_task(stop.wait())
        outer = asyncio.create_task(loop._run_pass(stopping))
        await started.wait()
        stop.set()
        await entered.wait()
        await _park()
        outer.cancel()
        release.set()
        with pytest.raises(asyncio.CancelledError):
            await outer

    asyncio.run(scenario())


def test_reaper_stop_ends_quietly_without_an_outer_cancel(monkeypatch: pytest.MonkeyPatch) -> None:
    started = asyncio.Event()
    entered = asyncio.Event()
    release = asyncio.Event()

    async def scenario() -> None:
        loop = _reaper(monkeypatch, _slow_to_cancel(entered, release, started))
        stop = asyncio.Event()
        stopping = asyncio.create_task(stop.wait())
        outer = asyncio.create_task(loop._run_pass(stopping))
        await started.wait()
        stop.set()
        await entered.wait()
        release.set()
        await outer

    asyncio.run(scenario())
