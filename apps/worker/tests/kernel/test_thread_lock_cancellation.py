"""#6266: a task cancelled while ``ThreadLock.hold`` stops its renewer stays cancelled.

``hold`` cancels its renewal task when the critical section ends and waits for
it. That wait used to swallow every ``CancelledError``, including a cancellation
aimed at the holder itself, so a turn cancelled at that instant (the moment the
kernel has opened the runner turn and releases the thread lock) carried on into
streaming as if nothing had happened.

Drives the real ``ThreadLock`` against real Valkey. The renewer is replaced by one
that parks while it is being cancelled, which fixes the order the bug needs: the
holder is waiting for the renewer when the cancellation arrives.
"""

from __future__ import annotations

import asyncio
from typing import Any

import pytest
from curie_test_support.valkey import VALKEY_HOST, VALKEY_PORT, VALKEY_PW
from curie_worker.threadlock import LockLease, ThreadLock
from redis.asyncio import Redis as AsyncRedis


class _ParkedRenewer:
    """A renewer that does not finish cancelling until ``release`` is set."""

    def __init__(self) -> None:
        self.running = asyncio.Event()
        self.stopping = asyncio.Event()
        self.release = asyncio.Event()

    async def __call__(self, lease: LockLease) -> None:
        self.running.set()
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            self.stopping.set()
            await self.release.wait()
            raise


def _lock(redis: AsyncRedis) -> ThreadLock:
    return ThreadLock(redis, ttl_ms=30_000, acquire_timeout_s=2.0, poll_interval_s=0.01)


def test_a_cancel_while_the_renewer_stops_cancels_the_holder(
    names: dict[str, str], monkeypatch: pytest.MonkeyPatch
) -> None:
    async def go() -> None:
        redis = AsyncRedis(host=VALKEY_HOST, port=VALKEY_PORT, password=VALKEY_PW or None)
        try:
            lock = _lock(redis)
            key = f"{names['prefix']}:lock:cancelled-in-release"
            renewer = _ParkedRenewer()
            monkeypatch.setattr(lock, "_renew_until_lost", renewer)
            after_hold: list[str] = []

            async def holder() -> None:
                async with lock.hold(key):
                    await renewer.running.wait()
                after_hold.append("the holder ran past hold()")

            task = asyncio.create_task(holder())
            try:
                await asyncio.wait_for(renewer.stopping.wait(), 5)
                task.cancel()
                renewer.release.set()
                outcome: list[Any] = await asyncio.wait_for(
                    asyncio.gather(task, return_exceptions=True), 5
                )
            finally:
                renewer.release.set()
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)

            assert task.cancelled(), f"the holder was not cancelled: {outcome!r}"
            assert after_hold == []
            assert await redis.exists(key) == 0, "the cancelled holder left its lock held"
        finally:
            await redis.aclose()

    asyncio.run(go())


def test_the_renewers_own_cancellation_is_not_a_cancellation_of_the_holder(
    names: dict[str, str],
) -> None:
    # The other half: with nobody cancelling the holder, stopping the renewer
    # is not an error and the holder carries on.
    async def go() -> None:
        redis = AsyncRedis(host=VALKEY_HOST, port=VALKEY_PORT, password=VALKEY_PW or None)
        try:
            lock = _lock(redis)
            key = f"{names['prefix']}:lock:plain-release"
            async with lock.hold(key):
                assert await redis.exists(key) == 1
            assert await redis.exists(key) == 0
        finally:
            await redis.aclose()

    asyncio.run(go())
