"""Join a task the caller just cancelled without losing the caller's own cancel."""

from __future__ import annotations

import asyncio
from typing import Any


async def join_cancelled(task: asyncio.Task[Any]) -> asyncio.CancelledError | None:
    """Wait for ``task``, which the caller just cancelled, to finish.

    The task's own ``CancelledError`` is the expected end and is absorbed. A
    cancellation aimed at the waiting task is not: it is returned so the caller
    can finish its cleanup and then re-raise it, instead of losing it. A bare
    ``suppress(CancelledError)`` around the await cannot tell the two apart, so
    a task cancelled while it stopped a helper (a lock renewer, a route
    keepalive, a lease heartbeat, a sweep) went on running as if it had never
    been cancelled.
    """

    current = asyncio.current_task()
    cancelling_before = current.cancelling() if current is not None else 0
    try:
        await task
    except asyncio.CancelledError as exc:
        if current is not None and current.cancelling() > cancelling_before:
            return exc
    return None
