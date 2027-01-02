"""A local server answer whose second part waits until the client read the first.

One sized read of an aiohttp body returns only what has arrived. A test for that
needs the body to arrive in two parts every time, and a pause between the writes
would be a guess.
"""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable

import aiohttp
import pytest
from aiohttp import web


def split_answer(
    monkeypatch: pytest.MonkeyPatch, body: bytes, *, first: int = 10
) -> Callable[[web.Request], Awaitable[web.StreamResponse]]:
    """An aiohttp handler that answers ``body`` in two parts.

    The client must run in the same process and event loop: its reads are watched
    to learn when the first part was taken.

    Args:
        monkeypatch: Undoes the watching when the test ends.
        body: The whole answer.
        first: The size of the first part. Keep it small, so it arrives at once.
    """

    head, rest = body[:first], body[first:]
    taken = asyncio.Event()

    for name in ("read", "readany"):
        original = getattr(aiohttp.StreamReader, name)

        async def watched(
            self: aiohttp.StreamReader,
            *args: int,
            _original: Callable[..., Awaitable[bytes]] = original,
        ) -> bytes:
            data = await _original(self, *args)
            if data == head:
                taken.set()
            return data

        monkeypatch.setattr(aiohttp.StreamReader, name, watched)

    async def answer(request: web.Request) -> web.StreamResponse:
        await request.read()
        taken.clear()
        response = web.StreamResponse()
        await response.prepare(request)
        await response.write(head)
        await taken.wait()
        await response.write(rest)
        return response

    return answer
