"""The loopback relay that waits out OpenRouter's in-flight 402 is otherwise invisible.

The refusal shapes come from OpenRouter's documentation
(https://openrouter.ai/docs/api/reference/limits and
https://openrouter.ai/docs/api/reference/errors-and-debugging) and from the text
observed on 2026-12-27. The real-CLI cases are in
``test_in_flight_credit_retry_real_cli.py``.
"""

from __future__ import annotations

import asyncio
import gzip
import json
import os
from collections.abc import AsyncIterator, Awaitable, Callable, Mapping
from contextlib import asynccontextmanager
from pathlib import Path
from types import SimpleNamespace

import aiohttp
import pytest
from aiohttp import web
from aiohttp.test_utils import TestServer
from claude_agent_sdk import ClaudeAgentOptions, ClaudeSDKClient
from curie_runner import credit_retry
from curie_runner.adapter import ClaudeAgentSession
from curie_runner.credit_retry import (
    CreditRetryRelay,
    in_flight_wait_s,
    is_in_flight_refusal,
    relay_upstream,
)
from yarl import URL

_IN_FLIGHT_TEXT = (
    "This request would exceed your available credits given your current in-flight "
    "requests. Retry after in-flight requests settle, or add credits."
)
_NO_CREDIT_TEXT = "This request requires more credits, or fewer max_tokens."


def _body(message: str, limit_source: str | None = None) -> bytes:
    error: dict[str, object] = {"message": message, "code": 402}
    if limit_source is not None:
        error["metadata"] = {"limit_source": limit_source}
    return json.dumps({"error": error}).encode()


_IN_FLIGHT = _body(_IN_FLIGHT_TEXT, "openrouter_in_flight_budget")

Handler = Callable[[web.Request], Awaitable[web.StreamResponse]]


@asynccontextmanager
async def _relay(handler: Handler) -> AsyncIterator[tuple[str, aiohttp.ClientSession]]:
    """A relay in front of ``handler``, and a client that shows raw bytes."""

    app = web.Application(client_max_size=0)
    app.router.add_route("*", "/{tail:.*}", handler)
    async with (
        TestServer(app, host="127.0.0.1") as server,
        aiohttp.ClientSession(auto_decompress=False) as client,
    ):
        relay = CreditRetryRelay(str(server.make_url("/api")))
        url = await relay.start()
        try:
            yield url, client
        finally:
            await relay.close()


@pytest.mark.parametrize(
    ("status", "headers", "body", "expected"),
    [
        pytest.param(402, {}, _IN_FLIGHT, True, id="documented-metadata"),
        pytest.param(402, {}, _body(_IN_FLIGHT_TEXT), True, id="observed-text-only"),
        pytest.param(402, {"Content-Encoding": "gzip"}, gzip.compress(_IN_FLIGHT), True, id="gzip"),
        pytest.param(402, {}, _body(_NO_CREDIT_TEXT), False, id="no-credit"),
        pytest.param(
            402,
            {},
            _body(_IN_FLIGHT_TEXT, "openrouter_credits"),
            False,
            id="limit-source-outranks-the-text",
        ),
        pytest.param(
            402,
            {},
            _body("Not enough credit even without in-flight requests."),
            False,
            id="other-text-about-in-flight-requests",
        ),
        pytest.param(
            402,
            {},
            json.dumps(
                {
                    "error": {
                        "message": _NO_CREDIT_TEXT,
                        "metadata": {
                            "limit_source": "openrouter_credits",
                            "remedy_hint": "Unlike openrouter_in_flight_budget, add credits.",
                        },
                    }
                }
            ).encode(),
            False,
            id="hint-names-the-other-source",
        ),
        pytest.param(402, {}, _IN_FLIGHT_TEXT.encode(), False, id="not-json"),
        pytest.param(402, {}, b'{"error": "' + b'x"}', False, id="unknown-shape"),
        pytest.param(
            402, {"X-Should-Retry": "false"}, _IN_FLIGHT, False, id="provider-says-no-retry"
        ),
        pytest.param(402, {"Content-Encoding": "gzip"}, _IN_FLIGHT, False, id="broken-gzip"),
        pytest.param(403, {}, _IN_FLIGHT, False, id="another-status"),
    ],
)
def test_only_the_in_flight_refusal_is_retried(
    status: int, headers: dict[str, str], body: bytes, expected: bool
) -> None:
    assert is_in_flight_refusal(status, headers, body) is expected


@pytest.mark.parametrize(
    ("retry_after", "seconds"),
    [(None, 60), ("5", 60), ("90", 90), ("Wed, 21 Oct 2026 07:28:00 GMT", 60), ("nan", 60)],
)
def test_the_wait_is_a_minute_or_what_the_provider_asks(
    retry_after: str | None, seconds: float
) -> None:
    headers = {} if retry_after is None else {"Retry-After": retry_after}
    assert in_flight_wait_s(headers) == seconds


@pytest.mark.parametrize(
    ("env", "expected"),
    [
        ({"ANTHROPIC_BASE_URL": "https://openrouter.ai/api"}, "https://openrouter.ai/api"),
        ({}, None),
        ({"ANTHROPIC_BASE_URL": "https://api.z.ai/api/anthropic"}, None),
        ({"ANTHROPIC_BASE_URL": "http://ollama:11434"}, None),
        ({"ANTHROPIC_BASE_URL": "https://openrouter.ai.example.com/api"}, None),
        ({"ANTHROPIC_BASE_URL": "https://user:placeholder@openrouter.ai/api"}, None),
        (
            {"ANTHROPIC_BASE_URL": "https://openrouter.ai/api", "CURIE_CREDIT_RETRY": "true"},
            "https://openrouter.ai/api",
        ),
        (
            {"ANTHROPIC_BASE_URL": "https://openrouter.ai/api", "CURIE_CREDIT_RETRY": "false"},
            None,
        ),
        (
            {"ANTHROPIC_BASE_URL": "https://openrouter.ai/api", "CURIE_CREDIT_RETRY": " 0 "},
            None,
        ),
        (
            {
                "ANTHROPIC_BASE_URL": "https://openrouter.ai/api",
                "HTTPS_PROXY": "http://proxy.example.com:3128",
            },
            None,
        ),
    ],
)
def test_only_a_direct_openrouter_endpoint_is_relayed(
    env: dict[str, str], expected: str | None
) -> None:
    assert relay_upstream(env) == expected


def test_a_provider_that_asks_for_too_long_a_wait_is_not_waited_for() -> None:
    """The CLI would drop the held request before the wait ended."""

    hits: list[bytes] = []

    async def refuse(request: web.Request) -> web.StreamResponse:
        hits.append(await request.read())
        return web.Response(status=402, body=_IN_FLIGHT, headers={"Retry-After": "900"})

    async def scenario() -> tuple[int, bytes]:
        async with _relay(refuse) as (url, client), client.post(url, data=b"{}") as reply:
            return reply.status, await reply.read()

    assert asyncio.run(scenario()) == (402, _IN_FLIGHT)
    assert len(hits) == 1


def test_a_request_and_its_reply_pass_through_unchanged() -> None:
    seen: list[tuple[str, str, dict[str, str], bytes]] = []
    packed = gzip.compress(b'{"ok": true}')

    async def answer(request: web.Request) -> web.StreamResponse:
        seen.append((request.method, request.raw_path, dict(request.headers), await request.read()))
        response = web.Response(
            status=429, body=packed, headers={"Content-Encoding": "gzip", "Retry-After": "7"}
        )
        response.headers.add("X-Acme", "one")
        response.headers.add("X-Acme", "two")
        return response

    # Larger than aiohttp's one megabyte default for a request body.
    body = b"x" * (3 * 1024 * 1024)

    async def scenario() -> tuple[int, bytes, str, list[str]]:
        headers = {"x-api-key": "sk-or-placeholder", "Accept-Encoding": "gzip, br, zstd"}
        async with (
            _relay(answer) as (url, client),
            client.post(
                URL(f"{url}/v1/messages?beta=true&q=a%2Fb", encoded=True),
                data=body,
                headers=headers,
            ) as r,
        ):
            return (r.status, await r.read(), r.headers["Retry-After"], r.headers.getall("X-Acme"))

    assert asyncio.run(scenario()) == (429, packed, "7", ["one", "two"])
    [(method, path, headers, received)] = seen
    assert (method, path) == ("POST", "/api/v1/messages?beta=true&q=a%2Fb")
    assert received == body
    assert headers["x-api-key"] == "sk-or-placeholder"
    assert headers["Accept-Encoding"] == "gzip"


def test_a_streamed_reply_is_not_held_back() -> None:
    """The first event reaches the CLI while the provider is still generating."""

    async def scenario() -> tuple[bytes, bytes]:
        first_was_read = asyncio.Event()

        async def stream(request: web.Request) -> web.StreamResponse:
            response = web.StreamResponse(headers={"Content-Type": "text/event-stream"})
            await response.prepare(request)
            await response.write(b"data: one\n\n")
            await first_was_read.wait()
            await response.write(b"data: two\n\n")
            return response

        async with _relay(stream) as (url, client), client.post(url, data=b"{}") as reply:
            async with asyncio.timeout(10):
                first = await reply.content.readany()
                first_was_read.set()
                return first, await reply.read()

    assert asyncio.run(scenario()) == (b"data: one\n\n", b"data: two\n\n")


@pytest.mark.parametrize("started", [False, True], ids=["before-headers", "mid-stream"])
def test_a_dropped_provider_connection_is_dropped_for_the_cli_too(started: bool) -> None:
    """Never a made-up HTTP status or a reply that looks complete."""

    async def drop(request: web.Request) -> web.StreamResponse:
        response = web.StreamResponse()
        if started:
            await response.prepare(request)
            await response.write(b"data: one\n\n")
        assert request.transport is not None
        request.transport.abort()
        return response

    async def scenario() -> None:
        async with asyncio.timeout(10), _relay(drop) as (url, client):
            async with client.post(url, data=b"{}") as reply:
                await reply.read()

    with pytest.raises(aiohttp.ClientError):
        asyncio.run(scenario())


def test_closing_the_relay_stops_listening() -> None:
    async def scenario() -> None:
        relay = CreditRetryRelay("https://openrouter.ai/api")
        url = await relay.start()
        await relay.close()
        async with aiohttp.ClientSession() as client, client.get(url):
            pass

    with pytest.raises(aiohttp.ClientConnectorError):
        asyncio.run(scenario())


def test_slow_refusals_use_up_the_retry_window(monkeypatch: pytest.MonkeyPatch) -> None:
    """The CLI's 300 second window counts the provider's time, not only the waits.

    The clock is the test's: each refusal takes 50 seconds and each wait its own
    length. The third refusal lands past the point where one more wait fits.
    """

    clock = [1000.0]
    waits: list[float] = []

    async def refuse(_request: web.Request) -> web.StreamResponse:
        clock[0] += 50
        return web.Response(status=402, body=_IN_FLIGHT)

    async def sleep(seconds: float) -> None:
        waits.append(seconds)
        clock[0] += seconds

    monkeypatch.setattr(credit_retry, "_sleep", sleep)
    monkeypatch.setattr(credit_retry, "_JITTER_S", 0.0)
    monkeypatch.setattr(credit_retry, "time", SimpleNamespace(monotonic=lambda: clock[0]))

    async def scenario() -> int:
        async with _relay(refuse) as (url, client), client.post(url, data=b"{}") as reply:
            return reply.status

    assert asyncio.run(scenario()) == 402
    assert waits == [60.0]


def _cli_env(monkeypatch: pytest.MonkeyPatch, *, relay_code: bool = True) -> dict[str, str]:
    """The whole environment the SDK would spawn the CLI with, off the real connect()."""

    spawned: list[dict[str, str]] = []

    async def record(client: ClaudeSDKClient) -> None:
        # The SDK's own merge: the process env, then the options env.
        spawned.append({**os.environ, **client.options.env})

    async def no_relay(_self: ClaudeAgentSession, _env: Mapping[str, str]) -> None:
        return None

    async def scenario() -> None:
        session = ClaudeAgentSession(ClaudeAgentOptions())
        await session.connect()
        await session._stop_credit_relay()

    with monkeypatch.context() as patched:
        patched.setattr(ClaudeSDKClient, "connect", record)
        if not relay_code:
            patched.setattr(ClaudeAgentSession, "_start_credit_relay", no_relay)
        asyncio.run(scenario())
    [env] = spawned
    return env


def test_the_switch_gives_the_cli_the_environment_it_had_without_the_relay(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    library = tmp_path / "libproc_dumpable.so"
    library.touch()
    monkeypatch.setenv("CURIE_PROC_DUMPABLE_PRELOAD", str(library))
    monkeypatch.setenv("ANTHROPIC_BASE_URL", "https://openrouter.ai/api")
    monkeypatch.setenv("ANTHROPIC_API_KEY", "sk-or-placeholder")
    for name in credit_retry._CUSTOM_NETWORK_ENV:
        monkeypatch.delenv(name, raising=False)
        monkeypatch.delenv(name.upper(), raising=False)

    monkeypatch.delenv("CURIE_CREDIT_RETRY", raising=False)
    before = _cli_env(monkeypatch, relay_code=False)
    on = _cli_env(monkeypatch)
    monkeypatch.setenv("CURIE_CREDIT_RETRY", "false")
    off = _cli_env(monkeypatch)

    assert off == before
    assert off["ANTHROPIC_BASE_URL"] == "https://openrouter.ai/api"
    changed = {name for name in on.keys() | off.keys() if on.get(name) != off.get(name)}
    assert changed == {"ANTHROPIC_BASE_URL"}
    assert on["ANTHROPIC_BASE_URL"].startswith("http://127.0.0.1:")


def test_an_aborted_session_stops_its_relay() -> None:
    """abort() leaves the runner process alive, so the port must not stay open."""

    async def scenario() -> None:
        session = ClaudeAgentSession(ClaudeAgentOptions())
        await session._start_credit_relay({"ANTHROPIC_BASE_URL": "https://openrouter.ai/api"})
        url = session._options.env["ANTHROPIC_BASE_URL"]
        await session.abort()
        async with aiohttp.ClientSession() as client, client.get(url):
            pass

    with pytest.raises(aiohttp.ClientConnectorError):
        asyncio.run(scenario())
