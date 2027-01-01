"""A hosted connector receives the turn id on each call, not from boot.

The relay's HTTP client stays up across turns. The id is read when the
request is sent.
"""

from __future__ import annotations

from types import SimpleNamespace
from typing import Any

import anyio
from aiohttp import web
from aiohttp.test_utils import TestServer
from curie_internal.turn_correlation import TURN_ID_HEADER
from curie_runner.budget import ModelCallUsage
from curie_runner.mcp_header_channel import HostedHeaderRelay
from curie_runner.turn_correlation import TurnCorrelation
from mcp.shared.message import SessionMessage
from mcp.types import JSONRPCRequest

_PROTOCOL = "2025-06-18"
_FIRST = "11111111-1111-4111-8111-111111111111"
_SECOND = "22222222-2222-4222-8222-222222222222"


def _request(method: str, request_id: int) -> SessionMessage:
    body: dict[str, Any] = {"jsonrpc": "2.0", "id": request_id, "method": method}
    if method == "initialize":
        body["params"] = {
            "protocolVersion": _PROTOCOL,
            "capabilities": {},
            "clientInfo": {"name": "curie-test", "version": "0"},
        }
    elif method == "tools/call":
        body["params"] = {"name": "lookup", "arguments": {}}
    return SessionMessage(JSONRPCRequest.model_validate(body))


def test_a_turn_without_a_result_keeps_the_final_counts_of_each_call() -> None:
    holder = TurnCorrelation()
    holder.open({TURN_ID_HEADER: _FIRST})
    for usage in ({"input_tokens": 9, "output_tokens": 1}, {"output_tokens": 300}, {}):
        holder.observe(ModelCallUsage("msg_1", "model-PLACEHOLDER", usage, subagent=False))
    holder.close()
    assert holder.take_usage() == {
        "input_tokens": 9,
        "cached_input_tokens": 0,
        "cache_write_tokens": 0,
        "output_tokens": 300,
        "model_id": "model-PLACEHOLDER",
    }


def test_an_abandoned_turns_counts_are_not_charged_to_the_next_turn() -> None:
    def result(output: int) -> SimpleNamespace:
        return SimpleNamespace(model_usage={"model-PLACEHOLDER": {"outputTokens": output}})

    async def go() -> list[int]:
        holder = TurnCorrelation()
        holder.open({TURN_ID_HEADER: _FIRST})
        holder.observe(
            ModelCallUsage("msg_1", "model-PLACEHOLDER", {"output_tokens": 1200}, subagent=False)
        )
        holder.close()
        first = holder.take_usage()
        holder.open({TURN_ID_HEADER: _SECOND})
        holder.absorb(result(1200))
        await holder.report(result(1400), "model-PLACEHOLDER")
        holder.close()
        second = holder.take_usage()
        assert first is not None and second is not None
        return [first["output_tokens"], second["output_tokens"]]

    assert anyio.run(go) == [1200, 200]


def test_hosted_connector_calls_carry_the_open_turn_id() -> None:
    async def scenario() -> list[tuple[str, str | None]]:
        send_seen, receive_seen = anyio.create_memory_object_stream[tuple[str, str | None]](20)
        stop = anyio.Event()

        async def handler(request: web.Request) -> web.StreamResponse:
            if request.method == "GET":
                response = web.StreamResponse(
                    status=200, headers={"Content-Type": "text/event-stream"}
                )
                await response.prepare(request)
                await stop.wait()
                return response
            if request.method == "DELETE":
                return web.Response(status=204)
            payload = await request.json()
            method = payload.get("method")
            if request.method == "POST" and isinstance(method, str):
                send_seen.send_nowait((method, request.headers.get(TURN_ID_HEADER)))
            if method == "initialize":
                return web.json_response(
                    {
                        "jsonrpc": "2.0",
                        "id": payload.get("id"),
                        "result": {
                            "protocolVersion": _PROTOCOL,
                            "capabilities": {},
                            "serverInfo": {"name": "fake", "version": "0"},
                        },
                    },
                    headers={"mcp-session-id": "session-1"},
                )
            if method == "tools/call":
                return web.json_response(
                    {
                        "jsonrpc": "2.0",
                        "id": payload.get("id"),
                        "result": {"content": [{"type": "text", "text": "ok"}]},
                    }
                )
            return web.Response(status=202)

        app = web.Application()
        app.router.add_route("*", "/mcp", handler)
        server = TestServer(app)
        await server.start_server()
        url = str(server.make_url("/mcp"))
        holder = TurnCorrelation()
        seen: list[tuple[str, str | None]] = []
        try:
            await _exchange(
                holder,
                url,
                {TURN_ID_HEADER: _FIRST},
                [_request("initialize", 1), _request("tools/call", 2)],
                receive_seen,
                seen,
            )
            await _exchange(
                holder,
                url,
                {TURN_ID_HEADER: _SECOND},
                [_request("initialize", 3), _request("tools/call", 4)],
                receive_seen,
                seen,
            )
            await _exchange(
                holder, url, None, [_request("initialize", 5)], receive_seen, seen
            )
        finally:
            stop.set()
            await server.close()
            await send_seen.aclose()
        return seen

    seen = anyio.run(scenario)
    assert ("initialize", _FIRST) in seen
    assert ("tools/call", _FIRST) in seen
    assert ("initialize", _SECOND) in seen
    assert ("tools/call", _SECOND) in seen
    assert ("initialize", None) in seen
    assert _FIRST != _SECOND


async def _exchange(
    holder: TurnCorrelation,
    url: str,
    headers: dict[str, str] | None,
    messages: list[SessionMessage],
    receive_seen: anyio.abc.ObjectReceiveStream[tuple[str, str | None]],
    seen: list[tuple[str, str | None]],
) -> None:
    if headers is None:
        holder.close()
    else:
        holder.open(headers)
    relay = HostedHeaderRelay(
        "reviewer",
        {"type": "http", "url": url, "headers": {"X-Curie-Caller": "cct.test"}},
        protected_headers=(),
        turn=holder,
    )
    send, receive = anyio.create_memory_object_stream[SessionMessage](8)
    cli_send, cli_receive = anyio.create_memory_object_stream[SessionMessage](8)

    async def drain() -> None:
        async with cli_receive:
            async for _item in cli_receive:
                pass

    async with anyio.create_task_group() as tasks:
        tasks.start_soon(relay.run, receive, cli_send)
        tasks.start_soon(drain)
        async with send:
            for message in messages:
                await send.send(message)
                with anyio.fail_after(10):
                    seen.append(await receive_seen.receive())
        tasks.cancel_scope.cancel()
