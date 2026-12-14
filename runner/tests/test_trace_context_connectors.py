"""Turn trace context follows each request on a reused connector session."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import anyio
from aci_protocol import Event
from aiohttp import web
from aiohttp.test_utils import TestServer
from curie_connector_proxy import caller
from curie_connector_proxy import server as proxy_server
from curie_runner.fake import FakeModelSession
from curie_runner.mcp_header_channel import HostedHeaderRelay
from curie_runner.mcp_tool_capability import server_streams
from curie_runner.otel import RunTracer
from curie_runner.session import SessionRunner
from curie_runner.side_effects import SideEffectClassifier
from curie_runner.turn_correlation import TurnCorrelation
from mcp import ClientSession
from mcp.shared.message import ClientMessageMetadata, SessionMessage
from mcp.types import JSONRPCRequest
from opentelemetry.context import Context, attach, detach
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.trace.propagation.tracecontext import TraceContextTextMapPropagator


def test_serialized_overlapping_turns_reuse_connector_session() -> None:
    async def scenario() -> None:
        traces = ["1" * 32, "2" * 32]
        seen: list[tuple[str, str | None, str | None]] = []
        expected: list[dict[str, str]] = []
        first_call = anyio.Event()
        release = anyio.Event()
        second_started = anyio.Event()
        stop = anyio.Event()
        finished = [anyio.Event(), anyio.Event()]
        send, incoming = anyio.create_memory_object_stream[SessionMessage](8)
        outgoing, receive = anyio.create_memory_object_stream[SessionMessage](8)

        async def connector(request: web.Request) -> web.StreamResponse:
            if request.method == "GET":
                response = web.StreamResponse(headers={"Content-Type": "text/event-stream"})
                await response.prepare(request)
                await stop.wait()
                return response
            if request.method == "DELETE":
                return web.Response(status=204)
            body = await request.json()
            method = body["method"]
            seen.append(
                (method, request.headers.get("traceparent"), request.headers.get("tracestate"))
            )
            if method == "initialize":
                return web.json_response(
                    {
                        "jsonrpc": "2.0",
                        "id": body["id"],
                        "result": {
                            "protocolVersion": "2025-06-18",
                            "capabilities": {},
                            "serverInfo": {"name": "fake", "version": "0"},
                        },
                    },
                    headers={"mcp-session-id": "one-session"},
                )
            if method == "tools/call":
                return web.json_response(
                    {
                        "jsonrpc": "2.0",
                        "id": body["id"],
                        "result": {
                            "content": [{"type": "text", "text": "ok"}],
                        },
                    }
                )
            return web.Response(status=202)

        async def exchange(method: str, number: int) -> None:
            params: dict[str, Any] = {"name": "lookup", "arguments": {}}
            if method == "initialize":
                params = {
                    "protocolVersion": "2025-06-18",
                    "capabilities": {},
                    "clientInfo": {"name": "test", "version": "0"},
                }
            await send.send(
                SessionMessage(
                    JSONRPCRequest.model_validate(
                        {
                            "jsonrpc": "2.0",
                            "id": number,
                            "method": method,
                            "params": params,
                        }
                    ),
                    metadata=ClientMessageMetadata(headers={"traceparent": "client-value"}),
                )
            )
            with anyio.fail_after(10):
                response = await receive.receive()
            assert response.message.id == number

        class Model(FakeModelSession):
            async def receive_turn(self):
                n = len(self.queries)
                carrier: dict[str, str] = {}
                TraceContextTextMapPropagator().inject(carrier)
                expected.append(carrier)
                if n == 1:
                    await exchange("initialize", 1)
                await exchange("tools/call", n + 1)
                if n == 1:
                    first_call.set()
                    await release.wait()
                async for item in super().receive_turn():
                    yield item

        app = web.Application()
        app.router.add_route("*", "/mcp", connector)
        server = TestServer(app)
        await server.start_server()
        vectors = json.loads(
            (
                Path(__file__).resolve().parents[2]
                / "tests"
                / "vectors"
                / "connector-caller-token.json"
            ).read_text()
        )
        vector = next(v for v in vectors["vectors"] if v["name"] == "a_plain_agent_name")
        proxy = TestServer(
            proxy_server.make_app(
                proxy_server.ProxyConfig(
                    listen_port=8480,
                    upstream_port=server.port,
                    public_keys=(caller.public_key(vector["public"]),),
                    admits=frozenset({"acme-dev"}),
                ),
                clock=lambda: int(vector["exp"]) - 10,
            )
        )
        await proxy.start_server()
        holder = TurnCorrelation()
        relay = HostedHeaderRelay(
            "acme",
            {
                "type": "http",
                "url": str(proxy.make_url("/mcp")),
                "headers": {"X-Curie-Caller": vector["minted"], "traceparent": "client-value"},
            },
            protected_headers=(),
            turn=holder,
        )
        model = Model()
        runner = SessionRunner(
            max_usd_per_day=None,
            held_secrets=frozenset(),
            session_factory=lambda: model,
            ceiling=0,
            tracer=RunTracer(TracerProvider()),
            classifier=SideEffectClassifier(),
            trace_name="test",
            turn_correlation=holder,
        )
        propagator = TraceContextTextMapPropagator()

        async def turn(index: int) -> None:
            parent = propagator.extract(
                {
                    "traceparent": f"00-{traces[index]}-{'3' * 16}-01",
                    "tracestate": f"vendor=value{index}",
                },
                context=Context(),
            )
            event = Event(type="message", text="hello", user="U", ts=str(index))
            if index == 1:
                second_started.set()
            async for _ in runner.run_turn(event, parent=parent):
                pass
            finished[index].set()

        try:
            async with anyio.create_task_group() as group:
                group.start_soon(relay.run, incoming, outgoing)
                group.start_soon(turn, 0)
                with anyio.fail_after(10):
                    await first_call.wait()
                group.start_soon(turn, 1)
                await second_started.wait()
                release.set()
                with anyio.fail_after(10):
                    await finished[0].wait()
                    await finished[1].wait()
                    await exchange("tools/call", 4)
                group.cancel_scope.cancel()
        finally:
            stop.set()
            await proxy.close()
            await server.close()
        calls = [entry for entry in seen if entry[0] == "tools/call"]
        assert len(calls) == 3
        for index, (_, parent, state) in enumerate(calls[:2]):
            assert parent is not None and parent.split("-")[1] == traces[index]
            assert state == f"vendor=value{index}"
            assert parent == expected[index]["traceparent"]
            assert state == expected[index]["tracestate"]
        assert len([entry for entry in seen if entry[0] == "initialize"]) == 1
        assert calls[2][1:] == (None, None)

    anyio.run(scenario)


def test_probe_requests_use_the_current_context_each_time() -> None:
    async def scenario() -> None:
        observed: list[tuple[str | None, str | None]] = []

        async def handler(request: web.Request) -> web.Response:
            if request.method == "DELETE":
                return web.Response(status=204)
            body = await request.json()
            observed.append((request.headers.get("traceparent"), request.headers.get("tracestate")))
            if "id" not in body:
                return web.Response(status=202)
            result = (
                {
                    "protocolVersion": "2025-06-18",
                    "capabilities": {},
                    "serverInfo": {"name": "fake", "version": "0"},
                }
                if body["method"] == "initialize"
                else {"tools": []}
            )
            return web.json_response(
                {"jsonrpc": "2.0", "id": body["id"], "result": result},
                headers={"mcp-session-id": "probe-session"},
            )

        app = web.Application()
        app.router.add_post("/mcp", handler)
        app.router.add_delete("/mcp", handler)
        server = TestServer(app)
        await server.start_server()
        propagator = TraceContextTextMapPropagator()
        try:
            for digit in ("1", "2", ""):
                start = len(observed)
                if digit:
                    parent = propagator.extract(
                        {
                            "traceparent": f"00-{digit * 32}-{'3' * 16}-01",
                            "tracestate": f"vendor=value{digit}",
                        },
                        context=Context(),
                    )
                else:
                    parent = Context()
                token = attach(parent)
                try:
                    async with server_streams(
                        {
                            "type": "http",
                            "url": str(server.make_url("/mcp")),
                            "headers": {
                                "X-Curie-Caller": "synthetic",
                                "traceparent": "client-value",
                            },
                        },
                        plugin_dir=None,
                        inherited_env={},
                    ) as (read, write):
                        async with ClientSession(read, write) as client:
                            await client.initialize()
                            await client.list_tools()
                finally:
                    detach(token)
                expected = (
                    (f"00-{digit * 32}-{'3' * 16}-01", f"vendor=value{digit}")
                    if digit
                    else (None, None)
                )
                assert len(observed[start:]) >= 2
                assert all(item == expected for item in observed[start:])
        finally:
            await server.close()

    anyio.run(scenario)
