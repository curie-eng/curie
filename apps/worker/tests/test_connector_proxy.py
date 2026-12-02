"""The caller proxy in front of each hosted connector (ADR-0168 decision 7).

Driven over real sockets: a real aiohttp upstream stands in for the connector
server, so what reaches the server, and what never does, is observed rather
than assumed. The refusal shape is frozen in
tests/vectors/connector-caller-refusal.json, which the runner reads too.
"""

from __future__ import annotations

import asyncio
import base64
import gzip
import json
import logging
import socket
import subprocess
import sys
import time
import uuid
from collections.abc import AsyncIterator, Callable, Coroutine
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any

import aiohttp
import pytest
from aiohttp import web
from aiohttp.test_utils import TestServer
from curie_connector_proxy import __main__ as proxy_main
from curie_connector_proxy import caller, server
from curie_test_support.static_shell import wait_until

_ROOT = Path(__file__).resolve().parents[3]
_TOKENS = json.loads(
    (_ROOT / "tests" / "vectors" / "connector-caller-token.json").read_text(encoding="utf-8")
)
_REFUSAL = json.loads(
    (_ROOT / "tests" / "vectors" / "connector-caller-refusal.json").read_text(encoding="utf-8")
)
_VECTOR = next(v for v in _TOKENS["vectors"] if v["name"] == "a_plain_agent_name")
_TOKEN = str(_VECTOR["minted"])
_BEFORE_EXPIRY = int(_VECTOR["exp"]) - 10
_GRANT_SEED = base64.b64encode(bytes(range(32))).decode()
_GATED_TOOLS = ("github/merge_pull_request",)
_CONNECTOR = "github"
_MERGE_CALL = (
    b'{"jsonrpc":"2.0","id":1,"method":"tools/call",'
    b'"params":{"name":"merge_pull_request","arguments":{"n":1}}}'
)


def _canonical(arguments: dict[str, Any]) -> str:
    return json.dumps(arguments, sort_keys=True, separators=(",", ":"), ensure_ascii=False)


class MemoryGrantStore:
    """Shared stand-in for the grant spend. True only the first time a jti is spent."""

    def __init__(self) -> None:
        self._spent: set[str] = set()

    def spend(self, jti: str, ttl: int) -> bool:
        del ttl
        if jti in self._spent:
            return False
        self._spent.add(jti)
        return True


def _grant_required_body() -> dict[str, Any]:
    return next(v["body"] for v in _REFUSAL["vectors"] if v["refusal"] == "grant_required")


def _mint_grant(tool: str, arguments: dict[str, Any], *, jti: str) -> str:
    from curie_worker.connector_grant import mint

    token = mint(
        _GRANT_SEED,
        agent="acme-dev",
        connector=_CONNECTOR,
        tool=tool,
        args=_canonical(arguments),
        exp=int(_VECTOR["exp"]),
        jti=jti,
    )
    prefix, _payload, _signature = token.split(".")
    assert prefix == "ccg"
    return token


def _config(
    upstream_port: int,
    *,
    admits: frozenset[str] = frozenset({"acme-dev"}),
    gated_tools: tuple[str, ...] = (),
    connector: str = "",
    grant_store: Any | None = None,
    routes: tuple[server.RouteConfig, ...] = (),
) -> server.ProxyConfig:
    # Only the grant tests pass these. An empty gate must keep today's constructor
    # call, or every existing refusal would fail before its own reason.
    extra: dict[str, Any] = {}
    if gated_tools:
        extra["gated_tools"] = gated_tools
    if connector:
        extra["connector"] = connector
    if grant_store is not None:
        extra["grant_store"] = grant_store
    if routes:
        extra["routes"] = routes
    return server.ProxyConfig(
        listen_port=8480,
        upstream_port=upstream_port,
        public_keys=(caller.public_key(str(_VECTOR["public"])),),
        admits=admits,
        **extra,
    )


class _Upstream:
    """A connector server that records every request it is sent."""

    def __init__(self) -> None:
        self.seen: list[dict[str, Any]] = []
        self.stream_closed = asyncio.Event()
        self.app = web.Application()
        self.app.router.add_get("/stream", self._stream)
        self.app.router.add_route("*", "/{tail:.*}", self._echo)

    async def _echo(self, request: web.Request) -> web.Response:
        self.seen.append(
            {
                "method": request.method,
                "path_qs": request.raw_path,
                "headers": request.headers.copy(),
                "body": await request.read(),
            }
        )
        return web.Response(
            status=201,
            body=b'{"ok":true}',
            content_type="application/json",
            headers={"Mcp-Session-Id": "session-1"},
        )

    async def _stream(self, request: web.Request) -> web.StreamResponse:
        self.seen.append(
            {"method": "GET", "path_qs": request.raw_path, "headers": request.headers.copy()}
        )
        response = web.StreamResponse(headers={"Content-Type": "text/event-stream"})
        await response.prepare(request)
        await response.write(b"data: first\n\n")
        try:
            await asyncio.sleep(30)
        finally:
            self.stream_closed.set()
        return response


@asynccontextmanager
async def _serving(
    *,
    admits: frozenset[str] = frozenset({"acme-dev"}),
    clock: float = _BEFORE_EXPIRY,
    upstream_port: int | None = None,
    gated_tools: tuple[str, ...] = (),
    connector: str = "",
    grant_store: Any | None = None,
    routes: tuple[server.RouteConfig, ...] = (),
) -> AsyncIterator[tuple[_Upstream, TestServer]]:
    upstream = _Upstream()
    upstream_server = TestServer(upstream.app, handler_cancellation=True)
    # The stand-in server keeps what it was sent as sent, so a body the proxy
    # altered on the way cannot be decoded back into looking unchanged. Handler
    # options reach aiohttp through start_server; TestServer() drops them.
    await upstream_server.start_server(auto_decompress=False)
    proxy = TestServer(
        server.make_app(
            _config(
                upstream_port or upstream_server.port or 0,
                admits=admits,
                gated_tools=gated_tools,
                connector=connector,
                grant_store=grant_store,
                routes=routes,
            ),
            clock=lambda: clock,
        ),
        handler_cancellation=True,
    )
    await proxy.start_server()
    try:
        yield upstream, proxy
    finally:
        await proxy.close()
        await upstream_server.close()


def _run(body: Callable[[], Coroutine[Any, Any, None]]) -> None:
    asyncio.run(body())


# @spec ADR-0168 d7
def test_the_refusal_vector_carries_only_known_keys() -> None:
    assert set(_REFUSAL) == {
        "comment",
        "header",
        "status",
        "content_type",
        "unpaired",
        "vectors",
        "principal_refusals",
    }
    unpaired = _REFUSAL["unpaired"]
    assert set(unpaired) == {"why", "token", "refusal"}
    assert unpaired["refusal"] == caller.INVALID
    assert [v["refusal"] for v in _REFUSAL["vectors"]] == list(caller.REFUSALS)
    assert caller.REFUSALS[-1] == caller.GRANT_REQUIRED == "grant_required"
    assert server.GRANT_HEADER == "X-Curie-Connector-Grant"
    for vector in _REFUSAL["vectors"]:
        assert set(vector) == {"refusal", "body"}
    assert _REFUSAL["header"] == caller.HEADER
    assert _REFUSAL["status"] == server.REFUSAL_STATUS
    principal_refusals = _REFUSAL["principal_refusals"]
    for entry in principal_refusals:
        assert set(entry) == {"name", "why", "token", "refusal"}, entry.get("name")
        # Each names a refusal whose body the corpus already freezes.
        assert entry["refusal"] in caller.REFUSALS, entry["name"]
    refused_as = {entry["refusal"] for entry in principal_refusals}
    assert {caller.INVALID, caller.NOT_ADMITTED} <= refused_as
    assert len({entry["name"] for entry in principal_refusals}) == len(principal_refusals)


# @spec ADR-0168 d7
@pytest.mark.parametrize("vector", _REFUSAL["vectors"], ids=lambda v: v["refusal"])
def test_each_refusal_answers_the_frozen_body_and_never_reaches_the_server(
    vector: dict[str, Any],
) -> None:
    refusal = vector["refusal"]
    headers = {} if refusal == caller.MISSING else {caller.HEADER: _TOKEN}
    if refusal == caller.INVALID:
        headers = {caller.HEADER: "cct.not.valid"}
    # An empty gate does not refuse, and {"x": 1} is not a tools/call, so this
    # refusal is armed only by a gated tools/call with no grant header.
    gated = refusal == "grant_required"

    async def go() -> None:
        async with _serving(
            admits=frozenset({"someone-else"})
            if refusal == caller.NOT_ADMITTED
            else frozenset({"acme-dev"}),
            clock=int(_VECTOR["exp"]) if refusal == caller.EXPIRED else _BEFORE_EXPIRY,
            gated_tools=_GATED_TOOLS if gated else (),
            connector=_CONNECTOR if gated else "",
        ) as (upstream, proxy):
            async with aiohttp.ClientSession() as client:
                if gated:
                    posted = client.post(
                        proxy.make_url("/mcp"),
                        data=_MERGE_CALL,
                        headers={**headers, "Content-Type": "application/json"},
                    )
                else:
                    posted = client.post(proxy.make_url("/mcp"), json={"x": 1}, headers=headers)
                async with posted as answer:
                    assert answer.status == _REFUSAL["status"]
                    assert answer.content_type == _REFUSAL["content_type"]
                    # A 401 challenge sends the bundled CLI into OAuth discovery
                    # against the connector; a refusal is not a login prompt.
                    assert "WWW-Authenticate" not in answer.headers
                    assert await answer.json() == vector["body"]
            assert upstream.seen == []

    _run(go)


# @spec ADR-0168 d7
def test_an_admitted_request_reaches_the_server_unchanged_except_the_token() -> None:
    async def go() -> None:
        async with _serving() as (upstream, proxy):
            async with aiohttp.ClientSession() as client:
                async with client.post(
                    proxy.make_url("/mcp?x=1&y=a%20b%26c"),
                    data=b'{"jsonrpc":"2.0","id":1,"method":"initialize"}',
                    headers={
                        caller.HEADER: _TOKEN,
                        "Authorization": "Bearer example-connector-credential",
                        "Mcp-Session-Id": "session-0",
                        "Content-Type": "application/json",
                    },
                ) as answer:
                    assert answer.status == 201
                    assert answer.headers["Mcp-Session-Id"] == "session-1"
                    assert await answer.read() == b'{"ok":true}'
            [seen] = upstream.seen
            assert seen["method"] == "POST"
            assert seen["path_qs"] == "/mcp?x=1&y=a%20b%26c"
            assert seen["body"] == b'{"jsonrpc":"2.0","id":1,"method":"initialize"}'
            assert caller.HEADER not in seen["headers"]
            assert seen["headers"][caller.AGENT_HEADER] == "acme-dev"
            assert caller.RUN_HEADER not in seen["headers"]
            assert caller.WORK_ITEM_HEADER not in seen["headers"]
            assert seen["headers"]["Authorization"] == "Bearer example-connector-credential"
            assert seen["headers"]["Mcp-Session-Id"] == "session-0"
            # The Host the sandbox dialled, which is what a server's
            # allowed-hosts list names; never the loopback address.
            assert seen["headers"]["Host"] == f"{proxy.host}:{proxy.port}"

    _run(go)


# @spec ADR-0178 d5
def test_a_run_token_sets_identity_headers_and_drops_forged_ones() -> None:
    run_vector = next(v for v in _TOKENS["vectors"] if v["name"] == "a_work_item_run")

    async def go() -> None:
        async with _serving() as (upstream, proxy):
            async with aiohttp.ClientSession() as client:
                async with client.post(
                    proxy.make_url("/mcp"),
                    data=b"{}",
                    headers={
                        caller.HEADER: str(run_vector["minted"]),
                        caller.RUN_HEADER: "forged-run",
                        caller.WORK_ITEM_HEADER: "forged-item",
                        caller.AGENT_HEADER: "forged-agent",
                    },
                ) as answer:
                    assert answer.status == 201
            [seen] = upstream.seen
            assert seen["headers"][caller.AGENT_HEADER] == "acme-dev"
            assert seen["headers"][caller.RUN_HEADER] == run_vector["run"]
            assert seen["headers"][caller.WORK_ITEM_HEADER] == run_vector["work_item"]
            assert caller.HEADER not in seen["headers"]
            assert "forged-run" not in seen["headers"].values()

    _run(go)


def _body_for(refusal: str) -> dict[str, Any]:
    return next(v["body"] for v in _REFUSAL["vectors"] if v["refusal"] == refusal)


# @spec CONNECTOR-REQUESTER-2
@pytest.mark.parametrize("entry", _REFUSAL["principal_refusals"], ids=lambda e: e["name"])
def test_a_principal_refusal_answers_the_frozen_body_and_never_reaches_the_server(
    entry: dict[str, Any],
) -> None:
    # A requester never changes a refusal or its body: the same 403 and the
    # same JSON-RPC error as an agent-only token refused for the same reason.
    async def go() -> None:
        async with _serving() as (upstream, proxy):
            async with aiohttp.ClientSession() as client:
                async with client.post(
                    proxy.make_url("/mcp"),
                    json={"x": 1},
                    headers={caller.HEADER: str(entry["token"])},
                ) as answer:
                    assert answer.status == _REFUSAL["status"]
                    assert answer.content_type == _REFUSAL["content_type"]
                    assert "WWW-Authenticate" not in answer.headers
                    assert await answer.json() == _body_for(entry["refusal"])
            assert upstream.seen == []

    _run(go)


_FORGED = _TOKENS["forged_principal_headers"]
_FORGED_CCT = [case for case in _FORGED["cases"] if case["token_kind"] == "cct"]


def _no_principal_header(headers: Any) -> bool:
    """No copy of the principal header, in any letter case."""

    wanted = str(_FORGED["header"]).lower()
    return all(name.lower() != wanted for name in headers)


_HEADER_CASES: list[dict[str, Any]] = _TOKENS["principal_headers"]["cases"]
_HEADER_BY_NAME = {str(c["name"]): c for c in _HEADER_CASES}
_HUMAN_HEADER = str(_HEADER_BY_NAME["the_human_requester_header"]["header"])
_HUMAN_VECTOR = next(v for v in _TOKENS["vectors"] if v["name"] == "a_human_requester")
_HUMAN_TOKEN = str(_HUMAN_VECTOR["minted"])


def _header_for(principal: dict[str, Any]) -> str:
    """The corpus header for a principal: the one value the proxy may set for it."""

    return str(next(c["header"] for c in _HEADER_CASES if c["principal"] == principal))


def _principal_copies(headers: Any) -> list[str]:
    """Every principal header value the connector received, in any letter case."""

    wanted = caller.PRINCIPAL_HEADER.lower()
    return [value for name, value in headers.items() if name.lower() == wanted]


# @spec CONNECTOR-REQUESTER-4
def test_the_forged_principal_cases_cover_the_caller_path() -> None:
    assert _FORGED["header"] == caller.PRINCIPAL_HEADER
    assert _FORGED_CCT
    assert any(len(case["inbound"]) > 1 for case in _FORGED_CCT)
    for case in _FORGED_CCT:
        assert set(case) == {"name", "why", "token_kind", "inbound"}


# @spec CONNECTOR-REQUESTER-4
@pytest.mark.parametrize("case", _FORGED_CCT, ids=lambda c: c["name"])
def test_a_forged_principal_header_is_stripped_and_the_caller_still_admitted(
    case: dict[str, Any],
) -> None:
    inbound = [(str(name), str(value)) for name, value in case["inbound"]]

    async def go() -> None:
        async with _serving() as (upstream, proxy):
            async with aiohttp.ClientSession() as client:
                async with client.post(
                    proxy.make_url("/mcp"),
                    data=b"{}",
                    headers=[(caller.HEADER, _TOKEN), *inbound],
                ) as answer:
                    # Liveness: a forged header is dropped, not a refusal.
                    assert answer.status == 201
            [seen] = upstream.seen
            assert _no_principal_header(seen["headers"])
            assert seen["headers"].getall(caller.PRINCIPAL_HEADER, []) == []
            for _name, value in inbound:
                assert value not in seen["headers"].values()
            assert seen["headers"][caller.AGENT_HEADER] == "acme-dev"
            assert caller.HEADER not in seen["headers"]

    _run(go)


# @spec CONNECTOR-REQUESTER-2
@pytest.mark.parametrize("name", ["a_human_requester", "the_same_requester_on_a_work_item_run"])
def test_a_principal_bearing_token_is_admitted_with_its_agent_headers(name: str) -> None:
    vector = next(v for v in _TOKENS["vectors"] if v["name"] == name)
    assert vector["public"] == _VECTOR["public"]

    async def go() -> None:
        async with _serving() as (upstream, proxy):
            async with aiohttp.ClientSession() as client:
                async with client.post(
                    proxy.make_url("/mcp"),
                    data=b"{}",
                    headers={caller.HEADER: str(vector["minted"])},
                ) as answer:
                    assert answer.status == 201
            [seen] = upstream.seen
            assert seen["headers"][caller.AGENT_HEADER] == "acme-dev"
            if "run" in vector:
                assert seen["headers"][caller.RUN_HEADER] == vector["run"]
                assert seen["headers"][caller.WORK_ITEM_HEADER] == vector["work_item"]
            assert caller.HEADER not in seen["headers"]
            # The bearer never reaches the connector, and neither does its
            # signed payload.
            forwarded = "\n".join(seen["headers"].values())
            assert str(vector["minted"]).split(".")[1] not in forwarded
            # ADR 0270 decision 4: the proxy sets exactly one principal header
            # from the verified claim, and a connector reads the signed human back.
            expected = _header_for(vector["principal"])
            assert _principal_copies(seen["headers"]) == [expected]
            assert caller.read_principal_header(expected) == caller.Principal(**vector["principal"])

    _run(go)


# @spec ADR-0178 d1
def test_an_unpaired_run_claim_is_the_invalid_refusal() -> None:
    unpaired = _REFUSAL["unpaired"]
    invalid = next(v["body"] for v in _REFUSAL["vectors"] if v["refusal"] == caller.INVALID)

    async def go() -> None:
        async with _serving() as (upstream, proxy):
            async with aiohttp.ClientSession() as client:
                async with client.post(
                    proxy.make_url("/mcp"),
                    data=b"{}",
                    headers={caller.HEADER: str(unpaired["token"])},
                ) as answer:
                    assert answer.status == _REFUSAL["status"]
                    assert await answer.json() == invalid
            assert upstream.seen == []

    _run(go)


# @spec ADR-0168 d7
@pytest.mark.parametrize(
    ("method", "path"),
    [
        ("GET", "/.well-known/oauth-protected-resource/mcp"),
        ("GET", "/.well-known/oauth-authorization-server"),
        ("GET", "/.well-known/openid-configuration"),
        ("POST", "/register"),
    ],
)
def test_oauth_discovery_paths_are_checked_like_any_other(method: str, path: str) -> None:
    async def go() -> None:
        async with _serving() as (upstream, proxy):
            async with aiohttp.ClientSession() as client:
                async with client.request(method, proxy.make_url(path)) as refused:
                    assert refused.status == server.REFUSAL_STATUS
                assert upstream.seen == []
                async with client.request(
                    method, proxy.make_url(path), headers={caller.HEADER: _TOKEN}
                ) as admitted:
                    assert admitted.status == 201
            assert [s["path_qs"] for s in upstream.seen] == [path]
            assert caller.HEADER not in upstream.seen[0]["headers"]

    _run(go)


# @spec ADR-0168 d7
def test_two_caller_headers_are_invalid() -> None:
    async def go() -> None:
        async with _serving() as (upstream, proxy):
            async with aiohttp.ClientSession() as client:
                async with client.get(
                    proxy.make_url("/mcp"),
                    headers=[(caller.HEADER, _TOKEN), (caller.HEADER, _TOKEN)],
                ) as answer:
                    assert answer.status == server.REFUSAL_STATUS
                    body = await answer.json()
                    assert body["error"]["data"] == {"curie_caller": caller.INVALID}
            assert upstream.seen == []

    _run(go)


# @spec ADR-0168 d7
def test_the_forwarding_client_adds_no_header_the_caller_did_not_send() -> None:
    async def go() -> None:
        async with _serving() as (upstream, proxy):
            async with aiohttp.ClientSession(
                skip_auto_headers=("Accept", "Accept-Encoding", "User-Agent")
            ) as client:
                async with client.get(
                    proxy.make_url("/mcp"), headers={caller.HEADER: _TOKEN}
                ) as answer:
                    assert answer.status == 201
            [seen] = upstream.seen
            # The caller sent none of these; the proxy's own client must not
            # invent them on the hop to the server, or a caller that never
            # asked for a compressed body gets one anyway.
            for name in ("Accept", "Accept-Encoding", "User-Agent"):
                assert name not in seen["headers"]

    _run(go)


# @spec ADR-0168 d7
def test_a_path_with_an_encoded_newline_gets_the_refusal_not_a_404() -> None:
    async def go() -> None:
        async with _serving() as (upstream, proxy):
            async with aiohttp.ClientSession() as client:
                async with client.get(proxy.make_url("/foo%0Abar")) as answer:
                    assert answer.status == server.REFUSAL_STATUS
                    assert answer.content_type == _REFUSAL["content_type"]
                    expected = next(
                        v["body"] for v in _REFUSAL["vectors"] if v["refusal"] == caller.MISSING
                    )
                    assert await answer.json() == expected
            # The server is never contacted, encoded newline or not.
            assert upstream.seen == []

    _run(go)


# @spec ADR-0168 d7
def test_a_connection_header_naming_host_does_not_drop_it() -> None:
    async def go() -> None:
        async with _serving() as (upstream, proxy):
            async with aiohttp.ClientSession() as client:
                async with client.get(
                    proxy.make_url("/mcp"),
                    headers={caller.HEADER: _TOKEN, "Connection": "Host"},
                ) as answer:
                    assert answer.status == 201
            [seen] = upstream.seen
            # Host is never hop-by-hop, whatever a caller's Connection header
            # names; the server still reads the address the sandbox dialled.
            assert seen["headers"]["Host"] == f"{proxy.host}:{proxy.port}"

    _run(go)


# @spec ADR-0168 d7
def test_hop_by_hop_headers_stop_at_the_proxy() -> None:
    async def go() -> None:
        async with _serving() as (upstream, proxy):
            async with aiohttp.ClientSession() as client:
                async with client.get(
                    proxy.make_url("/mcp"),
                    headers={
                        caller.HEADER: _TOKEN,
                        "Connection": "keep-alive, X-Hop",
                        "X-Hop": "dropped",
                        "Proxy-Authorization": "Basic dropped",
                        "X-Kept": "kept",
                    },
                ) as answer:
                    assert answer.status == 201
            headers = upstream.seen[0]["headers"]
            assert "X-Hop" not in headers
            assert "Proxy-Authorization" not in headers
            assert headers["X-Kept"] == "kept"

    _run(go)


# @spec ADR-0168 d7
def test_a_stream_is_relayed_as_it_arrives_and_closing_it_closes_the_server_side() -> None:
    async def go() -> None:
        async with _serving() as (upstream, proxy):
            async with aiohttp.ClientSession() as client:
                answer = await client.get(
                    proxy.make_url("/stream"), headers={caller.HEADER: _TOKEN}
                )
                assert answer.headers["Content-Type"] == "text/event-stream"
                # The server is still inside its 30 s sleep, so a proxy that
                # buffered the body would time out here.
                first = await asyncio.wait_for(answer.content.readline(), timeout=5)
                assert first == b"data: first\n"
                answer.close()
            await asyncio.wait_for(upstream.stream_closed.wait(), timeout=5)

    _run(go)


# @spec ADR-0168 d7
def test_an_unreachable_server_is_a_bad_gateway() -> None:
    async def go() -> None:
        # A port nothing listens on: the upstream TestServer is closed first.
        closed = TestServer(web.Application())
        await closed.start_server()
        port = closed.port
        await closed.close()
        async with _serving(upstream_port=port) as (_upstream, proxy):
            async with aiohttp.ClientSession() as client:
                async with client.get(
                    proxy.make_url("/mcp"), headers={caller.HEADER: _TOKEN}
                ) as answer:
                    assert answer.status == 502

    _run(go)


# @spec ADR-0168 d7
def test_the_log_names_the_agent_and_the_outcome_and_never_the_token(
    caplog: pytest.LogCaptureFixture,
) -> None:
    async def go() -> None:
        async with _serving(admits=frozenset({"someone-else"})) as (_upstream, proxy):
            async with aiohttp.ClientSession() as client:
                async with client.get(proxy.make_url("/mcp"), headers={caller.HEADER: _TOKEN}):
                    pass

    with caplog.at_level(logging.INFO, logger="curie_connector_proxy"):
        _run(go)
    text = "\n".join(record.getMessage() for record in caplog.records)
    assert "caller=acme-dev outcome=not_admitted" in text
    assert _TOKEN not in text
    assert _TOKEN.split(".")[2] not in text


# @spec ADR-0168 d7
def test_an_encoded_body_reaches_the_server_byte_for_byte() -> None:
    plain = b'{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"pad":"'
    plain += b"a" * 2000 + b'"}}'
    encoded = gzip.compress(plain)

    async def go() -> None:
        async with _serving() as (upstream, proxy):
            async with aiohttp.ClientSession() as client:
                async with client.post(
                    proxy.make_url("/mcp"),
                    data=encoded,
                    headers={
                        caller.HEADER: _TOKEN,
                        "Content-Encoding": "gzip",
                        "Content-Type": "application/json",
                    },
                ) as answer:
                    assert answer.status == 201
            [seen] = upstream.seen
            # Forwarded as sent: the proxy never decodes a body it relays, so
            # the length and the encoding it passes on still describe it.
            assert seen["body"] == encoded
            assert seen["headers"]["Content-Encoding"] == "gzip"
            assert seen["headers"]["Content-Length"] == str(len(encoded))

    _run(go)


# @spec ADR-0168 d7
def test_an_admitted_post_over_the_body_limit_never_reaches_the_server(
    caplog: pytest.LogCaptureFixture,
) -> None:
    # The starting point ADR 0240 (Draft) would change for declared routes: an
    # admitted caller's POST is buffered, and one past 1 MiB stops here.
    oversized = b"x" * (server._MAX_BODY_BYTES + 1)

    async def go() -> None:
        async with _serving() as (upstream, proxy):
            async with aiohttp.ClientSession() as client:
                async with client.post(
                    proxy.make_url("/v1/review"),
                    data=oversized,
                    headers={caller.HEADER: _TOKEN, "Content-Type": "application/octet-stream"},
                ) as answer:
                    assert answer.status == server.REFUSAL_STATUS
                    assert await answer.text() == "the request body is too large\n"
            assert upstream.seen == []

    with caplog.at_level(logging.INFO, logger="curie_connector_proxy"):
        _run(go)
    text = "\n".join(record.getMessage() for record in caplog.records)
    assert "caller=acme-dev outcome=too_large method=POST path='/v1/review'" in text


# @spec ADR-0168 d7
def test_a_path_cannot_forge_a_second_log_line(caplog: pytest.LogCaptureFixture) -> None:
    forged = "caller=a outcome=admitted method=GET path=/mcp"

    async def go() -> None:
        async with _serving() as (upstream, proxy):
            async with aiohttp.ClientSession() as client:
                path = "/a%0Acaller=a%20outcome=admitted%20method=GET%20path=/mcp"
                async with client.get(proxy.make_url(path)) as answer:
                    assert answer.status == server.REFUSAL_STATUS
            assert upstream.seen == []

    with caplog.at_level(logging.INFO, logger="curie_connector_proxy"):
        _run(go)
    [message] = [r.getMessage() for r in caplog.records if r.name == "curie_connector_proxy"]
    assert "\n" not in message
    assert message.startswith(f"caller=- outcome={caller.MISSING} method=GET path=")
    assert not any(line.startswith(forged) for line in caplog.text.splitlines())


# @spec ADR-0168 d7
def test_a_request_the_parser_refuses_logs_no_caller_token(
    caplog: pytest.LogCaptureFixture,
) -> None:
    # An obs-folded header is a parse error, and aiohttp's own error log quotes
    # the offending bytes, which here are the token.
    raw = (
        b"GET /mcp HTTP/1.1\r\nHost: connector\r\n"
        + caller.HEADER.encode()
        + b": a\r\n "
        + _TOKEN.encode()
        + b"\r\n\r\n"
    )

    async def go() -> None:
        async with _serving() as (upstream, proxy):
            reader, writer = await asyncio.open_connection(proxy.host, proxy.port)
            writer.write(raw)
            await writer.drain()
            answer = await asyncio.wait_for(reader.read(), timeout=5)
            writer.close()
            assert answer.startswith(b"HTTP/1.0 400") or answer.startswith(b"HTTP/1.1 400")
            assert upstream.seen == []

    with caplog.at_level(logging.DEBUG):
        _run(go)
    # Not vacuous: the parser's refusal was logged, only without the token.
    assert any("Error handling request" in r.getMessage() for r in caplog.records)
    assert "cct." not in caplog.text
    for segment in _TOKEN.split(".")[1:]:
        assert segment[:16] not in caplog.text


def _env(**overrides: str) -> dict[str, str]:
    env = {
        server.LISTEN_PORT_ENV: "8480",
        server.UPSTREAM_PORT_ENV: "8000",
        server.PUBLIC_KEYS_ENV: f"{_VECTOR['public']},{_TOKENS['vectors'][1]['public']}",
        server.ADMITS_ENV: '["acme-dev","Acme Café"]',
    }
    env.update(overrides)
    return env


# @spec ADR-0168 d7
def test_the_render_env_parses_into_the_config() -> None:
    config = server.ProxyConfig.from_env(_env())
    assert (config.listen_port, config.upstream_port) == (8480, 8000)
    assert len(config.public_keys) == 2
    assert config.admits == frozenset({"acme-dev", "Acme Café"})


# @spec ADR-0168 d7
def test_an_empty_admits_list_parses_and_admits_nobody() -> None:
    assert server.ProxyConfig.from_env(_env(**{server.ADMITS_ENV: "[]"})).admits == frozenset()


# @spec ADR-0168 d7
@pytest.mark.parametrize(
    ("name", "value"),
    [
        (server.LISTEN_PORT_ENV, ""),
        (server.LISTEN_PORT_ENV, "0"),
        # Arabic-Indic digits for 8480: `str.isdigit()` accepts them, and
        # Python's own `int()` parses them, so a naive digit check would
        # silently admit a non-ASCII port.
        (server.LISTEN_PORT_ENV, "٨٤٨٠"),
        (server.UPSTREAM_PORT_ENV, "70000"),
        (server.PUBLIC_KEYS_ENV, ""),
        (server.PUBLIC_KEYS_ENV, "not-a-key"),
        (server.ADMITS_ENV, ""),
        (server.ADMITS_ENV, '"acme-dev"'),
        (server.ADMITS_ENV, '[""]'),
        (server.ADMITS_ENV, "[7]"),
    ],
)
def test_a_bad_render_env_is_refused_naming_the_variable(name: str, value: str) -> None:
    with pytest.raises(ValueError, match=name):
        server.ProxyConfig.from_env(_env(**{name: value}))


# @spec ADR-0168 d7
def test_the_entrypoint_refuses_to_start_without_its_env(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    for name in (
        server.LISTEN_PORT_ENV,
        server.UPSTREAM_PORT_ENV,
        server.PUBLIC_KEYS_ENV,
        server.ADMITS_ENV,
    ):
        monkeypatch.delenv(name, raising=False)
    assert proxy_main.main() == 2
    assert server.PUBLIC_KEYS_ENV in capsys.readouterr().err


# @spec ADR-0168 d7
def test_importing_the_proxy_loads_none_of_the_worker() -> None:
    # Measured: importing through `curie_worker` loads 2297 modules and a
    # 147 MB peak RSS; aiohttp and PyNaCl alone load 342 and 45 MB.
    probe = (
        "import sys, curie_connector_proxy.server, curie_connector_proxy.__main__;"
        "heavy = [m for m in ('curie_worker', 'kubernetes', 'sqlalchemy', 'redis', 'boto3')"
        " if m in sys.modules];"
        "print(','.join(heavy))"
    )
    result = subprocess.run(
        [sys.executable, "-c", probe], capture_output=True, text=True, check=True
    )
    assert result.stdout.strip() == ""


def _caller_headers(grant: str | None = None) -> dict[str, str]:
    headers = {caller.HEADER: _TOKEN}
    if grant is not None:
        headers[server.GRANT_HEADER] = grant
    return headers


async def _post(proxy: TestServer, body: bytes, headers: dict[str, str]) -> tuple[int, str, Any]:
    async with aiohttp.ClientSession() as client:
        async with client.post(
            proxy.make_url("/mcp"),
            data=body,
            headers={"Content-Type": "application/json", **headers},
        ) as answer:
            return answer.status, answer.content_type, await answer.json()


def _gated(**kwargs: Any) -> Any:
    return _serving(gated_tools=_GATED_TOOLS, connector=_CONNECTOR, **kwargs)


def test_a_gated_tools_call_without_a_grant_is_refused_and_never_reaches_the_server() -> None:
    async def go() -> None:
        async with _gated() as (upstream, proxy):
            status, content_type, payload = await _post(proxy, _MERGE_CALL, _caller_headers())
            assert status == _REFUSAL["status"]
            assert content_type == _REFUSAL["content_type"]
            assert payload == _grant_required_body()
            assert upstream.seen == []

    _run(go)


def test_a_matching_grant_is_forwarded_once_and_a_replay_is_refused() -> None:
    grant = _mint_grant("merge_pull_request", {"n": 1}, jti=str(uuid.uuid4()))
    headers = _caller_headers(grant)

    async def go() -> None:
        async with _gated(grant_store=MemoryGrantStore()) as (upstream, proxy):
            status, _content_type, _payload = await _post(proxy, _MERGE_CALL, headers)
            assert status == 201
            assert [seen["body"] for seen in upstream.seen] == [_MERGE_CALL]
            assert caller.HEADER not in upstream.seen[0]["headers"]
            assert server.GRANT_HEADER not in upstream.seen[0]["headers"]
            status, content_type, payload = await _post(proxy, _MERGE_CALL, headers)
            assert status == _REFUSAL["status"]
            assert content_type == _REFUSAL["content_type"]
            assert payload == _grant_required_body()
            assert len(upstream.seen) == 1

    _run(go)


def test_a_second_proxy_sharing_the_grant_store_rejects_the_same_jti() -> None:
    grant = _mint_grant("merge_pull_request", {"n": 1}, jti=str(uuid.uuid4()))
    headers = _caller_headers(grant)
    store = MemoryGrantStore()

    async def go() -> None:
        async with _gated(grant_store=store) as (first_upstream, first_proxy):
            status, _content_type, _payload = await _post(first_proxy, _MERGE_CALL, headers)
            assert status == 201
            assert [seen["body"] for seen in first_upstream.seen] == [_MERGE_CALL]
            async with _gated(grant_store=store) as (second_upstream, second_proxy):
                status, content_type, payload = await _post(second_proxy, _MERGE_CALL, headers)
                assert status == _REFUSAL["status"]
                assert content_type == _REFUSAL["content_type"]
                assert payload == _grant_required_body()
                assert second_upstream.seen == []
            assert len(first_upstream.seen) == 1

    _run(go)


@pytest.mark.parametrize(
    ("tool", "arguments"),
    [("other_tool", {"n": 1}), ("merge_pull_request", {"n": 2})],
)
def test_a_grant_for_another_tool_or_other_arguments_never_reaches_the_server(
    tool: str, arguments: dict[str, int]
) -> None:
    grant = _mint_grant(tool, arguments, jti=str(uuid.uuid4()))

    async def go() -> None:
        async with _gated(grant_store=MemoryGrantStore()) as (upstream, proxy):
            status, content_type, payload = await _post(proxy, _MERGE_CALL, _caller_headers(grant))
            assert status == _REFUSAL["status"]
            assert content_type == _REFUSAL["content_type"]
            assert payload == _grant_required_body()
            assert upstream.seen == []

    _run(go)


def test_an_ungated_tools_call_is_forwarded_without_a_grant() -> None:
    body = (
        b'{"jsonrpc":"2.0","id":1,"method":"tools/call",'
        b'"params":{"name":"list_things","arguments":{}}}'
    )

    async def go() -> None:
        async with _gated(grant_store=MemoryGrantStore()) as (upstream, proxy):
            status, _content_type, _payload = await _post(proxy, body, _caller_headers())
            assert status == 201
            assert [seen["body"] for seen in upstream.seen] == [body]

    _run(go)


def test_tools_list_is_forwarded_without_a_grant() -> None:
    body = b'{"jsonrpc":"2.0","id":1,"method":"tools/list"}'

    async def go() -> None:
        async with _gated(grant_store=MemoryGrantStore()) as (upstream, proxy):
            status, _content_type, _payload = await _post(proxy, body, _caller_headers())
            assert status == 201
            assert [seen["body"] for seen in upstream.seen] == [body]

    _run(go)


def test_a_post_that_is_not_a_tools_call_is_forwarded_without_a_grant() -> None:
    body = b'{"jsonrpc":"2.0","method":"notifications/initialized"}'

    async def go() -> None:
        async with _gated(grant_store=MemoryGrantStore()) as (upstream, proxy):
            status, _content_type, _payload = await _post(proxy, body, _caller_headers())
            assert status == 201
            assert [seen["body"] for seen in upstream.seen] == [body]

    _run(go)


@pytest.mark.parametrize(
    ("method", "body", "headers", "reason"),
    [
        ("POST", b"", {}, "invalid_json"),
        ("POST", b"{", {}, "invalid_json"),
        ("POST", b"\xff", {}, "invalid_json"),
        ("POST", b'{"jsonrpc":"2.0","id":NaN,"method":"tools/list"}', {}, "invalid_json"),
        ("POST", b"null", {}, "unclassifiable_message"),
        ("POST", b"[]", {}, "unclassifiable_message"),
        ("POST", b'[{"jsonrpc":"2.0","method":"tools/list"},42]', {}, "unclassifiable_message"),
        ("POST", b'{"jsonrpc":"2.0","method":"tools/call"}', {}, "unclassifiable_message"),
        (
            "POST",
            b'{"jsonrpc":"2.0","id":1,"id":1,"method":"tools/list"}',
            {},
            "duplicate_json_key",
        ),
        (
            "POST",
            b'{"jsonrpc":"2.0","method":"tools/list","params":{"nested":[{"a":1,"a":1}]}}',
            {},
            "duplicate_json_key",
        ),
        (
            "POST",
            gzip.compress(b'{"jsonrpc":"2.0","id":1,"method":"tools/list"}'),
            {"Content-Encoding": "gzip"},
            "content_encoding",
        ),
        ("POST", b"{}", {"Content-Encoding": "br"}, "content_encoding"),
        ("PUT", None, {}, "unsupported_method"),
        ("GET", b'{"jsonrpc":"2.0","id":1,"method":"tools/list"}', {}, "session_body"),
        ("DELETE", b'{"jsonrpc":"2.0","id":1,"method":"tools/list"}', {}, "session_body"),
    ],
    ids=[
        "empty-post",
        "truncated-json",
        "invalid-utf8",
        "non-json-number",
        "scalar",
        "empty-batch",
        "unclassifiable-batch-member",
        "unnamed-tool",
        "duplicate-key",
        "nested-duplicate-key",
        "gzip",
        "other-encoding",
        "unsupported-method",
        "get-with-body",
        "delete-with-body",
    ],
)
def test_mcp_inspection_refuses_unclassifiable_requests(
    method: str,
    body: bytes | None,
    headers: dict[str, str],
    reason: str,
    caplog: pytest.LogCaptureFixture,
) -> None:
    async def go() -> None:
        async with _gated() as (upstream, proxy), aiohttp.ClientSession() as client:
            async with client.request(
                method,
                proxy.make_url("/mcp"),
                data=body,
                headers={"Content-Type": "application/json", **_caller_headers(), **headers},
            ) as answer:
                assert answer.status == _REFUSAL["status"]
                assert await answer.json() == _grant_required_body()
            assert upstream.seen == []

    with caplog.at_level(logging.INFO, logger="curie_connector_proxy"):
        _run(go)
    assert f"grant={reason}" in caplog.text


_MCP_LIST_REQUEST = b'{"jsonrpc":"2.0","id":1,"method":"tools/list"}'
_MCP_CASE_COLLISION = b'{"jsonrpc":"2.0","id":1,"ID":1,"method":"tools/list"}'


@pytest.mark.parametrize(
    ("method", "path", "body", "content_type", "reason"),
    [
        pytest.param("POST", "/", b"{", "application/json", "invalid_json", id="root"),
        pytest.param("POST", "/mcp/sub", b"{", "application/json", "invalid_json", id="subpath"),
        pytest.param("POST", "/messages", b"{", "application/json", "invalid_json", id="messages"),
        pytest.param("POST", "/sse", b"{", "application/json", "invalid_json", id="sse"),
        pytest.param("POST", "/mcp;x=1", b"{", "application/json", "invalid_json", id="path-param"),
        pytest.param(
            "POST",
            "/register",
            b'{"client_name":"acme-client"}',
            "application/json",
            "unclassifiable_message",
            id="oauth-registration",
        ),
        pytest.param(
            "POST",
            "/token",
            b"grant_type=authorization_code",
            "application/x-www-form-urlencoded",
            "content_type",
            id="oauth-token",
        ),
        pytest.param("PUT", "/messages", b"", None, "unsupported_method", id="put-legacy-path"),
        pytest.param("PATCH", "/", b"", None, "unsupported_method", id="patch-root"),
        pytest.param("GET", "/sse", b"{}", None, "session_body", id="get-with-body"),
        pytest.param(
            "POST",
            "/mcp",
            b"\xef\xbb\xbf" + _MCP_LIST_REQUEST,
            "application/json",
            "invalid_json",
            id="utf8-bom",
        ),
        pytest.param(
            "POST",
            "/mcp",
            _MCP_LIST_REQUEST,
            "text/plain",
            "content_type",
            id="text",
        ),
        pytest.param(
            "POST",
            "/mcp",
            _MCP_LIST_REQUEST,
            "application/octet-stream",
            "content_type",
            id="octet-stream",
        ),
        pytest.param(
            "POST",
            "/mcp",
            _MCP_LIST_REQUEST,
            None,
            "content_type",
            id="missing-content-type",
        ),
        pytest.param(
            "POST",
            "/mcp",
            _MCP_LIST_REQUEST,
            "application/json; charset=utf-7",
            "charset",
            id="utf7",
        ),
        pytest.param(
            "POST",
            "/mcp",
            _MCP_LIST_REQUEST,
            'Application/JSON; Charset="UTF-16"',
            "charset",
            id="quoted-utf16",
        ),
        pytest.param(
            "POST",
            "/mcp",
            _MCP_LIST_REQUEST,
            "application/json; charset=utf-8; charset=utf-16",
            "content_type",
            id="repeated-charset",
        ),
        pytest.param(
            "GET",
            "/sse",
            b"",
            "application/json; charset=latin-1",
            "charset",
            id="session-charset",
        ),
        pytest.param(
            "POST",
            "/mcp",
            rb'{"jsonrpc":"2.0","id":1,"\u0069d":1,"method":"tools/list"}',
            "application/json",
            "duplicate_json_key",
            id="escaped-key",
        ),
        pytest.param(
            "POST",
            "/mcp",
            _MCP_CASE_COLLISION,
            "application/json",
            "duplicate_json_key",
            id="envelope-case-collision",
        ),
        pytest.param(
            "POST",
            "/mcp",
            b'{"jsonrpc":"2.0","method":"tools/list","Id":1}',
            "application/json",
            "protocol_key_spelling",
            id="envelope-key-case",
        ),
        pytest.param(
            "POST",
            "/mcp",
            b'{"jsonrpc":"2.0","method":"tools/call",'
            b'"params":{"name":"list_things","Name":"list_things"}}',
            "application/json",
            "duplicate_json_key",
            id="params-case-collision",
        ),
        pytest.param(
            "POST",
            "/mcp",
            b'{"jsonrpc":"2.0","method":"tools/call",'
            b'"params":{"name":"list_things","Arguments":{}}}',
            "application/json",
            "protocol_key_spelling",
            id="params-key-case",
        ),
        pytest.param(
            "POST",
            "/mcp",
            b'{"jsonrpc":"2.0","method":"tools/call","params":{"name":"list_things",'
            rb'"arguments":{"nested":[{"key":1,"\u212Aey":1}]}}}',
            "application/json",
            "duplicate_json_key",
            id="nested-unicode-case-collision",
        ),
    ],
)
def test_mcp_inspection_refuses_ambiguous_transport_and_keys(
    method: str,
    path: str,
    body: bytes,
    content_type: str | None,
    reason: str,
    caplog: pytest.LogCaptureFixture,
) -> None:
    async def go() -> None:
        headers = _caller_headers()
        if content_type is not None:
            headers["Content-Type"] = content_type
        async with (
            _gated() as (upstream, proxy),
            aiohttp.ClientSession(headers=headers, skip_auto_headers={"Content-Type"}) as client,
            client.request(method, proxy.make_url(path), data=body) as answer,
        ):
            assert answer.status == _REFUSAL["status"]
            assert await answer.json() == _grant_required_body()
            assert upstream.seen == []

    with caplog.at_level(logging.INFO, logger="curie_connector_proxy"):
        _run(go)
    assert f"grant={reason}" in caplog.text


@pytest.mark.parametrize(
    ("method", "path", "body"),
    [
        ("GET", "/.well-known/oauth-protected-resource", None),
        ("DELETE", "/mcp;x=1", None),
        ("POST", "/mcp", b'{ "jsonrpc": "2.0", "id": "request-1", "result": {} }'),
        ("POST", "/messages", b'[ { "jsonrpc": "2.0", "id": 1, "method": "tools/list" } ]'),
        (
            "POST",
            "/mcp/sub",
            b'{"jsonrpc":"2.0","method":"tools/call",'
            b'"params":{"name":"list_things","arguments":{"nested":{"Name":"acme"}}}}',
        ),
    ],
)
def test_mcp_inspection_preserves_protocol_and_discovery_requests(
    method: str, path: str, body: bytes | None
) -> None:
    async def go() -> None:
        async with _gated() as (upstream, proxy), aiohttp.ClientSession() as client:
            headers = {
                "Content-Type": 'Application/JSON; ChArSeT="UTF-8"',
                "Mcp-Session-Id": "session-1",
                **_caller_headers(),
            }
            async with client.request(
                method, proxy.make_url(path), data=body, headers=headers
            ) as answer:
                assert answer.status == 201
            [seen] = upstream.seen
            assert seen["method"] == method
            assert seen["path_qs"] == path
            assert seen["headers"]["Mcp-Session-Id"] == "session-1"
            assert seen["body"] == (body or b"")

    _run(go)


def test_mcp_inspection_refuses_encoded_requests_in_the_proxy_process(
    free_tcp_port: int, capfd: pytest.CaptureFixture[str]
) -> None:
    async def go() -> None:
        upstream = _Upstream()
        async with TestServer(upstream.app) as listener:
            env = _env(
                **{
                    server.LISTEN_PORT_ENV: str(free_tcp_port),
                    server.UPSTREAM_PORT_ENV: str(listener.port),
                    server.GATED_TOOLS_ENV: json.dumps(_GATED_TOOLS),
                    server.CONNECTOR_ENV: _CONNECTOR,
                }
            )
            argv = [sys.executable, "-m", "curie_connector_proxy"]
            with subprocess.Popen(argv, env=env) as proxy:

                def listening() -> bool:
                    assert proxy.poll() is None, "the proxy process exited before listening"
                    try:
                        with socket.create_connection(("127.0.0.1", free_tcp_port), timeout=0.1):
                            return True
                    except ConnectionRefusedError:
                        return False

                try:
                    await asyncio.to_thread(wait_until, listening, 10, "the caller proxy to listen")
                    headers = {
                        caller.HEADER: _mint_caller(None, exp=int(time.time()) + 60),
                        "Content-Type": "application/json",
                    }
                    body = _MCP_LIST_REQUEST
                    url = f"http://127.0.0.1:{free_tcp_port}/mcp;x=1"
                    async with aiohttp.ClientSession(
                        timeout=aiohttp.ClientTimeout(total=5)
                    ) as client:
                        refused = [
                            (gzip.compress(body), {"Content-Encoding": "gzip"}),
                            (body, {"Content-Type": "application/json; charset=utf-7"}),
                            (_MCP_CASE_COLLISION, {}),
                        ]
                        for payload, extra_headers in refused:
                            async with client.post(
                                url, data=payload, headers={**headers, **extra_headers}
                            ) as answer:
                                assert answer.status == _REFUSAL["status"]
                                assert await answer.json() == _grant_required_body()
                        assert upstream.seen == []
                        async with client.post(url, data=body, headers=headers) as answer:
                            assert answer.status == 201
                        assert [seen["body"] for seen in upstream.seen] == [body]
                finally:
                    if proxy.poll() is None:
                        proxy.terminate()
                    try:
                        proxy.wait(timeout=5)
                    except subprocess.TimeoutExpired:
                        proxy.kill()
                        proxy.wait()

    _run(go)
    logged = capfd.readouterr().err
    for reason in ("content_encoding", "charset", "duplicate_json_key"):
        assert f"grant={reason}" in logged


def test_a_batched_gated_tools_call_without_a_grant_never_reaches_the_server() -> None:
    # The gated call is the second array element.
    body = (
        b'[{"jsonrpc":"2.0","id":1,"method":"tools/list"},'
        b'{"jsonrpc":"2.0","id":1,"method":"tools/call",'
        b'"params":{"name":"merge_pull_request","arguments":{"n":1}}}]'
    )

    async def go() -> None:
        async with _gated(grant_store=MemoryGrantStore()) as (upstream, proxy):
            status, content_type, payload = await _post(proxy, body, _caller_headers())
            assert status == _REFUSAL["status"]
            assert content_type == _REFUSAL["content_type"]
            assert payload == _grant_required_body()
            assert upstream.seen == []

    _run(go)


def test_a_batched_gated_tools_call_is_refused_before_its_matching_grant_is_spent() -> None:
    # ADR 0271 decision 7: an attested request carries exactly one tools/call,
    # so a batch holding a gated call is refused, grant or not, before a spend.
    # The gated call is the second array element.
    body = (
        b'[{"jsonrpc":"2.0","id":1,"method":"tools/list"},'
        b'{"jsonrpc":"2.0","id":1,"method":"tools/call",'
        b'"params":{"name":"merge_pull_request","arguments":{"n":1}}}]'
    )
    grant = _mint_grant("merge_pull_request", {"n": 1}, jti=str(uuid.uuid4()))
    headers = _caller_headers(grant)

    async def go() -> None:
        async with _gated(grant_store=MemoryGrantStore()) as (upstream, proxy):
            status, content_type, payload = await _post(proxy, body, headers)
            assert status == _REFUSAL["status"]
            assert content_type == _REFUSAL["content_type"]
            assert payload == _grant_required_body()
            assert upstream.seen == []
            # Liveness: the batch spent nothing, so the same grant on the one
            # call it names, alone, forwards once and is then spent.
            status, _content_type, _payload = await _post(proxy, _MERGE_CALL, headers)
            assert status == 201
            assert [seen["body"] for seen in upstream.seen] == [_MERGE_CALL]
            assert caller.HEADER not in upstream.seen[0]["headers"]
            assert server.GRANT_HEADER not in upstream.seen[0]["headers"]
            status, content_type, payload = await _post(proxy, _MERGE_CALL, headers)
            assert status == _REFUSAL["status"]
            assert content_type == _REFUSAL["content_type"]
            assert payload == _grant_required_body()
            assert len(upstream.seen) == 1

    _run(go)


def test_two_gated_calls_in_one_batch_are_refused_without_spending_the_grant() -> None:
    body = (
        b'[{"jsonrpc":"2.0","id":1,"method":"tools/call",'
        b'"params":{"name":"merge_pull_request","arguments":{"n":1}}},'
        b'{"jsonrpc":"2.0","id":2,"method":"tools/call",'
        b'"params":{"name":"merge_pull_request","arguments":{"n":1}}}]'
    )
    grant = _mint_grant("merge_pull_request", {"n": 1}, jti=str(uuid.uuid4()))
    headers = _caller_headers(grant)

    async def go() -> None:
        async with _gated(grant_store=MemoryGrantStore()) as (upstream, proxy):
            status, content_type, payload = await _post(proxy, body, headers)
            assert status == _REFUSAL["status"]
            assert content_type == _REFUSAL["content_type"]
            assert payload == _grant_required_body()
            assert upstream.seen == []
            status, _content_type, _payload = await _post(proxy, _MERGE_CALL, headers)
            assert status == 201
            assert [seen["body"] for seen in upstream.seen] == [_MERGE_CALL]

    _run(go)


def _other_agent_grant() -> str:
    from curie_worker.connector_grant import mint

    return mint(
        _GRANT_SEED,
        agent="someone-else",
        connector=_CONNECTOR,
        tool="merge_pull_request",
        args=_canonical({"n": 1}),
        exp=int(_VECTOR["exp"]),
        jti=str(uuid.uuid4()),
    )


@pytest.mark.parametrize(
    ("grant", "store", "reason"),
    [
        pytest.param(lambda: None, MemoryGrantStore, server.GRANT_HEADER_MISSING, id="missing"),
        pytest.param(lambda: "ccg.not.signed", MemoryGrantStore, server.GRANT_INVALID, id="bad"),
        pytest.param(_other_agent_grant, MemoryGrantStore, server.GRANT_AGENT_MISMATCH, id="agent"),
        pytest.param(
            lambda: _mint_grant("other_tool", {"n": 1}, jti=str(uuid.uuid4())),
            MemoryGrantStore,
            server.GRANT_TOOL_MISMATCH,
            id="tool",
        ),
        pytest.param(
            lambda: _mint_grant("merge_pull_request", {"n": 2}, jti=str(uuid.uuid4())),
            MemoryGrantStore,
            server.GRANT_ARGUMENTS_MISMATCH,
            id="arguments",
        ),
        pytest.param(
            lambda: _mint_grant("merge_pull_request", {"n": 1}, jti=str(uuid.uuid4())),
            lambda: None,
            server.GRANT_NO_STORE,
            id="no-store",
        ),
    ],
)
def test_a_grant_refusal_logs_which_check_refused_and_never_the_grant(
    grant: Callable[[], str | None],
    store: Callable[[], Any],
    reason: str,
    caplog: pytest.LogCaptureFixture,
) -> None:
    presented = grant()

    async def go() -> None:
        async with _gated(grant_store=store()) as (upstream, proxy):
            status, _content_type, payload = await _post(
                proxy, _MERGE_CALL, _caller_headers(presented)
            )
            assert status == _REFUSAL["status"]
            # The client still sees only the frozen refusal body.
            assert payload == _grant_required_body()
            assert upstream.seen == []

    with caplog.at_level(logging.INFO, logger="curie_connector_proxy"):
        _run(go)
    [line] = [r.getMessage() for r in caplog.records if r.name == "curie_connector_proxy"]
    assert line.endswith(f"outcome={caller.GRANT_REQUIRED} method=POST path='/mcp' grant={reason}")
    if presented is not None:
        assert presented.split(".")[-1] not in caplog.text


def test_a_replayed_grant_logs_not_spent(caplog: pytest.LogCaptureFixture) -> None:
    headers = _caller_headers(_mint_grant("merge_pull_request", {"n": 1}, jti=str(uuid.uuid4())))

    async def go() -> None:
        async with _gated(grant_store=MemoryGrantStore()) as (_upstream, proxy):
            assert (await _post(proxy, _MERGE_CALL, headers))[0] == 201
            assert (await _post(proxy, _MERGE_CALL, headers))[0] == _REFUSAL["status"]

    with caplog.at_level(logging.INFO, logger="curie_connector_proxy"):
        _run(go)
    lines = [r.getMessage() for r in caplog.records if "outcome=" in r.getMessage()]
    # ADR 0271 decision 7: the spent admit also says it was attested, as a
    # suffix in any order, so the line no longer ends at ``principal=``.
    assert "outcome=admitted method=POST path='/mcp' principal=absent" in lines[0]
    assert "attested=present" in lines[0].split()
    assert lines[1].endswith(f"grant={server.GRANT_NOT_SPENT}")


def test_static_resolver_headers_enforce_one_shot_grants_with_real_valkey(
    tmp_path: Path,
    sync_redis: Any,
) -> None:
    import uuid
    from urllib.parse import quote

    from curie_internal.connector_endpoints import ConnectorEndpointBinding
    from curie_runner.connectors import derive_mcp_servers, materialize_connector_caller_headers

    connection = sync_redis.connection_pool.connection_kwargs
    password = quote(connection.get("password") or "", safe="")
    auth = f":{password}@" if password else ""
    store_url = f"redis://{auth}{connection['host']}:{connection['port']}/0"
    jti = str(uuid.uuid4())
    (tmp_path / "connectors.yaml").write_text(
        "connectors:\n  github:\n    image: example/connector:1\n"
    )

    async def go() -> None:
        async with _gated(grant_store=server._ValkeyGrantStore(store_url)) as (upstream, proxy):
            binding = ConnectorEndpointBinding.model_validate(
                {
                    "version": 1,
                    "agent": "acme-dev",
                    "connectors": {"github": {"base_url": str(proxy.make_url("/")).rstrip("/")}},
                }
            )
            env = {"CURIE_CONNECTOR_CALLER_TOKEN": _TOKEN}
            entries = derive_mcp_servers(
                tmp_path,
                release=None,
                agent="acme-dev",
                namespace=None,
                endpoints=binding,
                caller_header=True,
                env=env,
            )
            materialize_connector_caller_headers(entries, env)
            entry = entries["github"]
            headers = {**entry["headers"], "Content-Type": "application/json"}
            async with aiohttp.ClientSession() as client:

                async def call() -> int:
                    async with client.post(
                        entry["url"], data=_MERGE_CALL, headers=headers
                    ) as response:
                        return response.status

                assert await call() == 403
                assert not upstream.seen
                headers[server.GRANT_HEADER] = _mint_grant("merge_pull_request", {"n": 1}, jti=jti)
                assert await call() == 201
                assert await call() == 403
                assert len(upstream.seen) == 1
                assert sync_redis.exists(f"connector-grant:{jti}") == 1

    try:
        _run(go)
    finally:
        sync_redis.delete(f"connector-grant:{jti}")


# --------------------------------------------------------------------------- #
# ADR 0270 decision 4: only the proxy supplies X-Curie-Principal. After every
# admission and grant check it sets exactly one, from the verified principal,
# in the encoding tests/vectors/connector-caller-token.json freezes
# (`principal_headers`). Every inbound copy is forged and dropped.
# --------------------------------------------------------------------------- #

_REVIEW_ROUTE = server.RouteConfig(
    path="/v1/review", methods=frozenset({"POST"}), max_body_bytes=1024 * 1024
)


def _mint_caller(principal: dict[str, Any] | None, *, exp: int = int(_VECTOR["exp"])) -> str:
    """A cct under the corpus seed, as the worker mints one, carrying ``principal``."""

    from curie_worker import caller_token

    extra: dict[str, Any] = {}
    if principal is not None:
        extra["principal"] = caller_token.CallerPrincipal(**principal)
    return caller_token.mint(
        base64.b64encode(bytes(range(*_VECTOR["seed_range"]))).decode(),
        agent="acme-dev",
        exp=exp,
        **extra,
    )


def _forged_principals(expected: str | None) -> list[tuple[str, str]]:
    """Inbound copies in mixed case and repeated: the corpus forgeries, another
    human's genuine-looking header, and a copy of the value the proxy will set."""

    pairs = [(str(name), str(value)) for case in _FORGED_CCT for name, value in case["inbound"]]
    other = next(str(c["header"]) for c in _HEADER_CASES if c["header"] != expected)
    pairs += [("X-Curie-Principal", other), ("x-CURIE-principal", other)]
    if expected is not None:
        pairs.append(("X-CURIE-PRINCIPAL", expected))
    return pairs


async def _post_pairs(
    proxy: TestServer, path: str, body: bytes, pairs: list[tuple[str, str]]
) -> tuple[int, bytes]:
    async with aiohttp.ClientSession() as client:
        async with client.post(proxy.make_url(path), data=body, headers=pairs) as answer:
            return answer.status, await answer.read()


# @spec CONNECTOR-REQUESTER-4
@pytest.mark.parametrize("case", _HEADER_CASES, ids=lambda c: str(c["name"]))
def test_an_admitted_requester_reaches_the_connector_as_exactly_one_principal_header(
    case: dict[str, Any],
) -> None:
    token = _mint_caller(case["principal"])
    expected = str(case["header"])
    forged = _forged_principals(expected)

    async def go() -> None:
        async with _serving() as (upstream, proxy):
            status, _ = await _post_pairs(proxy, "/mcp", b"{}", [(caller.HEADER, token), *forged])
            assert status == 201
            [seen] = upstream.seen
            assert _principal_copies(seen["headers"]) == [expected]
            assert caller.read_principal_header(expected) == caller.Principal(**case["principal"])
            assert seen["headers"][caller.AGENT_HEADER] == "acme-dev"
            assert caller.HEADER not in seen["headers"]
            forwarded = "\n".join(seen["headers"].values())
            assert token.split(".")[1] not in forwarded
            assert token.split(".")[2] not in forwarded
            for _name, value in forged:
                if value != expected:
                    assert value not in seen["headers"].values()

    _run(go)


# @spec CONNECTOR-REQUESTER-4
@pytest.mark.parametrize("name", ["a_plain_agent_name", "a_work_item_run"])
def test_a_principal_less_cct_sets_no_principal_even_beside_a_genuine_looking_one(
    name: str,
) -> None:
    vector = next(v for v in _TOKENS["vectors"] if v["name"] == name)
    forged = _forged_principals(None)
    # A real requester's header is among the forgeries, not only fake text.
    assert _HUMAN_HEADER in [value for _name, value in forged]

    async def go() -> None:
        async with _serving() as (upstream, proxy):
            status, _ = await _post_pairs(
                proxy, "/mcp", b"{}", [(caller.HEADER, str(vector["minted"])), *forged]
            )
            # Liveness: the agent-only caller is still admitted.
            assert status == 201
            [seen] = upstream.seen
            assert _principal_copies(seen["headers"]) == []
            assert seen["headers"][caller.AGENT_HEADER] == "acme-dev"
            if "run" in vector:
                assert seen["headers"][caller.RUN_HEADER] == vector["run"]
                assert seen["headers"][caller.WORK_ITEM_HEADER] == vector["work_item"]

    _run(go)


_TAMPERED_SUBJECT = next(e for e in _TOKENS["tampered_principals"] if e["field"] == "subject")
_DUPLICATE_SUBJECT = next(
    e
    for e in _TOKENS["malformed_principals"]
    if e["name"] == "a_duplicate_subject_inside_the_principal"
)


# @spec CONNECTOR-REQUESTER-4
@pytest.mark.parametrize(
    ("refusal", "token", "admits", "clock"),
    [
        pytest.param(
            caller.EXPIRED, _HUMAN_TOKEN, frozenset({"acme-dev"}), int(_VECTOR["exp"]), id="expired"
        ),
        pytest.param(
            caller.NOT_ADMITTED,
            _HUMAN_TOKEN,
            frozenset({"someone-else"}),
            _BEFORE_EXPIRY,
            id="not_admitted",
        ),
        pytest.param(
            caller.INVALID,
            str(_TAMPERED_SUBJECT["minted"]),
            frozenset({"acme-dev"}),
            _BEFORE_EXPIRY,
            id="tampered_subject",
        ),
        pytest.param(
            caller.INVALID,
            str(_DUPLICATE_SUBJECT["minted"]),
            frozenset({"acme-dev"}),
            _BEFORE_EXPIRY,
            id="duplicate_subject",
        ),
        pytest.param(caller.MISSING, None, frozenset({"acme-dev"}), _BEFORE_EXPIRY, id="missing"),
    ],
)
def test_a_refused_cct_reaches_no_connector_so_no_principal_header_is_set(
    refusal: str, token: str | None, admits: frozenset[str], clock: float
) -> None:
    forged = _forged_principals(_HUMAN_HEADER)
    presented = [] if token is None else [(caller.HEADER, token)]

    async def go() -> None:
        async with _serving(admits=admits, clock=clock) as (upstream, proxy):
            status, body = await _post_pairs(proxy, "/mcp", b"{}", [*presented, *forged])
            assert status == _REFUSAL["status"]
            assert json.loads(body) == _body_for(refusal)
            assert upstream.seen == []
        # Liveness: beside the human's admitted token, the same forgeries give
        # way to the one header the proxy sets.
        async with _serving() as (upstream, proxy):
            status, _ = await _post_pairs(
                proxy, "/mcp", b"{}", [(caller.HEADER, _HUMAN_TOKEN), *forged]
            )
            assert status == 201
            [seen] = upstream.seen
            assert _principal_copies(seen["headers"]) == [_HUMAN_HEADER]

    _run(go)


# @spec CONNECTOR-REQUESTER-4
def test_a_route_token_never_sets_a_principal_and_a_cct_beside_the_route_does() -> None:
    from curie_worker import caller_token

    route_token = caller_token.mint_route(
        base64.b64encode(bytes(range(*_VECTOR["seed_range"]))).decode(),
        agent="acme-dev",
        connector=_CONNECTOR,
        exp=int(_VECTOR["exp"]),
    )
    forged = _forged_principals(_HUMAN_HEADER)

    async def go() -> None:
        async with _serving(connector=_CONNECTOR, routes=(_REVIEW_ROUTE,)) as (upstream, proxy):
            # A requester's cct is no route credential: refused before the connector.
            status, _ = await _post_pairs(
                proxy, _REVIEW_ROUTE.path, b"{}", [(caller.HEADER, _HUMAN_TOKEN), *forged]
            )
            assert status == server.REFUSAL_STATUS
            assert upstream.seen == []
            status, _ = await _post_pairs(
                proxy, _REVIEW_ROUTE.path, b"{}", [(caller.HEADER, route_token), *forged]
            )
            assert status == 201
            status, _ = await _post_pairs(
                proxy, "/mcp", b"{}", [(caller.HEADER, _HUMAN_TOKEN), *forged]
            )
            assert status == 201
            route_seen, mcp_seen = upstream.seen
            assert route_seen["path_qs"] == _REVIEW_ROUTE.path
            assert _principal_copies(route_seen["headers"]) == []
            assert route_seen["headers"][caller.AGENT_HEADER] == "acme-dev"
            assert caller.HEADER not in route_seen["headers"]
            assert mcp_seen["path_qs"] == "/mcp"
            assert _principal_copies(mcp_seen["headers"]) == [_HUMAN_HEADER]

    _run(go)


# @spec CONNECTOR-REQUESTER-4
@pytest.mark.parametrize("grant", ["missing", "other_arguments", "another_agent"])
def test_a_requesters_gated_call_without_its_grant_never_reaches_the_connector(
    grant: str,
) -> None:
    pairs = [
        (caller.HEADER, _HUMAN_TOKEN),
        ("Content-Type", "application/json"),
        *_forged_principals(_HUMAN_HEADER),
    ]
    if grant == "other_arguments":
        pairs.append(
            (
                server.GRANT_HEADER,
                _mint_grant("merge_pull_request", {"n": 2}, jti=str(uuid.uuid4())),
            )
        )
    elif grant == "another_agent":
        pairs.append((server.GRANT_HEADER, _other_agent_grant()))

    async def go() -> None:
        async with _gated(grant_store=MemoryGrantStore()) as (upstream, proxy):
            status, body = await _post_pairs(proxy, "/mcp", _MERGE_CALL, pairs)
            assert status == _REFUSAL["status"]
            assert json.loads(body) == _grant_required_body()
            assert upstream.seen == []

    _run(go)


# @spec CONNECTOR-REQUESTER-4
def test_a_requesters_gated_call_with_its_grant_forwards_one_principal_and_no_bearer() -> None:
    grant = _mint_grant("merge_pull_request", {"n": 1}, jti=str(uuid.uuid4()))
    pairs = [
        (caller.HEADER, _HUMAN_TOKEN),
        (server.GRANT_HEADER, grant),
        ("Content-Type", "application/json"),
        *_forged_principals(_HUMAN_HEADER),
    ]

    async def go() -> None:
        async with _gated(grant_store=MemoryGrantStore()) as (upstream, proxy):
            status, _ = await _post_pairs(proxy, "/mcp", _MERGE_CALL, pairs)
            assert status == 201
            [seen] = upstream.seen
            assert seen["body"] == _MERGE_CALL
            assert _principal_copies(seen["headers"]) == [_HUMAN_HEADER]
            assert caller.HEADER not in seen["headers"]
            assert server.GRANT_HEADER not in seen["headers"]
            forwarded = "\n".join(seen["headers"].values())
            assert grant.split(".")[2] not in forwarded
            assert _HUMAN_TOKEN.split(".")[2] not in forwarded

    _run(go)


# @spec CONNECTOR-REQUESTER-4
def test_the_decision_log_says_present_and_never_carries_the_header_or_the_requester(
    caplog: pytest.LogCaptureFixture,
) -> None:
    case = _HEADER_BY_NAME["a_non_ascii_issuer_and_subject_header"]
    token = _mint_caller(case["principal"])
    expected = str(case["header"])

    async def go() -> None:
        async with _serving() as (upstream, proxy):
            status, _ = await _post_pairs(proxy, "/mcp", b"{}", [(caller.HEADER, token)])
            assert status == 201
            [seen] = upstream.seen
            # Not vacuous: the connector did receive what the log must not carry.
            assert _principal_copies(seen["headers"]) == [expected]

    with caplog.at_level(logging.DEBUG):
        _run(go)
    messages = [record.getMessage() for record in caplog.records]
    [line] = [
        record.getMessage()
        for record in caplog.records
        if record.name == "curie_connector_proxy" and record.getMessage().startswith("caller=")
    ]
    assert line.endswith("outcome=admitted method=POST path='/mcp' principal=present")
    for text in (*messages, caplog.text):
        assert expected not in text
        assert expected[-24:] not in text
        for value in case["principal"].values():
            assert value not in text


# #5550: the rendered address is credential-free and the password arrives in
# its own variable from a Secret. The proxy assembles the URL in memory.
def _grant_store_env(sync_redis: Any, password: str | None = None) -> dict[str, str]:
    connection = sync_redis.connection_pool.connection_kwargs
    username = connection.get("username") or ""
    user = f"{username}@" if username else ""
    address = f"redis://{user}{connection['host']}:{connection['port']}/0"
    secret = (connection.get("password") or "") if password is None else password
    return _env(**{server.GRANT_STORE_ENV: address, server.GRANT_STORE_PASSWORD_ENV: secret})


def test_the_proxy_spends_a_grant_once_with_the_secret_delivered_password(
    sync_redis: Any,
) -> None:
    config = server.ProxyConfig.from_env(_grant_store_env(sync_redis))
    assert config.grant_store is not None
    jti = str(uuid.uuid4())
    key = f"connector-grant:{jti}"
    try:
        assert config.grant_store.spend(jti, 300) is True
        assert config.grant_store.spend(jti, 300) is False
        assert sync_redis.exists(key) == 1
    finally:
        sync_redis.delete(key)


def test_a_wrong_grant_store_password_spends_nothing(sync_redis: Any) -> None:
    wrong = f"wrong-{uuid.uuid4().hex}"
    config = server.ProxyConfig.from_env(_grant_store_env(sync_redis, password=wrong))
    assert config.grant_store is not None
    jti = str(uuid.uuid4())
    key = f"connector-grant:{jti}"
    try:
        assert config.grant_store.spend(jti, 300) is False
        assert sync_redis.exists(key) == 0
    finally:
        sync_redis.delete(key)


@pytest.mark.parametrize(
    "address",
    [
        "redis://valkey:6379/0",
        "redis://grant-user@valkey:6380/2",
        "rediss://[fd00::1]:6379/0",
        "redis://valkey",
    ],
)
def test_a_grant_store_password_with_reserved_characters_survives_assembly(
    address: str,
) -> None:
    from urllib.parse import unquote, urlsplit

    password = "p@ss/w#rd%2F+x:y?z "
    config = server.ProxyConfig.from_env(
        _env(**{server.GRANT_STORE_ENV: address, server.GRANT_STORE_PASSWORD_ENV: password})
    )
    assert isinstance(config.grant_store, server._ValkeyGrantStore)
    built = urlsplit(config.grant_store._url)
    rendered = urlsplit(address)
    assert (built.scheme, built.hostname, built.port, built.path) == (
        rendered.scheme,
        rendered.hostname,
        rendered.port,
        rendered.path,
    )
    assert built.username == (rendered.username or "")
    assert built.password is not None
    assert unquote(built.password) == password
    assert (built.query, built.fragment) == ("", "")


@pytest.mark.parametrize(
    "address",
    [
        "redis://:hunter2-5550@valkey:6379/0",
        "redis://grant-user:hunter2-5550@valkey:6379/0",
        "redis://:@valkey:6379/0",
    ],
)
def test_a_grant_store_address_carrying_a_password_is_refused(address: str) -> None:
    with pytest.raises(ValueError, match=server.GRANT_STORE_ENV) as caught:
        server.ProxyConfig.from_env(
            _env(**{server.GRANT_STORE_ENV: address, server.GRANT_STORE_PASSWORD_ENV: "x"})
        )
    assert "hunter2-5550" not in str(caught.value)
    assert address not in str(caught.value)


def test_the_entrypoint_refuses_a_grant_store_address_carrying_a_password(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    for name, value in _env(
        **{server.GRANT_STORE_ENV: "redis://:hunter2-5550@valkey:6379/0"}
    ).items():
        monkeypatch.setenv(name, value)
    monkeypatch.delenv(server.GRANT_STORE_PASSWORD_ENV, raising=False)
    assert proxy_main.main() == 2
    err = capsys.readouterr().err
    assert server.GRANT_STORE_ENV in err
    assert "hunter2-5550" not in err


def test_a_credential_free_address_without_a_password_configures_a_store_with_no_auth() -> None:
    from urllib.parse import urlsplit

    address = "redis://valkey:6379/0"
    config = server.ProxyConfig.from_env(_env(**{server.GRANT_STORE_ENV: address}))
    assert isinstance(config.grant_store, server._ValkeyGrantStore)
    assert config.grant_store._url == address
    assert urlsplit(config.grant_store._url).password is None
    empty = server.ProxyConfig.from_env(
        _env(**{server.GRANT_STORE_ENV: address, server.GRANT_STORE_PASSWORD_ENV: ""})
    )
    assert isinstance(empty.grant_store, server._ValkeyGrantStore)
    assert empty.grant_store._url == address


def test_no_grant_store_address_configures_no_store_even_with_a_password() -> None:
    config = server.ProxyConfig.from_env(_env(**{server.GRANT_STORE_PASSWORD_ENV: "secret"}))
    assert config.grant_store is None
