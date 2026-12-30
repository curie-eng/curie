"""Draft ADR 0301: the caller proxy's loopback approval status read.

@spec CONNECTOR-APPROVAL-STATUS-4.

The implementation POSTs ``{"nonce": ...}`` to ``/_curie/approval-status`` on
its own proxy over loopback. The proxy signs the API call with its identity
and returns only the API's closed answer. The API side here is an HTTPS stub
that records what it was asked; the real endpoint, its scoping and the full
proxy round trip against the real API are proved in
``apps/api/tests/test_connector_approval_status.py``.
"""

from __future__ import annotations

import asyncio
import base64
import json
import ssl
import time
from collections.abc import Awaitable, Callable
from pathlib import Path
from typing import Any
from unittest import mock

import aiohttp
import pytest
from aiohttp import web
from aiohttp.test_utils import TestServer, make_mocked_request
from curie_connector_proxy import caller, proof, server
from curie_worker import caller_token

from apps.worker.tests.test_connector_proxy_proof import (
    _AUDIENCE,
    _CALLER_PUBLIC,
    _CALLER_SEED,
    _ISSUER,
    _https_server,
    _make_tls_bundle,
    _raw_http_post,
    _write_proxy_identity,
)

_NONCE = "nB5yM3oVq0wq3b8yP1zN5u7lQ2c4e6g8i0k2m4o6q8s"
_DECIDED = {"status": "rejected", "terminal": True, "resolved_at": "2026-12-09T08:00:00.123456Z"}
StatusHandler = Callable[[web.Request], Awaitable[web.StreamResponse]]


def _config(tmp_path: Path, ca_file: Path, api_port: int, upstream_port: int) -> server.ProxyConfig:
    identity_file, _proxy_key = _write_proxy_identity(tmp_path)
    return server.ProxyConfig.from_env(
        {
            server.LISTEN_PORT_ENV: "8480",
            server.UPSTREAM_PORT_ENV: str(upstream_port),
            server.PUBLIC_KEYS_ENV: _CALLER_PUBLIC,
            server.ADMITS_ENV: '["acme-dev"]',
            server.CONNECTOR_ENV: "billing",
            server.PROOF_REQUIRED_ENV: "true",
            server.PROOF_ISSUER_ENV: _ISSUER,
            server.PROOF_AUDIENCE_ENV: _AUDIENCE,
            server.PROOF_EXCHANGE_URL_ENV: (
                f"https://localhost:{api_port}/v1/connector-proofs/exchange"
            ),
            server.PROOF_CA_FILE_ENV: str(ca_file),
            server.PROOF_IDENTITY_FILE_ENV: str(identity_file),
        }
    )


async def _round_trip(
    tmp_path: Path,
    status_handler: StatusHandler,
    requests: list[tuple[str, dict[str, str], bytes]],
) -> tuple[list[tuple[int, dict[str, str], Any]], list[dict[str, Any]], int]:
    """Serve a stub API and a proxy; send ``requests`` to the proxy over loopback.

    Returns each answer (status, headers, JSON or text), what the stub API was
    asked (headers and body) and how many requests reached the implementation.
    A request header ``X-Method`` picks a method other than POST, and ``X-Raw``
    sends the path exactly as written.
    """
    ca_file, _wrong, leaf_file, leaf_key_file = _make_tls_bundle(tmp_path)
    asked: list[dict[str, Any]] = []
    upstream_hits = 0

    async def handle_status(request: web.Request) -> web.StreamResponse:
        asked.append({"headers": dict(request.headers), "body": await request.read()})
        return await status_handler(request)

    async def handle_upstream(_: web.Request) -> web.Response:
        nonlocal upstream_hits
        upstream_hits += 1
        return web.json_response({"from": "implementation"})

    api = web.Application()
    api.router.add_post("/v1/connector-proofs/approval-status", handle_status)
    upstream_app = web.Application()
    upstream_app.router.add_route("*", "/{tail:.*}", handle_upstream)
    tls = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    tls.load_cert_chain(str(leaf_file), str(leaf_key_file))
    answers: list[tuple[int, dict[str, str], Any]] = []
    async with (
        _https_server(api, tls) as api_port,
        TestServer(upstream_app) as upstream_srv,
    ):
        config = _config(tmp_path, ca_file, api_port, upstream_srv.port)
        async with (
            TestServer(server.make_app(config), host="127.0.0.1") as proxy_srv,
            aiohttp.ClientSession() as client,
        ):
            for path, headers, body in requests:
                if headers.get("X-Raw"):
                    # Sent byte for byte: the client library would normalize the path.
                    status, raw = await _raw_http_post(
                        proxy_srv.port, path, [("Content-Type", "application/json")], body
                    )
                    answers.append((status, {}, raw.decode("utf-8", "replace")))
                    continue
                method = headers.get("X-Method", "POST")
                async with client.request(
                    method,
                    proxy_srv.make_url(path),
                    headers={k: v for k, v in headers.items() if k != "X-Method"},
                    data=body,
                ) as resp:
                    text = await resp.text()
                    try:
                        payload: Any = json.loads(text)
                    except ValueError:
                        payload = text
                    answers.append((resp.status, dict(resp.headers), payload))
    return answers, asked, upstream_hits


def _json(body: Any) -> tuple[str, dict[str, str], bytes]:
    return (
        server.APPROVAL_STATUS_PATH,
        {"Content-Type": "application/json"},
        json.dumps(body).encode(),
    )


def test_loopback_read_signs_the_api_call_and_returns_only_the_closed_answer(
    tmp_path: Path,
) -> None:
    """@spec CONNECTOR-APPROVAL-STATUS-4."""

    async def decided(_: web.Request) -> web.Response:
        return web.json_response(_DECIDED)

    answers, asked, upstream_hits = asyncio.run(
        _round_trip(tmp_path, decided, [_json({"nonce": _NONCE})])
    )
    ((status, headers, body),) = answers
    assert (status, body) == (200, _DECIDED)
    assert headers["Cache-Control"] == "no-store"
    assert "X-Curie-Connector-Proxy-Auth" not in headers
    (call,) = asked
    assert json.loads(call["body"]) == {"nonce": _NONCE}
    auth = call["headers"]["X-Curie-Connector-Proxy-Auth"]
    claims = json.loads(_b64url(auth.split(".")[1]))
    assert (claims["aud"], claims["role"], claims["sub"]) == (
        f"{_ISSUER}:connector-proof-exchange",
        "proxy",
        _AUDIENCE,
    )
    # Nothing the proxy holds leaves it: not the authorization, not the key.
    assert auth not in json.dumps(body) and "PRIVATE KEY" not in json.dumps(body)
    assert upstream_hits == 0


def test_a_withdrawn_answer_passes_through(tmp_path: Path) -> None:
    """@spec CONNECTOR-APPROVAL-STATUS-4: a withdrawal is a final answer, not an outage."""
    withdrawn = {**_DECIDED, "status": "withdrawn"}

    async def reply(_: web.Request) -> web.Response:
        return web.json_response(withdrawn)

    answers, _asked, _hits = asyncio.run(
        _round_trip(tmp_path, reply, [_json({"nonce": _NONCE})])
    )
    assert [(status, body) for status, _h, body in answers] == [(200, withdrawn)]


def _b64url(segment: str) -> bytes:
    return base64.urlsafe_b64decode(segment + "=" * (-len(segment) % 4))


def test_unknown_approval_is_a_404_and_other_api_answers_fail_closed(tmp_path: Path) -> None:
    """@spec CONNECTOR-APPROVAL-STATUS-4.

    The API's ``approval_not_found`` is the only 404 passed on; an extra or
    inconsistent field, a bare 404 from an older API, a refusal or an outage
    all become a bounded refusal with no API text in it.
    """
    replies = iter(
        [
            web.json_response({"detail": "approval_not_found"}, status=404),
            web.json_response({**_DECIDED, "resolved_by": "someone@example.com"}),
            web.json_response({"status": "pending", "terminal": True, "resolved_at": None}),
            web.json_response({"status": "cancelled", "terminal": True, "resolved_at": None}),
            web.json_response({"status": ["pending"], "terminal": False, "resolved_at": None}),
            web.json_response({**_DECIDED, "resolved_at": "2026-02-31T25:61:61Z"}),
            web.json_response({**_DECIDED, "terminal": 1}),
            web.json_response({"detail": "Not Found"}, status=404),
            web.json_response({"detail": "invalid_proxy_auth"}, status=401),
            web.json_response({"detail": "authority_unavailable"}, status=503),
        ]
    )

    async def reply(_: web.Request) -> web.Response:
        return next(replies)

    answers, asked, upstream_hits = asyncio.run(
        _round_trip(tmp_path, reply, [_json({"nonce": _NONCE})] * 10)
    )
    assert [(status, body) for status, _h, body in answers] == [
        (404, {"detail": "approval_not_found"}),
        *[(503, {"detail": "authority_unavailable"})] * 7,
        (403, {"detail": "binding_mismatch"}),
        (503, {"detail": "authority_unavailable"}),
    ]
    assert all(headers["Cache-Control"] == "no-store" for _s, headers, _b in answers)
    assert len(asked) == 10 and upstream_hits == 0


@pytest.mark.parametrize(
    "request_parts",
    [
        _json({"nonce": _NONCE, "extra": 1}),
        _json({"nonce": 7}),
        _json({"nonce": ""}),
        _json({"nonce": "a/b"}),
        _json({"nonce": "x" * 129}),
        _json(["nonce"]),
        (server.APPROVAL_STATUS_PATH, {}, b'{"nonce": "a", "nonce": "b"}'),
        (server.APPROVAL_STATUS_PATH, {}, b'{"nonce": NaN}'),
        (server.APPROVAL_STATUS_PATH, {}, b"x" * 2048),
    ],
)
def test_malformed_requests_never_reach_the_api(
    tmp_path: Path, request_parts: tuple[str, dict[str, str], bytes]
) -> None:
    """@spec CONNECTOR-APPROVAL-STATUS-4."""

    async def unreachable(_: web.Request) -> web.Response:
        raise AssertionError("the API must not be asked")

    answers, asked, upstream_hits = asyncio.run(_round_trip(tmp_path, unreachable, [request_parts]))
    assert [(status, body) for status, _h, body in answers] == [(422, {"detail": "malformed"})]
    assert asked == [] and upstream_hits == 0


def test_every_spelling_of_the_path_is_answered_by_the_proxy(tmp_path: Path) -> None:
    """@spec CONNECTOR-APPROVAL-STATUS-4: no spelling is forwarded to the implementation."""

    async def decided(_: web.Request) -> web.Response:
        return web.json_response(_DECIDED)

    body = json.dumps({"nonce": _NONCE}).encode()
    spellings = [
        "/_curie/approval-status/",
        "/_curie//approval-status",
        "/_curie/approval-status;x=y",
        "/_curie/%61pproval-status",
        "/_CURIE/Approval-Status",
        "/_curie/x/../approval-status",
    ]
    answers, asked, upstream_hits = asyncio.run(
        _round_trip(
            tmp_path,
            decided,
            [(path, {"X-Raw": "1"}, body) for path in spellings]
            + [(server.APPROVAL_STATUS_PATH, {"X-Method": "GET"}, b"")],
        )
    )
    assert [status for status, _h, _b in answers] == [200] * len(spellings) + [405]
    assert len(asked) == len(spellings) and upstream_hits == 0


def test_a_non_loopback_peer_is_refused_without_contacting_anything() -> None:
    """@spec CONNECTOR-APPROVAL-STATUS-4.

    A caller from another pod reaches the same listener, so the path answers
    only this pod's loopback. The peer address is the socket's, which a real
    listener cannot be made to report from a non-loopback source in CI.
    """
    config = server.ProxyConfig(
        listen_port=8480,
        upstream_port=1,
        public_keys=(),
        admits=frozenset(),
        proof=mock.sentinel.proof,  # never read: the refusal comes first
    )
    app = server.make_app(config)
    for peer in ("10.0.0.5", "192.0.2.10", "::ffff:10.0.0.5", "2001:db8::1"):
        transport = mock.Mock()
        transport.get_extra_info.side_effect = lambda name, default=None, p=peer: (
            (p, 40000) if name == "peername" else default
        )
        request = make_mocked_request(
            "POST",
            server.APPROVAL_STATUS_PATH,
            headers={"Content-Type": "application/json"},
            app=app,
            transport=transport,
        )
        assert request.remote == peer
        response = asyncio.run(server._decide_and_forward(request, []))
        assert response.status == 404, peer
        assert json.loads(response.body) == {"detail": "not_found"}


def test_a_proxy_without_proof_identity_cannot_read_status(tmp_path: Path) -> None:
    """@spec CONNECTOR-APPROVAL-STATUS-4: without its identity the proxy signs nothing."""

    async def run() -> tuple[int, Any]:
        async def upstream(_: web.Request) -> web.Response:
            raise AssertionError("the implementation must not be asked")

        app = web.Application()
        app.router.add_route("*", "/{tail:.*}", upstream)
        async with TestServer(app) as upstream_srv:
            config = server.ProxyConfig.from_env(
                {
                    server.LISTEN_PORT_ENV: "8480",
                    server.UPSTREAM_PORT_ENV: str(upstream_srv.port),
                    server.PUBLIC_KEYS_ENV: _CALLER_PUBLIC,
                    server.ADMITS_ENV: '["acme-dev"]',
                }
            )
            async with (
                TestServer(server.make_app(config), host="127.0.0.1") as proxy_srv,
                aiohttp.ClientSession() as client,
                client.post(
                    proxy_srv.make_url(server.APPROVAL_STATUS_PATH), json={"nonce": _NONCE}
                ) as resp,
            ):
                return resp.status, await resp.json()

    assert asyncio.run(run()) == (503, {"detail": "authority_unavailable"})


def _chunked(*parts: bytes) -> StatusHandler:
    """An API answer written in separate chunks, each flushed before the next."""

    async def reply(request: web.Request) -> web.StreamResponse:
        response = web.StreamResponse(headers={"Content-Type": "application/json"})
        response.enable_chunked_encoding()
        await response.prepare(request)
        for part in parts:
            await response.write(part)
        await response.write_eof()
        return response

    return reply


@pytest.mark.parametrize(
    ("parts", "expected"),
    [
        # A valid answer split across chunks is read whole.
        ((b'{"status": "rejected", "terminal": tr', b'ue, "resolved_at": null}'), 200),
        # A complete object followed by more bytes is not an answer.
        ((json.dumps(_DECIDED).encode(), b' {"status": "approved"}'), 503),
    ],
)
def test_the_api_answer_is_read_to_its_end(
    tmp_path: Path, parts: tuple[bytes, ...], expected: int
) -> None:
    """@spec CONNECTOR-APPROVAL-STATUS-4."""
    answers, _asked, _hits = asyncio.run(
        _round_trip(tmp_path, _chunked(*parts), [_json({"nonce": _NONCE})])
    )
    assert [status for status, _h, _b in answers] == [expected]


class _Trickle:
    """A body stream that hands out one part per read, as a slow network does."""

    def __init__(self, *parts: bytes) -> None:
        self._parts = list(parts)

    async def read(self, n: int = -1) -> bytes:
        if not self._parts:
            return b""
        part = self._parts.pop(0)
        if 0 <= n < len(part):
            self._parts.insert(0, part[n:])
            part = part[:n]
        return part


def test_the_body_reader_keeps_reading_past_the_first_chunk() -> None:
    """@spec CONNECTOR-APPROVAL-STATUS-4: a first chunk that parses is not the whole answer."""
    whole = json.dumps(_DECIDED).encode()
    assert asyncio.run(proof._read_to_eof(_Trickle(whole, b" trailing"), 4096)) == (
        whole + b" trailing"
    )
    assert asyncio.run(proof._read_to_eof(_Trickle(whole[:9], whole[9:]), 4096)) == whole
    assert len(asyncio.run(proof._read_to_eof(_Trickle(b"x" * 10, b"y" * 10), 12))) == 13


def test_a_route_the_bundle_already_declared_on_the_path_keeps_it(tmp_path: Path) -> None:
    """@spec CONNECTOR-APPROVAL-STATUS-4: an existing bundle's route is not taken over."""

    async def run() -> tuple[int, Any, list[str]]:
        hits: list[str] = []

        async def implementation(request: web.Request) -> web.Response:
            hits.append(request.path)
            return web.json_response({"from": "implementation"})

        app = web.Application()
        app.router.add_route("*", "/{tail:.*}", implementation)
        async with TestServer(app) as upstream_srv:
            config = server.ProxyConfig.from_env(
                {
                    server.LISTEN_PORT_ENV: "8480",
                    server.UPSTREAM_PORT_ENV: str(upstream_srv.port),
                    server.PUBLIC_KEYS_ENV: _CALLER_PUBLIC,
                    server.ADMITS_ENV: '["acme-dev"]',
                    server.CONNECTOR_ENV: "billing",
                    server.ROUTES_ENV: json.dumps(
                        [
                            {
                                "path": server.APPROVAL_STATUS_PATH,
                                "methods": ["POST"],
                                "max_body_bytes": 1024,
                            }
                        ]
                    ),
                }
            )
            token = caller_token.mint_route(
                _CALLER_SEED, agent="acme-dev", connector="billing", exp=int(time.time()) + 120
            )
            async with (
                TestServer(server.make_app(config), host="127.0.0.1") as proxy_srv,
                aiohttp.ClientSession() as client,
                client.post(
                    proxy_srv.make_url(server.APPROVAL_STATUS_PATH),
                    headers={caller.HEADER: token},
                    json={"nonce": _NONCE},
                ) as resp,
            ):
                return resp.status, await resp.json(), hits

    assert asyncio.run(run()) == (
        200,
        {"from": "implementation"},
        [server.APPROVAL_STATUS_PATH],
    )
