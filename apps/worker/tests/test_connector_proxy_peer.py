"""ADR 0297 Run 6: peer ingress at the receiving connector's caller proxy."""

from __future__ import annotations

import asyncio
import dataclasses
import json
import time
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any
from unittest.mock import Mock
from urllib.parse import urlsplit
from uuid import UUID, uuid4

import aiohttp
import pytest
from aiohttp import web
from aiohttp.test_utils import TestServer
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from curie_connector_auth import PinnedKeys, Verifier, upload_sha256
from curie_connector_auth._wire import b64encode, public_jwk
from curie_connector_proxy import caller, hosting, server

from apps.worker.tests.test_connector_proxy_proof import (
    _AGENT_SUB,
    _AUDIENCE,
    _CALLER_PUBLIC,
    _ISSUER,
    _TENANT,
    _make_tls_bundle,
    _write_proxy_identity,
)

_PEER_AUD = f"urn:curie:connector:{_TENANT}:{UUID('55555555-5555-4555-8555-555555555555')}"
_OTHER_PEER = f"urn:curie:connector:{_TENANT}:{UUID('66666666-6666-4666-8666-666666666666')}"
_OTHER_AGENT = f"urn:curie:agent:{_TENANT}:{UUID('77777777-7777-4777-8777-777777777777')}"
_UPLOAD_PATH = "/v1/upload"
_CLOSED_EXCHANGE = "https://localhost:1/v1/connector-proofs/exchange"


def _call(tool: str) -> bytes:
    return json.dumps(
        {
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/call",
            "params": {"name": tool, "arguments": {"id": "a"}},
        }
    ).encode()


@dataclass
class _Upstream:
    seen: list[dict[str, Any]] = field(default_factory=list)


class _SpendRecorder:
    def __init__(self) -> None:
        self.spent: list[str] = []

    def spend(self, jti: str, ttl: int) -> bool:
        del ttl
        self.spent.append(jti)
        return True


class _Signer:
    def __init__(self) -> None:
        self.key = Ed25519PrivateKey.generate()

    def keys(self) -> PinnedKeys:
        workload = json.dumps({"keys": [public_jwk(self.key.public_key())]})
        approval = json.dumps({"keys": [public_jwk(Ed25519PrivateKey.generate().public_key())]})
        return PinnedKeys(workload.encode(), approval.encode())

    def token(
        self,
        *,
        sub: str = _PEER_AUD,
        act: str | None = _AGENT_SUB,
        aud: str = _AUDIENCE,
        scope: str = "mcp",
        body_sha256: str | None = None,
    ) -> str:
        header = {
            "alg": "EdDSA",
            "typ": "curie-workload+jwt",
            "kid": public_jwk(self.key.public_key())["kid"],
        }
        now = int(time.time())
        claims: dict[str, Any] = {
            "iss": _ISSUER,
            "tenant_id": str(_TENANT),
            "aud": aud,
            "sub": sub,
            "act": {"sub": act} if act is not None else None,
            "iat": now,
            "exp": now + 120,
            "jti": str(uuid4()),
            "scope": scope,
        }
        if body_sha256 is not None:
            claims["body_sha256"] = body_sha256
        h64 = b64encode(json.dumps(header, separators=(",", ":")).encode())
        p64 = b64encode(json.dumps(claims, separators=(",", ":")).encode())
        return f"{h64}.{p64}.{b64encode(self.key.sign(f'{h64}.{p64}'.encode('ascii')))}"


def _peer(signer: _Signer) -> server.PeerConfig:
    return server.PeerConfig(
        callers=frozenset({_PEER_AUD}),
        admits=frozenset({_AGENT_SUB}),
        verifier=Verifier(_ISSUER, _AUDIENCE, signer.keys()),
    )


def _env(tmp_path: Path, upstream_port: int, **extra: str) -> dict[str, str]:
    ca_file, _wrong, _leaf, _key = _make_tls_bundle(tmp_path)
    identity_file, _proxy_key = _write_proxy_identity(tmp_path)
    return {
        server.LISTEN_PORT_ENV: "8480",
        server.UPSTREAM_PORT_ENV: str(upstream_port),
        server.PUBLIC_KEYS_ENV: _CALLER_PUBLIC,
        server.ADMITS_ENV: '["acme-dev"]',
        server.CONNECTOR_ENV: "ledger",
        server.GATED_TOOLS_ENV: '["ledger/write_item"]',
        server.ROUTES_ENV: json.dumps(
            [{"path": "/hooks/item", "methods": ["POST"], "max_body_bytes": 4096}]
        ),
        server.PROOF_REQUIRED_ENV: "true",
        server.PROOF_ISSUER_ENV: _ISSUER,
        server.PROOF_AUDIENCE_ENV: _AUDIENCE,
        server.PROOF_EXCHANGE_URL_ENV: _CLOSED_EXCHANGE,
        server.PROOF_CA_FILE_ENV: str(ca_file),
        server.PROOF_IDENTITY_FILE_ENV: str(identity_file),
        **extra,
    }


@asynccontextmanager
async def _peer_proxy(
    tmp_path: Path, signer: _Signer, *, with_peer: bool = True
) -> AsyncIterator[tuple[TestServer, _Upstream, _SpendRecorder]]:
    upstream = _Upstream()

    async def handle_upstream(request: web.Request) -> web.Response:
        upstream.seen.append(
            {
                "path": request.path,
                "headers": list(request.headers.items()),
                "body": await request.read(),
            }
        )
        return web.json_response({"jsonrpc": "2.0", "id": 1, "result": {"ok": True}})

    upstream_app = web.Application()
    upstream_app.router.add_route("*", "/{tail:.*}", handle_upstream)
    async with TestServer(upstream_app) as upstream_srv:
        config = server.ProxyConfig.from_env(_env(tmp_path, upstream_srv.port))
        spends = _SpendRecorder()
        config = dataclasses.replace(
            config, grant_store=spends, peer=_peer(signer) if with_peer else None
        )
        async with TestServer(server.make_app(config)) as proxy:
            yield proxy, upstream, spends


async def _post(
    proxy: TestServer, path: str, headers: dict[str, str], body: bytes
) -> tuple[int, Any]:
    async with aiohttp.ClientSession() as client:
        async with client.post(
            proxy.make_url(path),
            headers={"Content-Type": "application/json", **headers},
            data=body,
        ) as resp:
            text = await resp.text()
            try:
                return resp.status, json.loads(text)
            except ValueError:
                return resp.status, text


def _code(payload: Any) -> str:
    return str(payload["error"]["data"]["curie_proof"])


def test_peer_call_is_verified_and_forwarded_with_the_same_token(tmp_path: Path) -> None:
    async def run() -> None:
        signer = _Signer()
        async with _peer_proxy(tmp_path, signer) as (proxy, upstream, spends):
            token = signer.token()
            status, payload = await _post(
                proxy, "/mcp", {"X-Curie-Workload": token}, _call("read_item")
            )
            assert status == 200, payload
            assert len(upstream.seen) == 1
            forwarded = [(k.lower(), v) for k, v in upstream.seen[0]["headers"]]
            assert [v for k, v in forwarded if k == "x-curie-workload"] == [token]
            assert caller.HEADER.lower() not in {k for k, _ in forwarded}
            assert spends.spent == []

    asyncio.run(run())


@pytest.mark.parametrize(
    "extra",
    [
        {},
        {server.GRANT_HEADER: "grant.token.value"},
        {"X-Curie-Approval": "approval.token.value"},
        {server.GRANT_HEADER: "grant.token.value", "X-Curie-Approval": "approval.token.value"},
    ],
)
def test_peer_gated_tool_is_refused_whatever_grant_or_approval_it_carries(
    tmp_path: Path, extra: dict[str, str]
) -> None:
    async def run() -> None:
        signer = _Signer()
        async with _peer_proxy(tmp_path, signer) as (proxy, upstream, spends):
            headers = {"X-Curie-Workload": signer.token(), **extra}
            status, payload = await _post(proxy, "/mcp", headers, _call("write_item"))
            assert status == 403, payload
            assert _code(payload) == "peer_gated_tool"
            assert upstream.seen == []
            assert spends.spent == []

    asyncio.run(run())


@pytest.mark.parametrize(
    ("token_args", "code"),
    [
        ({"sub": _OTHER_PEER}, "binding_mismatch"),
        ({"act": None, "sub": _AGENT_SUB}, "binding_mismatch"),
        ({"act": _OTHER_AGENT}, "binding_mismatch"),
        ({"aud": _PEER_AUD}, "wrong_audience"),
        ({"scope": "upload", "body_sha256": "0" * 64}, "binding_mismatch"),
    ],
)
def test_peer_call_refusals_reach_nothing(
    tmp_path: Path, token_args: dict[str, Any], code: str
) -> None:
    async def run() -> None:
        signer = _Signer()
        async with _peer_proxy(tmp_path, signer) as (proxy, upstream, _spends):
            headers = {"X-Curie-Workload": signer.token(**token_args)}
            status, payload = await _post(proxy, "/mcp", headers, _call("read_item"))
            assert status == 403, payload
            assert _code(payload) == code
            assert upstream.seen == []

    asyncio.run(run())


def test_peer_call_with_a_foreign_signature_or_on_a_route_is_refused(tmp_path: Path) -> None:
    async def run() -> None:
        signer = _Signer()
        async with _peer_proxy(tmp_path, signer) as (proxy, upstream, _spends):
            foreign = _Signer().token()
            status, payload = await _post(
                proxy, "/mcp", {"X-Curie-Workload": foreign}, _call("read_item")
            )
            assert status == 403 and _code(payload) == "unknown_key", payload
            status, payload = await _post(
                proxy, "/hooks/item", {"X-Curie-Workload": signer.token()}, b"{}"
            )
            assert status == 403 and _code(payload) == "binding_mismatch", payload
            assert upstream.seen == []

    asyncio.run(run())


async def _send(
    proxy: TestServer, method: str, path: str, headers: dict[str, str], body: bytes | None
) -> tuple[int, Any]:
    async with aiohttp.ClientSession(skip_auto_headers=("Content-Type",)) as client:
        async with client.request(method, proxy.make_url(path), headers=headers, data=body) as resp:
            text = await resp.text()
            try:
                return resp.status, json.loads(text)
            except ValueError:
                return resp.status, text


@pytest.mark.parametrize(
    ("method", "path", "body", "code"),
    [
        ("GET", "/admin", None, "binding_mismatch"),
        ("POST", "/metrics", b"", "binding_mismatch"),
        ("POST", "/mcp/", None, "binding_mismatch"),
        ("POST", "/MCP", None, "binding_mismatch"),
        ("DELETE", "/mcp/../reload", None, "binding_mismatch"),
        ("POST", "/mcp", None, "malformed"),
        ("POST", "/mcp", b"", "malformed"),
    ],
)
def test_peer_reaches_only_a_json_rpc_post_or_session_call_on_mcp(
    tmp_path: Path, method: str, path: str, body: bytes | None, code: str
) -> None:
    async def run() -> None:
        signer = _Signer()
        async with _peer_proxy(tmp_path, signer) as (proxy, upstream, _spends):
            headers = {"X-Curie-Workload": signer.token()}
            if method == "POST":
                headers["Content-Type"] = "application/json"
            status, payload = await _send(proxy, method, path, headers, body)
            assert status == 403, payload
            assert _code(payload) == code
            assert upstream.seen == []

            # The MCP session calls on /mcp itself still reach the server.
            status, payload = await _send(
                proxy, "GET", "/mcp", {"X-Curie-Workload": signer.token()}, None
            )
            assert status == 200, payload
            assert [seen["path"] for seen in upstream.seen] == ["/mcp"]

    asyncio.run(run())


def test_peer_token_without_peer_configuration_or_in_underscore_spelling_is_no_peer_call(
    tmp_path: Path,
) -> None:
    async def run() -> None:
        signer = _Signer()
        async with _peer_proxy(tmp_path, signer, with_peer=False) as (proxy, upstream, _s):
            status, payload = await _post(
                proxy, "/mcp", {"X-Curie-Workload": signer.token()}, _call("read_item")
            )
            assert status == 403
            assert payload["error"]["data"] == {"curie_caller": "missing"}
            assert upstream.seen == []
        async with _peer_proxy(tmp_path, signer) as (proxy, upstream, _s):
            status, payload = await _post(
                proxy, "/mcp", {"X_Curie_Workload": signer.token()}, _call("read_item")
            )
            assert status == 403
            assert payload["error"]["data"] == {"curie_caller": "missing"}
            assert upstream.seen == []

    asyncio.run(run())


def test_peer_env_is_validated(tmp_path: Path) -> None:
    base = _env(tmp_path, 9000)
    good = {
        **base,
        server.PEER_CALLERS_ENV: json.dumps([_PEER_AUD]),
        server.PEER_ADMITS_ENV: json.dumps([_AGENT_SUB]),
    }
    config = server.ProxyConfig.from_env(good)
    assert config.peer is not None
    assert config.peer.callers == frozenset({_PEER_AUD})
    assert config.peer.admits == frozenset({_AGENT_SUB})
    assert server.ProxyConfig.from_env(base).peer is None

    for env, message in (
        ({**good, server.PEER_ADMITS_ENV: ""}, server.PEER_ADMITS_ENV),
        ({**good, server.PEER_CALLERS_ENV: ""}, server.PEER_CALLERS_ENV),
        ({**good, server.PEER_CALLERS_ENV: json.dumps([_AUDIENCE])}, "own peer caller"),
        ({**good, server.PEER_CALLERS_ENV: '["urn:curie:connector:x:y"]'}, "URNs"),
        ({**good, server.PEER_ADMITS_ENV: json.dumps([_PEER_AUD])}, "URNs"),
        ({**good, server.PEER_ADMITS_ENV: json.dumps([_AGENT_SUB, _AGENT_SUB])}, "twice"),
        ({**good, server.PEER_CALLERS_ENV: "not json"}, "URNs"),
    ):
        with pytest.raises(ValueError, match=message):
            server.ProxyConfig.from_env(env)
    without_proof = {k: v for k, v in good.items() if not k.startswith("CURIE_CALLER_PROXY_PROOF_")}
    without_proof[server.GATED_TOOLS_ENV] = "[]"
    with pytest.raises(ValueError, match=server.PROOF_REQUIRED_ENV):
        server.ProxyConfig.from_env(without_proof)


def _host_document(tmp_path: Path, *, upload_proof: bool) -> dict[str, Any]:
    return {
        "version": 1,
        "connector": "ledger",
        "listener": {"host": "127.0.0.1", "port": 8080, "insecure_http": True},
        "implementation": {"command": ["python3", "/opt/connector/server.py"], "port": 8000},
        "public_keys": [_CALLER_PUBLIC],
        "admits": ["acme-dev"],
        "gated_tools": [],
        "grant_store": {"host": "valkey", "port": 6379, "username": "ledger"},
        "proof_required": True,
        "proof": {
            "issuer": _ISSUER,
            "audience": _AUDIENCE,
            "jwks_origin": "https://localhost:8443",
            "exchange_url": "https://localhost:8443/v1/connector-proofs/exchange",
            "ca_file": str(tmp_path / "ca.pem"),
            "proxy_identity_file": str(tmp_path / "identity.json"),
        },
        "peer_callers": [_PEER_AUD],
        "peer_admits": [_AGENT_SUB],
        "upload": {
            "listener": {"host": "127.0.0.1", "port": 8081, "insecure_http": True},
            "upstream_port": 8001,
            "path": _UPLOAD_PATH,
            "max_body_bytes": 4096,
            "proof_required": upload_proof,
        },
    }


def test_static_host_peer_config_reaches_both_listeners_only_with_upload_proof(
    tmp_path: Path,
) -> None:
    _make_tls_bundle(tmp_path)
    _write_proxy_identity(tmp_path)
    env = {hosting.PASSWORD_ENV: "test-password"}
    main, upload = hosting.HostConfig.model_validate(
        _host_document(tmp_path, upload_proof=True)
    ).proxy_configs(env)
    assert main.peer is not None and main.peer.callers == frozenset({_PEER_AUD})
    assert upload is not None and upload.peer is not None
    main, upload = hosting.HostConfig.model_validate(
        _host_document(tmp_path, upload_proof=False)
    ).proxy_configs(env)
    assert main.peer is not None
    assert upload is not None and upload.peer is None

    lone = _host_document(tmp_path, upload_proof=True)
    lone["peer_admits"] = []
    with pytest.raises(ValueError, match="configured together"):
        hosting.HostConfig.model_validate(lone)
    no_proof = _host_document(tmp_path, upload_proof=False)
    no_proof["proof_required"] = False
    del no_proof["proof"]
    with pytest.raises(ValueError, match="require proof_required"):
        hosting.HostConfig.model_validate(no_proof)


def test_static_host_peer_keys_come_from_its_jwks_origin(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _make_tls_bundle(tmp_path)
    _write_proxy_identity(tmp_path)
    origins: list[str] = []
    real = server.OnlineKeys

    def recording(origin: str, ca_pem: bytes) -> Any:
        origins.append(origin)
        return real(origin, ca_pem)

    monkeypatch.setattr(server, "OnlineKeys", recording)
    document = _host_document(tmp_path, upload_proof=True)
    document["proof"]["jwks_origin"] = "https://keys.localhost:9443"
    hosting.HostConfig.model_validate(document).proxy_configs({hosting.PASSWORD_ENV: "pw"})
    assert origins and set(origins) == {"https://keys.localhost:9443"}

    origins.clear()
    server.ProxyConfig.from_env(
        _env(
            tmp_path,
            9000,
            **{
                server.PEER_CALLERS_ENV: json.dumps([_PEER_AUD]),
                server.PEER_ADMITS_ENV: json.dumps([_AGENT_SUB]),
            },
        )
    )
    assert origins == [f"https://{urlsplit(_CLOSED_EXCHANGE).netloc}"]


@pytest.mark.parametrize(
    ("claims", "code"),
    [
        (None, "malformed"),
        ({"sub": _OTHER_PEER}, "binding_mismatch"),
        ({"act": _OTHER_AGENT}, "binding_mismatch"),
    ],
    ids=["invalid-token", "disallowed-peer", "disallowed-originating-agent"],
)
def test_peer_upload_refuses_before_opening_a_spool(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    claims: dict[str, str] | None,
    code: str,
) -> None:
    async def run() -> None:
        _make_tls_bundle(tmp_path)
        _write_proxy_identity(tmp_path)
        signer = _Signer()
        _main, upload = hosting.HostConfig.model_validate(
            _host_document(tmp_path, upload_proof=True)
        ).proxy_configs({hosting.PASSWORD_ENV: "test-password"})
        assert upload is not None
        upload = dataclasses.replace(upload, peer=_peer(signer))
        token = (
            "invalid"
            if claims is None
            else signer.token(scope="upload", body_sha256=upload_sha256([b""]), **claims)
        )
        create_spool = Mock(side_effect=AssertionError("refused upload opened a spool"))
        monkeypatch.setattr(server, "_UploadSpool", create_spool)

        async with TestServer(server.make_app(upload)) as proxy:
            status, payload = await _post(proxy, _UPLOAD_PATH, {"X-Curie-Workload": token}, b"")

        create_spool.assert_not_called()
        assert status == 403 and _code(payload) == code, payload

    asyncio.run(run())


def test_peer_upload_is_bound_to_the_spooled_body(tmp_path: Path) -> None:
    async def run() -> None:
        _make_tls_bundle(tmp_path)
        _write_proxy_identity(tmp_path)
        signer = _Signer()
        seen: list[dict[str, Any]] = []

        async def handle_upstream(request: web.Request) -> web.Response:
            seen.append({"headers": list(request.headers.items()), "body": await request.read()})
            return web.json_response({"stored": True})

        app = web.Application()
        app.router.add_route("*", "/{tail:.*}", handle_upstream)
        async with TestServer(app) as upstream:
            document = _host_document(tmp_path, upload_proof=True)
            document["upload"]["upstream_port"] = upstream.port
            _main, upload = hosting.HostConfig.model_validate(document).proxy_configs(
                {hosting.PASSWORD_ENV: "test-password"}
            )
            assert upload is not None
            upload = dataclasses.replace(upload, peer=_peer(signer))
            body = b"id,amount\r\n1,10.00\r\n"
            digest = upload_sha256([body])
            async with TestServer(server.make_app(upload)) as proxy:
                good = signer.token(scope="upload", body_sha256=digest)
                headers = {"X-Curie-Workload": good, "Content-Type": "text/csv"}
                status, payload = await _post(proxy, _UPLOAD_PATH, headers, body)
                assert status == 200, payload
                assert len(seen) == 1 and seen[0]["body"] == body
                forwarded = [(k.lower(), v) for k, v in seen[0]["headers"]]
                assert [v for k, v in forwarded if k == "x-curie-workload"] == [good]

                other = signer.token(scope="upload", body_sha256=upload_sha256([b"other"]))
                status, payload = await _post(
                    proxy, _UPLOAD_PATH, {"X-Curie-Workload": other}, body
                )
                assert status == 403 and _code(payload) == "digest_mismatch", payload
                status, payload = await _post(
                    proxy, "/v1/elsewhere", {"X-Curie-Workload": good}, body
                )
                assert status == 403 and _code(payload) == "binding_mismatch", payload
                assert len(seen) == 1

    asyncio.run(run())
