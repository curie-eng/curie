"""ADR 0297 Run 2a tests for caller proxy workload proof and static hosting."""

from __future__ import annotations

import asyncio
import base64
import datetime
import hashlib
import ipaddress
import json
import ssl
import time
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4

import aiohttp
import pytest
from aiohttp import web
from aiohttp.test_utils import TestServer
from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from cryptography.x509.oid import ExtendedKeyUsageOID, NameOID
from curie_connector_auth import PinnedKeys, Verifier
from curie_connector_auth._wire import b64decode, b64encode, public_jwk
from curie_connector_proxy import caller, hosting, proof, server
from curie_worker import caller_token, connector_grant
from nacl.signing import SigningKey

_CALLER_SEED = base64.b64encode(bytes(range(32))).decode("ascii")
_CALLER_PUBLIC = base64.b64encode(bytes(SigningKey(bytes(range(32))).verify_key)).decode("ascii")
_TENANT = UUID("11111111-1111-4111-8111-111111111111")
_CONNECTOR_ID = UUID("22222222-2222-4222-8222-222222222222")
_AGENT_ID = UUID("33333333-3333-4333-8333-333333333333")
_INSTALL_ID = UUID("44444444-4444-4444-8444-444444444444")
_ISSUER = f"urn:curie:installation:{_INSTALL_ID}"
_AUDIENCE = f"urn:curie:connector:{_TENANT}:{_CONNECTOR_ID}"
_AGENT_SUB = f"urn:curie:agent:{_TENANT}:{_AGENT_ID}"
_EXCHANGE_AUD = f"{_ISSUER}:connector-proof-exchange"
_MCP_CALL = (
    b'{"jsonrpc":"2.0","id":1,"method":"tools/call",'
    b'"params":{"name":"read_item","arguments":{"id":"a"}}}'
)


def _make_tls_bundle(tmp_path: Path) -> tuple[Path, Path, Path, Path]:
    now = datetime.datetime.now(datetime.UTC)
    ca_key = ec.generate_private_key(ec.SECP256R1())
    ca_name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "fixture-ca")])
    ca_cert = (
        x509.CertificateBuilder()
        .subject_name(ca_name)
        .issuer_name(ca_name)
        .public_key(ca_key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(now - datetime.timedelta(minutes=5))
        .not_valid_after(now + datetime.timedelta(days=1))
        .add_extension(x509.BasicConstraints(ca=True, path_length=0), critical=True)
        .add_extension(
            x509.KeyUsage(
                digital_signature=False,
                content_commitment=False,
                key_encipherment=False,
                data_encipherment=False,
                key_agreement=False,
                key_cert_sign=True,
                crl_sign=True,
                encipher_only=False,
                decipher_only=False,
            ),
            critical=True,
        )
        .add_extension(
            x509.SubjectKeyIdentifier.from_public_key(ca_key.public_key()),
            critical=False,
        )
        .sign(ca_key, hashes.SHA256())
    )

    other_ca_key = ec.generate_private_key(ec.SECP256R1())
    other_ca_name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "other-ca")])
    other_ca_cert = (
        x509.CertificateBuilder()
        .subject_name(other_ca_name)
        .issuer_name(other_ca_name)
        .public_key(other_ca_key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(now - datetime.timedelta(minutes=5))
        .not_valid_after(now + datetime.timedelta(days=1))
        .add_extension(x509.BasicConstraints(ca=True, path_length=0), critical=True)
        .add_extension(
            x509.KeyUsage(
                digital_signature=False,
                content_commitment=False,
                key_encipherment=False,
                data_encipherment=False,
                key_agreement=False,
                key_cert_sign=True,
                crl_sign=True,
                encipher_only=False,
                decipher_only=False,
            ),
            critical=True,
        )
        .add_extension(
            x509.SubjectKeyIdentifier.from_public_key(other_ca_key.public_key()),
            critical=False,
        )
        .sign(other_ca_key, hashes.SHA256())
    )

    leaf_key = ec.generate_private_key(ec.SECP256R1())
    leaf_cert = (
        x509.CertificateBuilder()
        .subject_name(x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "localhost")]))
        .issuer_name(ca_name)
        .public_key(leaf_key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(now - datetime.timedelta(minutes=5))
        .not_valid_after(now + datetime.timedelta(days=1))
        .add_extension(x509.BasicConstraints(ca=False, path_length=None), critical=True)
        .add_extension(
            x509.SubjectKeyIdentifier.from_public_key(leaf_key.public_key()),
            critical=False,
        )
        .add_extension(
            x509.AuthorityKeyIdentifier.from_issuer_public_key(ca_key.public_key()),
            critical=False,
        )
        .add_extension(
            x509.KeyUsage(
                digital_signature=True,
                content_commitment=False,
                key_encipherment=False,
                data_encipherment=False,
                key_agreement=False,
                key_cert_sign=False,
                crl_sign=False,
                encipher_only=False,
                decipher_only=False,
            ),
            critical=True,
        )
        .add_extension(
            x509.SubjectAlternativeName(
                [
                    x509.DNSName("localhost"),
                    x509.IPAddress(ipaddress.IPv4Address("127.0.0.1")),
                ]
            ),
            critical=False,
        )
        .add_extension(
            x509.ExtendedKeyUsage([ExtendedKeyUsageOID.SERVER_AUTH]),
            critical=False,
        )
        .sign(ca_key, hashes.SHA256())
    )

    ca_file = tmp_path / "ca.pem"
    wrong_ca_file = tmp_path / "wrong-ca.pem"
    leaf_file = tmp_path / "leaf.pem"
    leaf_key_file = tmp_path / "leaf-key.pem"
    ca_file.write_bytes(ca_cert.public_bytes(serialization.Encoding.PEM))
    wrong_ca_file.write_bytes(other_ca_cert.public_bytes(serialization.Encoding.PEM))
    leaf_file.write_bytes(leaf_cert.public_bytes(serialization.Encoding.PEM))
    leaf_key_file.write_bytes(
        leaf_key.private_bytes(
            serialization.Encoding.PEM,
            serialization.PrivateFormat.PKCS8,
            serialization.NoEncryption(),
        )
    )
    return ca_file, wrong_ca_file, leaf_file, leaf_key_file


@asynccontextmanager
async def _https_server(app: web.Application, tls: ssl.SSLContext) -> AsyncIterator[int]:
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0, ssl_context=tls)
    await site.start()
    try:
        assert site._server is not None
        sockets = site._server.sockets
        assert sockets
        yield int(sockets[0].getsockname()[1])
    finally:
        await runner.cleanup()


async def _raw_http_post(
    port: int, path: str, headers: list[tuple[str, str]], body: bytes
) -> tuple[int, bytes]:
    reader, writer = await asyncio.open_connection("127.0.0.1", port)
    try:
        lines = [
            f"POST {path} HTTP/1.1",
            f"Host: 127.0.0.1:{port}",
            f"Content-Length: {len(body)}",
            "Connection: close",
            *(f"{name}: {value}" for name, value in headers),
        ]
        writer.write(("\r\n".join(lines) + "\r\n\r\n").encode("ascii") + body)
        await writer.drain()
        raw = await reader.read()
    finally:
        writer.close()
        await writer.wait_closed()
    head, _, payload = raw.partition(b"\r\n\r\n")
    status_line = head.split(b"\r\n", 1)[0].decode("ascii")
    return int(status_line.split(" ", 2)[1]), payload


def _write_proxy_identity(
    tmp_path: Path, *, audience: str = _AUDIENCE, issuer: str = _ISSUER
) -> tuple[Path, Ed25519PrivateKey]:
    key = Ed25519PrivateKey.generate()
    jwk = public_jwk(key.public_key())
    pem = key.private_bytes(
        serialization.Encoding.PEM,
        serialization.PrivateFormat.PKCS8,
        serialization.NoEncryption(),
    ).decode("ascii")
    identity_file = tmp_path / "identity.json"
    identity_file.write_text(
        json.dumps(
            {
                "version": 1,
                "connector_id": str(_CONNECTOR_ID),
                "tenant_id": str(_TENANT),
                "audience": audience,
                "issuer": issuer,
                "exchange_audience": f"{issuer}:connector-proof-exchange",
                "kid": jwk["kid"],
                "private_key_pem": pem,
            }
        ),
        encoding="utf-8",
    )
    return identity_file, key


def _mint_workload_jwt(signing_key: Ed25519PrivateKey, *, now: int, exp: int) -> str:
    jwk = public_jwk(signing_key.public_key())
    header = {"alg": "EdDSA", "typ": "curie-workload+jwt", "kid": jwk["kid"]}
    claims = {
        "iss": _ISSUER,
        "tenant_id": str(_TENANT),
        "aud": _AUDIENCE,
        "sub": _AGENT_SUB,
        "act": None,
        "iat": now,
        "exp": exp,
        "jti": str(uuid4()),
        "scope": "mcp",
    }
    h64 = b64encode(json.dumps(header, separators=(",", ":")).encode())
    p64 = b64encode(json.dumps(claims, separators=(",", ":")).encode())
    sig = b64encode(signing_key.sign(f"{h64}.{p64}".encode("ascii")))
    return f"{h64}.{p64}.{sig}"


class _MemoryGrantStore:
    def __init__(self) -> None:
        self.spent: list[str] = []

    def spend(self, jti: str, ttl: int) -> bool:
        del ttl
        if jti in self.spent:
            return False
        self.spent.append(jti)
        return True


def test_proxy_obtains_workload_proof_strips_forged_headers_and_preserves_authorization(
    tmp_path: Path,
) -> None:
    async def run() -> None:
        ca_file, _wrong_ca, leaf_file, leaf_key_file = _make_tls_bundle(tmp_path)
        identity_file, proxy_key = _write_proxy_identity(tmp_path)
        workload_signer = Ed25519PrivateKey.generate()
        approval_signer = Ed25519PrivateKey.generate()
        now = int(time.time())
        cct = caller_token.mint(_CALLER_SEED, agent="acme-dev", exp=now + 120)

        exchange_seen: list[dict[str, Any]] = []
        upstream_seen: list[dict[str, Any]] = []

        async def handle_exchange(request: web.Request) -> web.Response:
            auth_header = request.headers.get("X-Curie-Connector-Proxy-Auth", "")
            h64, p64, s64 = auth_header.split(".")
            header = json.loads(b64decode(h64))
            payload = json.loads(b64decode(p64))
            proxy_key.public_key().verify(b64decode(s64, size=64), f"{h64}.{p64}".encode("ascii"))
            assert header == {
                "alg": "EdDSA",
                "typ": "curie-connector-proxy-auth+jwt",
                "kid": public_jwk(proxy_key.public_key())["kid"],
            }
            assert payload["role"] == "proxy"
            assert payload["iss"] == _AUDIENCE
            assert payload["sub"] == _AUDIENCE
            assert payload["aud"] == _EXCHANGE_AUD
            assert payload["tenant_id"] == str(_TENANT)
            assert payload["connector_id"] == str(_CONNECTOR_ID)
            body = await request.json()
            exchange_seen.append({"payload": payload, "body": body})
            assert body == {"caller_token": cct, "scope": "mcp", "aud": _AUDIENCE}
            token = _mint_workload_jwt(workload_signer, now=now, exp=now + 120)
            return web.json_response(
                {"workload_token": token}, headers={"Cache-Control": "no-store"}
            )

        exchange_app = web.Application()
        exchange_app.router.add_post("/v1/connector-proofs/exchange", handle_exchange)
        server_tls = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        server_tls.minimum_version = ssl.TLSVersion.TLSv1_2
        server_tls.load_cert_chain(str(leaf_file), str(leaf_key_file))

        async def handle_upstream(request: web.Request) -> web.Response:
            upstream_seen.append(
                {
                    "method": request.method,
                    "headers": list(request.headers.items()),
                    "body": await request.read(),
                }
            )
            return web.json_response({"jsonrpc": "2.0", "id": 1, "result": {"ok": True}})

        upstream_app = web.Application()
        upstream_app.router.add_route("*", "/{tail:.*}", handle_upstream)

        async with (
            _https_server(exchange_app, server_tls) as exchange_port,
            TestServer(upstream_app) as upstream_srv,
        ):
            env = {
                server.LISTEN_PORT_ENV: "8480",
                server.UPSTREAM_PORT_ENV: str(upstream_srv.port),
                server.PUBLIC_KEYS_ENV: _CALLER_PUBLIC,
                server.ADMITS_ENV: '["acme-dev"]',
                server.CONNECTOR_ENV: "billing",
                server.PROOF_REQUIRED_ENV: "true",
                server.PROOF_ISSUER_ENV: _ISSUER,
                server.PROOF_AUDIENCE_ENV: _AUDIENCE,
                server.PROOF_EXCHANGE_URL_ENV: (
                    f"https://localhost:{exchange_port}/v1/connector-proofs/exchange"
                ),
                server.PROOF_CA_FILE_ENV: str(ca_file),
                server.PROOF_IDENTITY_FILE_ENV: str(identity_file),
            }
            config = server.ProxyConfig.from_env(env)
            async with TestServer(server.make_app(config, clock=lambda: float(now))) as proxy_srv:
                async with aiohttp.ClientSession() as client:
                    async with client.post(
                        proxy_srv.make_url("/mcp"),
                        headers={
                            caller.HEADER: cct,
                            "Authorization": "Bearer provider-secret-token",
                            "X-Curie-Workload": "forged.workload.token",
                            "X-Curie-Approval": "forged.approval.token",
                            "Content-Type": "application/json",
                        },
                        data=_MCP_CALL,
                    ) as resp:
                        assert resp.status == 200
                        assert await resp.json() == {
                            "jsonrpc": "2.0",
                            "id": 1,
                            "result": {"ok": True},
                        }

                    async with client.get(
                        proxy_srv.make_url("/mcp"),
                        headers={
                            caller.HEADER: cct,
                            "Authorization": "Bearer provider-get",
                            "X_Curie_Workload": "forged.underscore.workload",
                            "X_Curie_Approval": "forged.underscore.approval",
                        },
                    ) as resp:
                        assert resp.status == 200

        assert len(exchange_seen) == 2
        assert len(upstream_seen) == 2
        verifier = Verifier(
            _ISSUER,
            _AUDIENCE,
            PinnedKeys(
                json.dumps({"keys": [public_jwk(workload_signer.public_key())]}).encode(),
                json.dumps({"keys": [public_jwk(approval_signer.public_key())]}).encode(),
            ),
        )
        post_headers = upstream_seen[0]["headers"]
        header_dict = {k.lower(): v for k, v in post_headers}
        assert header_dict["authorization"] == "Bearer provider-secret-token"
        assert "x-curie-approval" not in header_dict
        assert "x-curie-caller" not in header_dict
        verified = verifier.verify_workload(post_headers, "mcp")
        assert verified.sub == _AGENT_SUB
        assert verified.aud == _AUDIENCE
        assert verified.tenant_id == str(_TENANT)

        # Underscore spellings on the GET request must also be stripped and never reach upstream.
        get_headers = upstream_seen[1]["headers"]
        get_header_names = {k.lower() for k, _ in get_headers}
        assert "x_curie_workload" not in get_header_names
        assert "x_curie_approval" not in get_header_names
        assert "x-curie-approval" not in get_header_names
        assert verifier.verify_workload(get_headers, "mcp").sub == _AGENT_SUB

    asyncio.run(run())


@pytest.mark.parametrize(
    "bad_headers",
    [
        [("X-Curie-Workload", "a.b.c"), ("x-curie-workload", "d.e.f")],
        [("X-Curie-Workload", "a.b.c,d.e.f")],
        [("X-Curie-Approval", "a.b.c"), ("X-Curie-Approval", "d.e.f")],
        [("X-Curie-Approval", "a.b.c,d.e.f")],
        [("X_Curie_Workload", "a.b.c"), ("x_curie_workload", "d.e.f")],
        [("X-Curie-Workload", "a.b.c"), ("X_Curie_Workload", "d.e.f")],
        [("X_Curie_Workload", "a.b.c,d.e.f")],
        [("X_Curie_Approval", "a.b.c"), ("X-Curie-Approval", "d.e.f")],
        [("X_Curie_Approval", "a.b.c,d.e.f")],
    ],
)
def test_proxy_rejects_repeated_or_comma_joined_proof_headers_before_exchange(
    tmp_path: Path, bad_headers: list[tuple[str, str]]
) -> None:
    async def run() -> None:
        ca_file, _wrong_ca, _leaf, _key = _make_tls_bundle(tmp_path)
        identity_file, _proxy_key = _write_proxy_identity(tmp_path)
        now = int(time.time())
        cct = caller_token.mint(_CALLER_SEED, agent="acme-dev", exp=now + 120)
        upstream_hits = 0

        async def handle_upstream(request: web.Request) -> web.Response:
            nonlocal upstream_hits
            upstream_hits += 1
            return web.Response(text="should not be reached")

        upstream_app = web.Application()
        upstream_app.router.add_route("*", "/{tail:.*}", handle_upstream)
        async with TestServer(upstream_app) as upstream_srv:
            config = server.ProxyConfig.from_env(
                {
                    server.LISTEN_PORT_ENV: "8480",
                    server.UPSTREAM_PORT_ENV: str(upstream_srv.port),
                    server.PUBLIC_KEYS_ENV: _CALLER_PUBLIC,
                    server.ADMITS_ENV: '["acme-dev"]',
                    server.CONNECTOR_ENV: "billing",
                    server.PROOF_REQUIRED_ENV: "true",
                    server.PROOF_ISSUER_ENV: _ISSUER,
                    server.PROOF_AUDIENCE_ENV: _AUDIENCE,
                    server.PROOF_EXCHANGE_URL_ENV: "https://localhost:1/v1/connector-proofs/exchange",
                    server.PROOF_CA_FILE_ENV: str(ca_file),
                    server.PROOF_IDENTITY_FILE_ENV: str(identity_file),
                }
            )
            async with TestServer(server.make_app(config, clock=lambda: float(now))) as proxy_srv:
                status, payload = await _raw_http_post(
                    proxy_srv.port,
                    "/mcp",
                    [(caller.HEADER, cct), ("Content-Type", "application/json"), *bad_headers],
                    _MCP_CALL,
                )
                assert status == 403
                assert json.loads(payload)["error"]["data"]["curie_proof"] == "malformed"
        assert upstream_hits == 0

    asyncio.run(run())


def test_proxy_refuses_uninspectable_mcp_on_proof_required_even_without_gated_tools(
    tmp_path: Path,
) -> None:
    async def run() -> None:
        ca_file, _wrong_ca, _leaf, _key = _make_tls_bundle(tmp_path)
        identity_file, _proxy_key = _write_proxy_identity(tmp_path)
        now = int(time.time())
        cct = caller_token.mint(_CALLER_SEED, agent="acme-dev", exp=now + 120)
        upstream_hits = 0

        async def handle_upstream(request: web.Request) -> web.Response:
            nonlocal upstream_hits
            upstream_hits += 1
            return web.Response(text="unexpected")

        upstream_app = web.Application()
        upstream_app.router.add_route("*", "/{tail:.*}", handle_upstream)
        async with TestServer(upstream_app) as upstream_srv:
            config = server.ProxyConfig.from_env(
                {
                    server.LISTEN_PORT_ENV: "8480",
                    server.UPSTREAM_PORT_ENV: str(upstream_srv.port),
                    server.PUBLIC_KEYS_ENV: _CALLER_PUBLIC,
                    server.ADMITS_ENV: '["acme-dev"]',
                    server.CONNECTOR_ENV: "billing",
                    server.PROOF_REQUIRED_ENV: "true",
                    server.PROOF_ISSUER_ENV: _ISSUER,
                    server.PROOF_AUDIENCE_ENV: _AUDIENCE,
                    server.PROOF_EXCHANGE_URL_ENV: "https://localhost:1/v1/connector-proofs/exchange",
                    server.PROOF_CA_FILE_ENV: str(ca_file),
                    server.PROOF_IDENTITY_FILE_ENV: str(identity_file),
                }
            )
            async with TestServer(server.make_app(config, clock=lambda: float(now))) as proxy_srv:
                async with aiohttp.ClientSession() as client:
                    for method, headers, data in [
                        (
                            "POST",
                            {
                                caller.HEADER: cct,
                                "Content-Type": "application/json",
                                "Content-Encoding": "gzip",
                            },
                            _MCP_CALL,
                        ),
                        (
                            "POST",
                            {caller.HEADER: cct, "Content-Type": "application/json"},
                            b'{"jsonrpc":"2.0","id":1,"method":"tools/call","method":"tools/list"}',
                        ),
                        (
                            "POST",
                            {caller.HEADER: cct, "Content-Type": "text/plain"},
                            b"not json",
                        ),
                        (
                            "PUT",
                            {caller.HEADER: cct, "Content-Type": "application/json"},
                            _MCP_CALL,
                        ),
                    ]:
                        async with client.request(
                            method, proxy_srv.make_url("/mcp"), headers=headers, data=data
                        ) as resp:
                            assert resp.status == 403
        assert upstream_hits == 0

    asyncio.run(run())


@pytest.mark.parametrize("mode", ["503", "unreachable", "wrong_ca", "redirect"])
def test_proxy_refuses_503_authority_unavailable_when_signer_unavailable_and_never_spends_grant(
    tmp_path: Path, mode: str
) -> None:
    async def run() -> None:
        ca_file, wrong_ca_file, leaf_file, leaf_key_file = _make_tls_bundle(tmp_path)
        identity_file, _proxy_key = _write_proxy_identity(tmp_path)
        now = int(time.time())
        cct = caller_token.mint(_CALLER_SEED, agent="acme-dev", exp=now + 120)
        grant_jti = str(uuid4())
        grant = connector_grant.mint(
            _CALLER_SEED,
            agent="acme-dev",
            connector="billing",
            tool="read_item",
            args='{"id":"a"}',
            exp=now + 120,
            jti=grant_jti,
        )
        grant_store = _MemoryGrantStore()
        upstream_hits = 0

        async def handle_exchange(request: web.Request) -> web.Response:
            if mode == "redirect":
                return web.Response(status=302, headers={"Location": "https://example.com"})
            return web.json_response({"detail": "authority_unavailable"}, status=503)

        exchange_app = web.Application()
        exchange_app.router.add_post("/v1/connector-proofs/exchange", handle_exchange)
        server_tls = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        server_tls.minimum_version = ssl.TLSVersion.TLSv1_2
        server_tls.load_cert_chain(str(leaf_file), str(leaf_key_file))

        async def handle_upstream(request: web.Request) -> web.Response:
            nonlocal upstream_hits
            upstream_hits += 1
            return web.Response(text="unexpected")

        upstream_app = web.Application()
        upstream_app.router.add_route("*", "/{tail:.*}", handle_upstream)

        async with (
            _https_server(exchange_app, server_tls) as exchange_port,
            TestServer(upstream_app) as upstream_srv,
        ):
            exchange_url = (
                "https://localhost:1/v1/connector-proofs/exchange"
                if mode == "unreachable"
                else f"https://localhost:{exchange_port}/v1/connector-proofs/exchange"
            )
            chosen_ca = wrong_ca_file if mode == "wrong_ca" else ca_file
            config = server.ProxyConfig.from_env(
                {
                    server.LISTEN_PORT_ENV: "8480",
                    server.UPSTREAM_PORT_ENV: str(upstream_srv.port),
                    server.PUBLIC_KEYS_ENV: _CALLER_PUBLIC,
                    server.ADMITS_ENV: '["acme-dev"]',
                    server.CONNECTOR_ENV: "billing",
                    server.GATED_TOOLS_ENV: '["billing/read_item"]',
                    server.PROOF_REQUIRED_ENV: "true",
                    server.PROOF_ISSUER_ENV: _ISSUER,
                    server.PROOF_AUDIENCE_ENV: _AUDIENCE,
                    server.PROOF_EXCHANGE_URL_ENV: exchange_url,
                    server.PROOF_CA_FILE_ENV: str(chosen_ca),
                    server.PROOF_IDENTITY_FILE_ENV: str(identity_file),
                }
            )
            config = server.ProxyConfig(
                listen_port=config.listen_port,
                upstream_port=config.upstream_port,
                public_keys=config.public_keys,
                admits=config.admits,
                gated_tools=config.gated_tools,
                connector=config.connector,
                grant_store=grant_store,
                proof=config.proof,
            )
            async with TestServer(server.make_app(config, clock=lambda: float(now))) as proxy_srv:
                async with aiohttp.ClientSession() as client:
                    async with client.post(
                        proxy_srv.make_url("/mcp"),
                        headers={
                            caller.HEADER: cct,
                            server.GRANT_HEADER: grant,
                            "Content-Type": "application/json",
                        },
                        data=_MCP_CALL,
                    ) as resp:
                        assert resp.status == 503
                        body = await resp.json()
                        assert body["error"]["data"]["curie_proof"] == "authority_unavailable"
        assert upstream_hits == 0
        assert grant_store.spent == []

    asyncio.run(run())


def test_non_proof_proxy_still_strips_inbound_proof_headers() -> None:
    async def run() -> None:
        seen_headers: list[dict[str, str]] = []
        now = int(time.time())
        cct = caller_token.mint(_CALLER_SEED, agent="acme-dev", exp=now + 120)

        async def handle_upstream(request: web.Request) -> web.Response:
            seen_headers.append({k.lower(): v for k, v in request.headers.items()})
            return web.Response(text="ok")

        upstream_app = web.Application()
        upstream_app.router.add_route("*", "/{tail:.*}", handle_upstream)
        async with TestServer(upstream_app) as upstream_srv:
            config = server.ProxyConfig(
                listen_port=8480,
                upstream_port=upstream_srv.port,
                public_keys=(caller.public_key(_CALLER_PUBLIC),),
                admits=frozenset({"acme-dev"}),
                connector="billing",
            )
            async with TestServer(server.make_app(config, clock=lambda: float(now))) as proxy_srv:
                async with aiohttp.ClientSession() as client:
                    async with client.post(
                        proxy_srv.make_url("/mcp"),
                        headers={
                            caller.HEADER: cct,
                            "X-Curie-Workload": "forged.workload.jwt",
                            "X-Curie-Approval": "forged.approval.jwt",
                            "X_Curie_Workload": "forged.underscore.workload",
                            "X_Curie_Approval": "forged.underscore.approval",
                            "Content-Type": "application/json",
                        },
                        data=_MCP_CALL,
                    ) as resp:
                        assert resp.status == 200
        assert len(seen_headers) == 1
        assert "x-curie-workload" not in seen_headers[0]
        assert "x-curie-approval" not in seen_headers[0]
        assert "x_curie_workload" not in seen_headers[0]
        assert "x_curie_approval" not in seen_headers[0]

    asyncio.run(run())


def test_hosting_accepts_upload_proof_required_and_allows_mcp_proof_with_plain_ccu_upload(
    tmp_path: Path,
) -> None:
    ca_file, _wrong_ca, _leaf, _key = _make_tls_bundle(tmp_path)
    identity_file, _proxy_key = _write_proxy_identity(tmp_path)
    base_doc: dict[str, Any] = {
        "version": 1,
        "connector": "reviewer",
        "listener": {"host": "0.0.0.0", "port": 8080, "insecure_http": True},
        "implementation": {"command": ["python3", "/opt/connector/server.py"], "port": 8000},
        "public_keys": [_CALLER_PUBLIC],
        "admits": ["acme-dev"],
        "gated_tools": [],
        "grant_store": {"host": "valkey", "port": 6379, "username": "reviewer"},
        "proof_required": True,
        "proof": {
            "issuer": _ISSUER,
            "audience": _AUDIENCE,
            "jwks_origin": "https://localhost:8443",
            "exchange_url": "https://localhost:8443/v1/connector-proofs/exchange",
            "ca_file": str(ca_file),
            "proxy_identity_file": str(identity_file),
        },
        "upload": {
            "listener": {"host": "0.0.0.0", "port": 8081, "insecure_http": True},
            "upstream_port": 8001,
            "path": "/v1/upload",
            "max_body_bytes": 16,
            "proof_required": False,
        },
    }

    # Proof-required MCP + plain ccu upload listener starts cleanly.
    config = hosting.HostConfig.model_validate(base_doc)
    main_cfg, upload_cfg = config.proxy_configs({hosting.PASSWORD_ENV: "test-password"})
    assert main_cfg.proof is not None
    assert main_cfg.proof.audience == _AUDIENCE
    assert upload_cfg is not None
    assert upload_cfg.upload_only is True
    assert upload_cfg.proof is None

    impl_env = hosting._implementation_env(
        {
            hosting.PASSWORD_ENV: "secret-pass",
            server.PROOF_IDENTITY_FILE_ENV: str(identity_file),
            "KEEP": "1",
        },
        config,
    )
    assert impl_env["KEEP"] == "1"
    assert impl_env["CURIE_CONNECTOR_PROOF_REQUIRED"] == "true"
    assert impl_env["CURIE_CONNECTOR_PROOF_ISSUER"] == _ISSUER
    assert impl_env["CURIE_CONNECTOR_PROOF_AUDIENCE"] == _AUDIENCE
    assert impl_env["CURIE_CONNECTOR_PROOF_JWKS_ORIGIN"] == "https://localhost:8443"
    assert impl_env["CURIE_CONNECTOR_PROOF_CA_FILE"] == str(ca_file)
    assert hosting.PASSWORD_ENV not in impl_env
    assert server.PROOF_IDENTITY_FILE_ENV not in impl_env

    # ADR 0297 run 2b: upload.proof_required: true now loads, and the upload
    # listener carries the same proof configuration as the MCP listener.
    upload_proof_doc = json.loads(json.dumps(base_doc))
    upload_proof_doc["upload"]["proof_required"] = True
    config_file = tmp_path / "serve.json"
    config_file.write_text(json.dumps(upload_proof_doc), encoding="utf-8")
    loaded = hosting.load_config({hosting.CONFIG_ENV: str(config_file)})
    _main, proved_upload = loaded.proxy_configs({hosting.PASSWORD_ENV: "test-password"})
    assert proved_upload is not None and proved_upload.proof is not None


def test_proxy_forwards_exchange_403_code_without_spending_grant(tmp_path: Path) -> None:
    async def run() -> None:
        ca_file, _wrong_ca, leaf_file, leaf_key_file = _make_tls_bundle(tmp_path)
        identity_file, _proxy_key = _write_proxy_identity(tmp_path)
        now = int(time.time())
        cct = caller_token.mint(_CALLER_SEED, agent="acme-dev", exp=now + 120)
        grant = connector_grant.mint(
            _CALLER_SEED,
            agent="acme-dev",
            connector="billing",
            tool="read_item",
            args='{"id":"a"}',
            exp=now + 120,
            jti=str(uuid4()),
        )
        grant_store = _MemoryGrantStore()
        upstream_hits = 0

        async def handle_exchange(request: web.Request) -> web.Response:
            return web.json_response({"detail": "expired"}, status=403)

        exchange_app = web.Application()
        exchange_app.router.add_post("/v1/connector-proofs/exchange", handle_exchange)
        server_tls = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        server_tls.minimum_version = ssl.TLSVersion.TLSv1_2
        server_tls.load_cert_chain(str(leaf_file), str(leaf_key_file))

        async def handle_upstream(request: web.Request) -> web.Response:
            nonlocal upstream_hits
            upstream_hits += 1
            return web.Response(text="unexpected")

        upstream_app = web.Application()
        upstream_app.router.add_route("*", "/{tail:.*}", handle_upstream)

        async with (
            _https_server(exchange_app, server_tls) as exchange_port,
            TestServer(upstream_app) as upstream_srv,
        ):
            env_cfg = server.ProxyConfig.from_env(
                {
                    server.LISTEN_PORT_ENV: "8480",
                    server.UPSTREAM_PORT_ENV: str(upstream_srv.port),
                    server.PUBLIC_KEYS_ENV: _CALLER_PUBLIC,
                    server.ADMITS_ENV: '["acme-dev"]',
                    server.CONNECTOR_ENV: "billing",
                    server.GATED_TOOLS_ENV: '["billing/read_item"]',
                    server.PROOF_REQUIRED_ENV: "true",
                    server.PROOF_ISSUER_ENV: _ISSUER,
                    server.PROOF_AUDIENCE_ENV: _AUDIENCE,
                    server.PROOF_EXCHANGE_URL_ENV: (
                        f"https://localhost:{exchange_port}/v1/connector-proofs/exchange"
                    ),
                    server.PROOF_CA_FILE_ENV: str(ca_file),
                    server.PROOF_IDENTITY_FILE_ENV: str(identity_file),
                }
            )
            config = server.ProxyConfig(
                listen_port=env_cfg.listen_port,
                upstream_port=env_cfg.upstream_port,
                public_keys=env_cfg.public_keys,
                admits=env_cfg.admits,
                gated_tools=env_cfg.gated_tools,
                connector=env_cfg.connector,
                grant_store=grant_store,
                proof=env_cfg.proof,
            )
            async with TestServer(server.make_app(config, clock=lambda: float(now))) as proxy_srv:
                async with aiohttp.ClientSession() as client:
                    async with client.post(
                        proxy_srv.make_url("/mcp"),
                        headers={
                            caller.HEADER: cct,
                            server.GRANT_HEADER: grant,
                            "Content-Type": "application/json",
                        },
                        data=_MCP_CALL,
                    ) as resp:
                        assert resp.status == 403
                        body = await resp.json()
                        assert body["error"]["data"]["curie_proof"] == "expired"
        assert upstream_hits == 0
        assert grant_store.spent == []

    asyncio.run(run())


def test_proxy_config_from_env_rejects_partial_or_invalid_proof_config(tmp_path: Path) -> None:
    ca_file, _wrong_ca, _leaf, _key = _make_tls_bundle(tmp_path)
    identity_file, _proxy_key = _write_proxy_identity(tmp_path)
    valid = {
        server.LISTEN_PORT_ENV: "8480",
        server.UPSTREAM_PORT_ENV: "8000",
        server.PUBLIC_KEYS_ENV: _CALLER_PUBLIC,
        server.ADMITS_ENV: '["acme-dev"]',
        server.CONNECTOR_ENV: "billing",
        server.PROOF_REQUIRED_ENV: "true",
        server.PROOF_ISSUER_ENV: _ISSUER,
        server.PROOF_AUDIENCE_ENV: _AUDIENCE,
        server.PROOF_EXCHANGE_URL_ENV: "https://localhost:8443/v1/connector-proofs/exchange",
        server.PROOF_CA_FILE_ENV: str(ca_file),
        server.PROOF_IDENTITY_FILE_ENV: str(identity_file),
    }

    assert server.ProxyConfig.from_env(valid).proof is not None

    # Invalid boolean string for PROOF_REQUIRED_ENV.
    with pytest.raises(ValueError, match="'true' or 'false'"):
        server.ProxyConfig.from_env({**valid, server.PROOF_REQUIRED_ENV: "maybe"})

    # Proof vars present when proof_required is false/unset.
    no_req = {k: v for k, v in valid.items() if k != server.PROOF_REQUIRED_ENV}
    with pytest.raises(ValueError, match="without CURIE_CALLER_PROXY_PROOF_REQUIRED=true"):
        server.ProxyConfig.from_env(no_req)

    # Missing any required proof env var when proof_required=true.
    for key in (
        server.PROOF_ISSUER_ENV,
        server.PROOF_AUDIENCE_ENV,
        server.PROOF_EXCHANGE_URL_ENV,
        server.PROOF_CA_FILE_ENV,
        server.PROOF_IDENTITY_FILE_ENV,
    ):
        missing = {k: v for k, v in valid.items() if k != key}
        with pytest.raises(ValueError):
            server.ProxyConfig.from_env(missing)

    # Plain HTTP exchange URL is rejected.
    with pytest.raises(ValueError, match="HTTPS"):
        server.ProxyConfig.from_env(
            {
                **valid,
                server.PROOF_EXCHANGE_URL_ENV: "http://localhost:8000/v1/connector-proofs/exchange",
            }
        )

    # Audience mismatch between env and mounted proxy identity file.
    other_aud = f"urn:curie:connector:{_TENANT}:99999999-9999-4999-8999-999999999999"
    with pytest.raises(ValueError, match="does not match"):
        server.ProxyConfig.from_env({**valid, server.PROOF_AUDIENCE_ENV: other_aud})

    # Corrupt identity file is rejected eagerly at startup.
    corrupt_identity = tmp_path / "corrupt.json"
    corrupt_identity.write_text("{not-json", encoding="utf-8")
    with pytest.raises(ValueError, match="unreadable or malformed"):
        server.ProxyConfig.from_env(
            {**valid, server.PROOF_IDENTITY_FILE_ENV: str(corrupt_identity)}
        )


_FAKE_ASSERTION = ".".join(b64encode(part.encode()) for part in ("head", "payload", "sig"))


@pytest.mark.parametrize("outcome", ["redeemed", "digest_mismatch", "unavailable"])
def test_proxy_redeems_an_approval_assertion_instead_of_spending_the_grant(
    tmp_path: Path, outcome: str
) -> None:
    """ADR 0297 run 4: an approval tool's grant is spent by the API at redemption."""

    async def run() -> None:
        ca_file, _wrong, leaf_file, leaf_key_file = _make_tls_bundle(tmp_path)
        identity_file, _proxy_key = _write_proxy_identity(tmp_path)
        signer = Ed25519PrivateKey.generate()
        now = int(time.time())
        cct = caller_token.mint(_CALLER_SEED, agent="acme-dev", exp=now + 120)
        grant = connector_grant.mint(
            _CALLER_SEED,
            agent="acme-dev",
            connector="billing",
            tool="read_item",
            args='{"id":"a"}',
            exp=now + 120,
            jti=str(uuid4()),
        )
        redemptions: list[dict[str, Any]] = []
        upstream: list[dict[str, str]] = []
        grant_store = _MemoryGrantStore()

        async def handle_exchange(request: web.Request) -> web.Response:
            token = _mint_workload_jwt(signer, now=now, exp=now + 60)
            return web.json_response({"workload_token": token})

        async def handle_redemption(request: web.Request) -> web.Response:
            assert request.headers.get("X-Curie-Connector-Proxy-Auth")
            redemptions.append(await request.json())
            if outcome == "digest_mismatch":
                return web.json_response({"detail": "digest_mismatch"}, status=403)
            if outcome == "unavailable":
                return web.json_response({"detail": "authority_unavailable"}, status=503)
            return web.json_response({"approval_token": _FAKE_ASSERTION})

        api = web.Application()
        api.router.add_post("/v1/connector-proofs/exchange", handle_exchange)
        api.router.add_post("/v1/connector-proofs/approval-redemption", handle_redemption)
        tls = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        tls.load_cert_chain(str(leaf_file), str(leaf_key_file))

        async def handle_upstream(request: web.Request) -> web.Response:
            upstream.append(dict(request.headers))
            return web.json_response({"jsonrpc": "2.0", "id": 1, "result": {}})

        upstream_app = web.Application()
        upstream_app.router.add_route("*", "/{tail:.*}", handle_upstream)
        async with (
            _https_server(api, tls) as api_port,
            TestServer(upstream_app) as upstream_srv,
        ):
            config = server.ProxyConfig.from_env(
                {
                    server.LISTEN_PORT_ENV: "8480",
                    server.UPSTREAM_PORT_ENV: str(upstream_srv.port),
                    server.PUBLIC_KEYS_ENV: _CALLER_PUBLIC,
                    server.ADMITS_ENV: '["acme-dev"]',
                    server.CONNECTOR_ENV: "billing",
                    server.GATED_TOOLS_ENV: '["billing/read_item"]',
                    server.PROOF_REQUIRED_ENV: "true",
                    server.PROOF_ISSUER_ENV: _ISSUER,
                    server.PROOF_AUDIENCE_ENV: _AUDIENCE,
                    server.PROOF_EXCHANGE_URL_ENV: (
                        f"https://localhost:{api_port}/v1/connector-proofs/exchange"
                    ),
                    server.PROOF_CA_FILE_ENV: str(ca_file),
                    server.PROOF_IDENTITY_FILE_ENV: str(identity_file),
                    server.PROOF_APPROVAL_TOOLS_ENV: '["read_item"]',
                }
            )
            assert config.approval_tools == frozenset({"read_item"})
            config = server.ProxyConfig(
                **{**config.__dict__, "grant_store": grant_store},
            )
            async with TestServer(server.make_app(config, clock=lambda: float(now))) as proxy_srv:
                async with aiohttp.ClientSession() as client:
                    async with client.post(
                        proxy_srv.make_url("/mcp"),
                        headers={
                            caller.HEADER: cct,
                            server.GRANT_HEADER: grant,
                            "Content-Type": "application/json",
                            "X-Curie-Approval": "forged.forged.forged",
                        },
                        data=_MCP_CALL,
                    ) as resp:
                        status, body = resp.status, await resp.json()
        assert grant_store.spent == []
        assert redemptions == [
            {
                "grant": grant,
                "args_sha256": hashlib.sha256(b'{"id":"a"}').hexdigest(),
            }
        ]
        if outcome == "redeemed":
            assert status == 200
            (forwarded,) = upstream
            assert forwarded["X-Curie-Approval"] == _FAKE_ASSERTION
            assert forwarded["X-Curie-Workload"]
            assert forwarded[caller.GRANT_VERIFIED_HEADER]
        else:
            expected = (
                (403, "digest_mismatch")
                if outcome == "digest_mismatch"
                else (503, "authority_unavailable")
            )
            assert (status, body["error"]["data"]["curie_proof"]) == expected
            assert upstream == []

    asyncio.run(run())


def test_proxy_config_refuses_unenforceable_approval_tools(tmp_path: Path) -> None:
    base = {
        server.LISTEN_PORT_ENV: "8480",
        server.UPSTREAM_PORT_ENV: "8000",
        server.PUBLIC_KEYS_ENV: _CALLER_PUBLIC,
        server.ADMITS_ENV: '["acme-dev"]',
        server.CONNECTOR_ENV: "billing",
        server.GATED_TOOLS_ENV: '["billing/read_item"]',
    }
    with pytest.raises(ValueError, match="requires"):
        server.ProxyConfig.from_env({**base, server.PROOF_APPROVAL_TOOLS_ENV: '["read_item"]'})
    ca_file, _wrong, _leaf, _leaf_key = _make_tls_bundle(tmp_path)
    identity_file, _key = _write_proxy_identity(tmp_path)
    proof_env = {
        server.PROOF_REQUIRED_ENV: "true",
        server.PROOF_ISSUER_ENV: _ISSUER,
        server.PROOF_AUDIENCE_ENV: _AUDIENCE,
        server.PROOF_EXCHANGE_URL_ENV: "https://localhost:1/v1/connector-proofs/exchange",
        server.PROOF_CA_FILE_ENV: str(ca_file),
        server.PROOF_IDENTITY_FILE_ENV: str(identity_file),
    }
    with pytest.raises(ValueError, match="no gate covers"):
        server.ProxyConfig.from_env(
            {**base, **proof_env, server.PROOF_APPROVAL_TOOLS_ENV: '["write_item"]'}
        )
    for bad in ('"read_item"', '["read_item","read_item"]', '[""]', "nope"):
        with pytest.raises(ValueError, match="JSON list"):
            server.ProxyConfig.from_env({**base, **proof_env, server.PROOF_APPROVAL_TOOLS_ENV: bad})


def _direct_config(api: TestServer) -> proof.ProofProxyConfig:
    return proof.ProofProxyConfig(
        issuer=_ISSUER,
        audience=_AUDIENCE,
        exchange_url=str(api.make_url("/v1/connector-proofs/exchange")),
        ca_pem="",
        signer=Ed25519PrivateKey.generate(),
        proxy_kid="test-kid",
        tenant_id="test-tenant",
        connector_id="test-connector",
        exchange_audience="test-exchange",
    )


@pytest.mark.parametrize("call", ["exchange", "redemption"])
@pytest.mark.parametrize("padding", [0, 64 * 1024])
def test_a_proof_answer_in_two_parts_is_read_whole_up_to_the_limit(call: str, padding: int) -> None:
    """One read of the body returns what has arrived so far, which can be half a token."""

    field = "workload_token" if call == "exchange" else "approval_token"
    body = json.dumps({field: "aaaa.bbbb.cccc"}).encode() + b" " * padding

    async def answer(request: web.Request) -> web.StreamResponse:
        response = web.StreamResponse()
        await response.prepare(request)
        await response.write(body[:12])
        await asyncio.sleep(0.1)
        await response.write(body[12:])
        return response

    async def run() -> str:
        app = web.Application()
        app.router.add_post("/v1/connector-proofs/{call}", answer)
        async with TestServer(app) as api, aiohttp.ClientSession() as session:
            config = _direct_config(api)
            if call == "exchange":
                return await proof.obtain_workload_proof(
                    session, config, caller_token="test-caller", now=1
                )
            return await proof.redeem_approval_proof(
                session, config, grant="test-grant", args_sha256="0" * 64, now=1
            )

    if padding:
        with pytest.raises(proof.ProofExchangeError) as refused:
            asyncio.run(run())
        assert (refused.value.status, refused.value.code) == (503, "authority_unavailable")
    else:
        assert asyncio.run(run()) == "aaaa.bbbb.cccc"
