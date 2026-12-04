"""ADR 0297 run 2b: proof-required uploads on the static connector upload listener."""

from __future__ import annotations

import asyncio
import base64
import hashlib
import json
import socket
import ssl
import time
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any
from uuid import uuid4

import aiohttp
import pytest
from aiohttp import web
from aiohttp.test_utils import TestServer
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from curie_connector_auth import PinnedKeys, ProofRefused, Verifier, upload_sha256
from curie_connector_auth._wire import b64encode, public_jwk
from curie_connector_proxy import caller, hosting, server
from curie_worker import caller_token

from apps.worker.tests.test_connector_proxy_proof import (
    _AGENT_SUB,
    _AUDIENCE,
    _CALLER_PUBLIC,
    _CALLER_SEED,
    _ISSUER,
    _TENANT,
    _https_server,
    _make_tls_bundle,
    _write_proxy_identity,
)

_VECTORS = json.loads(
    (Path(__file__).resolve().parents[3] / "tests/vectors/connector-proof-digests.json").read_text(
        encoding="utf-8"
    )
)
_UPLOAD_PATH = "/v1/upload"
_MULTIPART = (
    b"--acme-boundary\r\n"
    b'Content-Disposition: form-data; name="file"; filename="statement.csv"\r\n'
    b"Content-Type: text/csv\r\n\r\n"
    b"id,amount\r\n1,10.00\r\n"
    b"\r\n--acme-boundary--\r\n"
)


def _mint_upload_jwt(
    signing_key: Ed25519PrivateKey, *, now: int, body_sha256: str, scope: str = "upload"
) -> str:
    header = {
        "alg": "EdDSA",
        "typ": "curie-workload+jwt",
        "kid": public_jwk(signing_key.public_key())["kid"],
    }
    claims = {
        "iss": _ISSUER,
        "tenant_id": str(_TENANT),
        "aud": _AUDIENCE,
        "sub": _AGENT_SUB,
        "act": None,
        "iat": now,
        "exp": now + 120,
        "jti": str(uuid4()),
        "scope": scope,
        "body_sha256": body_sha256,
    }
    h64 = b64encode(json.dumps(header, separators=(",", ":")).encode())
    p64 = b64encode(json.dumps(claims, separators=(",", ":")).encode())
    return f"{h64}.{p64}.{b64encode(signing_key.sign(f'{h64}.{p64}'.encode('ascii')))}"


def _host_document(
    tmp_path: Path, *, exchange_url: str, upload_proof: bool, max_body_bytes: int = 4096
) -> dict[str, Any]:
    ca_file = tmp_path / "ca.pem"
    identity_file = tmp_path / "identity.json"
    return {
        "version": 1,
        "connector": "reviewer",
        "listener": {"host": "127.0.0.1", "port": 8080, "insecure_http": True},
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
            "exchange_url": exchange_url,
            "ca_file": str(ca_file),
            "proxy_identity_file": str(identity_file),
        },
        "upload": {
            "listener": {"host": "127.0.0.1", "port": 8081, "insecure_http": True},
            "upstream_port": 8001,
            "path": _UPLOAD_PATH,
            "max_body_bytes": max_body_bytes,
            "proof_required": upload_proof,
        },
    }


@dataclass
class _Harness:
    exchange_seen: list[dict[str, Any]] = field(default_factory=list)
    exchange_auth: list[str] = field(default_factory=list)
    upstream_seen: list[dict[str, Any]] = field(default_factory=list)
    workload_signer: Ed25519PrivateKey = field(default_factory=Ed25519PrivateKey.generate)

    def verifier(self) -> Verifier:
        workload = json.dumps({"keys": [public_jwk(self.workload_signer.public_key())]})
        approval = json.dumps({"keys": [public_jwk(Ed25519PrivateKey.generate().public_key())]})
        return Verifier(_ISSUER, _AUDIENCE, PinnedKeys(workload.encode(), approval.encode()))


ExchangeHandler = Callable[[web.Request, _Harness], Awaitable[web.Response]]


async def _signing_exchange(request: web.Request, harness: _Harness) -> web.Response:
    body = await request.json()
    harness.exchange_seen.append(body)
    harness.exchange_auth.append(request.headers.get("X-Curie-Connector-Proxy-Auth", ""))
    token = _mint_upload_jwt(
        harness.workload_signer, now=int(time.time()), body_sha256=body["body_sha256"]
    )
    return web.json_response({"workload_token": token}, headers={"Cache-Control": "no-store"})


def _closed_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


@asynccontextmanager
async def _upload_proxy(
    tmp_path: Path,
    *,
    upload_proof: bool = True,
    max_body_bytes: int = 4096,
    exchange: ExchangeHandler | None = _signing_exchange,
    clock: Callable[[], float] | None = None,
) -> AsyncIterator[tuple[TestServer, _Harness]]:
    """The static host's upload listener, configured through ``HostConfig``."""

    _ca, _wrong, leaf_file, leaf_key_file = _make_tls_bundle(tmp_path)
    _write_proxy_identity(tmp_path)
    harness = _Harness()
    clock = clock or time.time

    async def handle_upstream(request: web.Request) -> web.Response:
        harness.upstream_seen.append(
            {"headers": list(request.headers.items()), "body": await request.read()}
        )
        return web.json_response({"stored": True})

    upstream_app = web.Application()
    upstream_app.router.add_route("*", "/{tail:.*}", handle_upstream)

    @asynccontextmanager
    async def exchange_server() -> AsyncIterator[str]:
        if exchange is None:
            yield f"https://localhost:{_closed_port()}/v1/connector-proofs/exchange"
            return
        handler = exchange

        async def handle(request: web.Request) -> web.Response:
            return await handler(request, harness)

        app = web.Application()
        app.router.add_post("/v1/connector-proofs/exchange", handle)
        tls = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        tls.load_cert_chain(str(leaf_file), str(leaf_key_file))
        async with _https_server(app, tls) as port:
            yield f"https://localhost:{port}/v1/connector-proofs/exchange"

    async with exchange_server() as exchange_url, TestServer(upstream_app) as upstream:
        document = _host_document(
            tmp_path,
            exchange_url=exchange_url,
            upload_proof=upload_proof,
            max_body_bytes=max_body_bytes,
        )
        document["upload"]["upstream_port"] = upstream.port
        config = hosting.HostConfig.model_validate(document)
        _main, upload = config.proxy_configs({hosting.PASSWORD_ENV: "test-password"})
        assert upload is not None
        async with TestServer(server.make_app(upload, clock=clock)) as proxy:
            yield proxy, harness


def _ccu(*, claim: str | None = None) -> str:
    return caller_token.mint_upload(
        _CALLER_SEED,
        agent="acme-dev",
        connector="reviewer",
        exp=int(time.time()) + 120,
        claim=claim,
    )


async def _chunked(body: bytes) -> AsyncIterator[bytes]:
    for start in range(0, len(body), 7):
        yield body[start : start + 7]


def test_proof_required_upload_hashes_spooled_bytes_and_forwards_exactly_those(
    tmp_path: Path,
) -> None:
    async def run() -> None:
        ccu = _ccu()
        async with _upload_proxy(tmp_path) as (proxy, harness), aiohttp.ClientSession() as client:
            # Chunked transfer framing is removed before hashing; the caller's
            # digest headers are ignored, and forged proof headers never pass.
            async with client.post(
                proxy.make_url(_UPLOAD_PATH),
                headers={
                    caller.HEADER: ccu,
                    "Content-Type": "multipart/form-data; boundary=acme-boundary",
                    "Content-Encoding": "identity",
                    "Content-Digest": "sha-256=:AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=:",
                    "Digest": "SHA-256=AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=",
                    "X-Curie-Workload": "forged.workload.token",
                },
                data=_chunked(_MULTIPART),
            ) as resp:
                assert resp.status == 200, await resp.text()
                assert await resp.json() == {"stored": True}

            expected = hashlib.sha256(_MULTIPART).hexdigest()
            assert harness.exchange_seen == [
                {
                    "caller_token": ccu,
                    "scope": "upload",
                    "aud": _AUDIENCE,
                    "body_sha256": expected,
                }
            ]
            [forwarded] = harness.upstream_seen
            assert forwarded["body"] == _MULTIPART
            names = [name.lower() for name, _ in forwarded["headers"]]
            assert names.count("x-curie-workload") == 1
            assert "x-curie-caller" not in names
            assert "transfer-encoding" not in names
            assert dict((k.lower(), v) for k, v in forwarded["headers"])["content-length"] == str(
                len(_MULTIPART)
            )
            verified = harness.verifier().verify_workload(
                forwarded["headers"], "upload", body_sha256=upload_sha256([forwarded["body"]])
            )
            assert verified.sub == _AGENT_SUB
            assert verified.scope == "upload"
            assert verified.body_sha256 == expected
            # The token binds these bytes: one changed octet is refused at the receiver.
            with pytest.raises(ProofRefused) as refused:
                harness.verifier().verify_workload(
                    forwarded["headers"],
                    "upload",
                    body_sha256=upload_sha256([forwarded["body"][:-1] + b"!"]),
                )
            assert refused.value.code == "digest_mismatch"

            # The shared upload digest vectors pass through the proxy's own spool.
            for vector in _VECTORS["upload"]:
                body = bytes.fromhex(vector["body_hex"])
                async with client.post(
                    proxy.make_url(_UPLOAD_PATH), headers={caller.HEADER: ccu}, data=body
                ) as resp:
                    assert resp.status == 200, await resp.text()
                assert harness.exchange_seen[-1]["body_sha256"] == vector["sha256"]
                assert harness.upstream_seen[-1]["body"] == body

    asyncio.run(run())


def test_attachment_upload_forwards_only_the_verified_bytes(tmp_path: Path) -> None:
    attachments = tmp_path / "attachments"
    attachments.mkdir()
    inbound = attachments / "inbound.txt"
    generated = attachments / "generated.txt"
    inbound.write_bytes(b"inbound fixture")
    generated.write_bytes(b"workspace output")
    original = inbound.read_bytes()
    expected = upload_sha256([original])
    header = "X-Curie-Require-Attachment"

    async def exchange(request: web.Request, harness: _Harness) -> web.Response:
        body = await request.json()
        harness.exchange_seen.append(body)
        if body["scope"] == "attachment_upload" and body["body_sha256"] != expected:
            return web.json_response({"detail": "binding_mismatch"}, status=403)
        token = _mint_upload_jwt(
            harness.workload_signer,
            now=int(time.time()),
            body_sha256=body["body_sha256"],
            scope=body["scope"],
        )
        return web.json_response({"workload_token": token})

    async def run() -> None:
        async with (
            _upload_proxy(tmp_path, exchange=exchange) as (proxy, harness),
            aiohttp.ClientSession() as client,
        ):
            url = proxy.make_url(_UPLOAD_PATH)
            caller_headers = {caller.HEADER: _ccu()}
            attachment_headers = {caller.HEADER: _ccu(claim="test-claim")}
            required = {**attachment_headers, header: "1"}
            for wrong_scope in ({**caller_headers, header: "1"}, attachment_headers):
                async with client.post(url, headers=wrong_scope, data=original) as response:
                    assert response.status == 403, await response.text()
            assert not harness.exchange_seen
            assert not harness.upstream_seen
            inbound.write_bytes(original + b" changed")
            for file in (generated, inbound):
                async with client.post(url, headers=required, data=file.read_bytes()) as response:
                    assert response.status == 403, await response.text()
                assert not harness.upstream_seen

            inbound.write_bytes(original)
            async with client.post(url, headers=required, data=inbound.read_bytes()) as response:
                assert response.status == 200, await response.text()
            [forwarded] = harness.upstream_seen
            assert forwarded["body"] == original
            assert header.lower() not in {name.lower() for name, _ in forwarded["headers"]}
            assert (
                harness.verifier()
                .verify_workload(forwarded["headers"], "attachment_upload", body_sha256=expected)
                .body_sha256
                == expected
            )

            async with client.post(
                url, headers=caller_headers, data=b"workspace output"
            ) as response:
                assert response.status == 200, await response.text()
            assert (
                harness.verifier()
                .verify_workload(
                    harness.upstream_seen[-1]["headers"],
                    "upload",
                    body_sha256=upload_sha256([b"workspace output"]),
                )
                .scope
                == "upload"
            )

    asyncio.run(run())


def test_proof_required_upload_signs_the_exchange_when_spooling_finishes(tmp_path: Path) -> None:
    # An upload that takes longer than the proxy authorization's lifetime
    # still gets a fresh authorization: the clock is read after spooling.
    start = time.time()
    clock = [start]

    async def run() -> None:
        handling = asyncio.Event()

        def read_clock() -> float:
            handling.set()
            return clock[0]

        async def slow_body() -> AsyncIterator[bytes]:
            yield _MULTIPART[:7]
            # The proxy is handling the request before the rest of the body arrives.
            await handling.wait()
            clock[0] = start + 600
            yield _MULTIPART[7:]

        async with (
            _upload_proxy(tmp_path, clock=read_clock) as (proxy, harness),
            aiohttp.ClientSession() as client,
        ):
            async with client.post(
                proxy.make_url(_UPLOAD_PATH), headers={caller.HEADER: _ccu()}, data=slow_body()
            ) as resp:
                assert resp.status == 200, await resp.text()
            [auth] = harness.exchange_auth
            payload = auth.split(".")[1]
            claims = json.loads(base64.urlsafe_b64decode(payload + "=" * (-len(payload) % 4)))
            assert claims["iat"] == int(start + 600)
            assert harness.upstream_seen[-1]["body"] == _MULTIPART

    asyncio.run(run())


@pytest.mark.parametrize("encoding", ["gzip", "identity, gzip", "br"])
def test_proof_required_upload_refuses_a_content_coding_before_the_exchange(
    tmp_path: Path, encoding: str
) -> None:
    async def run() -> None:
        async with _upload_proxy(tmp_path) as (proxy, harness), aiohttp.ClientSession() as client:
            async with client.post(
                proxy.make_url(_UPLOAD_PATH),
                headers={caller.HEADER: _ccu(), "Content-Encoding": encoding},
                data=_MULTIPART,
            ) as resp:
                assert resp.status == 403
                assert (await resp.json())["error"]["data"] == {"curie_proof": "malformed"}
        assert harness.exchange_seen == []
        assert harness.upstream_seen == []

    asyncio.run(run())


def test_proof_required_upload_over_the_limit_is_refused_without_exchange(tmp_path: Path) -> None:
    async def run() -> None:
        limit = 64
        async with (
            _upload_proxy(tmp_path, max_body_bytes=limit) as (proxy, harness),
            aiohttp.ClientSession() as client,
        ):
            # No declared length: the spool itself enforces the limit.
            async with client.post(
                proxy.make_url(_UPLOAD_PATH),
                headers={caller.HEADER: _ccu()},
                data=_chunked(b"x" * (limit + 1)),
            ) as resp:
                assert resp.status == server.TOO_LARGE_STATUS
            # Exactly at the limit is still accepted.
            async with client.post(
                proxy.make_url(_UPLOAD_PATH),
                headers={caller.HEADER: _ccu()},
                data=_chunked(b"y" * limit),
            ) as resp:
                assert resp.status == 200, await resp.text()
        assert [seen["body_sha256"] for seen in harness.exchange_seen] == [
            hashlib.sha256(b"y" * limit).hexdigest()
        ]
        assert [seen["body"] for seen in harness.upstream_seen] == [b"y" * limit]

    asyncio.run(run())


async def _expired_exchange(request: web.Request, harness: _Harness) -> web.Response:
    harness.exchange_seen.append(await request.json())
    return web.json_response({"detail": "expired"}, status=403)


@pytest.mark.parametrize(
    ("exchange", "status", "code"),
    [(None, 503, "authority_unavailable"), (_expired_exchange, 403, "expired")],
)
def test_proof_required_upload_reaches_nothing_when_the_signer_refuses_or_is_down(
    tmp_path: Path, exchange: ExchangeHandler | None, status: int, code: str
) -> None:
    async def run() -> None:
        async with (
            _upload_proxy(tmp_path, exchange=exchange) as (proxy, harness),
            aiohttp.ClientSession() as client,
        ):
            async with client.post(
                proxy.make_url(_UPLOAD_PATH), headers={caller.HEADER: _ccu()}, data=_MULTIPART
            ) as resp:
                assert resp.status == status
                assert (await resp.json())["error"]["data"] == {"curie_proof": code}
        assert harness.upstream_seen == []

    asyncio.run(run())


def test_upload_without_the_flag_keeps_the_signed_ccu_path(tmp_path: Path) -> None:
    async def run() -> None:
        ccu = _ccu()
        async with (
            _upload_proxy(tmp_path, upload_proof=False) as (proxy, harness),
            aiohttp.ClientSession() as client,
        ):
            async with client.post(
                proxy.make_url(_UPLOAD_PATH),
                headers={caller.HEADER: ccu, "X-Curie-Workload": "forged.workload.token"},
                data=_MULTIPART,
            ) as resp:
                assert resp.status == 200, await resp.text()
            async with client.post(
                proxy.make_url(_UPLOAD_PATH),
                headers={
                    caller.HEADER: caller_token.mint_upload(
                        _CALLER_SEED, agent="acme-dev", connector="reviewer", exp=1
                    )
                },
                data=_MULTIPART,
            ) as resp:
                assert resp.status == 403
                assert (await resp.json())["error"]["data"] == {"curie_caller": "expired"}
        assert harness.exchange_seen == []
        [forwarded] = harness.upstream_seen
        assert forwarded["body"] == _MULTIPART
        names = {name.lower() for name, _ in forwarded["headers"]}
        assert "x-curie-workload" not in names
        assert caller.AGENT_HEADER.lower() in names

    asyncio.run(run())


def test_upload_proof_flag_requires_connector_proof_and_reaches_the_receiver(
    tmp_path: Path,
) -> None:
    document = _host_document(
        tmp_path, exchange_url="https://localhost:8443/v1/x", upload_proof=True
    )
    _make_tls_bundle(tmp_path)
    _write_proxy_identity(tmp_path)
    config = hosting.HostConfig.model_validate(document)
    main, upload = config.proxy_configs({hosting.PASSWORD_ENV: "test-password"})
    assert upload is not None and upload.proof is not None and upload.upload_only
    assert main.proof is not None
    implementation_env = hosting._implementation_env({"KEEP": "1"}, config)
    assert implementation_env[hosting.UPLOAD_PROOF_REQUIRED_ENV] == "true"
    assert implementation_env["CURIE_CONNECTOR_PROOF_REQUIRED"] == "true"

    plain = json.loads(json.dumps(document))
    plain["upload"]["proof_required"] = False
    plain_env = hosting._implementation_env({}, hosting.HostConfig.model_validate(plain))
    assert hosting.UPLOAD_PROOF_REQUIRED_ENV not in plain_env

    without_connector_proof = json.loads(json.dumps(document))
    without_connector_proof["proof_required"] = False
    del without_connector_proof["proof"]
    with pytest.raises(ValueError, match="upload.proof_required requires proof_required"):
        hosting.HostConfig.model_validate(without_connector_proof)
