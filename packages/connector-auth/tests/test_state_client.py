"""Unit tests for ``ConnectorStateClient`` (ADR 0311)."""

from __future__ import annotations

import datetime
import http.server
import json
import ssl
import threading
from collections.abc import Mapping
from pathlib import Path
from typing import Any
from urllib.parse import unquote, urlsplit

import pytest
from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import rsa
from cryptography.x509.oid import NameOID
from curie_connector_auth import (
    ConnectorStateClient,
    StateAuthError,
    StateCapacityError,
    StateConflictError,
    StateEntry,
    StateError,
    StateRateLimitError,
)


class _StubTransport:
    def __init__(self, handler: Any) -> None:
        self._handler = handler
        self.calls: list[tuple[str, str, dict[str, str], bytes | None]] = []

    def request(
        self,
        method: str,
        url: str,
        *,
        headers: Mapping[str, str],
        body: bytes | None,
        timeout: float,
    ) -> tuple[int, Mapping[str, str], bytes]:
        del timeout
        self.calls.append((method, url, dict(headers), body))
        return self._handler(method, url, dict(headers), body)


def _json_response(
    status: int, payload: Any, headers: Mapping[str, str] | None = None
) -> tuple[int, Mapping[str, str], bytes]:
    raw = json.dumps(payload).encode("utf-8")
    return status, dict(headers or {}), raw


def _future_iso(seconds: int = 3600) -> str:
    dt = datetime.datetime.now(datetime.UTC) + datetime.timedelta(seconds=seconds)
    return dt.isoformat().replace("+00:00", "Z")


def test_crud_cas_append_list_delete_and_special_keys() -> None:
    store: dict[str, dict[str, Any]] = {}
    base = "http://api.example.com/agents/00000000-0000-0000-0000-000000000001/state"
    ns = "connector:acme-ledger"

    def handler(
        method: str, url: str, headers: dict[str, str], body: bytes | None
    ) -> tuple[int, Mapping[str, str], bytes]:
        assert headers["X-API-Key"] == "sbx.test-token"
        parts = urlsplit(url)
        segments = [unquote(seg) for seg in parts.path.split("/") if seg]
        # ["agents", id, "state", ns, ...]
        assert segments[3] == ns
        if method == "GET" and len(segments) == 4:
            items = [
                {
                    "namespace": ns,
                    "key": k,
                    "value": v["value"],
                    "version": v["version"],
                    "updated_at": "2026-12-17T00:00:00Z",
                }
                for k, v in sorted(store.items())
            ]
            return _json_response(200, items)
        key = segments[4]
        if method == "GET" and len(segments) == 5:
            row = store.get(key)
            if row is None:
                return _json_response(404, {"detail": "state entry not found"})
            return _json_response(
                200,
                {
                    "namespace": ns,
                    "key": key,
                    "value": row["value"],
                    "version": row["version"],
                    "updated_at": "2026-12-17T00:00:00Z",
                },
            )
        if method == "PUT" and len(segments) == 5:
            data = json.loads((body or b"{}").decode("utf-8"))
            existing = store.get(key)
            expected = data.get("expected_version")
            if existing is None:
                if expected is not None:
                    return _json_response(409, {"detail": "version mismatch"})
                store[key] = {"value": data["value"], "version": 0}
            else:
                if expected is not None and expected != existing["version"]:
                    return _json_response(409, {"detail": "version mismatch"})
                existing["value"] = data["value"]
                existing["version"] += 1
            row = store[key]
            return _json_response(
                200,
                {
                    "namespace": ns,
                    "key": key,
                    "value": row["value"],
                    "version": row["version"],
                    "updated_at": "2026-12-17T00:00:00Z",
                },
            )
        if method == "POST" and len(segments) == 6 and segments[5] == "append":
            data = json.loads((body or b"{}").decode("utf-8"))
            existing = store.get(key)
            if existing is None:
                store[key] = {"value": [data["item"]], "version": 0}
            elif not isinstance(existing["value"], list):
                return _json_response(409, {"detail": "not an array"})
            else:
                existing["value"] = [*existing["value"], data["item"]]
                existing["version"] += 1
            row = store[key]
            return _json_response(
                200,
                {
                    "namespace": ns,
                    "key": key,
                    "value": row["value"],
                    "version": row["version"],
                },
            )
        if method == "DELETE" and len(segments) == 5:
            if parts.query.startswith("expected_version="):
                expected_v = int(parts.query.split("=", 1)[1])
                existing = store.get(key)
                if existing is None or existing["version"] != expected_v:
                    return _json_response(409, {"detail": "version mismatch"})
            store.pop(key, None)
            return 204, {}, b""
        raise AssertionError(f"unexpected {method} {url}")

    transport = _StubTransport(handler)
    client = ConnectorStateClient(base, ns, token="sbx.test-token", transport=transport)

    assert client.get("missing") is None
    created = client.put("grant:1", {"active": True})
    assert created == StateEntry(
        namespace=ns,
        key="grant:1",
        value={"active": True},
        version=0,
        updated_at="2026-12-17T00:00:00Z",
    )
    updated = client.put("grant:1", {"active": False}, expected_version=0)
    assert updated.version == 1
    with pytest.raises(StateConflictError) as exc_info:
        client.put("grant:1", {"active": True}, expected_version=0)
    assert exc_info.value.status_code == 409

    # Keys with URL-special characters (?, #, %, space) percent-encode cleanly.
    special = "item?v=1#tag%20with space"
    client.put(special, {"ok": True})
    got_special = client.get(special)
    assert got_special is not None and got_special.key == special
    assert "%3F" in transport.calls[-1][1]
    assert "%23" in transport.calls[-1][1]
    assert "%2520" in transport.calls[-1][1]

    # Append creates then extends.
    a1 = client.append("events:2026-12", {"seq": 1})
    a2 = client.append("events:2026-12", {"seq": 2})
    assert a1.value == [{"seq": 1}]
    assert a2.value == [{"seq": 1}, {"seq": 2}]

    listed = client.list()
    assert [e.key for e in listed] == sorted(["grant:1", special, "events:2026-12"])

    with pytest.raises(StateConflictError):
        client.delete("grant:1", expected_version=0)
    client.delete("grant:1", expected_version=1)
    assert client.get("grant:1") is None
    # Unconditional delete of absent key is idempotent.
    client.delete("grant:1")


def test_key_grammar_rejects_empty_and_slash() -> None:
    transport = _StubTransport(lambda *a, **kw: (500, {}, b""))
    client = ConnectorStateClient(
        "http://api.example.com/agents/1/state",
        "connector:acme-ledger",
        token="sbx.tok",
        transport=transport,
    )
    for bad in ("", "a/b", "/leading", "trailing/"):
        with pytest.raises(ValueError):
            client.get(bad)
        with pytest.raises(ValueError):
            client.put(bad, 1)
        with pytest.raises(ValueError):
            client.append(bad, 1)
        with pytest.raises(ValueError):
            client.delete(bad)
    assert transport.calls == []


def test_validation_and_from_env(tmp_path: Path) -> None:
    tok_file = tmp_path / "state.token"
    tok_file.write_text("sbx.from-file\n", encoding="utf-8")
    transport = _StubTransport(lambda m, u, h, b: _json_response(200, []))
    client = ConnectorStateClient.from_env(
        {
            "CURIE_CONNECTOR_STATE_URL": (
                "https://api.example.com/agents/1/state/connector:acme-ledger/"
            ),
            "CURIE_CONNECTOR_STATE_TOKEN_FILE": str(tok_file),
        },
        transport=transport,
    )
    assert client.namespace == "connector:acme-ledger"
    assert client.list() == []
    assert transport.calls[0][2]["X-API-Key"] == "sbx.from-file"

    # Self-refresh env variables (including hosted CURIE_CONNECTOR_PROOF_CA_FILE).
    peer_file = tmp_path / "peer.cred"
    peer_file.write_text("peer-secret", encoding="utf-8")
    _cert, _key, ca_pem = _generate_loopback_cert(tmp_path)
    ca_file = tmp_path / "ca.crt"
    ca_file.write_bytes(ca_pem)
    env_refresh = ConnectorStateClient.from_env(
        {
            "CURIE_CONNECTOR_STATE_URL": (
                "https://api.example.com/agents/1/state/connector:acme-ledger"
            ),
            "CURIE_CONNECTOR_PEER_CREDENTIAL_FILE": str(peer_file),
            "CURIE_CONNECTOR_STATE_TOKEN_URL": (
                "https://api.example.com/v1/connector-proofs/state-token"
            ),
            "CURIE_CONNECTOR_PROOF_CA_FILE": str(ca_file),
        }
    )
    assert env_refresh.namespace == "connector:acme-ledger"

    with pytest.raises(ValueError, match="CURIE_CONNECTOR_STATE_URL"):
        ConnectorStateClient.from_env({})
    with pytest.raises(ValueError, match="/connector:<name>"):
        ConnectorStateClient.from_env(
            {
                "CURIE_CONNECTOR_STATE_URL": "https://api.example.com/agents/1/state/default",
                "CURIE_CONNECTOR_STATE_TOKEN": "sbx.tok",
            }
        )
    with pytest.raises(ValueError, match="connector:"):
        ConnectorStateClient("https://api.example.com/agents/1/state", "memory", token="t")
    with pytest.raises(ValueError, match="state_token_url"):
        ConnectorStateClient(
            "https://api.example.com/agents/1/state",
            "connector:acme-ledger",
            peer_credential_file=tok_file,
        )
    with pytest.raises(ValueError, match="HTTPS"):
        ConnectorStateClient(
            "https://api.example.com/agents/1/state",
            "connector:acme-ledger",
            peer_credential_file=tok_file,
            state_token_url="http://api.example.com/v1/connector-proofs/state-token",
        )


def test_error_mapping_and_credential_redaction() -> None:
    secret_tok = "sbx.super-secret-value-123456"

    def make_client(
        status: int, detail: str, headers: dict[str, str] | None = None
    ) -> ConnectorStateClient:
        transport = _StubTransport(
            lambda m, u, h, b: _json_response(status, {"detail": detail}, headers)
        )
        return ConnectorStateClient(
            "http://api.example.com/agents/1/state",
            "connector:acme-ledger",
            token=secret_tok,
            transport=transport,
        )

    with pytest.raises(StateAuthError) as auth_exc:
        make_client(403, f"bad token {secret_tok}").get("k")
    assert auth_exc.value.status_code == 403
    assert secret_tok not in str(auth_exc.value)
    assert "[redacted]" in str(auth_exc.value)

    with pytest.raises(StateCapacityError) as cap_exc:
        make_client(413, "over 16 MiB cap").put("k", "v")
    assert cap_exc.value.status_code == 413

    with pytest.raises(StateRateLimitError) as rl_exc:
        make_client(429, "rate limit exceeded", {"Retry-After": "17"}).list()
    assert rl_exc.value.status_code == 429
    assert rl_exc.value.retry_after == 17

    with pytest.raises(StateError) as srv_exc:
        make_client(503, "store unavailable").get("k")
    assert srv_exc.value.status_code == 503


def test_token_file_reloads_once_on_401_and_stops_on_permanent_401(tmp_path: Path) -> None:
    tok_file = tmp_path / "token"
    tok_file.write_text("sbx.stale\n", encoding="utf-8")
    seen_tokens: list[str] = []

    def handler_recover(
        method: str, url: str, headers: dict[str, str], body: bytes | None
    ) -> tuple[int, Mapping[str, str], bytes]:
        del method, url, body
        seen_tokens.append(headers["X-API-Key"])
        if headers["X-API-Key"] == "sbx.stale":
            tok_file.write_text("sbx.fresh\n", encoding="utf-8")
            return _json_response(401, {"detail": "missing or invalid credential"})
        return _json_response(200, [])

    client = ConnectorStateClient(
        "http://api.example.com/agents/1/state",
        "connector:acme-ledger",
        token_file=tok_file,
        transport=_StubTransport(handler_recover),
    )
    assert client.list() == []
    assert seen_tokens == ["sbx.stale", "sbx.fresh"]

    # Permanent 401: reloads at most once, raises StateAuthError, never loops.
    perm_transport = _StubTransport(
        lambda m, u, h, b: _json_response(401, {"detail": "still unauthorized"})
    )
    perm_client = ConnectorStateClient(
        "http://api.example.com/agents/1/state",
        "connector:acme-ledger",
        token_file=tok_file,
        transport=perm_transport,
    )
    with pytest.raises(StateAuthError) as exc_info:
        perm_client.list()
    assert exc_info.value.status_code == 401
    assert len(perm_transport.calls) == 2


def test_token_file_replaced_before_its_old_token_was_revoked_is_used_after_a_403(
    tmp_path: Path,
) -> None:
    tok_file = tmp_path / "token"
    tok_file.write_text("sbx.old\n", encoding="utf-8")
    revoked: set[str] = set()

    def handler(
        method: str, url: str, headers: dict[str, str], body: bytes | None
    ) -> tuple[int, Mapping[str, str], bytes]:
        del method, url, body
        if headers["X-API-Key"] in revoked:
            return _json_response(403, {"detail": "credential released"})
        return _json_response(200, [])

    transport = _StubTransport(handler)
    client = ConnectorStateClient(
        "http://api.example.com/agents/1/state",
        "connector:acme-ledger",
        token_file=tok_file,
        transport=transport,
    )
    assert client.list() == []

    tok_file.write_text("sbx.new\n", encoding="utf-8")
    revoked.add("sbx.old")
    assert client.list() == []
    assert client.list() == []
    assert [call[2]["X-API-Key"] for call in transport.calls] == [
        "sbx.old",
        "sbx.old",
        "sbx.new",
        "sbx.new",
    ]

    # The file still holds the refused token: no second request.
    revoked.add("sbx.new")
    sent = len(transport.calls)
    with pytest.raises(StateAuthError) as exc_info:
        client.list()
    assert exc_info.value.status_code == 403
    assert len(transport.calls) == sent + 1

    # The replacement is refused too: one retry, then the error.
    tok_file.write_text("sbx.newer\n", encoding="utf-8")
    revoked.add("sbx.newer")
    sent = len(transport.calls)
    with pytest.raises(StateAuthError) as exc_info:
        client.list()
    assert exc_info.value.status_code == 403
    assert len(transport.calls) == sent + 2


def test_a_403_never_mints_a_new_token_from_the_peer_credential(tmp_path: Path) -> None:
    peer = tmp_path / "peer"
    peer.write_text("peer-credential\n", encoding="utf-8")

    def handler(
        method: str, url: str, headers: dict[str, str], body: bytes | None
    ) -> tuple[int, Mapping[str, str], bytes]:
        del headers, body
        if method == "POST" and url.endswith("/state-token"):
            return _json_response(200, {"token": "sbx.minted", "expires_at": _future_iso()})
        return _json_response(403, {"detail": "credential released"})

    transport = _StubTransport(handler)
    client = ConnectorStateClient(
        "https://api.example.com/agents/1/state",
        "connector:acme-ledger",
        peer_credential_file=peer,
        state_token_url="https://api.example.com/v1/connector-proofs/state-token",
        transport=transport,
    )
    with pytest.raises(StateAuthError) as exc_info:
        client.list()
    assert exc_info.value.status_code == 403
    assert [call[0] for call in transport.calls] == ["POST", "GET"]


def test_peer_credential_refresh_recovers_on_401_and_bounds_retries(tmp_path: Path) -> None:
    peer_file = tmp_path / "peer-cred"
    peer_file.write_text("peer-secret-value-xyz", encoding="utf-8")
    refresh_count = 0

    def handler(
        method: str, url: str, headers: dict[str, str], body: bytes | None
    ) -> tuple[int, Mapping[str, str], bytes]:
        nonlocal refresh_count
        del body
        if url.endswith("/v1/connector-proofs/state-token"):
            assert method == "POST"
            assert headers["Authorization"] == "Bearer peer-secret-value-xyz"
            refresh_count += 1
            return _json_response(
                200,
                {
                    "token": f"sbx.gen-{refresh_count}",
                    "expires_at": _future_iso(3600),
                },
            )
        if headers["X-API-Key"] == "sbx.gen-1":
            return _json_response(401, {"detail": "stale generation"})
        return _json_response(200, [])

    client = ConnectorStateClient(
        "http://api.example.com/agents/1/state",
        "connector:acme-ledger",
        peer_credential_file=peer_file,
        state_token_url="https://api.example.com/v1/connector-proofs/state-token",
        transport=_StubTransport(handler),
    )
    assert client.list() == []
    assert refresh_count == 2

    # Permanent 401 after refresh stops after one retry.
    perm_refreshes = 0

    def permanent_401(
        method: str, url: str, headers: dict[str, str], body: bytes | None
    ) -> tuple[int, Mapping[str, str], bytes]:
        nonlocal perm_refreshes
        del method, headers, body
        if url.endswith("/v1/connector-proofs/state-token"):
            perm_refreshes += 1
            return _json_response(
                200, {"token": f"sbx.bad-{perm_refreshes}", "expires_at": _future_iso(3600)}
            )
        return _json_response(401, {"detail": "unauthorized"})

    perm_transport = _StubTransport(permanent_401)
    perm_client = ConnectorStateClient(
        "http://api.example.com/agents/1/state",
        "connector:acme-ledger",
        peer_credential_file=peer_file,
        state_token_url="https://api.example.com/v1/connector-proofs/state-token",
        transport=perm_transport,
    )
    with pytest.raises(StateAuthError):
        perm_client.list()
    assert perm_refreshes == 2
    assert len(perm_transport.calls) == 4  # refresh1, req1(401), refresh2, req2(401)

    # Refresh failure raises StateAuthError and never echoes peer credential.
    def failing_refresh(
        method: str, url: str, headers: dict[str, str], body: bytes | None
    ) -> tuple[int, Mapping[str, str], bytes]:
        del method, url, headers, body
        return _json_response(401, {"detail": "rejected peer-secret-value-xyz"})

    fail_client = ConnectorStateClient(
        "http://api.example.com/agents/1/state",
        "connector:acme-ledger",
        peer_credential_file=peer_file,
        state_token_url="https://api.example.com/v1/connector-proofs/state-token",
        transport=_StubTransport(failing_refresh),
    )
    with pytest.raises(StateAuthError) as fail_exc:
        fail_client.list()
    assert "peer-secret-value-xyz" not in str(fail_exc.value)


def _generate_loopback_cert(tmp_path: Path) -> tuple[Path, Path, bytes]:
    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    subject = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "127.0.0.1")])
    now = datetime.datetime.now(datetime.UTC)
    cert = (
        x509.CertificateBuilder()
        .subject_name(subject)
        .issuer_name(subject)
        .public_key(key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(now - datetime.timedelta(minutes=5))
        .not_valid_after(now + datetime.timedelta(days=1))
        .add_extension(
            x509.SubjectAlternativeName(
                [x509.IPAddress(__import__("ipaddress").ip_address("127.0.0.1"))]
            ),
            critical=False,
        )
        .add_extension(x509.BasicConstraints(ca=True, path_length=None), critical=True)
        .add_extension(
            x509.KeyUsage(
                digital_signature=True,
                key_encipherment=True,
                key_cert_sign=True,
                crl_sign=False,
                content_commitment=False,
                data_encipherment=False,
                key_agreement=False,
                encipher_only=False,
                decipher_only=False,
            ),
            critical=True,
        )
        .sign(key, hashes.SHA256())
    )
    cert_pem = cert.public_bytes(serialization.Encoding.PEM)
    key_pem = key.private_bytes(
        serialization.Encoding.PEM,
        serialization.PrivateFormat.PKCS8,
        serialization.NoEncryption(),
    )
    cert_path = tmp_path / "cert.pem"
    key_path = tmp_path / "key.pem"
    cert_path.write_bytes(cert_pem)
    key_path.write_bytes(key_pem)
    return cert_path, key_path, cert_pem


def test_stdlib_https_transport_uses_pinned_ca(tmp_path: Path) -> None:
    cert_path, key_path, cert_pem = _generate_loopback_cert(tmp_path)

    class _Handler(http.server.BaseHTTPRequestHandler):
        def do_GET(self) -> None:  # noqa: N802
            body = json.dumps([]).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, format: str, *args: object) -> None:  # noqa: A002
            del format, args

    server = http.server.HTTPServer(("127.0.0.1", 0), _Handler)
    ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    ctx.minimum_version = ssl.TLSVersion.TLSv1_2
    ctx.load_cert_chain(certfile=str(cert_path), keyfile=str(key_path))
    server.socket = ctx.wrap_socket(server.socket, server_side=True)
    port = server.server_address[1]
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        client = ConnectorStateClient(
            f"https://127.0.0.1:{port}/agents/1/state",
            "connector:acme-ledger",
            token="sbx.tls-test",
            ca_pem=cert_pem,
        )
        assert client.list() == []
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)
