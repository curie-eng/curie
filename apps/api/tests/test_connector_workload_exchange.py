"""ADR 0297 Run 2a tests: connector registration UUIDs, proxy exchange, and dual TLS."""

from __future__ import annotations

import asyncio
import base64
import datetime
import io
import ipaddress
import json
import ssl
import tarfile
import time
from pathlib import Path
from typing import Any
from uuid import uuid4

import aiohttp
import httpx
import pytest
from aiohttp import web
from aiohttp.test_utils import TestServer
from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from cryptography.hazmat.primitives.serialization import Encoding, NoEncryption, PrivateFormat
from cryptography.x509.oid import ExtendedKeyUsageOID, NameOID
from curie_api.config import Settings, get_settings
from curie_api.connector_proofs import ConnectorProofSigner, verify_caller_token
from curie_api.main import create_app
from curie_connector_auth import OnlineKeys, PinnedKeys, ProofRefused, Verifier
from curie_connector_auth._wire import b64encode, public_jwk
from curie_connector_proxy import caller
from curie_connector_proxy import server as proxy_server
from curie_worker import caller_token
from curie_worker.connector_proxy_identity import ProxyIdentitySpec, generate_proxy_identity
from fastapi.testclient import TestClient
from nacl.signing import SigningKey
from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine

_CALLER_SEED = base64.b64encode(bytes(range(32))).decode("ascii")
_CALLER_PUBLIC = base64.b64encode(bytes(SigningKey(bytes(range(32))).verify_key)).decode("ascii")
_OTHER_CALLER_SEED = base64.b64encode(bytes(range(32, 64))).decode("ascii")
_PROXY_IMAGE = "ghcr.io/curie-eng/curie-worker:0.0.0"
_MCP_CALL = (
    b'{"jsonrpc":"2.0","id":1,"method":"tools/call",'
    b'"params":{"name":"read_item","arguments":{"id":"a"}}}'
)


def _write_keyset(
    root: Path, profile: str, active: Ed25519PrivateKey, *overlap: Ed25519PrivateKey
) -> None:
    directory = root / profile
    directory.mkdir(parents=True, exist_ok=True)
    pem = active.private_bytes(Encoding.PEM, PrivateFormat.PKCS8, NoEncryption())
    record = {
        "active_private_key_pem": pem.decode("ascii"),
        "overlap_public_keys": [b64encode(k.public_key().public_bytes_raw()) for k in overlap],
    }
    (directory / "keyset.json").write_text(json.dumps(record), encoding="utf-8")


def _bundle_tar_gz(connectors_yaml: str) -> bytes:
    buf = io.BytesIO()
    with tarfile.open(fileobj=buf, mode="w:gz") as tar:
        files = {
            ".claude-plugin/plugin.json": json.dumps(
                {"name": "acme-bot", "version": "0.1.0", "description": "fixture"}
            ).encode("utf-8"),
            "skills/acme-bot/SKILL.md": (
                b"---\nname: acme-bot\ndescription: fixture\n---\nhello\n"
            ),
            "connectors.yaml": connectors_yaml.encode("utf-8"),
        }
        for name, data in files.items():
            info = tarfile.TarInfo(name=name)
            info.size = len(data)
            tar.addfile(info, io.BytesIO(data))
    return buf.getvalue()


def _sign_proxy_auth(
    private_key: Ed25519PrivateKey,
    *,
    issuer: str,
    tenant_id: str,
    connector_id: str,
    now: int | None = None,
    exp_offset: int = 60,
    aud_override: str | None = None,
    typ: str = "curie-connector-proxy-auth+jwt",
    alg: str = "EdDSA",
    role: str = "proxy",
    kid_override: str | None = None,
) -> str:
    iat = int(time.time()) if now is None else now
    audience = f"urn:curie:connector:{tenant_id}:{connector_id}"
    kid = kid_override if kid_override is not None else public_jwk(private_key.public_key())["kid"]
    header = {"alg": alg, "typ": typ, "kid": kid}
    payload = {
        "iss": audience,
        "sub": audience,
        "aud": aud_override if aud_override is not None else f"{issuer}:connector-proof-exchange",
        "role": role,
        "tenant_id": tenant_id,
        "connector_id": connector_id,
        "iat": iat,
        "exp": iat + exp_offset,
        "jti": str(uuid4()),
    }
    h64 = b64encode(json.dumps(header, separators=(",", ":")).encode("utf-8"))
    p64 = b64encode(json.dumps(payload, separators=(",", ":")).encode("utf-8"))
    sig = b64encode(private_key.sign(f"{h64}.{p64}".encode("ascii")))
    return f"{h64}.{p64}.{sig}"


def _make_tls_bundle(tmp_path: Path) -> tuple[Path, Path, Path]:
    now = datetime.datetime.now(datetime.UTC)
    ca_key = ec.generate_private_key(ec.SECP256R1())
    ca_name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "api-fixture-ca")])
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
    ca_file = tmp_path / "ca.crt"
    cert_file = tmp_path / "tls.crt"
    key_file = tmp_path / "tls.key"
    ca_file.write_bytes(ca_cert.public_bytes(serialization.Encoding.PEM))
    cert_file.write_bytes(leaf_cert.public_bytes(serialization.Encoding.PEM))
    key_file.write_bytes(
        leaf_key.private_bytes(
            serialization.Encoding.PEM,
            serialization.PrivateFormat.PKCS8,
            serialization.NoEncryption(),
        )
    )
    return ca_file, cert_file, key_file


@pytest.fixture
def proof_env(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> dict[str, Path]:
    key_dir = tmp_path / "proof-keys"
    _write_keyset(key_dir, "workload", Ed25519PrivateKey.generate())
    _write_keyset(key_dir, "approval", Ed25519PrivateKey.generate())
    monkeypatch.setenv("CURIE_INSTALLATION_ID", "proof-e2e-install")
    monkeypatch.setenv("CURIE_CONNECTOR_PROOF_KEY_DIR", str(key_dir))
    monkeypatch.setenv(
        "CURIE_CONNECTOR_PROOF_JWKS_ORIGIN", "https://curie-api.curie.svc.cluster.local:8443"
    )
    monkeypatch.setenv("CURIE_CONNECTOR_PROOF_CA_CONFIGMAP_NAME", "curie-connector-proof-ca")
    monkeypatch.setenv("CURIE_CONNECTOR_CALLER_PUBLIC_KEY", _CALLER_PUBLIC)
    monkeypatch.setenv("CURIE_CONNECTOR_PROXY_IMAGE", _PROXY_IMAGE)
    monkeypatch.setenv("CURIE_CONNECTOR_GRANT_STORE_SECRET_NAME", "curie-valkey-auth")
    monkeypatch.setenv("CURIE_CONNECTOR_PROOF_REQUIRED", "false")
    get_settings.cache_clear()
    yield {"key_dir": key_dir}
    get_settings.cache_clear()


def _provision_proxy_key(
    client: TestClient,
    auth_headers: dict[str, str],
    agent_id: str,
    rendered_body: dict[str, Any],
    connector: str = "billing",
) -> tuple[dict[str, Any], Ed25519PrivateKey]:
    """Simulate reconciler keypair generation and public-key-only registration."""
    entry = next(p for p in rendered_body["proxy_identities"] if p["connector"] == connector)
    spec = ProxyIdentitySpec.from_api(entry)
    secret_obj, pub_b64 = generate_proxy_identity(spec)
    reg_resp = client.put(
        f"/agents/{agent_id}/connectors/{connector}/proxy-key",
        json={"key_generation": spec.key_generation, "proxy_public_key": pub_b64},
        headers=auth_headers,
    )
    assert reg_resp.status_code == 200, reg_resp.text
    identity_doc = json.loads(secret_obj["stringData"]["identity.json"])
    proxy_key = serialization.load_pem_private_key(
        identity_doc["private_key_pem"].encode("ascii"), password=None
    )
    assert isinstance(proxy_key, Ed25519PrivateKey)
    return identity_doc, proxy_key


def _create_agent(client: TestClient, auth_headers: dict[str, str], name: str) -> dict[str, Any]:
    resp = client.post(
        "/agents",
        json={
            "name": name,
            "channel": {"kind": "slack", "address": f"C0{uuid4().hex[:8].upper()}"},
        },
        headers=auth_headers,
    )
    assert resp.status_code == 201, resp.text
    return resp.json()


def _upload_bundle(
    client: TestClient, auth_headers: dict[str, str], agent_id: str, connectors_yaml: str
) -> str:
    ver_resp = client.post(
        f"/agents/{agent_id}/versions",
        json={"version_label": f"v-{uuid4().hex[:8]}", "created_by": "test"},
        headers=auth_headers,
    )
    assert ver_resp.status_code == 201, ver_resp.text
    version_id = ver_resp.json()["id"]
    payload = _bundle_tar_gz(connectors_yaml)
    resp = client.put(
        f"/agents/{agent_id}/versions/{version_id}/bundle",
        files={"file": ("bundle.tar.gz", payload, "application/gzip")},
        headers=auth_headers,
    )
    assert resp.status_code == 201, resp.text
    return version_id


def test_verify_caller_token_matches_shared_vector_corpus() -> None:
    corpus = json.loads(
        (
            Path(__file__).resolve().parents[3] / "tests/vectors/connector-caller-token.json"
        ).read_text(encoding="utf-8")
    )
    for vec in corpus["vectors"]:
        verified = verify_caller_token((vec["public"],), vec["minted"], now=vec["exp"] - 1)
        assert verified.agent == vec["agent"]
        assert verified.exp == vec["exp"]
    first_pub = corpus["vectors"][0]["public"]
    for malformed in corpus["malformed_principals"]:
        with pytest.raises(ProofRefused):
            verify_caller_token((first_pub,), malformed["minted"], now=1)
    for tampered in corpus["tampered_principals"]:
        with pytest.raises(ProofRefused, match="bad_signature"):
            verify_caller_token((first_pub,), tampered["minted"], now=1)


def test_registration_uuid_is_immutable_distinct_and_cascades(
    client: TestClient, auth_headers: dict[str, str], clean_db: None, proof_env: dict[str, Path]
) -> None:
    connectors_a = (
        "connectors:\n"
        "  billing:\n"
        "    image: acme/connector:1.0\n"
        "  billing-copy:\n"
        "    image: acme/connector:1.0\n"
    )
    connectors_b = "connectors:\n  billing:\n    image: acme/connector:1.0\n"
    agent_a = _create_agent(client, auth_headers, "acme-alpha")
    agent_b = _create_agent(client, auth_headers, "acme-beta")
    ver_a1 = _upload_bundle(client, auth_headers, agent_a["id"], connectors_a)
    ver_a2 = _upload_bundle(client, auth_headers, agent_a["id"], connectors_a)
    ver_b1 = _upload_bundle(client, auth_headers, agent_b["id"], connectors_b)

    params = {"release": "acme-rel", "namespace": "acme-ns", "app_name": "curie"}
    r1 = client.get(
        f"/agents/{agent_a['id']}/versions/{ver_a1}/connectors", params=params, headers=auth_headers
    )
    assert r1.status_code == 200, r1.text
    list_a = client.get(f"/agents/{agent_a['id']}/connectors", headers=auth_headers)
    assert list_a.status_code == 200, list_a.text
    by_name_a = {row["connector"]: row for row in list_a.json()}
    assert set(by_name_a) == {"billing", "billing-copy"}
    # Distinct UUIDs for two connectors sharing the same image on one agent.
    assert by_name_a["billing"]["id"] != by_name_a["billing-copy"]["id"]
    assert by_name_a["billing"]["audience"] == (
        f"urn:curie:connector:{by_name_a['billing']['tenant_id']}:{by_name_a['billing']['id']}"
    )

    # Second render and new version preserve the exact same UUIDs.
    r2 = client.get(
        f"/agents/{agent_a['id']}/versions/{ver_a2}/connectors", params=params, headers=auth_headers
    )
    assert r2.status_code == 200, r2.text
    list_a2 = client.get(f"/agents/{agent_a['id']}/connectors", headers=auth_headers)
    assert {row["connector"]: row["id"] for row in list_a2.json()} == {
        name: row["id"] for name, row in by_name_a.items()
    }

    # Same connector name & image on another agent gets a distinct UUID.
    rb = client.get(
        f"/agents/{agent_b['id']}/versions/{ver_b1}/connectors", params=params, headers=auth_headers
    )
    assert rb.status_code == 200, rb.text
    list_b = client.get(f"/agents/{agent_b['id']}/connectors", headers=auth_headers)
    assert list_b.status_code == 200
    assert len(list_b.json()) == 1
    assert list_b.json()[0]["id"] != by_name_a["billing"]["id"]

    # Deleting agent cascades its registrations cleanly.
    deleted = client.delete(f"/agents/{agent_b['id']}", headers=auth_headers)
    assert deleted.status_code == 204, deleted.text
    assert (
        client.get(f"/agents/{agent_b['id']}/connectors", headers=auth_headers).status_code == 404
    )


def test_operator_proof_required_renders_proxy_metadata_without_private_keys_and_fails_closed(
    client: TestClient,
    auth_headers: dict[str, str],
    clean_db: None,
    proof_env: dict[str, Path],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    hosted_capable_yaml = (
        "connectors:\n"
        "  billing:\n"
        "    image: acme/billing:1.0\n"
        "    workload_proof_verification: true\n"
    )
    hosted_incapable_yaml = "connectors:\n  billing:\n    image: acme/billing:1.0\n"
    remote_yaml = "connectors:\n  ext:\n    url: https://ext.example.com/mcp\n"
    agent = _create_agent(client, auth_headers, "acme-render")
    ver_capable = _upload_bundle(client, auth_headers, agent["id"], hosted_capable_yaml)
    ver_incapable = _upload_bundle(client, auth_headers, agent["id"], hosted_incapable_yaml)
    ver_remote = _upload_bundle(client, auth_headers, agent["id"], remote_yaml)

    # Enable proof_required for billing via operator API.
    updated = client.put(
        f"/agents/{agent['id']}/connectors/billing",
        json={"proof_required": True},
        headers=auth_headers,
    )
    assert updated.status_code == 200, updated.text
    reg = updated.json()
    assert reg["proof_required"] is True
    assert reg["effective_proof_required"] is True
    assert reg["proxy_key_generation"] == 1
    assert reg["has_proxy_public_key"] is False

    params = {"release": "acme-rel", "namespace": "acme-ns", "app_name": "curie"}

    # Receiver that does not declare workload_proof_verification: true fails closed with 422.
    incapable_resp = client.get(
        f"/agents/{agent['id']}/versions/{ver_incapable}/connectors",
        params=params,
        headers=auth_headers,
    )
    assert incapable_resp.status_code == 422, incapable_resp.text
    assert "connector_proof_receiver_unsupported" in incapable_resp.text

    # Receiver declaring workload_proof_verification: true renders green with NO private keys.
    rendered1 = client.get(
        f"/agents/{agent['id']}/versions/{ver_capable}/connectors",
        params=params,
        headers=auth_headers,
    )
    rendered2 = client.get(
        f"/agents/{agent['id']}/versions/{ver_capable}/connectors",
        params=params,
        headers=auth_headers,
    )
    assert rendered1.status_code == 200, rendered1.text
    assert "PRIVATE KEY" not in rendered1.text
    assert "private_key_pem" not in rendered1.text
    # Deterministic across reconciler renders.
    assert rendered1.json()["manifests"] == rendered2.json()["manifests"]
    manifests = rendered1.json()["manifests"]
    assert all(m["kind"] != "Secret" for m in manifests)

    proxy_ids = rendered1.json()["proxy_identities"]
    assert len(proxy_ids) == 1
    assert proxy_ids[0]["connector"] == "billing"
    assert proxy_ids[0]["registration_id"] == reg["id"]
    assert proxy_ids[0]["audience"] == reg["audience"]
    assert proxy_ids[0]["key_generation"] == 1
    assert proxy_ids[0]["registered_public_key"] is None

    dep = next(m for m in manifests if m["kind"] == "Deployment")
    assert dep["spec"]["template"]["metadata"]["annotations"] == {
        "curie.dev/proxy-key-generation": "1"
    }
    containers = {c["name"]: c for c in dep["spec"]["template"]["spec"]["containers"]}
    srv_env = {e["name"]: e.get("value") for e in containers["server"]["env"]}
    proxy_env = {e["name"]: e.get("value") for e in containers["caller-proxy"]["env"]}
    assert srv_env["CURIE_CONNECTOR_PROOF_REQUIRED"] == "true"
    assert srv_env["CURIE_CONNECTOR_PROOF_AUDIENCE"] == reg["audience"]
    assert (
        srv_env["CURIE_CONNECTOR_PROOF_JWKS_ORIGIN"]
        == "https://curie-api.curie.svc.cluster.local:8443"
    )
    assert proxy_env["CURIE_CALLER_PROXY_PROOF_REQUIRED"] == "true"
    assert proxy_env["CURIE_CALLER_PROXY_PROOF_AUDIENCE"] == reg["audience"]
    assert (
        proxy_env["CURIE_CALLER_PROXY_PROOF_EXCHANGE_URL"]
        == "https://curie-api.curie.svc.cluster.local:8443/v1/connector-proofs/exchange"
    )
    # Receiver must NOT receive the proxy identity secret volume.
    srv_mounts = {m["name"] for m in containers["server"].get("volumeMounts", [])}
    proxy_mounts = {m["name"] for m in containers["caller-proxy"].get("volumeMounts", [])}
    assert "connector-proxy-identity" not in srv_mounts
    assert "connector-proxy-identity" in proxy_mounts
    assert "connector-proof-ca" in srv_mounts
    assert "connector-proof-ca" in proxy_mounts

    # Registering ONLY the public key succeeds idempotently and refuses conflicting/stale writes.
    _doc1, key1 = _provision_proxy_key(client, auth_headers, agent["id"], rendered1.json())
    pub1 = b64encode(key1.public_key().public_bytes_raw())
    dup = client.put(
        f"/agents/{agent['id']}/connectors/billing/proxy-key",
        json={"key_generation": 1, "proxy_public_key": pub1},
        headers=auth_headers,
    )
    assert dup.status_code == 200 and dup.json()["has_proxy_public_key"] is True
    other_pub = b64encode(Ed25519PrivateKey.generate().public_key().public_bytes_raw())
    conflict = client.put(
        f"/agents/{agent['id']}/connectors/billing/proxy-key",
        json={"key_generation": 1, "proxy_public_key": other_pub},
        headers=auth_headers,
    )
    assert conflict.status_code == 409

    # rotate_proxy_key increments generation, clears public key, and bumps Deployment annotation.
    rotated = client.put(
        f"/agents/{agent['id']}/connectors/billing",
        json={"proof_required": True, "rotate_proxy_key": True},
        headers=auth_headers,
    )
    assert rotated.status_code == 200, rotated.text
    assert rotated.json()["proxy_key_generation"] == 2
    assert rotated.json()["has_proxy_public_key"] is False
    stale_gen = client.put(
        f"/agents/{agent['id']}/connectors/billing/proxy-key",
        json={"key_generation": 1, "proxy_public_key": other_pub},
        headers=auth_headers,
    )
    assert stale_gen.status_code == 409
    rendered_rot = client.get(
        f"/agents/{agent['id']}/versions/{ver_capable}/connectors",
        params=params,
        headers=auth_headers,
    )
    assert rendered_rot.status_code == 200
    assert rendered_rot.json()["proxy_identities"][0]["key_generation"] == 2
    assert rendered_rot.json()["proxy_identities"][0]["registered_public_key"] is None
    rot_dep = next(m for m in rendered_rot.json()["manifests"] if m["kind"] == "Deployment")
    assert rot_dep["spec"]["template"]["metadata"]["annotations"] == {
        "curie.dev/proxy-key-generation": "2"
    }

    # Remote connector marked proof_required fails closed with 422.
    client.put(
        f"/agents/{agent['id']}/connectors/ext",
        json={"proof_required": True},
        headers=auth_headers,
    )
    remote_resp = client.get(
        f"/agents/{agent['id']}/versions/{ver_remote}/connectors",
        params=params,
        headers=auth_headers,
    )
    assert remote_resp.status_code == 422

    # Missing JWKS origin fails closed with 422.
    monkeypatch.setenv("CURIE_CONNECTOR_PROOF_JWKS_ORIGIN", "")
    get_settings.cache_clear()
    bad_origin = client.get(
        f"/agents/{agent['id']}/versions/{ver_capable}/connectors",
        params=params,
        headers=auth_headers,
    )
    assert bad_origin.status_code == 422

    # Missing CA ConfigMap fails closed with 422.
    monkeypatch.setenv(
        "CURIE_CONNECTOR_PROOF_JWKS_ORIGIN", "https://curie-api.curie.svc.cluster.local:8443"
    )
    monkeypatch.setenv("CURIE_CONNECTOR_PROOF_CA_CONFIGMAP_NAME", "")
    get_settings.cache_clear()
    bad_ca = client.get(
        f"/agents/{agent['id']}/versions/{ver_capable}/connectors",
        params=params,
        headers=auth_headers,
    )
    assert bad_ca.status_code == 422

    # Missing workload signing key fails closed with 422.
    monkeypatch.setenv("CURIE_CONNECTOR_PROOF_CA_CONFIGMAP_NAME", "curie-connector-proof-ca")
    get_settings.cache_clear()
    (proof_env["key_dir"] / "workload" / "keyset.json").unlink()
    missing_key = client.get(
        f"/agents/{agent['id']}/versions/{ver_capable}/connectors",
        params=params,
        headers=auth_headers,
    )
    assert missing_key.status_code == 422


def test_exchange_endpoint_enforces_proxy_auth_caller_binding_expiry_and_refusals(
    client: TestClient,
    auth_headers: dict[str, str],
    clean_db: None,
    proof_env: dict[str, Path],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    agent = _create_agent(client, auth_headers, "acme-dev")
    peer = _create_agent(client, auth_headers, "acme-peer")
    _create_agent(client, auth_headers, "acme-stranger")
    connectors_yaml = (
        "connectors:\n"
        "  billing:\n"
        "    image: acme/billing:1.0\n"
        "    admits: [self, acme-peer]\n"
        "    workload_proof_verification: true\n"
    )
    ver = _upload_bundle(client, auth_headers, agent["id"], connectors_yaml)
    upd = client.put(
        f"/agents/{agent['id']}/connectors/billing",
        json={"proof_required": True},
        headers=auth_headers,
    )
    assert upd.status_code == 200, upd.text
    reg = upd.json()

    params = {"release": "acme-rel", "namespace": "acme-ns", "app_name": "curie"}
    rendered = client.get(
        f"/agents/{agent['id']}/versions/{ver}/connectors", params=params, headers=auth_headers
    )
    assert rendered.status_code == 200, rendered.text
    assert all(m["kind"] != "Secret" for m in rendered.json()["manifests"])
    _identity_doc, proxy_key = _provision_proxy_key(
        client, auth_headers, agent["id"], rendered.json()
    )

    issuer = ConnectorProofSigner(Settings()).issuer
    now = int(time.time())
    cct = caller_token.mint(_CALLER_SEED, agent="acme-dev", exp=now + 3600)
    short_cct = caller_token.mint(_CALLER_SEED, agent="acme-dev", exp=now + 45)
    expired_cct = caller_token.mint(_CALLER_SEED, agent="acme-dev", exp=now - 10)
    bad_sig_cct = caller_token.mint(_OTHER_CALLER_SEED, agent="acme-dev", exp=now + 120)
    ccr_tok = caller_token.mint_route(
        _CALLER_SEED, agent="acme-dev", connector="billing", exp=now + 120
    )
    ccu_tok = caller_token.mint_upload(
        _CALLER_SEED, agent="acme-dev", connector="billing", exp=now + 120
    )
    peer_cct = caller_token.mint(_CALLER_SEED, agent="acme-peer", exp=now + 120)
    stranger_cct = caller_token.mint(_CALLER_SEED, agent="acme-stranger", exp=now + 120)

    good_body = {"caller_token": cct, "scope": "mcp", "aud": reg["audience"]}
    exchange_url = "https://testserver/v1/connector-proofs/exchange"
    good_auth = _sign_proxy_auth(
        proxy_key, issuer=issuer, tenant_id=reg["tenant_id"], connector_id=reg["id"], now=now
    )

    # Cleartext HTTP is always refused with 403 https_required (even with valid proxy auth
    # and spoofed X-Forwarded-Proto: https).
    plain_resp = client.post(
        "/v1/connector-proofs/exchange",
        json=good_body,
        headers={
            "X-Curie-Connector-Proxy-Auth": good_auth,
            "X-Forwarded-Proto": "https",
            "Forwarded": "proto=https",
        },
    )
    assert plain_resp.status_code == 403, plain_resp.text
    assert plain_resp.json() == {"detail": "https_required"}
    assert plain_resp.headers["cache-control"] == "no-store"

    # Missing proxy auth -> 401 on HTTPS, and X-API-Key is NEVER accepted (alone or with bad auth).
    assert client.post(exchange_url, json=good_body).status_code == 401
    api_key_only = client.post(exchange_url, json=good_body, headers=auth_headers)
    assert api_key_only.status_code == 401
    assert api_key_only.json() == {"detail": "invalid_proxy_auth"}
    api_key_with_bad_auth = client.post(
        exchange_url,
        json=good_body,
        headers={**auth_headers, "X-Curie-Connector-Proxy-Auth": "not-a-jwt"},
    )
    assert api_key_with_bad_auth.status_code == 401
    assert api_key_with_bad_auth.json() == {"detail": "invalid_proxy_auth"}

    # Wrong aud, wrong role, wrong typ, expired, overlong lifetime, wrong key, comma-joined -> 401.
    wrong_key = Ed25519PrivateKey.generate()
    for bad_auth in (
        _sign_proxy_auth(
            wrong_key, issuer=issuer, tenant_id=reg["tenant_id"], connector_id=reg["id"], now=now
        ),
        _sign_proxy_auth(
            proxy_key,
            issuer=issuer,
            tenant_id=reg["tenant_id"],
            connector_id=reg["id"],
            now=now,
            aud_override="urn:curie:wrong:aud",
        ),
        _sign_proxy_auth(
            proxy_key,
            issuer=issuer,
            tenant_id=reg["tenant_id"],
            connector_id=reg["id"],
            now=now,
            role="receiver",
        ),
        _sign_proxy_auth(
            proxy_key,
            issuer=issuer,
            tenant_id=reg["tenant_id"],
            connector_id=reg["id"],
            now=now,
            typ="JWT",
        ),
        _sign_proxy_auth(
            proxy_key,
            issuer=issuer,
            tenant_id=reg["tenant_id"],
            connector_id=reg["id"],
            now=now - 120,
            exp_offset=60,
        ),
        _sign_proxy_auth(
            proxy_key,
            issuer=issuer,
            tenant_id=reg["tenant_id"],
            connector_id=reg["id"],
            now=now,
            exp_offset=600,
        ),
        f"{good_auth},{good_auth}",
    ):
        resp = client.post(
            exchange_url,
            json=good_body,
            headers={"X-Curie-Connector-Proxy-Auth": bad_auth},
        )
        assert resp.status_code == 401, resp.text

    # Valid exchange -> 200, Cache-Control: no-store, verified by Verifier.verify_workload.
    ok = client.post(
        exchange_url,
        json=good_body,
        headers={"X-Curie-Connector-Proxy-Auth": good_auth},
    )
    assert ok.status_code == 200, ok.text
    assert ok.headers["cache-control"] == "no-store"
    wl_jwks = client.get("/.well-known/curie/workload/jwks.json").content
    ap_jwks = client.get("/.well-known/curie/approval/jwks.json").content
    verifier = Verifier(issuer, reg["audience"], PinnedKeys(wl_jwks, ap_jwks))
    claims = verifier.verify_workload([("X-Curie-Workload", ok.json()["workload_token"])], "mcp")
    assert claims.sub == f"urn:curie:agent:{reg['tenant_id']}:{agent['id']}"
    assert claims.aud == reg["audience"]
    assert claims.tenant_id == reg["tenant_id"]
    assert claims.act is None
    assert claims.exp - claims.iat == 300

    # Parent expiry cap (< 300s).
    capped = client.post(
        exchange_url,
        json={"caller_token": short_cct, "scope": "mcp", "aud": reg["audience"]},
        headers={"X-Curie-Connector-Proxy-Auth": good_auth},
    )
    assert capped.status_code == 200, capped.text
    capped_claims = verifier.verify_workload(
        [("X-Curie-Workload", capped.json()["workload_token"])], "mcp"
    )
    assert capped_claims.exp == now + 45

    # Admitted peer agent succeeds with its own agent UUID as subject.
    peer_ok = client.post(
        exchange_url,
        json={"caller_token": peer_cct, "scope": "mcp", "aud": reg["audience"]},
        headers={"X-Curie-Connector-Proxy-Auth": good_auth},
    )
    assert peer_ok.status_code == 200, peer_ok.text
    peer_claims = verifier.verify_workload(
        [("X-Curie-Workload", peer_ok.json()["workload_token"])], "mcp"
    )
    assert peer_claims.sub == f"urn:curie:agent:{reg['tenant_id']}:{peer['id']}"

    # Refusals: expired, bad_signature, malformed, wrong_type, wrong_audience, wrong scope, peer.
    for body, expected_code in (
        ({"caller_token": expired_cct, "scope": "mcp", "aud": reg["audience"]}, "expired"),
        ({"caller_token": bad_sig_cct, "scope": "mcp", "aud": reg["audience"]}, "bad_signature"),
        ({"caller_token": "not-a-token", "scope": "mcp", "aud": reg["audience"]}, "malformed"),
        ({"caller_token": ccr_tok, "scope": "mcp", "aud": reg["audience"]}, "wrong_type"),
        ({"caller_token": ccu_tok, "scope": "mcp", "aud": reg["audience"]}, "wrong_type"),
        (
            {
                "caller_token": cct,
                "scope": "mcp",
                "aud": f"urn:curie:connector:{reg['tenant_id']}:{uuid4()}",
            },
            "wrong_audience",
        ),
        ({"caller_token": cct, "scope": "upload", "aud": reg["audience"]}, "binding_mismatch"),
        (
            {"caller_token": stranger_cct, "scope": "mcp", "aud": reg["audience"]},
            "binding_mismatch",
        ),
    ):
        refused = client.post(
            exchange_url,
            json=body,
            headers={"X-Curie-Connector-Proxy-Auth": good_auth},
        )
        assert refused.status_code == 403, (body, refused.status_code, refused.text)
        assert refused.json()["detail"] == expected_code

    # Rotating the proxy key bumps key_generation, clears the registered public key so the old
    # proxy key fails immediately, and lets the reconciler register a fresh gen-2 public key.
    rot = client.put(
        f"/agents/{agent['id']}/connectors/billing",
        json={"proof_required": True, "rotate_proxy_key": True},
        headers=auth_headers,
    )
    assert rot.status_code == 200, rot.text
    assert rot.json()["proxy_key_generation"] == 2
    assert rot.json()["has_proxy_public_key"] is False
    assert (
        client.post(
            exchange_url,
            json=good_body,
            headers={"X-Curie-Connector-Proxy-Auth": good_auth},
        ).status_code
        == 401
    )
    rendered_v2 = client.get(
        f"/agents/{agent['id']}/versions/{ver}/connectors", params=params, headers=auth_headers
    )
    assert rendered_v2.status_code == 200, rendered_v2.text
    assert rendered_v2.json()["proxy_identities"][0]["key_generation"] == 2
    dep_v2 = next(m for m in rendered_v2.json()["manifests"] if m["kind"] == "Deployment")
    dep_v2_ann = dep_v2["spec"]["template"]["metadata"]["annotations"]
    assert dep_v2_ann["curie.dev/proxy-key-generation"] == "2"

    # Stale key_generation registration is rejected with 409.
    stale_pub = b64encode(Ed25519PrivateKey.generate().public_key().public_bytes_raw())
    assert (
        client.put(
            f"/agents/{agent['id']}/connectors/billing/proxy-key",
            json={"key_generation": 1, "proxy_public_key": stale_pub},
            headers=auth_headers,
        ).status_code
        == 409
    )

    _id_v2, proxy_key_v2 = _provision_proxy_key(
        client, auth_headers, agent["id"], rendered_v2.json()
    )
    pub_v2 = b64encode(proxy_key_v2.public_key().public_bytes_raw())
    # Re-registering the same gen-2 key is idempotent; a conflicting key for gen-2 fails with 409.
    assert (
        client.put(
            f"/agents/{agent['id']}/connectors/billing/proxy-key",
            json={"key_generation": 2, "proxy_public_key": pub_v2},
            headers=auth_headers,
        ).status_code
        == 200
    )
    assert (
        client.put(
            f"/agents/{agent['id']}/connectors/billing/proxy-key",
            json={"key_generation": 2, "proxy_public_key": stale_pub},
            headers=auth_headers,
        ).status_code
        == 409
    )

    # Gen-1 key remains rejected; gen-2 key succeeds.
    assert (
        client.post(
            exchange_url,
            json=good_body,
            headers={"X-Curie-Connector-Proxy-Auth": good_auth},
        ).status_code
        == 401
    )
    good_auth_v2 = _sign_proxy_auth(
        proxy_key_v2, issuer=issuer, tenant_id=reg["tenant_id"], connector_id=reg["id"], now=now
    )
    assert (
        client.post(
            exchange_url,
            json=good_body,
            headers={"X-Curie-Connector-Proxy-Auth": good_auth_v2},
        ).status_code
        == 200
    )

    # Disabling proof_required makes exchange refuse with 403 binding_mismatch.
    off = client.put(
        f"/agents/{agent['id']}/connectors/billing",
        json={"proof_required": False},
        headers=auth_headers,
    )
    assert off.status_code == 200
    assert (
        client.post(
            exchange_url,
            json=good_body,
            headers={"X-Curie-Connector-Proxy-Auth": good_auth_v2},
        ).status_code
        == 403
    )

    # Re-enable with external static proxy public key works too.
    ext_key = Ed25519PrivateKey.generate()
    ext_pub = b64encode(ext_key.public_key().public_bytes_raw())
    ext_upd = client.put(
        f"/agents/{agent['id']}/connectors/billing",
        json={"proof_required": True, "proxy_public_key": ext_pub},
        headers=auth_headers,
    )
    assert ext_upd.status_code == 200, ext_upd.text
    ext_auth = _sign_proxy_auth(
        ext_key, issuer=issuer, tenant_id=reg["tenant_id"], connector_id=reg["id"], now=now
    )
    assert (
        client.post(
            exchange_url,
            json=good_body,
            headers={"X-Curie-Connector-Proxy-Auth": ext_auth},
        ).status_code
        == 200
    )

    # Missing workload signing keyset -> 503 authority_unavailable.
    (proof_env["key_dir"] / "workload" / "keyset.json").unlink()
    unavail = client.post(
        exchange_url,
        json=good_body,
        headers={"X-Curie-Connector-Proxy-Auth": ext_auth},
    )
    assert unavail.status_code == 503
    assert unavail.json() == {"detail": "authority_unavailable"}


def test_exchange_refuses_cross_tenant_registration_and_caller(
    client: TestClient,
    auth_headers: dict[str, str],
    clean_db: None,
    proof_env: dict[str, Path],
) -> None:
    """Exchange rejects cross-tenant registration claims, audiences, and callers."""
    agent_a = _create_agent(client, auth_headers, "acme-tenant-a")
    connectors_yaml = (
        "connectors:\n"
        "  billing:\n"
        "    image: acme/billing:1.0\n"
        "    admits: [self, acme-tenant-b]\n"
        "    workload_proof_verification: true\n"
    )
    ver_a = _upload_bundle(client, auth_headers, agent_a["id"], connectors_yaml)
    upd_a = client.put(
        f"/agents/{agent_a['id']}/connectors/billing",
        json={"proof_required": True},
        headers=auth_headers,
    )
    assert upd_a.status_code == 200, upd_a.text
    reg_a = upd_a.json()
    params = {"release": "acme-rel", "namespace": "acme-ns", "app_name": "curie"}
    rendered_a = client.get(
        f"/agents/{agent_a['id']}/versions/{ver_a}/connectors",
        params=params,
        headers=auth_headers,
    )
    assert rendered_a.status_code == 200, rendered_a.text
    _id_a, proxy_key_a = _provision_proxy_key(
        client, auth_headers, agent_a["id"], rendered_a.json()
    )

    other_tenant_id = str(uuid4())
    other_agent_id = str(uuid4())
    other_reg_id = str(uuid4())
    proxy_key_b = Ed25519PrivateKey.generate()
    proxy_pub_b = b64encode(proxy_key_b.public_key().public_bytes_raw())

    async def _seed_other_tenant() -> None:
        engine = create_async_engine(get_settings().database_url)
        try:
            async with engine.begin() as conn:
                await conn.execute(
                    text(
                        "INSERT INTO curie.tenants (id, deployment_id, status) "
                        "VALUES (:id, :dep, 'active')"
                    ),
                    {"id": other_tenant_id, "dep": f"cross-tenant-{other_tenant_id}"},
                )
                await conn.execute(
                    text(
                        "INSERT INTO curie.agents (id, tenant_id, name) "
                        "VALUES (:id, :tenant_id, :name)"
                    ),
                    {"id": other_agent_id, "tenant_id": other_tenant_id, "name": "acme-tenant-b"},
                )
                await conn.execute(
                    text(
                        "INSERT INTO curie.hosted_connector_registrations "
                        "(id, tenant_id, agent_id, connector, proof_required, "
                        "proxy_public_key, admitted_agents) "
                        "VALUES (:id, :tenant_id, :agent_id, 'billing', true, "
                        ":pub, CAST(:admitted AS jsonb))"
                    ),
                    {
                        "id": other_reg_id,
                        "tenant_id": other_tenant_id,
                        "agent_id": other_agent_id,
                        "pub": proxy_pub_b,
                        "admitted": json.dumps(["acme-tenant-b"]),
                    },
                )
        finally:
            await engine.dispose()

    async def _cleanup_other_tenant() -> None:
        engine = create_async_engine(get_settings().database_url)
        try:
            async with engine.begin() as conn:
                await conn.execute(
                    text("DELETE FROM curie.hosted_connector_registrations WHERE tenant_id = :t"),
                    {"t": other_tenant_id},
                )
                await conn.execute(
                    text("DELETE FROM curie.agents WHERE tenant_id = :t"),
                    {"t": other_tenant_id},
                )
                await conn.execute(
                    text("DELETE FROM curie.tenants WHERE id = :t"),
                    {"t": other_tenant_id},
                )
        finally:
            await engine.dispose()

    asyncio.run(_seed_other_tenant())
    try:
        issuer = ConnectorProofSigner(Settings()).issuer
        now = int(time.time())
        exchange_url = "https://testserver/v1/connector-proofs/exchange"
        aud_a = reg_a["audience"]
        aud_b = f"urn:curie:connector:{other_tenant_id}:{other_reg_id}"
        cct_a = caller_token.mint(_CALLER_SEED, agent="acme-tenant-a", exp=now + 120)
        cct_b = caller_token.mint(_CALLER_SEED, agent="acme-tenant-b", exp=now + 120)

        auth_a = _sign_proxy_auth(
            proxy_key_a,
            issuer=issuer,
            tenant_id=reg_a["tenant_id"],
            connector_id=reg_a["id"],
            now=now,
        )
        auth_b = _sign_proxy_auth(
            proxy_key_b,
            issuer=issuer,
            tenant_id=other_tenant_id,
            connector_id=other_reg_id,
            now=now,
        )

        # Positive control: Tenant B's own proxy + Tenant B's own caller succeeds.
        ok_b = client.post(
            exchange_url,
            json={"caller_token": cct_b, "scope": "mcp", "aud": aud_b},
            headers={"X-Curie-Connector-Proxy-Auth": auth_b},
        )
        assert ok_b.status_code == 200, ok_b.text

        # (1) Proxy A requesting Tenant B's audience -> 403 wrong_audience.
        cross_aud = client.post(
            exchange_url,
            json={"caller_token": cct_a, "scope": "mcp", "aud": aud_b},
            headers={"X-Curie-Connector-Proxy-Auth": auth_a},
        )
        assert cross_aud.status_code == 403, cross_aud.text
        assert cross_aud.json() == {"detail": "wrong_audience"}

        # (2) Proxy A claiming Tenant A + Tenant B's connector_id -> 401 invalid_proxy_auth.
        mismatched_a = _sign_proxy_auth(
            proxy_key_a,
            issuer=issuer,
            tenant_id=reg_a["tenant_id"],
            connector_id=other_reg_id,
            now=now,
        )
        assert (
            client.post(
                exchange_url,
                json={"caller_token": cct_a, "scope": "mcp", "aud": aud_b},
                headers={"X-Curie-Connector-Proxy-Auth": mismatched_a},
            ).status_code
            == 401
        )

        # (3) Proxy B claiming Tenant A's tenant_id with Tenant B's connector_id -> 401.
        mismatched_b = _sign_proxy_auth(
            proxy_key_b,
            issuer=issuer,
            tenant_id=reg_a["tenant_id"],
            connector_id=other_reg_id,
            now=now,
        )
        assert (
            client.post(
                exchange_url,
                json={"caller_token": cct_b, "scope": "mcp", "aud": aud_b},
                headers={"X-Curie-Connector-Proxy-Auth": mismatched_b},
            ).status_code
            == 401
        )

        # (4) Proxy A presenting a caller token for Tenant B's agent (even though
        # acme-tenant-b is named in Tenant A's admitted_agents!) -> 403 binding_mismatch.
        cross_caller = client.post(
            exchange_url,
            json={"caller_token": cct_b, "scope": "mcp", "aud": aud_a},
            headers={"X-Curie-Connector-Proxy-Auth": auth_a},
        )
        assert cross_caller.status_code == 403, cross_caller.text
        assert cross_caller.json() == {"detail": "binding_mismatch"}
    finally:
        asyncio.run(_cleanup_other_tenant())


def test_dual_https_api_listener_serves_jwks_and_proxy_exchange_end_to_end(
    tmp_path: Path,
    client: TestClient,
    auth_headers: dict[str, str],
    clean_db: None,
    proof_env: dict[str, Path],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Real proxy + real strict HTTPS API server + OnlineKeys + Verifier.verify_workload.

    Also verifies that the plain HTTP listener refuses ``/v1/connector-proofs/exchange``
    (even with valid proxy auth and spoofed ``X-Forwarded-Proto: https``).
    """
    from curie_api.__main__ import serve_dual

    ca_file, cert_file, key_file = _make_tls_bundle(tmp_path)
    agent = _create_agent(client, auth_headers, "acme-tls")
    connectors_yaml = (
        "connectors:\n"
        "  billing:\n"
        "    image: acme/billing:1.0\n"
        "    workload_proof_verification: true\n"
    )
    ver = _upload_bundle(client, auth_headers, agent["id"], connectors_yaml)
    upd = client.put(
        f"/agents/{agent['id']}/connectors/billing",
        json={"proof_required": True},
        headers=auth_headers,
    )
    assert upd.status_code == 200
    reg = upd.json()
    params = {"release": "acme-rel", "namespace": "acme-ns", "app_name": "curie"}
    rendered = client.get(
        f"/agents/{agent['id']}/versions/{ver}/connectors", params=params, headers=auth_headers
    )
    assert rendered.status_code == 200
    identity_doc, proxy_key = _provision_proxy_key(
        client, auth_headers, agent["id"], rendered.json()
    )
    identity_file = tmp_path / "identity.json"
    identity_file.write_text(json.dumps(identity_doc), encoding="utf-8")
    issuer = ConnectorProofSigner(Settings()).issuer

    async def run() -> None:
        import socket

        def _free_port() -> int:
            with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
                s.bind(("127.0.0.1", 0))
                return int(s.getsockname()[1])

        http_port = _free_port()
        https_port = _free_port()
        stop = asyncio.Event()
        ready = asyncio.Event()
        api_app = create_app()
        server_task = asyncio.create_task(
            serve_dual(
                api_app,
                host="127.0.0.1",
                port=http_port,
                tls_port=https_port,
                tls_certfile=str(cert_file),
                tls_keyfile=str(key_file),
                stop_event=stop,
                ready_event=ready,
            )
        )
        try:
            await asyncio.wait_for(ready.wait(), timeout=10.0)
            now = int(time.time())
            cct = caller_token.mint(_CALLER_SEED, agent="acme-tls", exp=now + 120)
            valid_proxy_auth = _sign_proxy_auth(
                proxy_key,
                issuer=issuer,
                tenant_id=reg["tenant_id"],
                connector_id=reg["id"],
                now=now,
            )

            # Plain HTTP listener MUST refuse /v1/connector-proofs/exchange even with valid
            # proxy auth and spoofed X-Forwarded-Proto: https.
            async with httpx.AsyncClient() as plain_hc:
                plain_resp = await plain_hc.post(
                    f"http://127.0.0.1:{http_port}/v1/connector-proofs/exchange",
                    json={"caller_token": cct, "scope": "mcp", "aud": reg["audience"]},
                    headers={
                        "X-Curie-Connector-Proxy-Auth": valid_proxy_auth,
                        "X-Forwarded-Proto": "https",
                        "Forwarded": "proto=https",
                    },
                )
                assert plain_resp.status_code == 403, plain_resp.text
                assert plain_resp.json() == {"detail": "https_required"}
                assert plain_resp.headers["cache-control"] == "no-store"

            # Confirm HTTPS JWKS endpoint responds with strict TLS.
            ssl_ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
            ssl_ctx.minimum_version = ssl.TLSVersion.TLSv1_2
            ssl_ctx.verify_flags |= ssl.VERIFY_X509_STRICT
            ssl_ctx.load_verify_locations(cafile=str(ca_file))
            jwks_origin = f"https://localhost:{https_port}"
            async with httpx.AsyncClient(verify=ssl_ctx) as hc:
                resp = await hc.get(f"{jwks_origin}/.well-known/curie/workload/jwks.json")
                assert resp.status_code == 200

            keys = OnlineKeys(jwks_origin, ca_file.read_bytes())
            verifier = Verifier(issuer, reg["audience"], keys)
            verified_calls: list[dict[str, Any]] = []

            async def handle_upstream(request: web.Request) -> web.Response:
                # OnlineKeys uses synchronous urllib, so run it off the loop serving uvicorn.
                claims = await asyncio.to_thread(
                    verifier.verify_workload, list(request.headers.items()), "mcp"
                )
                verified_calls.append(
                    {
                        "sub": claims.sub,
                        "aud": claims.aud,
                        "tenant_id": claims.tenant_id,
                        "authorization": request.headers.get("Authorization"),
                    }
                )
                return web.json_response({"jsonrpc": "2.0", "id": 1, "result": {"verified": True}})

            upstream_app = web.Application()
            upstream_app.router.add_route("*", "/{tail:.*}", handle_upstream)

            async with TestServer(upstream_app) as upstream_srv:
                proxy_cfg = proxy_server.ProxyConfig.from_env(
                    {
                        proxy_server.LISTEN_PORT_ENV: "8480",
                        proxy_server.UPSTREAM_PORT_ENV: str(upstream_srv.port),
                        proxy_server.PUBLIC_KEYS_ENV: _CALLER_PUBLIC,
                        proxy_server.ADMITS_ENV: '["acme-tls"]',
                        proxy_server.CONNECTOR_ENV: "billing",
                        proxy_server.PROOF_REQUIRED_ENV: "true",
                        proxy_server.PROOF_ISSUER_ENV: issuer,
                        proxy_server.PROOF_AUDIENCE_ENV: reg["audience"],
                        proxy_server.PROOF_EXCHANGE_URL_ENV: (
                            f"{jwks_origin}/v1/connector-proofs/exchange"
                        ),
                        proxy_server.PROOF_CA_FILE_ENV: str(ca_file),
                        proxy_server.PROOF_IDENTITY_FILE_ENV: str(identity_file),
                    }
                )
                async with TestServer(
                    proxy_server.make_app(proxy_cfg, clock=lambda: float(now))
                ) as proxy_srv:
                    async with aiohttp.ClientSession() as hc:
                        async with hc.post(
                            proxy_srv.make_url("/mcp"),
                            headers={
                                caller.HEADER: cct,
                                "Authorization": "Bearer upstream-provider-token",
                                "Content-Type": "application/json",
                            },
                            data=_MCP_CALL,
                        ) as resp:
                            assert resp.status == 200
                            assert await resp.json() == {
                                "jsonrpc": "2.0",
                                "id": 1,
                                "result": {"verified": True},
                            }
            assert verified_calls == [
                {
                    "sub": f"urn:curie:agent:{reg['tenant_id']}:{agent['id']}",
                    "aud": reg["audience"],
                    "tenant_id": reg["tenant_id"],
                    "authorization": "Bearer upstream-provider-token",
                }
            ]
        finally:
            stop.set()
            await asyncio.wait_for(server_task, timeout=10)

    asyncio.run(run())


def test_route_approval_proof_needs_connector_proof_and_a_hosted_connector(
    client: TestClient,
    auth_headers: dict[str, str],
    clean_db: None,
    proof_env: dict[str, Path],
) -> None:
    """ADR 0297 run 4: a flagged tool renders only on a hosted, proof-required connector."""
    agent = _create_agent(client, auth_headers, "acme-flagged")
    connectors_yaml = (
        "connectors:\n"
        "  billing:\n"
        "    image: acme/billing:1.0\n"
        "    workload_proof_verification: true\n"
        "  remote:\n"
        "    url: https://remote.example.com/mcp\n"
    )
    ver = _upload_bundle(client, auth_headers, agent["id"], connectors_yaml)
    params = {"release": "acme-rel", "namespace": "acme-ns", "app_name": "curie"}
    render_url = f"/agents/{agent['id']}/versions/{ver}/connectors"

    def flag(tool: str) -> None:
        patched = client.patch(
            f"/agents/{agent['id']}",
            json={
                "approval_routes": {
                    "gate": {
                        "resolution": {"kind": "slack", "address": "C0EXAMPLEGATE"},
                        "proof_required_tools": [tool],
                    }
                }
            },
            headers=auth_headers,
        )
        assert patched.status_code == 200, patched.text

    flag("mcp__billing__charge")
    unenforced = client.get(render_url, params=params, headers=auth_headers)
    assert unenforced.status_code == 422, unenforced.text
    assert "connector_approval_proof_unenforceable" in unenforced.json()["detail"]

    upd = client.put(
        f"/agents/{agent['id']}/connectors/billing",
        json={"proof_required": True},
        headers=auth_headers,
    )
    assert upd.status_code == 200, upd.text
    # With connector proof on, the next check is the bundle's own gate
    # coverage (plugin-format), which this ungated fixture bundle fails.
    rendered = client.get(render_url, params=params, headers=auth_headers)
    assert rendered.status_code == 422, rendered.text
    assert "connector_approval_proof_ungated" in rendered.json()["detail"]

    flag("mcp__remote__charge")
    remote = client.get(render_url, params=params, headers=auth_headers)
    assert remote.status_code == 422, remote.text
    assert "remote connector" in remote.json()["detail"]
