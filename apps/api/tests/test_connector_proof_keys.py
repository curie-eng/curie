import json
import logging
import time
from collections.abc import Iterator
from pathlib import Path
from uuid import UUID, uuid4

import pytest
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from cryptography.hazmat.primitives.serialization import Encoding, NoEncryption, PrivateFormat
from curie_api.channel_token import CHANNEL_ENQUEUE_SCOPE, mint
from curie_api.config import Settings, get_settings
from curie_api.connector_proofs import (
    ConnectorProofSigner,
    connector_proof_issuer,
    installation_proof_issuer,
)
from curie_api.main import create_app
from curie_connector_auth import PinnedKeys, Policy, ProofRefused, Verifier
from curie_connector_auth._wire import Principal, b64encode
from curie_connector_auth.replay import InMemoryReplayStore
from fastapi.testclient import TestClient

TENANT = UUID("11111111-1111-4111-8111-111111111111")
AUDIENCE = f"urn:curie:connector:{TENANT}:22222222-2222-4222-8222-222222222222"
SUBJECT = f"urn:curie:agent:{TENANT}:33333333-3333-4333-8333-333333333333"
DIGEST = "a" * 64
PATH = "/.well-known/curie/{}/jwks.json"


def write_keys(
    root: Path, profile: str, active: Ed25519PrivateKey, *overlap: Ed25519PrivateKey
) -> None:
    directory = root / profile
    directory.mkdir(exist_ok=True)
    pem = active.private_bytes(Encoding.PEM, PrivateFormat.PKCS8, NoEncryption())
    record = {
        "active_private_key_pem": pem.decode(),
        "overlap_public_keys": [b64encode(k.public_key().public_bytes_raw()) for k in overlap],
    }
    (directory / "keyset.json").write_text(json.dumps(record))


@pytest.fixture
def install(tmp_path, monkeypatch) -> Iterator[tuple[ConnectorProofSigner, TestClient]]:
    monkeypatch.setenv("CURIE_INSTALLATION_ID", "fixture-installation")
    monkeypatch.setenv("CURIE_CONNECTOR_PROOF_KEY_DIR", str(tmp_path))
    get_settings.cache_clear()
    write_keys(tmp_path, "workload", Ed25519PrivateKey.generate())
    write_keys(tmp_path, "approval", Ed25519PrivateKey.generate())
    try:
        yield ConnectorProofSigner(Settings()), TestClient(create_app())
    finally:
        get_settings.cache_clear()


def receiver(signer, api):
    workload = api.get(PATH.format("workload"))
    approval = api.get(PATH.format("approval"))
    assert workload.status_code == approval.status_code == 200
    assert workload.headers["Cache-Control"] == approval.headers["Cache-Control"] == "no-store"
    for response in (workload, approval):
        for key in response.json()["keys"]:
            assert set(key) == {"kty", "crv", "alg", "use", "kid", "x"}
            assert (key["kty"], key["crv"], key["alg"], key["use"]) == (
                "OKP",
                "Ed25519",
                "EdDSA",
                "sig",
            )
    return Verifier(signer.issuer, AUDIENCE, PinnedKeys(workload.content, approval.content))


def mint_workload(signer):
    return signer.mint_workload(tenant_id=TENANT, audience=AUDIENCE, subject=SUBJECT, scope="mcp")


@pytest.mark.parametrize("profile", ["workload", "approval"])
def test_public_jwks_ignores_channel_token(install, profile):
    _, api = install
    token = mint(
        get_settings().api_key,
        channel_id=str(uuid4()),
        generation=1,
        scope=CHANNEL_ENQUEUE_SCOPE,
        exp=int(time.time()) + 60,
    )
    path = PATH.format(profile)
    anonymous = api.get(path)
    presented = api.get(path, headers={"X-API-Key": token})

    assert anonymous.status_code == presented.status_code == 200
    assert anonymous.json() == presented.json()


def test_signed_workload_and_approval_round_trip(install):
    signer, api = install
    verifier = receiver(signer, api)
    parent_exp = int(time.time()) + 40
    workload = signer.mint_workload(
        tenant_id=TENANT, audience=AUDIENCE, subject=SUBJECT, scope="mcp", parent_exp=parent_exp
    )
    claims = verifier.verify_workload([("X-Curie-Workload", workload.token)], "mcp")
    assert claims.exp == workload.expires_at == parent_exp
    assert (claims.sub, claims.act, claims.jti) == (SUBJECT, None, str(workload.nonce))

    principal = Principal("oidc", "https://identity.example.com", "approver")
    requester = Principal("slack", principal.issuer, "requester")
    approval_id = uuid4()
    approved_at = int(time.time()) - 360
    approval = signer.mint_approval(
        tenant_id=TENANT,
        audience=AUDIENCE,
        subject=SUBJECT,
        approval_id=approval_id,
        approved_at=approved_at,
        tool="write",
        args_sha256=DIGEST,
        approver=principal,
        requester=requester,
        source_revision="revision-one",
    )
    policy = Policy(frozenset({"oidc"}), True, "revision-one")
    replay = InMemoryReplayStore()
    headers = [("X-Curie-Approval", approval.token)]
    with pytest.raises(ProofRefused, match="digest_mismatch"):
        verifier.consume_approval(headers, claims, "write", "b" * 64, policy, replay)
    proof = verifier.consume_approval(headers, claims, "write", DIGEST, policy, replay)
    assert proof.approver == principal
    assert proof.requester == requester
    assert proof.approved_at == approved_at
    assert proof.approval_id == str(approval_id)
    assert proof.source_ack.source_revision == "revision-one"
    assert proof.exp - proof.iat == 60
    with pytest.raises(ProofRefused, match="replay"):
        verifier.consume_approval(headers, claims, "write", DIGEST, policy, replay)
    with pytest.raises(ProofRefused, match="wrong_type"):
        verifier.verify_workload([("X-Curie-Workload", approval.token)], "mcp")
    with pytest.raises(ProofRefused, match="wrong_type"):
        verifier.consume_approval(
            [("X-Curie-Approval", workload.token)], claims, "write", DIGEST, policy, replay
        )


def test_peer_upload_binds_caller_and_actual_bytes(install, caplog):
    signer, api = install
    verifier = receiver(signer, api)
    signed = signer.mint_workload(
        tenant_id=TENANT,
        audience=AUDIENCE,
        subject=AUDIENCE,
        origin_agent=SUBJECT,
        scope="upload",
        body_sha256=DIGEST,
    )
    headers = [("x-curie-workload", signed.token)]
    proof = verifier.verify_workload(headers, "upload", DIGEST)
    assert proof.act.sub == SUBJECT
    assert proof.body_sha256 == DIGEST

    with caplog.at_level(logging.INFO, logger="curie_connector_auth"):
        with pytest.raises(ProofRefused, match="digest_mismatch"):
            verifier.verify_workload(headers, "upload", "b" * 64)
    records = [r for r in caplog.records if r.message == "connector_proof_refused"]
    assert len(records) == 1
    assert (records[0].code, records[0].expected_profile) == ("digest_mismatch", "workload")
    assert UUID(records[0].request_id).version == 4
    assert signed.token not in str(records[0].__dict__)


def test_staged_overlap_and_retirement(install, tmp_path):
    signer, api = install
    old = Ed25519PrivateKey.generate()
    new = Ed25519PrivateKey.generate()
    write_keys(tmp_path, "workload", old)
    old_token = [("X-Curie-Workload", mint_workload(signer).token)]
    old_receiver = receiver(signer, api)
    write_keys(tmp_path, "workload", old, new)
    overlap_receiver = receiver(signer, api)
    old_receiver.verify_workload([("X-Curie-Workload", mint_workload(signer).token)], "mcp")
    write_keys(tmp_path, "workload", new, old)
    new_token = [("X-Curie-Workload", mint_workload(signer).token)]
    overlap_receiver.verify_workload(old_token, "mcp")
    overlap_receiver.verify_workload(new_token, "mcp")
    with pytest.raises(ProofRefused, match="unknown_key"):
        old_receiver.verify_workload(new_token, "mcp")
    write_keys(tmp_path, "workload", new)
    retired_receiver = receiver(signer, api)
    retired_receiver.verify_workload(new_token, "mcp")
    with pytest.raises(ProofRefused, match="unknown_key"):
        retired_receiver.verify_workload(old_token, "mcp")


def test_shared_signing_key_refuses_both_endpoints_and_signing(install, tmp_path):
    signer, api = install
    shared = Ed25519PrivateKey.generate()
    write_keys(tmp_path, "workload", shared)
    write_keys(tmp_path, "approval", Ed25519PrivateKey.generate(), shared)
    for profile in ("workload", "approval"):
        response = api.get(PATH.format(profile))
        assert response.status_code == 503
        assert response.json() == {"detail": "authority_unavailable"}
    with pytest.raises(ProofRefused, match="authority_unavailable"):
        mint_workload(signer)


@pytest.mark.parametrize("header", ["X-Curie-Workload", "X-Curie-Approval"])
def test_repeat_and_joined_proof_headers_refused(install, header):
    signer, api = install
    verifier = receiver(signer, api)
    token = mint_workload(signer).token
    headers = [("X-Curie-Workload", token)]
    if header == "X-Curie-Approval":
        headers.append((header, token))
    with pytest.raises(ProofRefused, match="malformed"):
        verifier.verify_workload([*headers, (header.lower(), token)], "mcp")
    if header == "X-Curie-Approval":
        with pytest.raises(ProofRefused, match="malformed"):
            verifier.verify_workload([headers[0], (header, f"{token},{token}")], "mcp")
    else:
        with pytest.raises(ProofRefused, match="malformed"):
            verifier.verify_workload([(header, f"{token},{token}")], "mcp")
    assert verifier.verify_workload(headers, "mcp").sub == SUBJECT


def test_missing_and_corrupt_keyset_fail_closed(install, tmp_path):
    signer, api = install
    path = tmp_path / "approval" / "keyset.json"
    original = path.read_bytes()
    path.unlink()
    assert api.get(PATH.format("approval")).status_code == 503
    path.write_bytes(b'{"active_private_key_pem": "broken PEM", "overlap_public_keys": []}')
    assert api.get(PATH.format("approval")).status_code == 503
    path.write_bytes(original)
    assert (
        receiver(signer, api)
        .verify_workload([("X-Curie-Workload", mint_workload(signer).token)], "mcp")
        .sub
        == SUBJECT
    )


@pytest.mark.parametrize("installation", ["", " \t"])
def test_signing_without_an_installation_fails_closed(install, monkeypatch, installation):
    monkeypatch.setenv("CURIE_INSTALLATION_ID", installation)
    signer = ConnectorProofSigner(Settings())
    with pytest.raises(ProofRefused, match="^authority_unavailable$"):
        mint_workload(signer)


def test_installation_proof_issuer_prefers_explicit_then_derives_from_installation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("CURIE_CONNECTOR_PROOF_ISSUER", raising=False)
    monkeypatch.setenv("CURIE_INSTALLATION_ID", "proof-install")
    derived = installation_proof_issuer(Settings())
    assert derived == connector_proof_issuer("proof-install")
    assert derived.startswith("urn:curie:installation:")
    assert str(UUID(derived.removeprefix("urn:curie:installation:"))) in derived
    explicit = "urn:curie:installation:77e53a16-9c60-4abe-8e71-55d0aff41a57"
    monkeypatch.setenv("CURIE_CONNECTOR_PROOF_ISSUER", explicit)
    assert installation_proof_issuer(Settings()) == explicit
    monkeypatch.delenv("CURIE_CONNECTOR_PROOF_ISSUER")
    monkeypatch.setenv("CURIE_INSTALLATION_ID", "")
    assert installation_proof_issuer(Settings()) == ""
