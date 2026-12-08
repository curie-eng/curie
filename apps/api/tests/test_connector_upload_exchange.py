"""ADR 0297 run 2b: the proof exchange signs upload workload tokens bound to a body digest."""

from __future__ import annotations

import hashlib
import json
import time
from uuid import uuid4

import pytest
import redis
from channel_protocol import scoped_conversation_id
from curie_api.config import Settings, get_settings
from curie_api.connector_proofs import ConnectorProofSigner, verify_upload_token
from curie_connector_auth import PinnedKeys, ProofRefused, Verifier
from curie_internal.keyspace import sandbox_route_key, watched_turns_key
from curie_worker import caller_token
from fastapi.testclient import TestClient

from apps.api.tests.test_connector_workload_exchange import (
    _CALLER_PUBLIC,
    _CALLER_SEED,
    _OTHER_CALLER_SEED,
    _create_agent,
    _provision_proxy_key,
    _sign_proxy_auth,
    _upload_bundle,
    proof_env,  # noqa: F401 - pytest fixture
)

_EXCHANGE_URL = "https://testserver/v1/connector-proofs/exchange"
_BODY = b"--acme\r\nContent-Disposition: form-data; name=file\r\n\r\nid,amount\r\n--acme--\r\n"


def test_verify_upload_token_binds_the_connector_and_refuses_other_token_types() -> None:
    now = int(time.time())
    ccu = caller_token.mint_upload(
        _CALLER_SEED, agent="acme-dev", connector="billing", exp=now + 60
    )
    verified = verify_upload_token((_CALLER_PUBLIC,), ccu, connector="billing", now=now)
    assert (verified.agent, verified.exp) == ("acme-dev", now + 60)

    refusals = (
        (ccu, "ledger", "binding_mismatch"),
        (caller_token.mint(_CALLER_SEED, agent="acme-dev", exp=now + 60), "billing", "wrong_type"),
        (
            caller_token.mint_route(
                _CALLER_SEED, agent="acme-dev", connector="billing", exp=now + 60
            ),
            "billing",
            "wrong_type",
        ),
        (
            caller_token.mint_upload(
                _CALLER_SEED, agent="acme-dev", connector="billing", exp=now - 1
            ),
            "billing",
            "expired",
        ),
        (
            caller_token.mint_upload(
                _OTHER_CALLER_SEED, agent="acme-dev", connector="billing", exp=now + 60
            ),
            "billing",
            "bad_signature",
        ),
        ("ccu.not-a-token", "billing", "malformed"),
    )
    for token, connector, code in refusals:
        with pytest.raises(ProofRefused) as refused:
            verify_upload_token((_CALLER_PUBLIC,), token, connector=connector, now=now)
        assert refused.value.code == code, (token, connector)


@pytest.mark.usefixtures("clean_db", "proof_env")
def test_exchange_signs_an_upload_token_bound_to_the_spooled_body(
    client: TestClient, auth_headers: dict[str, str]
) -> None:
    agent = _create_agent(client, auth_headers, "acme-dev")
    _create_agent(client, auth_headers, "acme-stranger")
    ver = _upload_bundle(
        client,
        auth_headers,
        agent["id"],
        "connectors:\n"
        "  billing:\n"
        "    image: acme/billing:1.0\n"
        "    workload_proof_verification: true\n",
    )
    reg = client.put(
        f"/agents/{agent['id']}/connectors/billing",
        json={"proof_required": True},
        headers=auth_headers,
    ).json()
    rendered = client.get(
        f"/agents/{agent['id']}/versions/{ver}/connectors",
        params={"release": "acme-rel", "namespace": "acme-ns", "app_name": "curie"},
        headers=auth_headers,
    )
    assert rendered.status_code == 200, rendered.text
    _identity, proxy_key = _provision_proxy_key(client, auth_headers, agent["id"], rendered.json())
    issuer = ConnectorProofSigner(Settings()).issuer
    now = int(time.time())
    headers = {
        "X-Curie-Connector-Proxy-Auth": _sign_proxy_auth(
            proxy_key, issuer=issuer, tenant_id=reg["tenant_id"], connector_id=reg["id"], now=now
        )
    }
    digest = hashlib.sha256(_BODY).hexdigest()
    ccu = caller_token.mint_upload(
        _CALLER_SEED, agent="acme-dev", connector="billing", exp=now + 3600
    )

    ok = client.post(
        _EXCHANGE_URL,
        json={
            "caller_token": ccu,
            "scope": "upload",
            "aud": reg["audience"],
            "body_sha256": digest,
        },
        headers=headers,
    )
    assert ok.status_code == 200, ok.text
    assert ok.headers["cache-control"] == "no-store"
    verifier = Verifier(
        issuer,
        reg["audience"],
        PinnedKeys(
            client.get("/.well-known/curie/workload/jwks.json").content,
            client.get("/.well-known/curie/approval/jwks.json").content,
        ),
    )
    token = [("X-Curie-Workload", ok.json()["workload_token"])]
    claims = verifier.verify_workload(token, "upload", body_sha256=digest)
    assert claims.scope == "upload"
    assert claims.body_sha256 == digest
    assert claims.sub == f"urn:curie:agent:{reg['tenant_id']}:{agent['id']}"
    assert claims.act is None
    assert claims.exp - claims.iat == 300
    for scope, body_sha256, code in (
        ("upload", hashlib.sha256(_BODY + b"!").hexdigest(), "digest_mismatch"),
        ("mcp", None, "binding_mismatch"),
    ):
        with pytest.raises(ProofRefused) as refused:
            verifier.verify_workload(token, scope, body_sha256=body_sha256)  # type: ignore[arg-type]
        assert refused.value.code == code

    stranger_ccu = caller_token.mint_upload(
        _CALLER_SEED, agent="acme-stranger", connector="billing", exp=now + 60
    )
    other_connector_ccu = caller_token.mint_upload(
        _CALLER_SEED, agent="acme-dev", connector="ledger", exp=now + 60
    )
    expired_ccu = caller_token.mint_upload(
        _CALLER_SEED, agent="acme-dev", connector="billing", exp=now - 10
    )
    cct = caller_token.mint(_CALLER_SEED, agent="acme-dev", exp=now + 60)
    aud = reg["audience"]
    for body, code in (
        ({"caller_token": ccu, "scope": "upload", "aud": aud}, "binding_mismatch"),
        (
            {"caller_token": ccu, "scope": "mcp", "aud": aud, "body_sha256": digest},
            "binding_mismatch",
        ),
        ({"caller_token": ccu, "scope": "mcp", "aud": aud}, "wrong_type"),
        (
            {"caller_token": cct, "scope": "upload", "aud": aud, "body_sha256": digest},
            "wrong_type",
        ),
        (
            {"caller_token": stranger_ccu, "scope": "upload", "aud": aud, "body_sha256": digest},
            "binding_mismatch",
        ),
        (
            {
                "caller_token": other_connector_ccu,
                "scope": "upload",
                "aud": aud,
                "body_sha256": digest,
            },
            "binding_mismatch",
        ),
        (
            {"caller_token": expired_ccu, "scope": "upload", "aud": aud, "body_sha256": digest},
            "expired",
        ),
        (
            {
                "caller_token": ccu,
                "scope": "upload",
                "aud": f"urn:curie:connector:{reg['tenant_id']}:{uuid4()}",
                "body_sha256": digest,
            },
            "wrong_audience",
        ),
    ):
        refused = client.post(_EXCHANGE_URL, json=body, headers=headers)
        assert refused.status_code == 403, (body, refused.text)
        assert refused.json()["detail"] == code, body

    for malformed in (digest.upper(), digest[:-1], f"{digest}0"):
        bad = client.post(
            _EXCHANGE_URL,
            json={"caller_token": ccu, "scope": "upload", "aud": aud, "body_sha256": malformed},
            headers=headers,
        )
        assert bad.status_code == 422, bad.text

    settings = get_settings()
    claim_name = f"attachment-{uuid4().hex[:16]}"
    event_id = str(uuid4())
    thread = scoped_conversation_id("slack", "C0EXAMPLE1", event_id)
    watches = watched_turns_key(settings.worker_key_prefix)
    route = sandbox_route_key(settings.attachment_sandbox_key_prefix, thread)
    lease_key = f"{watches}:test-lease:{event_id}"
    owner = "test-owner"
    watch = {"thread_key": thread, "event_id": event_id, "owner": owner, "lease_key": lease_key}
    inbound_bytes = b"original attachment fixture"
    inbound_digest = hashlib.sha256(inbound_bytes).hexdigest()
    append = client.post(
        "/v1/internal/thread-attachments/append",
        headers={"X-Curie-Worker-Token": settings.internal_worker_token},
        json={
            "agent_id": agent["id"],
            "thread_key": thread,
            "event_id": event_id,
            "refs": [
                {
                    "file_id": "FEXAMPLE1",
                    "ordinal": 0,
                    "name": "fixture.txt",
                    "disk_name": "fixture.txt",
                    "size_bytes": len(inbound_bytes),
                    "sha256": inbound_digest,
                    "route_kind": "slack",
                    "route_identity": "default",
                }
            ],
        },
    )
    assert append.status_code == 200, append.text
    claim_token = caller_token.mint_upload(
        _CALLER_SEED, agent="acme-dev", connector="billing", exp=now + 60, claim=claim_name
    )
    request = {
        "caller_token": claim_token,
        "scope": "attachment_upload",
        "aud": aud,
        "body_sha256": inbound_digest,
    }
    with redis.Redis.from_url(settings.valkey_dsn()) as valkey:
        try:
            valkey.hset(watches, claim_name, json.dumps(watch))
            valkey.set(lease_key, owner, ex=60)
            valkey.set(route, json.dumps({"state": "live", "claim_name": claim_name}), ex=60)
            for wrong_scope in (
                {**request, "caller_token": ccu},
                {**request, "scope": "upload"},
            ):
                refused = client.post(_EXCHANGE_URL, json=wrong_scope, headers=headers)
                assert refused.status_code == 403, refused.text
                assert refused.json() == {"detail": "binding_mismatch"}
            verified = client.post(_EXCHANGE_URL, json=request, headers=headers)
            assert verified.status_code == 200, verified.text
            workload = [("X-Curie-Workload", verified.json()["workload_token"])]
            assert (
                verifier.verify_workload(workload, "attachment_upload", inbound_digest).sub
                == claims.sub
            )
            with pytest.raises(ProofRefused, match="binding_mismatch"):
                verifier.verify_workload(token, "attachment_upload", digest)
            for payload in (b"unrecorded output", inbound_bytes + b" changed"):
                wrong = hashlib.sha256(payload).hexdigest()
                refused = client.post(
                    _EXCHANGE_URL, json={**request, "body_sha256": wrong}, headers=headers
                )
                assert refused.status_code == 403, refused.text
                assert refused.json() == {"detail": "binding_mismatch"}

            valkey.hset(watches, claim_name, json.dumps({**watch, "event_id": str(uuid4())}))
            stale = client.post(_EXCHANGE_URL, json=request, headers=headers)
            assert stale.status_code == 403, stale.text
            valkey.hset(watches, claim_name, json.dumps(watch))
            valkey.delete(lease_key)
            expired = client.post(_EXCHANGE_URL, json=request, headers=headers)
            assert expired.status_code == 403, expired.text
        finally:
            valkey.hdel(watches, claim_name)
            valkey.delete(route, lease_key)
