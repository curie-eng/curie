"""ADR 0311 tests: hosted connector durable state isolation, revocation, concurrency, and limits."""

from __future__ import annotations

import asyncio
import hashlib
import os
import threading
import uuid
from concurrent.futures import ThreadPoolExecutor
from typing import Any

import asyncpg
import pytest
import redis.asyncio as redis_async
from curie_api.config import get_settings
from curie_api.routers.state import (
    CREDENTIAL_RELEASED,
    OTHER_AGENT,
    STATE_APP_SCOPE,
    STATE_CONNECTOR_SCOPE,
    STATE_SCOPE,
    _released_credential_key,
    connector_binding_scope,
    mint_connector_state_token,
)
from curie_connector_auth._wire import b64encode
from curie_internal.sandbox_token import mint
from fastapi.testclient import TestClient
from sqlalchemy import make_url

_FAR_FUTURE = 4102444800
_PAST = 1000000000


def _db_dsn() -> str:
    url = make_url(os.environ["DATABASE_URL"])
    return url.set(drivername="postgresql").render_as_string(hide_password=False)


def _run_sql(sql: str, *args: Any) -> list[asyncpg.Record]:
    async def _go() -> list[asyncpg.Record]:
        conn = await asyncpg.connect(_db_dsn())
        try:
            return list(await conn.fetch(sql, *args))
        finally:
            await conn.close()

    return asyncio.run(_go())


def _create_agent(
    client: TestClient,
    auth_headers: dict[str, str],
    name: str,
    *,
    channel_address: str | None = None,
) -> dict[str, Any]:
    addr = channel_address or f"C0{uuid.uuid4().hex[:8].upper()}"
    resp = client.post(
        "/agents",
        json={"name": name, "channel": {"kind": "slack", "address": addr}},
        headers=auth_headers,
    )
    assert resp.status_code == 201, resp.text
    return resp.json()


def _setup_connector(
    client: TestClient,
    auth_headers: dict[str, str],
    agent: dict[str, Any],
    connector: str = "acme-ledger",
    *,
    proof_required: bool = True,
    admitted: list[str] | None = None,
    with_peer_credential: bool = False,
) -> dict[str, Any]:
    body: dict[str, Any] = {
        "proof_required": proof_required,
        "admitted_agents": [agent["name"]] if admitted is None else admitted,
    }
    resp = client.put(
        f"/agents/{agent['id']}/connectors/{connector}",
        json=body,
        headers=auth_headers,
    )
    assert resp.status_code == 200, resp.text
    reg = resp.json()
    result: dict[str, Any] = {"reg": reg, "connector": connector}
    if with_peer_credential:
        raw = os.urandom(32)
        bearer = b64encode(raw)
        digest = hashlib.sha256(raw).hexdigest()
        put_cred = client.put(
            f"/agents/{agent['id']}/connectors/{connector}/peer-credential",
            json={"credential_sha256": digest},
            headers=auth_headers,
        )
        assert put_cred.status_code == 200, put_cred.text
        result["peer_bearer"] = bearer
        result["peer_digest"] = digest
    return result


def _mint_admin_token(
    client: TestClient,
    auth_headers: dict[str, str],
    agent_id: str,
    connector: str,
    *,
    ttl_s: int = 3600,
) -> dict[str, Any]:
    resp = client.post(
        f"/agents/{agent_id}/connectors/{connector}/state-token",
        json={"ttl_s": ttl_s},
        headers=auth_headers,
    )
    assert resp.status_code == 200, resp.text
    assert resp.headers["cache-control"] == "no-store"
    return resp.json()


def test_connector_crud_cas_append_delete_and_special_keys(
    client: TestClient, auth_headers: dict[str, str], clean_db: None
) -> None:
    agent = _create_agent(client, auth_headers, "acme-ops")
    _setup_connector(client, auth_headers, agent, "acme-ledger")
    minted = _mint_admin_token(client, auth_headers, agent["id"], "acme-ledger")
    headers = {"X-API-Key": minted["token"]}
    ns = minted["namespace"]
    assert ns == "connector:acme-ledger"
    base = f"/agents/{agent['id']}/state/{ns}"

    # Absent key -> 404.
    assert client.get(f"{base}/grant:1", headers=headers).status_code == 404

    # CAS put on absent key fails 409.
    conflict_absent = client.put(
        f"{base}/grant:1",
        json={"value": {"status": "active"}, "expected_version": 0},
        headers=headers,
    )
    assert conflict_absent.status_code == 409

    # Initial put -> version 1, CAS update -> version 2, stale CAS -> 409.
    created = client.put(f"{base}/grant:1", json={"value": {"status": "active"}}, headers=headers)
    assert created.status_code == 200, created.text
    assert created.json()["version"] == 1
    updated = client.put(
        f"{base}/grant:1",
        json={"value": {"status": "revoked"}, "expected_version": 1},
        headers=headers,
    )
    assert updated.status_code == 200, updated.text
    assert updated.json()["version"] == 2
    stale = client.put(
        f"{base}/grant:1",
        json={"value": {"status": "stale"}, "expected_version": 1},
        headers=headers,
    )
    assert stale.status_code == 409

    # Append creates array then extends; appending to non-array fails 409.
    assert (
        client.post(f"{base}/grant:1/append", json={"item": 1}, headers=headers).status_code == 409
    )
    a1 = client.post(f"{base}/events:2026-12/append", json={"item": {"n": 1}}, headers=headers)
    assert a1.status_code == 200, a1.text
    assert a1.json()["value"] == [{"n": 1}]
    a2 = client.post(f"{base}/events:2026-12/append", json={"item": {"n": 2}}, headers=headers)
    assert a2.status_code == 200, a2.text
    assert a2.json()["value"] == [{"n": 1}, {"n": 2}]

    # Special URL chars (?, #, %, space) encoded in a single segment round-trip cleanly.
    special_encoded = "k%3Fv%3D1%2350%25%20with%20space"
    special_put = client.put(
        f"{base}/{special_encoded}", json={"value": {"ok": True}}, headers=headers
    )
    assert special_put.status_code == 200, special_put.text
    assert special_put.json()["key"] == "k?v=1#50% with space"

    # List returns only this connector's keys.
    listed = client.get(base, headers=headers)
    assert listed.status_code == 200
    assert [row["key"] for row in listed.json()] == [
        "events:2026-12",
        "grant:1",
        "k?v=1#50% with space",
    ]

    # Compare-and-delete: stale -> 409, matching -> 204, unconditional absent -> 204.
    assert client.delete(f"{base}/grant:1?expected_version=1", headers=headers).status_code == 409
    assert client.delete(f"{base}/grant:1?expected_version=2", headers=headers).status_code == 204
    assert client.get(f"{base}/grant:1", headers=headers).status_code == 404
    assert client.delete(f"{base}/grant:1", headers=headers).status_code == 204


def test_isolation_matrix_for_connector_sandbox_and_platform_callers(
    client: TestClient, auth_headers: dict[str, str], clean_db: None
) -> None:
    agent_a = _create_agent(client, auth_headers, "acme-alpha", channel_address="C0EXAMPLE1")
    agent_b = _create_agent(client, auth_headers, "acme-beta", channel_address="C0EXAMPLE2")
    _setup_connector(client, auth_headers, agent_a, "acme-ledger")
    _setup_connector(client, auth_headers, agent_a, "acme-triage")
    _setup_connector(client, auth_headers, agent_b, "acme-ledger")

    tok_a = _mint_admin_token(client, auth_headers, agent_a["id"], "acme-ledger")["token"]
    hdr_a = {"X-API-Key": tok_a}

    # Seed own connector state and sibling connector state.
    assert (
        client.put(
            f"/agents/{agent_a['id']}/state/connector:acme-ledger/secret",
            json={"value": "mine"},
            headers=hdr_a,
        ).status_code
        == 200
    )
    tok_triage = _mint_admin_token(client, auth_headers, agent_a["id"], "acme-triage")["token"]
    assert (
        client.put(
            f"/agents/{agent_a['id']}/state/connector:acme-triage/other",
            json={"value": "theirs"},
            headers={"X-API-Key": tok_triage},
        ).status_code
        == 200
    )

    # Cross-namespace refusals (other connector, general, memory, transcript, _rules).
    for forbidden_ns in ("connector:acme-triage", "default", "memory", "transcript", "_rules"):
        assert (
            client.get(f"/agents/{agent_a['id']}/state/{forbidden_ns}/k", headers=hdr_a).status_code
            == 403
        )
        assert (
            client.put(
                f"/agents/{agent_a['id']}/state/{forbidden_ns}/k",
                json={"value": 1},
                headers=hdr_a,
            ).status_code
            == 403
        )
        assert (
            client.post(
                f"/agents/{agent_a['id']}/state/{forbidden_ns}/k/append",
                json={"item": 1},
                headers=hdr_a,
            ).status_code
            == 403
        )
        assert (
            client.get(f"/agents/{agent_a['id']}/state/{forbidden_ns}", headers=hdr_a).status_code
            == 403
        )
        assert (
            client.delete(
                f"/agents/{agent_a['id']}/state/{forbidden_ns}/k", headers=hdr_a
            ).status_code
            == 403
        )

    # Agent namespace listing and _rules POST/GET refused for connector.
    assert client.get(f"/agents/{agent_a['id']}/state", headers=hdr_a).status_code == 403
    assert (
        client.post(
            f"/agents/{agent_a['id']}/state/_rules",
            json={"rule": "x", "reason": "y"},
            headers=hdr_a,
        ).status_code
        == 403
    )

    # Cross-agent refusals: 401 on normal state routes, 403 OTHER_AGENT on _rules.
    assert (
        client.get(
            f"/agents/{agent_b['id']}/state/connector:acme-ledger/k", headers=hdr_a
        ).status_code
        == 401
    )
    cross_rules = client.get(f"/agents/{agent_b['id']}/state/_rules", headers=hdr_a)
    assert cross_rules.status_code == 403
    assert cross_rules.json()["detail"] == OTHER_AGENT

    # Binding routes refused 403 for connector (even on nonexistent bindings).
    for binding_path in (
        f"/agents/{agent_a['id']}/state/bindings/slack/C0EXAMPLE1",
        f"/agents/{agent_a['id']}/state/bindings/slack/C0EXAMPLE9",
        f"/agents/{agent_a['id']}/state/bindings/slack/C0EXAMPLE1/connector:acme-ledger",
        f"/agents/{agent_a['id']}/state/bindings/slack/C0EXAMPLE9/connector:acme-ledger/k",
    ):
        assert client.get(binding_path, headers=hdr_a).status_code == 403
    assert (
        client.put(
            f"/agents/{agent_a['id']}/state/bindings/slack/C0EXAMPLE9/connector:acme-ledger/k",
            json={"value": 1},
            headers=hdr_a,
        ).status_code
        == 403
    )
    assert (
        client.post(
            f"/agents/{agent_a['id']}/state/bindings/slack/C0EXAMPLE9/connector:acme-ledger/k/append",
            json={"item": 1},
            headers=hdr_a,
        ).status_code
        == 403
    )
    assert (
        client.delete(
            f"/agents/{agent_a['id']}/state/bindings/slack/C0EXAMPLE9/connector:acme-ledger/k",
            headers=hdr_a,
        ).status_code
        == 403
    )

    # Non-state routers reject connector token with 401.
    assert client.get("/agents", headers=hdr_a).status_code == 401
    assert client.get(f"/agents/{agent_a['id']}", headers=hdr_a).status_code == 401
    assert client.get(f"/agents/{agent_a['id']}/connectors", headers=hdr_a).status_code == 401
    assert (
        client.post(
            f"/agents/{agent_a['id']}/connectors/acme-ledger/state-token",
            json={"ttl_s": 60},
            headers=hdr_a,
        ).status_code
        == 401
    )

    # Sandbox STATE and APP tokens are refused 403 on connector:* and do not see it in listings.
    api_key = get_settings().api_key
    for scope in (STATE_SCOPE, STATE_APP_SCOPE):
        sbx = {"X-API-Key": mint(api_key, agent=agent_a["id"], scope=scope, exp=_FAR_FUTURE)}
        assert (
            client.get(
                f"/agents/{agent_a['id']}/state/connector:acme-ledger/secret", headers=sbx
            ).status_code
            == 403
        )
        assert (
            client.put(
                f"/agents/{agent_a['id']}/state/connector:acme-ledger/x",
                json={"value": 1},
                headers=sbx,
            ).status_code
            == 403
        )
        assert (
            client.get(
                f"/agents/{agent_a['id']}/state/connector:acme-ledger", headers=sbx
            ).status_code
            == 403
        )
        listed_ns = client.get(f"/agents/{agent_a['id']}/state", headers=sbx)
        assert listed_ns.status_code == 200
        assert all(not row["namespace"].startswith("connector:") for row in listed_ns.json())

    # Platform key cannot use connector:* under binding routes (403 even on nonexistent bindings).
    assert (
        client.get(
            f"/agents/{agent_a['id']}/state/bindings/slack/C0EXAMPLE9/connector:acme-ledger/k",
            headers=auth_headers,
        ).status_code
        == 403
    )
    assert (
        client.put(
            f"/agents/{agent_a['id']}/state/bindings/slack/C0EXAMPLE1/connector:acme-ledger/k",
            json={"value": 1},
            headers=auth_headers,
        ).status_code
        == 403
    )

    # Platform key reads/deletes connector state directly on /agents/{id}/state/connector:{name}.
    plat_get = client.get(
        f"/agents/{agent_a['id']}/state/connector:acme-ledger/secret", headers=auth_headers
    )
    assert plat_get.status_code == 200
    assert plat_get.json()["value"] == "mine"
    assert (
        client.get(
            f"/agents/{agent_a['id']}/state/connector:unregistered", headers=auth_headers
        ).status_code
        == 404
    )


def test_malformed_expired_and_tampered_connector_tokens_return_401(
    client: TestClient, auth_headers: dict[str, str], clean_db: None
) -> None:
    agent = _create_agent(client, auth_headers, "acme-tok")
    reg = _setup_connector(client, auth_headers, agent, "acme-ledger")["reg"]
    api_key = get_settings().api_key
    valid_claims = {
        "connector": "acme-ledger",
        "reg": reg["id"],
        "gen": "1",
        "cred": "a" * 32,
    }
    url = f"/agents/{agent['id']}/state/connector:acme-ledger/k"

    bad_tokens = [
        None,
        "not-a-token",
        mint(
            "wrong-signing-key",
            agent=agent["id"],
            scope=STATE_CONNECTOR_SCOPE,
            exp=_FAR_FUTURE,
            claims=valid_claims,
        ),
        mint(
            api_key, agent=agent["id"], scope=STATE_CONNECTOR_SCOPE, exp=_PAST, claims=valid_claims
        ),
        mint(api_key, agent=agent["id"], scope="state.other", exp=_FAR_FUTURE, claims=valid_claims),
        # Missing required claims or malformed claim shapes.
        mint(
            api_key,
            agent=agent["id"],
            scope=STATE_CONNECTOR_SCOPE,
            exp=_FAR_FUTURE,
            claims={**valid_claims, "cred": None},
        ),
        mint(
            api_key,
            agent=agent["id"],
            scope=STATE_CONNECTOR_SCOPE,
            exp=_FAR_FUTURE,
            claims={**valid_claims, "cred": "short"},
        ),
        mint(
            api_key,
            agent=agent["id"],
            scope=STATE_CONNECTOR_SCOPE,
            exp=_FAR_FUTURE,
            claims={**valid_claims, "gen": "0"},
        ),
        mint(
            api_key,
            agent=agent["id"],
            scope=STATE_CONNECTOR_SCOPE,
            exp=_FAR_FUTURE,
            claims={**valid_claims, "gen": "01"},
        ),
        mint(
            api_key,
            agent=agent["id"],
            scope=STATE_CONNECTOR_SCOPE,
            exp=_FAR_FUTURE,
            claims={**valid_claims, "reg": reg["id"].upper()},
        ),
        mint(
            api_key,
            agent=agent["id"],
            scope=STATE_CONNECTOR_SCOPE,
            exp=_FAR_FUTURE,
            claims={**valid_claims, "reg": str(uuid.uuid4())},
        ),
        mint(
            api_key,
            agent=agent["id"],
            scope=STATE_CONNECTOR_SCOPE,
            exp=_FAR_FUTURE,
            claims={**valid_claims, "connector": "BAD_NAME"},
        ),
    ]
    for tok in bad_tokens:
        hdrs = {} if tok is None else {"X-API-Key": tok}
        resp = client.put(url, json={"value": 1}, headers=hdrs)
        assert resp.status_code == 401, (tok, resp.status_code, resp.text)


def test_single_credential_and_bulk_revocation_and_cross_tenant_isolation(
    client: TestClient, auth_headers: dict[str, str], clean_db: None
) -> None:
    agent = _create_agent(client, auth_headers, "acme-rev")
    _setup_connector(client, auth_headers, agent, "acme-ledger")
    tok1 = _mint_admin_token(client, auth_headers, agent["id"], "acme-ledger")
    tok2 = _mint_admin_token(client, auth_headers, agent["id"], "acme-ledger")
    url = f"/agents/{agent['id']}/state/connector:acme-ledger/k"

    assert (
        client.put(url, json={"value": 1}, headers={"X-API-Key": tok1["token"]}).status_code == 200
    )
    assert (
        client.put(url, json={"value": 2}, headers={"X-API-Key": tok2["token"]}).status_code == 200
    )

    # Revoke single credential: tok1 -> 403 CREDENTIAL_RELEASED, tok2 still works.
    rev1 = client.post(
        f"/agents/{agent['id']}/connectors/acme-ledger/state-token/revoke",
        json={"credential_id": tok1["credential_id"]},
        headers=auth_headers,
    )
    assert rev1.status_code == 200, rev1.text
    assert rev1.headers["cache-control"] == "no-store"
    assert rev1.json() == {
        "revoked": "credential",
        "credential_id": tok1["credential_id"],
        "generation": 1,
    }
    refused1 = client.get(url, headers={"X-API-Key": tok1["token"]})
    assert refused1.status_code == 403
    assert refused1.json()["detail"] == CREDENTIAL_RELEASED
    assert client.get(url, headers={"X-API-Key": tok2["token"]}).status_code == 200

    # Verify Valkey TTL is ~30 days (not 24h).
    async def _ttl() -> int:
        r = redis_async.from_url(get_settings().valkey_dsn(), decode_responses=True)
        try:
            return int(
                await r.ttl(_released_credential_key(uuid.UUID(agent["id"]), tok1["credential_id"]))
            )
        finally:
            await r.aclose()

    ttl = asyncio.run(_ttl())
    assert ttl > 29 * 24 * 3600

    # Bulk revoke: atomic generation bump -> tok2 returns 401; freshly minted gen 2 works.
    rev_all = client.post(
        f"/agents/{agent['id']}/connectors/acme-ledger/state-token/revoke",
        json={"all": True},
        headers=auth_headers,
    )
    assert rev_all.status_code == 200, rev_all.text
    assert rev_all.json() == {"revoked": "all", "credential_id": None, "generation": 2}
    assert client.get(url, headers={"X-API-Key": tok2["token"]}).status_code == 401

    tok3 = _mint_admin_token(client, auth_headers, agent["id"], "acme-ledger")
    assert tok3["generation"] == 2
    assert client.get(url, headers={"X-API-Key": tok3["token"]}).status_code == 200

    # Invalid revoke payloads (neither or both) -> 422.
    assert (
        client.post(
            f"/agents/{agent['id']}/connectors/acme-ledger/state-token/revoke",
            json={},
            headers=auth_headers,
        ).status_code
        == 422
    )
    assert (
        client.post(
            f"/agents/{agent['id']}/connectors/acme-ledger/state-token/revoke",
            json={"credential_id": tok3["credential_id"], "all": True},
            headers=auth_headers,
        ).status_code
        == 422
    )

    # Cross-tenant administrator receives 404 on mint and revoke.
    other_tenant_id = uuid.uuid4()
    _run_sql(
        "INSERT INTO curie.tenants (id, deployment_id, status) VALUES ($1, $2, 'active')",
        other_tenant_id,
        f"other-{other_tenant_id.hex[:8]}",
    )
    other_agent_id = uuid.uuid4()
    _run_sql(
        "INSERT INTO curie.agents (id, tenant_id, name) VALUES ($1, $2, $3)",
        other_agent_id,
        other_tenant_id,
        "acme-foreign",
    )
    assert (
        client.post(
            f"/agents/{other_agent_id}/connectors/acme-ledger/state-token",
            json={"ttl_s": 60},
            headers=auth_headers,
        ).status_code
        == 404
    )
    assert (
        client.post(
            f"/agents/{other_agent_id}/connectors/acme-ledger/state-token/revoke",
            json={"all": True},
            headers=auth_headers,
        ).status_code
        == 404
    )


def test_migration_0217_trigger_handles_sql_null_and_json_null_withdrawal_and_readmission(
    client: TestClient, auth_headers: dict[str, str], clean_db: None
) -> None:
    agent = _create_agent(client, auth_headers, "acme-trig")
    reg = _setup_connector(client, auth_headers, agent, "acme-ledger")["reg"]
    reg_id = uuid.UUID(reg["id"])
    url = f"/agents/{agent['id']}/state/connector:acme-ledger/k"

    # Case 1: N-1 SQL NULL withdrawal bumps generation by 1 and invalidates
    # old token even after re-admission.
    tok_gen1 = _mint_admin_token(client, auth_headers, agent["id"], "acme-ledger")
    assert tok_gen1["generation"] == 1
    assert (
        client.put(url, json={"value": "v1"}, headers={"X-API-Key": tok_gen1["token"]}).status_code
        == 200
    )

    _run_sql(
        "UPDATE curie.hosted_connector_registrations SET admitted_agents = NULL WHERE id = $1",
        reg_id,
    )
    row = _run_sql(
        "SELECT state_token_generation, admitted_agents "
        "FROM curie.hosted_connector_registrations WHERE id = $1",
        reg_id,
    )[0]
    assert row["state_token_generation"] == 2
    assert row["admitted_agents"] is None
    assert client.get(url, headers={"X-API-Key": tok_gen1["token"]}).status_code == 401
    # Mint refused 409 while withdrawn.
    assert (
        client.post(
            f"/agents/{agent['id']}/connectors/acme-ledger/state-token",
            json={"ttl_s": 60},
            headers=auth_headers,
        ).status_code
        == 409
    )
    # Platform key can still read and list withdrawn connector state!
    assert client.get(url, headers=auth_headers).status_code == 200
    ns_list = client.get(f"/agents/{agent['id']}/state", headers=auth_headers).json()
    assert any(
        item["namespace"] == "connector:acme-ledger" and item["key_count"] == 1 for item in ns_list
    )

    # Re-admit: gen1 token remains rejected (401), new gen2 token works.
    _setup_connector(client, auth_headers, agent, "acme-ledger", admitted=[agent["name"]])
    assert client.get(url, headers={"X-API-Key": tok_gen1["token"]}).status_code == 401
    tok_gen2 = _mint_admin_token(client, auth_headers, agent["id"], "acme-ledger")
    assert tok_gen2["generation"] == 2
    assert client.get(url, headers={"X-API-Key": tok_gen2["token"]}).status_code == 200

    # Case 2: N-1 JSON 'null'::jsonb withdrawal normalizes to SQL NULL,
    # passes check constraint, and bumps once.
    _run_sql(
        "UPDATE curie.hosted_connector_registrations "
        "SET admitted_agents = 'null'::jsonb WHERE id = $1",
        reg_id,
    )
    row2 = _run_sql(
        "SELECT state_token_generation, admitted_agents IS NULL AS is_sql_null "
        "FROM curie.hosted_connector_registrations WHERE id = $1",
        reg_id,
    )[0]
    assert row2["is_sql_null"] is True
    assert row2["state_token_generation"] == 3
    # Re-admit and verify gen2 token stays invalid.
    _setup_connector(client, auth_headers, agent, "acme-ledger", admitted=[agent["name"]])
    assert client.get(url, headers={"X-API-Key": tok_gen2["token"]}).status_code == 401

    # Case 3: Operator PUT setting admitted_agents=null via API writes SQL NULL and bumps once.
    tok_gen3 = _mint_admin_token(client, auth_headers, agent["id"], "acme-ledger")
    assert tok_gen3["generation"] == 3
    put_clear = client.put(
        f"/agents/{agent['id']}/connectors/acme-ledger",
        json={"proof_required": True, "admitted_agents": None},
        headers=auth_headers,
    )
    assert put_clear.status_code == 200, put_clear.text
    row3 = _run_sql(
        "SELECT state_token_generation, admitted_agents IS NULL AS is_sql_null "
        "FROM curie.hosted_connector_registrations WHERE id = $1",
        reg_id,
    )[0]
    assert row3["is_sql_null"] is True
    assert row3["state_token_generation"] == 4
    assert client.get(url, headers={"X-API-Key": tok_gen3["token"]}).status_code == 401


def test_https_peer_credential_self_refresh_rotation_and_withdrawal_serialization(
    client: TestClient, auth_headers: dict[str, str], clean_db: None
) -> None:
    agent = _create_agent(client, auth_headers, "acme-peer")
    setup = _setup_connector(
        client, auth_headers, agent, "acme-ledger", proof_required=True, with_peer_credential=True
    )
    bearer = setup["peer_bearer"]
    reg_id = uuid.UUID(setup["reg"]["id"])
    https_url = "https://testserver/v1/connector-proofs/state-token"

    # Plain HTTP refused 403 https_required even with spoofed proxy headers.
    plain = client.post(
        "/v1/connector-proofs/state-token",
        headers={
            "Authorization": f"Bearer {bearer}",
            "X-Forwarded-Proto": "https",
        },
    )
    assert plain.status_code == 403
    assert plain.json()["detail"] == "https_required"
    assert plain.headers["cache-control"] == "no-store"

    # Missing/wrong bearer or X-API-Key -> 401.
    assert client.post(https_url).status_code == 401
    assert client.post(https_url, headers=auth_headers).status_code == 401
    assert client.post(https_url, headers={"Authorization": "Bearer wrong"}).status_code == 401

    # Valid HTTPS peer bearer mints a 1-hour state.connector token.
    ok = client.post(https_url, headers={"Authorization": f"Bearer {bearer}"})
    assert ok.status_code == 200, ok.text
    assert ok.headers["cache-control"] == "no-store"
    body = ok.json()
    assert body["namespace"] == "connector:acme-ledger"
    assert body["generation"] == 1
    assert (
        client.put(
            f"/agents/{agent['id']}/state/connector:acme-ledger/item",
            json={"value": "via-peer"},
            headers={"X-API-Key": body["token"]},
        ).status_code
        == 200
    )

    # Rotating peer credential + revoke-all kills both old self-refresh and active token.
    new_raw = os.urandom(32)
    new_bearer = b64encode(new_raw)
    new_digest = hashlib.sha256(new_raw).hexdigest()
    assert (
        client.put(
            f"/agents/{agent['id']}/connectors/acme-ledger/peer-credential",
            json={"credential_sha256": new_digest},
            headers=auth_headers,
        ).status_code
        == 200
    )
    assert (
        client.post(
            f"/agents/{agent['id']}/connectors/acme-ledger/state-token/revoke",
            json={"all": True},
            headers=auth_headers,
        ).status_code
        == 200
    )
    assert client.post(https_url, headers={"Authorization": f"Bearer {bearer}"}).status_code == 401
    assert (
        client.get(
            f"/agents/{agent['id']}/state/connector:acme-ledger/item",
            headers={"X-API-Key": body["token"]},
        ).status_code
        == 401
    )
    refreshed = client.post(https_url, headers={"Authorization": f"Bearer {new_bearer}"})
    assert refreshed.status_code == 200
    assert refreshed.json()["generation"] == 2

    # Concurrent withdrawal vs self-refresh: hold FOR UPDATE while withdrawing,
    # wait until Postgres reports the refresh query blocked on our row lock,
    # then withdraw and commit so serialization is proved without any sleep.
    locked_event = threading.Event()
    waiter_observed = threading.Event()

    def _withdraw_holding_lock() -> None:
        async def _go() -> None:
            conn = await asyncpg.connect(_db_dsn())
            observer = await asyncpg.connect(_db_dsn())
            try:
                holder_pid = await conn.fetchval("SELECT pg_backend_pid()")
                async with conn.transaction():
                    await conn.fetchrow(
                        "SELECT id FROM curie.hosted_connector_registrations "
                        "WHERE id = $1 FOR UPDATE",
                        reg_id,
                    )
                    locked_event.set()
                    deadline = asyncio.get_running_loop().time() + 10.0
                    while asyncio.get_running_loop().time() < deadline:
                        waiting = await observer.fetchval(
                            "SELECT count(*) FROM pg_stat_activity "
                            "WHERE datname = current_database() "
                            "AND pid <> $1 "
                            "AND wait_event_type = 'Lock' "
                            "AND query LIKE '%hosted_connector_registrations%'",
                            holder_pid,
                        )
                        if waiting and int(waiting) > 0:
                            waiter_observed.set()
                            break
                    await conn.execute(
                        "UPDATE curie.hosted_connector_registrations "
                        "SET admitted_agents = NULL WHERE id = $1",
                        reg_id,
                    )
            finally:
                await observer.close()
                await conn.close()

        asyncio.run(_go())

    holder = threading.Thread(target=_withdraw_holding_lock)
    holder.start()
    assert locked_event.wait(5.0)
    try:
        with ThreadPoolExecutor(max_workers=1) as pool:
            fut = pool.submit(
                client.post, https_url, headers={"Authorization": f"Bearer {new_bearer}"}
            )
            concurrent_resp = fut.result(timeout=10)
    finally:
        holder.join(timeout=10)
    assert waiter_observed.is_set(), "refresh request did not block on the registration row lock"
    assert concurrent_resp.status_code == 403, concurrent_resp.text
    assert concurrent_resp.json()["detail"] == "binding_mismatch"


def test_legacy_connector_rows_are_quarantined_and_exempt_from_256_namespace_cap(
    client: TestClient,
    auth_headers: dict[str, str],
    clean_db: None,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    agent = _create_agent(client, auth_headers, "acme-leg", channel_address="C0EXAMPLE4")
    reg = _setup_connector(client, auth_headers, agent, "acme-ledger")["reg"]
    tok = _mint_admin_token(client, auth_headers, agent["id"], "acme-ledger")["token"]
    aid = uuid.UUID(agent["id"])

    # Insert legacy connector:* rows at NULL scope and at the channel binding scope directly.
    _run_sql(
        "INSERT INTO curie.workflow_state_entries "
        "(id, agent_id, binding_scope, namespace, key, value, version) "
        "VALUES ($1, $2, NULL, 'connector:acme-ledger', 'legacy-null', '\"old\"'::jsonb, 1), "
        "($3, $2, 'slack:C0EXAMPLE4', 'connector:acme-ledger', "
        "'legacy-bind', '\"old\"'::jsonb, 1), "
        "($4, $2, NULL, 'connector:ghost', 'legacy-ghost', '\"old\"'::jsonb, 1)",
        uuid.uuid4(),
        aid,
        uuid.uuid4(),
        uuid.uuid4(),
    )

    # Connector sees zero legacy rows, writes its own at @connector:<reg_id>.
    assert (
        client.get(
            f"/agents/{agent['id']}/state/connector:acme-ledger", headers={"X-API-Key": tok}
        ).json()
        == []
    )
    assert (
        client.put(
            f"/agents/{agent['id']}/state/connector:acme-ledger/real-key",
            json={"value": "fresh"},
            headers={"X-API-Key": tok},
        ).status_code
        == 200
    )
    stored_scopes = _run_sql(
        "SELECT binding_scope, key FROM curie.workflow_state_entries "
        "WHERE agent_id = $1 AND namespace = 'connector:acme-ledger' ORDER BY key",
        aid,
    )
    assert {r["key"]: r["binding_scope"] for r in stored_scopes} == {
        "legacy-bind": "slack:C0EXAMPLE4",
        "legacy-null": None,
        "real-key": connector_binding_scope(uuid.UUID(reg["id"])),
    }

    # Platform summary reports key_count=1 for connector:acme-ledger and omits connector:ghost.
    summary = client.get(f"/agents/{agent['id']}/state", headers=auth_headers).json()
    by_ns = {item["namespace"]: item["key_count"] for item in summary}
    assert by_ns == {"connector:acme-ledger": 1}

    # Platform binding summary hides legacy connector:* rows too.
    bind_summary = client.get(
        f"/agents/{agent['id']}/state/bindings/slack/C0EXAMPLE4", headers=auth_headers
    ).json()
    assert bind_summary == []

    # Quarantine & connector namespaces do not consume the agent's namespace cap.
    monkeypatch.setattr(get_settings(), "state_max_namespaces", 2)
    for ns in ("app-ns-1", "app-ns-2"):
        r = client.put(
            f"/agents/{agent['id']}/state/{ns}/k", json={"value": 1}, headers=auth_headers
        )
        assert r.status_code == 200, r.text
    r3 = client.put(
        f"/agents/{agent['id']}/state/app-ns-3/k", json={"value": 1}, headers=auth_headers
    )
    assert r3.status_code == 403
    # Connector writes still succeed even when the agent is at its 2-namespace cap.
    _setup_connector(client, auth_headers, agent, "acme-extra")
    tok_extra = _mint_admin_token(client, auth_headers, agent["id"], "acme-extra")["token"]
    assert (
        client.put(
            f"/agents/{agent['id']}/state/connector:acme-extra/k",
            json={"value": 1},
            headers={"X-API-Key": tok_extra},
        ).status_code
        == 200
    )


def test_independent_valkey_outages_fail_closed_503(
    client: TestClient,
    auth_headers: dict[str, str],
    clean_db: None,
) -> None:
    agent = _create_agent(client, auth_headers, "acme-vk")
    _setup_connector(client, auth_headers, agent, "acme-ledger")
    minted = _mint_admin_token(client, auth_headers, agent["id"], "acme-ledger")
    headers = {"X-API-Key": minted["token"]}
    url = f"/agents/{agent['id']}/state/connector:acme-ledger/k"

    class _DownValkey:
        async def exists(self, *_a: Any, **_kw: Any) -> Any:
            raise redis_async.RedisError("down")

        async def eval(self, *_a: Any, **_kw: Any) -> Any:
            raise redis_async.RedisError("down")

        async def set(self, *_a: Any, **_kw: Any) -> Any:
            raise redis_async.RedisError("down")

    orig_cred = client.app.state.credential_valkey
    orig_valkey = client.app.state.valkey
    try:
        # 1. Credential revocation Valkey down -> 503.
        client.app.state.credential_valkey = _DownValkey()
        resp_cred = client.get(url, headers=headers)
        assert resp_cred.status_code == 503
        client.app.state.credential_valkey = orig_cred

        # 2. Rate-limit Valkey down (credential_valkey healthy) -> 503.
        client.app.state.valkey = _DownValkey()
        resp_rl = client.get(url, headers=headers)
        assert resp_rl.status_code == 503

        # 3. Single-credential revoke when Valkey down -> 503.
        resp_rev = client.post(
            f"/agents/{agent['id']}/connectors/acme-ledger/state-token/revoke",
            json={"credential_id": minted["credential_id"]},
            headers=auth_headers,
        )
        assert resp_rev.status_code == 503
    finally:
        client.app.state.credential_valkey = orig_cred
        client.app.state.valkey = orig_valkey


def test_size_caps_and_per_registration_rate_limit(
    client: TestClient,
    auth_headers: dict[str, str],
    clean_db: None,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    agent = _create_agent(client, auth_headers, "acme-lim")
    _setup_connector(client, auth_headers, agent, "acme-ledger")
    _setup_connector(client, auth_headers, agent, "acme-other")
    tok1 = _mint_admin_token(client, auth_headers, agent["id"], "acme-ledger")["token"]
    tok2 = _mint_admin_token(client, auth_headers, agent["id"], "acme-other")["token"]

    # 64 KiB per-value cap.
    big_val = "x" * (64 * 1024 + 10)
    assert (
        client.put(
            f"/agents/{agent['id']}/state/connector:acme-ledger/big",
            json={"value": big_val},
            headers={"X-API-Key": tok1},
        ).status_code
        == 413
    )

    # Connector namespace cap is independent of regular agent namespace cap.
    settings = get_settings()
    monkeypatch.setattr(settings, "state_max_namespace_bytes", 1024)
    monkeypatch.setattr(settings, "state_connector_max_namespace_bytes", 4096)
    assert (
        client.put(
            f"/agents/{agent['id']}/state/connector:acme-ledger/k1",
            json={"value": "a" * 2000},
            headers={"X-API-Key": tok1},
        ).status_code
        == 200
    )
    over_ns = client.put(
        f"/agents/{agent['id']}/state/connector:acme-ledger/k2",
        json={"value": "b" * 2200},
        headers={"X-API-Key": tok1},
    )
    assert over_ns.status_code == 413
    assert "4096-byte" in over_ns.json()["detail"]

    # Per-registration rate limit: 3 allowed, 4th -> 429 with Retry-After;
    # sibling registration unaffected.
    monkeypatch.setattr(settings, "state_connector_rate_limit", 3)
    monkeypatch.setattr(settings, "state_connector_rate_window_seconds", 60)
    # Create a fresh registration so the counter starts at 0.
    _setup_connector(client, auth_headers, agent, "acme-rl")
    tok_rl = _mint_admin_token(client, auth_headers, agent["id"], "acme-rl")["token"]
    for _ in range(3):
        assert (
            client.get(
                f"/agents/{agent['id']}/state/connector:acme-rl",
                headers={"X-API-Key": tok_rl},
            ).status_code
            == 200
        )
    limited = client.get(
        f"/agents/{agent['id']}/state/connector:acme-rl",
        headers={"X-API-Key": tok_rl},
    )
    assert limited.status_code == 429
    assert int(limited.headers["retry-after"]) >= 1
    assert limited.headers["cache-control"] == "no-store"
    # Other connector's bucket is untouched.
    assert (
        client.get(
            f"/agents/{agent['id']}/state/connector:acme-other",
            headers={"X-API-Key": tok2},
        ).status_code
        == 200
    )


def test_concurrent_first_appends_distinct_key_caps_and_cas_races(
    client: TestClient,
    auth_headers: dict[str, str],
    clean_db: None,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    agent = _create_agent(client, auth_headers, "acme-conc")
    _setup_connector(client, auth_headers, agent, "acme-ledger")
    tok = _mint_admin_token(client, auth_headers, agent["id"], "acme-ledger")["token"]
    headers = {"X-API-Key": tok}
    base = f"/agents/{agent['id']}/state/connector:acme-ledger"

    # 1. Six simultaneous first appends on an absent key: zero 500s, all 6 recorded.
    barrier1 = threading.Barrier(6)

    def _do_append(idx: int) -> int:
        barrier1.wait(timeout=5)
        resp = client.post(f"{base}/events:race/append", json={"item": idx}, headers=headers)
        return resp.status_code

    with ThreadPoolExecutor(max_workers=6) as pool:
        statuses = list(pool.map(_do_append, range(6)))
    assert statuses == [200] * 6
    entry = client.get(f"{base}/events:race", headers=headers).json()
    assert sorted(entry["value"]) == list(range(6))

    # 2. Simultaneous CAS puts on the same key: exactly one wins, the rest 409.
    assert client.put(f"{base}/lease", json={"value": "init"}, headers=headers).status_code == 200
    barrier2 = threading.Barrier(5)

    def _do_cas(idx: int) -> int:
        barrier2.wait(timeout=5)
        resp = client.put(
            f"{base}/lease",
            json={"value": f"winner-{idx}", "expected_version": 1},
            headers=headers,
        )
        return resp.status_code

    with ThreadPoolExecutor(max_workers=5) as pool:
        cas_statuses = list(pool.map(_do_cas, range(5)))
    assert cas_statuses.count(200) == 1
    assert cas_statuses.count(409) == 4

    # 3. Simultaneous distinct-key puts racing a tight connector namespace cap: never exceed cap.
    _setup_connector(client, auth_headers, agent, "acme-cap")
    tok_cap = _mint_admin_token(client, auth_headers, agent["id"], "acme-cap")["token"]
    cap_base = f"/agents/{agent['id']}/state/connector:acme-cap"
    monkeypatch.setattr(get_settings(), "state_connector_max_namespace_bytes", 2500)
    barrier3 = threading.Barrier(5)

    def _do_cap_put(idx: int) -> int:
        barrier3.wait(timeout=5)
        resp = client.put(
            f"{cap_base}/k-{idx}",
            json={"value": "z" * 1000},
            headers={"X-API-Key": tok_cap},
        )
        return resp.status_code

    with ThreadPoolExecutor(max_workers=5) as pool:
        cap_statuses = list(pool.map(_do_cap_put, range(5)))
    assert cap_statuses.count(200) == 2
    assert cap_statuses.count(413) == 3
    stored = client.get(cap_base, headers={"X-API-Key": tok_cap}).json()
    assert len(stored) == 2


def test_mint_helper_rejects_non_positive_generation() -> None:
    with pytest.raises(ValueError, match="generation"):
        mint_connector_state_token(
            api_key="k",
            agent_id=uuid.uuid4(),
            connector="acme-ledger",
            registration_id=uuid.uuid4(),
            generation=0,
            ttl_s=60,
        )
