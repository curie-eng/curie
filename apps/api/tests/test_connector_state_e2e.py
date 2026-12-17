"""End-to-end tests driving ``ConnectorStateClient`` against live API + Postgres + Valkey."""

from __future__ import annotations

import asyncio
import hashlib
import os
import socket
from pathlib import Path
from typing import Any

import pytest
from curie_api.__main__ import serve_dual
from curie_api.main import create_app
from curie_connector_auth import (
    ConnectorStateClient,
    StateAuthError,
    StateConflictError,
)
from curie_connector_auth._wire import b64encode
from fastapi.testclient import TestClient

from apps.api.tests.test_connector_workload_exchange import _make_tls_bundle


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


def test_connector_state_client_end_to_end_over_live_api_postgres_and_valkey(
    tmp_path: Path,
    client: TestClient,
    auth_headers: dict[str, str],
    clean_db: None,
) -> None:
    """Black-box E2E: ConnectorStateClient -> uvicorn HTTP+TLS API -> Postgres + Valkey."""
    ca_file, cert_file, key_file = _make_tls_bundle(tmp_path)

    # Create agent and actively hosted proof connector with a registered peer credential.
    agent_resp = client.post(
        "/agents",
        json={"name": "acme-e2e", "channel": {"kind": "slack", "address": "C0EXAMPLE3"}},
        headers=auth_headers,
    )
    assert agent_resp.status_code == 201, agent_resp.text
    agent = agent_resp.json()
    agent_id = agent["id"]

    reg_resp = client.put(
        f"/agents/{agent_id}/connectors/acme-ledger",
        json={"proof_required": True, "admitted_agents": ["acme-e2e"]},
        headers=auth_headers,
    )
    assert reg_resp.status_code == 200, reg_resp.text

    peer_raw = os.urandom(32)
    peer_bearer = b64encode(peer_raw)
    peer_digest = hashlib.sha256(peer_raw).hexdigest()
    put_peer = client.put(
        f"/agents/{agent_id}/connectors/acme-ledger/peer-credential",
        json={"credential_sha256": peer_digest},
        headers=auth_headers,
    )
    assert put_peer.status_code == 200, put_peer.text

    peer_file = tmp_path / "peer-credential"
    peer_file.write_text(peer_bearer, encoding="utf-8")

    # Also register a second connector to verify cross-namespace refusal end-to-end.
    other_reg = client.put(
        f"/agents/{agent_id}/connectors/acme-triage",
        json={"proof_required": True, "admitted_agents": ["acme-e2e"]},
        headers=auth_headers,
    )
    assert other_reg.status_code == 200, other_reg.text

    async def _run_live() -> None:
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
            state_base = f"https://localhost:{https_port}/agents/{agent_id}/state"
            token_url = f"https://localhost:{https_port}/v1/connector-proofs/state-token"

            # Construct via the documented ADR 0311 / hosted-mount environment variables.
            sdk = ConnectorStateClient.from_env(
                {
                    "CURIE_CONNECTOR_STATE_URL": f"{state_base}/connector:acme-ledger",
                    "CURIE_CONNECTOR_PEER_CREDENTIAL_FILE": str(peer_file),
                    "CURIE_CONNECTOR_STATE_TOKEN_URL": token_url,
                    "CURIE_CONNECTOR_PROOF_CA_FILE": str(ca_file),
                }
            )

            def _exercise_crud_and_refresh() -> dict[str, Any]:
                # 1. Put, get, CAS update, stale CAS conflict.
                assert sdk.get("grant:101") is None
                first = sdk.put("grant:101", {"state": "active", "ttl": 3600})
                assert first.version == 1
                assert first.value == {"state": "active", "ttl": 3600}

                second = sdk.put(
                    "grant:101",
                    {"state": "extended", "ttl": 7200},
                    expected_version=1,
                )
                assert second.version == 2

                with pytest.raises(StateConflictError) as conflict_exc:
                    sdk.put("grant:101", {"state": "stale"}, expected_version=1)
                assert conflict_exc.value.status_code == 409

                # 2. Special URL chars and '/' key rejection.
                special_key = "idx?env=prod#shard%20a"
                sdk.put(special_key, {"entries": ["grant:101"]})
                got_special = sdk.get(special_key)
                assert got_special is not None and got_special.key == special_key

                with pytest.raises(ValueError):
                    sdk.put("nested/key", {"bad": True})

                # 3. Append creates array then appends.
                a1 = sdk.append("audit:2026-12", {"event": "granted", "id": 1})
                a2 = sdk.append("audit:2026-12", {"event": "extended", "id": 2})
                assert len(a1.value) == 1
                assert len(a2.value) == 2

                # 4. List returns every entry sorted by key.
                listed = sdk.list()
                assert [e.key for e in listed] == sorted(
                    ["grant:101", special_key, "audit:2026-12"]
                )

                # 5. Compare-and-delete conflict then success.
                with pytest.raises(StateConflictError):
                    sdk.delete("grant:101", expected_version=1)
                sdk.delete("grant:101", expected_version=2)
                assert sdk.get("grant:101") is None

                # 6. Cross-namespace and bad-token refusals through live server.
                cross_sdk = ConnectorStateClient(
                    state_base,
                    "connector:acme-triage",
                    token=sdk._get_token(),
                    ca_file=ca_file,
                )
                with pytest.raises(StateAuthError) as cross_exc:
                    cross_sdk.list()
                assert cross_exc.value.status_code == 403

                bad_sdk = ConnectorStateClient(
                    state_base,
                    "connector:acme-ledger",
                    token="sbx.invalid.token",
                    ca_file=ca_file,
                )
                with pytest.raises(StateAuthError) as bad_exc:
                    bad_sdk.list()
                assert bad_exc.value.status_code == 401

                return {"token_before_revoke": sdk._get_token()}

            result = await asyncio.to_thread(_exercise_crud_and_refresh)

            # 7. Admin bulk revoke bumps generation -> cached token gets 401,
            # and SDK auto-refreshes once cleanly.
            rev_resp = client.post(
                f"/agents/{agent_id}/connectors/acme-ledger/state-token/revoke",
                json={"all": True},
                headers=auth_headers,
            )
            assert rev_resp.status_code == 200, rev_resp.text
            assert rev_resp.json()["generation"] == 2

            def _verify_auto_refresh() -> str:
                entry = sdk.get("audit:2026-12")
                assert entry is not None and len(entry.value) == 2
                refreshed_token = sdk._get_token()
                assert refreshed_token != result["token_before_revoke"]
                return refreshed_token

            await asyncio.to_thread(_verify_auto_refresh)

            # 8. Rotating peer credential + bulk revoke cuts off both active token and self-refresh.
            rotated_digest = hashlib.sha256(os.urandom(32)).hexdigest()
            assert (
                client.put(
                    f"/agents/{agent_id}/connectors/acme-ledger/peer-credential",
                    json={"credential_sha256": rotated_digest},
                    headers=auth_headers,
                ).status_code
                == 200
            )
            assert (
                client.post(
                    f"/agents/{agent_id}/connectors/acme-ledger/state-token/revoke",
                    json={"all": True},
                    headers=auth_headers,
                ).status_code
                == 200
            )

            def _verify_cut_off() -> None:
                with pytest.raises(StateAuthError) as cut_exc:
                    sdk.list()
                assert cut_exc.value.status_code == 401
                assert peer_bearer not in str(cut_exc.value)

            await asyncio.to_thread(_verify_cut_off)
        finally:
            stop.set()
            await asyncio.wait_for(server_task, timeout=10.0)

    asyncio.run(_run_live())
