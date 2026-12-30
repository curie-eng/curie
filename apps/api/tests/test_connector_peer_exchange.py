"""ADR 0297 Run 6 tests: hosted peer exchange, peer credential registration and peer render."""

from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4

import pytest
from curie_api.config import Settings, get_settings
from curie_api.connector_proofs import ConnectorProofSigner, agent_subject
from curie_connector_auth import PinnedKeys, Verifier
from curie_connector_auth._wire import b64encode
from fastapi.testclient import TestClient

from apps.api.tests.test_connector_workload_exchange import (
    _create_agent,
    _provision_proxy_key,
    _upload_bundle,
    proof_env,
)

__all__ = ["proof_env"]

_PEER_URL = "https://testserver/v1/connector-proofs/peer-exchange"
_PARAMS = {"release": "acme-rel", "namespace": "acme-ns", "app_name": "curie"}
_BUNDLE = (
    "connectors:\n"
    "  ledger:\n"
    "    image: acme/ledger:1.0\n"
    "    workload_proof_verification: true\n"
    "  relay:\n"
    "    image: acme/relay:1.0\n"
    "    workload_proof_verification: true\n"
)
_UPLOAD_URL = "http://acme-ledger-upload.acme-ns.svc:8481/upload"


def _credential() -> tuple[str, str]:
    raw = os.urandom(32)
    return b64encode(raw), hashlib.sha256(raw).hexdigest()


def _register(
    client: TestClient, auth_headers: dict[str, str], agent_id: str, connector: str, digest: str
) -> Any:
    return client.put(
        f"/agents/{agent_id}/connectors/{connector}/peer-credential",
        json={"credential_sha256": digest},
        headers=auth_headers,
    )


def _render(client: TestClient, auth_headers: dict[str, str], agent_id: str, ver: str) -> Any:
    resp = client.get(
        f"/agents/{agent_id}/versions/{ver}/connectors", params=_PARAMS, headers=auth_headers
    )
    assert resp.status_code == 200, resp.text
    return resp.json()


def _container_env(manifests: list[dict[str, Any]], obj: str, container: str) -> dict[str, Any]:
    dep = next(m for m in manifests if m["kind"] == "Deployment" and m["metadata"]["name"] == obj)
    spec = dep["spec"]["template"]["spec"]
    found = next(c for c in spec["containers"] if c["name"] == container)
    return {e["name"]: e.get("value") for e in found.get("env", [])}


def _exchange(
    client: TestClient, bearer: str | None, parent: str | None, body: dict[str, Any]
) -> Any:
    headers: dict[str, str] = {}
    if bearer is not None:
        headers["Authorization"] = f"Bearer {bearer}"
    if parent is not None:
        headers["X-Curie-Workload"] = parent
    return client.post(_PEER_URL, json=body, headers=headers)


@pytest.fixture
def peers(
    client: TestClient, auth_headers: dict[str, str], clean_db: None, proof_env: dict[str, Path]
) -> dict[str, Any]:
    """One agent with two proof connectors: relay calls ledger as a peer, and back."""
    agent = _create_agent(client, auth_headers, "acme-dev")
    stranger = _create_agent(client, auth_headers, "acme-stranger")
    ver = _upload_bundle(client, auth_headers, agent["id"], _BUNDLE)
    relay = client.put(
        f"/agents/{agent['id']}/connectors/relay",
        json={
            "proof_required": True,
            "peer_callers": [{"agent": "acme-dev", "connector": "ledger"}],
        },
        headers=auth_headers,
    )
    assert relay.status_code == 200, relay.text
    ledger = client.put(
        f"/agents/{agent['id']}/connectors/ledger",
        json={
            "proof_required": True,
            "peer_callers": [{"agent": "acme-dev", "connector": "relay"}],
            "peer_upload_url": _UPLOAD_URL,
        },
        headers=auth_headers,
    )
    assert ledger.status_code == 200, ledger.text
    assert ledger.json()["peer_callers"] == [relay.json()["audience"]]
    assert ledger.json()["peer_upload_url"] == _UPLOAD_URL
    rendered = _render(client, auth_headers, agent["id"], ver)
    relay_bearer, relay_digest = _credential()
    ledger_bearer, ledger_digest = _credential()
    assert _register(client, auth_headers, agent["id"], "relay", relay_digest).status_code == 200
    assert _register(client, auth_headers, agent["id"], "ledger", ledger_digest).status_code == 200
    signer = ConnectorProofSigner(Settings())
    tenant = UUID(relay.json()["tenant_id"])
    wl_jwks = client.get("/.well-known/curie/workload/jwks.json").content
    ap_jwks = client.get("/.well-known/curie/approval/jwks.json").content
    return {
        "agent": agent,
        "stranger": stranger,
        "ver": ver,
        "rendered": rendered,
        "relay": relay.json(),
        "ledger": ledger.json(),
        "relay_bearer": relay_bearer,
        "ledger_bearer": ledger_bearer,
        "signer": signer,
        "tenant": tenant,
        "origin": agent_subject(tenant, UUID(agent["id"])),
        "keys": PinnedKeys(wl_jwks, ap_jwks),
    }


def _parent(peers: dict[str, Any], *, audience: str, subject: str | None = None) -> str:
    signed = peers["signer"].mint_workload(
        tenant_id=peers["tenant"],
        audience=audience,
        subject=subject or peers["origin"],
        scope="mcp",
    )
    return str(signed.token)


def test_peer_render_mounts_the_credential_and_admits_the_caller(
    client: TestClient, auth_headers: dict[str, str], peers: dict[str, Any]
) -> None:
    manifests = peers["rendered"]["manifests"]
    assert all(m["kind"] != "Secret" for m in manifests)
    relay_obj = "acme-rel-acme-dev-mcp-relay"
    ledger_obj = "acme-rel-acme-dev-mcp-ledger"
    names = {m["metadata"]["name"] for m in manifests if m["kind"] == "Deployment"}
    assert {relay_obj, ledger_obj} <= names, names

    relay_env = _container_env(manifests, relay_obj, "server")
    assert relay_env["CURIE_CONNECTOR_PEER_CREDENTIAL_FILE"] == (
        "/var/run/curie/connector-peer-credential/credential"
    )
    assert relay_env["CURIE_CONNECTOR_PEER_EXCHANGE_URL"] == (
        "https://curie-api.curie.svc.cluster.local:8443/v1/connector-proofs/peer-exchange"
    )
    targets = json.loads(relay_env["CURIE_CONNECTOR_PEER_TARGETS"])
    assert set(targets) == {"acme-dev/ledger"}
    assert targets["acme-dev/ledger"]["audience"] == peers["ledger"]["audience"]
    assert targets["acme-dev/ledger"]["upload_url"] == _UPLOAD_URL
    assert targets["acme-dev/ledger"]["mcp_url"].startswith(f"http://{ledger_obj}.acme-ns.svc")

    ledger_proxy = _container_env(manifests, ledger_obj, "caller-proxy")
    assert json.loads(ledger_proxy["CURIE_CALLER_PROXY_PEER_CALLERS"]) == [
        peers["relay"]["audience"]
    ]
    assert json.loads(ledger_proxy["CURIE_CALLER_PROXY_PEER_ADMITS"]) == [peers["origin"]]

    ingress = next(
        m
        for m in manifests
        if m["kind"] == "NetworkPolicy" and m["metadata"]["name"] == f"{ledger_obj}-allow-ingress"
    )
    peer_rules = [
        rule
        for rule in ingress["spec"]["ingress"]
        if any(
            src.get("podSelector", {}).get("matchLabels", {}).get("app.kubernetes.io/name")
            == relay_obj
            for src in rule.get("from", [])
        )
    ]
    assert len(peer_rules) == 1, ingress["spec"]["ingress"]

    identities = {p["connector"]: p for p in peers["rendered"]["proxy_identities"]}
    assert identities["relay"]["peer_credential_secret_name"] == f"{relay_obj}-peer-credential"
    assert identities["relay"]["registered_peer_credential_sha256"] is None

    # The first render also gives ledger, which sorts before its target relay, its target.
    ledger_env = _container_env(manifests, ledger_obj, "server")
    assert set(json.loads(ledger_env["CURIE_CONNECTOR_PEER_TARGETS"])) == {"acme-dev/relay"}
    assert identities["ledger"]["peer_credential_secret_name"] == f"{ledger_obj}-peer-credential"

    # A second render reports the registered digest, so the reconciler keeps the Secret.
    again = _render(client, auth_headers, peers["agent"]["id"], peers["ver"])
    again_ids = {p["connector"]: p for p in again["proxy_identities"]}
    assert again_ids["relay"]["registered_peer_credential_sha256"] is not None
    listed = client.get(f"/agents/{peers['agent']['id']}/connectors", headers=auth_headers)
    rows = {row["connector"]: row for row in listed.json()}
    assert rows["relay"]["has_peer_credential"] is True
    assert "peer_credential_sha256" not in listed.text


def test_peer_exchange_mints_a_connector_subject_for_the_originating_agent(
    client: TestClient, peers: dict[str, Any]
) -> None:
    parent_token = _parent(peers, audience=peers["relay"]["audience"])
    ok = _exchange(
        client,
        peers["relay_bearer"],
        parent_token,
        {"aud": peers["ledger"]["audience"], "scope": "mcp"},
    )
    assert ok.status_code == 200, ok.text
    assert ok.headers["cache-control"] == "no-store"
    assert set(ok.json()) == {"workload_token"}
    verifier = Verifier(peers["signer"].issuer, peers["ledger"]["audience"], peers["keys"])
    claims = verifier.verify_workload([("X-Curie-Workload", ok.json()["workload_token"])], "mcp")
    assert claims.sub == peers["relay"]["audience"]
    assert claims.act is not None and claims.act.sub == peers["origin"]
    assert claims.aud == peers["ledger"]["audience"]
    parent_claims = Verifier(
        peers["signer"].issuer, peers["relay"]["audience"], peers["keys"]
    ).verify_workload([("X-Curie-Workload", parent_token)], "mcp")
    assert claims.exp <= parent_claims.exp

    digest = hashlib.sha256(b"upload body").hexdigest()
    upload = _exchange(
        client,
        peers["relay_bearer"],
        parent_token,
        {"aud": peers["ledger"]["audience"], "scope": "upload", "body_sha256": digest},
    )
    assert upload.status_code == 200, upload.text
    up_claims = verifier.verify_workload(
        [("X-Curie-Workload", upload.json()["workload_token"])], "upload", digest
    )
    assert up_claims.sub == peers["relay"]["audience"]
    assert up_claims.act is not None and up_claims.act.sub == peers["origin"]


def test_peer_exchange_refuses_a_second_hop_and_wrong_audiences(
    client: TestClient, peers: dict[str, Any]
) -> None:
    parent_token = _parent(peers, audience=peers["relay"]["audience"])
    first = _exchange(
        client,
        peers["relay_bearer"],
        parent_token,
        {"aud": peers["ledger"]["audience"], "scope": "mcp"},
    )
    assert first.status_code == 200, first.text
    peer_token = first.json()["workload_token"]

    # The receiver presents the peer token it received to call back: no second hop.
    second = _exchange(
        client,
        peers["ledger_bearer"],
        peer_token,
        {"aud": peers["relay"]["audience"], "scope": "mcp"},
    )
    assert second.status_code == 403, second.text
    assert second.json()["detail"] == "binding_mismatch"

    tenant = peers["relay"]["tenant_id"]
    for aud in (
        peers["relay"]["audience"],
        f"urn:curie:connector:{tenant}:{uuid4()}",
        f"urn:curie:connector:{uuid4()}:{peers['ledger']['id']}",
        "urn:curie:connector:not-a-urn",
    ):
        refused = _exchange(
            client, peers["relay_bearer"], parent_token, {"aud": aud, "scope": "mcp"}
        )
        assert refused.status_code == 403, (aud, refused.text)
        assert refused.json()["detail"] == "wrong_audience", aud

    # A parent token addressed to another connector is not the caller's to exchange.
    foreign = _parent(peers, audience=peers["ledger"]["audience"])
    refused = _exchange(
        client, peers["relay_bearer"], foreign, {"aud": peers["ledger"]["audience"], "scope": "mcp"}
    )
    assert refused.status_code == 403
    assert refused.json()["detail"] == "wrong_audience"


def test_peer_exchange_refuses_bad_credentials_parents_and_bindings(
    client: TestClient, auth_headers: dict[str, str], peers: dict[str, Any]
) -> None:
    body = {"aud": peers["ledger"]["audience"], "scope": "mcp"}
    parent_token = _parent(peers, audience=peers["relay"]["audience"])

    plain = client.post(
        "/v1/connector-proofs/peer-exchange",
        json=body,
        headers={
            "Authorization": f"Bearer {peers['relay_bearer']}",
            "X-Curie-Workload": parent_token,
            "X-Forwarded-Proto": "https",
        },
    )
    assert plain.status_code == 403
    assert plain.json() == {"detail": "https_required"}

    unknown, _ = _credential()
    for bearer in (None, unknown, "short", peers["relay_bearer"] + "A"):
        resp = _exchange(client, bearer, parent_token, body)
        assert resp.status_code == 401, (bearer, resp.text)
        assert resp.json() == {"detail": "invalid_peer_credential"}
        assert resp.headers["www-authenticate"] == "Bearer"
        assert resp.headers["cache-control"] == "no-store"
    doubled = client.post(
        _PEER_URL,
        json=body,
        headers=[
            ("Authorization", f"Bearer {peers['relay_bearer']}"),
            ("Authorization", f"Bearer {peers['relay_bearer']}"),
            ("X-Curie-Workload", parent_token),
        ],
    )
    assert doubled.status_code == 401
    assert client.post(_PEER_URL, json=body, headers=auth_headers).status_code == 401

    missing = _exchange(client, peers["relay_bearer"], None, body)
    assert missing.status_code == 403 and missing.json()["detail"] == "missing"
    tampered = parent_token[:-4] + ("AAAA" if not parent_token.endswith("AAAA") else "BBBB")
    for token, code in (
        ("not-a-token", "malformed"),
        (f"{parent_token},{parent_token}", "malformed"),
        (tampered, "bad_signature"),
    ):
        resp = _exchange(client, peers["relay_bearer"], token, body)
        assert resp.status_code == 403, (code, resp.text)
        assert resp.json()["detail"] == code

    digest = hashlib.sha256(b"x").hexdigest()
    for bad_body in (
        {"aud": peers["ledger"]["audience"], "scope": "upload"},
        {"aud": peers["ledger"]["audience"], "scope": "mcp", "body_sha256": digest},
    ):
        resp = _exchange(client, peers["relay_bearer"], parent_token, bad_body)
        assert resp.status_code == 403, (bad_body, resp.text)
        assert resp.json()["detail"] == "binding_mismatch"

    # An origin agent the receiving connector does not admit.
    stranger = agent_subject(peers["tenant"], UUID(peers["stranger"]["id"]))
    stranger_parent = _parent(peers, audience=peers["relay"]["audience"], subject=stranger)
    resp = _exchange(client, peers["relay_bearer"], stranger_parent, body)
    assert resp.status_code == 403 and resp.json()["detail"] == "binding_mismatch"

    # A connector the target does not list as a peer caller (ledger is not listed by
    # itself), and a target that has dropped the caller, are refused.
    agent_id = peers["agent"]["id"]
    dropped = client.put(
        f"/agents/{agent_id}/connectors/ledger",
        json={"proof_required": True, "peer_callers": []},
        headers=auth_headers,
    )
    assert dropped.status_code == 200, dropped.text
    resp = _exchange(client, peers["relay_bearer"], parent_token, body)
    assert resp.status_code == 403 and resp.json()["detail"] == "wrong_audience"
    restored = client.put(
        f"/agents/{agent_id}/connectors/ledger",
        json={
            "proof_required": True,
            "peer_callers": [{"agent": "acme-dev", "connector": "relay"}],
        },
        headers=auth_headers,
    )
    assert restored.status_code == 200
    assert _exchange(client, peers["relay_bearer"], parent_token, body).status_code == 200

    # Turning proof off on either end refuses the exchange.
    for connector in ("ledger", "relay"):
        off = client.put(
            f"/agents/{agent_id}/connectors/{connector}",
            json={"proof_required": False},
            headers=auth_headers,
        )
        assert off.status_code == 200, off.text
        resp = _exchange(client, peers["relay_bearer"], parent_token, body)
        # Proof off forgets peer state: ledger is no peer target, relay holds no credential.
        expected = (
            (403, "wrong_audience") if connector == "ledger" else (401, "invalid_peer_credential")
        )
        assert (resp.status_code, resp.json()["detail"]) == expected, connector
        on = client.put(
            f"/agents/{agent_id}/connectors/{connector}",
            json={"proof_required": True},
            headers=auth_headers,
        )
        assert on.status_code == 200


def test_peer_credential_registration_replaces_revokes_and_refuses_reuse(
    client: TestClient, auth_headers: dict[str, str], peers: dict[str, Any]
) -> None:
    agent_id = peers["agent"]["id"]
    body = {"aud": peers["ledger"]["audience"], "scope": "mcp"}
    parent_token = _parent(peers, audience=peers["relay"]["audience"])

    # Another connector's digest is refused with 409; a malformed digest is a 422.
    stolen = hashlib.sha256(b"unused").hexdigest()
    assert _register(client, auth_headers, agent_id, "ledger", stolen).status_code == 200
    conflict = _register(client, auth_headers, agent_id, "relay", stolen)
    assert conflict.status_code == 409, conflict.text
    assert _register(client, auth_headers, agent_id, "relay", "ABC").status_code == 422
    assert _register(client, auth_headers, agent_id, "missing", stolen).status_code == 404

    # Re-registering the same digest is idempotent; a new one revokes the old credential.
    new_bearer, new_digest = _credential()
    assert _register(client, auth_headers, agent_id, "relay", new_digest).status_code == 200
    assert _register(client, auth_headers, agent_id, "relay", new_digest).status_code == 200
    old = _exchange(client, peers["relay_bearer"], parent_token, body)
    assert old.status_code == 401
    assert _exchange(client, new_bearer, parent_token, body).status_code == 200


def test_peer_caller_configuration_is_validated(
    client: TestClient, auth_headers: dict[str, str], peers: dict[str, Any]
) -> None:
    agent_id = peers["agent"]["id"]
    for payload in (
        {"peer_callers": [{"agent": "acme-missing", "connector": "relay"}]},
        {"peer_callers": [{"agent": "acme-dev", "connector": "ledger"}]},
        {"peer_callers": [{"agent": "acme-dev", "connector": "Bad_Name"}]},
        {"peer_upload_url": "ftp://acme/upload"},
        {"peer_upload_url": "https://acme.example/"},
        {"peer_upload_url": "https://user:pw@acme.example/upload"},
        {"peer_upload_url": "https://acme.example/upload?x=1"},
    ):
        resp = client.put(
            f"/agents/{agent_id}/connectors/ledger",
            json={"proof_required": True, **payload},
            headers=auth_headers,
        )
        assert resp.status_code == 422, (payload, resp.text)
    cleared = client.put(
        f"/agents/{agent_id}/connectors/ledger",
        json={"proof_required": True, "peer_upload_url": None},
        headers=auth_headers,
    )
    assert cleared.status_code == 200
    assert cleared.json()["peer_upload_url"] is None
    assert cleared.json()["peer_callers"] == [peers["relay"]["audience"]]


def test_a_connector_that_loses_its_peer_targets_loses_its_credential(
    client: TestClient, auth_headers: dict[str, str], peers: dict[str, Any]
) -> None:
    agent_id = peers["agent"]["id"]
    parent_token = _parent(peers, audience=peers["relay"]["audience"])
    body = {"aud": peers["ledger"]["audience"], "scope": "mcp"}
    assert _exchange(client, peers["relay_bearer"], parent_token, body).status_code == 200

    # Ledger stops admitting relay: relay renders no peer credential, and the API
    # forgets its digest, so the old credential is unknown even if ledger re-admits it.
    dropped = client.put(
        f"/agents/{agent_id}/connectors/ledger",
        json={"proof_required": True, "peer_callers": []},
        headers=auth_headers,
    )
    assert dropped.status_code == 200, dropped.text
    rendered = _render(client, auth_headers, agent_id, peers["ver"])
    identities = {p["connector"]: p for p in rendered["proxy_identities"]}
    assert identities["relay"]["peer_credential_secret_name"] is None
    listed = client.get(f"/agents/{agent_id}/connectors", headers=auth_headers)
    rows = {row["connector"]: row for row in listed.json()}
    assert rows["relay"]["has_peer_credential"] is False
    readmitted = client.put(
        f"/agents/{agent_id}/connectors/ledger",
        json={
            "proof_required": True,
            "peer_callers": [{"agent": "acme-dev", "connector": "relay"}],
        },
        headers=auth_headers,
    )
    assert readmitted.status_code == 200, readmitted.text
    refused = _exchange(client, peers["relay_bearer"], parent_token, body)
    assert refused.status_code == 401, refused.text
    assert refused.json() == {"detail": "invalid_peer_credential"}


def test_a_hosted_connector_turned_remote_forgets_its_peer_state(
    client: TestClient,
    auth_headers: dict[str, str],
    peers: dict[str, Any],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # With proof required install-wide, turning the row's flag off keeps ledger a
    # proof connector, so only the remote conversion itself can forget its state.
    monkeypatch.setenv("CURIE_CONNECTOR_PROOF_REQUIRED", "true")
    get_settings.cache_clear()
    agent_id = peers["agent"]["id"]
    listed = client.get(f"/agents/{agent_id}/connectors", headers=auth_headers)
    before = {row["connector"]: row for row in listed.json()}["ledger"]
    assert before["peer_mcp_url"] is not None
    assert before["has_peer_credential"] is True

    # Ledger drops proof, then the next bundle declares it as a remote connector.
    off = client.put(
        f"/agents/{agent_id}/connectors/ledger",
        json={"proof_required": False},
        headers=auth_headers,
    )
    assert off.status_code == 200, off.text
    remote = _upload_bundle(
        client,
        auth_headers,
        agent_id,
        "connectors:\n"
        "  ledger:\n"
        "    url: https://ledger.example.com/mcp\n"
        "  relay:\n"
        "    image: acme/relay:1.0\n"
        "    workload_proof_verification: true\n",
    )
    _render(client, auth_headers, agent_id, remote)
    _assert_ledger_is_no_peer(client, auth_headers, peers)


def _assert_ledger_is_no_peer(
    client: TestClient,
    auth_headers: dict[str, str],
    peers: dict[str, Any],
    toward: tuple[int, str] = (401, "invalid_peer_credential"),
) -> None:
    """Ledger holds no peer state, and no exchange reaches it or comes from it.

    ``toward`` is the refusal for relay's exchange toward ledger: a render that
    drops ledger also leaves relay with no target, so relay's own credential
    is gone too; without a render relay keeps it and ledger is no target.
    """
    listed = client.get(f"/agents/{peers['agent']['id']}/connectors", headers=auth_headers)
    ledger = {row["connector"]: row for row in listed.json()}["ledger"]
    assert ledger["peer_mcp_url"] is None
    assert ledger["has_peer_credential"] is False
    resp = _exchange(
        client,
        peers["relay_bearer"],
        _parent(peers, audience=peers["relay"]["audience"]),
        {"aud": peers["ledger"]["audience"], "scope": "mcp"},
    )
    assert (resp.status_code, resp.json().get("detail")) == toward, resp.status_code
    origin = _exchange(
        client,
        peers["ledger_bearer"],
        _parent(peers, audience=peers["ledger"]["audience"]),
        {"aud": peers["relay"]["audience"], "scope": "mcp"},
    )
    assert origin.status_code == 401, origin.status_code


def _deploy(client: TestClient, auth_headers: dict[str, str], agent_id: str, ver: str) -> str:
    resp = client.post(
        "/deployments",
        json={"agent_id": agent_id, "version_id": ver, "environment": "dev"},
        headers=auth_headers,
    )
    assert resp.status_code == 201, resp.text
    return str(resp.json()["id"])


def test_a_connector_no_active_version_declares_forgets_its_peer_state(
    client: TestClient, auth_headers: dict[str, str], peers: dict[str, Any]
) -> None:
    agent_id = peers["agent"]["id"]
    first = _deploy(client, auth_headers, agent_id, peers["ver"])
    without = _upload_bundle(
        client,
        auth_headers,
        agent_id,
        "connectors:\n  relay:\n    image: acme/relay:1.0\n    workload_proof_verification: true\n",
    )

    # Rendering a version no deployment runs changes nothing.
    _render(client, auth_headers, agent_id, without)
    listed = client.get(f"/agents/{agent_id}/connectors", headers=auth_headers)
    assert {row["connector"]: row for row in listed.json()}["ledger"]["has_peer_credential"]

    # Once deployed, ledger stays a peer while the older active deployment declares it.
    _deploy(client, auth_headers, agent_id, without)
    _render(client, auth_headers, agent_id, without)
    listed = client.get(f"/agents/{agent_id}/connectors", headers=auth_headers)
    assert {row["connector"]: row for row in listed.json()}["ledger"]["has_peer_credential"]

    ended = client.delete(f"/deployments/{first}", headers=auth_headers)
    assert ended.status_code == 204, ended.text
    _render(client, auth_headers, agent_id, without)
    _assert_ledger_is_no_peer(client, auth_headers, peers)


def test_turning_proof_off_forgets_peer_state_before_any_render(
    client: TestClient, auth_headers: dict[str, str], peers: dict[str, Any]
) -> None:
    agent_id = peers["agent"]["id"]
    for proof_required in (False, True):
        resp = client.put(
            f"/agents/{agent_id}/connectors/ledger",
            json={"proof_required": proof_required},
            headers=auth_headers,
        )
        assert resp.status_code == 200, resp.text
    # Proof is back on, but no render has recorded ledger as a peer again.
    _assert_ledger_is_no_peer(client, auth_headers, peers, toward=(403, "wrong_audience"))


# --- edge 2 transition walk ----------------------------------------------------------

_HOSTED = "    image: acme/{name}:1.0\n    workload_proof_verification: true\n"
_REMOTE = "    url: https://{name}.example.com/mcp\n"
# Columns that carry identity or time rather than configuration; every other column
# of curie.hosted_connector_registrations is compared.
# ``state_token_generation`` (ADR 0311) is a monotonic revocation counter bumped
# whenever hosted admission is withdrawn, not a configuration column.
_IDENTITY_COLUMNS = {
    "id",
    "tenant_id",
    "agent_id",
    "created_at",
    "updated_at",
    "state_token_generation",
}


def _bundle(**connectors: str) -> str:
    body = "".join(
        f"  {name}:\n" + (_HOSTED if kind == "hosted" else _REMOTE).format(name=name)
        for name, kind in sorted(connectors.items())
    )
    return "connectors:\n" + body


def _registration_rows(agent_id: str) -> list[dict[str, Any]]:
    import asyncio

    from sqlalchemy import text
    from sqlalchemy.ext.asyncio import create_async_engine

    async def read() -> list[dict[str, Any]]:
        engine = create_async_engine(get_settings().database_url)
        try:
            async with engine.connect() as conn:
                result = await conn.execute(
                    text(
                        "SELECT * FROM curie.hosted_connector_registrations "
                        "WHERE agent_id = :agent_id"
                    ),
                    {"agent_id": agent_id},
                )
                return [dict(row) for row in result.mappings()]
        finally:
            await engine.dispose()

    return asyncio.run(read())


def _stored_state(agent_id: str, agent_name: str) -> dict[str, dict[str, Any]]:
    """Every configuration column per connector, with identities made comparable."""
    rows = _registration_rows(agent_id)
    names = {str(row["id"]): row["connector"] for row in rows}

    def plain(value: Any) -> Any:
        return value.replace(agent_name, "<agent>") if isinstance(value, str) else value

    state: dict[str, dict[str, Any]] = {}
    for row in rows:
        assert row.keys() >= _IDENTITY_COLUMNS
        item: dict[str, Any] = {}
        for column, value in row.items():
            if column in _IDENTITY_COLUMNS:
                continue
            if column == "peer_callers" and value is not None:
                value = sorted(names.get(str(v), str(v)) for v in value)
            elif column == "admitted_agents" and value is not None:
                value = sorted(plain(v) for v in value)
            elif column in {"peer_credential_sha256", "proxy_public_key"}:
                # Generated per install: compare whether one is registered.
                value = value is not None
            else:
                value = plain(value)
            item[column] = value
        state[row["connector"]] = item
    return state


class _Install:
    """One agent driven through operator config, deploy, render and reconciler passes."""

    def __init__(self, client: TestClient, auth_headers: dict[str, str], agent: dict[str, Any]):
        self.client, self.headers, self.agent = client, auth_headers, agent
        self.deployments: list[str] = []

    def configure(self, connector: str, payload: dict[str, Any]) -> None:
        resp = self.client.put(
            f"/agents/{self.agent['id']}/connectors/{connector}",
            json=payload,
            headers=self.headers,
        )
        assert resp.status_code == 200, (connector, resp.text)

    def roll_out(self, bundle: str) -> None:
        """Upload, deploy as the only active version, render, then one reconciler pass."""
        ver = _upload_bundle(self.client, self.headers, self.agent["id"], bundle)
        new = _deploy(self.client, self.headers, self.agent["id"], ver)
        for old in self.deployments:
            ended = self.client.delete(f"/deployments/{old}", headers=self.headers)
            assert ended.status_code == 204, ended.text
        self.deployments = [new]
        rendered = _render(self.client, self.headers, self.agent["id"], ver)
        for identity in rendered["proxy_identities"]:
            if not identity["registered_public_key"]:
                _provision_proxy_key(
                    self.client, self.headers, self.agent["id"], rendered, identity["connector"]
                )
            if (
                identity["peer_credential_secret_name"]
                and not identity["registered_peer_credential_sha256"]
            ):
                _, digest = _credential()
                registered = _register(
                    self.client, self.headers, self.agent["id"], identity["connector"], digest
                )
                assert registered.status_code == 200, registered.text

    def state(self) -> dict[str, dict[str, Any]]:
        return _stored_state(self.agent["id"], self.agent["name"])


def test_peer_state_after_each_transition_matches_a_clean_render(
    client: TestClient,
    auth_headers: dict[str, str],
    clean_db: None,
    proof_env: dict[str, Path],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Walk one install through every way a connector stops being a hosted peer.

    After each step the stored registrations must equal what a fresh agent gets
    from that step's final configuration alone, over every configuration column.
    """

    def global_proof(on: bool) -> None:
        monkeypatch.setenv("CURIE_CONNECTOR_PROOF_REQUIRED", "true" if on else "false")
        get_settings.cache_clear()

    def peers_config(name: str, relay_proof: bool, ledger_proof: bool) -> list[Any]:
        return [
            (
                "relay",
                {
                    "proof_required": relay_proof,
                    "peer_callers": [{"agent": name, "connector": "ledger"}],
                },
            ),
            (
                "ledger",
                {
                    "proof_required": ledger_proof,
                    "peer_callers": [{"agent": name, "connector": "relay"}],
                    "peer_upload_url": _UPLOAD_URL,
                },
            ),
        ]

    # (label, global proof, relay proof, ledger proof, bundle)
    steps = [
        ("hosted peers", False, True, True, _bundle(ledger="hosted", relay="hosted")),
        ("ledger turned remote", True, True, False, _bundle(ledger="remote", relay="hosted")),
        ("relay removed", True, True, False, _bundle(ledger="hosted")),
        (
            "relay proof off under global proof",
            True,
            False,
            False,
            _bundle(ledger="hosted", relay="hosted"),
        ),
        (
            "ledger proof on, global off",
            False,
            False,
            True,
            _bundle(ledger="hosted", relay="hosted"),
        ),
        (
            "ledger proof true to false",
            False,
            False,
            False,
            _bundle(ledger="hosted", relay="hosted"),
        ),
    ]

    walked = _Install(client, auth_headers, _create_agent(client, auth_headers, "acme-walk"))
    for index, (label, on, relay_proof, ledger_proof, bundle) in enumerate(steps):
        global_proof(on)
        for connector, payload in peers_config("acme-walk", relay_proof, ledger_proof):
            walked.configure(connector, payload)
        walked.roll_out(bundle)

        name = f"acme-clean-{index}"
        clean = _Install(client, auth_headers, _create_agent(client, auth_headers, name))
        for connector, payload in peers_config(name, relay_proof, ledger_proof):
            clean.configure(connector, payload)
        clean.roll_out(bundle)

        got, want = walked.state(), clean.state()
        differences = {
            (connector, column): (
                got.get(connector, {}).get(column),
                want.get(connector, {}).get(column),
            )
            for connector in got.keys() | want.keys()
            for column in got.get(connector, {}).keys() | want.get(connector, {}).keys()
            if got.get(connector, {}).get(column) != want.get(connector, {}).get(column)
        }
        assert got.keys() == want.keys() and not differences, (label, differences)
