"""Hosted renderer tests for ADR 0297 hosted peer calls."""

from __future__ import annotations

import base64
import json
from typing import Any

import pytest
from plugin_format import connector_render as r
from plugin_format.connectors import ConnectorSpec

_CALLER_PUBLIC = base64.b64encode(bytes(range(32))).decode("ascii")
_TENANT = "22222222-2222-4222-8222-222222222222"
_AUDIENCE = f"urn:curie:connector:{_TENANT}:33333333-3333-4333-8333-333333333333"
_HOSTED = ConnectorSpec(
    image="ghcr.io/example/connector:1.0.0", port=8000, workload_proof_verification=True
)


def _proxy() -> r.ConnectorProxy:
    return r.ConnectorProxy(
        image="ghcr.io/curie-eng/curie-worker:0.1.0", public_keys=(_CALLER_PUBLIC,)
    )


def _proof(**overrides: Any) -> Any:
    fields: dict[str, Any] = {
        "issuer": "urn:curie:installation:11111111-1111-4111-8111-111111111111",
        "audience": _AUDIENCE,
        "jwks_origin": "https://curie-api.curie.svc.cluster.local:8443",
        "ca_configmap_name": "curie-connector-proof-ca",
        "ca_configmap_key": "ca.crt",
        "proxy_identity_secret_name": "curie-acme-mcp-billing-proxy-identity",
        "proxy_key_generation": 1,
    }
    fields.update(overrides)
    return r.ConnectorProof(**fields)


def _env_map(container: dict[str, Any]) -> dict[str, Any]:
    return {entry["name"]: entry.get("value") for entry in container.get("env", [])}


_PEER_AUD = f"urn:curie:connector:{_TENANT}:44444444-4444-4444-8444-444444444444"
_AGENT_URN = f"urn:curie:agent:{_TENANT}:55555555-5555-4555-8555-555555555555"
_TARGET = r.PeerTarget(
    name="acme/ledger",
    audience=_PEER_AUD,
    mcp_url="http://curie-acme-mcp-ledger.curie.svc:8480/mcp",
    upload_url="http://curie-acme-ledger-upload.curie.svc:8481/v1/upload",
)
_CALLER = r.PeerCaller(audience=_PEER_AUD, agent="acme", connector="relay")


def _render(proof: Any, spec: ConnectorSpec = _HOSTED) -> list[dict[str, Any]]:
    return r.render(
        release="curie",
        agent="acme",
        namespace="curie",
        app_name="curie",
        connector="billing",
        spec=spec,
        secret_name="curie-acme-connector-secrets",
        proxy=_proxy(),
        proof=proof,
    )


def _containers(objects: list[dict[str, Any]]) -> dict[str, dict[str, Any]]:
    deployment = next(obj for obj in objects if obj["kind"] == "Deployment")
    return {c["name"]: c for c in deployment["spec"]["template"]["spec"]["containers"]}


def _pod(objects: list[dict[str, Any]]) -> dict[str, Any]:
    deployment = next(obj for obj in objects if obj["kind"] == "Deployment")
    return dict(deployment["spec"]["template"]["spec"])


def test_peer_targets_mount_the_credential_only_in_the_server() -> None:
    secret = r.peer_credential_secret_name("curie", "acme", "billing")
    assert secret == "curie-acme-mcp-billing-peer-credential"
    objects = _render(_proof(peer_targets=(_TARGET,), peer_credential_secret_name=secret))
    assert all(obj["kind"] != "Secret" for obj in objects)
    containers = _containers(objects)
    server = next(c for n, c in containers.items() if n != r.CALLER_PROXY_CONTAINER)
    proxy = containers[r.CALLER_PROXY_CONTAINER]
    env = _env_map(server)
    assert env["CURIE_CONNECTOR_PEER_CREDENTIAL_FILE"] == r.CONNECTOR_PEER_CREDENTIAL_MOUNT_PATH
    assert env["CURIE_CONNECTOR_PEER_EXCHANGE_URL"] == (
        "https://curie-api.curie.svc.cluster.local:8443/v1/connector-proofs/peer-exchange"
    )
    assert json.loads(env["CURIE_CONNECTOR_PEER_TARGETS"]) == {
        "acme/ledger": {
            "audience": _PEER_AUD,
            "mcp_url": _TARGET.mcp_url,
            "upload_url": _TARGET.upload_url,
        }
    }
    assert not any(name.startswith("CURIE_CONNECTOR_PEER_") for name in _env_map(proxy))
    server_mounts = {m["name"]: m for m in server.get("volumeMounts", [])}
    assert server_mounts["connector-peer-credential"] == {
        "name": "connector-peer-credential",
        "mountPath": r.CONNECTOR_PEER_CREDENTIAL_MOUNT_DIR,
        "readOnly": True,
    }
    assert "connector-peer-credential" not in {m["name"] for m in proxy.get("volumeMounts", [])}
    volumes = {v["name"]: v for v in _pod(objects)["volumes"]}
    assert volumes["connector-peer-credential"]["secret"] == {
        "secretName": secret,
        "items": [{"key": "credential", "path": "credential"}],
        "defaultMode": 0o440,
        "optional": False,
    }


def test_peer_callers_reach_the_proxy_and_open_ingress_on_the_proxy_port_only() -> None:
    objects = _render(_proof(peer_callers=(_CALLER,), peer_admits=(_AGENT_URN,)))
    containers = _containers(objects)
    proxy_env = _env_map(containers[r.CALLER_PROXY_CONTAINER])
    assert json.loads(proxy_env["CURIE_CALLER_PROXY_PEER_CALLERS"]) == [_PEER_AUD]
    assert json.loads(proxy_env["CURIE_CALLER_PROXY_PEER_ADMITS"]) == [_AGENT_URN]
    server = next(c for n, c in containers.items() if n != r.CALLER_PROXY_CONTAINER)
    assert json.loads(_env_map(server)["CURIE_CONNECTOR_PROOF_PEER_CALLERS"]) == [_PEER_AUD]
    assert "CURIE_CONNECTOR_PEER_TARGETS" not in _env_map(server)

    ingress = next(
        obj
        for obj in objects
        if obj["kind"] == "NetworkPolicy" and obj["metadata"]["name"].endswith("-allow-ingress")
    )
    peer_rules = [
        rule
        for rule in ingress["spec"]["ingress"]
        if any(
            src.get("podSelector", {}).get("matchLabels", {}).get("app.kubernetes.io/name")
            == "curie-acme-mcp-relay"
            for src in rule.get("from", [])
        )
    ]
    assert len(peer_rules) == 1
    assert [p["port"] for p in peer_rules[0]["ports"]] == [r.caller_proxy_port(_HOSTED)]

    plain = _render(_proof())
    plain_ingress = next(
        obj
        for obj in plain
        if obj["kind"] == "NetworkPolicy" and obj["metadata"]["name"].endswith("-allow-ingress")
    )
    assert len(plain_ingress["spec"]["ingress"]) == len(ingress["spec"]["ingress"]) - 1
    for container in _containers(plain).values():
        assert not any("PEER" in name for name in _env_map(container))


@pytest.mark.parametrize(
    "overrides",
    [
        {"peer_targets": (_TARGET,)},
        {"peer_credential_secret_name": "curie-acme-mcp-billing-peer-credential"},
        {"peer_targets": (_TARGET, _TARGET), "peer_credential_secret_name": "x-peer-credential"},
        {"peer_callers": (_CALLER, _CALLER)},
        {"peer_callers": (r.PeerCaller(audience=_AUDIENCE, agent="acme", connector="billing"),)},
        {"peer_admits": ("urn:curie:agent:not-a-urn",)},
        {"peer_admits": (_AGENT_URN, _AGENT_URN)},
    ],
)
def test_peer_proof_config_is_validated(overrides: dict[str, Any]) -> None:
    with pytest.raises(ValueError):
        _proof(**overrides)


@pytest.mark.parametrize(
    "fields",
    [
        {"name": "ledger"},
        {"audience": "urn:curie:agent:x"},
        {"mcp_url": "http://curie-acme-mcp-ledger.curie.svc:8480/other"},
        {"mcp_url": "ftp://curie-acme-mcp-ledger.curie.svc/mcp"},
        {"upload_url": "http://curie-acme-ledger-upload.curie.svc:8481"},
    ],
)
def test_peer_target_is_validated(fields: dict[str, Any]) -> None:
    base = {
        "name": _TARGET.name,
        "audience": _TARGET.audience,
        "mcp_url": _TARGET.mcp_url,
        "upload_url": _TARGET.upload_url,
    }
    with pytest.raises(ValueError):
        r.PeerTarget(**{**base, **fields})


@pytest.mark.parametrize(
    "spec",
    [
        ConnectorSpec(
            image="ghcr.io/example/connector:1.0.0",
            workload_proof_verification=True,
            env={"CURIE_CONNECTOR_PEER_TARGETS": "{}"},
        ),
        ConnectorSpec(
            image="ghcr.io/example/connector:1.0.0",
            workload_proof_verification=True,
            secrets=["CURIE_CONNECTOR_PEER_CREDENTIAL_FILE"],
        ),
        ConnectorSpec(
            image="ghcr.io/example/connector:1.0.0",
            workload_proof_verification=True,
            secret_files={"CRED": "/var/run/curie/connector-peer-credential/credential"},
        ),
    ],
)
def test_bundle_cannot_shadow_peer_config(spec: ConnectorSpec) -> None:
    with pytest.raises(ValueError, match="connector_proof_config_conflict"):
        _render(
            _proof(
                peer_targets=(_TARGET,),
                peer_credential_secret_name="curie-acme-mcp-billing-peer-credential",
            ),
            spec,
        )
