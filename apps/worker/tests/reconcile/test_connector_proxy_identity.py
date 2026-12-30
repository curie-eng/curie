"""Tests for worker-local Ed25519 proxy identity generation and key rotation (ADR 0297)."""

from __future__ import annotations

import base64
import json
from typing import Any

import pytest
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from cryptography.hazmat.primitives.serialization import load_pem_private_key
from curie_worker.connector_agent import RenderedConnectors, reconcile_agent
from curie_worker.connector_proxy_identity import ProxyIdentitySpec, extract_live_public_key
from curie_worker.connector_reconcile import OWNER_LABEL
from plugin_format.connector_render import PROXY_KEY_GENERATION_ANNOTATION

_TENANT = "11111111-1111-4111-8111-111111111111"
_REG_ID = "22222222-2222-4222-8222-222222222222"
_ISSUER = "urn:curie:installation:33333333-3333-4333-8333-333333333333"
_AUDIENCE = f"urn:curie:connector:{_TENANT}:{_REG_ID}"
_EXCHANGE_AUD = f"{_ISSUER}:connector-proof-exchange"
_SECRET_NAME = "acme-rel-acme-bot-mcp-billing-proxy-identity"


def _spec(
    *, key_generation: int = 1, registered_public_key: str | None = None
) -> ProxyIdentitySpec:
    return ProxyIdentitySpec(
        connector="billing",
        registration_id=_REG_ID,
        tenant_id=_TENANT,
        audience=_AUDIENCE,
        issuer=_ISSUER,
        exchange_audience=_EXCHANGE_AUD,
        secret_name=_SECRET_NAME,
        labels={
            "app.kubernetes.io/name": "acme-rel-acme-bot-mcp-billing",
            "app.kubernetes.io/part-of": "acme-rel",
            "app.kubernetes.io/component": "mcp-connector",
        },
        key_generation=key_generation,
        registered_public_key=registered_public_key,
    )


def _deployment(gen: int = 1) -> dict[str, Any]:
    return {
        "apiVersion": "apps/v1",
        "kind": "Deployment",
        "metadata": {
            "name": "acme-rel-acme-bot-mcp-billing",
            "labels": {"app.kubernetes.io/component": "mcp-connector"},
        },
        "spec": {
            "template": {
                "metadata": {"annotations": {PROXY_KEY_GENERATION_ANNOTATION: str(gen)}},
                "spec": {"containers": [{"name": "server", "image": "acme/billing:1.0"}]},
            }
        },
    }


class _FakeCluster:
    def __init__(self) -> None:
        self.objects: dict[tuple[str, str], dict[str, Any]] = {}
        self.applied: list[tuple[str, str]] = []
        self.deleted: list[tuple[str, str]] = []

    def list_owned(self, namespace: str, owner: str) -> list[dict[str, Any]]:
        del namespace
        return [
            dict(obj)
            for obj in self.objects.values()
            if (obj.get("metadata", {}).get("labels") or {}).get(OWNER_LABEL) == owner
        ]

    def apply(self, namespace: str, obj: dict[str, Any]) -> None:
        del namespace
        stored = json.loads(json.dumps(obj))
        # Emulate Kubernetes storing stringData as base64-encoded data.
        if stored.get("kind") == "Secret" and "stringData" in stored:
            raw_map = stored.pop("stringData")
            stored["data"] = {
                k: base64.b64encode(v.encode("utf-8")).decode("ascii") for k, v in raw_map.items()
            }
        key = (str(stored["kind"]), str(stored["metadata"]["name"]))
        self.objects[key] = stored
        self.applied.append(key)

    def delete(self, namespace: str, kind: str, name: str) -> None:
        del namespace
        self.objects.pop((kind, name), None)
        self.deleted.append((kind, name))


class _FakeSource:
    def __init__(self, rendered: RenderedConnectors) -> None:
        self.current = rendered
        self.registered: list[tuple[str, str, int, str]] = []
        self.fail_register = False

    def rendered(self, *, agent_id: str, version_id: str) -> RenderedConnectors:
        del agent_id, version_id
        return self.current

    def register_proxy_public_key(
        self,
        *,
        agent_id: str,
        connector: str,
        key_generation: int,
        proxy_public_key: str,
    ) -> None:
        if self.fail_register:
            raise RuntimeError("transient API registration error")
        self.registered.append((agent_id, connector, key_generation, proxy_public_key))


def test_reconciler_generates_local_keypair_registers_only_public_key_and_converges() -> None:
    cluster = _FakeCluster()
    source = _FakeSource(
        RenderedConnectors(manifests=[_deployment(1)], proxy_identities=[_spec(key_generation=1)])
    )

    out1 = reconcile_agent(
        source,
        cluster,
        agent="acme-bot",
        agent_id="agent-1",
        version_id="ver-1",
        namespace="acme-ns",
    )
    assert out1.ok
    assert ("Secret", _SECRET_NAME) in cluster.objects
    assert len(source.registered) == 1
    agent_id, connector, gen, pub_b64 = source.registered[0]
    assert (agent_id, connector, gen) == ("agent-1", "billing", 1)
    assert "PRIVATE KEY" not in pub_b64

    live_secret = cluster.objects[("Secret", _SECRET_NAME)]
    assert live_secret["metadata"]["labels"][OWNER_LABEL] == "acme-bot"
    assert live_secret["metadata"]["labels"]["app.kubernetes.io/component"] == "mcp-connector"
    assert live_secret["metadata"]["annotations"][PROXY_KEY_GENERATION_ANNOTATION] == "1"
    doc = json.loads(base64.b64decode(live_secret["data"]["identity.json"]).decode("utf-8"))
    key = load_pem_private_key(doc["private_key_pem"].encode("ascii"), password=None)
    assert isinstance(key, Ed25519PrivateKey)
    assert extract_live_public_key(live_secret, _spec(key_generation=1)) == pub_b64

    # Steady-state pass with registered_public_key populated is a clean no-op.
    cluster.applied.clear()
    source.registered.clear()
    source.current = RenderedConnectors(
        manifests=[_deployment(1)],
        proxy_identities=[_spec(key_generation=1, registered_public_key=pub_b64)],
    )
    out2 = reconcile_agent(
        source,
        cluster,
        agent="acme-bot",
        agent_id="agent-1",
        version_id="ver-1",
        namespace="acme-ns",
    )
    assert out2.ok
    assert cluster.applied == []
    assert source.registered == []
    assert cluster.deleted == []


def test_reconciler_recovers_registration_rotates_and_prunes_proxy_secret() -> None:
    cluster = _FakeCluster()
    source = _FakeSource(
        RenderedConnectors(manifests=[_deployment(1)], proxy_identities=[_spec(key_generation=1)])
    )
    source.fail_register = True

    # Crash between Secret write and public-key registration leaves Secret in place.
    with pytest.raises(RuntimeError, match="transient API registration error"):
        reconcile_agent(
            source,
            cluster,
            agent="acme-bot",
            agent_id="agent-1",
            version_id="ver-1",
            namespace="acme-ns",
        )
    assert ("Secret", _SECRET_NAME) in cluster.objects
    first_secret_data = cluster.objects[("Secret", _SECRET_NAME)]["data"]["identity.json"]

    # Next tick reuses the existing generation-1 Secret and registers ONLY its public key.
    source.fail_register = False
    cluster.applied.clear()
    out_recover = reconcile_agent(
        source,
        cluster,
        agent="acme-bot",
        agent_id="agent-1",
        version_id="ver-1",
        namespace="acme-ns",
    )
    assert out_recover.ok
    assert ("Secret", _SECRET_NAME) not in cluster.applied
    assert cluster.objects[("Secret", _SECRET_NAME)]["data"]["identity.json"] == first_secret_data
    assert len(source.registered) == 1
    pub1 = source.registered[0][3]

    # Rotation bumps generation -> fresh keypair written, new public key registered,
    # and Deployment rolled.
    cluster.applied.clear()
    source.registered.clear()
    source.current = RenderedConnectors(
        manifests=[_deployment(2)],
        proxy_identities=[_spec(key_generation=2, registered_public_key=None)],
    )
    out_rot = reconcile_agent(
        source,
        cluster,
        agent="acme-bot",
        agent_id="agent-1",
        version_id="ver-1",
        namespace="acme-ns",
    )
    assert out_rot.ok
    assert ("Secret", _SECRET_NAME) in cluster.applied
    assert ("Deployment", "acme-rel-acme-bot-mcp-billing") in cluster.applied
    assert len(source.registered) == 1
    assert source.registered[0][2] == 2
    pub2 = source.registered[0][3]
    assert pub2 != pub1

    # Disabling proof_required (no proxy_identities) prunes the proxy identity Secret cleanly.
    source.current = RenderedConnectors(manifests=[_deployment(2)], proxy_identities=[])
    out_prune = reconcile_agent(
        source,
        cluster,
        agent="acme-bot",
        agent_id="agent-1",
        version_id="ver-1",
        namespace="acme-ns",
    )
    assert out_prune.ok
    assert ("Secret", _SECRET_NAME) in cluster.deleted
    assert ("Secret", _SECRET_NAME) not in cluster.objects


def test_reconciler_refuses_silently_overwriting_mismatched_registered_key() -> None:
    cluster = _FakeCluster()
    other_pub = base64.urlsafe_b64encode(bytes(range(32))).rstrip(b"=").decode("ascii")
    source = _FakeSource(
        RenderedConnectors(
            manifests=[_deployment(1)],
            proxy_identities=[_spec(key_generation=1, registered_public_key=other_pub)],
        )
    )
    with pytest.raises(RuntimeError, match="rotate_proxy_key"):
        reconcile_agent(
            source,
            cluster,
            agent="acme-bot",
            agent_id="agent-1",
            version_id="ver-1",
            namespace="acme-ns",
        )
    assert ("Secret", _SECRET_NAME) not in cluster.objects
