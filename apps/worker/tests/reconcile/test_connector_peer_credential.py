"""ADR 0297 Run 6: the reconciler provisions a connector's peer credential Secret locally."""

from __future__ import annotations

import base64
import dataclasses
import hashlib
from typing import Any

import pytest
from curie_worker.connector_agent import RenderedConnectors, reconcile_agent
from curie_worker.connector_proxy_identity import ProxyIdentitySpec
from curie_worker.connector_reconcile import OWNER_LABEL

from apps.worker.tests.reconcile.test_connector_proxy_identity import (
    _deployment,
    _FakeCluster,
    _FakeSource,
    _spec,
)

_PEER_SECRET = "acme-rel-acme-bot-mcp-billing-peer-credential"


class _PeerSource(_FakeSource):
    def __init__(self, rendered: RenderedConnectors) -> None:
        super().__init__(rendered)
        self.peer_registered: list[tuple[str, str, str]] = []

    def register_peer_credential(
        self, *, agent_id: str, connector: str, credential_sha256: str
    ) -> None:
        self.peer_registered.append((agent_id, connector, credential_sha256))


def _peer_spec(registered: str | None = None, **overrides: Any) -> ProxyIdentitySpec:
    return dataclasses.replace(
        _spec(),
        peer_credential_secret_name=_PEER_SECRET,
        registered_peer_credential_sha256=registered,
        **overrides,
    )


def _reconcile(source: _FakeSource, cluster: _FakeCluster) -> Any:
    return reconcile_agent(
        source,
        cluster,
        agent="acme-bot",
        agent_id="agent-1",
        version_id="ver-1",
        namespace="acme-ns",
    )


def _live_text(cluster: _FakeCluster) -> str:
    data = cluster.objects[("Secret", _PEER_SECRET)]["data"]["credential"]
    return base64.b64decode(data).decode("ascii")


def _digest(text: str) -> str:
    return hashlib.sha256(base64.urlsafe_b64decode(text + "=")).hexdigest()


def test_reconciler_generates_the_peer_credential_and_registers_only_its_digest() -> None:
    cluster = _FakeCluster()
    source = _PeerSource(
        RenderedConnectors(manifests=[_deployment(1)], proxy_identities=[_peer_spec()])
    )
    assert _reconcile(source, cluster).ok
    secret = cluster.objects[("Secret", _PEER_SECRET)]
    assert secret["metadata"]["labels"][OWNER_LABEL] == "acme-bot"
    assert set(secret["data"]) == {"credential"}
    text = _live_text(cluster)
    assert len(text) == 43
    assert len(base64.urlsafe_b64decode(text + "=")) == 32
    assert source.peer_registered == [("agent-1", "billing", _digest(text))]
    assert text not in source.peer_registered[0][2]

    # Once the digest is registered, a pass changes nothing.
    cluster.applied.clear()
    source.peer_registered.clear()
    source.current = RenderedConnectors(
        manifests=[_deployment(1)],
        proxy_identities=[_peer_spec(_digest(text), registered_public_key=source.registered[0][3])],
    )
    assert _reconcile(source, cluster).ok
    assert cluster.applied == []
    assert source.peer_registered == []
    assert _live_text(cluster) == text


def test_reconciler_reregisters_a_live_credential_the_api_does_not_hold() -> None:
    cluster = _FakeCluster()
    source = _PeerSource(
        RenderedConnectors(manifests=[_deployment(1)], proxy_identities=[_peer_spec()])
    )
    assert _reconcile(source, cluster).ok
    text = _live_text(cluster)
    source.peer_registered.clear()
    source.current = RenderedConnectors(
        manifests=[_deployment(1)], proxy_identities=[_peer_spec("0" * 64)]
    )
    assert _reconcile(source, cluster).ok
    assert _live_text(cluster) == text
    assert source.peer_registered == [("agent-1", "billing", _digest(text))]


def test_reconciler_replaces_an_unusable_credential_and_prunes_an_unrendered_one() -> None:
    cluster = _FakeCluster()
    source = _PeerSource(
        RenderedConnectors(manifests=[_deployment(1)], proxy_identities=[_peer_spec()])
    )
    assert _reconcile(source, cluster).ok
    broken = cluster.objects[("Secret", _PEER_SECRET)]
    broken["data"]["credential"] = base64.b64encode(b"short").decode("ascii")
    source.peer_registered.clear()
    assert _reconcile(source, cluster).ok
    text = _live_text(cluster)
    assert len(text) == 43
    assert source.peer_registered == [("agent-1", "billing", _digest(text))]

    source.current = RenderedConnectors(manifests=[_deployment(1)], proxy_identities=[_spec()])
    assert _reconcile(source, cluster).ok
    assert ("Secret", _PEER_SECRET) in cluster.deleted
    assert ("Secret", _PEER_SECRET) not in cluster.objects


def test_reconciler_fails_closed_when_the_source_cannot_register_a_peer_credential() -> None:
    cluster = _FakeCluster()
    source = _FakeSource(
        RenderedConnectors(manifests=[_deployment(1)], proxy_identities=[_peer_spec()])
    )
    with pytest.raises(RuntimeError, match="registering peer credentials"):
        _reconcile(source, cluster)
    assert ("Secret", _PEER_SECRET) not in cluster.objects
