"""Mutation tests for ``curie_worker.commissioning_local_cilium``."""

from __future__ import annotations

import asyncio
import copy
from collections.abc import Callable
from typing import Any

import pytest
from curie_worker.commissioning_local_cilium import (
    PROFILE_LABEL,
    CiliumIdentity,
    observe_cilium,
)
from curie_worker.managed_cni_probe_kit import (
    ProbeKitRefused,
)

PROFILE = "d8-local"
NODES = ("d8-local", "d8-local-m02")
DS_UID = "11111111-1111-4111-8111-111111111111"
ENVOY_UID = "22222222-2222-4222-8222-222222222222"
OP_UID = "33333333-3333-4333-8333-333333333333"
RS_UID = "44444444-4444-4444-8444-444444444444"
AGENT = "quay.io/cilium/cilium@sha256:" + "a" * 64
ENVOY = "quay.io/cilium/cilium-envoy@sha256:" + "b" * 64
OPERATOR = "quay.io/cilium/operator-generic@sha256:" + "c" * 64
PROXY_UID = "55555555-5555-4555-8555-555555555555"
OLD_RS_UID = "66666666-6666-4666-8666-666666666666"
PROXY_IMAGE = "registry.k8s.io/kube-proxy:v1.35.1"
PROXY_ID = "registry.k8s.io/kube-proxy@sha256:" + "e" * 64
REVISION = "deployment.kubernetes.io/revision"
VERSION = "/version"
CONFIG = "/api/v1/namespaces/kube-system/configmaps/cilium-config"
PROXY_DS = "/apis/apps/v1/namespaces/kube-system/daemonsets/kube-proxy"
PROXY_PODS = "/api/v1/namespaces/kube-system/pods?labelSelector=k8s-app%3Dkube-proxy"
PROXY_CONFIG = "/api/v1/namespaces/kube-system/configmaps/kube-proxy"
OPERATOR_DEPLOYMENT = "/apis/apps/v1/namespaces/kube-system/deployments/cilium-operator"
OPERATOR_RS = (
    "/apis/apps/v1/namespaces/kube-system/replicasets?labelSelector=io.cilium%2Fapp%3Doperator"
)
OPERATOR_PODS = "/api/v1/namespaces/kube-system/pods?labelSelector=io.cilium%2Fapp%3Doperator"
AGENT_PODS = "/api/v1/namespaces/kube-system/pods?labelSelector=k8s-app%3Dcilium"
ENVOY_PODS = "/api/v1/namespaces/kube-system/pods?labelSelector=k8s-app%3Dcilium-envoy"
AGENT_DS = "/apis/apps/v1/namespaces/kube-system/daemonsets/cilium"
ENVOY_DS = "/apis/apps/v1/namespaces/kube-system/daemonsets/cilium-envoy"


def _node(name: str) -> dict[str, Any]:
    return {
        "metadata": {"name": name, "uid": "uid-" + name, "labels": {PROFILE_LABEL: PROFILE}},
        "status": {
            "conditions": [{"type": "Ready", "status": "True"}],
            "nodeInfo": {
                "kubeletVersion": "v1.35.1",
                "kernelVersion": "6.12.76",
                "containerRuntimeVersion": "docker://29.2.1",
                "osImage": "Debian GNU/Linux 12 (bookworm)",
                "architecture": "arm64",
                "operatingSystem": "linux",
            },
        },
    }


def _workload(kind: str, uid: str, image: str, **status: int) -> dict[str, Any]:
    return {
        "kind": kind,
        "metadata": {"uid": uid, "generation": 3},
        "spec": {"template": {"spec": {"containers": [{"name": "main", "image": image}]}}},
        "status": {"observedGeneration": 3, **status},
    }


def _daemonset(uid: str, image: str) -> dict[str, Any]:
    n = len(NODES)
    return _workload(
        "DaemonSet",
        uid,
        image,
        desiredNumberScheduled=n,
        numberReady=n,
        updatedNumberScheduled=n,
        numberAvailable=n,
    )


def _pod(name: str, node: str, owner_kind: str, owner_uid: str, image: str) -> dict[str, Any]:
    return {
        "metadata": {
            "name": name,
            "uid": "uid-" + name,
            "ownerReferences": [{"kind": owner_kind, "uid": owner_uid, "controller": True}],
        },
        "spec": {"nodeName": node},
        "status": {
            "phase": "Running",
            "conditions": [{"type": "Ready", "status": "True"}],
            "containerStatuses": [
                {
                    "name": "main",
                    "ready": True,
                    "restartCount": 0,
                    "state": {"running": {}},
                    "imageID": image,
                }
            ],
        },
    }


def _replicaset(uid: str, revision: str) -> dict[str, Any]:
    return {
        "metadata": {
            "uid": uid,
            "annotations": {REVISION: revision},
            "ownerReferences": [{"kind": "Deployment", "uid": OP_UID, "controller": True}],
        }
    }


def _operator() -> dict[str, Any]:
    deployment = _workload(
        "Deployment", OP_UID, OPERATOR, replicas=1, readyReplicas=1, updatedReplicas=1
    )
    deployment["metadata"]["annotations"] = {REVISION: "2"}
    return deployment


def _proxy_daemonset() -> dict[str, Any]:
    proxy = _daemonset(PROXY_UID, PROXY_ID)
    proxy["spec"]["template"]["spec"]["containers"][0]["image"] = PROXY_IMAGE
    return proxy


def installation() -> dict[str, Any]:
    return {
        "nodes": [_node(name) for name in NODES],
        VERSION: {"gitVersion": "v1.35.1", "platform": "linux/arm64", "major": "1"},
        PROXY_DS: _proxy_daemonset(),
        PROXY_PODS: {
            "items": [
                _pod("proxy-" + str(i), node, "DaemonSet", PROXY_UID, PROXY_ID)
                for i, node in enumerate(NODES)
            ]
        },
        PROXY_CONFIG: {
            "metadata": {"uid": "proxy-cfg"},
            "data": {"config.conf": 'mode: ""\nclusterCIDR: 10.244.0.0/16\n'},
        },
        OPERATOR_RS: {"items": [_replicaset(RS_UID, "2"), _replicaset(OLD_RS_UID, "1")]},
        CONFIG: {
            "metadata": {"uid": "cfg"},
            "data": {"enable-policy": "default", "enable-ipv4": "true", "enable-ipv6": "false"},
        },
        AGENT_DS: _daemonset(DS_UID, AGENT),
        ENVOY_DS: _daemonset(ENVOY_UID, ENVOY),
        OPERATOR_DEPLOYMENT: _operator(),
        AGENT_PODS: {
            "items": [
                _pod("agent-" + str(i), node, "DaemonSet", DS_UID, AGENT)
                for i, node in enumerate(NODES)
            ]
        },
        ENVOY_PODS: {
            "items": [
                _pod("envoy-" + str(i), node, "DaemonSet", ENVOY_UID, ENVOY)
                for i, node in enumerate(NODES)
            ]
        },
        OPERATOR_PODS: {"items": [_pod("operator", NODES[0], "ReplicaSet", RS_UID, OPERATOR)]},
    }


class FakeReader:
    def __init__(self, state: dict[str, Any]) -> None:
        self.state = state

    async def read(self, path: str) -> dict[str, Any] | None:
        value = self.state.get(path)
        return copy.deepcopy(value)

    async def list_items(self, collection: str) -> list[dict[str, Any]] | None:
        assert collection == "nodes"
        value = self.state.get("nodes")
        return None if value is None else copy.deepcopy(value)


def observe(state: dict[str, Any]) -> CiliumIdentity:
    return asyncio.run(observe_cilium(FakeReader(state), profile=PROFILE, eligible_nodes=NODES))


def refused(change: Callable[[dict[str, Any]], None]) -> None:
    state = installation()
    change(state)
    with pytest.raises(ProbeKitRefused):
        observe(state)


def _nodes_of(state: dict[str, Any]) -> list[dict[str, Any]]:
    return state["nodes"]  # type: ignore[no-any-return]


def _rs_items(state: dict[str, Any]) -> list[dict[str, Any]]:
    return state[OPERATOR_RS]["items"]  # type: ignore[no-any-return]


def test_an_extra_non_ready_condition_is_ignored() -> None:
    state = installation()
    _nodes_of(state)[0]["status"]["conditions"].append(
        {"type": "MemoryPressure", "status": "False"}
    )
    assert observe(state).digest == observe(installation()).digest


def test_a_second_ready_condition_refuses() -> None:
    refused(
        lambda s: _nodes_of(s)[0]["status"]["conditions"].append(
            {"type": "Ready", "status": "True"}
        )
    )


def test_a_ready_condition_must_report_the_exact_true_string() -> None:
    refused(lambda s: _nodes_of(s)[0]["status"]["conditions"][0].update({"status": "true"}))


def test_every_replicaset_item_needs_exactly_one_controller_owner() -> None:
    def two_controllers(state: dict[str, Any]) -> None:
        _rs_items(state)[1]["metadata"]["ownerReferences"].append(
            {"kind": "Deployment", "uid": OP_UID, "controller": True}
        )

    def no_controllers(state: dict[str, Any]) -> None:
        _rs_items(state)[1]["metadata"].update({"ownerReferences": []})

    refused(two_controllers)
    refused(no_controllers)


def test_a_replicaset_owned_by_anything_but_a_deployment_refuses() -> None:
    refused(
        lambda s: _rs_items(s)[1]["metadata"]["ownerReferences"][0].update({"kind": "StatefulSet"})
    )


def test_a_non_controller_owner_reference_is_ignored() -> None:
    state = installation()
    _rs_items(state)[1]["metadata"]["ownerReferences"].append(
        {"kind": "Deployment", "uid": "other", "controller": False}
    )
    assert observe(state).document["operator_set"] == {"uid": RS_UID, "revision": "2"}


def test_the_repr_shows_families_and_digest_but_not_the_document() -> None:
    identity = observe(installation())
    shown = repr(identity)
    assert "ipv4" in shown
    assert identity.digest in shown
    # The document holds the full agent configuration, which must stay out of repr.
    assert "enable-ipv4" not in shown
    assert "d8-local-m02" not in shown
