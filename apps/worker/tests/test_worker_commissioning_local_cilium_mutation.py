"""Mutation-killing coverage for the local Cilium engine identity, ADR 0236.

@spec PROTECTED-COMMISSIONING-5. These tests pin the values, branches and call
arguments of ``curie_worker.commissioning_local_cilium`` that the existing suite
leaves unasserted: the profile label, the exact node document, the accepted and
defaulted agent configuration flags, the operator lineage checks, the identity
document's members and order, and the client's method and path allow-list.
Nothing here is an enforcement observation.
"""

from __future__ import annotations

import asyncio
import copy
from collections.abc import Callable
from typing import Any

import httpx
import pytest
from curie_worker.commissioning_local_cilium import (
    CILIUM_AGENT_OBJECTS,
    CILIUM_POLICY_COLLECTIONS,
    PROFILE_LABEL,
    CiliumIdentity,
    CiliumReader,
    LocalCiliumAPI,
    observe_cilium,
)
from curie_worker.managed_cni_identity import WorkloadReader
from curie_worker.managed_cni_probe_kit import (
    ProbeKitRefused,
    sha256_canonical,
)

PROFILE = "d8-local"
NODES = ("d8-local", "d8-local-m02")
PROT = "prot"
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

NODE_INFO_FIELDS = (
    "kubeletVersion",
    "kernelVersion",
    "containerRuntimeVersion",
    "osImage",
    "architecture",
    "operatingSystem",
)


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


def observe(state: dict[str, Any], eligible: tuple[str, ...] = NODES) -> CiliumIdentity:
    return asyncio.run(observe_cilium(FakeReader(state), profile=PROFILE, eligible_nodes=eligible))


def refused(change: Callable[[dict[str, Any]], None]) -> None:
    state = installation()
    change(state)
    with pytest.raises(ProbeKitRefused):
        observe(state)


def _config(state: dict[str, Any]) -> dict[str, Any]:
    return state[CONFIG]["data"]  # type: ignore[no-any-return]


def _nodes_of(state: dict[str, Any]) -> list[dict[str, Any]]:
    return state["nodes"]  # type: ignore[no-any-return]


def _rs_items(state: dict[str, Any]) -> list[dict[str, Any]]:
    return state[OPERATOR_RS]["items"]  # type: ignore[no-any-return]


# --- Constants and the fixed read surface -----------------------------------


def test_the_profile_label_is_the_minikube_profile_label() -> None:
    assert PROFILE_LABEL == "minikube.k8s.io/name"


def test_the_reader_alias_is_the_shared_workload_reader() -> None:
    assert CiliumReader is WorkloadReader


def test_the_cilium_surface_constants_are_exact() -> None:
    assert CILIUM_POLICY_COLLECTIONS[0].endswith("/ciliumnetworkpolicies")
    assert CILIUM_POLICY_COLLECTIONS[1].endswith("/ciliumclusterwidenetworkpolicies")
    assert [r.name for r in CILIUM_AGENT_OBJECTS] == [
        "cilium-config",
        "cilium",
        "cilium-envoy",
        "cilium-operator",
    ]
    assert [r.resource for r in CILIUM_AGENT_OBJECTS] == [
        "configmaps",
        "daemonsets",
        "daemonsets",
        "deployments",
    ]


# --- Nodes ------------------------------------------------------------------


def test_a_node_document_is_the_name_uid_and_exact_node_info() -> None:
    identity = observe(installation())
    assert identity.document["nodes"] == [
        {
            "name": "d8-local",
            "uid": "uid-d8-local",
            "kubeletVersion": "v1.35.1",
            "kernelVersion": "6.12.76",
            "containerRuntimeVersion": "docker://29.2.1",
            "osImage": "Debian GNU/Linux 12 (bookworm)",
            "architecture": "arm64",
            "operatingSystem": "linux",
        },
        {
            "name": "d8-local-m02",
            "uid": "uid-d8-local-m02",
            "kubeletVersion": "v1.35.1",
            "kernelVersion": "6.12.76",
            "containerRuntimeVersion": "docker://29.2.1",
            "osImage": "Debian GNU/Linux 12 (bookworm)",
            "architecture": "arm64",
            "operatingSystem": "linux",
        },
    ]


def test_node_documents_are_sorted_by_name_regardless_of_list_order() -> None:
    state = installation()
    _nodes_of(state).reverse()
    identity = observe(state)
    assert [node["name"] for node in identity.document["nodes"]] == list(NODES)
    assert identity.digest == observe(installation()).digest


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


def test_a_node_without_profile_labels_refuses() -> None:
    refused(lambda s: _nodes_of(s)[0]["metadata"].pop("labels"))


def test_a_node_without_a_uid_refuses() -> None:
    refused(lambda s: _nodes_of(s)[0]["metadata"].pop("uid"))


@pytest.mark.parametrize("field", NODE_INFO_FIELDS)
def test_a_node_missing_any_node_info_field_refuses(field: str) -> None:
    refused(lambda s: _nodes_of(s)[0]["status"]["nodeInfo"].pop(field))


def test_eligible_nodes_compare_independently_of_their_order() -> None:
    identity = observe(installation(), eligible=tuple(reversed(NODES)))
    assert identity.digest == observe(installation()).digest


def test_duplicate_eligible_nodes_refuse() -> None:
    # Two listed nodes share one name, so the found names equal the duplicated
    # eligible list; only the uniqueness check refuses it.
    state = installation()
    state["nodes"] = [_node("d8-local"), _node("d8-local")]
    state["nodes"][1]["metadata"]["uid"] = "uid-duplicate"
    with pytest.raises(ProbeKitRefused):
        observe(state, eligible=("d8-local", "d8-local"))


# --- Agent configuration ----------------------------------------------------


def test_the_config_document_is_the_uid_and_data() -> None:
    identity = observe(installation())
    assert identity.document["config"] == {
        "uid": "cfg",
        "data": {
            "enable-policy": "default",
            "enable-ipv4": "true",
            "enable-ipv6": "false",
        },
    }


def test_the_config_data_must_be_a_mapping_of_strings() -> None:
    refused(lambda s: s[CONFIG].update({"data": ["enable-ipv4"]}))
    refused(lambda s: _config(s).update({"enable-ipv4": True}))


def test_the_policy_mode_always_is_enforcing() -> None:
    state = installation()
    _config(state).update({"enable-policy": "always"})
    assert observe(state).families == ("ipv4",)


def test_an_absent_audit_mode_means_audit_is_off() -> None:
    state = installation()
    assert "policy-audit-mode" not in _config(state)
    assert observe(state).families == ("ipv4",)


def test_an_absent_networkpolicy_flag_means_kubernetes_networkpolicy_is_enabled() -> None:
    state = installation()
    assert "enable-k8s-networkpolicy" not in _config(state)
    assert observe(state).families == ("ipv4",)


def test_an_explicit_true_networkpolicy_flag_is_accepted() -> None:
    state = installation()
    _config(state).update({"enable-k8s-networkpolicy": "true"})
    assert observe(state).families == ("ipv4",)


def test_a_non_true_networkpolicy_flag_refuses() -> None:
    refused(lambda s: _config(s).update({"enable-k8s-networkpolicy": "True"}))


def test_the_family_flags_accept_only_the_lowercase_true_string() -> None:
    state = installation()
    _config(state).update({"enable-ipv4": "True", "enable-ipv6": "false"})
    with pytest.raises(ProbeKitRefused):
        observe(state)


def test_a_config_with_a_deletion_timestamp_refuses() -> None:
    refused(lambda s: s[CONFIG]["metadata"].update({"deletionTimestamp": "2026-10-21T12:00:00Z"}))


# --- Operator lineage -------------------------------------------------------


def test_the_operator_set_is_recorded_with_its_current_replicaset_and_revision() -> None:
    identity = observe(installation())
    assert identity.document["operator_set"] == {"uid": RS_UID, "revision": "2"}


def test_a_replicaset_list_with_a_continue_token_refuses() -> None:
    refused(lambda s: s[OPERATOR_RS].update({"metadata": {"continue": "next"}}))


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


def test_a_replicaset_without_the_revision_annotation_is_not_current() -> None:
    state = installation()
    _rs_items(state)[0]["metadata"].pop("annotations")
    with pytest.raises(ProbeKitRefused):
        observe(state)


def test_the_current_replicaset_is_found_regardless_of_list_order() -> None:
    state = installation()
    _rs_items(state).reverse()
    assert observe(state).document["operator_set"] == {"uid": RS_UID, "revision": "2"}


def test_a_non_controller_owner_reference_is_ignored() -> None:
    state = installation()
    _rs_items(state)[1]["metadata"]["ownerReferences"].append(
        {"kind": "Deployment", "uid": "other", "controller": False}
    )
    assert observe(state).document["operator_set"] == {"uid": RS_UID, "revision": "2"}


def test_two_current_replicasets_refuse() -> None:
    refused(
        lambda s: _rs_items(s).append(
            {
                "metadata": {
                    "uid": "77777777-7777-4777-8777-777777777777",
                    "annotations": {REVISION: "2"},
                    "ownerReferences": [{"kind": "Deployment", "uid": OP_UID, "controller": True}],
                }
            }
        )
    )


def test_operator_pods_listed_with_a_continue_token_refuse() -> None:
    refused(lambda s: s[OPERATOR_PODS].update({"metadata": {"continue": "next"}}))


# --- The identity document --------------------------------------------------


def test_the_document_has_exactly_the_identity_members() -> None:
    identity = observe(installation())
    assert set(identity.document) == {
        "profile",
        "nodes",
        "config",
        "version",
        "workloads",
        "operator_set",
        "pods",
        "kube_proxy",
    }
    assert identity.document["profile"] == PROFILE


def test_the_version_is_the_reduced_api_server_facts() -> None:
    identity = observe(installation())
    assert identity.document["version"] == {
        "gitVersion": "v1.35.1",
        "gitCommit": None,
        "platform": "linux/arm64",
    }


def test_workloads_are_recorded_in_agent_envoy_operator_order() -> None:
    identity = observe(installation())
    assert [workload["name"] for workload in identity.document["workloads"]] == [
        "agent",
        "envoy",
        "operator",
    ]
    assert [workload["uid"] for workload in identity.document["workloads"]] == [
        DS_UID,
        ENVOY_UID,
        OP_UID,
    ]
    assert [workload["generation"] for workload in identity.document["workloads"]] == [3, 3, 3]


def test_the_agent_and_envoy_workloads_carry_their_template_images() -> None:
    identity = observe(installation())
    workloads = {workload["name"]: workload for workload in identity.document["workloads"]}
    assert workloads["agent"]["images"] == [AGENT]
    assert workloads["envoy"]["images"] == [ENVOY]
    assert workloads["operator"]["images"] == [OPERATOR]


def test_pods_are_grouped_by_workload_name_under_their_controllers() -> None:
    identity = observe(installation())
    pods = identity.document["pods"]
    assert set(pods) == {"agent", "envoy", "operator"}
    assert [pod["node"] for pod in pods["agent"]] == list(NODES)
    assert [pod["node"] for pod in pods["envoy"]] == list(NODES)
    assert {pod["owner"] for pod in pods["agent"]} == {DS_UID}
    assert {pod["owner"] for pod in pods["envoy"]} == {ENVOY_UID}
    assert [pod["owner"] for pod in pods["operator"]] == [RS_UID]


def test_the_kube_proxy_document_records_the_tagged_workload_and_its_pod_digests() -> None:
    identity = observe(installation())
    proxy = identity.document["kube_proxy"]
    assert proxy["workload"]["name"] == "kube-proxy"
    assert proxy["workload"]["uid"] == PROXY_UID
    assert proxy["workload"]["images"] == [PROXY_IMAGE]
    assert [pod["node"] for pod in proxy["pods"]] == list(NODES)
    assert {pod["containers"][0][1] for pod in proxy["pods"]} == {PROXY_ID}
    assert proxy["config"] == {
        "uid": "proxy-cfg",
        "data": {"config.conf": 'mode: ""\nclusterCIDR: 10.244.0.0/16\n'},
    }


def test_agent_pods_listed_with_a_continue_token_refuse() -> None:
    refused(lambda s: s[AGENT_PODS].update({"metadata": {"continue": "next"}}))


# --- Digest and refusal of structural damage --------------------------------


def test_the_digest_is_the_canonical_hash_of_the_document() -> None:
    identity = observe(installation())
    assert identity.digest == sha256_canonical(identity.document)
    assert identity.families == ("ipv4",)
    assert isinstance(identity.families, tuple)


def test_the_repr_shows_families_and_digest_but_not_the_document() -> None:
    identity = observe(installation())
    shown = repr(identity)
    assert "ipv4" in shown
    assert identity.digest in shown
    # The document holds the full agent configuration, which must stay out of repr.
    assert "enable-ipv4" not in shown
    assert "d8-local-m02" not in shown


def test_a_changed_node_uid_changes_the_digest() -> None:
    state = installation()
    _nodes_of(state)[1]["metadata"]["uid"] = "uid-replaced"
    assert observe(state).digest != observe(installation()).digest


def test_a_changed_config_uid_changes_the_digest() -> None:
    state = installation()
    state[CONFIG]["metadata"]["uid"] = "cfg-2"
    assert observe(state).digest != observe(installation()).digest


@pytest.mark.parametrize(
    "change",
    [
        # Structural damage in the module's own readers surfaces as a refusal,
        # never the raw exception type.
        lambda s: _nodes_of(s)[0].pop("status"),
        lambda s: s[CONFIG]["metadata"].pop("uid"),
        lambda s: s[AGENT_DS].pop("status"),
        lambda s: _nodes_of(s)[0].update({"metadata": "not-a-mapping"}),
        lambda s: _nodes_of(s)[0]["status"].update({"conditions": "Ready"}),
        lambda s: s[OPERATOR_DEPLOYMENT]["metadata"].pop("annotations"),
    ],
)
def test_structural_damage_refuses_rather_than_raising(
    change: Callable[[dict[str, Any]], None],
) -> None:
    refused(change)


# --- The client's fixed reads -----------------------------------------------


def api(handler: Any) -> LocalCiliumAPI:
    client = LocalCiliumAPI.__new__(LocalCiliumAPI)
    client._namespaces = frozenset({"probe-a", PROT})
    client._origin = "https://127.0.0.1:6443"
    client._client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    return client


def test_the_client_sends_get_and_returns_the_json_document() -> None:
    seen: list[tuple[str, str]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append((request.method, request.url.path))
        return httpx.Response(200, json={"metadata": {"uid": "cfg"}, "data": {}})

    client = api(handler)
    document = asyncio.run(client.read("/api/v1/namespaces/kube-system/configmaps/cilium-config"))
    assert document == {"metadata": {"uid": "cfg"}, "data": {}}
    assert seen == [("GET", "/api/v1/namespaces/kube-system/configmaps/cilium-config")]


@pytest.mark.parametrize(
    "path",
    [
        # The other kube-proxy form the managed identity reads is not this module's.
        "/apis/apps/v1/namespaces/kube-system/daemonsets?labelSelector=k8s-app%3Dkube-proxy",
        "/api/v1/namespaces/kube-system/pods?labelSelector=component%3Dkube-proxy",
        "/apis/apps/v1/namespaces/kube-system/deployments",
        "/api/v1/namespaces/kube-system/pods",
        "/api/v1/namespaces/kube-system/pods?labelSelector=k8s-app%3Dcilium&x=1",
        "/api/v1/namespaces/prot/configmaps/cilium-config",
    ],
)
def test_the_client_refuses_paths_outside_its_fixed_reads(path: str) -> None:
    def handler(request: httpx.Request) -> httpx.Response:  # pragma: no cover - unreachable
        raise AssertionError("no request may be sent for a refused path")

    client = api(handler)
    with pytest.raises(ProbeKitRefused):
        asyncio.run(client.read(path))


def _sent(path: str) -> str:
    path, _, query = path.partition("?")
    return path + "?" + query


def test_the_client_accepts_every_path_this_module_reads() -> None:
    seen: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request.url.path + "?" + request.url.query.decode())
        return httpx.Response(200, json={"items": []})

    client = api(handler)
    paths = [path for path in installation() if path != "nodes"]
    for path in paths:
        asyncio.run(client.read(path))
    assert seen == [_sent(path) for path in paths]
    assert len(seen) == len(installation()) - 1
