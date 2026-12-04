"""Mutation-killing tests for ``curie_worker.managed_cni_identity``.

``test_managed_cni_identity.py`` pins the end-to-end identity and its
invalidation. These tests pin the smaller details a mutation tool flips: the
module constants and regexes, every branch of the workload readers, the mode
and kube-proxy parsers, the placement matcher, the cloud describe contract,
the fact validators and the refusal paths of the fact producer.

Every test here must fail if the corresponding source detail is changed while
still passing against the module as written.
"""

from __future__ import annotations

import asyncio
import copy
from typing import Any

import pytest
from curie_worker import managed_cni_identity as mci
from curie_worker.managed_cni_cases import ResourceAttributes
from curie_worker.managed_cni_identity import (
    FACT_KIND,
    FACT_VERSION,
    IDENTITY_MEMBERS,
    CniIdentity,
    CniIdentityFact,
    ManagedIdentityAPI,
    ModeKey,
    Placement,
    ProviderEntry,
    Requirement,
    Toleration,
    WorkloadRef,
    api_version,
    cni_digest,
    eligible_nodes,
    identity_change,
    live,
    managed_cni_fact,
    observe_identity,
    observe_kube_proxy,
    rolled_out,
    running_pods,
)
from curie_worker.managed_cni_probe_kit import (
    PRODUCER_KIND,
    Measurement,
    ObservationEntry,
    ProbeKitRefused,
    producer_constants_digest,
    sha256_canonical,
)

DIGEST_A = "a" * 64
DIGEST_B = "b" * 64
DIGEST_C = "c" * 64
IMAGE = "docker.io/calico/node@sha256:" + DIGEST_A
TAG_IMAGE = "docker.io/calico/node:v3.30.0"
GUARD = "d" * 64


# ---------------------------------------------------------------------------
# Builders
# ---------------------------------------------------------------------------


def base_node(
    name: str = "n1",
    *,
    uid: str | None = None,
    labels: dict[str, str] | None = None,
    taints: list[dict[str, Any]] | None = None,
    unschedulable: bool = False,
    pod_cidrs: list[str] | None = None,
    address: str = "192.168.49.2",
    os_name: str = "linux",
    ready: str = "True",
) -> dict[str, Any]:
    value: dict[str, Any] = {
        "metadata": {
            "name": name,
            "uid": uid if uid is not None else "uid-" + name,
            "labels": {"kubernetes.io/os": "linux"} if labels is None else labels,
        },
        "spec": {
            "podCIDRs": ["10.244.0.0/24"] if pod_cidrs is None else pod_cidrs,
        },
        "status": {
            "conditions": [{"type": "Ready", "status": ready}],
            "addresses": [{"type": "InternalIP", "address": address}],
            "nodeInfo": {
                "operatingSystem": os_name,
                "kernelVersion": "6.12.76",
                "kubeletVersion": "v1.35.1",
                "containerRuntimeVersion": "docker://29.2.1",
                "osImage": "Debian GNU/Linux 12 (bookworm)",
            },
        },
    }
    if taints is not None:
        value["spec"]["taints"] = taints
    if unschedulable:
        value["spec"]["unschedulable"] = True
    return value


def base_pod(
    name: str = "p1",
    *,
    node: str = "n1",
    uid: str | None = None,
    owner_kind: str = "DaemonSet",
    owner_uid: str = "owner",
    controller: bool = True,
    phase: str = "Running",
    ready: str = "True",
    containers: list[dict[str, Any]] | None = None,
    init: list[dict[str, Any]] | None = None,
    ephemeral: list[dict[str, Any]] | None = None,
) -> dict[str, Any]:
    status: dict[str, Any] = {
        "phase": phase,
        "conditions": [{"type": "Ready", "status": ready}],
        "containerStatuses": [
            {
                "name": "c",
                "ready": True,
                "restartCount": 0,
                "state": {"running": {}},
                "imageID": "docker-pullable://x@sha256:" + DIGEST_A,
            }
        ]
        if containers is None
        else containers,
    }
    if init is not None:
        status["initContainerStatuses"] = init
    if ephemeral is not None:
        status["ephemeralContainerStatuses"] = ephemeral
    return {
        "metadata": {
            "name": name,
            "uid": uid if uid is not None else "uid-" + name,
            "ownerReferences": [{"kind": owner_kind, "uid": owner_uid, "controller": controller}],
            "labels": {},
        },
        "spec": {"nodeName": node},
        "status": status,
    }


def ds(
    *,
    uid: str = "ds-uid",
    name: str = "kube-proxy",
    image: str = IMAGE,
    desired: int = 2,
    init: list[dict[str, Any]] | None = None,
) -> dict[str, Any]:
    template = {"containers": [{"name": "kube-proxy", "image": image}]}
    if init is not None:
        template["initContainers"] = init
    return {
        "kind": "DaemonSet",
        "metadata": {"name": name, "uid": uid, "generation": 3},
        "spec": {"template": {"spec": template}},
        "status": {
            "observedGeneration": 3,
            "desiredNumberScheduled": desired,
            "numberReady": desired,
            "updatedNumberScheduled": desired,
            "numberAvailable": desired,
        },
    }


def deployment(
    *,
    uid: str = "dep-uid",
    name: str = "agent",
    replicas: int | None = 1,
    image: str = IMAGE,
) -> dict[str, Any]:
    spec: dict[str, Any] = {"template": {"spec": {"containers": [{"name": "a", "image": image}]}}}
    if replicas is not None:
        spec["replicas"] = replicas
    return {
        "kind": "Deployment",
        "metadata": {"name": name, "uid": uid, "generation": 4},
        "spec": spec,
        "status": {
            "observedGeneration": 4,
            "replicas": 1 if replicas is None else replicas,
            "readyReplicas": 1 if replicas is None else replicas,
            "updatedReplicas": 1 if replicas is None else replicas,
        },
    }


def config_map(data: dict[str, Any] | None = None, *, uid: str = "cfg") -> dict[str, Any]:
    return {
        "metadata": {"uid": uid},
        "data": {"config.conf": 'mode: "iptables"\n'} if data is None else data,
    }


def listed(*pods: dict[str, Any]) -> dict[str, Any]:
    return {"items": list(pods)}


def refuses(callable_: Any, *args: Any, **kwargs: Any) -> None:
    with pytest.raises(ProbeKitRefused):
        callable_(*args, **kwargs)


def run(coro: Any) -> Any:
    return asyncio.run(coro)


# ---------------------------------------------------------------------------
# Module constants and regexes
# ---------------------------------------------------------------------------


def test_module_constants_are_the_exact_clause_contract() -> None:
    assert mci.VERSION_PATH == "/version"
    assert mci.KUBE_PROXY == "/apis/apps/v1/namespaces/kube-system/daemonsets/kube-proxy"
    assert (
        mci.KUBE_PROXY_PODS
        == "/api/v1/namespaces/kube-system/pods?labelSelector=k8s-app%3Dkube-proxy"
    )
    assert mci.KUBE_PROXY_CONFIG == "/api/v1/namespaces/kube-system/configmaps/kube-proxy"
    assert (
        mci.KUBE_PROXY_SETS
        == "/apis/apps/v1/namespaces/kube-system/daemonsets?labelSelector=k8s-app%3Dkube-proxy"
    )
    assert (
        mci.KUBE_PROXY_STATIC
        == "/api/v1/namespaces/kube-system/pods?labelSelector=component%3Dkube-proxy"
    )
    assert mci._KUBE_PROXY_CHECKED == [
        "daemonset:kube-system/kube-proxy",
        "daemonsets:k8s-app=kube-proxy",
        "pods:component=kube-proxy",
        "pods:k8s-app=kube-proxy",
    ]
    assert mci._BLOCKING == frozenset({"NoSchedule", "NoExecute"})
    assert mci._TEMPLATE_HASH == "pod-template-hash"
    assert FACT_KIND == "managed_cni_fact"
    assert FACT_VERSION == 2
    assert mci.IDENTITY_MEMBERS == (
        "cni_plugin_images",
        "policy_agent_images",
        "enforcement_mode",
        "addon_configuration_digest",
        "dataplane_mode",
        "control_plane_version",
        "ip_families",
        "eligible_nodes",
    )


def test_digest_image_regex_requires_a_digest() -> None:
    assert mci.DIGEST_IMAGE.fullmatch("docker.io/calico/node@sha256:" + DIGEST_A) is not None
    assert mci.DIGEST_IMAGE.fullmatch(TAG_IMAGE) is None
    assert mci.DIGEST_IMAGE.fullmatch("x@sha256:" + "a" * 63) is None
    assert mci.DIGEST_IMAGE.fullmatch("x@sha256:" + "A" * 64) is None


def test_name_role_and_selector_regexes() -> None:
    assert mci._NAME.fullmatch("kube-system") is not None
    assert mci._NAME.fullmatch("a.b-c") is not None
    assert mci._NAME.fullmatch("Kube") is None
    assert mci._NAME.fullmatch("a_b") is None
    assert mci._NAME.fullmatch("") is None
    assert mci._ROLE.fullmatch("system:basic-user") is not None
    assert mci._ROLE.fullmatch("a.b_c-d") is not None
    assert mci._ROLE.fullmatch("-leading") is None
    assert mci._ROLE.fullmatch("a/b") is None
    assert mci._SELECTOR.fullmatch("a=b") is not None
    assert mci._SELECTOR.fullmatch("a=b,c=d-e") is not None
    assert mci._SELECTOR.fullmatch("a") is None
    assert mci._SELECTOR.fullmatch("a=b,") is None


def test_mode_regex_finds_quoted_and_unquoted_values() -> None:
    assert mci._MODE.findall('mode: "iptables"\n') == ["iptables"]
    assert mci._MODE.findall("mode: ipvs\n") == ["ipvs"]
    assert mci._MODE.findall("mode:ipvs") == ["ipvs"]
    assert mci._MODE.findall("modern: ipvs") == []
    assert mci._MODE.findall('mode: "ipvs"\nmode: "iptables"') == ["ipvs", "iptables"]


# ---------------------------------------------------------------------------
# live and rolled_out
# ---------------------------------------------------------------------------


def test_live_accepts_only_a_live_dict() -> None:
    value = {"metadata": {"deletionTimestamp": None}, "a": 1}
    assert live(value) is value
    refuses(live, ["not", "a", "dict"])
    refuses(live, {"metadata": {"deletionTimestamp": "now"}})
    # An empty string is not ``None``: a terminating object is refused.
    refuses(live, {"metadata": {"deletionTimestamp": ""}})


@pytest.mark.parametrize(
    "key", ["desiredNumberScheduled", "numberReady", "updatedNumberScheduled", "numberAvailable"]
)
def test_rolled_out_daemonset_requires_every_count_at_wanted(key: str) -> None:
    value = ds(desired=2)
    value["status"][key] = 1
    refuses(rolled_out, "kube-proxy", value, None)


def test_rolled_out_daemonset_returns_the_identity_fields() -> None:
    value = ds(uid="u", name="kube-proxy", desired=2)
    assert rolled_out("kube-proxy", value, None) == {
        "name": "kube-proxy",
        "uid": "u",
        "generation": 3,
        "images": [IMAGE],
    }


def test_rolled_out_daemonset_includes_init_containers() -> None:
    value = ds(init=[{"name": "install", "image": "x@sha256:" + DIGEST_B}])
    assert rolled_out("kube-proxy", value, None)["images"] == [
        "x@sha256:" + DIGEST_B,
        IMAGE,
    ]


def test_rolled_out_daemonset_nodes_override_the_desired_count() -> None:
    value = ds(desired=2)
    assert rolled_out("kube-proxy", value, 2)["name"] == "kube-proxy"
    # An explicit count still bounds every status count, including desired.
    value = ds(desired=3)
    for key in ("numberReady", "updatedNumberScheduled", "numberAvailable"):
        value["status"][key] = 2
    refuses(rolled_out, "kube-proxy", value, 2)


def test_rolled_out_daemonset_zero_wanted_refuses() -> None:
    zero = ds(desired=0)
    refuses(rolled_out, "kube-proxy", zero, None)
    refuses(rolled_out, "kube-proxy", ds(desired=2), 0)


def test_rolled_out_requires_the_observed_generation_to_match() -> None:
    value = ds()
    value["status"]["observedGeneration"] = 2
    refuses(rolled_out, "kube-proxy", value, None)
    value = ds()
    value["metadata"]["generation"] = "3"
    refuses(rolled_out, "kube-proxy", value, None)
    refuses(rolled_out, "kube-proxy", None, None)


def test_rolled_out_pinning_is_about_digest_images() -> None:
    refuses(rolled_out, "kube-proxy", ds(image=TAG_IMAGE), None)
    assert rolled_out("kube-proxy", ds(image=TAG_IMAGE), None, pinned=False)["images"] == [
        TAG_IMAGE
    ]
    assert rolled_out("kube-proxy", ds(image=IMAGE), None, pinned=True)["images"] == [IMAGE]


def test_rolled_out_deployment_defaults_to_one_replica() -> None:
    value = deployment(replicas=None)
    assert rolled_out("agent", value, None)["images"] == [IMAGE]
    value = deployment(replicas=2)
    value["status"]["readyReplicas"] = 1
    refuses(rolled_out, "agent", value, None)


def test_rolled_out_deployment_requires_ready_and_updated() -> None:
    value = deployment(replicas=2)
    value["status"]["readyReplicas"] = 1
    refuses(rolled_out, "agent", value, None)
    value = deployment(replicas=2)
    value["status"]["updatedReplicas"] = 1
    refuses(rolled_out, "agent", value, None)


def test_rolled_out_deployment_surplus_check_needs_the_replica_count() -> None:
    value = deployment(replicas=2)
    value["status"]["replicas"] = 3
    refuses(rolled_out, "agent", value, None)
    # With an explicit node count the surplus check is skipped.
    assert rolled_out("agent", value, 2)["name"] == "agent"


def test_rolled_out_deployment_replica_type_and_kind() -> None:
    value = deployment()
    value["spec"]["replicas"] = True
    refuses(rolled_out, "agent", value, None)
    value = deployment()
    value["kind"] = "StatefulSet"
    refuses(rolled_out, "agent", value, None)
    value = deployment(replicas=0)
    value["status"]["readyReplicas"] = 0
    value["status"]["updatedReplicas"] = 0
    value["status"]["replicas"] = 0
    refuses(rolled_out, "agent", value, None)


def test_rolled_out_requires_string_images() -> None:
    value = ds()
    value["spec"]["template"]["spec"]["containers"][0]["image"] = 5
    refuses(rolled_out, "kube-proxy", value, None, pinned=False)


# ---------------------------------------------------------------------------
# running_pods
# ---------------------------------------------------------------------------


def test_running_pods_refuses_a_continue_marker() -> None:
    value = listed(base_pod())
    value["metadata"] = {"continue": "token"}
    refuses(running_pods, value, "DaemonSet", None, None)
    value = listed(base_pod())
    value["metadata"] = {"continue": ""}
    assert running_pods(value, "DaemonSet", None, None)[0]["node"] == "n1"


def test_running_pods_requires_exactly_one_controller_of_the_kind() -> None:
    pod = base_pod()
    pod["metadata"]["ownerReferences"] = []
    refuses(running_pods, listed(pod), "DaemonSet", None, None)

    pod = base_pod()
    pod["metadata"]["ownerReferences"] = [
        {"kind": "DaemonSet", "uid": "owner", "controller": True},
        {"kind": "DaemonSet", "uid": "other", "controller": True},
    ]
    refuses(running_pods, listed(pod), "DaemonSet", None, None)

    pod = base_pod()
    pod["metadata"]["ownerReferences"] = [
        {"kind": "ReplicaSet", "uid": "owner", "controller": True}
    ]
    refuses(running_pods, listed(pod), "DaemonSet", None, None)

    pod = base_pod()
    pod["metadata"]["ownerReferences"] = [
        {"kind": "DaemonSet", "uid": "owner", "controller": False}
    ]
    refuses(running_pods, listed(pod), "DaemonSet", None, None)


def test_running_pods_owner_uid_must_match_when_given() -> None:
    refuses(running_pods, listed(base_pod(owner_uid="owner")), "DaemonSet", "other", None)
    assert running_pods(listed(base_pod()), "DaemonSet", "owner", None)[0]["owner"] == "owner"


def test_running_pods_phase_and_node_bounds() -> None:
    refuses(running_pods, listed(base_pod(phase="Pending")), "DaemonSet", None, None)
    refuses(running_pods, listed(base_pod(node="n2")), "DaemonSet", None, ["n1"])
    # ``nodes=None`` means anywhere.
    assert running_pods(listed(base_pod(node="n9")), "DaemonSet", None, None)[0]["node"] == "n9"


def test_running_pods_ready_condition_rules() -> None:
    pod = base_pod(ready="False")
    refuses(running_pods, listed(pod), "DaemonSet", None, None)

    pod = base_pod()
    pod["status"]["conditions"] = []
    refuses(running_pods, listed(pod), "DaemonSet", None, None)

    pod = base_pod()
    pod["status"]["conditions"] = [
        {"type": "Ready", "status": "True"},
        {"type": "Ready", "status": "True"},
    ]
    refuses(running_pods, listed(pod), "DaemonSet", None, None)


def test_running_pods_container_status_rules() -> None:
    base = base_pod()["status"]["containerStatuses"][0]

    not_ready = base | {"ready": False}
    refuses(running_pods, listed(base_pod(containers=[not_ready])), "DaemonSet", None, None)

    waiting = base | {"state": {"waiting": {}}}
    refuses(running_pods, listed(base_pod(containers=[waiting])), "DaemonSet", None, None)

    both = base | {"state": {"running": {}, "terminated": {}}}
    refuses(running_pods, listed(base_pod(containers=[both])), "DaemonSet", None, None)

    tag = base | {"imageID": "docker://x:v3"}
    refuses(running_pods, listed(base_pod(containers=[tag])), "DaemonSet", None, None)

    numeric = base | {"imageID": 5}
    refuses(running_pods, listed(base_pod(containers=[numeric])), "DaemonSet", None, None)


def test_running_pods_sorts_containers_and_pods() -> None:
    first = {
        "name": "z",
        "ready": True,
        "restartCount": 2,
        "state": {"running": {}},
        "imageID": "docker://z@sha256:" + DIGEST_B,
    }
    second = {
        "name": "a",
        "ready": True,
        "restartCount": 0,
        "state": {"running": {}},
        "imageID": "docker://a@sha256:" + DIGEST_C,
    }
    pods = running_pods(
        listed(
            base_pod(name="p2", node="n2", uid="uid-2", containers=[first, second]),
            base_pod(name="p1", node="n1", uid="uid-1"),
        ),
        "DaemonSet",
        None,
        None,
    )
    assert [item["node"] for item in pods] == ["n1", "n2"]
    assert pods[1]["containers"] == [
        ["a", "docker://a@sha256:" + DIGEST_C, 0],
        ["z", "docker://z@sha256:" + DIGEST_B, 2],
    ]


def test_running_pods_refuses_an_empty_list() -> None:
    refuses(running_pods, listed(), "DaemonSet", None, None)
    refuses(running_pods, None, "DaemonSet", None, None)


# ---------------------------------------------------------------------------
# api_version and _config_data
# ---------------------------------------------------------------------------


def test_api_version_returns_exactly_the_three_fields() -> None:
    value = {
        "gitVersion": "v1.35.1",
        "gitCommit": "abc",
        "platform": "linux/arm64",
        "extra": "ignored",
    }
    assert api_version(value) == {
        "gitVersion": "v1.35.1",
        "gitCommit": "abc",
        "platform": "linux/arm64",
    }
    assert api_version({"gitVersion": "v", "platform": "p"}) == {
        "gitVersion": "v",
        "gitCommit": None,
        "platform": "p",
    }


def test_api_version_refuses_missing_or_wrongly_typed_fields() -> None:
    refuses(api_version, None)
    refuses(api_version, {"platform": "p"})
    refuses(api_version, {"gitVersion": 1, "platform": "p"})
    refuses(api_version, {"gitVersion": "v", "platform": 2})


def test_config_data_returns_uid_and_data() -> None:
    config = config_map({"a": "b"}, uid="cfg-1")
    assert mci._config_data(config) == {"uid": "cfg-1", "data": {"a": "b"}}
    refuses(mci._config_data, None)
    refuses(mci._config_data, {"metadata": {"uid": "u"}, "data": {"a": 1}})
    refuses(mci._config_data, {"metadata": {"uid": "u"}, "data": ["a"]})
    refuses(mci._config_data, {"metadata": {"uid": "u", "deletionTimestamp": "x"}, "data": {}})


# ---------------------------------------------------------------------------
# observe_kube_proxy
# ---------------------------------------------------------------------------


class MapReader:
    def __init__(self, mapping: dict[str, Any]) -> None:
        self.mapping = mapping
        self.paths: list[str] = []

    async def read(self, path: str) -> dict[str, Any] | None:
        self.paths.append(path)
        return copy.deepcopy(self.mapping.get(path))

    async def list_items(self, collection: str) -> list[dict[str, Any]] | None:
        assert collection == "nodes"
        return copy.deepcopy(self.mapping.get("nodes"))


def proxy_state() -> dict[str, Any]:
    pod = base_pod(name="proxy-n1", node="n1", owner_uid="ds-uid")
    pod["status"]["containerStatuses"][0]["name"] = "kube-proxy"
    return {
        mci.KUBE_PROXY: ds(desired=1),
        mci.KUBE_PROXY_PODS: listed(pod),
        mci.KUBE_PROXY_CONFIG: config_map(),
    }


def test_observe_kube_proxy_absent_only_with_no_pods() -> None:
    state = {mci.KUBE_PROXY: None, mci.KUBE_PROXY_PODS: listed()}
    assert run(observe_kube_proxy(MapReader(state), ["n1"])) is None
    state[mci.KUBE_PROXY_PODS] = listed(base_pod())
    refuses(run, observe_kube_proxy(MapReader(state), ["n1"]))
    state = {mci.KUBE_PROXY: None, mci.KUBE_PROXY_PODS: None}
    refuses(run, observe_kube_proxy(MapReader(state), ["n1"]))


def test_observe_kube_proxy_returns_workload_pods_and_config() -> None:
    state = proxy_state()
    reader = MapReader(state)
    result = run(observe_kube_proxy(reader, ["n1"]))
    assert result is not None
    assert result["workload"]["uid"] == "ds-uid"
    assert [item["node"] for item in result["pods"]] == ["n1"]
    assert result["config"]["data"] == {"config.conf": 'mode: "iptables"\n'}
    assert mci.KUBE_PROXY_CONFIG in reader.paths


def test_observe_kube_proxy_requires_coverage_of_every_name() -> None:
    state = proxy_state()
    state[mci.KUBE_PROXY] = ds(desired=2)
    state[mci.KUBE_PROXY_PODS] = listed(base_pod(name="proxy-n1", node="n1", owner_uid="ds-uid"))
    refuses(run, observe_kube_proxy(MapReader(state), ["n1", "n2"]))


# ---------------------------------------------------------------------------
# WorkloadRef, ModeKey, ProviderEntry
# ---------------------------------------------------------------------------


def test_workload_ref_paths_and_selectors() -> None:
    daemonset = WorkloadRef("DaemonSet", "kube-system", "calico-node", "k8s-app=calico-node")
    assert daemonset.path == "/apis/apps/v1/namespaces/kube-system/daemonsets/calico-node"
    assert (
        daemonset.pods_path
        == "/api/v1/namespaces/kube-system/pods?labelSelector=k8s-app%3Dcalico-node"
    )
    deployment = WorkloadRef("Deployment", "ns", "agent", "a=b,c=d")
    assert deployment.path == "/apis/apps/v1/namespaces/ns/deployments/agent"
    assert deployment.pods_path.endswith("labelSelector=a%3Db%2Cc%3Dd")


def test_workload_ref_validation() -> None:
    refuses(WorkloadRef, "StatefulSet", "ns", "n", "a=b")
    refuses(WorkloadRef, "DaemonSet", "NS", "n", "a=b")
    refuses(WorkloadRef, "DaemonSet", "ns", "", "a=b")
    refuses(WorkloadRef, "DaemonSet", "ns", "n", "a")
    assert WorkloadRef("DaemonSet", "ns", "n", "a=b").containers == ()


def test_mode_key_requires_exactly_one_of_flag_and_env() -> None:
    refuses(ModeKey, "w", "c", flag="--x", env="E")
    refuses(ModeKey, "w", "c")
    refuses(ModeKey, "w", "c", flag="x")
    assert ModeKey("w", "c", flag="--x").flag == "--x"
    assert ModeKey("w", "c", env="E").env == "E"


def minimal_ref(name: str = "calico-node") -> WorkloadRef:
    return WorkloadRef("DaemonSet", "kube-system", name, "k8s-app=" + name)


def minimal_entry(**changes: Any) -> ProviderEntry:
    values: dict[str, Any] = {
        "provider": "p",
        "cni_plugin": (minimal_ref(),),
        "policy_agent": (minimal_ref("agent"),),
        "mode_keys": (ModeKey("calico-node", "calico-node", env="E"),),
        "addon_configmaps": (("kube-system", "calico-config"),),
    }
    return ProviderEntry(**(values | changes))


def test_provider_entry_validation() -> None:
    refuses(
        mci.ProviderEntry,
        provider="",
        cni_plugin=(minimal_ref(),),
        policy_agent=(minimal_ref("agent"),),
        mode_keys=(ModeKey("calico-node", "calico-node", env="E"),),
        addon_configmaps=(),
    )
    refuses(lambda: minimal_entry(cni_plugin=()))
    refuses(lambda: minimal_entry(policy_agent=()))
    refuses(lambda: minimal_entry(mode_keys=()))
    refuses(lambda: minimal_entry(mode_keys=(ModeKey("elsewhere", "c", env="E"),)))
    refuses(lambda: minimal_entry(addon_configmaps=(("Bad", "calico-config"),)))
    refuses(lambda: minimal_entry(addon_configmaps=(("kube-system", "bad_name"),)))
    refuses(lambda: minimal_entry(kube_proxy_config="Bad"))


def test_provider_entry_configmaps_and_paths() -> None:
    entry = minimal_entry()
    assert entry.configmaps == (
        ("kube-system", "calico-config"),
        ("kube-system", "kube-proxy"),
    )
    assert entry.paths() == frozenset(
        {
            mci.VERSION_PATH,
            mci.KUBE_PROXY,
            mci.KUBE_PROXY_PODS,
            mci.KUBE_PROXY_SETS,
            mci.KUBE_PROXY_STATIC,
            minimal_ref().path,
            minimal_ref().pods_path,
            minimal_ref("agent").path,
            minimal_ref("agent").pods_path,
            "/api/v1/namespaces/kube-system/configmaps/calico-config",
            "/api/v1/namespaces/kube-system/configmaps/kube-proxy",
        }
    )


def test_provider_entry_kube_proxy_config_override() -> None:
    entry = minimal_entry(kube_proxy_config="kube-proxy-config", addon_configmaps=())
    assert entry.configmaps == (("kube-system", "kube-proxy-config"),)
    assert "/api/v1/namespaces/kube-system/configmaps/kube-proxy-config" in entry.paths()
    assert "/api/v1/namespaces/kube-system/configmaps/kube-proxy" not in entry.paths()


# ---------------------------------------------------------------------------
# Toleration, Requirement, Placement, eligibility
# ---------------------------------------------------------------------------


def test_toleration_semantics() -> None:
    assert Toleration(key="k").tolerates({"key": "k"})
    assert Toleration(operator="Exists").tolerates({"key": "k"})
    assert not Toleration().tolerates({"key": "k"})
    assert not Toleration(value="v").tolerates({"key": "k"})
    assert Toleration(key="k", value="v").tolerates({"key": "k", "value": "v"})
    assert not Toleration(key="k", value="v").tolerates({"key": "k", "value": "w"})
    assert Toleration(key="k", operator="Exists").tolerates({"key": "k"})
    assert not Toleration(key="k", operator="Exists").tolerates({"key": "other"})
    assert Toleration(operator="Exists").tolerates({"key": "anything"})
    assert Toleration(key="k", effect="NoSchedule").tolerates({"key": "k", "effect": "NoSchedule"})
    assert not Toleration(key="k", effect="NoSchedule").tolerates(
        {"key": "k", "effect": "NoExecute"}
    )
    assert Toleration(key="k", effect="").tolerates({"key": "k", "effect": "NoExecute"})


def test_requirement_semantics() -> None:
    labels = {"pool": "protected"}
    assert Requirement("pool", "Exists").matches(labels)
    assert not Requirement("missing", "Exists").matches(labels)
    assert Requirement("missing", "DoesNotExist").matches(labels)
    assert not Requirement("pool", "DoesNotExist").matches(labels)
    assert Requirement("pool", "In", ("protected",)).matches(labels)
    assert not Requirement("pool", "In", ("other",)).matches(labels)
    assert Requirement("pool", "NotIn", ("other",)).matches(labels)
    assert not Requirement("pool", "NotIn", ("protected",)).matches(labels)


def test_placement_of_parses_supported_constraints() -> None:
    placement = Placement.of(
        {
            "nodeSelector": {"kubernetes.io/os": "linux"},
            "affinity": {
                "nodeAffinity": {
                    "requiredDuringSchedulingIgnoredDuringExecution": {
                        "nodeSelectorTerms": [
                            {"matchExpressions": [{"key": "a", "operator": "In", "values": ["x"]}]},
                            {"matchExpressions": [{"key": "a", "operator": "Exists"}]},
                        ]
                    }
                }
            },
            "tolerations": [{"key": "t", "operator": "Exists", "effect": "NoSchedule"}],
        }
    )
    assert placement.node_selector == {"kubernetes.io/os": "linux"}
    assert len(placement.terms) == 2
    assert placement.terms[0] == (Requirement("a", "In", ("x",)),)
    assert placement.tolerations == (Toleration("t", "Exists", "", "NoSchedule"),)


def test_placement_of_defaults_to_no_constraints() -> None:
    placement = Placement.of({})
    assert placement.node_selector == {}
    assert placement.terms == ()
    assert placement.tolerations == ()
    assert Placement.of({"nodeSelector": None}).terms == ()


@pytest.mark.parametrize(
    "spec",
    [
        {
            "affinity": {
                "nodeAffinity": {
                    "requiredDuringSchedulingIgnoredDuringExecution": {
                        "nodeSelectorTerms": [{"matchFields": [{"key": "x"}]}]
                    }
                }
            }
        },
        {
            "affinity": {
                "nodeAffinity": {
                    "requiredDuringSchedulingIgnoredDuringExecution": {
                        "nodeSelectorTerms": [{"matchExpressions": []}]
                    }
                }
            }
        },
        {
            "affinity": {
                "nodeAffinity": {
                    "requiredDuringSchedulingIgnoredDuringExecution": {
                        "nodeSelectorTerms": [
                            {"matchExpressions": [{"key": "a", "operator": "Gt"}]}
                        ]
                    }
                }
            }
        },
        {"nodeSelector": {"a": 1}},
        {"tolerations": [{"key": "a", "operator": "Lt"}]},
    ],
)
def test_placement_of_refuses_unsupported_constraints(spec: dict[str, Any]) -> None:
    refuses(Placement.of, spec)


def test_placement_admits_the_node_selector_and_terms() -> None:
    placement = Placement.of({"nodeSelector": {"kubernetes.io/os": "linux"}})
    assert placement.admits(base_node())
    assert not placement.admits(base_node(labels={"kubernetes.io/os": "windows"}))
    assert not placement.admits(base_node(labels={}))


def test_placement_terms_are_or_of_and() -> None:
    placement = Placement(
        {},
        (
            (Requirement("a", "In", ("1",)), Requirement("b", "In", ("2",))),
            (Requirement("c", "Exists"),),
        ),
        (),
    )
    assert placement.admits(base_node(labels={"a": "1", "b": "2"}))
    assert placement.admits(base_node(labels={"c": "y"}))
    # one requirement in the first term fails and the second term fails too
    assert not placement.admits(base_node(labels={"a": "1"}))


def test_placement_admits_ignores_unschedulable_and_blocking_taints() -> None:
    placement = Placement({}, (), ())
    assert not placement.admits(base_node(unschedulable=True))
    assert not placement.admits(base_node(taints=[{"key": "k", "effect": "NoSchedule"}]))
    assert not placement.admits(base_node(taints=[{"key": "k", "effect": "NoExecute"}]))
    assert placement.admits(base_node(taints=[{"key": "k", "effect": "PreferNoSchedule"}]))
    tolerating = Placement({}, (), (Toleration(key="k", operator="Exists"),))
    assert tolerating.admits(base_node(taints=[{"key": "k", "effect": "NoSchedule"}]))


def test_eligible_nodes_requires_a_placement_and_uses_admits() -> None:
    refuses(eligible_nodes, [base_node()], [])
    placement = Placement.of({"nodeSelector": {"kubernetes.io/os": "linux"}})
    assert [item["metadata"]["name"] for item in eligible_nodes([base_node()], [placement])] == [
        "n1"
    ]
    assert eligible_nodes([base_node(labels={"kubernetes.io/os": "other"})], [placement]) == []


def test_eligible_nodes_uses_any_placement() -> None:
    first = Placement.of({"nodeSelector": {"pool": "a"}})
    second = Placement.of({"nodeSelector": {"pool": "b"}})
    nodes = [base_node(labels={"pool": "b"})]
    assert len(eligible_nodes(nodes, [first, second])) == 1
    assert eligible_nodes(nodes, [first]) == []


# ---------------------------------------------------------------------------
# CniIdentity and image digests
# ---------------------------------------------------------------------------


def full_document(**changes: Any) -> dict[str, Any]:
    document: dict[str, Any] = {
        "cni_plugin_images": [],
        "policy_agent_images": [],
        "enforcement_mode": [],
        "addon_configuration_digest": "d",
        "dataplane_mode": {},
        "control_plane_version": {"gitVersion": "v", "platform": "p"},
        "ip_families": ["ipv4"],
        "eligible_nodes": [],
    }
    return document | changes


def test_cni_identity_of_requires_exactly_the_members() -> None:
    document = full_document()
    identity = CniIdentity.of(document)
    assert identity.document is document
    assert identity.digest == sha256_canonical(document)
    assert identity.families == ("ipv4",)
    refuses(CniIdentity.of, {k: v for k, v in document.items() if k != "ip_families"})
    refuses(CniIdentity.of, document | {"extra": 1})
    refuses(CniIdentity.of, full_document(ip_families=("ipv4",)) | {"x": 2})


def test_image_digest_extracts_only_the_sha256_suffix() -> None:
    assert mci._image_digest("docker-pullable://x@sha256:" + DIGEST_A) == "sha256:" + DIGEST_A
    assert mci._image_digest("x@sha256:" + DIGEST_A) == "sha256:" + DIGEST_A
    refuses(mci._image_digest, TAG_IMAGE)
    refuses(mci._image_digest, "x@sha256:" + "a" * 63)
    refuses(mci._image_digest, "x@sha256:" + DIGEST_A + "suffix")


# ---------------------------------------------------------------------------
# _pod_digests
# ---------------------------------------------------------------------------


def status_entry(
    name: str,
    image: str = IMAGE,
    *,
    ready: bool = True,
    state: dict[str, Any] | None = None,
) -> dict[str, Any]:
    return {
        "name": name,
        "ready": ready,
        "restartCount": 0,
        "state": {"running": {}} if state is None else state,
        "imageID": "docker-pullable://" + image,
    }


def test_pod_digests_include_container_init_and_ephemeral_statuses() -> None:
    pod = base_pod()
    pod["status"] = {
        "containerStatuses": [status_entry("main")],
        "initContainerStatuses": [
            status_entry(
                "install",
                "x@sha256:" + DIGEST_B,
                state={"terminated": {"exitCode": 0}},
            )
        ],
        "ephemeralContainerStatuses": [status_entry("debug", "y@sha256:" + DIGEST_C)],
    }
    digests = mci._pod_digests([pod])
    assert {item["container"]: item["image_digest"] for item in digests} == {
        "main": "sha256:" + DIGEST_A,
        "install": "sha256:" + DIGEST_B,
        "debug": "sha256:" + DIGEST_C,
    }


def test_pod_digests_filter_to_the_named_containers() -> None:
    pod = base_pod()
    pod["status"]["containerStatuses"] = [status_entry("main")]
    pod["status"]["initContainerStatuses"] = [
        status_entry("install", "x@sha256:" + DIGEST_B, state={"terminated": {"exitCode": 0}})
    ]
    assert mci._pod_digests([pod], ("install",)) == [
        {"container": "install", "image_digest": "sha256:" + DIGEST_B}
    ]
    # A named container that is not present refuses.
    refuses(mci._pod_digests, [pod], ("missing",))


def test_pod_digests_require_a_successful_or_live_init_container() -> None:
    failed = base_pod()
    failed["status"]["initContainerStatuses"] = [
        status_entry("install", state={"terminated": {"exitCode": 1}})
    ]
    refuses(mci._pod_digests, [failed])

    not_ready = base_pod()
    not_ready["status"]["initContainerStatuses"] = [
        status_entry("install", ready=False, state={"running": {}})
    ]
    refuses(mci._pod_digests, [not_ready])

    ready_sidecar = base_pod()
    ready_sidecar["status"]["initContainerStatuses"] = [
        status_entry("install", state={"running": {}})
    ]
    assert mci._pod_digests([ready_sidecar])


def test_pod_digests_require_one_digest_per_container_across_pods() -> None:
    first = base_pod(name="p1")
    second = base_pod(name="p2")
    second["status"]["containerStatuses"] = [status_entry("c", "x@sha256:" + DIGEST_B)]
    refuses(mci._pod_digests, [first, second])
    same = base_pod(name="p3")
    assert mci._pod_digests([first, same]) == [
        {"container": "c", "image_digest": "sha256:" + DIGEST_A}
    ]


def test_pod_digests_refuse_empty_and_non_string_image_ids() -> None:
    refuses(mci._pod_digests, [])
    bad = base_pod()
    bad["status"]["containerStatuses"] = [status_entry("c") | {"imageID": 5}]
    refuses(mci._pod_digests, [bad])


# ---------------------------------------------------------------------------
# _mode_value
# ---------------------------------------------------------------------------


def template_with(*containers: dict[str, Any]) -> dict[str, Any]:
    return {"containers": list(containers)}


def env_key() -> ModeKey:
    return ModeKey("w", "c", env="MODE")


def flag_key() -> ModeKey:
    return ModeKey("w", "c", flag="--mode")


def test_mode_value_env_reads_a_literal_value() -> None:
    template = template_with({"name": "c", "env": [{"name": "MODE", "value": "ACCEPT"}]})
    assert mci._mode_value(template, env_key()) == "ACCEPT"


def test_mode_value_env_reads_a_value_from() -> None:
    source = {"configMapKeyRef": {"name": "m", "key": "k"}}
    template = template_with({"name": "c", "env": [{"name": "MODE", "valueFrom": source}]})
    assert mci._mode_value(template, env_key()) == {"value_from": source}


def test_mode_value_env_absent_is_none_and_duplicates_refuse() -> None:
    assert mci._mode_value(template_with({"name": "c"}), env_key()) is None
    assert mci._mode_value(template_with({"name": "c", "env": []}), env_key()) is None
    duplicate = template_with(
        {"name": "c", "env": [{"name": "MODE", "value": "a"}, {"name": "MODE", "value": "b"}]}
    )
    refuses(mci._mode_value, duplicate, env_key())


def test_mode_value_requires_exactly_one_matching_container() -> None:
    refuses(mci._mode_value, template_with({"name": "other"}), flag_key())
    refuses(
        mci._mode_value,
        template_with({"name": "c", "args": ["--mode=x"]}, {"name": "c", "args": ["--mode=y"]}),
        flag_key(),
    )


def test_mode_value_flag_reads_both_forms() -> None:
    equals = template_with({"name": "c", "args": ["--mode=node,policy"]})
    assert mci._mode_value(equals, flag_key()) == "node,policy"
    spaced = template_with({"name": "c", "command": ["run", "--mode", "node"]})
    assert mci._mode_value(spaced, flag_key()) == "node"
    absent = template_with({"name": "c", "args": ["--other=1"]})
    assert mci._mode_value(absent, flag_key()) is None


def test_mode_value_flag_at_end_without_value_refuses() -> None:
    template = template_with({"name": "c", "args": ["--mode"]})
    refuses(mci._mode_value, template, flag_key())


def test_mode_value_flag_duplicates_refuse() -> None:
    template = template_with({"name": "c", "args": ["--mode=a", "--mode=b"]})
    refuses(mci._mode_value, template, flag_key())


# ---------------------------------------------------------------------------
# _node_identity
# ---------------------------------------------------------------------------


def test_node_identity_reads_the_node_info() -> None:
    result = mci._node_identity(base_node(), {}, described=False)
    assert result == {
        "node_name": "n1",
        "node_uid": "uid-n1",
        "node_image": "Debian GNU/Linux 12 (bookworm)",
        "kernel_version": "6.12.76",
        "kubelet_version": "v1.35.1",
        "container_runtime_version": "docker://29.2.1",
    }


def test_node_identity_described_uses_the_cloud_image_and_not_osimage() -> None:
    result = mci._node_identity(base_node(), {"n1": "ami-1"}, described=True)
    assert result["node_image"] == "ami-1"
    # A declared cloud image never falls back; a missing name is a KeyError the
    # caller turns into a refusal.
    with pytest.raises(KeyError):
        mci._node_identity(base_node(), {}, described=True)


def test_node_identity_refuses_non_linux_and_unready_nodes() -> None:
    refuses(mci._node_identity, base_node(os_name="windows"), {}, described=False)
    refuses(mci._node_identity, base_node(ready="False"), {}, described=False)
    node = base_node()
    node["status"]["conditions"] = []
    refuses(mci._node_identity, node, {}, described=False)
    node = base_node()
    node["status"]["conditions"] = [
        {"type": "Ready", "status": "True"},
        {"type": "Ready", "status": "True"},
    ]
    refuses(mci._node_identity, node, {}, described=False)


# ---------------------------------------------------------------------------
# _served_families
# ---------------------------------------------------------------------------


def test_served_families_reads_internal_ips_and_pod_cidrs() -> None:
    assert mci._served_families([base_node()]) == ["ipv4"]
    assert mci._served_families([base_node(address="fd00::1", pod_cidrs=[])]) == ["ipv6"]
    assert mci._served_families([base_node(address="fd00::1", pod_cidrs=["fd00::/64"])]) == ["ipv6"]
    assert mci._served_families([base_node(pod_cidrs=["10.0.0.0/24", "fd00::/64"])]) == [
        "ipv4",
        "ipv6",
    ]


def test_served_families_dedupes_and_sorts() -> None:
    nodes = [base_node(address="fd00::1"), base_node(name="n2", pod_cidrs=["10.0.0.0/24"])]
    assert mci._served_families(nodes) == ["ipv4", "ipv6"]


def test_served_families_ignores_non_internal_ips() -> None:
    node = base_node(address="10.0.0.5")
    node["status"]["addresses"].append({"type": "ExternalIP", "address": "fd00::1"})
    assert mci._served_families([node]) == ["ipv4"]


def test_served_families_refuses_unparseable_and_empty_inputs() -> None:
    refuses(mci._served_families, [base_node(pod_cidrs=["not-a-cidr"])])
    node = base_node()
    node["status"]["addresses"] = []
    node["spec"]["podCIDRs"] = []
    refuses(mci._served_families, [node])
    refuses(mci._served_families, [])


# ---------------------------------------------------------------------------
# _described
# ---------------------------------------------------------------------------


class CloudStub:
    def __init__(
        self,
        addon: dict[str, Any] | None = None,
        images: dict[str, str] | None = None,
        *,
        raises: bool = False,
    ) -> None:
        self.addon = {} if addon is None else addon
        self.images = {} if images is None else images
        self.raises = raises

    async def describe(self) -> tuple[dict[str, Any], dict[str, str]]:
        if self.raises:
            raise RuntimeError("describe failed")
        return self.addon, self.images


def cloud_entry(**changes: Any) -> ProviderEntry:
    return minimal_entry(**changes)


def test_described_returns_empty_when_nothing_is_declared() -> None:
    assert run(mci._described(cloud_entry(), None, ("n1",))) == ({}, {})
    refuses(run, mci._described(cloud_entry(), CloudStub(), ("n1",)))


def test_described_requires_the_declared_describer() -> None:
    refuses(run, mci._described(cloud_entry(cloud_addon=True), None, ("n1",)))
    refuses(run, mci._described(cloud_entry(cloud_node_images=True), None, ("n1",)))


def test_described_addon_contract() -> None:
    provider = cloud_entry(cloud_addon=True)
    stub = CloudStub(addon={"a": "b"})
    assert run(mci._described(provider, stub, ("n1",))) == ({"a": "b"}, {})
    refuses(run, mci._described(provider, CloudStub(addon={}), ("n1",)))
    # A node-image map the entry does not declare refuses.
    refuses(
        run,
        mci._described(provider, CloudStub(addon={"a": "b"}, images={"n1": "ami"}), ("n1",)),
    )


def test_described_node_image_contract() -> None:
    provider = cloud_entry(cloud_node_images=True)
    assert run(
        mci._described(provider, CloudStub(images={"n1": "a", "n2": "b"}), ("n1", "n2"))
    ) == (
        {},
        {"n1": "a", "n2": "b"},
    )
    refuses(run, mci._described(provider, CloudStub(images={"n1": "a"}), ("n1", "n2")))
    refuses(run, mci._described(provider, CloudStub(images={"n1": 1, "n2": "b"}), ("n1", "n2")))
    refuses(run, mci._described(provider, CloudStub(images={"n1": "", "n2": "b"}), ("n1", "n2")))
    refuses(
        run,
        mci._described(
            provider, CloudStub(addon={"a": "b"}, images={"n1": "a", "n2": "b"}), ("n1", "n2")
        ),
    )


def test_described_refuses_an_unavailable_describe() -> None:
    provider = cloud_entry(cloud_addon=True)
    refuses(run, mci._described(provider, CloudStub(raises=True), ("n1",)))


# ---------------------------------------------------------------------------
# kube-proxy helpers and dataplane
# ---------------------------------------------------------------------------


def test_proxy_modes_returns_the_single_mode_or_empty() -> None:
    assert mci._proxy_modes([]) == ""
    assert mci._proxy_modes(["ipvs"]) == "ipvs"
    assert mci._proxy_modes(["ipvs", "ipvs"]) == "ipvs"
    refuses(mci._proxy_modes, ["ipvs", "iptables"])


def test_flag_values_reads_both_forms_and_refuses_a_missing_value() -> None:
    assert mci._flag_values(["--proxy-mode=ipvs"], "--proxy-mode") == ["ipvs"]
    assert mci._flag_values(["--proxy-mode", "ipvs"], "--proxy-mode") == ["ipvs"]
    assert mci._flag_values(["--other=x"], "--proxy-mode") == []
    refuses(mci._flag_values, ["--proxy-mode"], "--proxy-mode")


def proxy_reader(
    *,
    named: dict[str, Any] | None = None,
    labelled: list[dict[str, Any]] | None = None,
    app_pods: list[dict[str, Any]] | None = None,
    static: list[dict[str, Any]] | None = None,
    data: dict[str, Any] | None = None,
    config_path: str = mci.KUBE_PROXY_CONFIG,
) -> MapReader:
    return MapReader(
        {
            mci.KUBE_PROXY: named,
            mci.KUBE_PROXY_SETS: {"items": [] if labelled is None else labelled},
            mci.KUBE_PROXY_PODS: {"items": [] if app_pods is None else app_pods},
            mci.KUBE_PROXY_STATIC: {"items": [] if static is None else static},
            config_path: config_map(data),
        }
    )


def proxy_pod(node: str, owner_uid: str = "ds-uid", name: str = "proxy") -> dict[str, Any]:
    pod = base_pod(name=f"{name}-{node}", node=node, owner_uid=owner_uid)
    pod["status"]["containerStatuses"][0]["name"] = "kube-proxy"
    return pod


def test_kube_proxy_daemonset_form_reads_mode_and_config_digest() -> None:
    data = {"config.conf": 'mode: "iptables"\nclusterCIDR: 10.244.0.0/16\n'}
    reader = proxy_reader(
        named=ds(desired=2),
        labelled=[ds(desired=2)],
        app_pods=[proxy_pod("n1"), proxy_pod("n2")],
        data=data,
    )
    result = run(mci._kube_proxy_dataplane(reader, minimal_entry(), ["n1", "n2"]))
    assert result == {
        "form": "daemonset",
        "images": [{"container": "kube-proxy", "image_digest": "sha256:" + DIGEST_A}],
        "mode": "iptables",
        "configuration_digest": sha256_canonical(data),
    }
    assert mci.KUBE_PROXY_CONFIG in reader.paths


def test_kube_proxy_daemonset_mode_unquoted_is_parsed() -> None:
    reader = proxy_reader(
        named=ds(desired=2),
        labelled=[ds(desired=2)],
        app_pods=[proxy_pod("n1"), proxy_pod("n2")],
        data={"config.conf": "mode: ipvs\n"},
    )
    assert run(mci._kube_proxy_dataplane(reader, minimal_entry(), ["n1", "n2"]))["mode"] == "ipvs"


def test_kube_proxy_named_and_labelled_are_one_form_by_uid() -> None:
    reader = proxy_reader(
        named=ds(desired=2),
        labelled=[ds(desired=2)],
        app_pods=[proxy_pod("n1"), proxy_pod("n2")],
    )
    assert run(mci._kube_proxy_dataplane(reader, minimal_entry(), ["n1", "n2"]))["form"] == (
        "daemonset"
    )
    other = ds(desired=2, uid="other")
    refuses(
        run,
        mci._kube_proxy_dataplane(
            proxy_reader(
                named=ds(desired=2),
                labelled=[other],
                app_pods=[proxy_pod("n1"), proxy_pod("n2")],
            ),
            minimal_entry(),
            ["n1", "n2"],
        ),
    )


def test_kube_proxy_requires_the_label_lists_to_be_readable() -> None:
    reader = MapReader({mci.KUBE_PROXY: None, mci.KUBE_PROXY_PODS: {"items": []}})
    refuses(run, mci._kube_proxy_dataplane(reader, minimal_entry(), ["n1"]))


def test_kube_proxy_requires_coverage_of_eligible_nodes() -> None:
    reader = proxy_reader(
        named=ds(desired=2),
        labelled=[ds(desired=2)],
        app_pods=[proxy_pod("n1")],
    )
    refuses(run, mci._kube_proxy_dataplane(reader, minimal_entry(), ["n1", "n2"]))


def static_pod(node: str, mode: str = "ipvs", name: str = "kube-proxy") -> dict[str, Any]:
    pod = base_pod(name=f"{name}-{node}", node=node, owner_kind="Node", owner_uid="uid-" + node)
    pod["metadata"]["labels"] = {"component": "kube-proxy"}
    pod["status"]["containerStatuses"][0]["name"] = "kube-proxy"
    pod["spec"]["containers"] = [
        {"name": "kube-proxy", "command": ["kube-proxy", f"--proxy-mode={mode}"]}
    ]
    return pod


def test_kube_proxy_static_form_reads_flags_and_command_digest() -> None:
    pods = [static_pod("n1", "ipvs"), static_pod("n2", "ipvs")]
    reader = proxy_reader(static=pods, app_pods=[])
    result = run(mci._kube_proxy_dataplane(reader, minimal_entry(), ["n1", "n2"]))
    commands = [[c for c in pod["spec"]["containers"][0]["command"]] for pod in pods]
    assert result == {
        "form": "static",
        "images": [{"container": "kube-proxy", "image_digest": "sha256:" + DIGEST_A}],
        "mode": "ipvs",
        "configuration_digest": sha256_canonical(sorted(commands)),
    }


def test_kube_proxy_static_form_absent_mode_is_empty() -> None:
    pod = static_pod("n1")
    pod["spec"]["containers"][0]["command"] = ["kube-proxy"]
    result = run(mci._kube_proxy_dataplane(proxy_reader(static=[pod]), minimal_entry(), ["n1"]))
    assert result["mode"] == ""


def test_kube_proxy_static_pods_must_own_the_app_pods_and_cover_nodes() -> None:
    pods = [static_pod("n1"), static_pod("n2")]
    foreign = proxy_pod("n1")
    foreign["metadata"]["uid"] = "foreign"
    refuses(
        run,
        mci._kube_proxy_dataplane(
            proxy_reader(static=pods, app_pods=[foreign]), minimal_entry(), ["n1", "n2"]
        ),
    )
    refuses(
        run,
        mci._kube_proxy_dataplane(
            proxy_reader(static=[static_pod("n1")]), minimal_entry(), ["n1", "n2"]
        ),
    )


def test_kube_proxy_static_beside_a_daemonset_is_ambiguous() -> None:
    refuses(
        run,
        mci._kube_proxy_dataplane(
            proxy_reader(
                named=ds(desired=2),
                labelled=[ds(desired=2)],
                app_pods=[proxy_pod("n1"), proxy_pod("n2")],
                static=[static_pod("n1")],
            ),
            minimal_entry(),
            ["n1", "n2"],
        ),
    )


def test_kube_proxy_absent_requires_no_pods_and_lists_every_form() -> None:
    result = run(mci._kube_proxy_dataplane(proxy_reader(named=None), minimal_entry(), ["n1"]))
    assert result == {"form": "absent", "checked": mci._KUBE_PROXY_CHECKED}
    refuses(
        run,
        mci._kube_proxy_dataplane(
            proxy_reader(named=None, app_pods=[proxy_pod("n1")]), minimal_entry(), ["n1"]
        ),
    )


# ---------------------------------------------------------------------------
# observe_identity integration details
# ---------------------------------------------------------------------------


PLUGIN_DS_PATH = "/apis/apps/v1/namespaces/kube-system/daemonsets/calico-node"
PLUGIN_PODS_PATH = "/api/v1/namespaces/kube-system/pods?labelSelector=k8s-app%3Dcalico-node"
AGENT_DEPLOYMENT_PATH = "/apis/apps/v1/namespaces/kube-system/deployments/calico-agent"
AGENT_PODS_PATH = "/api/v1/namespaces/kube-system/pods?labelSelector=k8s-app%3Dcalico-agent"
ADDON_PATH = "/api/v1/namespaces/kube-system/configmaps/calico-config"
PLUGIN_UID = "11111111-1111-4111-8111-111111111111"
AGENT_UID = "22222222-2222-4222-8222-222222222222"
PROXY_UID = "33333333-3333-4333-8333-333333333333"
RS_UID = "44444444-4444-4444-8444-444444444444"
PLUGIN_IMAGE = "docker.io/calico/node@sha256:" + DIGEST_A
AGENT_IMAGE = "docker.io/calico/kube-controllers@sha256:" + DIGEST_B
PROXY_IMAGE = "registry.k8s.io/kube-proxy@sha256:" + DIGEST_C


def integration_provider(**changes: Any) -> ProviderEntry:
    values: dict[str, Any] = {
        "provider": "fixture",
        "cni_plugin": (
            WorkloadRef("DaemonSet", "kube-system", "calico-node", "k8s-app=calico-node"),
        ),
        "policy_agent": (
            WorkloadRef("Deployment", "kube-system", "calico-agent", "k8s-app=calico-agent"),
        ),
        "mode_keys": (
            ModeKey("calico-node", "calico-node", env="FELIX_MODE"),
            ModeKey("calico-agent", "calico-agent", flag="--enabled"),
        ),
        "addon_configmaps": (("kube-system", "calico-config"),),
    }
    return ProviderEntry(**(values | changes))


def integration_state() -> dict[str, Any]:
    plugin_container = {
        "name": "calico-node",
        "image": "docker.io/calico/node:v3.30.0",
        "env": [{"name": "FELIX_MODE", "value": "ACCEPT"}],
    }
    agent_container = {
        "name": "calico-agent",
        "image": "docker.io/calico/kube-controllers:v3.30.0",
        "args": ["--enabled=node,policy"],
    }
    state: dict[str, Any] = {
        "nodes": [base_node("n1"), base_node("n2")],
        "/version": {"gitVersion": "v1.35.1", "gitCommit": "x", "platform": "linux/arm64"},
        PLUGIN_DS_PATH: ds(uid=PLUGIN_UID, name="calico-node", desired=2),
        PLUGIN_PODS_PATH: listed(
            base_pod(name="calico-n1", node="n1", owner_uid=PLUGIN_UID),
            base_pod(name="calico-n2", node="n2", owner_uid=PLUGIN_UID),
        ),
        AGENT_DEPLOYMENT_PATH: deployment(uid=AGENT_UID, name="calico-agent", replicas=1),
        AGENT_PODS_PATH: listed(
            base_pod(
                name="agent-1",
                node="n1",
                owner_kind="ReplicaSet",
                owner_uid=RS_UID,
                uid="uid-agent",
            )
        ),
        ADDON_PATH: config_map({"cni": "{}"}),
        mci.KUBE_PROXY: ds(uid=PROXY_UID, desired=2),
        mci.KUBE_PROXY_SETS: listed(ds(uid=PROXY_UID, desired=2)),
        mci.KUBE_PROXY_PODS: listed(
            proxy_pod("n1", owner_uid=PROXY_UID),
            proxy_pod("n2", owner_uid=PROXY_UID),
        ),
        mci.KUBE_PROXY_STATIC: listed(),
        mci.KUBE_PROXY_CONFIG: config_map({"config.conf": 'mode: "iptables"\n'}),
    }
    state[PLUGIN_DS_PATH]["spec"]["template"]["spec"]["containers"] = [plugin_container]
    state[AGENT_DEPLOYMENT_PATH]["spec"]["template"]["spec"]["containers"] = [agent_container]
    for pod in state[PLUGIN_PODS_PATH]["items"]:
        pod["status"]["containerStatuses"][0]["imageID"] = "docker-pullable://" + PLUGIN_IMAGE
    for pod in state[AGENT_PODS_PATH]["items"]:
        pod["status"]["containerStatuses"][0]["imageID"] = "docker-pullable://" + AGENT_IMAGE
        pod["metadata"]["labels"] = {"pod-template-hash": "abc"}
    for pod in state[mci.KUBE_PROXY_PODS]["items"]:
        pod["status"]["containerStatuses"][0]["imageID"] = "docker-pullable://" + PROXY_IMAGE
    return state


def integration_observe(state: dict[str, Any], **options: Any) -> CniIdentity:
    return run(
        observe_identity(
            MapReader(state), integration_provider(), (Placement({}, (), ()),), **options
        )
    )


def test_observe_identity_document_details() -> None:
    document = integration_observe(integration_state()).document
    assert document["control_plane_version"] == {
        "gitVersion": "v1.35.1",
        "platform": "linux/arm64",
    }
    assert document["dataplane_mode"]["kube_proxy"]["mode"] == "iptables"
    assert document["ip_families"] == ["ipv4"]
    assert [node["node_name"] for node in document["eligible_nodes"]] == ["n1", "n2"]
    assert {item["key"]: item["value"] for item in document["enforcement_mode"]} == {
        "FELIX_MODE": "ACCEPT",
        "--enabled": "node,policy",
    }


def test_observe_identity_reads_a_flag_spaced_value() -> None:
    state = integration_state()
    state[AGENT_DEPLOYMENT_PATH]["spec"]["template"]["spec"]["containers"][0]["args"] = [
        "--enabled",
        "node",
    ]
    document = integration_observe(state).document
    values = {item["key"]: item["value"] for item in document["enforcement_mode"]}
    assert values["--enabled"] == "node"


def test_observe_identity_reports_a_value_from_environment() -> None:
    state = integration_state()
    source = {"secretKeyRef": {"name": "s", "key": "k"}}
    state[PLUGIN_DS_PATH]["spec"]["template"]["spec"]["containers"][0]["env"] = [
        {"name": "FELIX_MODE", "valueFrom": source}
    ]
    document = integration_observe(state).document
    values = {item["key"]: item["value"] for item in document["enforcement_mode"]}
    assert values["FELIX_MODE"] == {"value_from": source}


def test_observe_identity_reports_ipv6_families() -> None:
    state = integration_state()
    for node in state["nodes"]:
        node["spec"]["podCIDRs"] = ["10.244.0.0/24", "fd00::/64"]
        node["status"]["addresses"].append({"type": "InternalIP", "address": "fd00::1"})
    assert integration_observe(state).document["ip_families"] == ["ipv4", "ipv6"]


def test_observe_identity_sorts_the_mode_entries() -> None:
    document = integration_observe(integration_state()).document
    assert document["enforcement_mode"] == sorted(
        document["enforcement_mode"], key=sha256_canonical
    )


def test_observe_identity_refuses_a_duplicate_eligible_node_name() -> None:
    state = integration_state()
    state["nodes"].append(base_node("n1", uid="uid-other"))
    for path, owner in ((PLUGIN_PODS_PATH, PLUGIN_UID), (mci.KUBE_PROXY_PODS, PROXY_UID)):
        state[path]["items"].append(
            base_pod(
                name=path.split("=")[-1] + "-dup",
                node="n1",
                owner_uid=owner,
                uid="uid-dup-" + owner,
            )
        )
    refuses(integration_observe, state)


def test_observe_identity_refuses_a_workload_renamed_at_its_path() -> None:
    state = integration_state()
    state[PLUGIN_DS_PATH]["metadata"]["name"] = "renamed"
    refuses(integration_observe, state)


def test_observe_identity_refuses_a_terminating_node() -> None:
    state = integration_state()
    state["nodes"][0]["metadata"]["deletionTimestamp"] = "now"
    refuses(integration_observe, state)


def test_observe_identity_refuses_malformed_nodes_with_a_refusal_not_a_crash() -> None:
    state = integration_state()
    state["nodes"] = [1]
    refuses(integration_observe, state)
    state = integration_state()
    state["nodes"] = [{}]
    refuses(integration_observe, state)


# ---------------------------------------------------------------------------
# _sorted and identity_change
# ---------------------------------------------------------------------------


def test_sorted_refuses_duplicate_items_and_orders_by_digest() -> None:
    first = {"a": 1}
    second = {"b": 2}
    assert mci._sorted([first, second]) == sorted([first, second], key=sha256_canonical)
    refuses(mci._sorted, [{"a": 1}, {"a": 1}])
    assert mci._sorted([]) == []


def identity_doc(nodes: list[dict[str, Any]], **changes: Any) -> dict[str, Any]:
    return full_document(eligible_nodes=nodes, **changes)


def node_identity(name: str, uid: str) -> dict[str, Any]:
    return {"node_name": name, "node_uid": uid}


def test_identity_change_returns_none_for_equal_digests() -> None:
    before = CniIdentity(identity_doc([node_identity("n1", "u1")]), "same")
    after = CniIdentity(identity_doc([node_identity("n2", "u2")]), "same")
    assert identity_change(before, after) is None


def test_identity_change_reports_added_and_removed() -> None:
    before = CniIdentity(identity_doc([]), "a")
    after = CniIdentity(identity_doc([node_identity("n1", "u1")]), "b")
    assert identity_change(before, after) == "eligible_node_added"
    assert identity_change(after, before) == "eligible_node_removed"


def test_identity_change_added_outranks_removed() -> None:
    before = CniIdentity(identity_doc([node_identity("n1", "u1")]), "a")
    after = CniIdentity(identity_doc([node_identity("n2", "u2")]), "b")
    assert identity_change(before, after) == "eligible_node_added"


def test_identity_change_reports_replaced_nodes() -> None:
    before = CniIdentity(identity_doc([node_identity("n1", "u1")]), "a")
    after = CniIdentity(identity_doc([node_identity("n1", "u2")]), "b")
    assert identity_change(before, after) == "eligible_node_replaced"


def test_identity_change_reports_each_member() -> None:
    for member in IDENTITY_MEMBERS:
        if member == "eligible_nodes":
            continue
        before = CniIdentity(identity_doc([node_identity("n1", "u1")]), "a")
        after = CniIdentity(identity_doc([node_identity("n1", "u1")], **{member: ["changed"]}), "b")
        assert identity_change(before, after) == member + "_changed"


# ---------------------------------------------------------------------------
# cni_digest and managed_cni_fact
# ---------------------------------------------------------------------------


def entry(case: int = 8, sub_case: str = "rbac_policy", outcome: str = "pass") -> ObservationEntry:
    return ObservationEntry(
        case, sub_case, "none", "none", "none", outcome, "reviews_denied", "0" * 64
    )  # type: ignore[arg-type]


def bound_entries(values: list[Any]) -> Measurement:
    from curie_worker.managed_cni_probe_programs import probe_kit_digest

    return Measurement(
        tuple(values), None, PRODUCER_KIND, producer_constants_digest(), probe_kit_digest()
    )


def fact_values(**changes: Any) -> dict[str, Any]:
    values: dict[str, Any] = {
        "runtime_id": "rt-1",
        "runtime_generation": "3",
        "guard_config_digest": GUARD,
        "identity": CniIdentity(full_document(), "digest"),
        "entries": bound_entries([entry()]),
    }
    return values | changes


def test_cni_digest_is_the_exact_channel_document() -> None:
    from curie_worker.managed_cni_probe_programs import probe_kit_digest

    assert cni_digest("i") == sha256_canonical(
        {
            "producer_kind": PRODUCER_KIND,
            "producer_constants_digest": producer_constants_digest(),
            "probe_kit_digest": probe_kit_digest(),
            "identity_digest": "i",
        }
    )


def test_managed_cni_fact_echoes_the_inputs_and_hashes_observations() -> None:
    values = fact_values()
    fact = managed_cni_fact(**values)
    assert fact["fact_kind"] == "managed_cni_fact"
    assert fact["fact_version"] == 2
    assert fact["producer_kind"] == PRODUCER_KIND
    assert fact["producer_constants_digest"] == producer_constants_digest()
    assert fact["runtime_id"] == "rt-1"
    assert fact["runtime_generation"] == "3"
    assert fact["guard_config_digest"] == GUARD
    assert fact["identity"] is values["identity"].document
    assert fact["identity_digest"] == "digest"
    assert fact["observations"] == [entry().document()]


@pytest.mark.parametrize(
    "changes",
    [
        {"guard_config_digest": "D" * 64},
        {"guard_config_digest": "d" * 63},
        {"runtime_id": 1},
        {"runtime_id": ""},
        {"runtime_generation": ""},
        {"runtime_generation": 3},
        {"entries": [entry()]},
        {"entries": Measurement((entry(),), None)},
    ],
)
def test_managed_cni_fact_refuses_invalid_inputs(changes: dict[str, Any]) -> None:
    refuses(managed_cni_fact, **fact_values(**changes))


def test_managed_cni_fact_refuses_a_duplicate_observation_key() -> None:
    values = fact_values(
        entries=bound_entries([entry(8, "rbac_policy"), entry(8, "rbac_policy", "fail")])
    )
    refuses(managed_cni_fact, **values)


# ---------------------------------------------------------------------------
# ManagedIdentityAPI
# ---------------------------------------------------------------------------


def api_client() -> ManagedIdentityAPI:
    client = ManagedIdentityAPI.__new__(ManagedIdentityAPI)
    client._paths = integration_provider().paths()
    return client


def test_managed_identity_api_read_checks_the_path_allowlist() -> None:
    client = api_client()

    async def fake_json(method: str, path: str, value: Any = None) -> dict[str, Any]:
        return {"path": path, "method": method}

    client._json = fake_json  # type: ignore[method-assign]
    assert run(client.read(ADDON_PATH)) == {"path": ADDON_PATH, "method": "GET"}
    refuses(run, client.read("/api/v1/namespaces/kube-system/secrets/x"))
    refuses(run, client.read("/apis/apps/v1/namespaces/kube-system/replicasets"))


def test_managed_identity_api_review_wraps_the_attributes() -> None:
    client = ManagedIdentityAPI.__new__(ManagedIdentityAPI)
    captured: list[tuple[Any, ...]] = []

    async def fake_access_review(
        user: str, groups: Any, attributes: ResourceAttributes
    ) -> bool | None:
        captured.append((user, list(groups), attributes))
        return True

    client.access_review = fake_access_review  # type: ignore[method-assign]
    assert (
        run(client.review("sa", ["g1", "g2"], {"verb": "get", "group": "", "resource": "nodes"}))
        is True
    )
    assert captured == [
        ("sa", ["g1", "g2"], ResourceAttributes(verb="get", group="", resource="nodes"))
    ]


def test_managed_identity_api_read_role_paths_and_validation() -> None:
    client = api_client()

    async def fake_json(method: str, path: str, value: Any = None) -> dict[str, Any]:
        return {"path": path}

    client._json = fake_json  # type: ignore[method-assign]
    assert run(client.read_role("ClusterRole", "", "system:basic-user")) == {
        "path": "/apis/rbac.authorization.k8s.io/v1/clusterroles/system:basic-user"
    }
    assert run(client.read_role("Role", "kube-system", "kubeadm:kubelet-config")) == {
        "path": "/apis/rbac.authorization.k8s.io/v1/namespaces/kube-system/roles/"
        + "kubeadm:kubelet-config"
    }
    refuses(run, client.read_role("ClusterRole", "kube-system", "reads"))
    refuses(run, client.read_role("Role", "Kube", "reads"))
    refuses(run, client.read_role("Role", "", "reads"))
    refuses(run, client.read_role("Secret", "kube-system", "reads"))
    refuses(run, client.read_role("ClusterRole", "", "system:../secrets"))


# ---------------------------------------------------------------------------
# CniIdentityFact refusal plumbing
# ---------------------------------------------------------------------------


class FactHarness:
    def __init__(
        self,
        state: dict[str, Any],
        campaign: CniIdentity,
        *,
        guard_digest: str = GUARD,
        provider: ProviderEntry | None = None,
    ) -> None:
        self.guard_digest = guard_digest
        self.least: str | None = None
        self.guard_error: Exception | None = None
        self.least_calls = 0

        async def guard() -> str:
            if self.guard_error is not None:
                raise self.guard_error
            return self.guard_digest

        async def least_privilege() -> str | None:
            self.least_calls += 1
            return self.least

        self.producer = CniIdentityFact(
            MapReader(state),
            provider if provider is not None else integration_provider(),
            (Placement({}, (), ()),),
            campaign=campaign,
            guard_config_digest=GUARD,
            guard=guard,
            least_privilege=least_privilege,
        )

    def observe(self) -> str:
        return run(self.producer.observe())


def test_cni_identity_fact_rejects_a_bad_guard_digest() -> None:
    campaign = integration_observe(integration_state())
    with pytest.raises(ProbeKitRefused):
        CniIdentityFact(
            MapReader(integration_state()),
            integration_provider(),
            (Placement({}, (), ()),),
            campaign=campaign,
            guard_config_digest="G",
            guard=lambda: None,  # type: ignore[arg-type]
            least_privilege=lambda: None,  # type: ignore[arg-type]
        )


def test_cni_identity_fact_success_returns_the_channel_digest() -> None:
    state = integration_state()
    campaign = integration_observe(state)
    harness = FactHarness(state, campaign)
    assert harness.producer.fact == "cni"
    assert harness.observe() == cni_digest(campaign.digest)
    assert harness.least_calls == 1
    assert harness.producer.refusal is None


def test_cni_identity_fact_guard_mismatch_sets_the_reason() -> None:
    state = integration_state()
    harness = FactHarness(state, integration_observe(state), guard_digest="e" * 64)
    with pytest.raises(ProbeKitRefused):
        harness.observe()
    assert harness.producer.refusal == "guard_config_changed"


def test_cni_identity_fact_propagates_the_least_privilege_reason() -> None:
    state = integration_state()
    harness = FactHarness(state, integration_observe(state))
    harness.least = "measuring_review_allowed"
    with pytest.raises(ProbeKitRefused):
        harness.observe()
    assert harness.producer.refusal == "measuring_review_allowed"


def test_cni_identity_fact_unreadable_identity_is_cni_unavailable() -> None:
    state = integration_state()
    harness = FactHarness(state, integration_observe(state))
    state.pop(ADDON_PATH)
    with pytest.raises(ProbeKitRefused):
        harness.observe()
    assert harness.producer.refusal == "cni_unavailable"


def test_cni_identity_fact_unexpected_guard_error_is_cni_unavailable() -> None:
    state = integration_state()
    harness = FactHarness(state, integration_observe(state))
    harness.guard_error = RuntimeError("boom")
    with pytest.raises(ProbeKitRefused):
        harness.observe()
    assert harness.producer.refusal == "cni_unavailable"


def test_cni_identity_fact_clears_a_previous_refusal_on_success() -> None:
    state = integration_state()
    harness = FactHarness(state, integration_observe(state))
    harness.least = "measuring_review_allowed"
    with pytest.raises(ProbeKitRefused):
        harness.observe()
    assert harness.producer.refusal == "measuring_review_allowed"
    harness.least = None
    assert harness.observe() == cni_digest(harness.producer._campaign.digest)
    assert harness.producer.refusal is None


def test_cni_identity_fact_a_changed_identity_refuses() -> None:
    state = integration_state()
    harness = FactHarness(state, integration_observe(state))
    state["nodes"][1]["status"]["nodeInfo"]["kernelVersion"] = "6.13.0"
    with pytest.raises(ProbeKitRefused):
        harness.observe()
    assert harness.producer.refusal == "eligible_nodes_changed"
    assert harness.least_calls == 0


def test_cni_identity_fact_deadline_uses_the_constant_in_seconds(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    state = integration_state()
    harness = FactHarness(state, integration_observe(state))

    async def slow() -> str | None:
        await asyncio.Event().wait()
        return None

    harness.producer._least_privilege = slow  # type: ignore[assignment]
    monkeypatch.setitem(mci.PRODUCER_CONSTANTS, "per_call_deadline_ms", 1)
    with pytest.raises(ProbeKitRefused):
        harness.observe()
    assert harness.producer.refusal == "deadline_missed"
