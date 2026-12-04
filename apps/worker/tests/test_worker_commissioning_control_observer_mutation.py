"""Mutation-killing tests for ``curie_worker.commissioning_control_observer``.

The behavioral suite in ``test_commissioning_control_observer`` drives a handful
of broad drift cases. These tests pin the parts it leaves unasserted: the fixed
constants and exact default tables, the strict-type helpers, the branch
structure of ``_match`` and ``_controller``, every constructor guard, the reader
call arguments, and the exact digest document.

Everything is offline: the reader is the in-memory fake from the behavioral
suite, optionally wrapped to record the calls it receives.
"""

from __future__ import annotations

import asyncio
import hashlib
from copy import deepcopy
from typing import Any

import pytest
from curie_worker import commissioning_control_installation as ci
from curie_worker import commissioning_control_observer as co
from curie_worker.commissioning_control_profile import GUARD_SERVER_LABEL, GUARD_TARGET_PORT
from curie_worker.managed_cni_probe_kit import PRODUCER_CONSTANTS
from curie_worker.protected_kubernetes_projection import parse_projection
from curie_worker.protected_launch_records import canonical_json

from .protected_configuration_vectors import canonical
from .test_commissioning_control_observer import (
    CONTAINER,
    INSTALLED,
    POD_UID,
    PROFILE,
    ROSTER,
    RS_KEY,
    RS_NAME,
    RS_UID,
    Reader,
    observe,
    observer,
)
from .test_commissioning_control_profile import projection
from .test_protected_kubernetes_projection import projection_value as PROJECTION_VALUE

KEYS = [key for key, _ in INSTALLED.uids]
WEBHOOK, DEPLOYMENT, SERVICE, SECRET, NAMESPACE = KEYS[5], KEYS[4], KEYS[3], KEYS[2], KEYS[0]
GUARD_DIGEST = PROFILE.digest[:32]
GUARD_IMAGE = PROFILE.as_dict()["guard"]["image"]
GUARD_SERVICE = PROFILE.as_dict()["guard"]["service_name"]
GUARD_NAMESPACE = PROFILE.as_dict()["control_namespace"]


def refused(call: Any) -> ci.ControlInstallationRefused:
    with pytest.raises(ci.ControlInstallationRefused) as caught:
        call()
    return caught.value


def refused_with_contract(call: Any) -> None:
    raised = refused(call)
    assert str(raised) == "Protected control installation refused"
    assert raised.args == ("Protected control installation refused",)
    assert raised.__cause__ is None
    assert raised.__suppress_context__ is True


# ---------------------------------------------------------------------------
# Fixed constants
# ---------------------------------------------------------------------------


def test_fact_is_the_control_profile_name():
    assert co.FACT == "control_profile"
    assert co.__all__ == ["FACT", "ControlObserver", "ControlReader"]


def test_deadline_is_the_producer_deadline_in_seconds(monkeypatch):
    monkeypatch.setitem(PRODUCER_CONSTANTS, "per_call_deadline_ms", 4000)
    assert co._deadline() == 4.0
    monkeypatch.setitem(PRODUCER_CONSTANTS, "per_call_deadline_ms", 1500)
    assert co._deadline() == 1.5


@pytest.mark.parametrize(
    "value",
    [
        "containerd://" + "a" * 64,
        "cri-o://" + "0" * 64,
        "docker://" + "f" * 64,
        "containerd://" + "0123456789abcdef" * 4,
    ],
)
def test_the_container_id_pattern_accepts_the_runtimes(value):
    assert co._CONTAINER == r"(?:containerd|cri-o|docker)://[0-9a-f]{64}"
    import re

    assert re.fullmatch(co._CONTAINER, value) is not None


@pytest.mark.parametrize(
    "value",
    [
        "containerd://" + "a" * 63,
        "containerd://" + "a" * 65,
        "containerd://" + "A" * 64,
        "gcr://" + "a" * 64,
        "containerd:/" + "a" * 64,
        "containerd://" + "g" * 64,
        "",
    ],
)
def test_the_container_id_pattern_refuses_every_other_shape(value):
    import re

    assert re.fullmatch(co._CONTAINER, value) is None


# ---------------------------------------------------------------------------
# The refusal helper and the strict-type helpers
# ---------------------------------------------------------------------------


def test_refuse_raises_the_fixed_control_refusal():
    refused_with_contract(co._refuse)


def test_require_only_refuses_a_falsy_condition():
    assert co._require(True) is None
    assert co._require(1) is None
    refused_with_contract(lambda: co._require(False))
    refused_with_contract(lambda: co._require(0))
    refused_with_contract(lambda: co._require(None))


def test_any_allows_every_value():
    for value in (None, 0, "", {}, [], object(), False):
        assert co._any(value) is True


def test_equals_is_strict_about_the_exact_type():
    assert co._equals(1)(1) is True
    assert co._equals({})({}) is True
    assert co._equals("Cluster")("Cluster") is True
    # A bool is an int subclass but not the same exact type.
    assert co._equals(1)(True) is False
    assert co._equals(True)(1) is False
    assert co._equals(1) is not co._equals(1)


def test_equals_refuses_a_subclass_instance():
    class One(int):
        pass

    assert co._equals(1)(One(1)) is False


# ---------------------------------------------------------------------------
# The allowed-member tables
# ---------------------------------------------------------------------------


def test_metadata_members_are_the_five_server_managed_ones():
    assert set(co._METADATA) == {
        ("metadata", "creationTimestamp"),
        ("metadata", "uid"),
        ("metadata", "resourceVersion"),
        ("metadata", "generation"),
        ("metadata", "managedFields"),
    }
    for allowed in co._METADATA.values():
        assert allowed is co._any


def test_defaults_cover_exactly_the_five_roster_kinds():
    assert set(co._DEFAULTS) == {
        "Namespace",
        "Secret",
        "Service",
        "Deployment",
        "ValidatingWebhookConfiguration",
    }
    assert co._DEFAULTS["Secret"] == {}
    assert co._DEFAULTS["ValidatingWebhookConfiguration"] == {}


def test_namespace_defaults_are_the_finalizers_and_active_phase():
    defaults = co._DEFAULTS["Namespace"]
    assert set(defaults) == {("spec",), ("status",)}
    assert defaults[("spec",)]({"finalizers": ["kubernetes"]}) is True
    assert defaults[("spec",)]({"finalizers": []}) is False
    assert defaults[("spec",)]({"finalizers": ["other"]}) is False
    assert defaults[("status",)]({"phase": "Active"}) is True
    assert defaults[("status",)]({"phase": "Terminating"}) is False


def test_service_defaults_are_the_measured_service_values():
    defaults = co._DEFAULTS["Service"]
    assert set(defaults) == {
        ("spec", "clusterIP"),
        ("spec", "clusterIPs"),
        ("spec", "ipFamilies"),
        ("spec", "ipFamilyPolicy"),
        ("spec", "internalTrafficPolicy"),
        ("spec", "sessionAffinity"),
        ("status",),
    }
    for path in (
        ("spec", "clusterIP"),
        ("spec", "clusterIPs"),
        ("spec", "ipFamilies"),
        ("spec", "ipFamilyPolicy"),
    ):
        assert defaults[path] is co._any
    assert defaults[("spec", "internalTrafficPolicy")]("Cluster") is True
    assert defaults[("spec", "internalTrafficPolicy")]("Local") is False
    assert defaults[("spec", "sessionAffinity")]("None") is True
    assert defaults[("spec", "sessionAffinity")]("ClientIP") is False
    assert defaults[("status",)]({"loadBalancer": {}}) is True
    assert defaults[("status",)]({"loadBalancer": {"ingress": []}}) is False


def test_deployment_defaults_pin_every_measured_value():
    defaults = co._DEFAULTS["Deployment"]
    assert defaults[("spec", "progressDeadlineSeconds")](600) is True
    assert defaults[("spec", "progressDeadlineSeconds")](601) is False
    assert defaults[("spec", "revisionHistoryLimit")](10) is True
    assert defaults[("spec", "revisionHistoryLimit")](9) is False
    assert (
        defaults[("spec", "strategy")](
            {"rollingUpdate": {"maxSurge": "25%", "maxUnavailable": "25%"}, "type": "RollingUpdate"}
        )
        is True
    )
    assert (
        defaults[("spec", "strategy")](
            {"rollingUpdate": {"maxSurge": "50%", "maxUnavailable": "25%"}, "type": "RollingUpdate"}
        )
        is False
    )
    container = ("spec", "template", "spec", "containers", "*")
    assert defaults[(*container, "ports", "*", "protocol")]("TCP") is True
    assert defaults[(*container, "ports", "*", "protocol")]("UDP") is False
    assert defaults[(*container, "readinessProbe", "failureThreshold")](3) is True
    assert defaults[(*container, "readinessProbe", "successThreshold")](1) is True
    assert defaults[(*container, "readinessProbe", "timeoutSeconds")](1) is True
    assert defaults[(*container, "resources")]({}) is True
    assert defaults[(*container, "resources")]({"limits": {}}) is False
    assert defaults[(*container, "terminationMessagePath")]("/dev/termination-log") is True
    assert defaults[(*container, "terminationMessagePolicy")]("File") is True
    assert defaults[(*container, "terminationMessagePolicy")]("FallbackToLogsOnError") is False
    assert defaults[("spec", "template", "spec", "dnsPolicy")]("ClusterFirst") is True
    assert defaults[("spec", "template", "spec", "restartPolicy")]("Always") is True
    assert defaults[("spec", "template", "spec", "schedulerName")]("default-scheduler") is True
    assert defaults[("spec", "template", "spec", "terminationGracePeriodSeconds")](30) is True
    assert defaults[("status",)] is co._any


def test_the_only_deployment_annotation_is_the_revision():
    allowed = co._DEFAULTS["Deployment"][("metadata", "annotations")]
    assert allowed({"deployment.kubernetes.io/revision": "1"}) is True
    assert allowed({}) is True
    assert allowed({"deployment.kubernetes.io/revision": "1", "other": "x"}) is False
    assert allowed({"other": "x"}) is False
    assert allowed([]) is False
    assert allowed("deployment.kubernetes.io/revision") is False


def test_pod_defaults_are_the_deployment_template_defaults_rekeyed():
    template = ("spec", "template", "spec")
    expected = {
        path[len(template) :]: allowed
        for path, allowed in co._DEFAULTS["Deployment"].items()
        if path[: len(template)] == template
    }
    for path, allowed in expected.items():
        assert co._POD_DEFAULTS[path] is allowed


def test_pod_defaults_add_the_scheduler_and_admission_members():
    assert co._POD_DEFAULTS[("serviceAccount",)]("default") is True
    assert co._POD_DEFAULTS[("serviceAccountName",)]("default") is True
    assert co._POD_DEFAULTS[("priority",)](0) is True
    assert co._POD_DEFAULTS[("preemptionPolicy",)]("PreemptLowerPriority") is True
    assert co._POD_DEFAULTS[("preemptionPolicy",)]("Never") is False


def test_pod_node_name_is_a_bounded_string():
    allowed = co._POD_DEFAULTS[("nodeName",)]
    assert allowed("node-a") is True
    assert allowed("a") is True
    assert allowed("a" * 253) is True
    assert allowed("") is False
    assert allowed("a" * 254) is False
    assert allowed(5) is False
    assert allowed(None) is False


def test_pod_tolerations_are_exactly_the_two_measured_ones():
    allowed = co._POD_DEFAULTS[("tolerations",)]
    measured = [
        {"effect": "NoExecute", "key": key, "operator": "Exists", "tolerationSeconds": 300}
        for key in ("node.kubernetes.io/not-ready", "node.kubernetes.io/unreachable")
    ]
    assert allowed(measured) is True
    assert allowed(measured[:1]) is False
    assert allowed([]) is False
    reordered = [measured[1], measured[0]]
    assert allowed(reordered) is False
    longer = [*measured, measured[0]]
    assert allowed(longer) is False


def test_pod_metadata_is_the_closed_controller_created_set():
    assert co._POD_METADATA == frozenset(
        {
            "creationTimestamp",
            "generateName",
            "generation",
            "labels",
            "managedFields",
            "name",
            "namespace",
            "ownerReferences",
            "resourceVersion",
            "uid",
        }
    )
    assert isinstance(co._POD_METADATA, frozenset)
    assert "annotations" not in co._POD_METADATA


# ---------------------------------------------------------------------------
# _controller: exactly one controlling apps/v1 reference of the named kind
# ---------------------------------------------------------------------------


def _reference(**changes: Any) -> dict[str, Any]:
    value: dict[str, Any] = {
        "apiVersion": "apps/v1",
        "kind": "ReplicaSet",
        "name": "rs",
        "uid": "u",
        "controller": True,
    }
    value.update(changes)
    return value


def test_controller_returns_the_single_reference():
    reference = _reference()
    assert co._controller({"ownerReferences": [reference]}, "ReplicaSet") is reference


def test_controller_defaults_a_missing_reference_list_to_empty_and_refuses():
    refused_with_contract(lambda: co._controller({}, "ReplicaSet"))
    refused_with_contract(lambda: co._controller({"ownerReferences": None}, "ReplicaSet"))
    refused_with_contract(lambda: co._controller({"ownerReferences": []}, "ReplicaSet"))


def test_controller_refuses_more_than_one_reference():
    refused_with_contract(
        lambda: co._controller({"ownerReferences": [_reference(), _reference()]}, "ReplicaSet")
    )


def test_controller_refuses_a_non_list_reference_container():
    refused_with_contract(
        lambda: co._controller({"ownerReferences": {"0": _reference()}}, "ReplicaSet")
    )
    refused_with_contract(
        lambda: co._controller({"ownerReferences": (_reference(),)}, "ReplicaSet")
    )


@pytest.mark.parametrize(
    "reference",
    [
        _reference(apiVersion="v1"),
        _reference(apiVersion="apps/v1beta1"),
        _reference(kind="StatefulSet"),
        _reference(controller=False),
        _reference(controller=1),
        _reference(controller=None),
    ],
)
def test_controller_refuses_a_reference_that_is_not_the_controlling_apps_object(reference):
    refused_with_contract(lambda: co._controller({"ownerReferences": [reference]}, "ReplicaSet"))


def test_controller_refuses_a_reference_missing_any_member():
    for member in ("apiVersion", "kind", "controller"):
        reference = _reference()
        reference.pop(member)
        refused_with_contract(
            lambda reference=reference: co._controller(
                {"ownerReferences": [reference]}, "ReplicaSet"
            )
        )


def test_controller_requires_the_named_kind_not_merely_apps_v1():
    reference = _reference(kind="Deployment")
    assert co._controller({"ownerReferences": [reference]}, "Deployment") is reference
    refused_with_contract(lambda: co._controller({"ownerReferences": [reference]}, "ReplicaSet"))


# ---------------------------------------------------------------------------
# _match: closed comparison with the allowed member additions
# ---------------------------------------------------------------------------


def test_match_accepts_an_exact_scalar():
    assert co._match("TCP", "TCP", {}) is None
    refused_with_contract(lambda: co._match("TCP", "UDP", {}))


def test_match_is_strict_about_scalar_types():
    refused_with_contract(lambda: co._match(1, True, {}))
    refused_with_contract(lambda: co._match(True, 1, {}))
    refused_with_contract(lambda: co._match(1.0, 1, {}))


def test_match_requires_the_rendered_member_to_be_present():
    # The rendering has a member the observation lacks.
    refused_with_contract(lambda: co._match({"a": 1}, {"a": 1, "b": 2}, {}))


def test_match_allows_an_added_member_only_through_a_default():
    assert co._match({"a": 1, "b": 2}, {"a": 1}, {("b",): co._any}) is None
    refused_with_contract(lambda: co._match({"a": 1, "b": 2}, {"a": 1}, {}))


def test_match_refuses_an_added_member_whose_default_rejects_it():
    allowed = co._equals("Cluster")
    assert co._match({"policy": "Cluster"}, {}, {("policy",): allowed}) is None
    refused_with_contract(lambda: co._match({"policy": "Local"}, {}, {("policy",): allowed}))


def test_match_passes_the_full_path_to_a_nested_default():
    seen: list[Any] = []

    def allowed(value: Any) -> bool:
        seen.append(value)
        return True

    assert co._match({"a": {"b": 1, "c": 2}}, {"a": {"b": 1}}, {("a", "c"): allowed}) is None
    assert seen == [2]


def test_match_requires_a_dict_where_the_rendering_is_a_dict():
    refused_with_contract(lambda: co._match([], {}, {}))
    refused_with_contract(lambda: co._match("x", {}, {}))
    refused_with_contract(lambda: co._match(None, {}, {}))


def test_match_compares_lists_elementwise_and_by_length():
    assert co._match([1, 2], [1, 2], {}) is None
    refused_with_contract(lambda: co._match([1, 2, 3], [1, 2], {}))
    refused_with_contract(lambda: co._match([1], [1, 2], {}))
    refused_with_contract(lambda: co._match({"0": 1}, [1], {}))


def test_match_star_segment_threads_through_list_items():
    allowed = co._equals("TCP")
    observed = [{"protocol": "TCP"}, {"protocol": "TCP"}]
    rendered = [{"protocol": "TCP"}, {"protocol": "TCP"}]
    assert co._match(observed, rendered, {("*", "protocol"): allowed}) is None
    bad = [{"protocol": "TCP"}, {"protocol": "UDP"}]
    refused_with_contract(lambda: co._match(bad, rendered, {("*", "protocol"): allowed}))


def test_match_refuses_a_nested_extra_member_without_a_default():
    observed = {"spec": {"containers": [{"image": "x", "hostNetwork": True}]}}
    rendered = {"spec": {"containers": [{"image": "x"}]}}
    refused_with_contract(lambda: co._match(observed, rendered, {}))


def test_match_uses_the_star_key_for_a_list_item_default():
    observed = {"items": [{"a": 1, "b": 2}]}
    rendered = {"items": [{"a": 1}]}
    assert co._match(observed, rendered, {("items", "*", "b"): co._any}) is None


# ---------------------------------------------------------------------------
# Constructor: every guard refuses
# ---------------------------------------------------------------------------


def _installed_for(roster: tuple[dict[str, Any], ...]) -> ci.InstalledControl:
    return ci.InstalledControl(
        tuple((ci.object_key(d), f"00000000-0000-4000-8000-{i:012d}") for i, d in enumerate(roster))
    )


def _construct(**changes: Any) -> co.ControlObserver | ci.ControlInstallationRefused:
    arguments: dict[str, Any] = {
        "reader": Reader(),
        "profile": PROFILE,
        "projection": projection(),
        "roster": ROSTER,
        "installed": INSTALLED,
    }
    arguments.update(changes)
    try:
        return co.ControlObserver(**arguments)
    except ci.ControlInstallationRefused as raised:
        assert str(raised) == "Protected control installation refused"
        assert raised.__cause__ is None
        return raised


def test_a_valid_constructor_binds_the_roster_and_its_template():
    built = _construct()
    assert isinstance(built, co.ControlObserver)
    assert built.fact == "control_profile"
    assert built._profile is PROFILE
    assert built._roster is ROSTER
    assert built._installed is INSTALLED
    assert built._template is ROSTER[4]["spec"]["template"]


@pytest.mark.parametrize("profile", [object(), {}, None, "profile"])
def test_constructor_refuses_a_profile_that_is_not_a_control_profile(profile):
    assert isinstance(_construct(profile=profile), ci.ControlInstallationRefused)


@pytest.mark.parametrize("chosen", [object(), {}, None])
def test_constructor_refuses_a_projection_that_is_not_a_projection(chosen):
    assert isinstance(_construct(projection=chosen), ci.ControlInstallationRefused)


def test_constructor_refuses_an_installed_control_that_is_not_installed_control():
    assert isinstance(_construct(installed=object()), ci.ControlInstallationRefused)


def test_constructor_refuses_a_roster_that_is_not_a_tuple():
    assert isinstance(_construct(roster=list(ROSTER)), ci.ControlInstallationRefused)
    assert isinstance(_construct(roster=()), ci.ControlInstallationRefused)


def test_constructor_refuses_roster_keys_out_of_installed_order():
    reordered = ci.InstalledControl(INSTALLED.uids[::-1])
    assert isinstance(_construct(installed=reordered), ci.ControlInstallationRefused)


def test_constructor_refuses_a_dropped_roster_object():
    # The installed record still names the webhook the roster no longer has.
    assert isinstance(
        _construct(roster=ROSTER[:-1]),
        ci.ControlInstallationRefused,
    )


def test_constructor_refuses_an_unknown_roster_kind():
    documents = list(deepcopy(ROSTER))
    documents[0]["kind"] = "ConfigMap"
    roster = tuple(documents)
    assert isinstance(
        _construct(roster=roster, installed=_installed_for(roster)),
        ci.ControlInstallationRefused,
    )


def test_constructor_refuses_a_profile_bound_to_another_projection():
    other = deepcopy(PROJECTION_VALUE())
    other["launch_identity"] = "launch/other-v1"
    foreign = parse_projection(canonical(other))
    assert foreign.digest != projection().digest
    assert isinstance(_construct(projection=foreign), ci.ControlInstallationRefused)


def test_constructor_refuses_a_roster_without_a_deployment():
    documents = tuple(d for d in ROSTER if d["kind"] != "Deployment")
    assert isinstance(
        _construct(roster=documents, installed=_installed_for(documents)),
        ci.ControlInstallationRefused,
    )


def test_constructor_refuses_a_roster_with_two_deployments():
    documents = ROSTER + (deepcopy(ROSTER[4]),)
    assert isinstance(
        _construct(roster=documents, installed=_installed_for(documents)),
        ci.ControlInstallationRefused,
    )


def test_constructor_refuses_a_guard_template_with_wrong_labels():
    documents = list(deepcopy(ROSTER))
    documents[4]["spec"]["template"]["metadata"]["labels"] = {"app": "guard"}
    assert isinstance(_construct(roster=tuple(documents)), ci.ControlInstallationRefused)


def test_constructor_refuses_a_guard_template_with_two_containers():
    documents = list(deepcopy(ROSTER))
    containers = documents[4]["spec"]["template"]["spec"]["containers"]
    containers.append(deepcopy(containers[0]))
    assert isinstance(_construct(roster=tuple(documents)), ci.ControlInstallationRefused)


def test_constructor_refuses_a_guard_template_with_a_foreign_image():
    documents = list(deepcopy(ROSTER))
    documents[4]["spec"]["template"]["spec"]["containers"][0]["image"] = (
        "registry.example.com/x@sha256:" + "d" * 64
    )
    assert isinstance(_construct(roster=tuple(documents)), ci.ControlInstallationRefused)


def test_constructor_wraps_a_malformed_roster_as_a_refusal_with_no_cause():
    documents = list(deepcopy(ROSTER))
    documents[4]["spec"]["template"] = {}
    raised = _construct(roster=tuple(documents))
    assert isinstance(raised, ci.ControlInstallationRefused)
    assert raised.__suppress_context__ is True
    assert raised.__context__ is not None


@pytest.mark.parametrize("timeout", [None, 0, -1, 5.0, 4.000001, "1", True, False, object()])
def test_constructor_refuses_an_unbounded_reader_timeout(timeout):
    reader = Reader()
    reader.request_timeout = timeout  # type: ignore[assignment]
    assert isinstance(_construct(reader=reader), ci.ControlInstallationRefused)


@pytest.mark.parametrize("timeout", [1, 1.0, 0.5, 4, 4.0])
def test_constructor_accepts_a_timeout_within_the_deadline(timeout):
    reader = Reader()
    reader.request_timeout = timeout  # type: ignore[assignment]
    assert isinstance(_construct(reader=reader), co.ControlObserver)


def test_constructor_deadline_is_read_at_construction(monkeypatch):
    monkeypatch.setitem(PRODUCER_CONSTANTS, "per_call_deadline_ms", 500)
    reader = Reader()
    reader.request_timeout = 0.5
    assert isinstance(_construct(reader=reader), co.ControlObserver)
    reader.request_timeout = 0.6
    assert isinstance(_construct(reader=reader), ci.ControlInstallationRefused)


# ---------------------------------------------------------------------------
# Reading: the exact calls and the exact digest document
# ---------------------------------------------------------------------------


class RecordingReader(Reader):
    def __init__(self) -> None:
        super().__init__()
        self.read_keys: list[str] = []
        self.pod_calls: list[tuple[str, dict[str, str]]] = []
        self.slice_calls: list[tuple[str, str]] = []

    def read(self, key: str) -> dict[str, Any] | None:
        self.read_keys.append(key)
        return super().read(key)

    def pods(self, namespace: str, labels: dict[str, str]) -> list[dict[str, Any]]:
        self.pod_calls.append((namespace, dict(labels)))
        return super().pods(namespace, labels)

    def endpoint_slices(self, namespace: str, service: str) -> list[dict[str, Any]]:
        self.slice_calls.append((namespace, service))
        return super().endpoint_slices(namespace, service)


def test_the_fact_is_the_lowercase_sha256_of_the_exact_document():
    digest = observe(Reader())
    document = {
        "profile_sha256": PROFILE.digest,
        "projection_sha256": projection().digest,
        "kubernetes_version": "v1.35.1",
        "objects": [list(pair) for pair in INSTALLED.uids],
        "guard_pod_uid": POD_UID,
        "guard_container_id": CONTAINER,
    }
    assert digest == hashlib.sha256(canonical_json(document)).hexdigest()
    assert digest == digest.lower()
    assert len(digest) == 64


def test_a_changed_container_id_changes_the_fact():
    first = observe(Reader())
    reader = Reader()
    reader.guard["status"]["containerStatuses"][0]["containerID"] = "cri-o://" + "b" * 64
    assert observe(reader) != first


def test_a_different_server_git_version_changes_the_fact():
    first = observe(Reader())
    reader = Reader()
    reader.server = {"major": "1", "minor": "35", "gitVersion": "v1.35.2"}
    assert observe(reader) != first


def test_the_reader_is_asked_for_each_roster_object_in_order():
    reader = RecordingReader()
    asyncio.run(observer(reader).observe())
    # Every roster key is read once, then the ReplicaSet owner, in that order.
    assert reader.read_keys == [*KEYS, RS_KEY]


def test_the_guard_pod_is_selected_by_the_server_label_and_profile_prefix():
    reader = RecordingReader()
    asyncio.run(observer(reader).observe())
    assert reader.pod_calls == [(GUARD_NAMESPACE, {GUARD_SERVER_LABEL: GUARD_DIGEST})]


def test_endpoints_are_read_from_the_guard_service_in_the_control_namespace():
    reader = RecordingReader()
    asyncio.run(observer(reader).observe())
    assert reader.slice_calls == [(GUARD_NAMESPACE, GUARD_SERVICE)]


def test_the_replica_set_is_read_by_its_composed_key():
    reader = RecordingReader()
    asyncio.run(observer(reader).observe())
    assert RS_KEY in reader.read_keys
    assert RS_KEY == "/".join(("apps/v1", "ReplicaSet", GUARD_NAMESPACE, RS_NAME))


# ---------------------------------------------------------------------------
# The roster reads: presence, deletion, UID and the closed comparison
# ---------------------------------------------------------------------------


def test_an_absent_roster_object_refuses():
    reader = Reader()
    del reader.objects[DEPLOYMENT]
    refused_with_contract(lambda: observe(reader))


def test_a_roster_object_that_is_not_a_dict_refuses():
    reader = Reader()
    reader.objects[SERVICE] = ["not", "a", "mapping"]
    refused_with_contract(lambda: observe(reader))


def test_a_recreated_roster_object_refuses_on_the_uid():
    reader = Reader()
    reader.objects[SECRET]["metadata"]["uid"] = "ffffffff-0000-4000-8000-000000000000"
    refused_with_contract(lambda: observe(reader))


def test_a_deleting_roster_object_refuses():
    reader = Reader()
    reader.objects[NAMESPACE]["metadata"]["deletionTimestamp"] = "2026-10-22T23:00:00Z"
    refused_with_contract(lambda: observe(reader))


def test_a_roster_object_missing_metadata_refuses():
    reader = Reader()
    reader.objects[SERVICE]["metadata"] = None
    refused_with_contract(lambda: observe(reader))


def test_a_roster_object_with_an_extra_unallowed_member_refuses():
    reader = Reader()
    reader.objects[SECRET]["stringData"] = {"x": "y"}
    refused_with_contract(lambda: observe(reader))


def test_a_changed_config_secret_data_refuses():
    reader = Reader()
    reader.objects[SECRET]["data"]["ca.crt"] = "AAAA"
    refused_with_contract(lambda: observe(reader))


def test_the_control_namespace_is_derived_from_the_profile():
    assert GUARD_NAMESPACE == PROFILE.as_dict()["control_namespace"] == "acme-control"
    assert GUARD_SERVICE == PROFILE.as_dict()["guard"]["service_name"] == "acme-guard"


# ---------------------------------------------------------------------------
# The busy lock: one observation at a time
# ---------------------------------------------------------------------------


def test_a_concurrent_observation_refuses_without_reading():
    reader = RecordingReader()
    producer = observer(reader)
    producer._busy.acquire()
    try:
        refused_with_contract(lambda: asyncio.run(producer.observe()))
    finally:
        producer._busy.release()
    # The refused call never touched the reader.
    assert reader.read_keys == []


def test_the_busy_lock_is_released_after_a_refused_observation():
    reader = Reader()
    producer = observer(reader)

    def broken_version() -> dict[str, Any]:
        raise RuntimeError("server detail")

    original = reader.version
    reader.version = broken_version  # type: ignore[method-assign]
    refused_with_contract(lambda: asyncio.run(producer.observe()))
    assert producer._busy.locked() is False
    reader.version = original  # type: ignore[method-assign]
    assert len(asyncio.run(producer.observe())) == 64


class RecordingLock:
    """A real lock that records the calls the observer makes on it."""

    def __init__(self) -> None:
        import threading

        self._lock = threading.Lock()
        self.events: list[str] = []

    def acquire(self, blocking: bool = True) -> bool:
        self.events.append(f"acquire:{blocking}")
        return self._lock.acquire(blocking)

    def release(self) -> None:
        self.events.append("release")
        self._lock.release()

    def locked(self) -> bool:
        return self._lock.locked()


def test_the_busy_lock_is_acquired_non_blocking_and_released_once():
    reader = Reader()
    producer = observer(reader)
    lock = RecordingLock()
    producer._busy = lock  # type: ignore[assignment]
    asyncio.run(producer.observe())
    assert lock.events == ["acquire:False", "release"]
    assert lock.locked() is False


def test_a_held_lock_refuses_without_reading():
    reader = RecordingReader()
    producer = observer(reader)
    lock = RecordingLock()
    lock.acquire()
    producer._busy = lock  # type: ignore[assignment]
    try:
        refused_with_contract(lambda: asyncio.run(producer.observe()))
    finally:
        lock.release()
    assert reader.read_keys == []
    assert lock.events[1] == "acquire:False"


def test_the_refusal_helper_releases_when_the_thread_start_raises(monkeypatch):
    reader = Reader()
    producer = observer(reader)
    lock = RecordingLock()
    producer._busy = lock  # type: ignore[assignment]

    def broken_to_thread(*args: Any, **kwargs: Any) -> Any:
        raise RuntimeError("thread detail")

    monkeypatch.setattr(co.asyncio, "to_thread", broken_to_thread)
    with pytest.raises(RuntimeError, match="thread detail"):
        asyncio.run(producer.observe())
    assert lock.locked() is False
    assert lock.events == ["acquire:False", "release"]


# ---------------------------------------------------------------------------
# The Namespace name label is required to equal the rendered name
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("index", [0, 1])
def test_the_namespace_name_label_must_match_the_rendered_name(index):
    reader = Reader()
    key = KEYS[index]
    reader.objects[key]["metadata"]["labels"]["kubernetes.io/metadata.name"] = "other"
    refused_with_contract(lambda: observe(reader))


def test_the_namespace_name_label_default_is_not_applied_to_other_kinds():
    # A Secret carrying the name label is an extra member without a default.
    reader = Reader()
    reader.objects[SECRET]["metadata"]["labels"]["kubernetes.io/metadata.name"] = "x"
    refused_with_contract(lambda: observe(reader))


def test_the_namespace_identity_label_uses_the_rendered_name_not_the_live_one():
    reader = Reader()
    reader.objects[KEYS[0]]["metadata"]["name"] = "renamed"
    refused_with_contract(lambda: observe(reader))


# ---------------------------------------------------------------------------
# The guard Pod's status branches
# ---------------------------------------------------------------------------


def _status_edit(path: Any, value: Any) -> Any:
    def mutate(reader: Reader) -> None:
        target = reader.guard["status"]
        for member in path[:-1]:
            target = target[member]
        target[path[-1]] = value

    return mutate


def _pod_edit(path: Any, value: Any) -> Any:
    def mutate(reader: Reader) -> None:
        target = reader.guard
        for member in path[:-1]:
            target = target[member]
        target[path[-1]] = value

    return mutate


def test_the_guard_pod_phase_must_be_running():
    reader = Reader()
    _pod_edit(("status", "phase"), "Pending")(reader)
    refused_with_contract(lambda: observe(reader))


@pytest.mark.parametrize(
    ("mutate", "refused"),
    [
        pytest.param(_status_edit(("phase",), "Pending"), True, id="pending"),
        pytest.param(_status_edit(("phase",), "Succeeded"), True, id="succeeded"),
        pytest.param(_status_edit(("phase",), "Running"), False, id="running"),
        pytest.param(_status_edit(("initContainerStatuses",), [{"name": "i"}]), True, id="init"),
        pytest.param(_status_edit(("initContainerStatuses",), []), False, id="init-empty"),
        pytest.param(
            _status_edit(("ephemeralContainerStatuses",), [{"name": "e"}]),
            True,
            id="ephemeral",
        ),
        pytest.param(_status_edit(("containerStatuses", 0, "name"), "other"), True, id="name"),
        pytest.param(_status_edit(("containerStatuses", 0, "ready"), 1), True, id="ready-int"),
        pytest.param(
            _status_edit(("containerStatuses", 0, "restartCount"), 0), False, id="restart-zero"
        ),
        pytest.param(_status_edit(("containerStatuses", 0, "imageID"), 5), True, id="image-id-int"),
        pytest.param(
            _status_edit(("containerStatuses", 0, "state"), {"running": {}, "waiting": {}}),
            True,
            id="state-two",
        ),
        pytest.param(_status_edit(("containerStatuses", 0, "state"), {}), True, id="state-empty"),
        pytest.param(
            _status_edit(("containerStatuses", 0, "state"), {"terminated": {}}),
            True,
            id="state-terminated",
        ),
        pytest.param(
            _status_edit(("containerStatuses", 0, "containerID"), "gcr://" + "a" * 64),
            True,
            id="container-runtime",
        ),
        pytest.param(
            _status_edit(("containerStatuses", 0, "containerID"), "docker://" + "a" * 64),
            False,
            id="container-docker",
        ),
        pytest.param(
            _status_edit(("containerStatuses", 0, "containerID"), "containerd://" + "A" * 64),
            True,
            id="container-uppercase",
        ),
        pytest.param(
            _status_edit(
                ("containerStatuses", 0, "imageID"), "registry.example.com/acme-guard@sha256:"
            ),
            True,
            id="image-id-short",
        ),
    ],
)
def test_guard_status_members_are_checked(mutate, refused):
    reader = Reader()
    mutate(reader)
    if refused:
        refused_with_contract(lambda: observe(reader))
    else:
        assert len(observe(reader)) == 64


def test_the_guard_pod_must_have_exactly_one_container_status():
    for value in ([], [deepcopy(Reader().guard["status"]["containerStatuses"][0])] * 2, None):
        reader = Reader()
        reader.guard["status"]["containerStatuses"] = value
        refused_with_contract(lambda reader=reader: observe(reader))


def test_the_guard_pod_must_not_be_in_the_wrong_namespace():
    reader = Reader()
    reader.guard["metadata"]["namespace"] = "elsewhere"
    refused_with_contract(lambda: observe(reader))


def test_the_guard_pod_labels_must_carry_the_template_hash():
    reader = Reader()
    reader.guard["metadata"]["labels"].pop("pod-template-hash")
    refused_with_contract(lambda: observe(reader))


def test_the_guard_pod_labels_must_carry_the_server_label_at_the_profile_prefix():
    reader = Reader()
    reader.guard["metadata"]["labels"][GUARD_SERVER_LABEL] = "0" * 32
    refused_with_contract(lambda: observe(reader))


def test_the_replica_set_must_not_be_deleting():
    reader = Reader()
    reader.objects[RS_KEY]["metadata"]["deletionTimestamp"] = "2026-10-22T23:00:00Z"
    refused_with_contract(lambda: observe(reader))


def test_the_replica_set_owner_must_be_the_rendered_deployment_name():
    reader = Reader()
    reference = reader.objects[RS_KEY]["metadata"]["ownerReferences"][0]
    assert reference["uid"] == INSTALLED.uid(ci.object_key(ROSTER[4]))
    reference["name"] = "another-deployment"
    refused_with_contract(lambda: observe(reader))


def test_the_replica_set_owner_reference_must_be_the_apps_v1_deployment():
    reader = Reader()
    reader.objects[RS_KEY]["metadata"]["ownerReferences"][0]["apiVersion"] = "v1"
    refused_with_contract(lambda: observe(reader))


def test_the_replica_set_owner_uid_must_match_the_read_replica_set():
    reader = Reader()
    assert reader.objects[RS_KEY]["metadata"]["uid"] == RS_UID
    owner = reader.guard["metadata"]["ownerReferences"][0]
    assert owner["uid"] == RS_UID and owner["kind"] == "ReplicaSet" and owner["controller"] is True
    reader.objects[RS_KEY]["metadata"]["uid"] = "60000000-0000-4000-8000-0000000000ff"
    refused_with_contract(lambda: observe(reader))


def test_a_replica_set_read_that_is_not_a_dict_refuses():
    reader = Reader()
    reader.objects[RS_KEY] = ["not", "a", "mapping"]
    refused_with_contract(lambda: observe(reader))


# ---------------------------------------------------------------------------
# The guard route: one EndpointSlice set, one ready endpoint on the guard port
# ---------------------------------------------------------------------------


def _slice_edit(path: Any, value: Any) -> Any:
    def mutate(reader: Reader) -> None:
        target = reader.slices[0]
        for member in path[:-1]:
            target = target[member]
        target[path[-1]] = value

    return mutate


def test_the_guard_target_port_is_the_declared_constant():
    assert GUARD_TARGET_PORT == 9443
    assert co.GUARD_TARGET_PORT is GUARD_TARGET_PORT


@pytest.mark.parametrize(
    ("mutate", "refused"),
    [
        pytest.param(_slice_edit(("ports",), []), True, id="no-ports"),
        pytest.param(_slice_edit(("ports", 0, "port"), 443), True, id="wrong-port"),
        pytest.param(_slice_edit(("ports", 0, "name"), "http"), True, id="wrong-port-name"),
        pytest.param(_slice_edit(("ports", 0, "protocol"), "UDP"), True, id="wrong-protocol"),
        pytest.param(
            _slice_edit(
                ("ports",),
                [{"name": "https", "port": 9443, "protocol": "TCP"}, {"name": "x"}],
            ),
            True,
            id="two-ports",
        ),
        pytest.param(
            _slice_edit(
                ("ports",),
                [{"protocol": "TCP", "port": 9443, "name": "https"}],
            ),
            False,
            id="port-key-order",
        ),
        pytest.param(_slice_edit(("endpoints",), []), True, id="no-endpoints"),
        pytest.param(_slice_edit(("endpoints",), None), True, id="endpoints-none"),
        pytest.param(_slice_edit(("endpoints", 0, "conditions"), {}), True, id="conditions-empty"),
        pytest.param(
            _slice_edit(("endpoints", 0, "conditions"), {"ready": True, "terminating": True}),
            True,
            id="terminating",
        ),
        pytest.param(
            _slice_edit(("endpoints", 0, "conditions"), {"ready": True, "terminating": False}),
            False,
            id="terminating-false",
        ),
        pytest.param(
            _slice_edit(("endpoints", 0, "conditions"), {"ready": True, "terminating": 0}),
            False,
            id="terminating-zero",
        ),
        pytest.param(
            _slice_edit(("endpoints", 0, "targetRef", "namespace"), "elsewhere"),
            True,
            id="ref-namespace",
        ),
        pytest.param(
            _slice_edit(("endpoints", 0, "targetRef", "name"), "other"),
            True,
            id="ref-name",
        ),
        pytest.param(
            _slice_edit(("endpoints", 0, "targetRef", "kind"), "ReplicaSet"),
            True,
            id="ref-kind",
        ),
        pytest.param(_slice_edit(("endpoints", 0, "targetRef"), {}), True, id="ref-missing"),
        pytest.param(
            _slice_edit(("endpoints", 0, "addresses"), "10.244.0.9"),
            True,
            id="address-scalar",
        ),
    ],
)
def test_guard_route_members_are_checked(mutate, refused):
    reader = Reader()
    mutate(reader)
    if refused:
        refused_with_contract(lambda: observe(reader))
    else:
        assert len(observe(reader)) == 64


def test_no_endpoint_slices_refuses_and_an_extra_empty_slice_is_allowed():
    reader = Reader()
    reader.slices = []
    refused_with_contract(lambda: observe(reader))

    reader = Reader()
    reader.slices.append({"ports": deepcopy(reader.slices[0]["ports"]), "endpoints": []})
    assert len(observe(reader)) == 64


def test_a_second_slice_with_its_own_endpoint_refuses():
    reader = Reader()
    reader.slices.append(deepcopy(reader.slices[0]))
    refused_with_contract(lambda: observe(reader))


def test_an_endpoint_uid_mismatch_refuses():
    reader = Reader()
    reader.slices[0]["endpoints"][0]["targetRef"]["uid"] = "50000000-0000-4000-8000-0000000000ff"
    refused_with_contract(lambda: observe(reader))


# ---------------------------------------------------------------------------
# The guard Pod's spec is the rendered template, closed
# ---------------------------------------------------------------------------


def test_the_guard_pod_spec_equal_to_the_template_plus_defaults_is_accepted():
    reader = Reader()
    assert len(observe(reader)) == 64


@pytest.mark.parametrize(
    ("path", "value"),
    [
        pytest.param(("spec", "hostPID"), True, id="host-pid-added"),
        pytest.param(("spec", "priority"), 5, id="priority-changed"),
        pytest.param(("spec", "serviceAccount"), "admin", id="account-changed"),
        pytest.param(("spec", "dnsPolicy"), "Default", id="dns-changed"),
        pytest.param(("spec", "restartPolicy"), "Never", id="restart-changed"),
        pytest.param(("spec", "schedulerName"), "other", id="scheduler-changed"),
        pytest.param(("spec", "terminationGracePeriodSeconds"), 60, id="grace-changed"),
        pytest.param(("spec", "containers", 0, "ports", 0, "protocol"), "UDP", id="port-protocol"),
        pytest.param(
            ("spec", "containers", 0, "readinessProbe", "failureThreshold"),
            5,
            id="probe-failure",
        ),
        pytest.param(
            ("spec", "containers", 0, "readinessProbe", "successThreshold"),
            2,
            id="probe-success",
        ),
        pytest.param(
            ("spec", "containers", 0, "readinessProbe", "timeoutSeconds"),
            2,
            id="probe-timeout",
        ),
        pytest.param(
            ("spec", "containers", 0, "terminationMessagePolicy"),
            "FallbackToLogsOnError",
            id="termination-policy",
        ),
        pytest.param(("spec", "containers", 0, "command"), ["sh"], id="command-changed"),
        pytest.param(
            ("spec", "containers", 0, "securityContext", "runAsUser"),
            0,
            id="run-as-root",
        ),
        pytest.param(("metadata", "annotations"), {"x": "y"}, id="pod-annotated"),
        pytest.param(("metadata", "finalizers"), ["x"], id="pod-finalizer"),
    ],
)
def test_guard_pod_spec_drift_refuses(path, value):
    reader = Reader()
    target = reader.guard
    for member in path[:-1]:
        target = target[member]
    target[path[-1]] = value
    refused_with_contract(lambda: observe(reader))


def test_the_pod_metadata_member_set_is_closed():
    # Every accepted member present is fine; an unlisted one refuses.
    reader = Reader()
    assert set(reader.guard["metadata"]) <= co._POD_METADATA
    reader.guard["metadata"]["annotations"] = {}
    refused_with_contract(lambda: observe(reader))
    reader = Reader()
    reader.guard["metadata"]["finalizers"] = []
    refused_with_contract(lambda: observe(reader))


def test_the_toleration_keys_are_the_node_conditions():
    reader = Reader()
    reader.guard["spec"]["tolerations"][0]["key"] = "node.kubernetes.io/memory-pressure"
    refused_with_contract(lambda: observe(reader))


def test_the_toleration_window_is_three_hundred_seconds():
    reader = Reader()
    reader.guard["spec"]["tolerations"][0]["tolerationSeconds"] = 600
    refused_with_contract(lambda: observe(reader))
