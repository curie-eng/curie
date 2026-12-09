"""Mutation tests for ``curie_worker.commissioning_control_observer``."""

from __future__ import annotations

import asyncio
from copy import deepcopy
from typing import Any

import pytest
from curie_worker import commissioning_control_installation as ci
from curie_worker import commissioning_control_observer as co
from curie_worker.managed_cni_probe_kit import PRODUCER_CONSTANTS
from curie_worker.protected_kubernetes_projection import parse_projection

from .protected_configuration_vectors import canonical
from .test_commissioning_control_observer import (
    INSTALLED,
    PROFILE,
    ROSTER,
    RS_KEY,
    RS_UID,
    Reader,
    observe,
    observer,
)
from .test_commissioning_control_profile import projection
from .test_protected_kubernetes_projection import projection_value as PROJECTION_VALUE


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


def test_deadline_is_the_producer_deadline_in_seconds(monkeypatch):
    monkeypatch.setitem(PRODUCER_CONSTANTS, "per_call_deadline_ms", 4000)
    assert co._deadline() == 4.0
    monkeypatch.setitem(PRODUCER_CONSTANTS, "per_call_deadline_ms", 1500)
    assert co._deadline() == 1.5


def test_the_only_deployment_annotation_is_the_revision():
    allowed = co._DEFAULTS["Deployment"][("metadata", "annotations")]
    assert allowed({"deployment.kubernetes.io/revision": "1"}) is True
    assert allowed({}) is True
    assert allowed({"deployment.kubernetes.io/revision": "1", "other": "x"}) is False
    assert allowed({"other": "x"}) is False
    assert allowed([]) is False
    assert allowed("deployment.kubernetes.io/revision") is False


def test_pod_node_name_is_a_bounded_string():
    allowed = co._POD_DEFAULTS[("nodeName",)]
    assert allowed("node-a") is True
    assert allowed("a") is True
    assert allowed("a" * 253) is True
    assert allowed("") is False
    assert allowed("a" * 254) is False
    assert allowed(5) is False
    assert allowed(None) is False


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


def test_controller_defaults_a_missing_reference_list_to_empty_and_refuses():
    refused_with_contract(lambda: co._controller({}, "ReplicaSet"))
    refused_with_contract(lambda: co._controller({"ownerReferences": None}, "ReplicaSet"))
    refused_with_contract(lambda: co._controller({"ownerReferences": []}, "ReplicaSet"))


def test_controller_refuses_more_than_one_reference():
    refused_with_contract(
        lambda: co._controller({"ownerReferences": [_reference(), _reference()]}, "ReplicaSet")
    )


@pytest.mark.parametrize(
    "reference",
    [_reference(controller=1)],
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


def test_match_compares_lists_elementwise_and_by_length():
    assert co._match([1, 2], [1, 2], {}) is None
    refused_with_contract(lambda: co._match([1, 2, 3], [1, 2], {}))
    refused_with_contract(lambda: co._match([1], [1, 2], {}))
    refused_with_contract(lambda: co._match({"0": 1}, [1], {}))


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


def test_constructor_refuses_a_roster_that_is_not_a_tuple():
    assert isinstance(_construct(roster=list(ROSTER)), ci.ControlInstallationRefused)
    assert isinstance(_construct(roster=()), ci.ControlInstallationRefused)


def test_constructor_refuses_a_profile_bound_to_another_projection():
    other = deepcopy(PROJECTION_VALUE())
    other["launch_identity"] = "launch/other-v1"
    foreign = parse_projection(canonical(other))
    assert foreign.digest != projection().digest
    assert isinstance(_construct(projection=foreign), ci.ControlInstallationRefused)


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


@pytest.mark.parametrize("timeout", [-1])
def test_constructor_refuses_an_unbounded_reader_timeout(timeout):
    reader = Reader()
    reader.request_timeout = timeout  # type: ignore[assignment]
    assert isinstance(_construct(reader=reader), ci.ControlInstallationRefused)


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
        pytest.param(_status_edit(("phase",), "Succeeded"), True, id="succeeded"),
        pytest.param(_status_edit(("containerStatuses", 0, "name"), "other"), True, id="name"),
        pytest.param(_status_edit(("containerStatuses", 0, "ready"), 1), True, id="ready-int"),
        pytest.param(
            _status_edit(("containerStatuses", 0, "state"), {"running": {}, "waiting": {}}),
            True,
            id="state-two",
        ),
        pytest.param(_status_edit(("containerStatuses", 0, "state"), {}), True, id="state-empty"),
        pytest.param(
            _status_edit(("containerStatuses", 0, "containerID"), "gcr://" + "a" * 64),
            True,
            id="container-runtime",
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


def test_the_replica_set_owner_uid_must_match_the_read_replica_set():
    reader = Reader()
    assert reader.objects[RS_KEY]["metadata"]["uid"] == RS_UID
    owner = reader.guard["metadata"]["ownerReferences"][0]
    assert owner["uid"] == RS_UID and owner["kind"] == "ReplicaSet" and owner["controller"] is True
    reader.objects[RS_KEY]["metadata"]["uid"] = "60000000-0000-4000-8000-0000000000ff"
    refused_with_contract(lambda: observe(reader))


def _slice_edit(path: Any, value: Any) -> Any:
    def mutate(reader: Reader) -> None:
        target = reader.slices[0]
        for member in path[:-1]:
            target = target[member]
        target[path[-1]] = value

    return mutate


@pytest.mark.parametrize(
    ("mutate", "refused"),
    [
        pytest.param(_slice_edit(("ports",), []), True, id="no-ports"),
        pytest.param(
            _slice_edit(
                ("ports",),
                [{"name": "https", "port": 9443, "protocol": "TCP"}, {"name": "x"}],
            ),
            True,
            id="two-ports",
        ),
        pytest.param(
            _slice_edit(("endpoints", 0, "conditions"), {"ready": True, "terminating": True}),
            True,
            id="terminating",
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


def test_an_endpoint_uid_mismatch_refuses():
    reader = Reader()
    reader.slices[0]["endpoints"][0]["targetRef"]["uid"] = "50000000-0000-4000-8000-0000000000ff"
    refused_with_contract(lambda: observe(reader))
