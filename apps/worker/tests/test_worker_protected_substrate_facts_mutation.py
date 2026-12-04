"""Mutation-killing coverage for the protected substrate facts parser.

The existing suite exercises the happy path and a dozen refusal cases. This
file closes the gaps: the exact validation primitives (``_object``, ``_text``,
``_runner``), the boundary constants (2048, 0x20), every refusal branch, the
exact error surface, and the redacted, frozen result object.
"""

from __future__ import annotations

import copy
import dataclasses
import importlib

import pytest
from curie_worker.sandbox.types import SandboxHandle

CONTAINER_ID = "containerd://" + "c" * 64


def api():
    module = importlib.util.find_spec("curie_worker.protected_substrate_facts")
    assert module is not None, "protected substrate facts parser is absent"
    return importlib.import_module(module.name)


def handle():
    return SandboxHandle(
        thread_key="protected-thread",
        claim_name="claim-example",
        sandbox_name="pod-example",
        namespace="example",
        service_fqdn="runner.example.com",
        port=8080,
        session_id="session-example",
        token="token-example",
    )


def snapshot():
    return {
        "metadata": {"namespace": "example", "name": "pod-example", "uid": "pod-uid-example"},
        "spec": {"containers": [{"name": "runner", "image": "acme-runner@sha256:" + "a" * 64}]},
        "status": {
            "phase": "Running",
            "containerStatuses": [
                {
                    "name": "runner",
                    "imageID": "containerd://sha256:" + "b" * 64,
                    "containerID": CONTAINER_ID,
                    "restartCount": 0,
                    "ready": True,
                    "state": {"running": {"startedAt": "2026-01-01T00:00:00Z"}},
                }
            ],
        },
    }


_DEFAULT = object()


def read(pod, *, handle_value=_DEFAULT, pod_uid="pod-uid-example", container_id=CONTAINER_ID):
    return api().parse_kubernetes_runner_facts(
        pod,
        handle=handle() if handle_value is _DEFAULT else handle_value,
        pod_uid=pod_uid,
        container_id=container_id,
    )


def assert_refused(pod, **kwargs):
    with pytest.raises(api().SubstrateFactsUnavailable):
        read(pod, **kwargs)


class DictSubclass(dict):
    pass


class ListSubclass(list):
    pass


class StrSubclass(str):
    pass


@dataclasses.dataclass(frozen=True)
class DerivedHandle(SandboxHandle):
    pass


def derived_handle():
    base = handle()
    values = {field.name: getattr(base, field.name) for field in dataclasses.fields(base)}
    return DerivedHandle(**values)


def test_unavailable_error_is_a_runtime_error_with_the_redacted_message():
    error = api().SubstrateFactsUnavailable()
    assert isinstance(error, RuntimeError)
    assert str(error) == "protected substrate facts are unavailable"
    # The constructor takes no arguments; the message is fixed, never source data.
    assert error.args == ("protected substrate facts are unavailable",)


@pytest.mark.parametrize(
    "value",
    [
        None,
        [],
        (),
        "",
        "text",
        0,
        1.5,
        True,
        object(),
    ],
)
def test_object_refuses_anything_that_is_not_exactly_a_dict(value):
    with pytest.raises(api().SubstrateFactsUnavailable):
        api()._object(value)


def test_object_refuses_a_dict_subclass_and_returns_a_plain_dict_verbatim():
    with pytest.raises(api().SubstrateFactsUnavailable):
        api()._object(DictSubclass())
    value = {"a": 1}
    assert api()._object(value) is value


@pytest.mark.parametrize(
    "value",
    [
        None,
        b"bytes",
        0,
        1.0,
        True,
        ["x"],
        {"x": 1},
        StrSubclass("x"),
        object(),
    ],
)
def test_text_refuses_anything_that_is_not_exactly_a_string(value):
    with pytest.raises(api().SubstrateFactsUnavailable):
        api()._text(value)


@pytest.mark.parametrize("value", ["", " " * 1, "x" * 2049, "é" * 2049])
def test_text_refuses_empty_and_overlong_values(value):
    with pytest.raises(api().SubstrateFactsUnavailable):
        api()._text(value)


@pytest.mark.parametrize(
    "value",
    [
        " ",
        "\t",
        "\n",
        "\r",
        "\x00",
        "\x1f",
        "a b",
        "a\tb",
        "leading ",
        "trailing\n",
    ],
)
def test_text_refuses_any_character_at_or_below_the_space_boundary(value):
    with pytest.raises(api().SubstrateFactsUnavailable):
        api()._text(value)


@pytest.mark.parametrize("value", ["x", "!", "\x7f", "é", "a-b_c.d/e:f@sha256", "x" * 2048])
def test_text_accepts_printable_text_up_to_2048_characters_verbatim(value):
    assert api()._text(value) == value


@pytest.mark.parametrize("value", [None, (), {}, "runner", 0, ListSubclass()])
def test_runner_refuses_anything_that_is_not_exactly_a_list(value):
    with pytest.raises(api().SubstrateFactsUnavailable):
        api()._runner(value)


@pytest.mark.parametrize(
    "value",
    [
        [],
        [{"name": "sidecar"}],
        [{"name": "Runner"}],
        [{"name": "runner "}],
        [{"name": "runner2"}],
        [{}],
        [{"name": "runner"}, {"name": "runner"}],
    ],
)
def test_runner_requires_exactly_one_case_sensitive_named_runner(value):
    with pytest.raises(api().SubstrateFactsUnavailable):
        api()._runner(value)


@pytest.mark.parametrize(
    "value",
    [
        ["runner"],
        [None],
        [{"name": "sidecar"}, "runner"],
        [{"name": "runner"}, []],
    ],
)
def test_runner_refuses_non_dict_items_even_when_they_would_not_match(value):
    with pytest.raises(api().SubstrateFactsUnavailable):
        api()._runner(value)


def test_runner_returns_the_single_matching_dict_itself():
    runner = {"name": "runner", "image": "x"}
    assert api()._runner([{"name": "sidecar"}, runner]) is runner


@pytest.mark.parametrize("handle_value", [None, object(), "handle", {"namespace": "example"}])
def test_handle_must_be_exactly_a_sandbox_handle(handle_value):
    assert_refused(snapshot(), handle_value=handle_value)


def test_a_sandbox_handle_subclass_is_refused():
    assert type(derived_handle()) is not SandboxHandle
    assert_refused(snapshot(), handle_value=derived_handle())


@pytest.mark.parametrize(
    "kwargs",
    [
        {"pod_uid": ""},
        {"pod_uid": "pod uid"},
        {"pod_uid": None},
        {"container_id": ""},
        {"container_id": "container id"},
        {"container_id": 7},
    ],
)
def test_observed_identities_must_be_valid_text(kwargs):
    assert_refused(snapshot(), **kwargs)


@pytest.mark.parametrize("pod", [None, [], "pod", 0, DictSubclass()])
def test_pod_must_be_exactly_a_dict(pod):
    assert_refused(pod)


@pytest.mark.parametrize("metadata", [None, [], "metadata", 0])
def test_metadata_must_be_present_and_a_dict(metadata):
    pod = snapshot()
    pod["metadata"] = metadata
    assert_refused(pod)


def test_metadata_missing_entirely_is_refused():
    pod = snapshot()
    pod.pop("metadata")
    assert_refused(pod)


def test_a_metadata_dict_subclass_is_refused():
    pod = snapshot()
    pod["metadata"] = DictSubclass(pod["metadata"])
    assert_refused(pod)


@pytest.mark.parametrize(
    "stamp",
    [
        "2026-01-01T00:00:00Z",
        "",
        0,
        False,
        1,
    ],
)
def test_any_deletion_timestamp_value_refuses_the_snapshot(stamp):
    pod = snapshot()
    pod["metadata"]["deletionTimestamp"] = stamp
    assert_refused(pod)


def test_an_explicit_null_deletion_timestamp_is_accepted():
    pod = snapshot()
    pod["metadata"]["deletionTimestamp"] = None
    assert read(pod).pod_uid == "pod-uid-example"


def test_duplicate_runner_entries_are_refused_in_both_spec_and_status():
    pod = snapshot()
    pod["spec"]["containers"].append(copy.deepcopy(pod["spec"]["containers"][0]))
    assert_refused(pod)
    pod = snapshot()
    pod["status"]["containerStatuses"].append(copy.deepcopy(pod["status"]["containerStatuses"][0]))
    assert_refused(pod)


def test_dict_subclass_entries_are_refused_in_both_spec_and_status():
    pod = snapshot()
    pod["spec"]["containers"].append(DictSubclass({"name": "sidecar"}))
    assert_refused(pod)
    pod = snapshot()
    pod["status"]["containerStatuses"].append(DictSubclass({"name": "sidecar"}))
    assert_refused(pod)


@pytest.mark.parametrize("field", ["namespace", "name", "uid"])
@pytest.mark.parametrize("value", [None, "", "with space", 0, ["x"], StrSubclass("example")])
def test_each_metadata_identity_must_be_valid_text(field, value):
    pod = snapshot()
    pod["metadata"][field] = value
    assert_refused(pod)


@pytest.mark.parametrize("field", ["namespace", "name", "uid"])
def test_each_metadata_identity_is_compared_against_its_own_handle_field(field):
    pod = snapshot()
    pod["metadata"][field] = "mismatched"
    assert_refused(pod)


@pytest.mark.parametrize("spec", [None, [], "spec", 0])
def test_spec_must_be_present_and_a_dict(spec):
    pod = snapshot()
    pod["spec"] = spec
    assert_refused(pod)


def test_spec_missing_entirely_is_refused():
    pod = snapshot()
    pod.pop("spec")
    assert_refused(pod)


def test_containers_must_be_present_and_hold_a_single_runner():
    pod = snapshot()
    pod["spec"]["containers"] = []
    assert_refused(pod)
    pod = snapshot()
    pod["spec"].pop("containers")
    assert_refused(pod)
    pod = snapshot()
    pod["spec"]["containers"] = {"runner": {}}
    assert_refused(pod)
    pod = snapshot()
    pod["spec"]["containers"] = [{"name": "sidecar"}]
    assert_refused(pod)


@pytest.mark.parametrize("status", [None, [], "status", 0])
def test_status_must_be_present_and_a_dict(status):
    pod = snapshot()
    pod["status"] = status
    assert_refused(pod)


def test_status_missing_entirely_is_refused():
    pod = snapshot()
    pod.pop("status")
    assert_refused(pod)


def test_container_statuses_must_name_a_single_runner():
    pod = snapshot()
    pod["status"].pop("containerStatuses")
    assert_refused(pod)
    pod = snapshot()
    pod["status"]["containerStatuses"] = [{"name": "sidecar"}]
    assert_refused(pod)
    pod = snapshot()
    pod["status"]["containerStatuses"] = {"name": "runner"}
    assert_refused(pod)


def test_state_must_be_present_and_a_dict():
    pod = snapshot()
    status = pod["status"]["containerStatuses"][0]
    status.pop("state")
    assert_refused(pod)
    pod = snapshot()
    pod["status"]["containerStatuses"][0]["state"] = {"running"}
    assert_refused(pod)


@pytest.mark.parametrize(
    "state",
    [
        {},
        {"terminated": {"exitCode": 0}},
        {"waiting": {"reason": "x"}},
        {"running": {}, "waiting": {"reason": "x"}},
        {"running": {}},
    ],
)
def test_state_must_hold_only_running(state):
    pod = snapshot()
    pod["status"]["containerStatuses"][0]["state"] = state
    if state == {"running": {}}:
        assert read(pod).restart_count == 0
    else:
        assert_refused(pod)


@pytest.mark.parametrize("running_state", ["running", 0, [], ListSubclass()])
def test_the_running_state_value_must_be_a_dict(running_state):
    pod = snapshot()
    pod["status"]["containerStatuses"][0]["state"] = {"running": running_state}
    assert_refused(pod)


def test_the_running_state_dict_subclass_is_refused():
    pod = snapshot()
    pod["status"]["containerStatuses"][0]["state"] = DictSubclass({"running": {}})
    assert_refused(pod)
    pod = snapshot()
    pod["status"]["containerStatuses"][0]["state"] = {"running": DictSubclass()}
    assert_refused(pod)


@pytest.mark.parametrize("phase", [None, "", "running", "Pending", "Running ", "0", 0])
def test_phase_must_be_exactly_running(phase):
    pod = snapshot()
    pod["status"]["phase"] = phase
    assert_refused(pod)


def test_missing_phase_is_refused():
    pod = snapshot()
    pod["status"].pop("phase")
    assert_refused(pod)


@pytest.mark.parametrize("ready", [None, False, 0, 1, "true", "True", [], {}])
def test_ready_must_be_exactly_the_boolean_true(ready):
    pod = snapshot()
    pod["status"]["containerStatuses"][0]["ready"] = ready
    with pytest.raises(api().SubstrateFactsUnavailable):
        read(pod)


def test_missing_ready_is_refused():
    pod = snapshot()
    pod["status"]["containerStatuses"][0].pop("ready")
    assert_refused(pod)


@pytest.mark.parametrize("count", [None, 1, -1, 2, True, False, "0", 0.0])
def test_restart_count_must_be_the_integer_zero(count):
    pod = snapshot()
    pod["status"]["containerStatuses"][0]["restartCount"] = count
    with pytest.raises(api().SubstrateFactsUnavailable):
        read(pod)


def test_missing_restart_count_is_refused():
    pod = snapshot()
    pod["status"]["containerStatuses"][0].pop("restartCount")
    assert_refused(pod)


@pytest.mark.parametrize(
    "container_id",
    [
        None,
        "",
        " ",
        "containerd://" + "d" * 64,
        "contains space",
        7,
    ],
)
def test_running_container_id_must_be_valid_text_matching_the_observed_one(container_id):
    pod = snapshot()
    pod["status"]["containerStatuses"][0]["containerID"] = container_id
    assert_refused(pod)


def test_missing_running_container_id_is_refused():
    pod = snapshot()
    pod["status"]["containerStatuses"][0].pop("containerID")
    assert_refused(pod)


@pytest.mark.parametrize("image", [None, "", " ", "bad image", "x" * 2049, 0, ["x"]])
def test_declared_spec_image_must_be_valid_text(image):
    pod = snapshot()
    pod["spec"]["containers"][0]["image"] = image
    assert_refused(pod)


def test_missing_declared_spec_image_is_refused():
    pod = snapshot()
    pod["spec"]["containers"][0].pop("image")
    assert_refused(pod)


@pytest.mark.parametrize("image_id", [None, "", " ", "bad image", "x" * 2049, 0, {"id": "x"}])
def test_observed_image_id_must_be_valid_text(image_id):
    pod = snapshot()
    pod["status"]["containerStatuses"][0]["imageID"] = image_id
    assert_refused(pod)


@pytest.mark.parametrize("image", ["x" * 2048, "!"])
def test_boundary_valid_declared_image_is_accepted_verbatim(image):
    pod = snapshot()
    pod["spec"]["containers"][0]["image"] = image
    facts = read(pod)
    assert facts.declared_image == image


@pytest.mark.parametrize("image_id", ["x" * 2048, "!"])
def test_boundary_valid_observed_image_id_is_accepted_verbatim(image_id):
    pod = snapshot()
    pod["status"]["containerStatuses"][0]["imageID"] = image_id
    facts = read(pod)
    assert facts.image_id == image_id


def test_result_is_a_frozen_facts_record_with_a_redacted_repr():
    facts = read(snapshot())
    assert type(facts) is api().KubernetesRunnerFacts
    assert dataclasses.is_dataclass(facts)
    assert facts == api().KubernetesRunnerFacts(
        pod_uid="pod-uid-example",
        container_id=CONTAINER_ID,
        declared_image="acme-runner@sha256:" + "a" * 64,
        image_id="containerd://sha256:" + "b" * 64,
        restart_count=0,
    )
    with pytest.raises(dataclasses.FrozenInstanceError):
        facts.restart_count = 1
    rendered = repr(facts)
    # repr=False keeps observed identities and image digests out of logs.
    assert CONTAINER_ID not in rendered
    assert "a" * 64 not in rendered
    assert "b" * 64 not in rendered
    assert "pod-uid-example" not in rendered


def test_a_second_unrelated_spec_container_does_not_disturb_the_binding():
    pod = snapshot()
    pod["spec"]["containers"].insert(0, {"name": "sidecar", "image": "sidecar:1"})
    pod["status"]["containerStatuses"].insert(
        0,
        {
            "name": "sidecar",
            "imageID": "sidecar:1",
            "containerID": "containerd://" + "e" * 64,
            "restartCount": 3,
            "ready": False,
            "state": {"terminated": {"exitCode": 0}},
        },
    )
    facts = read(pod)
    assert facts.declared_image == "acme-runner@sha256:" + "a" * 64
    assert facts.image_id == "containerd://sha256:" + "b" * 64
    assert facts.restart_count == 0


def test_the_original_snapshot_is_not_mutated():
    pod = snapshot()
    untouched = copy.deepcopy(pod)
    read(pod)
    assert pod == untouched
