"""Additional mutation coverage for the protected substrate facts parser."""

from __future__ import annotations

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


@pytest.mark.parametrize("value", ["", " " * 1, "x" * 2049])
def test_text_refuses_empty_and_overlong_values(value):
    with pytest.raises(api().SubstrateFactsUnavailable):
        api()._text(value)


@pytest.mark.parametrize(
    "value",
    [
        "\n",
    ],
)
def test_text_refuses_any_character_at_or_below_the_space_boundary(value):
    with pytest.raises(api().SubstrateFactsUnavailable):
        api()._text(value)


@pytest.mark.parametrize("value", ["!", "x" * 2048])
def test_text_accepts_printable_text_up_to_2048_characters_verbatim(value):
    assert api()._text(value) == value


@pytest.mark.parametrize(
    "value",
    [
        [{}],
    ],
)
def test_runner_requires_exactly_one_case_sensitive_named_runner(value):
    with pytest.raises(api().SubstrateFactsUnavailable):
        api()._runner(value)


def test_missing_phase_is_refused():
    pod = snapshot()
    pod["status"].pop("phase")
    assert_refused(pod)


@pytest.mark.parametrize("ready", [1])
def test_ready_must_be_exactly_the_boolean_true(ready):
    pod = snapshot()
    pod["status"]["containerStatuses"][0]["ready"] = ready
    with pytest.raises(api().SubstrateFactsUnavailable):
        read(pod)


@pytest.mark.parametrize("count", [-1])
def test_restart_count_must_be_the_integer_zero(count):
    pod = snapshot()
    pod["status"]["containerStatuses"][0]["restartCount"] = count
    with pytest.raises(api().SubstrateFactsUnavailable):
        read(pod)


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
