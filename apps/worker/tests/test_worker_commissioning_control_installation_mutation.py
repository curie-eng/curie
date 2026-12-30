"""Mutation tests for the control installation procedure."""

from __future__ import annotations

import copy
from typing import Any

import pytest
from curie_worker import commissioning_control_installation as ci

from .test_commissioning_control_installation import (
    MATERIAL,
    OWNER,
    PROFILE,
    Clock,
    Cluster,
    roster,
)
from .test_commissioning_control_profile import projection

# ---------------------------------------------------------------------------
# ControlMaterial.check branches
# ---------------------------------------------------------------------------


def test_material_check_requires_the_certificate_bytes_to_round_trip():
    drifted = ci.ControlMaterial(
        MATERIAL.server_ca_pem,
        MATERIAL.certificate_pem + b"\n",
        MATERIAL.key_pem,
    )
    with pytest.raises(ci.ControlInstallationRefused):
        drifted.check(PROFILE)


# ---------------------------------------------------------------------------
# render_control_installation argument and label grammar
# ---------------------------------------------------------------------------


def _render(*, labels: Any = OWNER, material: ci.ControlMaterial = MATERIAL):
    return ci.render_control_installation(
        PROFILE, projection=projection(), material=material, labels=labels
    )


def test_label_count_accepts_one_through_eight():
    eight = {f"owner-{index}": f"v{index}" for index in range(8)}
    documents = _render(labels=eight)
    for document in documents:
        assert document["metadata"]["labels"] == eight
    with pytest.raises(ci.ControlInstallationRefused):
        _render(labels={**eight, "owner-8": "v8"})


def test_a_duplicate_object_key_refuses_the_roster(monkeypatch: pytest.MonkeyPatch):
    real = ci.render_control_objects

    def duplicated(*args: Any, **kwargs: Any):
        workload, control, service, webhook = real(*args, **kwargs)
        return workload, copy.deepcopy(workload), service, webhook

    monkeypatch.setattr(ci, "render_control_objects", duplicated)
    with pytest.raises(ci.ControlInstallationRefused):
        _render()


# ---------------------------------------------------------------------------
# InstalledControl
# ---------------------------------------------------------------------------


def test_installed_control_uid_lookup_by_object_key():
    installed = ci.InstalledControl((("v1/Namespace//a", "uid-a"), ("v1/Secret/b/c", "uid-c")))
    assert installed.uid("v1/Namespace//a") == "uid-a"
    assert installed.uid("v1/Secret/b/c") == "uid-c"
    with pytest.raises(ci.ControlInstallationRefused):
        installed.uid("v1/Secret/b/missing")
    duplicated = ci.InstalledControl((("same", "one"), ("same", "two")))
    with pytest.raises(ci.ControlInstallationRefused):
        duplicated.uid("same")


# ---------------------------------------------------------------------------
# The readiness predicate
# ---------------------------------------------------------------------------


def _deployment(
    *,
    uid: str = "uid-1",
    generation: int = 3,
    status: dict[str, Any] | None = None,
) -> dict[str, Any]:
    if status is None:
        status = {
            "observedGeneration": generation,
            "readyReplicas": 1,
            "availableReplicas": 1,
            "updatedReplicas": 1,
            "replicas": 1,
        }
    return {"metadata": {"uid": uid, "generation": generation}, "status": status}


def test_guard_readiness_false_for_no_document_or_no_status():
    assert ci._guard_ready(None, "uid-1") is False
    missing = {"metadata": {"uid": "uid-1", "generation": 3}}
    assert ci._guard_ready(missing, "uid-1") is False
    assert ci._guard_ready(_deployment(status={}), "uid-1") is False
    assert ci._guard_ready(_deployment(status={"observedGeneration": 3}), "uid-1") is False


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("availableReplicas", 0),
        ("availableReplicas", 2),
        ("updatedReplicas", 0),
        ("updatedReplicas", 2),
        ("replicas", 0),
        ("replicas", 2),
    ],
)
def test_guard_readiness_requires_each_status_member_to_match(field, value):
    status = {
        "observedGeneration": 3,
        "readyReplicas": 1,
        "availableReplicas": 1,
        "updatedReplicas": 1,
        "replicas": 1,
    }
    status[field] = value
    assert ci._guard_ready(_deployment(status=status), "uid-1") is False


def test_guard_readiness_requires_the_bound_uid():
    with pytest.raises(ci.ControlInstallationRefused):
        ci._guard_ready(_deployment(uid="other"), "uid-1")
    without_uid = {"metadata": {"generation": 3}, "status": {}}
    with pytest.raises(ci.ControlInstallationRefused):
        ci._guard_ready(without_uid, "uid-1")


# ---------------------------------------------------------------------------
# ControlInstallation construction
# ---------------------------------------------------------------------------


def test_installation_requires_a_six_tuple_roster():
    documents = roster()
    with pytest.raises(ci.ControlInstallationRefused):
        ci.ControlInstallation(Cluster(), list(documents))  # type: ignore[arg-type]


# ---------------------------------------------------------------------------
# install: timeout bounds and deadline
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("ready_timeout", [0, -1, 901])
def test_install_refuses_a_ready_timeout_outside_the_open_zero_to_900(ready_timeout):
    cluster = Cluster()
    installation = ci.ControlInstallation(cluster, roster(), sleep=lambda _: None)
    with pytest.raises(ci.ControlInstallationRefused):
        installation.install(ready_timeout=ready_timeout)  # type: ignore[arg-type]
    assert cluster.created == []


@pytest.mark.parametrize("ready_timeout", [900, 0.5])
def test_install_accepts_ready_timeouts_inside_the_bounds(ready_timeout):
    clock = Clock()
    cluster = Cluster(ready_after=0)
    installed = ci.ControlInstallation(cluster, roster(), clock=clock, sleep=clock.sleep).install(
        ready_timeout=ready_timeout
    )
    assert [key for key, _ in installed.uids] == [ci.object_key(d) for d in roster()]
    assert clock.now == 0.0


def test_install_default_deadline_is_three_hundred_seconds():
    clock = Clock()
    cluster = Cluster(ready_after=10**9)
    installation = ci.ControlInstallation(cluster, roster(), clock=clock, sleep=clock.sleep)
    with pytest.raises(ci.ControlInstallationRefused):
        installation.install()
    assert clock.now == 300
    assert cluster.reads == 151
    assert not [key for key in cluster.created if "ValidatingWebhookConfiguration" in key]


# ---------------------------------------------------------------------------
# _create: UID bound and call arguments
# ---------------------------------------------------------------------------


class _FixedUidCluster:
    def __init__(self, uid: Any) -> None:
        self.uid = uid
        self.calls: list[tuple[Any, dict[str, Any]]] = []

    def create(self, manifest: Any, **kwargs: Any) -> Any:
        self.calls.append((manifest, kwargs))
        return self.uid

    def read(self, key: str) -> dict[str, Any] | None:
        return None


@pytest.mark.parametrize("uid", ["a" * 128, "a"])
def test_create_accepts_a_non_empty_uid_up_to_128_characters(uid):
    cluster = _FixedUidCluster(uid)
    document = roster()[0]
    installation = ci.ControlInstallation(cluster, roster())
    assert installation._create(document) == uid
    manifest, kwargs = cluster.calls[0]
    assert manifest is document
    assert kwargs == {}


@pytest.mark.parametrize("uid", ["", "a" * 129])
def test_create_refuses_an_empty_or_oversized_uid(uid):
    cluster = _FixedUidCluster(uid)
    installation = ci.ControlInstallation(cluster, roster())
    with pytest.raises(ci.ControlInstallationRefused):
        installation._create(roster()[0])
