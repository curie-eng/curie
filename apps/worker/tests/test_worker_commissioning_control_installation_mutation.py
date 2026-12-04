"""Mutation-focused tests for ``curie_worker.commissioning_control_installation``.

These pin the parts of the control installation the behavioral suite leaves
unasserted: the fixed constants, the refusal contract, label grammar
boundaries, the readiness predicate field by field, the create UID bound, the
install deadlines and the exact call arguments. Everything is offline: the
owning cluster is a recording fake.
"""

from __future__ import annotations

import copy
import datetime
import types
from typing import Any

import pytest
from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec
from cryptography.hazmat.primitives.serialization import Encoding
from cryptography.x509.oid import NameOID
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

_NOW = datetime.datetime.now(datetime.UTC) - datetime.timedelta(days=1)


# ---------------------------------------------------------------------------
# Fixed constants and the refusal contract
# ---------------------------------------------------------------------------


def test_config_keys_are_exactly_the_files_the_guard_reads():
    assert ci.CONFIG_KEYS == (
        "ca.crt",
        "profile.json",
        "projection.json",
        "tls.crt",
        "tls.key",
    )


def test_refusal_message_is_fixed_and_carries_no_chain():
    refused = ci.ControlInstallationRefused()
    assert str(refused) == "Protected control installation refused"
    assert refused.args == ("Protected control installation refused",)
    assert refused.__cause__ is None
    assert isinstance(refused, RuntimeError)


def test_a_refusal_raised_inside_an_exception_detaches_the_cause():
    class Raising:
        def create(self, manifest: Any, **kwargs: Any) -> str:
            raise RuntimeError("cluster detail")

        def read(self, key: str) -> dict[str, Any] | None:
            return None

    installation = ci.ControlInstallation(Raising(), roster())
    with pytest.raises(ci.ControlInstallationRefused) as raised:
        installation._create(roster()[0])
    assert raised.value.__cause__ is None
    assert raised.value.__suppress_context__ is True
    assert isinstance(raised.value.__context__, RuntimeError)


# ---------------------------------------------------------------------------
# Small rendering helpers
# ---------------------------------------------------------------------------


def test_object_key_uses_the_namespace_or_empty_for_cluster_objects():
    namespaced = {
        "apiVersion": "v1",
        "kind": "Secret",
        "metadata": {"name": "s", "namespace": "ns"},
    }
    cluster_scoped = {"apiVersion": "v1", "kind": "Namespace", "metadata": {"name": "n"}}
    assert ci.object_key(namespaced) == "v1/Secret/ns/s"
    assert ci.object_key(cluster_scoped) == "v1/Namespace//n"


def test_config_secret_name_is_the_service_name_plus_config():
    assert ci.config_secret_name(PROFILE) == "acme-guard-config"


def test_material_repr_hides_the_key_pair():
    assert repr(MATERIAL) == "<ControlMaterial>"


# ---------------------------------------------------------------------------
# ControlMaterial.check branches
# ---------------------------------------------------------------------------


def test_material_check_refuses_anything_that_is_not_a_control_profile():
    for not_a_profile in (object(), {}, None, "profile"):
        with pytest.raises(ci.ControlInstallationRefused):
            MATERIAL.check(not_a_profile)  # type: ignore[arg-type]


def test_material_check_requires_the_certificate_bytes_to_round_trip():
    drifted = ci.ControlMaterial(
        MATERIAL.server_ca_pem,
        MATERIAL.certificate_pem + b"\n",
        MATERIAL.key_pem,
    )
    with pytest.raises(ci.ControlInstallationRefused):
        drifted.check(PROFILE)


def _name(value: str) -> x509.Name:
    return x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, value)])


def _leaf_signed_by_another_ca() -> ci.ControlMaterial:
    other_ca_key = ec.generate_private_key(ec.SECP256R1())
    leaf_key = ec.generate_private_key(ec.SECP256R1())
    certificate = (
        x509.CertificateBuilder()
        .subject_name(_name("leaf"))
        .issuer_name(_name("guard-ca"))
        .public_key(leaf_key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(_NOW)
        .not_valid_after(_NOW + datetime.timedelta(days=2))
        .add_extension(
            x509.SubjectAlternativeName([x509.DNSName("acme-guard.acme-control.svc")]),
            critical=False,
        )
        .sign(other_ca_key, hashes.SHA256())
    )
    return ci.ControlMaterial(
        MATERIAL.server_ca_pem,
        certificate.public_bytes(Encoding.PEM),
        leaf_key.private_bytes(
            Encoding.PEM,
            serialization.PrivateFormat.PKCS8,
            serialization.NoEncryption(),
        ),
    )


def test_material_check_requires_the_leaf_to_be_issued_by_the_pinned_ca():
    # The pinned CA is the profile's, but the serving certificate was signed by
    # a different CA with the same subject: only signature verification refuses.
    with pytest.raises(ci.ControlInstallationRefused):
        _leaf_signed_by_another_ca().check(PROFILE)


# ---------------------------------------------------------------------------
# render_control_installation argument and label grammar
# ---------------------------------------------------------------------------


def _render(*, labels: Any = OWNER, material: ci.ControlMaterial = MATERIAL):
    return ci.render_control_installation(
        PROFILE, projection=projection(), material=material, labels=labels
    )


def test_render_requires_a_real_projection_type():
    with pytest.raises(ci.ControlInstallationRefused):
        ci.render_control_installation(
            PROFILE, projection={"not": "a projection"}, material=MATERIAL, labels=OWNER
        )


def test_labels_must_be_a_mapping():
    for not_a_mapping in ([("a", "b")], "owner", ("a", "b")):
        with pytest.raises(ci.ControlInstallationRefused):
            _render(labels=not_a_mapping)


def test_a_read_only_mapping_is_accepted_as_labels():
    readonly = types.MappingProxyType(dict(OWNER))
    documents = _render(labels=readonly)
    assert documents[0]["metadata"]["labels"] == OWNER


def test_label_count_accepts_one_through_eight():
    eight = {f"owner-{index}": f"v{index}" for index in range(8)}
    documents = _render(labels=eight)
    for document in documents:
        assert document["metadata"]["labels"] == eight
    with pytest.raises(ci.ControlInstallationRefused):
        _render(labels={**eight, "owner-8": "v8"})


def test_label_values_observe_the_length_and_character_grammar():
    for good in ("", "v", "a_b.c-d", "v" * 63, "0"):
        documents = _render(labels={"owner": good})
        assert documents[0]["metadata"]["labels"] == {"owner": good}
    for bad in ("v" * 64, ".v", "-v", "v v", "é"):
        with pytest.raises(ci.ControlInstallationRefused):
            _render(labels={"owner": bad})


def test_label_keys_observe_the_prefix_name_and_length_grammar():
    prefixed = {"commissioning.curietech.ai/owner": "owner", "Owner_1": "x"}
    assert _render(labels=prefixed)[0]["metadata"]["labels"] == prefixed
    long_prefix = "a" * 253
    assert _render(labels={f"{long_prefix}/n": "v"})[0]["metadata"]["labels"] == {
        f"{long_prefix}/n": "v"
    }
    for bad in ({"a" * 254 + "/n": "v"}, {"-bad": "v"}, {"bad/": "v"}, {"a b": "v"}):
        with pytest.raises(ci.ControlInstallationRefused):
            _render(labels=bad)


def test_labels_are_copied_onto_every_document_not_shared():
    labels = dict(OWNER)
    documents = _render(labels=labels)
    assert len(documents) == 6
    for document in documents:
        assert document["metadata"]["labels"] == OWNER
    assert documents[0]["metadata"]["labels"] is not labels
    labels["commissioning.curietech.ai/owner"] = "changed"
    assert documents[0]["metadata"]["labels"] == OWNER


def test_a_duplicate_object_key_refuses_the_roster(monkeypatch: pytest.MonkeyPatch):
    real = ci.render_control_objects

    def duplicated(*args: Any, **kwargs: Any):
        workload, control, service, webhook = real(*args, **kwargs)
        return workload, copy.deepcopy(workload), service, webhook

    monkeypatch.setattr(ci, "render_control_objects", duplicated)
    with pytest.raises(ci.ControlInstallationRefused):
        _render()


def test_the_config_secret_is_a_v1_opaque_immutable_secret_beside_the_service():
    secret = roster()[2]
    assert secret["apiVersion"] == "v1"
    assert secret["kind"] == "Secret"
    assert secret["metadata"]["name"] == "acme-guard-config"
    assert secret["metadata"]["namespace"] == "acme-control"
    assert secret["type"] == "Opaque"
    assert secret["immutable"] is True
    assert tuple(secret["data"]) == ci.CONFIG_KEYS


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


def test_installed_control_digest_is_canonical_pairs():
    installed = ci.InstalledControl((("a/b", "u1"), ("c/d", "u2")))
    assert installed.digest_document() == b'[["a/b","u1"],["c/d","u2"]]'
    assert ci.InstalledControl(()).digest_document() == b"[]"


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


def test_guard_readiness_true_only_for_the_exact_ready_status():
    assert ci._guard_ready(_deployment(), "uid-1") is True


def test_guard_readiness_false_for_no_document_or_no_status():
    assert ci._guard_ready(None, "uid-1") is False
    missing = {"metadata": {"uid": "uid-1", "generation": 3}}
    assert ci._guard_ready(missing, "uid-1") is False
    assert ci._guard_ready(_deployment(status={}), "uid-1") is False
    assert ci._guard_ready(_deployment(status={"observedGeneration": 3}), "uid-1") is False


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("readyReplicas", 0),
        ("readyReplicas", 2),
        ("availableReplicas", 0),
        ("availableReplicas", 2),
        ("updatedReplicas", 0),
        ("updatedReplicas", 2),
        ("replicas", 0),
        ("replicas", 2),
        ("observedGeneration", 2),
        ("observedGeneration", None),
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


def test_guard_readiness_uses_generation_zero_without_substitution():
    assert ci._guard_ready(_deployment(generation=0), "uid-1") is True
    status = {
        "observedGeneration": 1,
        "readyReplicas": 1,
        "availableReplicas": 1,
        "updatedReplicas": 1,
        "replicas": 1,
    }
    assert ci._guard_ready(_deployment(generation=0, status=status), "uid-1") is False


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


@pytest.mark.parametrize(
    ("index", "field", "value"),
    [
        (0, "apiVersion", "apps/v1"),
        (2, "kind", "ConfigMap"),
        (3, "kind", "Endpoints"),
        (4, "kind", "Service"),
        (4, "apiVersion", "v1"),
        (5, "kind", "MutatingWebhookConfiguration"),
    ],
)
def test_installation_requires_the_exact_kind_sequence(index, field, value):
    documents = [copy.deepcopy(document) for document in roster()]
    documents[index][field] = value
    with pytest.raises(ci.ControlInstallationRefused):
        ci.ControlInstallation(Cluster(), tuple(documents))


# ---------------------------------------------------------------------------
# install: timeout bounds and deadline
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("ready_timeout", [0, -1, 901, 1e9, True, "5", None])
def test_install_refuses_a_ready_timeout_outside_the_open_zero_to_900(ready_timeout):
    cluster = Cluster()
    installation = ci.ControlInstallation(cluster, roster(), sleep=lambda _: None)
    with pytest.raises(ci.ControlInstallationRefused):
        installation.install(ready_timeout=ready_timeout)  # type: ignore[arg-type]
    assert cluster.created == []


@pytest.mark.parametrize("ready_timeout", [900, 0.5, 1])
def test_install_accepts_ready_timeouts_inside_the_bounds(ready_timeout):
    clock = Clock()
    cluster = Cluster(ready_after=0)
    installed = ci.ControlInstallation(cluster, roster(), clock=clock, sleep=clock.sleep).install(
        ready_timeout=ready_timeout
    )
    assert [key for key, _ in installed.uids] == [ci.object_key(d) for d in roster()]
    assert clock.now == 0.0


class _ScriptClock:
    """Returns the supplied clock values in order, holding the last."""

    def __init__(self, *values: float) -> None:
        self._values = list(values)
        self._index = 0
        self.slept: list[float] = []

    def __call__(self) -> float:
        value = self._values[min(self._index, len(self._values) - 1)]
        self._index += 1
        return value

    def sleep(self, seconds: float) -> None:
        self.slept.append(seconds)


def test_install_deadline_is_exclusive_and_checked_before_sleeping():
    clock = _ScriptClock(0.0, 30.0)
    cluster = Cluster(ready_after=10**9)
    installation = ci.ControlInstallation(cluster, roster(), clock=clock, sleep=clock.sleep)
    with pytest.raises(ci.ControlInstallationRefused):
        installation.install(ready_timeout=30)
    # Clock equal to the deadline is refused, and no sleep happens first.
    assert clock.slept == []
    assert len(cluster.created) == 5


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
# install: order, reads and the returned record
# ---------------------------------------------------------------------------


class _RecordingCluster(Cluster):
    def __init__(self, **kwargs: Any) -> None:
        super().__init__(**kwargs)
        self.read_keys: list[str] = []
        self.created_at_read: list[int] = []

    def read(self, key: str) -> dict[str, Any] | None:
        self.read_keys.append(key)
        self.created_at_read.append(len(self.created))
        return super().read(key)


def test_install_reads_only_the_deployment_after_creating_the_first_five():
    cluster = _RecordingCluster(ready_after=2)
    clock = Clock()
    installed = ci.ControlInstallation(cluster, roster(), clock=clock, sleep=clock.sleep).install()
    keys = [ci.object_key(document) for document in roster()]
    assert set(cluster.read_keys) == {keys[4]}
    assert len(cluster.read_keys) == 3
    assert cluster.created_at_read == [5, 5, 5]
    assert isinstance(installed, ci.InstalledControl)
    assert isinstance(installed.uids, tuple)
    assert installed.uids == tuple((key, cluster.objects[key]["metadata"]["uid"]) for key in keys)
    assert installed.uid(keys[5]) == cluster.objects[keys[5]]["metadata"]["uid"]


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


@pytest.mark.parametrize("uid", ["a" * 128, "a", "uid-0001"])
def test_create_accepts_a_non_empty_uid_up_to_128_characters(uid):
    cluster = _FixedUidCluster(uid)
    document = roster()[0]
    installation = ci.ControlInstallation(cluster, roster())
    assert installation._create(document) == uid
    manifest, kwargs = cluster.calls[0]
    assert manifest is document
    assert kwargs == {}


@pytest.mark.parametrize("uid", ["", "a" * 129, 5, None, b"bytes-uid"])
def test_create_refuses_an_empty_oversized_or_non_string_uid(uid):
    cluster = _FixedUidCluster(uid)
    installation = ci.ControlInstallation(cluster, roster())
    with pytest.raises(ci.ControlInstallationRefused):
        installation._create(roster()[0])


def test_install_creates_the_webhook_last_even_when_a_uid_is_blank():
    keys = [ci.object_key(document) for document in roster()]

    class BlankServiceUid(Cluster):
        def create(self, manifest: dict[str, Any], *, timeout: float = 60) -> str:
            uid = super().create(manifest)
            return "" if manifest["kind"] == "Service" else uid

    cluster = BlankServiceUid(ready_after=0)
    clock = Clock()
    installation = ci.ControlInstallation(cluster, roster(), clock=clock, sleep=clock.sleep)
    with pytest.raises(ci.ControlInstallationRefused):
        installation.install()
    assert cluster.created == keys[:4]
    assert keys[5] not in cluster.created
