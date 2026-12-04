"""Mutation-killing coverage for the closed control profile, ADR 0236.

The existing suite drives the closed-member refusals and the happy rendering.
This file pins what a mutation tool would otherwise change unnoticed: every
module constant, the exact key sets and regex families, both sides of each
numeric and length boundary, the controller and binder families, the fixed
error surface, the version parser, the CA digest, the rule table, and the exact
rendered cluster objects with their call arguments.
"""

from __future__ import annotations

import base64
import dataclasses
import datetime
import hashlib
import json
import re

import pytest
from cryptography import x509
from cryptography.hazmat.primitives import hashes
from cryptography.hazmat.primitives.asymmetric import ec
from cryptography.hazmat.primitives.serialization import Encoding
from cryptography.x509.oid import NameOID
from curie_worker import commissioning_control_profile as cp
from curie_worker.protected_kubernetes_projection import Projection, parse_projection
from curie_worker.protected_launch_records import LaunchRecordInvalid

from .protected_configuration_vectors import canonical
from .test_protected_kubernetes_projection import projection_value


def certificate(*, ca: bool = True, basic: bool = True) -> bytes:
    key = ec.generate_private_key(ec.SECP256R1())
    name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "guard-ca")])
    now = datetime.datetime(2026, 10, 1, tzinfo=datetime.UTC)
    builder = (
        x509.CertificateBuilder()
        .subject_name(name)
        .issuer_name(name)
        .public_key(key.public_key())
        .serial_number(1)
        .not_valid_before(now)
        .not_valid_after(now + datetime.timedelta(days=30))
    )
    if basic:
        builder = builder.add_extension(
            x509.BasicConstraints(ca=ca, path_length=None), critical=True
        )
    return builder.sign(key, hashes.SHA256()).public_bytes(Encoding.PEM)


CA = certificate()


def projection() -> Projection:
    return parse_projection(canonical(projection_value()))


def profile_value() -> dict:
    p = projection()
    return {
        "schema_version": 1,
        "record_type": "commissioning_control_profile",
        "projection_digest": p.digest,
        "authority_domain_id": p.as_dict()["authority_domain_id"],
        "kubernetes_minors": ["1.34", "1.35"],
        "workload_namespace": "acme-runtime",
        "control_namespace": "acme-control",
        "guard": {
            "name": "workloads.guard.example.com",
            "service_name": "acme-guard",
            "image": "registry.example.com/acme-guard@sha256:" + "c" * 64,
            "server_ca_sha256": cp.server_ca_digest(CA),
            "timeout_seconds": 5,
        },
        "principals": {
            "mediator": "acme-mediator",
            "provisioner": "acme-provisioner",
            "endpoint_controllers": [
                "system:serviceaccount:kube-system:endpoint-controller",
                "system:serviceaccount:kube-system:endpointslice-controller",
            ],
            "pod_binders": ["system:kube-scheduler"],
            "pod_status_controllers": [
                "system:serviceaccount:kube-system:node-controller",
                "system:serviceaccount:kube-system:pod-garbage-collector",
            ],
        },
        "slot_policy": "launch-id-names-v1",
    }


def profile(value: dict | None = None) -> cp.ControlProfile:
    return cp.parse_control_profile(canonical(profile_value() if value is None else value))


def refuses(value: dict) -> None:
    with pytest.raises(cp.ControlProfileInvalid):
        profile(value)


def matches(pattern: str, value: str) -> bool:
    return re.fullmatch(pattern, value, re.ASCII) is not None


def test_module_constants_are_exact():
    assert cp.SUPPORTED_KUBERNETES_MINORS == ("1.34", "1.35")
    assert cp.SLOT_POLICY == "launch-id-names-v1"
    assert cp.RECORD_TYPE == "commissioning_control_profile"
    assert cp.GUARD_PATH == "/validate"
    assert cp.GUARD_PORT == 443
    assert cp.GUARD_TARGET_PORT == 9443
    assert cp.NAMESPACE_NAME_LABEL == "kubernetes.io/metadata.name"
    assert cp.GUARD_SERVER_LABEL == "curietech.ai/protected-guard"
    assert cp._MAX_BYTES == 16384
    assert cp._RESERVED_USERS == (
        "system:anonymous",
        "system:apiserver",
        "system:kube-scheduler",
    )
    assert cp._CHANGE == ["CREATE", "UPDATE", "DELETE"]


def test_closed_member_sets_are_exact():
    assert cp._TOP == {
        "schema_version",
        "record_type",
        "projection_digest",
        "authority_domain_id",
        "kubernetes_minors",
        "workload_namespace",
        "control_namespace",
        "guard",
        "principals",
        "slot_policy",
    }
    assert cp._GUARD == {"name", "service_name", "image", "server_ca_sha256", "timeout_seconds"}
    assert cp._PRINCIPALS == {
        "mediator",
        "provisioner",
        "endpoint_controllers",
        "pod_binders",
        "pod_status_controllers",
    }


def test_label_family_bounds():
    assert matches(cp._LABEL, "a")
    assert matches(cp._LABEL, "0")
    assert matches(cp._LABEL, "a" * 63)
    assert matches(cp._LABEL, "a-b")
    assert not matches(cp._LABEL, "a" * 64)
    assert not matches(cp._LABEL, "-a")
    assert not matches(cp._LABEL, "a-")
    assert not matches(cp._LABEL, "A")
    assert not matches(cp._LABEL, "a.b")


def test_webhook_family_needs_three_labels_and_253_bytes():
    assert matches(cp._WEBHOOK, "a.b.c")
    assert matches(cp._WEBHOOK, "workloads.guard.example.com")
    assert matches(cp._WEBHOOK, "a" * 63 + "." + "b" * 63 + "." + "c" * 63 + "." + "d" * 61)
    assert not matches(cp._WEBHOOK, "a.b")
    assert not matches(cp._WEBHOOK, "a" * 63 + "." + "b" * 63 + "." + "c" * 63 + "." + "d" * 62)
    assert not matches(cp._WEBHOOK, "a.b.c.")
    assert not matches(cp._WEBHOOK, "a.b.-c")
    assert not matches(cp._WEBHOOK, "A.b.c")


def test_image_family_bounds():
    digest = "c" * 64
    assert matches(cp._IMAGE, "a@sha256:" + digest)
    assert matches(cp._IMAGE, "a" * 1951 + "@sha256:" + digest)
    assert matches(cp._IMAGE, "registry.example.com/a:tag@sha256:" + digest)
    assert not matches(cp._IMAGE, "a" * 1952 + "@sha256:" + digest)
    assert not matches(cp._IMAGE, "a@sha256:" + "c" * 63)
    assert not matches(cp._IMAGE, "a@sha256:" + "c" * 65)
    assert not matches(cp._IMAGE, "a@sha256:" + "C" * 64)
    assert not matches(cp._IMAGE, "a@sha512:" + digest)
    assert not matches(cp._IMAGE, "A@sha256:" + digest)
    assert not matches(cp._IMAGE, ".a@sha256:" + digest)


def test_username_family_bounds():
    assert matches(cp._USERNAME, "a")
    assert matches(cp._USERNAME, "acme-mediator")
    assert matches(cp._USERNAME, "a.b:c/d@e-f_g")
    assert matches(cp._USERNAME, "a" * 256)
    assert not matches(cp._USERNAME, "a" * 257)
    assert not matches(cp._USERNAME, ".a")
    assert not matches(cp._USERNAME, "-a")
    assert not matches(cp._USERNAME, "")
    # The family is a charset bound only; the reserved-prefix rule is separate.
    assert matches(cp._USERNAME, "system:node:worker")


def test_controller_and_binder_families():
    sa = "system:serviceaccount:kube-system:"
    assert matches(cp._CONTROLLER, sa + "endpoint-controller")
    assert matches(cp._CONTROLLER, sa + "a")
    assert matches(cp._CONTROLLER, sa + "a" * 63)
    assert matches(cp._CONTROLLER, "system:kube-controller-manager")
    assert not matches(cp._CONTROLLER, sa + "a" * 64)
    assert not matches(cp._CONTROLLER, sa + "a-")
    assert not matches(cp._CONTROLLER, "system:serviceaccount:default:a")
    assert not matches(cp._CONTROLLER, "system:kube-scheduler")

    assert matches(cp._BINDER, sa + "a")
    assert matches(cp._BINDER, "system:kube-scheduler")
    assert not matches(cp._BINDER, "system:kube-controller-manager")
    assert not matches(cp._BINDER, "system:serviceaccount:default:a")


def test_validate_accepts_the_boundary_values():
    value = profile_value()
    value["workload_namespace"] = "a" * 63
    value["control_namespace"] = "b" * 63
    value["guard"]["service_name"] = "s" * 63
    value["guard"]["timeout_seconds"] = 1
    value["kubernetes_minors"] = ["1.34"]
    assert cp._validate(value) is None

    value = profile_value()
    value["guard"]["timeout_seconds"] = 10
    value["kubernetes_minors"] = ["1.35"]
    value["principals"]["pod_binders"] = [
        "system:serviceaccount:kube-system:a",
        "system:serviceaccount:kube-system:b",
        "system:serviceaccount:kube-system:c",
        "system:serviceaccount:kube-system:d",
    ]
    assert cp._validate(value) is None


@pytest.mark.parametrize(
    "mutate",
    [
        lambda v: v.__setitem__("workload_namespace", "a" * 64),
        lambda v: v.__setitem__("control_namespace", "a" * 64),
        lambda v: v["guard"].__setitem__("service_name", "s" * 64),
        lambda v: v["guard"].__setitem__("timeout_seconds", 0),
        lambda v: v["guard"].__setitem__("timeout_seconds", 11),
        lambda v: v["guard"].__setitem__("timeout_seconds", 5.0),
        lambda v: v["guard"].__setitem__("timeout_seconds", True),
        lambda v: v["guard"].__setitem__("timeout_seconds", "5"),
        lambda v: v["guard"].__setitem__("name", "guard.example"),
        lambda v: v["guard"].__setitem__("name", "Guard.example.com"),
        lambda v: v["guard"].__setitem__("service_name", "acme.guard"),
        lambda v: v["guard"].__setitem__("image", "a@sha256:" + "c" * 63),
        lambda v: v["guard"].__setitem__("image", "a@sha512:" + "c" * 64),
        lambda v: v["guard"].__setitem__("image", "A@sha256:" + "c" * 64),
        lambda v: v["guard"].__setitem__("server_ca_sha256", "C" * 64),
        lambda v: v["principals"].__setitem__("pod_binders", []),
        lambda v: v["principals"].__setitem__("endpoint_controllers", []),
        lambda v: v["principals"].__setitem__(
            "pod_binders", [f"system:serviceaccount:kube-system:c{i}" for i in range(5)]
        ),
        lambda v: v["principals"].__setitem__(
            "endpoint_controllers", [f"system:serviceaccount:kube-system:c{i}" for i in range(5)]
        ),
        lambda v: v["principals"].__setitem__(
            "pod_status_controllers", [f"system:serviceaccount:kube-system:c{i}" for i in range(5)]
        ),
        lambda v: v["principals"].__setitem__(
            "pod_status_controllers",
            [
                "system:serviceaccount:kube-system:b",
                "system:serviceaccount:kube-system:a",
            ],
        ),
        lambda v: v["principals"].__setitem__(
            "pod_status_controllers",
            ["system:serviceaccount:kube-system:a", "system:serviceaccount:kube-system:a"],
        ),
        lambda v: v["principals"].__setitem__("pod_binders", ["system:kube-controller-manager"]),
        lambda v: v["principals"].__setitem__("endpoint_controllers", ["system:kube-scheduler"]),
        lambda v: v["principals"].__setitem__(
            "endpoint_controllers", ["system:serviceaccount:acme-runtime:x"]
        ),
        lambda v: v["principals"].__setitem__(
            "pod_status_controllers", ["system:serviceaccount:kube-system:a-"]
        ),
        lambda v: v.__setitem__("kubernetes_minors", ["1.35", "1.34"]),
        lambda v: v.__setitem__("kubernetes_minors", ["1.34", "1.34"]),
        lambda v: v.__setitem__("kubernetes_minors", ["1.33"]),
        lambda v: v.__setitem__("kubernetes_minors", []),
        lambda v: v.__setitem__("kubernetes_minors", [1.34]),
    ],
)
def test_validate_refuses_each_boundary_violation(mutate):
    value = profile_value()
    mutate(value)
    refuses(value)


def test_minors_ordering_and_subset_choice():
    for accepted in (["1.34"], ["1.35"], ["1.34", "1.35"]):
        value = profile_value()
        value["kubernetes_minors"] = accepted
        assert profile(value).as_dict()["kubernetes_minors"] == accepted
    for refused in (["1.35", "1.34"], ["1.34", "1.34"], ["1.36"], [], "1.34", ["1.34", 1.35]):
        value = profile_value()
        value["kubernetes_minors"] = refused
        refuses(value)


def test_nested_members_must_be_plain_dicts_with_exact_keys():
    for mutate in (
        lambda v: v.__setitem__("guard", "guard"),
        lambda v: v.__setitem__("guard", list(v["guard"].items())),
        lambda v: v["guard"].pop("timeout_seconds"),
        lambda v: v["guard"].__setitem__("extra", 1),
        lambda v: v.__setitem__("principals", []),
        lambda v: v["principals"].pop("pod_binders"),
        lambda v: v["principals"].__setitem__("observer", "acme-observer"),
    ):
        value = profile_value()
        mutate(value)
        refuses(value)


def test_mediator_and_provisioner_rules():
    for role in ("mediator", "provisioner"):
        for reserved in ("system:anonymous", "system:apiserver", "system:kube-scheduler"):
            value = profile_value()
            value["principals"][role] = reserved
            refuses(value)
        value = profile_value()
        value["principals"][role] = "system:node:worker-1"
        refuses(value)
        value = profile_value()
        value["principals"][role] = ""
        refuses(value)

    # Only the exact "system:node:" prefix is reserved, not "system:node".
    value = profile_value()
    value["principals"]["mediator"] = "system:node"
    assert profile(value).as_dict()["principals"]["mediator"] == "system:node"

    value = profile_value()
    value["principals"]["mediator"] = "a" * 256
    assert profile(value).as_dict()["principals"]["mediator"] == "a" * 256

    value = profile_value()
    value["principals"]["mediator"] = "a" * 257
    refuses(value)

    value = profile_value()
    value["principals"]["mediator"] = "acme-provisioner"
    refuses(value)


def test_mediator_and_provisioner_must_be_outside_the_system_set():
    for role in ("mediator", "provisioner"):
        value = profile_value()
        value["principals"][role] = "system:serviceaccount:kube-system:endpoint-controller"
        refuses(value)
        value = profile_value()
        value["principals"][role] = "system:kube-scheduler"
        refuses(value)
        value = profile_value()
        value["principals"][role] = "system:serviceaccount:kube-system:node-controller"
        refuses(value)


def test_endpoint_status_families_accept_each_member():
    for family, users in (
        ("endpoint_controllers", ["system:kube-controller-manager"]),
        ("pod_status_controllers", ["system:kube-controller-manager"]),
        ("pod_binders", ["system:kube-scheduler"]),
        ("pod_binders", ["system:serviceaccount:kube-system:a"]),
        ("pod_status_controllers", []),
    ):
        value = profile_value()
        value["principals"][family] = users
        assert profile(value).as_dict()["principals"][family] == users


def test_profile_object_shape():
    parsed = profile()
    assert type(parsed) is cp.ControlProfile
    assert repr(parsed) == "<ControlProfile>"
    assert parsed.canonical_bytes == canonical(profile_value())
    assert parsed.digest == hashlib.sha256(canonical(profile_value())).hexdigest()
    assert parsed.as_dict() == profile_value()
    assert parsed.guard_name == "workloads.guard.example.com"
    assert parsed == profile()
    assert hash(parsed) == hash(profile())
    assert cp.ControlProfile.__dataclass_params__.frozen is True
    assert cp.ControlProfile.__slots__ == ("_canonical_bytes",)
    assert not hasattr(parsed, "__dict__")

    fresh = parsed.as_dict()
    fresh["guard"]["name"] = "changed.guard.example.com"
    fresh["principals"]["pod_binders"].clear()
    assert parsed.as_dict() == profile_value()


def test_profile_is_frozen():
    parsed = profile()
    with pytest.raises(dataclasses.FrozenInstanceError):
        parsed._canonical_bytes = b"{}"
    with pytest.raises(dataclasses.FrozenInstanceError):
        parsed.canonical_bytes = b"{}"


def test_profile_refuses_noncanonical_and_bad_bytes():
    value = profile_value()
    raw = canonical(value)
    reordered = json.dumps(
        dict(reversed(list(value.items()))), separators=(",", ":"), ensure_ascii=True
    ).encode()
    for bad in (
        raw + b" ",
        reordered,
        json.dumps(value, indent=1).encode(),
        raw + b" " * 16384,
        b"",
        b"[]",
        raw.decode(),
        bytearray(raw),
    ):
        with pytest.raises(cp.ControlProfileInvalid):
            cp.parse_control_profile(bad)

    duplicated = raw.replace(b'"slot_policy"', b'"schema_version":1,"slot_policy"')
    with pytest.raises(cp.ControlProfileInvalid):
        cp.parse_control_profile(duplicated)


def test_profile_refusal_surface_is_fixed():
    with pytest.raises(cp.ControlProfileInvalid) as raised:
        profile({**profile_value(), "extra": 1})
    assert type(raised.value) is cp.ControlProfileInvalid
    assert isinstance(raised.value, ValueError)
    assert str(raised.value) == "Invalid protected control profile"
    assert raised.value.__cause__ is None
    assert raised.value.__context__ is None


def test_parse_round_trips_and_checks_type():
    parsed = profile()
    assert cp.parse_control_profile(parsed.canonical_bytes) == parsed
    for bad in (None, "text", b"", 1, True):
        with pytest.raises(cp.ControlProfileInvalid):
            cp.parse_control_profile(bad)


def test_binding_accepts_a_matching_pair_and_returns_none():
    parsed, p = profile(), projection()
    assert (
        cp.validate_control_profile_binding(
            parsed, admission_policy_sha256=parsed.digest, projection=p
        )
        is None
    )


@pytest.mark.parametrize(
    "mutate",
    [
        lambda v: v.__setitem__("projection_digest", "a" * 64),
        lambda v: v.__setitem__("authority_domain_id", "99999999-9999-4999-8999-999999999999"),
        lambda v: v.__setitem__("workload_namespace", "other-runtime"),
        lambda v: v["principals"].__setitem__(
            "mediator", "system:serviceaccount:acme-runtime:acme-runner"
        ),
        lambda v: v["principals"].__setitem__(
            "provisioner", "system:serviceaccount:acme-runtime:acme-runner"
        ),
    ],
)
def test_binding_refuses_each_mismatch(mutate):
    value = profile_value()
    mutate(value)
    parsed = profile(value)
    with pytest.raises(cp.ControlProfileInvalid):
        cp.validate_control_profile_binding(
            parsed, admission_policy_sha256=parsed.digest, projection=projection()
        )


@pytest.mark.parametrize("sha", ["0" * 63, "A" * 64, "0" * 65, "", b"0" * 64, None, 1])
def test_binding_refuses_a_bad_g_member(sha):
    parsed = profile()
    with pytest.raises(cp.ControlProfileInvalid):
        cp.validate_control_profile_binding(
            parsed, admission_policy_sha256=sha, projection=projection()
        )


def test_binding_refuses_wrong_argument_types():
    parsed, p = profile(), projection()

    class ProfileSubclass(cp.ControlProfile):
        pass

    class ProjectionSubclass(Projection):
        pass

    subclass_profile = ProfileSubclass(parsed.canonical_bytes)
    subclass_projection = ProjectionSubclass(p.canonical_bytes)
    with pytest.raises(cp.ControlProfileInvalid):
        cp.validate_control_profile_binding(
            subclass_profile, admission_policy_sha256=subclass_profile.digest, projection=p
        )
    with pytest.raises(cp.ControlProfileInvalid):
        cp.validate_control_profile_binding(
            parsed, admission_policy_sha256=parsed.digest, projection=subclass_projection
        )
    with pytest.raises(cp.ControlProfileInvalid):
        cp.validate_control_profile_binding(
            parsed, admission_policy_sha256=parsed.digest, projection=object()
        )
    # ``admission_policy_sha256`` is keyword-only; the wrapper turns the
    # resulting TypeError into the same fixed refusal.
    with pytest.raises(cp.ControlProfileInvalid):
        cp.validate_control_profile_binding(parsed, parsed.digest, p)


def test_binding_refusal_surface_is_fixed():
    parsed = profile()
    with pytest.raises(cp.ControlProfileInvalid) as raised:
        cp.validate_control_profile_binding(
            parsed, admission_policy_sha256="0" * 64, projection=projection()
        )
    assert str(raised.value) == "Invalid protected control profile"
    assert raised.value.__cause__ is None
    assert raised.value.__context__ is None


@pytest.mark.parametrize(
    ("git", "minor", "accepted"),
    [
        ("v1.34.4", "34", True),
        ("v1.35.1", "35", True),
        ("v1.34.0", "34", True),
        ("v1.34.1000", "34", True),
        ("v1.35.1-eks-abcdef", "35+", True),
        ("v1.34.4+abc", "34+", True),
        ("v1.34.4", "34++", True),
        ("v1.34.4-" + "a" * 128, "34", True),
        ("v1.34.4-" + "a" * 129, "34", False),
        ("v1.34.4-", "34", False),
        ("v1.34.4 ", "34", False),
        ("v1.34.4x", "34", False),
        ("xv1.34.4", "34", False),
        ("1.34.4", "34", False),
        ("v1.34.4", "34", True),
        ("v1.33.9", "33", False),
        ("v1.36.0", "36", False),
        ("v1.35.1", "34", False),
        ("v1.34.4", "+34", False),
        ("v1.034.4", "34", False),
        ("v1.34.0000", "34", False),
        ("v1.34.10000", "34", False),
        ("v1.12345.0", "12345", False),
        ("v1.1.0", "1", False),
        ("v1.34.4\u0001", "34", False),
        ("v1.34.4é", "34", False),
    ],
)
def test_server_version_regex_boundaries(git, minor, accepted):
    version = {"major": "1", "minor": minor, "gitVersion": git}
    if accepted:
        assert cp.require_supported_version(profile(), version) is None
    else:
        with pytest.raises(cp.ControlProfileInvalid):
            cp.require_supported_version(profile(), version)


def test_server_version_refuses_non_string_members_and_major():
    parsed = profile()
    for version in (
        None,
        [],
        "1.34.4",
        {"major": "1", "minor": "34"},
        {"major": "1", "gitVersion": "v1.34.4"},
        {"minor": "34", "gitVersion": "v1.34.4"},
        {"major": 1, "minor": "34", "gitVersion": "v1.34.4"},
        {"major": "1", "minor": 34, "gitVersion": "v1.34.4"},
        {"major": "1", "minor": "34", "gitVersion": None},
        {"major": "2", "minor": "34", "gitVersion": "v1.34.4"},
    ):
        with pytest.raises(cp.ControlProfileInvalid):
            cp.require_supported_version(parsed, version)

    # Unknown members of an otherwise well-formed version reply are ignored.
    assert (
        cp.require_supported_version(
            parsed, {"major": "1", "minor": "34", "gitVersion": "v1.34.4", "extra": 1}
        )
        is None
    )


def test_server_version_refuses_subclasses_of_dict_and_str():
    class DictSubclass(dict):
        pass

    class StrSubclass(str):
        pass

    parsed = profile()
    with pytest.raises(cp.ControlProfileInvalid):
        cp.require_supported_version(
            parsed, DictSubclass(major="1", minor="34", gitVersion="v1.34.4")
        )
    with pytest.raises(cp.ControlProfileInvalid):
        cp.require_supported_version(
            parsed, {"major": StrSubclass("1"), "minor": "34", "gitVersion": "v1.34.4"}
        )
    with pytest.raises(cp.ControlProfileInvalid):
        cp.require_supported_version(
            parsed, {"major": "1", "minor": "34", "gitVersion": StrSubclass("v1.34.4")}
        )


def test_server_version_checks_the_profile_minor_set():
    value = profile_value()
    value["kubernetes_minors"] = ["1.35"]
    narrowed = profile(value)
    cp.require_supported_version(narrowed, {"major": "1", "minor": "35", "gitVersion": "v1.35.1"})
    with pytest.raises(cp.ControlProfileInvalid):
        cp.require_supported_version(
            narrowed, {"major": "1", "minor": "34", "gitVersion": "v1.34.4"}
        )


def test_server_version_refuses_a_bad_profile_object():
    for bad in (None, object(), profile().canonical_bytes):
        with pytest.raises(cp.ControlProfileInvalid):
            cp.require_supported_version(
                bad, {"major": "1", "minor": "34", "gitVersion": "v1.34.4"}
            )


def test_string_helper():
    assert cp._string("value") == "value"
    for bad in (None, 1, True, b"value", 1.0):
        with pytest.raises(cp.ControlProfileInvalid):
            cp._string(bad)


def test_ca_digest_is_the_der_sha256():
    parsed = profile()
    digest = cp.server_ca_digest(CA)
    cert = x509.load_pem_x509_certificate(CA)
    assert digest == hashlib.sha256(cert.public_bytes(Encoding.DER)).hexdigest()
    assert digest == parsed.as_dict()["guard"]["server_ca_sha256"]
    assert len(digest) == 64
    assert digest == digest.lower()


@pytest.mark.parametrize(
    "pem",
    [
        b"",
        b"not a pem",
        b"# leading comment\n" + CA,
        CA + b"\n",
        CA.replace(b"\n", b"\r\n"),
        CA + b"x" * (16385 - len(CA)),
        CA.decode(),
        bytearray(CA),
    ],
)
def test_ca_digest_refuses_noncanonical_input(pem):
    with pytest.raises(cp.ControlProfileInvalid) as raised:
        cp.server_ca_digest(pem)
    assert str(raised.value) == "Invalid protected control profile"
    assert raised.value.__cause__ is None


def test_ca_digest_refuses_a_certificate_that_is_not_a_ca():
    for pem in (certificate(ca=False), certificate(basic=False)):
        with pytest.raises(cp.ControlProfileInvalid):
            cp.server_ca_digest(pem)
    # A different CA is a valid digest, not a refusal; equality is the caller's.
    assert cp.server_ca_digest(certificate()) != cp.server_ca_digest(CA)


def test_ca_digest_refuses_padding_at_the_maximum_length_boundary():
    # Exactly at the cap the length check passes, so the PEM equality check
    # is what refuses the trailing bytes.
    padded = CA + b"x" * (16384 - len(CA))
    assert len(padded) == 16384
    with pytest.raises(cp.ControlProfileInvalid):
        cp.server_ca_digest(padded)


def test_rule_helper_shape_and_defaults():
    assert cp._rule("g", ["r"], ["CREATE"]) == {
        "apiGroups": ["g"],
        "apiVersions": ["v1"],
        "operations": ["CREATE"],
        "resources": ["r"],
        "scope": "Namespaced",
    }
    assert cp._rule("g", ["r"], ["CREATE"], scope="Cluster", versions="*") == {
        "apiGroups": ["g"],
        "apiVersions": ["*"],
        "operations": ["CREATE"],
        "resources": ["r"],
        "scope": "Cluster",
    }
    assert cp._rule("g", ["r"], ["CREATE"]) is not cp._rule("g", ["r"], ["CREATE"])


def test_rules_table_is_exact():
    expected = [
        {
            "apiGroups": [""],
            "apiVersions": ["v1"],
            "operations": ["CREATE", "UPDATE"],
            "resources": ["pods"],
            "scope": "Namespaced",
        },
        {
            "apiGroups": [""],
            "apiVersions": ["v1"],
            "operations": ["UPDATE"],
            "resources": ["pods/ephemeralcontainers", "pods/resize"],
            "scope": "Namespaced",
        },
        {
            "apiGroups": [""],
            "apiVersions": ["v1"],
            "operations": ["CONNECT"],
            "resources": ["pods/exec", "pods/attach", "pods/portforward"],
            "scope": "Namespaced",
        },
        {
            "apiGroups": [""],
            "apiVersions": ["v1"],
            "operations": ["CREATE", "UPDATE"],
            "resources": ["secrets", "services"],
            "scope": "Namespaced",
        },
        {
            "apiGroups": [""],
            "apiVersions": ["v1"],
            "operations": ["CREATE", "UPDATE", "DELETE"],
            "resources": ["serviceaccounts"],
            "scope": "Namespaced",
        },
        {
            "apiGroups": [""],
            "apiVersions": ["v1"],
            "operations": ["CREATE"],
            "resources": ["serviceaccounts/token"],
            "scope": "Namespaced",
        },
        {
            "apiGroups": ["networking.k8s.io"],
            "apiVersions": ["v1"],
            "operations": ["CREATE", "UPDATE", "DELETE"],
            "resources": ["networkpolicies"],
            "scope": "Namespaced",
        },
        {
            "apiGroups": ["rbac.authorization.k8s.io"],
            "apiVersions": ["v1"],
            "operations": ["CREATE", "UPDATE", "DELETE"],
            "resources": ["roles", "rolebindings"],
            "scope": "Namespaced",
        },
        {
            "apiGroups": [""],
            "apiVersions": ["v1"],
            "operations": ["UPDATE"],
            "resources": ["namespaces"],
            "scope": "Cluster",
        },
        {
            "apiGroups": [""],
            "apiVersions": ["v1"],
            "operations": ["CREATE", "UPDATE"],
            "resources": ["endpoints"],
            "scope": "Namespaced",
        },
        {
            "apiGroups": ["discovery.k8s.io"],
            "apiVersions": ["v1"],
            "operations": ["CREATE", "UPDATE"],
            "resources": ["endpointslices"],
            "scope": "Namespaced",
        },
        {
            "apiGroups": [""],
            "apiVersions": ["v1"],
            "operations": ["UPDATE"],
            "resources": ["pods/status"],
            "scope": "Namespaced",
        },
        {
            "apiGroups": [""],
            "apiVersions": ["v1"],
            "operations": ["CREATE"],
            "resources": ["pods/binding", "bindings"],
            "scope": "Namespaced",
        },
        {
            "apiGroups": ["cilium.io"],
            "apiVersions": ["*"],
            "operations": ["CREATE", "UPDATE", "DELETE"],
            "resources": ["ciliumnetworkpolicies"],
            "scope": "Namespaced",
        },
        {
            "apiGroups": ["crd.projectcalico.org"],
            "apiVersions": ["*"],
            "operations": ["CREATE", "UPDATE", "DELETE"],
            "resources": ["networkpolicies"],
            "scope": "Namespaced",
        },
        {
            "apiGroups": ["projectcalico.org"],
            "apiVersions": ["*"],
            "operations": ["CREATE", "UPDATE", "DELETE"],
            "resources": ["networkpolicies"],
            "scope": "Namespaced",
        },
        {
            "apiGroups": ["vpcresources.k8s.aws"],
            "apiVersions": ["*"],
            "operations": ["CREATE", "UPDATE", "DELETE"],
            "resources": ["securitygrouppolicies"],
            "scope": "Namespaced",
        },
    ]
    assert isinstance(cp._RULES, tuple)
    assert list(cp._RULES) == expected
    assert len(cp._RULES) == 17


def test_render_namespaces_and_service_are_exact():
    parsed, p = profile(), projection()
    objects = cp.render_control_objects(parsed, projection=p, server_ca_pem=CA)
    assert type(objects) is tuple
    assert len(objects) == 4
    assert objects[0] == {
        "apiVersion": "v1",
        "kind": "Namespace",
        "metadata": {"name": "acme-runtime"},
    }
    assert objects[1] == {
        "apiVersion": "v1",
        "kind": "Namespace",
        "metadata": {"name": "acme-control"},
    }
    assert objects[2] == {
        "apiVersion": "v1",
        "kind": "Service",
        "metadata": {"name": "acme-guard", "namespace": "acme-control"},
        "spec": {
            "type": "ClusterIP",
            "selector": {"curietech.ai/protected-guard": parsed.digest[:32]},
            "ports": [{"name": "https", "port": 443, "targetPort": 9443, "protocol": "TCP"}],
        },
    }


def test_render_webhook_is_exact():
    parsed, p = profile(), projection()
    objects = cp.render_control_objects(parsed, projection=p, server_ca_pem=CA)
    vwc = objects[3]
    assert vwc["apiVersion"] == "admissionregistration.k8s.io/v1"
    assert vwc["kind"] == "ValidatingWebhookConfiguration"
    assert vwc["metadata"] == {"name": "workloads.guard.example.com"}
    (hook,) = vwc["webhooks"]
    assert hook["name"] == "workloads.guard.example.com"
    assert hook["admissionReviewVersions"] == ["v1"]
    assert hook["sideEffects"] == "None"
    assert hook["failurePolicy"] == "Fail"
    assert hook["matchPolicy"] == "Equivalent"
    assert hook["timeoutSeconds"] == 5
    assert hook["namespaceSelector"] == {
        "matchExpressions": [
            {"key": "kubernetes.io/metadata.name", "operator": "In", "values": ["acme-runtime"]}
        ]
    }
    assert hook["objectSelector"] == {}
    assert hook["clientConfig"]["service"] == {
        "namespace": "acme-control",
        "name": "acme-guard",
        "port": 443,
        "path": "/validate",
    }
    assert hook["clientConfig"]["caBundle"] == base64.b64encode(CA).decode("ascii")
    assert isinstance(hook["clientConfig"]["caBundle"], str)
    assert hook["rules"] == list(cp._RULES)
    assert set(hook) == {
        "name",
        "admissionReviewVersions",
        "sideEffects",
        "failurePolicy",
        "matchPolicy",
        "timeoutSeconds",
        "namespaceSelector",
        "objectSelector",
        "clientConfig",
        "rules",
    }


def test_render_copies_the_rule_table_and_reflects_the_profile_timeout():
    parsed, p = profile(), projection()
    first = cp.render_control_objects(parsed, projection=p, server_ca_pem=CA)
    hook = first[3]["webhooks"][0]
    hook["rules"][0]["operations"].append("DELETE")
    hook["rules"].append({"apiGroups": ["x"]})
    hook["clientConfig"]["service"]["path"] = "/changed"
    assert list(cp._RULES)[0]["operations"] == ["CREATE", "UPDATE"]
    assert len(cp._RULES) == 17

    second = cp.render_control_objects(parsed, projection=p, server_ca_pem=CA)
    assert second[3]["webhooks"][0]["rules"] == list(cp._RULES)
    assert second[3]["webhooks"][0]["clientConfig"]["service"]["path"] == "/validate"

    value = profile_value()
    value["guard"]["timeout_seconds"] = 10
    assert (
        cp.render_control_objects(profile(value), projection=p, server_ca_pem=CA)[3]["webhooks"][0][
            "timeoutSeconds"
        ]
        == 10
    )


def test_render_refuses_wrong_argument_types():
    parsed, p = profile(), projection()

    class ProfileSubclass(cp.ControlProfile):
        pass

    class ProjectionSubclass(Projection):
        pass

    for args in (
        (ProfileSubclass(parsed.canonical_bytes), p),
        (object(), p),
        (parsed, ProjectionSubclass(p.canonical_bytes)),
        (parsed, object()),
    ):
        with pytest.raises(cp.ControlProfileInvalid):
            cp.render_control_objects(args[0], projection=args[1], server_ca_pem=CA)


def test_render_refuses_projection_mismatch():
    parsed = profile()
    other_namespace = projection_value()
    other_namespace["namespace"] = "other-runtime"
    with pytest.raises(cp.ControlProfileInvalid):
        cp.render_control_objects(
            parsed, projection=parse_projection(canonical(other_namespace)), server_ca_pem=CA
        )

    conflicting = profile_value()
    conflicting["projection_digest"] = "d" * 64
    with pytest.raises(cp.ControlProfileInvalid):
        cp.render_control_objects(profile(conflicting), projection=projection(), server_ca_pem=CA)


def test_render_refuses_a_ca_that_does_not_match_the_profile():
    parsed, p = profile(), projection()
    with pytest.raises(cp.ControlProfileInvalid) as raised:
        cp.render_control_objects(parsed, projection=p, server_ca_pem=certificate())
    assert str(raised.value) == "Invalid protected control profile"
    assert raised.value.__cause__ is None

    other = profile_value()
    other["guard"]["server_ca_sha256"] = "0" * 64
    with pytest.raises(cp.ControlProfileInvalid):
        cp.render_control_objects(profile(other), projection=p, server_ca_pem=CA)


def test_render_refuses_a_ca_that_is_not_bytes_or_a_ca():
    parsed, p = profile(), projection()
    for pem in (CA.decode(), bytearray(CA), object(), certificate(ca=False), b""):
        with pytest.raises(cp.ControlProfileInvalid):
            cp.render_control_objects(parsed, projection=p, server_ca_pem=pem)


def test_closed_helper_accepts_only_plain_dicts_with_exact_keys():
    value = {"a": 1}
    assert cp._closed(value, {"a"}) is value
    assert cp._closed(value, frozenset({"a"})) is value

    class DictSubclass(dict):
        pass

    for bad in (
        {"a": 1, "b": 2},
        {"b": 1},
        {},
        None,
        [],
        DictSubclass(a=1),
    ):
        with pytest.raises(LaunchRecordInvalid):
            cp._closed(bad, {"a"})
