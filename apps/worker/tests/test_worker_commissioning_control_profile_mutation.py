"""Mutation tests for ``curie_worker.commissioning_control_profile``."""

from __future__ import annotations

import datetime
import hashlib
import json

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


@pytest.mark.parametrize(
    "mutate",
    [lambda v: v.__setitem__("projection_digest", "a" * 64)],
)
def test_binding_refuses_each_mismatch(mutate):
    value = profile_value()
    mutate(value)
    parsed = profile(value)
    with pytest.raises(cp.ControlProfileInvalid):
        cp.validate_control_profile_binding(
            parsed, admission_policy_sha256=parsed.digest, projection=projection()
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


@pytest.mark.parametrize(
    "pem",
    [b"# leading comment\n" + CA],
)
def test_ca_digest_refuses_noncanonical_input(pem):
    with pytest.raises(cp.ControlProfileInvalid) as raised:
        cp.server_ca_digest(pem)
    assert str(raised.value) == "Invalid protected control profile"
    assert raised.value.__cause__ is None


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
