"""Mutation-killing coverage for the protected Kubernetes projection module.

The existing suite walks the happy path and a broad set of refusals. This file
pins what a small source mutation would otherwise slip past: the module
constants and closed key sets, the fixed error surface, every regex and size
boundary, each binding comparison by field, the exact rendered Pod and delivery
environment, the observation cap, the named serialization defaults, and the
content-addressed loader's selection and integrity checks.
"""

from __future__ import annotations

import copy
import hashlib
import importlib
import importlib.util
import os
from dataclasses import replace

import pytest
from curie_protected_hooks.admission_records import parse_envelope, parse_intent
from curie_protected_hooks.artifact_measurement import (
    parse_artifact_measurement,
)
from curie_worker.protected_configuration import (
    parse_execution_config,
)
from curie_worker.protected_launch_records import LaunchRecordInvalid

from .protected_configuration_vectors import canonical, execution_profile, manifest_for
from .test_protected_history import dispatchable
from .test_protected_kubernetes_projection import (
    LAUNCH,
    SLOTS,
    UID,
    binding_vectors,
    kwargs,
    observation,
    projection_value,
    static_environment,
)


def api():
    spec = importlib.util.find_spec("curie_worker.protected_kubernetes_projection")
    assert spec is not None, "protected Kubernetes projection is absent"
    return importlib.import_module(spec.name)


def parsed(value=None):
    return api().parse_projection(canonical(projection_value() if value is None else value))


def entries(mapping):
    return [{"name": k, "value": v} for k, v in sorted(mapping.items())]


def mutated(mutate):
    value = projection_value()
    mutate(value)
    return value


def assert_parse_refused(value):
    with pytest.raises(api().ProjectionInvalid):
        parsed(value)


def assert_extract_refused(pod):
    p = api()
    projection = parsed()
    with pytest.raises(p.ProjectionInvalid):
        p.extract_pod_projection(pod, projection=projection, pod_uid=UID, **kwargs())


def delivery_vectors():
    profile = execution_profile()
    profile["launch"]["substrate"]["kind"] = "kubernetes"
    manifest = manifest_for(profile)
    execution = parse_execution_config(canonical(profile), manifest=manifest)
    delivery = dispatchable()
    envelope = delivery.envelope.as_dict()
    envelope.update(manifest_digest=manifest.digest, execution_config_digest=execution.digest)
    intent = delivery.intent.as_dict()
    intent.update(
        manifest_digest=manifest.digest,
        envelope_sha256=hashlib.sha256(canonical(envelope)).hexdigest(),
    )
    delivery = replace(
        delivery,
        envelope=parse_envelope(canonical(envelope)),
        intent=parse_intent(canonical(intent)),
    )
    return execution, manifest, delivery


def measurement_for(value, execution, manifest):
    m = manifest.as_dict()
    row = dict(
        value["platform"],
        pinned_image_reference=value["image"]["reference"],
        oci_digest=value["image"]["digest"],
        observed_image_id="containerd://sha256:" + "e" * 64,
        image_config_id="sha256:" + "1" * 64,
    )
    measured = dict(
        schema_version=1,
        kind="protected-artifact-qualification",
        manifest_digest=manifest.digest,
        execution_config_digest=execution.digest,
        substrate=m["substrate"],
        guard_identity=m["guard_identity"],
        platform_mappings=[row],
        launch_projection=dict(
            schema_version=1,
            format="kubernetes-cold-pod-v1",
            sha256=hashlib.sha256(canonical(value)).hexdigest(),
        ),
        delivery_slots=dict(value["delivery_slots"]),
        enforcement_evidence_ref="sha256:" + "a" * 64,
    )
    return measured


def test_module_constants_are_pinned():
    p = api()
    assert p._MAX_BYTES == 262144
    assert p._OBSERVATION_CAP == 1048576
    assert p._FORMAT == "kubernetes-cold-pod-v1"
    assert p._LAUNCH_LABEL == "curietech.ai/protected-launch"
    assert p._IMAGE_FIXED == {
        "HOME": "/home/runner",
        "CURIE_RUNNER_PORT": "8080",
        "CURIE_PROC_DUMPABLE_PRELOAD": "/usr/local/lib/curie/libproc_dumpable.so",
    }
    assert p._INTERNAL_STATIC == {
        "CURIE_HARNESS": "claude-agent-sdk",
        "CURIE_FALSE_COMPLETION_CHECK": "0",
    }


def test_closed_key_sets_are_exact():
    p = api()
    assert p._TOP == {
        "schema_version",
        "format",
        "authority_domain_id",
        "launch_identity",
        "namespace",
        "service_account",
        "runtime_class",
        "image",
        "embedded_bundle",
        "platform",
        "image_environment",
        "environment",
        "model_credential_ref",
        "history_signing_credential_ref",
        "resources",
        "network_policy_ref",
        "delivery_slots",
    }
    assert len(p._TOP) == 17
    assert p._STATIC_FIELDS == (
        "plugin_dir",
        "budget",
        "bundle_ref",
        "model",
        "reviewer_model",
        "fake_model",
        "base_url",
        "api_backend",
        "thinking",
        "model_env_key",
        "max_turns",
        "memory_writes",
    )
    assert p._METADATA == {
        "name",
        "namespace",
        "uid",
        "resourceVersion",
        "creationTimestamp",
        "managedFields",
        "labels",
        "finalizers",
        "ownerReferences",
        "generation",
        "deletionTimestamp",
        "deletionGracePeriodSeconds",
    }
    assert p._MANAGED_FIELDS == {
        "manager",
        "operation",
        "apiVersion",
        "time",
        "fieldsType",
        "fieldsV1",
        "subresource",
    }
    assert p._EMPTY_SPEC == {
        "initContainers",
        "ephemeralContainers",
        "imagePullSecrets",
        "schedulingGates",
        "topologySpreadConstraints",
    }
    assert p._EMPTY_CONTAINER == {"envFrom", "volumeDevices"}


def test_invalid_error_is_a_value_error_with_a_fixed_message():
    p = api()
    error = p.ProjectionInvalid()
    assert type(error) is p.ProjectionInvalid
    assert isinstance(error, ValueError)
    assert error.args == ("Invalid protected Kubernetes projection",)
    assert str(error) == "Invalid protected Kubernetes projection"


@pytest.mark.parametrize(
    "value",
    [
        {"a": 1, "b": 2},
        {},
        [("a", 1)],
        "a",
        None,
        1,
    ],
)
def test_closed_refuses_anything_but_an_exactly_equal_key_set(value):
    p = api()
    with pytest.raises(LaunchRecordInvalid):
        p._closed(value, {"a"})


def test_closed_returns_the_original_dict():
    p = api()
    value = {"a": 1}
    assert p._closed(value, {"a"}) is value


def test_a_dict_subclass_is_not_the_closed_dict():
    p = api()

    class DictSubclass(dict):
        pass

    with pytest.raises(LaunchRecordInvalid):
        p._closed(DictSubclass(a=1), {"a"})


@pytest.mark.parametrize("value", [True, False, 1.0, "1", None, [1]])
def test_integer_refuses_non_ints_and_bools(value):
    p = api()
    with pytest.raises(LaunchRecordInvalid):
        p._integer(value, 1, 3)


def test_integer_inclusive_bounds():
    p = api()
    assert p._integer(1, 1, 3) is None
    assert p._integer(3, 1, 3) is None
    with pytest.raises(LaunchRecordInvalid):
        p._integer(0, 1, 3)
    with pytest.raises(LaunchRecordInvalid):
        p._integer(4, 1, 3)


def test_entries_sorts_by_name_and_copies_values():
    p = api()
    result = p._entries({"b": "2", "a": "1"})
    assert result == [{"name": "a", "value": "1"}, {"name": "b", "value": "2"}]
    assert result == entries({"b": "2", "a": "1"})


def test_environment_accepts_sorted_names_and_empty_values():
    p = api()
    assert p._environment([]) == {}
    assert p._environment([{"name": "A", "value": ""}]) == {"A": ""}
    assert p._environment([{"name": "_A", "value": "v"}]) == {"_A": "v"}
    assert p._environment([{"name": "A" * 128, "value": "v"}]) == {"A" * 128: "v"}


@pytest.mark.parametrize(
    "value",
    [
        None,
        (),
        {},
        "A",
        1,
        [{"name": "A"}],
        [{"value": "v"}],
        [{"name": "A", "value": "", "extra": 1}],
        ["A"],
        [None],
        [{"name": "A", "value": None}],
        [{"name": "a", "value": "v"}],
        [{"name": "1A", "value": "v"}],
        [{"name": "A-B", "value": "v"}],
        [{"name": "A" * 129, "value": "v"}],
        [{"name": "B", "value": "v"}, {"name": "A", "value": "v"}],
        [{"name": "A", "value": "v"}, {"name": "A", "value": "v"}],
    ],
)
def test_environment_refuses_shape_name_and_order_violations(value):
    p = api()
    with pytest.raises(LaunchRecordInvalid):
        p._environment(value)


def test_environment_caps_at_64_entries():
    p = api()
    sixty_four = [{"name": "A", "value": "v"}] + [
        {"name": f"X{i:02d}", "value": "v"} for i in range(1, 64)
    ]
    assert len(p._environment(sixty_four)) == 64
    sixty_five = sixty_four + [{"name": "ZZZ", "value": "v"}]
    with pytest.raises(LaunchRecordInvalid):
        p._environment(sixty_five)


def test_environment_value_bound_is_bytes_not_characters():
    p = api()
    assert p._environment([{"name": "A", "value": "x" * 8192}]) == {"A": "x" * 8192}
    assert p._environment([{"name": "A", "value": "é" * 4096}]) == {"A": "é" * 4096}
    with pytest.raises(LaunchRecordInvalid):
        p._environment([{"name": "A", "value": "x" * 8193}])
    with pytest.raises(LaunchRecordInvalid):
        p._environment([{"name": "A", "value": "é" * 4097}])


@pytest.mark.parametrize(
    "actual,expected",
    [
        (True, 1),
        (1, True),
        (1, 1.0),
        (1.0, 1),
        ({"a": 1, "b": 2}, {"a": 1}),
        ([1], [1, 2]),
        ([1, 2], [1]),
        ({"a": 1}, {"b": 1}),
    ],
)
def test_exact_refuses_type_and_shape_differences(actual, expected):
    p = api()
    with pytest.raises(LaunchRecordInvalid):
        p._exact(actual, expected)


def test_exact_accepts_recursive_equality():
    p = api()
    assert p._exact(1, 1) is None
    assert p._exact(True, True) is None
    assert p._exact(None, None) is None
    assert p._exact({"a": [1, {"b": 2}]}, {"a": [1, {"b": 2}]}) is None


def test_projection_digest_and_dict_round_trip():
    projection = parsed()
    assert projection.digest == hashlib.sha256(projection.canonical_bytes).hexdigest()
    assert projection.as_dict() == projection_value()
    result = projection.as_dict()
    result["resources"]["cpu_millicores"] = 1
    assert projection.as_dict()["resources"]["cpu_millicores"] == 500


def test_projection_repr_never_discloses_contents():
    assert repr(parsed()) == "<Projection>"
    assert type(parsed()).__name__ == "Projection"


@pytest.mark.parametrize(
    "case",
    [
        "schema-version-bool",
        "schema-version-two",
        "schema-version-float",
        "format",
        "authority-domain",
        "namespace-upper",
        "namespace-64",
        "service-account-upper",
        "runtime-class-dash",
        "launch-identity-space",
        "launch-identity-257",
    ],
)
def test_top_level_scalar_and_dns_boundaries(case):
    value = projection_value()
    if case == "schema-version-bool":
        value["schema_version"] = True
    elif case == "schema-version-two":
        value["schema_version"] = 2
    elif case == "schema-version-float":
        value["schema_version"] = 1.0
    elif case == "format":
        value["format"] = "kubernetes-cold-pod-v2"
    elif case == "authority-domain":
        value["authority_domain_id"] = "ABCDEFAB-CDEF-4ABC-8ABC-ABCDEFABCDEF"
    elif case == "namespace-upper":
        value["namespace"] = "Acme-runtime"
    elif case == "namespace-64":
        value["namespace"] = "a" * 64
    elif case == "service-account-upper":
        value["service_account"] = "Acme-runner"
    elif case == "runtime-class-dash":
        value["runtime_class"] = "-acme"
    elif case == "launch-identity-space":
        value["launch_identity"] = "launch example"
    else:
        value["launch_identity"] = "a" * 257
    assert_parse_refused(value)


def test_namespace_63_and_single_character_are_accepted():
    value = projection_value()
    value["namespace"] = "a" * 63
    assert parsed(value).as_dict()["namespace"] == "a" * 63
    value["namespace"] = "a"
    assert parsed(value).as_dict()["namespace"] == "a"


@pytest.mark.parametrize(
    "case",
    [
        "digest-raw-hex",
        "double-at",
        "empty-repo",
        "space-in-reference",
        "tab-in-reference",
        "reference-mismatch",
        "reference-2049",
        "digest-uppercase",
    ],
)
def test_image_reference_and_digest_rules(case):
    value = projection_value()
    if case == "digest-raw-hex":
        value["image"]["digest"] = "e" * 64
    elif case == "double-at":
        value["image"]["reference"] = "a@b@sha256:" + "e" * 64
    elif case == "empty-repo":
        value["image"]["reference"] = "@sha256:" + "e" * 64
    elif case == "space-in-reference":
        value["image"]["reference"] = "repo with space@sha256:" + "e" * 64
    elif case == "tab-in-reference":
        value["image"]["reference"] = "repo\ttab@sha256:" + "e" * 64
    elif case == "reference-mismatch":
        value["image"]["reference"] = "repo@sha256:" + "d" * 64
    elif case == "reference-2049":
        prefix = "x" * (2049 - 64 - 7 - 1)
        value["image"]["reference"] = prefix + "@sha256:" + "e" * 64
    else:
        value["image"]["digest"] = "sha256:" + "E" * 64
        value["image"]["reference"] = "repo@sha256:" + "E" * 64
    assert_parse_refused(value)


def test_image_reference_at_2048_characters_is_accepted():
    value = projection_value()
    reference = "x" * (2048 - 64 - 7 - 1) + "@sha256:" + "e" * 64
    value["image"]["reference"] = reference
    assert len(reference) == 2048
    assert parsed(value).as_dict()["image"]["reference"] == reference


@pytest.mark.parametrize(
    "case",
    [
        "path",
        "path-trailing",
        "sha-uppercase",
        "identity-space",
        "extra",
    ],
)
def test_embedded_bundle_rules(case):
    value = projection_value()
    if case == "path":
        value["embedded_bundle"]["path"] = "/bundles/other"
    elif case == "path-trailing":
        value["embedded_bundle"]["path"] = "/bundles/current/"
    elif case == "sha-uppercase":
        value["embedded_bundle"]["sha256"] = "F" * 64
    elif case == "identity-space":
        value["embedded_bundle"]["object_identity"] = "bundle example"
    else:
        value["embedded_bundle"]["extra"] = "x"
    assert_parse_refused(value)


@pytest.mark.parametrize(
    "case",
    [
        "os",
        "architecture",
        "variant-string",
        "variant-false",
        "runtime-profile",
        "extra",
    ],
)
def test_platform_rules(case):
    value = projection_value()
    if case == "os":
        value["platform"]["os"] = "linux2"
    elif case == "architecture":
        value["platform"]["architecture"] = "x86"
    elif case == "variant-string":
        value["platform"]["variant"] = "v8"
    elif case == "variant-false":
        value["platform"]["variant"] = False
    elif case == "runtime-profile":
        value["platform"]["runtime_profile"] = " runtime"
    else:
        value["platform"]["extra"] = "x"
    assert_parse_refused(value)


def test_platform_arm64_is_accepted():
    value = projection_value()
    value["platform"]["architecture"] = "arm64"
    assert parsed(value).as_dict()["platform"]["architecture"] == "arm64"


@pytest.mark.parametrize(
    "case",
    [
        "cpu-zero",
        "cpu-64001",
        "cpu-bool",
        "memory-zero",
        "memory-1048577",
        "memory-string",
        "extra",
    ],
)
def test_resource_bounds(case):
    value = projection_value()
    if case == "cpu-zero":
        value["resources"]["cpu_millicores"] = 0
    elif case == "cpu-64001":
        value["resources"]["cpu_millicores"] = 64001
    elif case == "cpu-bool":
        value["resources"]["cpu_millicores"] = True
    elif case == "memory-zero":
        value["resources"]["memory_mib"] = 0
    elif case == "memory-1048577":
        value["resources"]["memory_mib"] = 1048577
    elif case == "memory-string":
        value["resources"]["memory_mib"] = "512"
    else:
        value["resources"]["extra"] = 1
    assert_parse_refused(value)


@pytest.mark.parametrize(
    "case",
    ["cpu-1", "cpu-64000", "memory-1", "memory-1048576"],
)
def test_resource_inclusive_bounds(case):
    value = projection_value()
    if case == "cpu-1":
        value["resources"]["cpu_millicores"] = 1
    elif case == "cpu-64000":
        value["resources"]["cpu_millicores"] = 64000
    elif case == "memory-1":
        value["resources"]["memory_mib"] = 1
    else:
        value["resources"]["memory_mib"] = 1048576
    assert parsed(value).as_dict()["resources"] == value["resources"]


@pytest.mark.parametrize(
    "case",
    [
        "id-empty",
        "revision-leading-zero",
        "revision-max-plus",
        "revision-bool",
        "sha-uppercase",
        "extra",
    ],
)
def test_network_policy_ref_rules(case):
    value = projection_value()
    if case == "id-empty":
        value["network_policy_ref"]["id"] = ""
    elif case == "revision-leading-zero":
        value["network_policy_ref"]["revision"] = "01"
    elif case == "revision-max-plus":
        value["network_policy_ref"]["revision"] = "9223372036854775808"
    elif case == "revision-bool":
        value["network_policy_ref"]["revision"] = True
    elif case == "sha-uppercase":
        value["network_policy_ref"]["config_sha256"] = "A" * 64
    else:
        value["network_policy_ref"]["extra"] = "x"
    assert_parse_refused(value)


def test_network_policy_revision_max_generation_is_accepted():
    value = projection_value()
    value["network_policy_ref"]["revision"] = "9223372036854775807"
    assert parsed(value).as_dict()["network_policy_ref"]["revision"] == "9223372036854775807"


def test_credential_refs_are_closed_and_must_differ():
    value = projection_value()
    value["model_credential_ref"]["extra"] = "x"
    assert_parse_refused(value)
    value = projection_value()
    value["model_credential_ref"] = copy.deepcopy(value["history_signing_credential_ref"])
    assert_parse_refused(value)


@pytest.mark.parametrize(
    "case",
    ["execution-identity", "schema-bool", "missing", "extra", "value-type"],
)
def test_delivery_slots_are_closed_and_exact(case):
    value = projection_value()
    if case == "execution-identity":
        value["delivery_slots"]["execution_identity"] = "custom"
    elif case == "schema-bool":
        value["delivery_slots"]["schema_version"] = True
    elif case == "missing":
        del value["delivery_slots"]["dial_identity"]
    elif case == "extra":
        value["delivery_slots"]["extra"] = 1
    else:
        value["delivery_slots"]["runner_token"] = 1
    assert_parse_refused(value)


def test_delivery_slots_match_the_measurement_slots():
    assert sorted(SLOTS) == sorted(projection_value()["delivery_slots"])


@pytest.mark.parametrize(
    "name,content",
    [
        ("CURIE_PLUGIN_DIR", "/other"),
        ("CURIE_FAKE_MODEL", "1"),
        ("CURIE_MODEL_API_BACKEND", "other"),
        ("CURIE_THINKING", "enabled"),
        ("CURIE_MODEL_ENV_KEY", "OTHER_KEY"),
        ("CURIE_MEMORY_WRITES", "1"),
        ("CURIE_HARNESS", "other"),
        ("CURIE_FALSE_COMPLETION_CHECK", "1"),
    ],
)
def test_static_environment_constants_are_exact(name, content):
    value = projection_value()
    next(e for e in value["environment"] if e["name"] == name)["value"] = content
    assert_parse_refused(value)


def test_static_environment_requires_every_declared_name():
    value = projection_value()
    value["environment"] = [e for e in value["environment"] if e["name"] != "CURIE_MAX_TURNS"]
    assert_parse_refused(value)
    value = projection_value()
    value["environment"].append({"name": "CURIE_EXTRA", "value": "x"})
    value["environment"].sort(key=lambda e: e["name"])
    assert_parse_refused(value)


def test_static_environment_leaves_profile_dependent_values_free():
    value = projection_value()
    next(e for e in value["environment"] if e["name"] == "CURIE_MODEL")["value"] = "other"
    next(e for e in value["environment"] if e["name"] == "CURIE_MAX_TURNS")["value"] = "9"
    assert parsed(value).as_dict()["environment"] == value["environment"]


@pytest.mark.parametrize(
    "name",
    ["OTEL_SERVICE_NAME", "OTEL_FUTURE_SETTING", "CURIE_STATE_TOKEN", "ANTHROPIC_API_KEY"],
)
def test_image_environment_refuses_otel_and_reserved_names(name):
    value = projection_value()
    value["image_environment"] = entries(
        {e["name"]: e["value"] for e in value["image_environment"]} | {name: "synthetic"}
    )
    assert_parse_refused(value)


def test_image_environment_reserved_name_may_repeat_a_static_value():
    value = projection_value()
    value["image_environment"] = entries(
        {e["name"]: e["value"] for e in value["image_environment"]}
        | {
            "CURIE_MODEL": next(e for e in value["environment"] if e["name"] == "CURIE_MODEL")[
                "value"
            ]
        }
    )
    assert "CURIE_MODEL" in {e["name"] for e in parsed(value).as_dict()["image_environment"]}


def test_image_environment_conflicting_reserved_value_is_refused():
    value = projection_value()
    value["image_environment"] = entries(
        {e["name"]: e["value"] for e in value["image_environment"]} | {"CURIE_MODEL": "other"}
    )
    assert_parse_refused(value)


def test_image_environment_fixed_profile_values():
    value = projection_value()
    value["image_environment"] = [
        e for e in value["image_environment"] if e["name"] != "CURIE_PROC_DUMPABLE_PRELOAD"
    ]
    assert_parse_refused(value)
    value = projection_value()
    next(e for e in value["image_environment"] if e["name"] == "HOME")["value"] = "/root"
    assert_parse_refused(value)


@pytest.mark.parametrize(
    "path,accepted",
    [
        ("/app/.venv/bin:/measured/bin", True),
        ("/app/.venv/bin", False),
        ("/app/.venv/binx:/x", False),
        ("/app/.venv/bin:", True),
    ],
)
def test_image_environment_path_prefix_rule(path, accepted):
    value = projection_value()
    next(e for e in value["image_environment"] if e["name"] == "PATH")["value"] = path
    if accepted:
        assert parsed(value).as_dict()["environment"] == value["environment"]
    else:
        assert_parse_refused(value)


def test_image_environment_admits_unreserved_extra_keys():
    value = projection_value()
    value["image_environment"] = entries(
        {
            **{e["name"]: e["value"] for e in value["image_environment"]},
            "LANG2": "C.UTF-8",
            "OTELX": "not-otel-prefixed",
        }
    )
    assert parsed(value).as_dict()["image_environment"] == value["image_environment"]


def test_projection_bytes_over_the_cap_are_refused():
    p = api()
    raw = canonical(projection_value())
    padded = raw + b" " * (262144 - len(raw))
    assert len(padded) == 262144
    with pytest.raises(p.ProjectionInvalid):
        p.parse_projection(padded)
    with pytest.raises(p.ProjectionInvalid):
        p.parse_projection(b" " * 262145)


def _padded_to(value, target):
    """Grow ``image_environment`` with synthetic pads to an exact byte length."""
    env = {e["name"]: e["value"] for e in value["image_environment"]}
    index = 0
    while True:
        current = {**value, "image_environment": entries(env)}
        size = len(canonical(current))
        if size == target:
            return current
        if size > target:
            name = sorted(n for n in env if n.startswith("PAD"))[-1]
            env[name] = env[name][: len(env[name]) - (size - target)]
            continue
        name = f"PAD{index:02d}"
        index += 1
        env[name] = ""
        overhead = len(canonical({**value, "image_environment": entries(env)})) - size
        env[name] = "x" * min(target - size - overhead, 8192)


def test_exact_max_bytes_is_accepted_and_one_more_is_refused():
    p = api()
    at_cap = _padded_to(projection_value(), 262144)
    raw = canonical(at_cap)
    assert len(raw) == 262144
    assert p.parse_projection(raw).canonical_bytes == raw
    over = _padded_to(projection_value(), 262145)
    assert len(canonical(over)) == 262145
    with pytest.raises(p.ProjectionInvalid):
        p.parse_projection(canonical(over))


def test_parse_refuses_non_bytes_and_empty_bytes():
    p = api()
    for raw in (None, "x", bytearray(b"{}"), 1, b""):
        with pytest.raises(p.ProjectionInvalid):
            p.parse_projection(raw)


def test_parse_refuses_noncanonical_and_duplicate_keys():
    p = api()
    raw = canonical(projection_value())
    with pytest.raises(p.ProjectionInvalid):
        p.parse_projection(raw + b"\n")
    duplicate = raw.replace(b'"schema_version":1', b'"schema_version":1,"schema_version":1', 1)
    with pytest.raises(p.ProjectionInvalid) as caught:
        p.parse_projection(duplicate)
    assert caught.value.__context__ is None and caught.value.__cause__ is None


def test_render_pod_full_environment_order_and_secret_refs():
    p = api()
    pod = p.render_pod(parsed(), **kwargs())
    env = pod["spec"]["containers"][0]["env"]
    names = [e["name"] for e in env]
    assert names == sorted(names)
    assert "ANTHROPIC_API_KEY" in names
    refs = {e["name"]: e["valueFrom"]["secretKeyRef"] for e in env if "valueFrom" in e}
    assert refs == {
        "ANTHROPIC_API_KEY": {
            "name": "acme-secret",
            "key": "model-credential",
            "optional": False,
        },
        "CURIE_HISTORY_TOKEN": {
            "name": "acme-secret",
            "key": "history-token",
            "optional": False,
        },
        "CURIE_RUNNER_TOKEN": {
            "name": "acme-secret",
            "key": "runner-token",
            "optional": False,
        },
    }
    literals = {e["name"]: e["value"] for e in env if "value" in e}
    assert literals["CURIE_SESSION_ID"] == "session/example"
    assert literals["CURIE_HISTORY_REF"] == "https://api.example.com/history"
    assert literals["CURIE_SANDBOX_ID"] == "acme-pod"
    assert literals["CURIE_RUNNER_PORT"] == "8080"
    assert literals["HOME"] == "/home/runner"
    assert len(env) == len(literals) + 3


def test_render_pod_metadata_labels_and_finalizer():
    p = api()
    pod = p.render_pod(parsed(), **kwargs())
    assert pod["metadata"] == {
        "name": "acme-pod",
        "namespace": "acme-runtime",
        "labels": {"curietech.ai/protected-launch": LAUNCH},
        "finalizers": ["curietech.ai/protected-launch"],
    }


def test_render_pod_security_shape_is_exact():
    p = api()
    spec = p.render_pod(parsed(), **kwargs())["spec"]
    container = spec["containers"][0]
    assert container["securityContext"] == {
        "privileged": False,
        "allowPrivilegeEscalation": False,
        "readOnlyRootFilesystem": True,
        "capabilities": {"drop": ["ALL"]},
    }
    assert spec["securityContext"] == {
        "runAsNonRoot": True,
        "runAsUser": 1000,
        "runAsGroup": 1000,
        "fsGroup": 1000,
        "seccompProfile": {"type": "RuntimeDefault"},
    }
    assert spec["terminationGracePeriodSeconds"] == 5
    assert spec["automountServiceAccountToken"] is False
    assert spec["enableServiceLinks"] is False
    assert spec["restartPolicy"] == "Never"
    assert spec["schedulerName"] == "default-scheduler"
    assert spec["dnsPolicy"] == "ClusterFirst"


def test_render_pod_command_args_and_port():
    p = api()
    container = p.render_pod(parsed(), **kwargs())["spec"]["containers"][0]
    assert container["name"] == "runner"
    assert container["imagePullPolicy"] == "Always"
    assert container["command"] == ["/app/.venv/bin/python", "-m", "curie_runner"]
    assert container["args"] == []
    assert container["workingDir"] == "/app"
    assert container["ports"] == [{"name": "http", "containerPort": 8080, "protocol": "TCP"}]
    assert container["terminationMessagePath"] == "/dev/termination-log"
    assert container["terminationMessagePolicy"] == "File"
    assert container["stdin"] is False
    assert container["stdinOnce"] is False
    assert container["tty"] is False


def test_render_pod_volumes_and_mounts():
    p = api()
    spec = p.render_pod(parsed(), **kwargs())["spec"]
    container = spec["containers"][0]
    assert container["volumeMounts"] == [
        {"name": "tmp", "mountPath": "/tmp", "readOnly": False, "mountPropagation": "None"},
        {
            "name": "home",
            "mountPath": "/home/runner",
            "readOnly": False,
            "mountPropagation": "None",
        },
        {
            "name": "scratch",
            "mountPath": "/scratch",
            "readOnly": False,
            "mountPropagation": "None",
        },
    ]
    assert spec["volumes"] == [
        {"name": n, "emptyDir": {"medium": "Memory", "sizeLimit": "512Mi"}}
        for n in ("tmp", "home", "scratch")
    ]
    assert container["resources"] == {
        "requests": {"cpu": "500m", "memory": "512Mi"},
        "limits": {"cpu": "500m", "memory": "512Mi"},
    }


def test_render_pod_tolerations_and_node_selector():
    p = api()
    spec = p.render_pod(parsed(), **kwargs())["spec"]
    assert spec["tolerations"] == [
        {
            "key": "node.kubernetes.io/not-ready",
            "operator": "Exists",
            "effect": "NoExecute",
            "tolerationSeconds": 300,
            "value": "",
        },
        {
            "key": "node.kubernetes.io/unreachable",
            "operator": "Exists",
            "effect": "NoExecute",
            "tolerationSeconds": 300,
            "value": "",
        },
    ]
    assert spec["nodeSelector"] == {
        "kubernetes.io/os": "linux",
        "kubernetes.io/arch": "amd64",
    }
    assert spec["serviceAccountName"] == "acme-runner"
    assert spec["runtimeClassName"] == "acme-runtime"
    assert spec["hostNetwork"] is False and spec["hostPID"] is False
    assert spec["hostIPC"] is False


def test_render_pod_uses_projection_platform_namespace_and_resources():
    p = api()
    value = projection_value()
    value["platform"]["architecture"] = "arm64"
    value["namespace"] = "zz-ns"
    value["service_account"] = "zz-sa"
    value["runtime_class"] = "zz-rc"
    value["resources"] = {"cpu_millicores": 600, "memory_mib": 768}
    pod = p.render_pod(parsed(value), **kwargs())
    assert pod["metadata"]["namespace"] == "zz-ns"
    assert pod["spec"]["serviceAccountName"] == "zz-sa"
    assert pod["spec"]["runtimeClassName"] == "zz-rc"
    assert pod["spec"]["nodeSelector"]["kubernetes.io/arch"] == "arm64"
    assert pod["spec"]["containers"][0]["resources"]["limits"] == {
        "cpu": "600m",
        "memory": "768Mi",
    }
    assert [v["emptyDir"]["sizeLimit"] for v in pod["spec"]["volumes"]] == [
        "768Mi",
        "768Mi",
        "768Mi",
    ]


@pytest.mark.parametrize(
    "overrides",
    [
        {"launch_id": "x"},
        {"launch_id": "77777777-7777-4777-8777-77777777777A"},
        {"pod_name": "Acme"},
        {"pod_name": "acme-"},
        {"pod_name": "a" * 64},
        {"secret_name": "a.b"},
        {"secret_name": "a" * 64},
        {"session_id": ""},
        {"session_id": "a\x00b"},
        {"session_id": "x" * 8193},
        {"history_ref": ""},
        {"history_ref": "x" * 8193},
    ],
)
def test_render_pod_refuses_invalid_arguments(overrides):
    p = api()
    arguments = dict(kwargs(), **overrides)
    with pytest.raises(p.ProjectionInvalid):
        p.render_pod(parsed(), **arguments)


def test_render_pod_accepts_boundary_arguments():
    p = api()
    arguments = dict(
        kwargs(),
        pod_name="a" * 63,
        secret_name="a" * 63,
        session_id="x" * 8192,
        history_ref="héllo",
    )
    pod = p.render_pod(parsed(), **arguments)
    assert pod["metadata"]["name"] == "a" * 63


def test_render_pod_requires_an_exact_projection():
    p = api()

    class Derived(type(parsed())):
        __slots__ = ()

    for value in (None, {}, "x"):
        with pytest.raises(p.ProjectionInvalid):
            p.render_pod(value, **kwargs())
    with pytest.raises(p.ProjectionInvalid):
        p.render_pod(Derived(parsed().canonical_bytes), **kwargs())


def test_extract_returns_the_input_projection_bytes():
    p = api()
    projection = parsed()
    result = p.extract_pod_projection(observation(), projection=projection, pod_uid=UID, **kwargs())
    assert result is not projection
    assert result.canonical_bytes == projection.canonical_bytes
    assert result.digest == projection.digest


@pytest.mark.parametrize(
    "mutate",
    [
        lambda pod: pod["metadata"].update(name="other"),
        lambda pod: pod["metadata"].update(namespace="other"),
        lambda pod: pod["metadata"]["labels"].update(extra="x"),
        lambda pod: pod["metadata"]["labels"].update({"curietech.ai/protected-launch": 1}),
        lambda pod: pod["metadata"]["finalizers"].append("x"),
        lambda pod: pod["metadata"].update(uid="88888888-8888-4888-8888-888888888889"),
        lambda pod: pod["metadata"].update(uid=True),
        lambda pod: pod["metadata"].update(resourceVersion=9),
        lambda pod: pod["metadata"].update(resourceVersion="x" * 2049),
        lambda pod: pod["metadata"].update(deletionGracePeriodSeconds=False),
        lambda pod: pod["metadata"].update(generation="1"),
        lambda pod: pod["metadata"].update(generation=True),
        lambda pod: pod["metadata"].update(generation=2**63),
        lambda pod: pod["metadata"].update(ownerReferences=[{"uid": UID}]),
        lambda pod: pod["metadata"].update(annotations={}),
    ],
)
def test_extract_refuses_metadata_substitutions(mutate):
    pod = observation()
    mutate(pod)
    assert_extract_refused(pod)


@pytest.mark.parametrize(
    "stamp",
    [
        "2026-10-12 00:00:00",
        "2026-10-12T00:00:00",
        "2026-02-30T00:00:00Z",
    ],
)
def test_extract_refuses_invalid_creation_timestamps(stamp):
    pod = observation()
    pod["metadata"]["creationTimestamp"] = stamp
    assert_extract_refused(pod)


def test_extract_accepts_timestamp_forms_with_offset_and_fraction():
    for stamp in (
        "2026-10-12T00:00:00.123Z",
        "2026-10-12T00:00:00+01:00",
        "2026-10-12T00:00:00Z",
    ):
        pod = observation()
        pod["metadata"]["creationTimestamp"] = stamp
        p = api()
        projection = parsed()
        assert (
            p.extract_pod_projection(pod, projection=projection, pod_uid=UID, **kwargs())
            == projection
        )


def test_extract_generation_inclusive_maximum():
    p = api()
    projection = parsed()
    pod = observation()
    pod["metadata"]["generation"] = 9223372036854775807
    assert (
        p.extract_pod_projection(pod, projection=projection, pod_uid=UID, **kwargs()) == projection
    )
    pod = observation()
    pod["metadata"]["generation"] = 0
    assert_extract_refused(pod)


@pytest.mark.parametrize(
    "managed",
    [
        [{"manager": "provider"}],
        [{"manager": "provider", "operation": "Update", "subresource": "status"}],
        [{"fieldsV1": {}}],
        [{"manager": "provider", "fieldsV1": {"f:spec": {}}, "time": "2026-10-12T00:00:00Z"}],
        [],
    ],
)
def test_extract_accepts_named_managed_field_members(managed):
    p = api()
    projection = parsed()
    pod = observation()
    pod["metadata"]["managedFields"] = managed
    assert (
        p.extract_pod_projection(pod, projection=projection, pod_uid=UID, **kwargs()) == projection
    )


@pytest.mark.parametrize(
    "entry",
    [
        "x",
        {"manager": "provider", "unknown": "x"},
        {"manager": 1},
        {"fieldsV1": []},
        {"time": "nope"},
        {"operation": 1},
    ],
)
def test_extract_refuses_malformed_managed_fields(entry):
    pod = observation()
    pod["metadata"]["managedFields"] = [entry]
    assert_extract_refused(pod)


@pytest.mark.parametrize(
    "status",
    [[], "x", 0, None],
)
def test_extract_requires_status_to_be_a_dict_if_present(status):
    pod = observation()
    pod["status"] = status
    assert_extract_refused(pod)


def test_extract_allows_arbitrary_and_absent_status():
    p = api()
    projection = parsed()
    pod = observation()
    pod["status"] = {"phase": "Running", "private": "x"}
    assert (
        p.extract_pod_projection(pod, projection=projection, pod_uid=UID, **kwargs()) == projection
    )
    pod = observation()
    del pod["status"]
    assert (
        p.extract_pod_projection(pod, projection=projection, pod_uid=UID, **kwargs()) == projection
    )


@pytest.mark.parametrize("node_name", ["", "x" * 253, "acme node"])
def test_extract_accepts_node_name_at_boundaries(node_name):
    p = api()
    projection = parsed()
    pod = observation()
    pod["spec"]["nodeName"] = node_name
    assert (
        p.extract_pod_projection(pod, projection=projection, pod_uid=UID, **kwargs()) == projection
    )


@pytest.mark.parametrize("node_name", ["x" * 254, 1, None])
def test_extract_refuses_invalid_node_name(node_name):
    pod = observation()
    pod["spec"]["nodeName"] = node_name
    assert_extract_refused(pod)


@pytest.mark.parametrize(
    "path,bad",
    [
        (("apiVersion",), "v2"),
        (("apiVersion",), 1),
        (("kind",), "PodX"),
        (("metadata",), None),
        (("metadata",), []),
        (("spec",), None),
    ],
)
def test_extract_refuses_top_level_substitutions(path, bad):
    pod = observation()
    target = pod
    for key in path[:-1]:
        target = target[key]
    target[path[-1]] = bad
    assert_extract_refused(pod)


@pytest.mark.parametrize("pod", [None, [], "pod", 0])
def test_extract_requires_a_plain_dict_pod(pod):
    p = api()
    with pytest.raises(p.ProjectionInvalid):
        p.extract_pod_projection(pod, projection=parsed(), pod_uid=UID, **kwargs())


def test_extract_refuses_a_dict_subclass_pod():
    p = api()

    class DictSubclass(dict):
        pass

    with pytest.raises(p.ProjectionInvalid):
        p.extract_pod_projection(
            DictSubclass(observation()), projection=parsed(), pod_uid=UID, **kwargs()
        )


@pytest.mark.parametrize(
    "pod_uid",
    ["x", "88888888-8888-4888-8888-88888888888A", 1],
)
def test_extract_requires_a_uuid_pod_uid(pod_uid):
    p = api()
    with pytest.raises(p.ProjectionInvalid):
        p.extract_pod_projection(observation(), projection=parsed(), pod_uid=pod_uid, **kwargs())


def test_extract_refuses_a_projection_subclass():
    p = api()

    class Derived(type(parsed())):
        __slots__ = ()

    with pytest.raises(p.ProjectionInvalid):
        p.extract_pod_projection(
            observation(),
            projection=Derived(parsed().canonical_bytes),
            pod_uid=UID,
            **kwargs(),
        )


def test_extract_refuses_over_cap_observations_and_accepts_at_cap():
    p = api()
    projection = parsed()
    pod = observation()

    def with_status_blob(size):
        q = copy.deepcopy(pod)
        q["status"] = {"blob": ""}
        base = len(canonical(q))
        q["status"] = {"blob": "x" * (size - base)}
        excess = len(canonical(q)) - size
        if excess > 0:
            q["status"]["blob"] = q["status"]["blob"][: len(q["status"]["blob"]) - excess]
        return q

    at_cap = with_status_blob(1048576)
    assert len(canonical(at_cap)) == 1048576
    assert (
        p.extract_pod_projection(at_cap, projection=projection, pod_uid=UID, **kwargs())
        == projection
    )
    over_cap = with_status_blob(1048577)
    assert len(canonical(over_cap)) == 1048577
    with pytest.raises(p.ProjectionInvalid):
        p.extract_pod_projection(over_cap, projection=projection, pod_uid=UID, **kwargs())


def test_extract_does_not_mutate_the_observation():
    p = api()
    pod = observation()
    pod["spec"]["serviceAccount"] = "acme-runner"
    original = copy.deepcopy(pod)
    p.extract_pod_projection(pod, projection=parsed(), pod_uid=UID, **kwargs())
    assert pod == original


@pytest.mark.parametrize(
    "field,content",
    [
        ("hostNetwork", False),
        ("hostPID", False),
        ("hostIPC", False),
        ("dnsPolicy", "ClusterFirst"),
        ("schedulerName", "default-scheduler"),
    ],
)
def test_defaults_keep_the_named_spec_values(field, content):
    p = api()
    spec = copy.deepcopy(p.render_pod(parsed(), **kwargs())["spec"])
    spec[field] = content
    p._defaults(spec)
    assert spec[field] == content


@pytest.mark.parametrize(
    "field,content",
    [
        ("priority", 0),
        ("preemptionPolicy", "PreemptLowerPriority"),
    ],
)
def test_defaults_strip_the_named_priorty_admission_fields(field, content):
    p = api()
    spec = copy.deepcopy(p.render_pod(parsed(), **kwargs())["spec"])
    spec[field] = content
    p._defaults(spec)
    assert field not in spec


@pytest.mark.parametrize(
    "field,content",
    [
        ("priority", 1),
        ("priority", True),
        ("priority", None),
        ("preemptionPolicy", "Never"),
        ("preemptionPolicy", None),
    ],
)
def test_defaults_refuse_non_default_priority_values(field, content):
    p = api()
    spec = copy.deepcopy(p.render_pod(parsed(), **kwargs())["spec"])
    spec[field] = content
    with pytest.raises(LaunchRecordInvalid):
        p._defaults(spec)


@pytest.mark.parametrize(
    "field,content",
    [
        ("hostNetwork", True),
        ("hostPID", 0),
        ("dnsPolicy", "None"),
        ("schedulerName", "other"),
    ],
)
def test_extract_refuses_non_default_scalar_values(field, content):
    pod = observation()
    pod["spec"][field] = content
    assert_extract_refused(pod)


@pytest.mark.parametrize(
    "field",
    [
        "hostNetwork",
        "hostPID",
        "hostIPC",
        "dnsPolicy",
        "schedulerName",
    ],
)
def test_defaults_inject_the_named_spec_defaults(field):
    p = api()
    spec = copy.deepcopy(p.render_pod(parsed(), **kwargs())["spec"])
    del spec[field]
    p._defaults(spec)
    assert (
        spec[field]
        == {
            "hostNetwork": False,
            "hostPID": False,
            "hostIPC": False,
            "dnsPolicy": "ClusterFirst",
            "schedulerName": "default-scheduler",
        }[field]
    )


@pytest.mark.parametrize(
    "field",
    [
        "args",
        "terminationMessagePath",
        "terminationMessagePolicy",
        "stdin",
        "stdinOnce",
        "tty",
    ],
)
def test_defaults_inject_the_named_container_defaults(field):
    p = api()
    spec = copy.deepcopy(p.render_pod(parsed(), **kwargs())["spec"])
    del spec["containers"][0][field]
    p._defaults(spec)
    assert (
        spec["containers"][0][field]
        == {
            "args": [],
            "terminationMessagePath": "/dev/termination-log",
            "terminationMessagePolicy": "File",
            "stdin": False,
            "stdinOnce": False,
            "tty": False,
        }[field]
    )


@pytest.mark.parametrize(
    "field",
    [
        "initContainers",
        "ephemeralContainers",
        "imagePullSecrets",
        "schedulingGates",
        "topologySpreadConstraints",
    ],
)
def test_defaults_accept_only_empty_lists_for_spec_collections(field):
    p = api()
    spec = copy.deepcopy(p.render_pod(parsed(), **kwargs())["spec"])
    spec[field] = []
    p._defaults(spec)
    assert field not in spec
    spec = copy.deepcopy(p.render_pod(parsed(), **kwargs())["spec"])
    spec[field] = [{"name": "x"}]
    with pytest.raises(LaunchRecordInvalid):
        p._defaults(spec)
    spec = copy.deepcopy(p.render_pod(parsed(), **kwargs())["spec"])
    spec[field] = None
    with pytest.raises(LaunchRecordInvalid):
        p._defaults(spec)


@pytest.mark.parametrize("field", ["envFrom", "volumeDevices"])
def test_defaults_accept_only_empty_lists_for_container_collections(field):
    p = api()
    spec = copy.deepcopy(p.render_pod(parsed(), **kwargs())["spec"])
    spec["containers"][0][field] = []
    p._defaults(spec)
    assert field not in spec["containers"][0]
    spec = copy.deepcopy(p.render_pod(parsed(), **kwargs())["spec"])
    spec["containers"][0][field] = None
    with pytest.raises(LaunchRecordInvalid):
        p._defaults(spec)


def test_defaults_pops_service_account_only_when_it_matches():
    p = api()
    spec = copy.deepcopy(p.render_pod(parsed(), **kwargs())["spec"])
    spec["serviceAccount"] = spec["serviceAccountName"]
    p._defaults(spec)
    assert "serviceAccount" not in spec
    spec = copy.deepcopy(p.render_pod(parsed(), **kwargs())["spec"])
    spec["serviceAccount"] = "other"
    with pytest.raises(LaunchRecordInvalid):
        p._defaults(spec)


def test_defaults_sorts_tolerations_and_sets_empty_values():
    p = api()
    spec = copy.deepcopy(p.render_pod(parsed(), **kwargs())["spec"])
    spec["tolerations"].reverse()
    for toleration in spec["tolerations"]:
        del toleration["value"]
    p._defaults(spec)
    assert [t["key"] for t in spec["tolerations"]] == [
        "node.kubernetes.io/not-ready",
        "node.kubernetes.io/unreachable",
    ]
    assert all(t["value"] == "" for t in spec["tolerations"])
    assert len(spec["tolerations"]) == 2


@pytest.mark.parametrize(
    "mutate",
    [
        lambda spec: spec.pop("tolerations"),
        lambda spec: spec["tolerations"].append(dict(spec["tolerations"][0])),
        lambda spec: spec["tolerations"].__setitem__(0, "x"),
        lambda spec: spec.pop("containers"),
        lambda spec: spec.__setitem__("containers", None),
        lambda spec: spec.__setitem__("containers", (spec["containers"][0],)),
        lambda spec: spec["containers"][0].pop("volumeMounts"),
        lambda spec: spec["containers"][0].__setitem__("volumeMounts", None),
        lambda spec: spec["containers"][0]["volumeMounts"].__setitem__(0, "x"),
    ],
)
def test_defaults_refuse_structural_and_mount_substitutions(mutate):
    p = api()
    spec = copy.deepcopy(p.render_pod(parsed(), **kwargs())["spec"])
    mutate(spec)
    with pytest.raises(LaunchRecordInvalid):
        p._defaults(spec)


@pytest.mark.parametrize(
    "field,content",
    [("readOnly", True), ("mountPropagation", "HostToContainer"), ("mountPath", "/x")],
)
def test_extract_refuses_volume_mount_substitutions(field, content):
    pod = observation()
    pod["spec"]["containers"][0]["volumeMounts"][0][field] = content
    assert_extract_refused(pod)


def test_defaults_mount_readonly_and_propagation_are_filled():
    p = api()
    spec = copy.deepcopy(p.render_pod(parsed(), **kwargs())["spec"])
    for mount in spec["containers"][0]["volumeMounts"]:
        del mount["readOnly"]
        del mount["mountPropagation"]
    p._defaults(spec)
    for mount in spec["containers"][0]["volumeMounts"]:
        assert mount["readOnly"] is False
        assert mount["mountPropagation"] == "None"


def test_render_static_environment_matches_bootenv_and_budget():
    p = api()
    _, execution, manifest, _, _ = binding_vectors()
    env = p.render_static_environment(execution, manifest)
    assert env == static_environment()
    assert env["CURIE_BUDGET"] == (
        '{"max_output_tokens_per_run":4096,"task_budget_hint":null,"max_usd_per_day":10.25}'
    )
    assert "CURIE_SESSION_ID" not in env
    assert "CURIE_MEMORY_REF" not in env
    assert "CURIE_HISTORY_REF" not in env


def test_render_static_environment_uses_the_profile_values():
    p = api()
    profile = execution_profile()
    profile["runner"]["max_turns"] = 9
    profile["runner"]["budget"] = {"max_output_tokens_per_run": 1234, "max_usd_per_day": "3.5"}
    profile["runner"]["model"] = "m2"
    profile["runner"]["model_base_url"] = "https://m2.example.com"
    manifest = manifest_for(
        profile, bundle_digest={"sha256": "a" * 64, "object_identity": "bundle/other"}
    )
    execution = parse_execution_config(canonical(profile), manifest=manifest)
    env = p.render_static_environment(execution, manifest)
    assert env["CURIE_MAX_TURNS"] == "9"
    assert env["CURIE_MODEL"] == "m2"
    assert env["ANTHROPIC_BASE_URL"] == "https://m2.example.com"
    assert env["CURIE_BUNDLE_REF"] == "bundle/other"
    assert env["CURIE_BUDGET"] == (
        '{"max_output_tokens_per_run":1234,"task_budget_hint":null,"max_usd_per_day":3.5}'
    )


def test_render_static_environment_requires_exact_record_types():
    p = api()
    _, execution, manifest, _, _ = binding_vectors()

    class Execution(type(execution)):
        __slots__ = ()

    class ManifestSub(type(manifest)):
        __slots__ = ()

    for arguments in (
        ("x", manifest),
        (execution, "x"),
        (None, None),
        (Execution(execution.canonical_bytes), manifest),
        (execution, ManifestSub(manifest.canonical_bytes)),
    ):
        with pytest.raises(p.ProjectionInvalid):
            p.render_static_environment(*arguments)


def test_validate_binding_returns_the_single_measured_row():
    p = api()
    value, execution, manifest, measurement, row = binding_vectors()
    result = p.validate_projection_binding(
        p.parse_projection(canonical(value)),
        execution=execution,
        manifest=manifest,
        measurement=measurement,
    )
    assert result == row
    assert result is not row


@pytest.mark.parametrize(
    "path,bad",
    [
        (("substrate", "kind"), "docker"),
        (("substrate", "authority_domain_id"), "55555555-5555-4555-8555-555555555556"),
        (("substrate", "launch_identity"), "launch/other"),
        (("manifest_digest",), "1" * 64),
        (("execution_config_digest",), "1" * 64),
        (("guard_identity", "control_id"), "22222222-2222-4222-8222-222222222223"),
        (("platform_mappings", 0, "runtime_profile"), "runtime/other"),
        (("platform_mappings", 0, "os"), "windows"),
        (
            ("platform_mappings", 0, "pinned_image_reference"),
            "registry.example.com/other@sha256:" + "e" * 64,
        ),
        (("launch_projection", "format"), "other"),
    ],
)
def test_validate_binding_refuses_each_measured_field(path, bad):
    p = api()
    value, execution, manifest, measurement, _ = binding_vectors()

    changed = measurement.as_dict()
    target = changed
    for key in path[:-1]:
        target = target[key]
    target[path[-1]] = bad
    with pytest.raises(p.ProjectionInvalid):
        p.validate_projection_binding(
            p.parse_projection(canonical(value)),
            execution=execution,
            manifest=manifest,
            measurement=parse_artifact_measurement(canonical(changed)),
        )


def test_validate_binding_requires_exactly_one_platform_match():
    p = api()

    value, execution, manifest, measurement, _ = binding_vectors()
    changed = measurement.as_dict()
    changed["platform_mappings"][0]["runtime_profile"] = "runtime/other"
    with pytest.raises(p.ProjectionInvalid):
        p.validate_projection_binding(
            p.parse_projection(canonical(value)),
            execution=execution,
            manifest=manifest,
            measurement=parse_artifact_measurement(canonical(changed)),
        )


@pytest.mark.parametrize(
    "mutate",
    [
        lambda value: value["resources"].update(cpu_millicores=600),
        lambda value: value["model_credential_ref"].update(id="credential/other"),
        lambda value: value["history_signing_credential_ref"].update(id="credential/other2"),
        lambda value: value["embedded_bundle"].update(sha256="0" * 64),
        lambda value: value["image"].update(
            digest="sha256:" + "d" * 64,
            reference="registry.example.com/acme-runner@sha256:" + "d" * 64,
        ),
        lambda value: value["platform"].update(architecture="arm64"),
        lambda value: next(e for e in value["environment"] if e["name"] == "CURIE_MODEL").update(
            value="other-model"
        ),
    ],
)
def test_validate_binding_refuses_projection_substitutions(mutate):
    p = api()
    value, execution, manifest, measurement, _ = binding_vectors()
    mutate(value)
    projection = p.parse_projection(canonical(value))
    with pytest.raises(p.ProjectionInvalid):
        p.validate_projection_binding(
            projection, execution=execution, manifest=manifest, measurement=measurement
        )


def test_validate_binding_requires_exact_record_types():
    p = api()
    value, execution, manifest, measurement, _ = binding_vectors()
    projection = p.parse_projection(canonical(value))

    class ProjectionSub(type(projection)):
        __slots__ = ()

    class ManifestSub(type(manifest)):
        __slots__ = ()

    class MeasurementSub(type(measurement)):
        __slots__ = ()

    attempts = (
        dict(projection=ProjectionSub(projection.canonical_bytes)),
        dict(manifest=ManifestSub(manifest.canonical_bytes)),
        dict(measurement=MeasurementSub(measurement.canonical_bytes)),
        dict(projection="x"),
        dict(measurement="x"),
    )
    for change in attempts:
        arguments = dict(
            projection=projection,
            execution=execution,
            manifest=manifest,
            measurement=measurement,
        )
        arguments.update(change)
        with pytest.raises(p.ProjectionInvalid):
            p.validate_projection_binding(**arguments)


def test_render_delivery_environment_exact_slots():
    p = api()
    execution, manifest, delivery = delivery_vectors()
    env = p.render_delivery_environment(execution=execution, manifest=manifest, delivery=delivery)
    assert sorted(env) == ["CURIE_HISTORY_REF", "CURIE_SESSION_ID"]
    session = env["CURIE_SESSION_ID"]
    history = env["CURIE_HISTORY_REF"]
    agent = "11111111-1111-4111-8111-111111111111"
    assert session.startswith(f"agent-{agent}-thread-%40protected:")
    assert history.startswith(
        f"https://api.example.com/agents/{agent}/state/transcript/%2540protected"
    )
    assert "%3A" in history
    assert session.count("-thread-") == 1
    history_key = session.split("-thread-")[1]
    from urllib.parse import quote

    assert history == (
        f"https://api.example.com/agents/{agent}/state/transcript/" + quote(history_key, safe="")
    )


def test_render_delivery_environment_uses_intent_agent_and_strips_base_slash():
    p = api()
    profile = execution_profile(agent_id="aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa")
    profile["bindings"]["runner_facing_api_base_url"] = "https://api.example.com"
    manifest = manifest_for(profile)
    execution = parse_execution_config(canonical(profile), manifest=manifest)
    delivery = dispatchable()
    envelope = delivery.envelope.as_dict()
    envelope.update(manifest_digest=manifest.digest, execution_config_digest=execution.digest)
    intent = delivery.intent.as_dict()
    intent["identity"] = dict(intent["identity"], agent_id="aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa")
    intent.update(
        manifest_digest=manifest.digest,
        envelope_sha256=hashlib.sha256(canonical(envelope)).hexdigest(),
    )
    delivery = replace(
        delivery,
        envelope=parse_envelope(canonical(envelope)),
        intent=parse_intent(canonical(intent)),
    )
    env = p.render_delivery_environment(execution=execution, manifest=manifest, delivery=delivery)
    agent = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa"
    assert env["CURIE_SESSION_ID"].startswith(f"agent-{agent}-thread-")
    assert f"/agents/{agent}/state/transcript/" in env["CURIE_HISTORY_REF"]
    assert "//agents" not in env["CURIE_HISTORY_REF"]


@pytest.mark.parametrize(
    "key,bad",
    [
        ("manifest_digest", "1" * 64),
        ("execution_config_digest", "1" * 64),
        ("qualification_id", "44444444-4444-4444-8444-444444444445"),
        ("bundle_digest", "a" * 64),
        ("runner_image_digest", "sha256:" + "c" * 64),
    ],
)
def test_render_delivery_environment_refuses_envelope_substitutions(key, bad):
    p = api()
    execution, manifest, delivery = delivery_vectors()
    envelope = delivery.envelope.as_dict()
    envelope[key] = bad
    intent = delivery.intent.as_dict()
    intent["envelope_sha256"] = hashlib.sha256(canonical(envelope)).hexdigest()
    delivery = replace(
        delivery,
        envelope=parse_envelope(canonical(envelope)),
        intent=parse_intent(canonical(intent)),
    )
    with pytest.raises(p.ProjectionInvalid):
        p.render_delivery_environment(execution=execution, manifest=manifest, delivery=delivery)


def test_render_delivery_environment_refuses_agent_mismatch():
    p = api()
    execution, manifest, delivery = delivery_vectors()
    intent = delivery.intent.as_dict()
    intent["identity"] = dict(intent["identity"], agent_id="11111111-1111-4111-8111-111111111112")
    intent["envelope_sha256"] = hashlib.sha256(canonical(delivery.envelope.as_dict())).hexdigest()
    delivery = replace(delivery, intent=parse_intent(canonical(intent)))
    with pytest.raises(p.ProjectionInvalid):
        p.render_delivery_environment(execution=execution, manifest=manifest, delivery=delivery)


def test_render_delivery_environment_requires_exact_dispatchable():
    p = api()
    execution, manifest, delivery = delivery_vectors()

    class DeliverySub(type(delivery)):
        __slots__ = ()

    derived = DeliverySub(delivery.turn, delivery.envelope, delivery.intent, delivery.source_fields)
    for candidate in (None, "x", derived):
        with pytest.raises(p.ProjectionInvalid):
            p.render_delivery_environment(
                execution=execution, manifest=manifest, delivery=candidate
            )


def test_projection_directory_repr_and_enter_identity(tmp_path):
    p = api()
    value, execution, manifest, measurement, _ = binding_vectors()
    raw = canonical(value)
    (tmp_path / (hashlib.sha256(raw).hexdigest() + ".json")).write_bytes(raw)
    directory = p.ProjectionDirectory(str(tmp_path))
    assert repr(directory) == "ProjectionDirectory()"
    with directory as entered:
        assert entered is directory
        assert entered._fd >= 0
    assert directory._fd == -1


@pytest.mark.parametrize("root", ["relative", "/no/such/directory/for-tests"])
def test_projection_directory_requires_an_absolute_existing_root(root):
    p = api()
    with pytest.raises(p.ProjectionInvalid):
        p.ProjectionDirectory(root)


def test_projection_directory_load_selects_by_digest_only(tmp_path):
    p = api()
    value, execution, manifest, measurement, _ = binding_vectors()
    raw = canonical(value)
    digest = hashlib.sha256(raw).hexdigest()
    (tmp_path / (digest + ".json")).write_bytes(raw)
    (tmp_path / "decoy.json").write_bytes(canonical({**value, "namespace": "decoy"}))
    with p.ProjectionDirectory(str(tmp_path)) as directory:
        loaded = directory.load(execution=execution, manifest=manifest, measurement=measurement)
    assert loaded.canonical_bytes == raw
    assert loaded.digest == digest


@pytest.mark.parametrize(
    "name,data",
    [
        ("missing", None),
        ("empty", b""),
        ("trailing-newline", b"TRAILING"),
        ("digest-mismatch", b"MISMATCH"),
        ("over-cap", b"x" * 262145),
        ("at-cap-garbage", b"x" * 262144),
    ],
)
def test_projection_directory_load_refuses_bad_files(tmp_path, name, data):
    p = api()
    value, execution, manifest, measurement, _ = binding_vectors()
    raw = canonical(value)
    filename = hashlib.sha256(raw).hexdigest() + ".json"
    if data is None:
        pass
    elif data == b"TRAILING":
        (tmp_path / filename).write_bytes(raw + b"\n")
    elif data == b"MISMATCH":
        (tmp_path / filename).write_bytes(
            raw.replace(b'"namespace":"acme-runtime"', b'"namespace":"acme-runtime2"')
        )
    else:
        (tmp_path / filename).write_bytes(data)
    with p.ProjectionDirectory(str(tmp_path)) as directory:
        with pytest.raises(p.ProjectionInvalid) as caught:
            directory.load(execution=execution, manifest=manifest, measurement=measurement)
    assert caught.value.__context__ is None and caught.value.__cause__ is None


def test_projection_directory_load_refuses_a_directory_entry(tmp_path):
    p = api()
    value, execution, manifest, measurement, _ = binding_vectors()
    raw = canonical(value)
    os.mkdir(tmp_path / (hashlib.sha256(raw).hexdigest() + ".json"))
    with p.ProjectionDirectory(str(tmp_path)) as directory:
        with pytest.raises(p.ProjectionInvalid):
            directory.load(execution=execution, manifest=manifest, measurement=measurement)


def test_projection_directory_load_refuses_a_symlinked_selection(tmp_path):
    p = api()
    value, execution, manifest, measurement, _ = binding_vectors()
    raw = canonical(value)
    other = tmp_path / "other.json"
    other.write_bytes(raw)
    (tmp_path / (hashlib.sha256(raw).hexdigest() + ".json")).symlink_to(other)
    with p.ProjectionDirectory(str(tmp_path)) as directory:
        with pytest.raises(p.ProjectionInvalid):
            directory.load(execution=execution, manifest=manifest, measurement=measurement)


def test_projection_directory_refuses_after_close(tmp_path):
    p = api()
    value, execution, manifest, measurement, _ = binding_vectors()
    raw = canonical(value)
    (tmp_path / (hashlib.sha256(raw).hexdigest() + ".json")).write_bytes(raw)
    directory = p.ProjectionDirectory(str(tmp_path))
    directory.close()
    with pytest.raises(p.ProjectionInvalid):
        directory.__enter__()
    with pytest.raises(p.ProjectionInvalid):
        directory.load(execution=execution, manifest=manifest, measurement=measurement)


def test_projection_directory_load_refuses_a_wrong_measurement_type(tmp_path):
    p = api()
    value, execution, manifest, measurement, _ = binding_vectors()
    raw = canonical(value)
    (tmp_path / (hashlib.sha256(raw).hexdigest() + ".json")).write_bytes(raw)
    with p.ProjectionDirectory(str(tmp_path)) as directory:
        for bad in ("x", None, manifest):
            with pytest.raises(p.ProjectionInvalid):
                directory.load(execution=execution, manifest=manifest, measurement=bad)


def test_projection_directory_load_refuses_a_foreign_format_selection(tmp_path):
    p = api()

    value, execution, manifest, measurement, _ = binding_vectors()
    changed = measurement.as_dict()
    changed["launch_projection"]["format"] = "other-format-v1"
    foreign = parse_artifact_measurement(canonical(changed))
    raw = canonical(value)
    (tmp_path / (hashlib.sha256(raw).hexdigest() + ".json")).write_bytes(raw)
    with p.ProjectionDirectory(str(tmp_path)) as directory:
        with pytest.raises(p.ProjectionInvalid):
            directory.load(execution=execution, manifest=manifest, measurement=foreign)


def test_projection_directory_load_refuses_a_binding_mismatch(tmp_path):
    p = api()
    value, execution, manifest, measurement, _ = binding_vectors()
    raw = canonical(value)
    (tmp_path / (hashlib.sha256(raw).hexdigest() + ".json")).write_bytes(raw)
    profile = execution_profile()
    profile["launch"]["substrate"]["kind"] = "kubernetes"
    profile["launch"]["substrate"]["launch_config_sha256"] = hashlib.sha256(raw).hexdigest()
    foreign_manifest = manifest_for(profile, runtime_id="33333333-3333-4333-8333-333333333334")
    with p.ProjectionDirectory(str(tmp_path)) as directory:
        with pytest.raises(p.ProjectionInvalid):
            directory.load(execution=execution, manifest=foreign_manifest, measurement=measurement)
