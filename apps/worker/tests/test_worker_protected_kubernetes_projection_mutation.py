"""Mutation tests for ``curie_worker.protected_kubernetes_projection``."""

from __future__ import annotations

import copy
import hashlib
import importlib
import importlib.util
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
    UID,
    binding_vectors,
    kwargs,
    observation,
    projection_value,
)


def api():
    spec = importlib.util.find_spec("curie_worker.protected_kubernetes_projection")
    assert spec is not None, "protected Kubernetes projection is absent"
    return importlib.import_module(spec.name)


def parsed(value=None):
    return api().parse_projection(canonical(projection_value() if value is None else value))


def entries(mapping):
    return [{"name": k, "value": v} for k, v in sorted(mapping.items())]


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


@pytest.mark.parametrize(
    "value",
    [{}],
)
def test_closed_refuses_anything_but_an_exactly_equal_key_set(value):
    p = api()
    with pytest.raises(LaunchRecordInvalid):
        p._closed(value, {"a"})


def test_environment_accepts_sorted_names_and_empty_values():
    p = api()
    assert p._environment([]) == {}
    assert p._environment([{"name": "A", "value": ""}]) == {"A": ""}
    assert p._environment([{"name": "_A", "value": "v"}]) == {"_A": "v"}
    assert p._environment([{"name": "A" * 128, "value": "v"}]) == {"A" * 128: "v"}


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
    [([1], [1, 2]), ([1, 2], [1])],
)
def test_exact_refuses_type_and_shape_differences(actual, expected):
    p = api()
    with pytest.raises(LaunchRecordInvalid):
        p._exact(actual, expected)


@pytest.mark.parametrize(
    "case",
    ["format", "namespace-64"],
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


@pytest.mark.parametrize(
    "case",
    ["reference-mismatch"],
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


@pytest.mark.parametrize(
    "case",
    ["path-trailing"],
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
    ["os", "architecture"],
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


@pytest.mark.parametrize(
    "case",
    ["cpu-zero", "cpu-64001", "memory-zero", "memory-1048577"],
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
    "name,content",
    [("CURIE_FAKE_MODEL", "1")],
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


@pytest.mark.parametrize(
    "overrides",
    [{"pod_name": "Acme"}, {"session_id": "x" * 8193}, {"history_ref": "x" * 8193}],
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


@pytest.mark.parametrize(
    "mutate",
    [
        lambda pod: pod["metadata"].update(uid="88888888-8888-4888-8888-888888888889"),
        lambda pod: pod["metadata"].update(resourceVersion="x" * 2049),
        lambda pod: pod["metadata"].update(generation=2**63),
    ],
)
def test_extract_refuses_metadata_substitutions(mutate):
    pod = observation()
    mutate(pod)
    assert_extract_refused(pod)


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
    [[{"manager": "provider"}]],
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
    [{"manager": 1}],
)
def test_extract_refuses_malformed_managed_fields(entry):
    pod = observation()
    pod["metadata"]["managedFields"] = [entry]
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


@pytest.mark.parametrize("node_name", ["", "x" * 253])
def test_extract_accepts_node_name_at_boundaries(node_name):
    p = api()
    projection = parsed()
    pod = observation()
    pod["spec"]["nodeName"] = node_name
    assert (
        p.extract_pod_projection(pod, projection=projection, pod_uid=UID, **kwargs()) == projection
    )


@pytest.mark.parametrize("node_name", ["x" * 254])
def test_extract_refuses_invalid_node_name(node_name):
    pod = observation()
    pod["spec"]["nodeName"] = node_name
    assert_extract_refused(pod)


@pytest.mark.parametrize(
    "path,bad",
    [(("apiVersion",), "v2"), (("kind",), "PodX")],
)
def test_extract_refuses_top_level_substitutions(path, bad):
    pod = observation()
    target = pod
    for key in path[:-1]:
        target = target[key]
    target[path[-1]] = bad
    assert_extract_refused(pod)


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


@pytest.mark.parametrize(
    "mutate",
    [
        lambda spec: spec["tolerations"].append(dict(spec["tolerations"][0])),
        lambda spec: spec["tolerations"].__setitem__(0, "x"),
        lambda spec: spec.pop("containers"),
    ],
)
def test_defaults_refuse_structural_and_mount_substitutions(mutate):
    p = api()
    spec = copy.deepcopy(p.render_pod(parsed(), **kwargs())["spec"])
    mutate(spec)
    with pytest.raises(LaunchRecordInvalid):
        p._defaults(spec)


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


@pytest.mark.parametrize(
    "path,bad",
    [
        (("substrate", "kind"), "docker"),
        (("manifest_digest",), "1" * 64),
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


@pytest.mark.parametrize(
    "key,bad",
    [
        ("manifest_digest", "1" * 64),
        ("execution_config_digest", "1" * 64),
        ("qualification_id", "44444444-4444-4444-8444-444444444445"),
        ("bundle_digest", "a" * 64),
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


@pytest.mark.parametrize("root", ["/no/such/directory/for-tests"])
def test_projection_directory_requires_an_absolute_existing_root(root):
    p = api()
    with pytest.raises(p.ProjectionInvalid):
        p.ProjectionDirectory(root)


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
