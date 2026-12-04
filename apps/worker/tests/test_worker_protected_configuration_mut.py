"""Mutation-killing coverage for the protected execution-config codec (PROTECTED-HOOK-LANE-6/7).

Every case binds to the unmodified closed grammar: constants, bounds, regex
grammars, error identity and manifest-tuple comparison. These pure codec tests do
not establish running configuration or qualification.
"""

from __future__ import annotations

import hashlib
import json
from dataclasses import FrozenInstanceError

import pytest
from curie_worker import protected_configuration as product

AGENT = "abcdef12-1111-4111-8111-111111111111"
VERSION = "66666666-6666-4666-8666-66666666666a"
AUTHORITY = "55555555-5555-4555-8555-55555555555b"


def _profile() -> dict:
    """A complete supported v1 profile; mutated per test."""
    return {
        "schema_version": 1,
        "agent_id": AGENT,
        "version_id": VERSION,
        "runner": {
            "harness": "claude-agent-sdk",
            "plugin_dir": "/bundles/current",
            "model": "example-model",
            "reviewer_model": "example-reviewer",
            "thinking": "disabled",
            "api_backend": "messages",
            "model_env_key": "ANTHROPIC_API_KEY",
            "model_base_url": "https://model.example.com",
            "model_credential_ref": {"id": "credential/example-model", "generation": "1"},
            "budget": {"max_output_tokens_per_run": 4096, "max_usd_per_day": "10.25"},
            "max_turns": 8,
            "execution_deadline_seconds": 300,
            "false_completion_check": False,
            "fake_model": False,
        },
        "policy": {
            "tool_access": "read-only",
            "lifecycle_hooks": False,
            "memory": False,
            "workspace": False,
            "attachments": False,
            "approvals": False,
            "behavior_packs": False,
        },
        "launch": {
            "runner_image_digest": "sha256:" + "e" * 64,
            "substrate": {
                "kind": "docker",
                "authority_domain_id": AUTHORITY,
                "launch_identity": "launch/example-v1",
                "launch_config_sha256": "2" * 64,
            },
            "resources": {"cpu_millicores": 500, "memory_mib": 512},
            "init_image_digests": [],
            "fetch_image_digest": "sha256:" + "a" * 64,
        },
        "bindings": {
            "runner_facing_api_base_url": "https://api.example.com",
            "history_signing_credential_ref": {
                "id": "credential/example-history",
                "generation": "1",
            },
            "qualified_connectors": [],
        },
    }


def _canonical(value: object) -> bytes:
    return json.dumps(
        value, sort_keys=True, separators=(",", ":"), ensure_ascii=True, allow_nan=False
    ).encode("ascii")


class _Manifest:
    """Minimal manifest seam; ``as_dict`` returns whatever the test supplies."""

    def __init__(self, value: object) -> None:
        self._value = value

    def as_dict(self) -> object:
        return self._value


def _manifest_value(profile: dict, **changes: object) -> dict:
    value = {
        "runner_image_digest": profile["launch"]["runner_image_digest"],
        "substrate": dict(profile["launch"]["substrate"]),
        "execution_config_digest": hashlib.sha256(_canonical(profile)).hexdigest(),
    }
    value.update(changes)
    return value


def _manifest(profile: dict, **changes: object) -> _Manifest:
    return _Manifest(_manifest_value(profile, **changes))


def _parse(profile: dict, manifest: object | None = None) -> product.ProtectedExecutionConfig:
    if manifest is None:
        manifest = _manifest(profile)
    return product.parse_execution_config(_canonical(profile), manifest=manifest)


def _with(path: tuple[str, ...], value: object) -> dict:
    profile = _profile()
    target = profile
    for key in path[:-1]:
        target = target[key]
    target[path[-1]] = value
    return profile


def _refused(profile: dict, manifest: object | None = None) -> product.ExecutionConfigInvalid:
    with pytest.raises(product.ExecutionConfigInvalid) as caught:
        _parse(profile, manifest)
    return caught.value


def test_invalid_signal_is_a_value_error_with_a_fixed_redacted_message():
    error = product.ExecutionConfigInvalid()
    assert isinstance(error, ValueError)
    assert issubclass(product.ExecutionConfigInvalid, ValueError)
    assert str(error) == "protected execution configuration is invalid"
    assert error.args == ("protected execution configuration is invalid",)


def test_raw_boundary_and_type():
    profile = _profile()
    body = _canonical(profile)
    padded = body + b" " * (65_536 - len(body))
    assert len(padded) == 65_536
    parsed = product.parse_execution_config(padded, manifest=_manifest(profile))
    assert parsed.canonical_bytes == body

    _refused_bytes = _canonical(profile) + b" " * (65_537 - len(_canonical(profile)))
    with pytest.raises(product.ExecutionConfigInvalid):
        product.parse_execution_config(_refused_bytes, manifest=_manifest(profile))

    for raw in (b"", b"{}", bytearray(b"{}"), memoryview(b"{}"), "text"):
        with pytest.raises(product.ExecutionConfigInvalid):
            product.parse_execution_config(raw, manifest=_manifest(profile))

    class _Bytes(bytes):
        pass

    with pytest.raises(product.ExecutionConfigInvalid):
        product.parse_execution_config(_Bytes(_canonical(profile)), manifest=_manifest(profile))


def test_schema_version_is_exactly_the_integer_one():
    assert _parse(_with(("schema_version",), 1)).as_dict()["schema_version"] == 1
    for bad in (True, "1", 2, 0, -1, 1.0, None):
        _refused(_with(("schema_version",), bad))


@pytest.mark.parametrize("field", ["agent_id", "version_id"])
def test_uuid_fields_require_the_canonical_lowercase_form(field):
    for bad in (
        AGENT.upper(),
        "{" + AGENT + "}",
        AGENT.replace("-", ""),
        AGENT + "-extra",
        "z" * 36,
        "x" * 37,
        1,
    ):
        _refused(_with((field,), bad))
    assert _parse(_with((field,), AGENT.replace("1", "2", 1))).as_dict()[field] == AGENT.replace(
        "1", "2", 1
    )


@pytest.mark.parametrize(
    "usd",
    ["0.000001", "0.1", "1.01", "10", "10.5", "10.25", "999999", "1000000"],
)
def test_usd_accepts_canonical_positive_bounded_decimals(usd):
    profile = _with(("runner", "budget", "max_usd_per_day"), usd)
    assert _parse(profile).as_dict()["runner"]["budget"]["max_usd_per_day"] == usd


@pytest.mark.parametrize(
    "usd",
    [
        "0",
        "0.0",
        "1.0",
        "1.10",
        "01",
        "1e2",
        "-1",
        "10.2500",
        "1000000.5",
        "1234567",
        "1_0",
        " 1",
        "1 ",
        "1.",
        ".1",
        "NaN",
        "Infinity",
        "",
        "１０",
    ],
)
def test_usd_refuses_non_canonical_or_out_of_range_decimals(usd):
    _refused(_with(("runner", "budget", "max_usd_per_day"), usd))


@pytest.mark.parametrize("usd", ["1000000.5", True, 10.25, 10, 1_000_000])
def test_usd_refuses_non_string_and_over_max_inputs(usd):
    _refused(_with(("runner", "budget", "max_usd_per_day"), usd))


@pytest.mark.parametrize(
    "path,value",
    [
        (("runner", "budget", "max_output_tokens_per_run"), 1),
        (("runner", "budget", "max_output_tokens_per_run"), 1_000_000),
        (("runner", "max_turns"), 1),
        (("runner", "max_turns"), 1000),
        (("runner", "execution_deadline_seconds"), 1),
        (("runner", "execution_deadline_seconds"), 86_400),
        (("launch", "resources", "cpu_millicores"), 1),
        (("launch", "resources", "cpu_millicores"), 64_000),
        (("launch", "resources", "memory_mib"), 1),
        (("launch", "resources", "memory_mib"), 1_048_576),
    ],
)
def test_integer_bounds_are_inclusive_at_both_edges(path, value):
    profile = _with(path, value)
    assert _parse(profile).as_dict() is not None


@pytest.mark.parametrize(
    "path,value",
    [
        (("runner", "budget", "max_output_tokens_per_run"), 0),
        (("runner", "budget", "max_output_tokens_per_run"), 1_000_001),
        (("runner", "budget", "max_output_tokens_per_run"), -1),
        (("runner", "max_turns"), 0),
        (("runner", "max_turns"), 1001),
        (("runner", "execution_deadline_seconds"), 0),
        (("runner", "execution_deadline_seconds"), 86_401),
        (("launch", "resources", "cpu_millicores"), 0),
        (("launch", "resources", "cpu_millicores"), 64_001),
        (("launch", "resources", "memory_mib"), 0),
        (("launch", "resources", "memory_mib"), 1_048_577),
    ],
)
def test_integer_bounds_refuse_one_past_each_edge(path, value):
    _refused(_with(path, value))


@pytest.mark.parametrize(
    "path", [("runner", "max_turns"), ("runner", "budget", "max_output_tokens_per_run")]
)
def test_integers_refuse_booleans_and_floats(path):
    _refused(_with(path, True))
    _refused(_with(path, 8.0))


@pytest.mark.parametrize(
    "generation,accepted",
    [
        ("1", True),
        ("2", True),
        ("1111111111111111111", True),
        ("9223372036854775807", True),
        ("0", False),
        ("01", False),
        ("019", False),
        ("11111111111111111111", False),
        ("9223372036854775808", False),
        ("-1", False),
    ],
)
def test_credential_generation_grammar_and_ceiling(generation, accepted):
    profile = _with(("runner", "model_credential_ref", "generation"), generation)
    if accepted:
        assert _parse(profile).as_dict() is not None
    else:
        _refused(profile)


def test_credential_generation_must_be_a_string():
    _refused(_with(("runner", "model_credential_ref", "generation"), 1))


@pytest.mark.parametrize(
    "credential_path",
    [
        ("runner", "model_credential_ref"),
        ("bindings", "history_signing_credential_ref"),
    ],
)
def test_credential_reference_object_shape(credential_path):
    profile = _profile()
    target = profile
    for key in credential_path[:-1]:
        target = target[key]
    target[credential_path[-1]] = {
        "id": "credential/example-model",
        "generation": "1",
        "extra": "x",
    }
    _refused(profile)

    profile = _profile()
    target = profile
    for key in credential_path[:-1]:
        target = target[key]
    target[credential_path[-1]] = {"id": "credential/example-model"}
    _refused(profile)


@pytest.mark.parametrize(
    "credential_id,accepted",
    [
        ("a", True),
        ("9x", True),
        ("a._:/@+-", True),
        ("a" * 256, True),
        ("a" * 257, False),
        ("-x", False),
        (".x", False),
        ("/x", False),
        ("a b", False),
        ("cré", False),
        ("", False),
    ],
)
def test_credential_id_opaque_reference_grammar(credential_id, accepted):
    profile = _with(("runner", "model_credential_ref", "id"), credential_id)
    if accepted:
        assert _parse(profile).as_dict() is not None
    else:
        _refused(profile)


def test_model_and_history_credentials_must_differ():
    profile = _profile()
    profile["bindings"]["history_signing_credential_ref"] = dict(
        profile["runner"]["model_credential_ref"]
    )
    _refused(profile)

    profile = _profile()
    profile["bindings"]["history_signing_credential_ref"] = {
        "id": profile["runner"]["model_credential_ref"]["id"],
        "generation": "2",
    }
    assert _parse(profile).as_dict() is not None


@pytest.mark.parametrize(
    "path",
    [("runner", "model"), ("runner", "reviewer_model")],
)
def test_opaque_names_refuse_empty_whitespace_controls_and_unicode(path):
    for bad in ("", " ", "   ", "\t", "\x1f", "x\ty", "é", "a" * 257):
        _refused(_with(path, bad))


def test_opaque_name_length_boundary_and_charset():
    assert _parse(_with(("runner", "model"), "a" * 256)).as_dict() is not None
    assert _parse(_with(("runner", "model"), "9x")).as_dict() is not None
    _refused(_with(("runner", "model"), "_x"))


def test_launch_identity_text_rules():
    # 256 is the ceiling; 257 is over it.
    assert _parse(_with(("launch", "substrate", "launch_identity"), "a" * 256)).as_dict()
    _refused(_with(("launch", "substrate", "launch_identity"), "a" * 257))
    # Whitespace-only is refused; surrounding whitespace is not stripped away.
    _refused(_with(("launch", "substrate", "launch_identity"), "   "))
    profile = _with(("launch", "substrate", "launch_identity"), " launch ")
    assert _parse(profile).as_dict()["launch"]["substrate"]["launch_identity"] == " launch "
    # Below 0x20 is a control; 0x7f is not.
    _refused(_with(("launch", "substrate", "launch_identity"), "a\tb"))
    _refused(_with(("launch", "substrate", "launch_identity"), "a\x1fb"))
    assert _parse(_with(("launch", "substrate", "launch_identity"), "a\x7fb")).as_dict()


@pytest.mark.parametrize(
    "url",
    [
        "https://example.com",
        "https://a",
        "https://a-b.example.com",
        "https://model.example.com:1",
        "https://model.example.com:443",
        "https://model.example.com:65535",
        "https://127.0.0.1",
        "https://[::1]",
        "https://[fe80::1]",
        "https://" + "a" * 63 + ".com",
    ],
)
def test_url_accepts_canonical_https_shapes(url):
    for path in (
        ("runner", "model_base_url"),
        ("bindings", "runner_facing_api_base_url"),
    ):
        profile = _with(path, url)
        assert _parse(profile).as_dict() is not None


@pytest.mark.parametrize(
    "url",
    [
        "http://model.example.com",
        "ftp://model.example.com",
        "https://",
        "https:///path",
        "https://user@example.com",
        "https://@example.com",
        "https://user:password@example.com",
        "https://user:@example.com",
        "https://:password@example.com",
        "https://model.example.com/path",
        "https://model.example.com/",
        "https://model.example.com?tenant=1",
        "https://model.example.com#frag",
        "https://model.example.com\\path",
        "https://MODEL.example.com",
        "https://model.example.com:0",
        "https://model.example.com:65536",
        "https://model.example.com:bad",
        "https://model.example.com:1:2",
        "https://model.example.com.",
        "https://.model.example.com",
        "https://model..example.com",
        "https://model-.example.com",
        "https://-model.example.com",
        "https://model_example.com",
        "https://" + "a" * 64 + ".com",
        "https://[0:0:0:0:0:0:0:1]",
        "https://[FE80::1]",
        "https://mödel.example.com",
    ],
)
def test_url_refuses_non_canonical_https_shapes(url):
    for path in (
        ("runner", "model_base_url"),
        ("bindings", "runner_facing_api_base_url"),
    ):
        _refused(_with(path, url))


def test_url_length_ceiling_is_2048():
    labels = ["a" * 63] * 31 + ["a" * 56]
    exact = "https://" + ".".join(labels)
    assert len(exact) == 2048
    assert _parse(_with(("runner", "model_base_url"), exact)).as_dict() is not None

    over = "https://" + ".".join(labels[:-1] + ["a" * 57])
    assert len(over) == 2049
    _refused(_with(("runner", "model_base_url"), over))


@pytest.mark.parametrize(
    "path", [("launch", "runner_image_digest"), ("launch", "fetch_image_digest")]
)
def test_image_digest_grammar(path):
    assert _parse(_with(path, "sha256:" + "0" * 64)).as_dict() is not None
    for bad in (
        "sha256:" + "A" * 64,
        "sha512:" + "a" * 64,
        "sha256:" + "a" * 63,
        "sha256:" + "a" * 65,
        "a" * 64,
        "sha256:" + "g" * 64,
    ):
        _refused(_with(path, bad))


def test_launch_config_sha256_must_be_lowercase_hex_64():
    path = ("launch", "substrate", "launch_config_sha256")
    assert _parse(_with(path, "0" * 64)).as_dict() is not None
    for bad in ("A" * 64, "2" * 63, "2" * 65, "2" * 63 + "g"):
        _refused(_with(path, bad))


@pytest.mark.parametrize(
    "path",
    [
        ("launch", "init_image_digests"),
        ("bindings", "qualified_connectors"),
    ],
)
def test_first_profile_requires_empty_closed_lists(path):
    assert _parse(_with(path, [])).as_dict() is not None
    for bad in (
        ["sha256:" + "a" * 64],
        [{"id": "connector/example"}],
        "[]",
        None,
        {},
    ):
        _refused(_with(path, bad))


def test_substrate_kind_and_identity():
    assert _parse(_with(("launch", "substrate", "kind"), "kubernetes")).as_dict() is not None
    assert _parse(_with(("launch", "substrate", "kind"), "docker")).as_dict() is not None
    for bad in ("Docker", "Kubernetes", "podman", "k8s", ""):
        _refused(_with(("launch", "substrate", "kind"), bad))

    for bad in (AUTHORITY.upper(), AUTHORITY.replace("-", ""), "nope", 1):
        _refused(_with(("launch", "substrate", "authority_domain_id"), bad))


@pytest.mark.parametrize(
    "path",
    [
        ("policy", "tool_access"),
        ("policy", "lifecycle_hooks"),
        ("runner", "harness"),
        ("runner", "thinking"),
        ("runner", "api_backend"),
        ("runner", "model_env_key"),
        ("runner", "plugin_dir"),
        ("runner", "fake_model"),
        ("runner", "false_completion_check"),
        ("launch", "substrate", "launch_identity"),
        ("launch", "substrate", "launch_config_sha256"),
        ("launch", "resources", "cpu_millicores"),
        ("bindings", "qualified_connectors"),
        ("runner", "budget", "max_usd_per_day"),
        ("schema_version",),
    ],
)
def test_closed_objects_refuse_removed_keys(path):
    profile = _profile()
    target = profile
    for key in path[:-1]:
        target = target[key]
    del target[path[-1]]
    _refused(profile)


@pytest.mark.parametrize(
    "path",
    [
        ("policy",),
        ("runner",),
        ("launch",),
        ("bindings",),
        ("launch", "substrate"),
        ("launch", "resources"),
        ("runner", "budget"),
        ("runner", "model_credential_ref"),
    ],
)
def test_closed_objects_refuse_added_keys(path):
    profile = _profile()
    target = profile
    for key in path:
        target = target[key]
    target["unexpected"] = "x"
    _refused(profile)


def test_top_level_and_nested_objects_must_be_mappings():
    manifest = _manifest(_profile())
    for key in ("runner", "policy", "launch", "bindings"):
        _refused(_with((key,), []), manifest)
    _refused(_with(("launch", "substrate"), "docker"), manifest)
    _refused(_with(("launch", "resources"), "large"), manifest)


def test_policy_flags_are_all_false_booleans():
    for key in (
        "lifecycle_hooks",
        "memory",
        "workspace",
        "attachments",
        "approvals",
        "behavior_packs",
    ):
        _refused(_with(("policy", key), True))
        _refused(_with(("policy", key), 0))
        _refused(_with(("policy", key), 1))
    assert _parse(_profile()).as_dict()["policy"]["tool_access"] == "read-only"
    for bad in ("full", "Read-only", "read_only", "", None):
        _refused(_with(("policy", "tool_access"), bad))


@pytest.mark.parametrize(
    "path,value",
    [
        (("runner", "harness"), "Claude-Agent-SDK"),
        (("runner", "harness"), "claude-agent-sdk "),
        (("runner", "harness"), "openai-agents"),
        (("runner", "thinking"), "Disabled"),
        (("runner", "thinking"), "low"),
        (("runner", "thinking"), "on"),
        (("runner", "api_backend"), "responses"),
        (("runner", "api_backend"), "Messages"),
        (("runner", "model_env_key"), "anthropic_api_key"),
        (("runner", "model_env_key"), "OPENAI_API_KEY"),
        (("runner", "plugin_dir"), "/bundles/current/"),
        (("runner", "plugin_dir"), "bundles/current"),
        (("runner", "plugin_dir"), "/tmp/other"),
        (("runner", "false_completion_check"), True),
        (("runner", "false_completion_check"), 0),
        (("runner", "false_completion_check"), 1),
        (("runner", "fake_model"), True),
        (("runner", "fake_model"), 0),
        (("runner", "fake_model"), 1),
    ],
)
def test_fixed_runner_constants_and_false_flags(path, value):
    _refused(_with(path, value))


def test_false_flags_accept_only_boolean_false():
    profile = _profile()
    assert _parse(profile).as_dict()["runner"]["false_completion_check"] is False
    assert _parse(profile).as_dict()["runner"]["fake_model"] is False


@pytest.mark.parametrize(
    "change",
    [
        {"execution_config_digest": "0" * 64},
        {"execution_config_digest": hashlib.sha256(b"other").hexdigest()},
        {"runner_image_digest": "sha256:" + "0" * 64},
        {"substrate": {"kind": "kubernetes"}},
        {"substrate": {"kind": "docker", "launch_identity": "launch/other"}},
    ],
)
def test_manifest_tuple_disagreement_is_refused(change):
    profile = _profile()
    _refused(profile, _manifest(profile, **change))


def test_uppercase_manifest_digest_disagrees():
    profile = _profile()
    digest = hashlib.sha256(_canonical(profile)).hexdigest()
    _refused(profile, _manifest(profile, execution_config_digest=digest.upper()))


def test_manifest_must_expose_a_mapping_via_as_dict():
    profile = _profile()
    assert _parse(profile, _manifest(profile)).as_dict() == profile
    for manifest in (
        _Manifest(None),
        _Manifest([]),
        _Manifest("value"),
        _Manifest({}),
        object(),
    ):
        _refused(profile, manifest)


def test_manifest_missing_any_bound_key_is_refused():
    profile = _profile()
    good = _manifest_value(profile)
    for key in ("runner_image_digest", "substrate", "execution_config_digest"):
        remaining = {k: v for k, v in good.items() if k != key}
        _refused(profile, _Manifest(remaining))


class _RaisingManifest:
    def __init__(self, error: Exception) -> None:
        self._error = error

    def as_dict(self) -> object:
        raise self._error


@pytest.mark.parametrize(
    "error",
    [
        AttributeError("x"),
        KeyError("x"),
        TypeError("x"),
        ValueError("x"),
    ],
)
def test_manifest_access_errors_become_the_redacted_invalid_signal(error):
    profile = _profile()
    with pytest.raises(product.ExecutionConfigInvalid) as caught:
        product.parse_execution_config(_canonical(profile), manifest=_RaisingManifest(error))
    assert str(caught.value) == "protected execution configuration is invalid"
    assert caught.value.__cause__ is None


@pytest.mark.parametrize(
    "raw",
    [
        b"[]",
        b'"text"',
        b"1",
        b"null",
        b"true",
        b'{"schema_version":1}',
        b"not json",
        b"{",
        b"\xff",
        b'{"schema_version":NaN}',
        b'{"schema_version":Infinity}',
        b'{"schema_version":-Infinity}',
    ],
)
def test_json_grammar_refuses_anything_but_a_closed_object(raw):
    profile = _profile()
    with pytest.raises(product.ExecutionConfigInvalid):
        product.parse_execution_config(raw, manifest=_manifest(profile))


def test_duplicate_keys_at_any_depth_are_refused():
    profile = _profile()
    raw = _canonical(profile)
    top = b'{"schema_version":1,"agent_id":"' + AGENT.encode() + b'","agent_id":"x"'
    duplicated_top = top + raw[len(b'{"schema_version":1,"agent_id":"' + AGENT.encode() + b'"') :]
    with pytest.raises(product.ExecutionConfigInvalid):
        product.parse_execution_config(duplicated_top, manifest=_manifest(profile))

    duplicated_nested = raw.replace(b'"max_turns":8', b'"max_turns":8,"max_turns":8')
    with pytest.raises(product.ExecutionConfigInvalid):
        product.parse_execution_config(duplicated_nested, manifest=_manifest(profile))


def test_float_literals_are_refused_before_validation():
    profile = _profile()
    raw = _canonical(profile).replace(b'"max_turns":8', b'"max_turns":8.0')
    with pytest.raises(product.ExecutionConfigInvalid):
        product.parse_execution_config(raw, manifest=_manifest(profile))


def test_deep_nesting_is_an_invalid_config_not_a_recursion_error():
    raw = b"[" * 10_000 + b"]" * 10_000
    with pytest.raises(product.ExecutionConfigInvalid):
        product.parse_execution_config(raw, manifest=_Manifest({}))


def test_canonical_bytes_are_sorted_compact_ascii_and_digest_matches():
    profile = _with(("launch", "substrate", "launch_identity"), "launch/é")
    parsed = _parse(profile)
    expected = _canonical(profile)
    assert parsed.canonical_bytes == expected
    assert parsed.canonical_bytes.startswith(b'{"agent_id":')
    assert b" " not in parsed.canonical_bytes
    assert b'","' in parsed.canonical_bytes
    assert b"\\u00e9" in parsed.canonical_bytes
    assert all(byte < 0x80 for byte in parsed.canonical_bytes)
    assert parsed.canonical_bytes.decode("ascii") == json.dumps(
        profile, sort_keys=True, separators=(",", ":"), ensure_ascii=True, allow_nan=False
    )
    assert parsed.digest == hashlib.sha256(expected).hexdigest()
    assert parsed.as_dict() == profile


def test_config_object_copies_out_and_hides_content():
    payload = b'{"a":1}'
    config = product.ProtectedExecutionConfig(payload)
    assert config.canonical_bytes == payload
    assert config.digest == hashlib.sha256(payload).hexdigest()
    assert config.as_dict() == {"a": 1}
    assert config.as_dict() is not config.as_dict()
    assert repr(config) == object.__repr__(config)
    assert "_canonical_bytes" not in repr(config)
    assert type(config).__slots__ == ("_canonical_bytes",)
    with pytest.raises((FrozenInstanceError, AttributeError, TypeError)):
        config._canonical_bytes = b"changed"


def test_parse_result_does_not_echo_input_values_in_refusals():
    profile = _with(("runner", "model"), "")
    error = _refused(profile)
    assert "example-model" not in str(error)
    assert "example-model" not in repr(error)
