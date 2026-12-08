"""Mutation tests for protected launch record validation and encoding."""

from __future__ import annotations

import hashlib
import importlib
import json
from dataclasses import FrozenInstanceError, replace
from typing import Any

import pytest
from aci_protocol import Event, QueuedTurn
from aci_protocol.turn import TurnSource
from curie_protected_hooks.admission_records import (
    execution_session_key,
    parse_envelope,
    parse_intent,
)
from curie_protected_hooks.authority_records import (
    parse_manifest,
    parse_qualification,
)
from curie_protected_hooks.worker_verification import Dispatchable

LAUNCH = "77777777-7777-4777-8777-777777777777"
OTHER_LAUNCH = "99999999-9999-4999-8999-999999999999"
RUNTIME = "33333333-3333-4333-8333-333333333333"
OTHER_RUNTIME = "33333333-3333-4333-8333-333333333334"
QUALIFICATION = "44444444-4444-4444-8444-444444444444"
UID = "88888888-8888-4888-8888-888888888888"
EVENT = "event/example"
STREAM = "1000-0"
CONVERSATION = "conversation/example"
PAYLOAD = '{ "text" : "anonymous\\u0020prompt" }\n'
PRINCIPAL = "worker/example"
CAPABILITY = "A" * 43


def product():
    name = "curie_worker.protected_launch_records"
    assert importlib.util.find_spec(name) is not None, "launch record codec is absent"
    return importlib.import_module(name)


def canonical(value: object) -> bytes:
    return json.dumps(
        value, sort_keys=True, separators=(",", ":"), ensure_ascii=True, allow_nan=False
    ).encode("ascii")


def assert_refused(call) -> None:
    """The module refuses with its one fixed, payload-free error."""
    p = product()
    with pytest.raises(p.LaunchRecordInvalid) as caught:
        call()
    assert type(caught.value) is p.LaunchRecordInvalid
    assert str(caught.value) == "Invalid protected launch record"
    assert caught.value.args == ("Invalid protected launch record",)


def assert_value_error(call) -> None:
    """A private primitive raises a ValueError subclass; the decorator wraps it.

    Calling the primitives directly bypasses ``safe_validation``, so the raw
    ``LaunchRecordInvalid``/``AuthorityRecordInvalid`` (both ValueError) or the
    underlying codec ``ValueError`` surfaces here. The public parsers are what
    convert every one of these to the fixed refusal.
    """
    with pytest.raises(ValueError):
        call()


# --- fixtures ---------------------------------------------------------------


def manifest_value() -> dict[str, Any]:
    return {
        "schema_version": 1,
        "runtime_id": RUNTIME,
        "runtime_generation": "1",
        "broker_identity": {
            "instance_id": "11111111-1111-4111-8111-111111111111",
            "endpoint": {"host": "broker.example.com", "port": 6380},
            "tls_server_name": "broker.example.com",
            "tls_spki_sha256": "a" * 64,
            "run_id": "b" * 40,
            "database": 0,
        },
        "worker_image_digest": "sha256:" + "d" * 64,
        "runner_image_digest": "sha256:" + "e" * 64,
        "bundle_digest": {"sha256": "f" * 64, "object_identity": "bundle/example-v1"},
        "execution_config_digest": "1" * 64,
        "qualification_id": QUALIFICATION,
        "substrate": {
            "kind": "docker",
            "authority_domain_id": "55555555-5555-4555-8555-555555555555",
            "launch_identity": "launch/example-v1",
            "launch_config_sha256": "2" * 64,
        },
        "guard_identity": {
            "control_id": "22222222-2222-4222-8222-222222222222",
            "revision": "1",
            "config_sha256": "c" * 64,
        },
        "credential_refs": {
            role: {"id": "credential/example-" + role, "generation": "1"}
            for role in ("enqueue", "worker", "verifier")
        },
    }


def turn_value(source: TurnSource = TurnSource.WEBHOOK) -> QueuedTurn:
    return QueuedTurn.model_validate(
        {
            "event_id": EVENT,
            "conversation_id": CONVERSATION,
            "author": "hook/example",
            "text": "anonymous prompt",
            "received_at": "2026-10-03T00:00:00Z",
            "source": source,
            "attachments": [],
            "hook_run": None,
            "tool_access": "read-only",
            "reply_handle": {
                "kind": "slack",
                "channel": "channel/example",
                "placeholder": None,
                "adapter": "acme-bot",
                "identity": None,
                "endpoint": None,
            },
        }
    )


def delivery_value(
    manifest,
    *,
    source: TurnSource = TurnSource.WEBHOOK,
    envelope_changes: dict[str, Any] | None = None,
    intent_changes: dict[str, Any] | None = None,
    payload: str | None = None,
    source_fields: tuple[tuple[str, str], ...] | None = None,
) -> Dispatchable:
    turn = turn_value(source)
    body = payload if payload is not None else turn.model_dump_json(indent=2) + "\n"
    envelope: dict[str, Any] = {
        "schema_version": 1,
        "event_id": EVENT,
        "source_revision": "1",
        "runtime_id": RUNTIME,
        "runtime_generation": "1",
        "manifest_digest": manifest.digest,
        "qualification_id": QUALIFICATION,
        "runner_image_digest": "sha256:" + "e" * 64,
        "bundle_digest": "f" * 64,
        "execution_config_digest": "1" * 64,
        "logical_conversation_key": CONVERSATION,
        "execution_session_key": execution_session_key(RUNTIME, "1", CONVERSATION),
        "payload_sha256": hashlib.sha256(body.encode()).hexdigest(),
    }
    envelope.update(envelope_changes or {})
    intent: dict[str, Any] = {
        "schema_version": 1,
        "identity": {
            "agent_id": "11111111-1111-4111-8111-111111111111",
            "hook": "incident",
            "delivery_id": "delivery/example",
        },
        "requested_tool_access": None,
        "effective_tool_access": "read-only",
        "request_body_sha256": "a" * 64,
        "source_generation": "1",
        "source_operation_id": "22222222-2222-4222-8222-222222222222",
        "policy_fingerprint": "c" * 64,
        "manifest_digest": manifest.digest,
        "runtime_id": RUNTIME,
        "runtime_generation": "1",
        "qualification_id": QUALIFICATION,
        "event_id": EVENT,
        "conversation_id": CONVERSATION,
        "payload_sha256": envelope["payload_sha256"],
        "envelope_sha256": hashlib.sha256(canonical(envelope)).hexdigest(),
        "reserved_stream_id": STREAM,
        "created_at_ms": "1000",
        "deadline_ms": "301000",
    }
    intent.update(intent_changes or {})
    fields = source_fields or (
        ("payload", body),
        ("protected_envelope", canonical(envelope).decode()),
    )
    return Dispatchable(
        turn, parse_envelope(canonical(envelope)), parse_intent(canonical(intent)), fields
    )


def request_value(**changes: Any) -> dict[str, Any]:
    value = {
        "schema_version": 1,
        "request_id": LAUNCH,
        "runtime_id": RUNTIME,
        "runtime_generation": "1",
        "manifest_digest": "a" * 64,
        "event_id": EVENT,
        "committed_stream_id": STREAM,
        "payload_sha256": "a" * 64,
        "execution_session_key": "protected:" + RUNTIME + ":1:" + "b" * 64,
        "source_fields": {"payload": PAYLOAD, "protected_envelope": "{}"},
    }
    value.update(changes)
    return value


def bound() -> tuple[dict[str, Any], Dispatchable, Any]:
    manifest = parse_manifest(canonical(manifest_value()))
    delivery = delivery_value(manifest)
    envelope = delivery.envelope.as_dict()
    request = request_value(
        manifest_digest=manifest.digest,
        payload_sha256=envelope["payload_sha256"],
        event_id=envelope["event_id"],
        execution_session_key=envelope["execution_session_key"],
        source_fields=dict(delivery.source_fields),
    )
    return request, delivery, manifest


def receipt_value(**changes: Any) -> dict[str, Any]:
    manifest = parse_manifest(canonical(manifest_value()))
    m = manifest.as_dict()
    value = {
        "schema_version": 1,
        "launch_id": LAUNCH,
        "authority_domain_id": m["substrate"]["authority_domain_id"],
        "runtime_id": RUNTIME,
        "runtime_generation": "1",
        "manifest_digest": manifest.digest,
        "qualification_id": QUALIFICATION,
        "qualification_generation": "1",
        "execution_config_digest": m["execution_config_digest"],
        "measurement_ref": "sha256:" + "c" * 64,
        "launch_identity": m["substrate"]["launch_identity"],
        "projection_sha256": "d" * 64,
        "guard_identity": dict(m["guard_identity"]),
        "event_id": EVENT,
        "committed_stream_id": STREAM,
        "payload_sha256": "a" * 64,
        "execution_session_key": "protected:" + RUNTIME + ":1:" + "b" * 64,
        "workload": {
            "namespace": "acme-runtime",
            "pod_name": "acme-pod",
            "pod_uid": UID,
            "container_id": "containerd://example",
            "started_at": "2026-10-12T00:00:00Z",
            "node_uid": UID,
            "service_name": "acme-service",
            "service_uid": UID,
        },
        "assignment": {
            "secret_name": "acme-secret",
            "secret_uid": UID,
            "secret_resource_version": "10",
            "immutable": True,
            "runner_token_key": "runner-token",
            "runner_token_sha256": "f" * 64,
            "history_token_key": "history-token",
            "history_binding_sha256": "0" * 64,
            "history_signing_credential_ref": {
                "id": "credential/example-history",
                "generation": "1",
            },
            "history_expires_at_ms": "300000",
            "model_key": "model-credential",
            "model_credential_ref": {"id": "credential/example-model", "generation": "1"},
        },
        "platform": {
            "os": "linux",
            "architecture": "amd64",
            "variant": None,
            "runtime_profile": "runtime/example",
            "pinned_image_reference": "registry.example.com/acme-runner@sha256:" + "e" * 64,
            "oci_digest": "sha256:" + "e" * 64,
            "observed_image_id": "containerd://sha256:" + "e" * 64,
            "image_config_id": "sha256:" + "1" * 64,
        },
        "route": {
            "kind": "mediator-v1",
            "launch_id": LAUNCH,
            "worker_principal_id": PRINCIPAL,
        },
    }
    value.update(changes)
    return value


def success_value() -> dict[str, Any]:
    return {
        "schema_version": 1,
        "launch_id": LAUNCH,
        "receipt_revision": "1",
        "state": "idle",
        "receipt": receipt_value(),
        "control_capability": CAPABILITY,
    }


def pending_value() -> dict[str, Any]:
    return {
        "schema_version": 1,
        "launch_id": LAUNCH,
        "receipt_revision": "1",
        "state": "preparing",
        "receipt": None,
        "control_capability": CAPABILITY,
    }


def observation_value(state: str = "running") -> dict[str, Any]:
    return {
        "schema_version": 1,
        "launch_id": LAUNCH,
        "receipt_revision": "1",
        "state": state,
        "receipt": None,
    }


# --- error surface and decorator -------------------------------------------


def test_pattern_is_ascii_and_anchored_fullmatch():
    p = product()
    p._pattern("b", "b")
    assert_refused(lambda: p._pattern("xab", "b"))
    assert_refused(lambda: p._pattern("b\n", "b"))
    # Non-ASCII does not satisfy \w under re.ASCII.
    assert_refused(lambda: p._pattern("é", r"\w"))
    assert_refused(lambda: p._pattern(1, r"\d"))


def test_safe_validation_passes_other_exceptions_and_preserves_metadata():
    p = product()

    class Custom(ValueError):
        pass

    def explode() -> None:
        raise RuntimeError("propagate-me")

    guarded = p.safe_validation(Custom)(explode)
    assert guarded.__name__ == "explode"
    with pytest.raises(RuntimeError, match="propagate-me"):
        guarded()


# --- text / pattern / scalar primitives ------------------------------------


def test_text_default_limit_is_2048_utf8_bytes():
    p = product()
    p._text("x" * 2048)
    assert_refused(lambda: p._text("x" * 2049))
    # 1024 two-byte chars is exactly 2048 bytes; 1025 crosses the limit.
    p._text("é" * 1024)
    assert_refused(lambda: p._text("é" * 1025))


# --- grammar branches -------------------------------------------------------


def test_constraint_object_branch_requires_exact_keys():
    p = product()
    p._constraint({"a": 1}, {"a": "version"})
    assert_refused(lambda: p._constraint({"a": 1, "b": 2}, {"a": "version"}))
    assert_refused(lambda: p._constraint({}, {"a": "version"}))
    assert_refused(lambda: p._constraint([], {"a": "version"}))


def test_constraint_stream_checks_shape_and_ceiling():
    p = product()
    p._constraint("1-1", "stream")
    p._constraint(f"0-{2**64 - 1}", "stream")
    for bad in ("0-0", f"0-{2**64}", "01-1", "1", "1-01", "-1-1"):
        assert_refused(lambda value=bad: p._constraint(value, "stream"))


def test_constraint_capability_requires_canonical_base64url_of_32_bytes():
    p = product()
    p._constraint("A" * 43, "capability")
    for bad in ("A" * 42, "A" * 44, "A" * 42 + "B", "A" * 42 + "-", "A" * 42 + "_"):
        assert_refused(lambda value=bad: p._constraint(value, "capability"))


# --- object / pair / decode machinery --------------------------------------


def test_decode_bounds_type_and_constants():
    p = product()
    body = canonical({"a": 1})
    p._decode(body, 16384)
    p._decode(body + b" " * (16384 - len(body)), 16384)
    assert_refused(lambda: p._decode(b"", 16384))
    assert_refused(lambda: p._decode(body + b" " * (16385 - len(body)), 16384))
    assert_refused(lambda: p._decode("body", 16384))
    assert_refused(lambda: p._decode(bytearray(body), 16384))
    assert_value_error(lambda: p._decode(b"[" * 4000, 16384))
    # Past the interpreter recursion depth the raw json reader raises, which the
    # public parsers' decorator turns into the fixed refusal.
    with pytest.raises(RecursionError):
        p._decode(b"[" * 16000, 16384)
    assert_refused(lambda: p.parse_retire_request(b"[" * 16000))
    assert_refused(lambda: p._decode(b'{"a":1,"a":2}', 16384))
    assert_refused(lambda: p._decode(b'{"a":NaN}', 16384))
    assert_refused(lambda: p._decode(b'{"a":Infinity}', 16384))
    assert_value_error(lambda: p._decode(b'{"a":"\xff"}', 16384))
    assert p._decode(b'{"a":1}', len(b'{"a":1}')) == {"a": 1}


def test_canonical_json_is_sorted_ascii_and_compact():
    p = product()
    assert p.canonical_json({"b": 1, "a": "é"}) == b'{"a":"\\u00e9","b":1}'
    assert p.canonical_json({"a": [1, 2]}) == b'{"a":[1,2]}'
    with pytest.raises(ValueError):
        p.canonical_json({"a": float("nan")})


def test_source_fields_requires_the_exact_two_keys_and_limits():
    p = product()
    p._source_fields({"payload": "p", "protected_envelope": "e"})
    p._source_fields({"protected_envelope": "e", "payload": "p"})
    assert_refused(lambda: p._source_fields({"payload": "p"}))
    assert_refused(lambda: p._source_fields({"payload": "p", "protected_envelope": "e", "x": "y"}))
    p._source_fields({"payload": "x" * 262144, "protected_envelope": "e"})
    assert_refused(lambda: p._source_fields({"payload": "x" * 262145, "protected_envelope": "e"}))
    p._source_fields({"payload": "p", "protected_envelope": "x" * 16384})
    assert_refused(lambda: p._source_fields({"payload": "p", "protected_envelope": "x" * 16385}))


def test_event_requires_a_strict_reader_document_under_start_cap():
    p = product()
    base = Event(type="job", text="x", user="u", ts="c", tool_access=None).model_dump(mode="json")
    p._event(base)
    overhead = len(p.canonical_json(dict(base, text="")))
    assert len(p.canonical_json(dict(base, text="x" * (262144 - overhead)))) == 262144
    p._event(dict(base, text="x" * (262144 - overhead)))
    over = dict(base, text="x" * (262145 - overhead))
    assert len(p.canonical_json(over)) == 262145
    assert_refused(lambda: p._event(over))
    assert_refused(lambda: p._event(list(base)))
    assert_value_error(lambda: p._event(dict(base, text=1)))
    # Additive reader fields are tolerated; authority keys are not.
    p._event(dict(base, future_optional_field={"synthetic": True}))
    assert_value_error(lambda: p._event(dict(base, tool_access="unknown-policy")))


# --- record machinery -------------------------------------------------------


def test_capacity_constants_are_exact():
    p = product()
    assert (p._METADATA_CAP, p._LAUNCH_CAP, p._START_CAP) == (16384, 2097152, 262144)
    assert p.LaunchReceipt._maximum == 16384
    assert p.LaunchObservation._maximum == 16384
    assert p.LaunchRequest._maximum == 2097152
    assert p.StartRequest._maximum == 262144


def test_canonical_bytes_are_recomputed_from_parsed_value():
    p = product()
    reordered = (f'{{"operation_id":"{LAUNCH}","schema_version":1}}').encode()
    record = p.parse_retire_request(reordered)
    assert record.canonical_bytes == canonical({"schema_version": 1, "operation_id": LAUNCH})
    assert record.digest == hashlib.sha256(record.canonical_bytes).hexdigest()
    assert len(record.digest) == 64


def test_records_are_frozen_and_repr_hides_bytes():
    p = product()
    record = p.parse_retire_request(canonical({"schema_version": 1, "operation_id": LAUNCH}))
    assert repr(record) == "<RetireRequest>"
    with pytest.raises(FrozenInstanceError):
        record._canonical_bytes = b"other"


# --- grammar: schema tuples and enums --------------------------------------


def test_launch_request_recomputes_execution_crosscheck():
    p = product()
    value = request_value()
    value["runtime_id"] = OTHER_RUNTIME
    assert_refused(lambda: p.parse_launch_request(canonical(value)))
    value = request_value()
    value["runtime_generation"] = "2"
    assert_refused(lambda: p.parse_launch_request(canonical(value)))
    # Consistency lets the cross-check pass.
    value = request_value(
        runtime_id=OTHER_RUNTIME,
        execution_session_key="protected:" + OTHER_RUNTIME + ":1:" + "b" * 64,
    )
    p.parse_launch_request(canonical(value))


def test_receipt_grammar_enforces_the_two_crosschecks_explicitly():
    p = product()
    value = receipt_value()
    value["execution_session_key"] = "protected:" + OTHER_RUNTIME + ":1:" + "b" * 64
    assert_refused(lambda: p.parse_launch_receipt(canonical(value)))
    value = receipt_value()
    value["assignment"]["model_credential_ref"] = dict(
        value["assignment"]["history_signing_credential_ref"]
    )
    assert_refused(lambda: p.parse_launch_receipt(canonical(value)))


def test_observation_accepts_every_state_and_checks_receipt_launch():
    p = product()
    for state in ("preparing", "idle", "waiting", "running", "retiring", "retired", "failed"):
        p.parse_launch_observation(canonical(observation_value(state)))
    assert_refused(lambda: p.parse_launch_observation(canonical(observation_value("bogus"))))
    p.parse_launch_observation(canonical(dict(observation_value(), receipt=receipt_value())))
    assert_refused(
        lambda: p.parse_launch_observation(
            canonical(dict(observation_value(), launch_id=OTHER_LAUNCH, receipt=receipt_value()))
        )
    )
    bad = receipt_value()
    bad["route"]["launch_id"] = OTHER_LAUNCH
    assert_refused(
        lambda: p.parse_launch_observation(canonical(dict(observation_value(), receipt=bad)))
    )


# --- launch request delivery cross-check -----------------------------------


def test_launch_request_delivery_compares_source_fields_ignoring_order():
    p = product()
    request, delivery, manifest = bound()
    reversed_fields = tuple(reversed(delivery.source_fields))
    reordered = replace(delivery, source_fields=reversed_fields)
    p.validate_launch_request_delivery(
        p.parse_launch_request(canonical(request)), delivery=reordered, manifest=manifest
    )
    assert_refused(
        lambda: p.validate_launch_request_delivery(
            p.parse_launch_request(canonical(request)),
            delivery=replace(delivery, source_fields=(("payload", "other"), reversed_fields[1])),
            manifest=manifest,
        )
    )


@pytest.mark.parametrize(
    "field,value",
    [
        ("manifest_digest", "0" * 64),
        ("event_id", "event/other"),
    ],
)
def test_launch_request_delivery_refuses_each_envelope_manifest_field(field, value):
    p = product()
    request, delivery, manifest = bound()
    envelope = delivery.envelope.as_dict()
    envelope[field] = value
    mutated = delivery_value(
        manifest,
        envelope_changes={field: value},
    )
    request = request_value(
        manifest_digest=manifest.digest,
        payload_sha256=envelope["payload_sha256"],
        event_id=envelope["event_id"],
        execution_session_key=envelope["execution_session_key"],
        source_fields=dict(mutated.source_fields),
    )
    assert_refused(
        lambda: p.validate_launch_request_delivery(
            p.parse_launch_request(canonical(request)),
            delivery=mutated,
            manifest=manifest,
        )
    )


def test_launch_request_delivery_refuses_a_different_reserved_stream():
    p = product()
    request, delivery, manifest = bound()
    moved = delivery_value(manifest, intent_changes={"reserved_stream_id": "2000-0"})
    request = request_value(
        manifest_digest=manifest.digest,
        payload_sha256=moved.envelope.as_dict()["payload_sha256"],
        execution_session_key=moved.envelope.as_dict()["execution_session_key"],
        source_fields=dict(moved.source_fields),
    )
    assert_refused(
        lambda: p.validate_launch_request_delivery(
            p.parse_launch_request(canonical(request)), delivery=moved, manifest=manifest
        )
    )


def test_launch_request_delivery_refuses_a_manifest_runtime_mismatch():
    p = product()
    manifest = parse_manifest(canonical(dict(manifest_value(), runtime_id=OTHER_RUNTIME)))
    delivery = delivery_value(manifest)
    envelope = delivery.envelope.as_dict()
    request = request_value(
        manifest_digest=manifest.digest,
        payload_sha256=envelope["payload_sha256"],
        event_id=envelope["event_id"],
        execution_session_key=envelope["execution_session_key"],
        source_fields=dict(delivery.source_fields),
    )
    assert_refused(
        lambda: p.validate_launch_request_delivery(
            p.parse_launch_request(canonical(request)), delivery=delivery, manifest=manifest
        )
    )


# --- receipt binding --------------------------------------------------------


def binding_inputs():
    from .test_protected_kubernetes_projection import binding_vectors

    p = product()
    value, execution, manifest, measurement, row = binding_vectors()
    projection = importlib.import_module(
        "curie_worker.protected_kubernetes_projection"
    ).parse_projection(canonical(value))
    m = manifest.as_dict()
    qualification = parse_qualification(
        canonical(
            {
                "schema_version": 1,
                "qualification_id": m["qualification_id"],
                "qualification_generation": "1",
                "runtime_id": m["runtime_id"],
                "runtime_generation": m["runtime_generation"],
                "manifest_digest": manifest.digest,
                "broker_identity": m["broker_identity"],
                "execution_config_digest": execution.digest,
                "guard_identity": m["guard_identity"],
                "measurement_record_id": "sha256:" + measurement.digest,
            }
        )
    )
    request = p.parse_launch_request(canonical(request_value(manifest_digest=manifest.digest)))
    receipt = receipt_value(
        manifest_digest=manifest.digest,
        execution_config_digest=execution.digest,
        measurement_ref="sha256:" + measurement.digest,
        projection_sha256=projection.digest,
        guard_identity=dict(m["guard_identity"]),
        platform=row,
        authority_domain_id=m["substrate"]["authority_domain_id"],
        launch_identity=m["substrate"]["launch_identity"],
    )
    return receipt, request, manifest, qualification, projection, execution, measurement


def call_binding(binding, receipt: dict[str, Any], principal: str = PRINCIPAL):
    p = product()
    _, request, manifest, qualification, projection, execution, measurement = binding
    return p.validate_launch_receipt_binding(
        p.parse_launch_receipt(canonical(receipt)),
        request=request,
        manifest=manifest,
        qualification=qualification,
        projection=projection,
        execution=execution,
        measurement=measurement,
        worker_principal_id=principal,
    )


def test_receipt_binding_accepts_the_selected_tuple_and_rejects_principal():
    binding = binding_inputs()
    call_binding(binding, binding[0])
    assert_refused(lambda: call_binding(binding, binding[0], principal="worker/other"))
    assert_refused(lambda: call_binding(binding, binding[0], principal="-bad"))


@pytest.mark.parametrize(
    "mutate",
    [
        lambda r: r.update(event_id="event/other"),
        lambda r: r.update(payload_sha256="0" * 64),
        lambda r: r["guard_identity"].update(revision="2"),
        lambda r: r.update(qualification_generation="2"),
        lambda r: r.update(measurement_ref="sha256:" + "0" * 64),
        lambda r: r.update(projection_sha256="0" * 64),
        lambda r: r.update(authority_domain_id=OTHER_LAUNCH),
        lambda r: r["workload"].update(namespace="other"),
        lambda r: r["route"].update(worker_principal_id="worker/other"),
        lambda r: r.update(platform=dict(r["platform"], os="windows")),
    ],
)
def test_receipt_binding_refuses_each_selected_identity(mutate):
    binding = binding_inputs()
    receipt = json.loads(json.dumps(binding[0]))
    mutate(receipt)
    assert_refused(lambda: call_binding(binding, receipt))


# --- value objects ----------------------------------------------------------


def test_worker_launch_capability_validates_each_field_and_hides_capability():
    p = product()
    capability = p.WorkerLaunchCapability(
        origin="https://broker.example.com",
        launch_id=LAUNCH,
        worker_principal_id=PRINCIPAL,
        control_capability=CAPABILITY,
    )
    assert "A" * 10 not in repr(capability)
    # repr=False hides the whole dataclass repr, so no field leaks through it.
    assert "broker.example.com" not in repr(capability)
    assert "worker/example" not in repr(capability)
    for bad in (
        {"origin": ""},
        {"origin": "x" * 2049},
        {"launch_id": "not-a-uuid"},
        {"worker_principal_id": "-bad"},
        {"control_capability": "A" * 42},
        {"control_capability": "A" * 42 + "B"},
    ):
        fields = {
            "origin": "https://broker.example.com",
            "launch_id": LAUNCH,
            "worker_principal_id": PRINCIPAL,
            "control_capability": CAPABILITY,
        }
        fields.update(bad)
        assert_refused(lambda fields=fields: p.WorkerLaunchCapability(**fields))


def test_issuer_pod_binding_validates_dns_and_scalars_and_hides_token():
    p = product()
    fields = {
        "namespace": "acme-runtime",
        "pod_name": "acme-pod",
        "pod_uid": UID,
        "service_name": "acme-service",
        "service_uid": UID,
        "runner_url": "https://runner.example.com",
        "runner_token": "token-example",
    }
    binding = p.IssuerPodBinding(**fields)
    assert "token-example" not in repr(binding)
    for key, bad in (
        ("namespace", "Acme"),
        ("pod_name", "-pod"),
        ("service_name", "svc.example"),
        ("pod_uid", "not-a-uuid"),
        ("service_uid", "not-a-uuid"),
        ("runner_url", ""),
        ("runner_token", ""),
    ):
        mutated = dict(fields)
        mutated[key] = bad
        assert_refused(lambda mutated=mutated: p.IssuerPodBinding(**mutated))
    p.IssuerPodBinding(**dict(fields, runner_token="x" * 8192))
    assert_refused(lambda: p.IssuerPodBinding(**dict(fields, runner_token="x" * 8193)))
    assert_refused(lambda: p.IssuerPodBinding(**dict(fields, runner_url="x" * 2049)))


def test_authenticated_observation_binds_response_type_and_principal():
    p = product()
    observation = p.parse_launch_observation(
        canonical(dict(observation_value(), receipt=receipt_value()))
    )
    p.AuthenticatedLaunchObservation(
        origin="https://broker.example.com",
        worker_principal_id=PRINCIPAL,
        response=observation,
    )
    assert_refused(
        lambda: p.AuthenticatedLaunchObservation(
            origin="https://broker.example.com",
            worker_principal_id="worker/other",
            response=observation,
        )
    )
    assert_refused(
        lambda: p.AuthenticatedLaunchObservation(
            origin="", worker_principal_id=PRINCIPAL, response=observation
        )
    )
    assert_refused(
        lambda: p.AuthenticatedLaunchObservation(
            origin="https://broker.example.com",
            worker_principal_id="-bad",
            response=observation,
        )
    )
    # A pending response carries no receipt, so no principal comparison runs.
    pending = p.parse_launch_pending_success(canonical(pending_value()))
    p.AuthenticatedLaunchObservation(
        origin="https://broker.example.com",
        worker_principal_id="worker/other",
        response=pending,
    )
    success = p.parse_launch_success(canonical(success_value()))
    assert_refused(
        lambda: p.AuthenticatedLaunchObservation(
            origin="https://broker.example.com",
            worker_principal_id="worker/other",
            response=success,
        )
    )
    assert_refused(
        lambda: p.AuthenticatedLaunchObservation(
            origin="https://broker.example.com",
            worker_principal_id=PRINCIPAL,
            response=observation.as_dict(),
        )
    )
