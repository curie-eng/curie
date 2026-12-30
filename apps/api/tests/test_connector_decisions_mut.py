"""Mutation-killing coverage for connector_decisions.

The digest vectors in ``test_connector_decision_digest.py`` pin the happy path
only. These tests pin the refusal branches, exact constants, argument wiring and
order the vectors leave unasserted.
"""

import hashlib
import json
import uuid

import pytest
import rfc8785
from aci_protocol import ApprovalRequest
from curie_api.connector_decisions import (
    DecisionIdentity,
    DecisionRequest,
    SourceAcknowledgement,
    _number,
    _read,
    approval_proof_tools,
    arguments_digest,
    creation_arguments_digest,
    installation_issuer,
    proof_target,
    requested_proof,
)
from curie_api.models import Agent
from fastapi import HTTPException
from pydantic import ValidationError

EMPTY_OBJECT_SHA256 = "44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a"
# hashlib.sha256(rfc8785.dumps({"a": 1, "b": [2, 3]}))
ORDERED_ARGS_SHA256 = "efbd0040190fb0871831e606c581f8a66db79d8e2bb836745a70051306956070"
# hashlib.sha256(rfc8785.dumps({"z": 1, "a": 2}))
CREATION_ARGS_SHA256 = "c2985c5ba6f7d2a55e768f92490ca09388e95bc4cccb9fdf11b15f4d42f93e73"

KNOWN_UUID = "9f1c0d4e-7a2b-4c3d-8e4f-5a6b7c8d9e0f"
INSTALLATION_PREFIX = "urn:curie:installation:"


def _approval(**overrides: object) -> ApprovalRequest:
    base: dict[str, object] = {
        "conversation_id": "conv",
        "author": "author",
        "summary": "summary",
        "reply_kind": "slack",
        "reply_channel": "channel",
        "reply_placeholder": None,
        "dedupe_key": "dedupe",
        "route": "ops",
        "granted_tool": "mcp__github__search",
    }
    base.update(overrides)
    return ApprovalRequest(**base)


# --- _unique ------------------------------------------------------------------


@pytest.mark.parametrize(
    "raw",
    [
        b'{"a": 1, "a": 2}',
        b'{"a": {"b": 1, "b": 2}}',
        b'{"a": [{"b": 1, "b": 2}]}',
        b'{"k\\u0061y": 1, "kay": 2}',
    ],
    ids=["top", "nested", "in_array", "escaped_duplicate"],
)
def test_digest_rejects_duplicate_members_with_exact_message(raw: bytes) -> None:
    with pytest.raises(ValueError) as excinfo:
        arguments_digest(raw)
    assert str(excinfo.value) == "duplicate arguments member"


def test_digest_distinguishes_members_that_only_look_duplicate() -> None:
    # "a" and "A" are different members, so this must be accepted and hashed.
    digest = arguments_digest(b'{"a": 1, "A": 2}')
    assert digest == hashlib.sha256(rfc8785.dumps({"a": 1, "A": 2})).hexdigest()
    assert digest != arguments_digest(b'{"a": 1, "A": 3}')


# --- _nonfinite -----------------------------------------------------------------


@pytest.mark.parametrize("raw", [b'{"v": NaN}', b'{"v": Infinity}', b'{"v": -Infinity}'])
def test_digest_rejects_constant_tokens_with_exact_message(raw: bytes) -> None:
    with pytest.raises(ValueError) as excinfo:
        arguments_digest(raw)
    assert str(excinfo.value) == "nonfinite arguments number"


# --- _number --------------------------------------------------------------------


@pytest.mark.parametrize(
    "text",
    [
        "0.10000000000000000001",
        "1.0000000000000000001",
        "9007199254740991.5",
        "1e-500",
        "1e500",
        "-1e500",
    ],
)
def test_number_rejects_inexact_values_with_exact_message(text: str) -> None:
    with pytest.raises(ValueError) as excinfo:
        _number(text)
    assert str(excinfo.value) == "inexact arguments number"


@pytest.mark.parametrize("text", ["9007199254740992", "-9007199254740992", "1e20", "1e16"])
def test_number_rejects_integers_outside_safe_range_with_exact_message(text: str) -> None:
    with pytest.raises(ValueError) as excinfo:
        _number(text)
    assert str(excinfo.value) == "arguments integer outside the safe range"


@pytest.mark.parametrize("text", ["9007199254740991", "-9007199254740991", "0.5", "-0.5"])
def test_number_accepts_safe_and_fractional_values(text: str) -> None:
    value = _number(text)
    assert isinstance(value, float)
    assert value == float(text)


def test_number_returns_float_not_int() -> None:
    assert type(_number("7")) is float
    assert _number("7") == 7.0


def test_read_parses_integers_as_floats() -> None:
    parsed = _read(b'{"v": 1}')
    assert type(parsed["v"]) is float
    assert parsed["v"] == 1.0


def test_number_accepts_safe_integer_boundary_through_digest() -> None:
    assert (
        arguments_digest(b'{"v": 9007199254740991}')
        == "210e9afd5b97d46616c53c7bc51eb7349d44183691bb0866ae2ef6a2b798823f"
    )
    assert (
        arguments_digest(b'{"v": -9007199254740991}')
        == "c2ea5f6b1454b15d240e65c086c55e7ffe95ad3b7387924490e0067544ac56d5"
    )


# --- _digest / arguments_digest -------------------------------------------------


@pytest.mark.parametrize("raw", [b"[]", b'["a"]', b'"text"', b"1", b"null", b"true"])
def test_digest_refuses_non_object_root_with_exact_message(raw: bytes) -> None:
    with pytest.raises(ValueError) as excinfo:
        arguments_digest(raw)
    assert str(excinfo.value) == "arguments must be an object"


def test_digest_canonicalizes_member_order() -> None:
    assert (
        arguments_digest(b'{ "b": 2, "a": 1 }')
        == arguments_digest(b'{"a":1,"b":2}')
        == "43258cff783fe7036d8a43033f830adfc60ec037382473548ac742b888292777"
    )


def test_digest_equals_sha256_of_canonical_form() -> None:
    payload = {"x": [1, True, None], "nested": {"b": 2, "a": 1}}
    assert (
        arguments_digest(json.dumps(payload).encode())
        == hashlib.sha256(rfc8785.dumps(payload)).hexdigest()
    )


def test_digest_decodes_utf8_equally_escaped_or_raw() -> None:
    assert arguments_digest(b'{"s": "\\u00e9"}') == arguments_digest('{"s": "é"}'.encode())
    assert (
        arguments_digest(b'{"s": "\\u00e9"}')
        == "86028b41ba792eaf82aa26a45b218f6734f7f1096a86f1746c8296e088a0ccb4"
    )


def test_digest_refuses_non_utf8_bytes() -> None:
    with pytest.raises(UnicodeDecodeError):
        arguments_digest(b'{"s": "\xff"}')


# --- creation_arguments_digest --------------------------------------------------


def test_creation_digest_reads_granted_arguments() -> None:
    raw = b'{"approval": {"granted_arguments": {"z": 1, "a": 2}}, "ignored": 1}'
    assert creation_arguments_digest(raw) == CREATION_ARGS_SHA256


@pytest.mark.parametrize(
    "raw",
    [
        b'{"approval": {}}',
        b'{"approval": {"granted_arguments": null}}',
        b'{"approval": {"granted_arguments": {}}}',
    ],
    ids=["absent", "null", "empty"],
)
def test_creation_digest_treats_missing_arguments_as_empty_object(raw: bytes) -> None:
    assert creation_arguments_digest(raw) == EMPTY_OBJECT_SHA256


def test_creation_digest_hashes_explicit_arguments_not_empty_object() -> None:
    raw = json.dumps({"approval": {"granted_arguments": {"a": 1, "b": [2, 3]}}}).encode()
    assert creation_arguments_digest(raw) == ORDERED_ARGS_SHA256
    assert creation_arguments_digest(raw) != EMPTY_OBJECT_SHA256


@pytest.mark.parametrize("granted", [1, 0, True, "text", [1, 2]])
def test_creation_digest_refuses_non_object_granted_arguments(granted: object) -> None:
    raw = json.dumps({"approval": {"granted_arguments": granted}}).encode()
    with pytest.raises(ValueError) as excinfo:
        creation_arguments_digest(raw)
    assert str(excinfo.value) == "arguments must be an object"


def test_creation_digest_uses_the_strict_reader() -> None:
    with pytest.raises(ValueError) as excinfo:
        creation_arguments_digest(b'{"approval": {"granted_arguments": {"a":1,"a":2}}}')
    assert str(excinfo.value) == "duplicate arguments member"

    with pytest.raises(ValueError) as excinfo:
        creation_arguments_digest(b'{"approval": {"granted_arguments": {"v": 9007199254740992}}}')
    assert str(excinfo.value) == "arguments integer outside the safe range"


def test_creation_digest_reads_the_approval_envelope_key() -> None:
    with pytest.raises(KeyError) as excinfo:
        creation_arguments_digest(b'{"approvals": {"granted_arguments": {}}}')
    assert excinfo.value.args == ("approval",)


def test_creation_digest_requires_the_envelope_to_be_an_object() -> None:
    with pytest.raises(AttributeError):
        creation_arguments_digest(b'{"approval": []}')


# --- proof_target ---------------------------------------------------------------

PROOF_ROUTES = {
    "ops": {"proof_required_tools": ["mcp__github__search", "mcp__slack__post"]},
    "other": {"proof_required_tools": ["mcp__notion__read"]},
}


def test_proof_target_returns_the_live_pair() -> None:
    assert proof_target(PROOF_ROUTES, "ops", "mcp__github__search") == ("github", "search")


def test_proof_target_keeps_later_double_underscores_in_the_upstream_tool() -> None:
    routes = {"ops": {"proof_required_tools": ["mcp__github__search__deep"]}}
    assert proof_target(routes, "ops", "mcp__github__search__deep") == ("github", "search__deep")


def test_proof_target_matches_the_whole_tool_name_not_a_prefix() -> None:
    routes = {"ops": {"proof_required_tools": ["mcp__github__search__deep"]}}
    assert proof_target(routes, "ops", "mcp__github__search") is None


@pytest.mark.parametrize(
    "granted_tool",
    [None, "", "search", "mcp__github", "mcp__github__", "mcp__plugin_bundle_search"],
    ids=["none", "empty", "bare", "no_separator", "empty_upstream", "plugin"],
)
def test_proof_target_returns_none_for_tools_that_are_not_live(granted_tool: object) -> None:
    assert proof_target(PROOF_ROUTES, "ops", granted_tool) is None


@pytest.mark.parametrize("routes", [None, "routes", ["a"], 7], ids=["none", "str", "list", "int"])
def test_proof_target_returns_none_for_non_dict_routes(routes: object) -> None:
    assert proof_target(routes, "ops", "mcp__github__search") is None


def test_proof_target_returns_none_when_no_route_claims_the_tool() -> None:
    assert proof_target(PROOF_ROUTES, "ops", "mcp__github__nope") is None


def test_proof_target_returns_none_when_declaration_is_empty_or_missing() -> None:
    routes = {"ops": {"proof_required_tools": None}, "other": {}}
    assert proof_target(routes, "ops", "mcp__github__search") is None


def test_proof_target_skips_non_dict_bindings() -> None:
    routes = {"broken": "not-a-binding", "ops": {"proof_required_tools": ["mcp__github__search"]}}
    assert proof_target(routes, "ops", "mcp__github__search") == ("github", "search")


def test_proof_target_raises_on_a_single_owner_of_another_route() -> None:
    with pytest.raises(ValueError) as excinfo:
        proof_target(PROOF_ROUTES, "other", "mcp__github__search")
    assert str(excinfo.value) == "approval proof route mismatch"


def test_proof_target_raises_when_two_routes_claim_the_tool() -> None:
    routes = {
        "a": {"proof_required_tools": ["mcp__github__search"]},
        "b": {"proof_required_tools": ["mcp__github__search"]},
    }
    with pytest.raises(ValueError) as excinfo:
        proof_target(routes, "a", "mcp__github__search")
    assert str(excinfo.value) == "approval proof route mismatch"


def test_proof_target_raises_when_route_is_none_but_a_route_claims_it() -> None:
    with pytest.raises(ValueError) as excinfo:
        proof_target(PROOF_ROUTES, None, "mcp__github__search")
    assert str(excinfo.value) == "approval proof route mismatch"


# --- approval_proof_tools -------------------------------------------------------


@pytest.mark.parametrize("routes", [None, "routes", ["a"], 3], ids=["none", "str", "list", "int"])
def test_approval_proof_tools_returns_empty_for_non_dict_routes(routes: object) -> None:
    assert approval_proof_tools(routes) == {}


def test_approval_proof_tools_maps_connector_to_sorted_tools() -> None:
    routes = {
        "one": {"proof_required_tools": ["mcp__github__zeta", "mcp__github__alpha"]},
        "two": {"proof_required_tools": ["mcp__github__beta"]},
    }
    assert approval_proof_tools(routes) == {"github": ("alpha", "beta", "zeta")}


def test_approval_proof_tools_drops_duplicates() -> None:
    routes = {
        "one": {"proof_required_tools": ["mcp__github__alpha", "mcp__github__alpha"]},
        "two": {"proof_required_tools": ["mcp__github__alpha"]},
    }
    assert approval_proof_tools(routes) == {"github": ("alpha",)}


def test_approval_proof_tools_ignores_tools_that_are_not_live() -> None:
    routes = {
        "one": {
            "proof_required_tools": [
                "mcp__plugin_bundle_tool",
                "not_a_tool",
                "mcp__github",
                "mcp__github__",
                "mcp__github__real",
            ]
        }
    }
    assert approval_proof_tools(routes) == {"github": ("real",)}


def test_approval_proof_tools_skips_non_dict_bindings_and_empty_declarations() -> None:
    routes = {
        "str": "not-a-binding",
        "empty": {"proof_required_tools": None},
        "missing": {},
        "ok": {"proof_required_tools": ["mcp__slack__post"]},
    }
    assert approval_proof_tools(routes) == {"slack": ("post",)}


def test_approval_proof_tools_separates_connectors() -> None:
    routes = {
        "one": {"proof_required_tools": ["mcp__github__search", "mcp__slack__post"]},
        "two": {"proof_required_tools": ["mcp__github__issue"]},
    }
    assert approval_proof_tools(routes) == {
        "github": ("issue", "search"),
        "slack": ("post",),
    }


# --- requested_proof ------------------------------------------------------------


def test_requested_proof_returns_pair_for_a_bound_route() -> None:
    agent = Agent(approval_routes={"ops": {"proof_required_tools": ["mcp__github__search"]}})
    assert requested_proof(agent, _approval()) == ("github", "search")


def test_requested_proof_returns_none_without_an_agent() -> None:
    assert requested_proof(None, _approval()) is None


def test_requested_proof_returns_none_when_the_tool_is_not_granted() -> None:
    agent = Agent(approval_routes={"ops": {"proof_required_tools": ["mcp__github__search"]}})
    assert requested_proof(agent, _approval(granted_tool=None)) is None


def test_requested_proof_returns_none_for_non_dict_routes() -> None:
    assert requested_proof(Agent(approval_routes=["ops"]), _approval()) is None


def test_requested_proof_maps_a_route_mismatch_to_403() -> None:
    agent = Agent(
        approval_routes={
            "a": {"proof_required_tools": ["mcp__github__search"]},
            "b": {"proof_required_tools": ["mcp__github__search"]},
        }
    )
    with pytest.raises(HTTPException) as excinfo:
        requested_proof(agent, _approval(route="a"))
    assert excinfo.value.status_code == 403
    assert excinfo.value.detail == "binding_mismatch"


def test_requested_proof_maps_a_null_route_owner_mismatch_to_403() -> None:
    agent = Agent(approval_routes={"ops": {"proof_required_tools": ["mcp__github__search"]}})
    with pytest.raises(HTTPException) as excinfo:
        requested_proof(agent, _approval(route=None))
    assert excinfo.value.status_code == 403
    assert excinfo.value.detail == "binding_mismatch"


def test_requested_proof_maps_a_type_error_to_403() -> None:
    class ExplodingRoutes(dict):
        def items(self):  # type: ignore[no-untyped-def]
            raise TypeError("boom")

    agent = Agent(approval_routes=ExplodingRoutes())
    with pytest.raises(HTTPException) as excinfo:
        requested_proof(agent, _approval())
    assert excinfo.value.status_code == 403
    assert excinfo.value.detail == "binding_mismatch"


# --- installation_issuer --------------------------------------------------------


def test_installation_issuer_accepts_a_canonical_urn() -> None:
    value = INSTALLATION_PREFIX + KNOWN_UUID
    assert installation_issuer(value) == value


@pytest.mark.parametrize(
    "value",
    [
        KNOWN_UUID,
        INSTALLATION_PREFIX + KNOWN_UUID.upper(),
        INSTALLATION_PREFIX + KNOWN_UUID.replace("-", ""),
        INSTALLATION_PREFIX + "{" + KNOWN_UUID + "}",
        INSTALLATION_PREFIX + KNOWN_UUID + "x",
        INSTALLATION_PREFIX + KNOWN_UUID + " ",
        " " + INSTALLATION_PREFIX + KNOWN_UUID,
        INSTALLATION_PREFIX + "not-a-uuid",
        "urn:curie:install:" + KNOWN_UUID,
        "URN:curie:installation:" + KNOWN_UUID,
        INSTALLATION_PREFIX + INSTALLATION_PREFIX + KNOWN_UUID,
    ],
    ids=[
        "no_prefix",
        "uppercase",
        "no_dashes",
        "braces",
        "suffix",
        "trailing_space",
        "leading_space",
        "not_uuid",
        "wrong_prefix",
        "uppercase_prefix",
        "double_prefix",
    ],
)
def test_installation_issuer_refuses_non_canonical_values(value: str) -> None:
    with pytest.raises(HTTPException) as excinfo:
        installation_issuer(value)
    assert excinfo.value.status_code == 503
    assert excinfo.value.detail == "authority_unavailable"


# --- pydantic models ------------------------------------------------------------


@pytest.mark.parametrize("kind", ["slack", "oidc", "operator"])
def test_decision_identity_accepts_each_kind(kind: str) -> None:
    identity = DecisionIdentity(kind=kind, issuer="issuer", subject="subject")
    assert identity.kind == kind
    assert identity.issuer == "issuer"
    assert identity.subject == "subject"


def test_decision_identity_rejects_an_unknown_kind() -> None:
    with pytest.raises(ValidationError) as excinfo:
        DecisionIdentity(kind="email", issuer="issuer", subject="subject")
    assert excinfo.value.errors()[0]["type"] == "literal_error"


@pytest.mark.parametrize("field", ["issuer", "subject"])
def test_decision_identity_requires_non_empty_strings(field: str) -> None:
    values: dict[str, object] = {"kind": "slack", "issuer": "issuer", "subject": "subject"}
    values[field] = ""
    with pytest.raises(ValidationError) as excinfo:
        DecisionIdentity(**values)
    assert excinfo.value.errors()[0]["type"] == "string_too_short"
    assert excinfo.value.errors()[0]["loc"] == (field,)


def test_decision_identity_is_strict_frozen_and_closed() -> None:
    identity = DecisionIdentity(kind="slack", issuer="issuer", subject="subject")
    with pytest.raises(ValidationError):
        identity.issuer = "other"

    with pytest.raises(ValidationError) as excinfo:
        DecisionIdentity(kind="slack", issuer=1, subject="subject")
    assert excinfo.value.errors()[0]["type"] == "string_type"

    with pytest.raises(ValidationError) as excinfo:
        DecisionIdentity(kind="slack", issuer="issuer", subject="subject", extra=1)
    assert excinfo.value.errors()[0]["type"] == "extra_forbidden"


def _decision_kwargs() -> dict[str, object]:
    return {
        "tenant_id": uuid.UUID(KNOWN_UUID),
        "agent_id": uuid.UUID(KNOWN_UUID),
        "connector": "github",
        "tool": "search",
        "args_sha256": "0" * 64,
        "requester": {"kind": "slack", "issuer": "issuer", "subject": "subject"},
    }


def test_decision_request_accepts_valid_fields() -> None:
    request = DecisionRequest(**_decision_kwargs())
    assert request.connector == "github"
    assert request.tool == "search"
    assert request.args_sha256 == "0" * 64
    assert request.requester.kind == "slack"


@pytest.mark.parametrize("field", ["tenant_id", "agent_id"])
def test_decision_request_does_not_coerce_uuid_strings(field: str) -> None:
    values = _decision_kwargs()
    values[field] = KNOWN_UUID
    with pytest.raises(ValidationError) as excinfo:
        DecisionRequest(**values)
    assert excinfo.value.errors()[0]["type"] == "is_instance_of"
    assert excinfo.value.errors()[0]["loc"] == (field,)


@pytest.mark.parametrize("field", ["connector", "tool"])
def test_decision_request_requires_non_empty_connector_and_tool(field: str) -> None:
    values = _decision_kwargs()
    values[field] = ""
    with pytest.raises(ValidationError) as excinfo:
        DecisionRequest(**values)
    assert excinfo.value.errors()[0]["type"] == "string_too_short"
    assert excinfo.value.errors()[0]["loc"] == (field,)


@pytest.mark.parametrize(
    "digest",
    ["0" * 63, "0" * 65, "A" * 64, "g" * 64, ""],
    ids=["short", "long", "uppercase", "non_hex", "empty"],
)
def test_decision_request_requires_lowercase_sha256_shape(digest: str) -> None:
    values = _decision_kwargs()
    values["args_sha256"] = digest
    with pytest.raises(ValidationError) as excinfo:
        DecisionRequest(**values)
    assert excinfo.value.errors()[0]["type"] == "string_pattern_mismatch"
    assert excinfo.value.errors()[0]["loc"] == ("args_sha256",)


def test_decision_request_is_closed() -> None:
    values = _decision_kwargs()
    values["extra"] = 1
    with pytest.raises(ValidationError) as excinfo:
        DecisionRequest(**values)
    assert excinfo.value.errors()[0]["type"] == "extra_forbidden"


def test_source_acknowledgement_accepts_and_requires_a_revision() -> None:
    ack = SourceAcknowledgement(source_revision="rev-1")
    assert ack.source_revision == "rev-1"

    with pytest.raises(ValidationError) as excinfo:
        SourceAcknowledgement(source_revision="")
    assert excinfo.value.errors()[0]["type"] == "string_too_short"
    assert excinfo.value.errors()[0]["loc"] == ("source_revision",)


def test_source_acknowledgement_is_strict_and_closed() -> None:
    with pytest.raises(ValidationError) as excinfo:
        SourceAcknowledgement(source_revision=1)
    assert excinfo.value.errors()[0]["type"] == "string_type"

    with pytest.raises(ValidationError) as excinfo:
        SourceAcknowledgement(source_revision="rev", extra=1)
    assert excinfo.value.errors()[0]["type"] == "extra_forbidden"
