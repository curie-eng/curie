"""Mutation-focused coverage for the provider gateway's closed facts and branches.

@spec PROTECTED-COMMISSIONING-8. Every assertion here pins one branch, bound,
message or call argument of ``commissioning_provider_gateway`` so that a small
source mutation (flipped comparison, changed constant, emptied string, swapped
boolean, dropped call argument) fails. No provider, network or database is
used; the upstream provider, launch facts and campaign control are synthetic.
"""

from __future__ import annotations

import asyncio
import copy
import hashlib
import json
import ssl
import uuid
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any

import httpx
import pytest
from aiohttp import web
from curie_worker import commissioning_provider_gateway as gateway
from curie_worker import provider_identity as identity
from curie_worker.protected_configuration import (
    ProtectedExecutionConfig,
    parse_execution_config,
)

from . import test_protected_launch_registry as registry_vectors
from .protected_configuration_vectors import canonical, execution_profile, manifest_for
from .protected_launch_endpoint_helpers import certificates

MODEL = "example-model"
MAX_INPUT = 200_000
DIGEST = "a" * 64
LAUNCH = "b0000000-0000-4000-8000-000000000001"
POD_UID = "c0000000-0000-4000-8000-000000000001"
NAMESPACE = "curie-launches"
POD = "pl-p-b0000000000040008000000000000001"
PEER_IP = "127.0.0.1"
PRICES = gateway.WorstCasePrices(
    input_microusd_per_mtok=3_000_000,
    cache_write_5m_microusd_per_mtok=3_750_000,
    cache_write_1h_microusd_per_mtok=6_000_000,
    cache_read_microusd_per_mtok=300_000,
    output_microusd_per_mtok=15_000_000,
)


def execution_config(**runner: Any) -> Any:
    value = execution_profile()
    value["runner"].update(runner)
    return parse_execution_config(canonical(value), manifest=manifest_for(value))


def profile(
    *,
    model: str = MODEL,
    max_output: int = 4096,
    max_input: int = MAX_INPUT,
    prices: gateway.WorstCasePrices = PRICES,
) -> gateway.GatewayProfile:
    return gateway.GatewayProfile(
        execution_config_digest=DIGEST,
        model=model,
        max_output_tokens=max_output,
        max_input_tokens=max_input,
        prices=prices,
    )


def peer(**changes: Any) -> identity.LaunchPeer:
    value: dict[str, Any] = {
        "authority": "commissioning",
        "launch_id": LAUNCH,
        "namespace": NAMESPACE,
        "pod_name": POD,
        "pod_uid": POD_UID,
        "peer_ip": PEER_IP,
    }
    value.update(changes)
    return identity.LaunchPeer(**value)


def pod() -> dict[str, Any]:
    return {
        "metadata": {"name": POD, "namespace": NAMESPACE, "uid": POD_UID},
        "spec": {"hostNetwork": False},
        "status": {
            "phase": "Running",
            "podIP": PEER_IP,
            "podIPs": [{"ip": PEER_IP}],
            "hostIP": "192.0.2.10",
        },
    }


class Pods:
    """Synthetic Kubernetes reader holding the current object per name."""

    def __init__(self, *objects: dict[str, Any]) -> None:
        self.objects = {
            (item["metadata"]["namespace"], item["metadata"]["name"]): item for item in objects
        }

    async def read(self, namespace: str, kind: str, name: str) -> dict[str, Any] | None:
        assert kind == "pods"
        found = self.objects.get((namespace, name))
        return None if found is None else copy.deepcopy(found)


def request(**changes: Any) -> dict[str, Any]:
    value: dict[str, Any] = {
        "model": MODEL,
        "max_tokens": 1024,
        "thinking": {"type": "disabled"},
        "messages": [{"role": "user", "content": "Summarize the incident."}],
    }
    value.update(changes)
    return value


def body(value: dict[str, Any] | None = None) -> bytes:
    return json.dumps(request() if value is None else value).encode()


def refused() -> Any:
    return pytest.raises(gateway.ProviderGatewayRefused)


def run(coroutine: Any) -> Any:
    return asyncio.run(coroutine)


# --- constants and the one refusal ---


def test_the_fixed_route_and_body_bound_are_pinned() -> None:
    assert gateway.MESSAGES_PATH == "/v1/messages"
    assert gateway.MAX_BODY == 1_048_576
    assert gateway._REFUSAL == "provider gateway request refused"


def test_the_refusal_message_is_fixed_and_graph_free() -> None:
    error = gateway.ProviderGatewayRefused()
    assert str(error) == "provider gateway request refused"
    assert error.__cause__ is None and error.__context__ is None


def test_a_refusal_raised_from_inside_an_except_block_detaches_its_context() -> None:
    try:
        json.loads("{", parse_constant=None)  # builds a traceback the refusal must drop
    except ValueError:
        with refused() as caught:
            gateway._refuse()
    assert caught.value.__cause__ is None and caught.value.__context__ is None


def test_require_refuses_the_false_condition_and_admits_the_true_one() -> None:
    gateway._require(True)
    with refused():
        gateway._require(False)


def test_count_accepts_only_a_strict_bounded_int() -> None:
    assert gateway._count(1, 1, 10) == 1
    assert gateway._count(10, 1, 10) == 10
    for value in (True, False, 0, 11, 1.0, "1", None):
        with refused():
            gateway._count(value, 1, 10)


# --- measured prices and the charge ---


@pytest.mark.parametrize(
    ("field", "index"),
    [
        ("input_microusd_per_mtok", 0),
        ("cache_write_5m_microusd_per_mtok", 1),
        ("cache_write_1h_microusd_per_mtok", 2),
        ("cache_read_microusd_per_mtok", 3),
    ],
)
def test_the_worst_input_price_is_the_maximum_of_the_four_input_categories(
    field: str, index: int
) -> None:
    prices = [5, 6, 7, 8, 99]
    prices[index] = 50
    measured = gateway.WorstCasePrices(*prices)
    assert measured.worst_input_microusd_per_mtok == 50


def test_the_output_price_is_never_the_worst_input_price() -> None:
    measured = gateway.WorstCasePrices(1, 2, 3, 4, 10**9)
    assert measured.worst_input_microusd_per_mtok == 4


@pytest.mark.parametrize(
    "field",
    [
        "input_microusd_per_mtok",
        "cache_write_5m_microusd_per_mtok",
        "cache_write_1h_microusd_per_mtok",
        "cache_read_microusd_per_mtok",
        "output_microusd_per_mtok",
    ],
)
def test_each_price_is_bounded_by_one_and_the_hard_maximum(field: str) -> None:
    base = dict.fromkeys(
        (
            "input_microusd_per_mtok",
            "cache_write_5m_microusd_per_mtok",
            "cache_write_1h_microusd_per_mtok",
            "cache_read_microusd_per_mtok",
            "output_microusd_per_mtok",
        ),
        1,
    )
    gateway.WorstCasePrices(**(base | {field: 10**12}))
    for bad in (0, -1, 10**12 + 1, True, 1.0):
        with refused():
            gateway.WorstCasePrices(**(base | {field: bad}))


def test_the_charge_echoes_max_tokens_and_rounds_up() -> None:
    tiny = profile(max_input=1, prices=gateway.WorstCasePrices(1, 1, 1, 1, 1))
    # 1 * 1 + 1 * 1 = 2 micro-USD, rounded up to 1.
    assert tiny.charge(1) == gateway.WorstCaseCharge(output_tokens=1, spend_microusd=1)
    assert tiny.charge(1).output_tokens == 1
    # Exactly divisible: 1_000_000 / 1_000_000 = 1, no rounding either way.
    exact = profile(max_input=1, prices=gateway.WorstCasePrices(1, 1, 1, 1, 999_999))
    assert exact.charge(1).spend_microusd == 1
    # One micro-USD over: 1_000_001 rounds up to 2, never down to 1.
    assert exact.charge(2).spend_microusd == 2


def test_the_charge_uses_the_worst_input_price_and_the_output_price() -> None:
    measured = profile(
        max_input=1_000,
        prices=gateway.WorstCasePrices(1, 1, 1_000_000, 1, 1),
    )
    # 1_000 * 1_000_000 + 1 * 1 = 1_000_000_001 -> ceil 1_001.
    assert measured.charge(1).spend_microusd == 1_001


@pytest.mark.parametrize("max_tokens", [0, -1, 4097, 1_000_001, True, 1.0])
def test_the_charge_bounds_max_tokens_by_the_profile_output_ceiling(
    max_tokens: Any,
) -> None:
    with refused():
        profile().charge(max_tokens)


def test_the_charge_admits_the_exact_output_ceiling() -> None:
    assert profile().charge(4096).output_tokens == 4096


# --- the measured gateway profile ---


@pytest.mark.parametrize(
    ("digest", "accepted"),
    [
        ("a" * 64, True),
        ("0" * 64, True),
        ("A" * 64, False),
        ("a" * 63, False),
        ("a" * 65, False),
        ("g" * 64, False),
        ("-" * 64, False),
        (5, False),
    ],
)
def test_the_profile_digest_is_lowercase_sha256(digest: Any, accepted: bool) -> None:
    if accepted:
        assert profile().execution_config_digest == DIGEST
        assert (
            gateway.GatewayProfile(
                digest, "m", 1, 1, gateway.WorstCasePrices(1, 1, 1, 1, 1)
            ).execution_config_digest
            == digest
        )
    else:
        with refused():
            gateway.GatewayProfile(digest, "m", 1, 1, gateway.WorstCasePrices(1, 1, 1, 1, 1))


@pytest.mark.parametrize("model", ["", "m" * 256, "m" * 257, 5, None])
def test_the_profile_model_is_bounded_text(model: Any) -> None:
    arguments = {"execution_config_digest": DIGEST, "model": model}
    if isinstance(model, str) and 0 < len(model) <= 256:
        assert (
            gateway.GatewayProfile(
                max_output_tokens=1,
                max_input_tokens=1,
                prices=gateway.WorstCasePrices(1, 1, 1, 1, 1),
                **arguments,
            ).model
            == model
        )
    else:
        with refused():
            gateway.GatewayProfile(
                max_output_tokens=1,
                max_input_tokens=1,
                prices=gateway.WorstCasePrices(1, 1, 1, 1, 1),
                **arguments,
            )


@pytest.mark.parametrize(
    ("field", "value", "accepted"),
    [
        ("max_output_tokens", 1, True),
        ("max_output_tokens", 1_000_000, True),
        ("max_output_tokens", 0, False),
        ("max_output_tokens", 1_000_001, False),
        ("max_output_tokens", True, False),
        ("max_input_tokens", 1, True),
        ("max_input_tokens", 10_000_000, True),
        ("max_input_tokens", 0, False),
        ("max_input_tokens", 10_000_001, False),
        ("max_input_tokens", True, False),
    ],
)
def test_the_profile_token_ceilings_are_bounded(field: str, value: Any, accepted: bool) -> None:
    arguments = {
        "execution_config_digest": DIGEST,
        "model": "m",
        "max_output_tokens": 1,
        "max_input_tokens": 1,
        "prices": gateway.WorstCasePrices(1, 1, 1, 1, 1),
    } | {field: value}
    if accepted:
        assert getattr(gateway.GatewayProfile(**arguments), field) == value
    else:
        with refused():
            gateway.GatewayProfile(**arguments)


def test_the_profile_requires_measured_prices_and_hides_itself_from_repr() -> None:
    with refused():
        gateway.GatewayProfile(DIGEST, "m", 1, 1, (1, 1, 1, 1, 1))  # type: ignore[arg-type]
    with refused():
        gateway.GatewayProfile(DIGEST, "m", 1, 1, object())  # type: ignore[arg-type]
    assert repr(profile()) == "GatewayProfile()"
    assert MODEL not in repr(profile())


def test_measured_takes_model_ceiling_and_digest_from_the_configuration() -> None:
    config = execution_config(
        model="other-model", budget={"max_output_tokens_per_run": 2048, "max_usd_per_day": "2.5"}
    )
    measured = gateway.GatewayProfile.measured(config, max_input_tokens=7, prices=PRICES)
    assert measured.model == "other-model"
    assert measured.max_output_tokens == 2048
    assert measured.max_input_tokens == 7
    assert measured.execution_config_digest == config.digest
    assert measured.prices is PRICES


@pytest.mark.parametrize(
    "runner",
    [
        {"api_backend": "chat"},
        {"api_backend": "messages "},
        {"thinking": "enabled"},
        {"thinking": "adaptive"},
        {"fake_model": True},
        {"fake_model": 0},
    ],
)
def test_measured_refuses_a_configuration_the_gateway_cannot_serve(runner: dict[str, Any]) -> None:
    value = execution_profile()
    value["runner"].update(runner)
    # Bypass the execution-config parser so the gateway's own checks are exercised.
    config = ProtectedExecutionConfig(canonical(value))
    with refused():
        gateway.GatewayProfile.measured(config, max_input_tokens=MAX_INPUT, prices=PRICES)


@pytest.mark.parametrize(
    "runner",
    [
        {},
        {"runner": "x"},
        {"runner": {"model": MODEL}},
    ],
)
def test_measured_refuses_missing_configuration_facts(runner: dict[str, Any]) -> None:
    value = execution_profile()
    if "runner" in runner:
        value["runner"] = runner["runner"]
    else:
        value["runner"] = {}
    config = ProtectedExecutionConfig(canonical(value))
    with refused():
        gateway.GatewayProfile.measured(config, max_input_tokens=MAX_INPUT, prices=PRICES)


def test_measured_refuses_a_non_parsed_lookalike() -> None:
    config = execution_config()

    class Lookalike:
        digest = config.digest

        def as_dict(self) -> dict[str, Any]:
            return config.as_dict()

    with refused():
        gateway.GatewayProfile.measured(Lookalike(), max_input_tokens=MAX_INPUT, prices=PRICES)


# --- the closed request profile ---


@pytest.mark.parametrize(
    "raw",
    [b"", b"   ", "text", bytearray(b"{}"), None, b"x" * (gateway.MAX_BODY + 1)],
)
def test_a_request_body_must_be_bounded_bytes(raw: Any) -> None:
    with refused():
        gateway.validate_request(raw, profile())


def test_a_request_body_of_exactly_max_body_is_admitted() -> None:
    raw = body()
    padded = raw + b" " * (gateway.MAX_BODY - len(raw))
    assert len(padded) == gateway.MAX_BODY
    assert gateway.validate_request(padded, profile()) == 1024


def test_the_request_profile_must_be_an_exact_gateway_profile() -> None:
    class Subclass(gateway.GatewayProfile):
        pass

    for value in (object(), None, "profile", Subclass(DIGEST, MODEL, 4096, MAX_INPUT, PRICES)):
        with refused():
            gateway.validate_request(body(), value)


def test_the_declared_max_tokens_is_returned() -> None:
    for declared in (1, 512, 4096):
        assert gateway.validate_request(body(request(max_tokens=declared)), profile()) == declared


def test_max_tokens_is_bounded_by_the_profile_output_ceiling() -> None:
    bounded = profile(max_output=100)
    assert gateway.validate_request(body(request(max_tokens=100)), bounded) == 100
    for declared in (0, 101, -1):
        with refused():
            gateway.validate_request(body(request(max_tokens=declared)), bounded)


def test_the_model_must_match_the_profile_not_a_literal() -> None:
    tuned = profile(model="other-model")
    assert gateway.validate_request(body(request(model="other-model")), tuned) == 1024
    with refused():
        gateway.validate_request(body(request(model=MODEL)), tuned)
    with refused():
        gateway.validate_request(body(request(model="another-model")), profile())


@pytest.mark.parametrize(
    "changes",
    [
        {"thinking": {"type": "disabled", "budget_tokens": 1}},
        {"thinking": {"type": "enabled"}},
        {"thinking": {"type": "adaptive"}},
        {"thinking": None},
        {"top_p": 0.5},
        {"context_management": {"edits": []}},
    ],
)
def test_the_top_level_shape_is_closed(changes: dict[str, Any]) -> None:
    with refused():
        gateway.validate_request(body(request(**changes)), profile())


@pytest.mark.parametrize("field", ["model", "messages", "max_tokens", "thinking"])
def test_each_required_top_level_field_is_required(field: str) -> None:
    value = request()
    value.pop(field)
    with refused():
        gateway.validate_request(body(value), profile())


def test_every_admitted_optional_top_level_field_is_accepted() -> None:
    value = request(
        system="Read only.",
        tools=[{"name": "read_log", "input_schema": {"type": "object"}}],
        tool_choice={"type": "auto"},
        metadata={"user_id": "runner"},
        temperature=0.5,
        stop_sequences=["END"],
        stream=True,
    )
    assert gateway.validate_request(body(value), profile()) == 1024


def test_duplicate_json_keys_refuse_at_any_depth() -> None:
    top = (
        b'{"model": "example-model", "messages": [{"role": "user", "content": "x"}],'
        b' "max_tokens": 1, "thinking": {"type": "disabled"}, "model": "example-model"}'
    )
    nested = (
        b'{"model": "example-model", "messages": [{"role": "user", "role": "user",'
        b' "content": "x"}], "max_tokens": 1, "thinking": {"type": "disabled"}}'
    )
    for raw in (top, nested):
        with refused():
            gateway.validate_request(raw, profile())


@pytest.mark.parametrize("constant", [b"NaN", b"Infinity", b"-Infinity"])
def test_non_finite_json_constants_refuse(constant: bytes) -> None:
    raw = (
        b'{"model": "example-model", "messages": [{"role": "user", "content": "x"}],'
        b' "max_tokens": ' + constant + b', "thinking": {"type": "disabled"}}'
    )
    with refused():
        gateway.validate_request(raw, profile())


@pytest.mark.parametrize("messages", [{}, "text", [], [None]])
def test_messages_must_be_a_nonempty_list_of_messages(messages: Any) -> None:
    with refused():
        gateway.validate_request(body(request(messages=messages)), profile())


def test_messages_are_bounded_at_ten_thousand() -> None:
    single = {"role": "user", "content": "x"}
    assert gateway.validate_request(body(request(messages=[single] * 10_000)), profile()) == 1024
    with refused():
        gateway.validate_request(body(request(messages=[single] * 10_001)), profile())


@pytest.mark.parametrize(
    "message",
    [
        {"role": "user", "content": "x", "extra": 1},
        {"role": "user"},
        {"content": "x"},
        {"role": "system", "content": "x"},
        {"role": "tool", "content": "x"},
        {"role": "user", "content": {}},
        {"role": "user", "content": []},
        {"role": "user"},
        "message",
    ],
)
def test_a_message_is_exactly_role_and_content(message: Any) -> None:
    with refused():
        gateway.validate_request(body(request(messages=[message])), profile())


def test_empty_string_message_content_is_admitted() -> None:
    value = request(messages=[{"role": "user", "content": ""}])
    assert gateway.validate_request(body(value), profile()) == 1024


@pytest.mark.parametrize(
    "block",
    [
        {"type": "text", "text": 5},
        {"type": "text", "text": "x", "extra": 1},
        {"type": "text"},
        {"type": "other", "text": "x"},
        {"text": "x"},
        "block",
    ],
)
def test_a_text_block_is_closed(block: Any) -> None:
    message = {"role": "user", "content": [block]}
    with refused():
        gateway.validate_request(body(request(messages=[message])), profile())


def test_an_empty_text_block_is_admitted() -> None:
    message = {"role": "user", "content": [{"type": "text", "text": ""}]}
    assert gateway.validate_request(body(request(messages=[message])), profile()) == 1024


@pytest.mark.parametrize(
    "cache",
    [
        {},
        {"type": "ephemeral", "ttl": "2h"},
        {"type": "ephemeral", "ttl": None},
        {"type": "ephemeral", "ttl": "5m", "extra": 1},
        {"type": "short"},
        "ephemeral",
        {"type": "EPHEMERAL"},
    ],
)
def test_cache_control_is_closed(cache: Any) -> None:
    block = {"type": "text", "text": "x", "cache_control": cache}
    with refused():
        gateway.validate_request(body(request(system=[block])), profile())


@pytest.mark.parametrize("ttl", ["missing", "5m", "1h"])
def test_cache_control_admits_both_lifetimes_and_the_default(ttl: str) -> None:
    cache: dict[str, Any] = {"type": "ephemeral"}
    if ttl != "missing":
        cache["ttl"] = ttl
    block = {"type": "text", "text": "x", "cache_control": cache}
    assert gateway.validate_request(body(request(system=[block])), profile()) == 1024


def test_a_tool_use_block_belongs_to_the_assistant_only() -> None:
    use = {"type": "tool_use", "id": "t1", "name": "read_log", "input": {"n": 1}}
    assistant = {"role": "assistant", "content": [use]}
    assert gateway.validate_request(body(request(messages=[assistant])), profile()) == 1024
    user = {"role": "user", "content": [use]}
    with refused():
        gateway.validate_request(body(request(messages=[user])), profile())


@pytest.mark.parametrize(
    "use",
    [
        {"type": "tool_use", "name": "n", "input": {}},
        {"type": "tool_use", "id": "i", "input": {}},
        {"type": "tool_use", "id": "i", "name": "n"},
        {"type": "tool_use", "id": "", "name": "n", "input": {}},
        {"type": "tool_use", "id": "i", "name": "n", "input": []},
        {"type": "tool_use", "id": "i", "name": "n", "input": {}, "extra": 1},
        {"type": "tool_use", "id": "i" * 257, "name": "n", "input": {}},
    ],
)
def test_a_tool_use_block_is_closed(use: dict[str, Any]) -> None:
    message = {"role": "assistant", "content": [use]}
    with refused():
        gateway.validate_request(body(request(messages=[message])), profile())


def test_a_tool_use_block_admits_cache_control() -> None:
    use = {
        "type": "tool_use",
        "id": "t1",
        "name": "n",
        "input": {},
        "cache_control": {"type": "ephemeral"},
    }
    message = {"role": "assistant", "content": [use]}
    assert gateway.validate_request(body(request(messages=[message])), profile()) == 1024


def test_a_tool_result_block_belongs_to_the_user_only() -> None:
    result = {"type": "tool_result", "tool_use_id": "t1", "content": "ok"}
    user = {"role": "user", "content": [result]}
    assert gateway.validate_request(body(request(messages=[user])), profile()) == 1024
    assistant = {"role": "assistant", "content": [result]}
    with refused():
        gateway.validate_request(body(request(messages=[assistant])), profile())


@pytest.mark.parametrize(
    "result",
    [
        {"type": "tool_result", "content": "x"},
        {"type": "tool_result", "tool_use_id": "", "content": "x"},
        {"type": "tool_result", "tool_use_id": "t", "content": 5},
        {"type": "tool_result", "tool_use_id": "t", "content": "x", "is_error": 1},
        {"type": "tool_result", "tool_use_id": "t", "content": "x", "is_error": "no"},
        {"type": "tool_result", "tool_use_id": "t", "content": "x", "extra": 1},
        {
            "type": "tool_result",
            "tool_use_id": "t",
            "content": [{"type": "image", "source": {"type": "url", "url": "x"}}],
        },
    ],
)
def test_a_tool_result_block_is_closed(result: dict[str, Any]) -> None:
    message = {"role": "user", "content": [result]}
    with refused():
        gateway.validate_request(body(request(messages=[message])), profile())


def test_a_tool_result_admits_an_absent_content_and_a_bool_error_flag() -> None:
    message = {
        "role": "user",
        "content": [
            {"type": "tool_result", "tool_use_id": "t1"},
            {"type": "tool_result", "tool_use_id": "t2", "content": "x", "is_error": False},
            {
                "type": "tool_result",
                "tool_use_id": "t3",
                "content": "x",
                "cache_control": {"type": "ephemeral", "ttl": "1h"},
            },
        ],
    }
    assert gateway.validate_request(body(request(messages=[message])), profile()) == 1024


def test_a_custom_tool_defaults_its_type_and_accepts_an_explicit_one() -> None:
    for tool in (
        {"name": "n", "input_schema": {"type": "object"}},
        {"type": "custom", "name": "n", "input_schema": {"type": "object"}},
    ):
        value = request(tools=[tool], tool_choice={"type": "auto"})
        assert gateway.validate_request(body(value), profile()) == 1024


@pytest.mark.parametrize(
    "tool",
    [
        {"type": "web_search_20250305", "name": "n", "input_schema": {}},
        {"type": "custom ", "name": "n", "input_schema": {}},
        {"input_schema": {}},
        {"name": "", "input_schema": {}},
        {"name": "n"},
        {"name": "n", "input_schema": []},
        {"name": "n", "input_schema": {}, "description": 5},
        {"name": "n", "input_schema": {}, "extra": 1},
        "tool",
    ],
)
def test_a_tool_is_closed_and_typed_custom(tool: Any) -> None:
    with refused():
        gateway.validate_request(body(request(tools=[tool])), profile())


def test_tools_are_bounded_at_one_hundred_twenty_eight() -> None:
    tools = [{"name": f"t{i}", "input_schema": {}} for i in range(128)]
    assert gateway.validate_request(body(request(tools=tools)), profile()) == 1024
    with refused():
        gateway.validate_request(
            body(request(tools=tools + [{"name": "t", "input_schema": {}}])), profile()
        )


@pytest.mark.parametrize(
    "choice",
    [
        {"type": "auto"},
        {"type": "any"},
        {"type": "none"},
        {"type": "none", "disable_parallel_tool_use": True},
        {"type": "tool", "name": "n"},
    ],
)
def test_tool_choice_admits_its_four_types(choice: dict[str, Any]) -> None:
    assert gateway.validate_request(body(request(tool_choice=choice)), profile()) == 1024


@pytest.mark.parametrize(
    "choice",
    [
        {"type": "web"},
        {"type": "tool"},
        {"type": "auto", "name": "n"},
        {"type": "tool", "name": ""},
        {"type": "tool", "name": "n", "extra": 1},
        {"type": "auto", "disable_parallel_tool_use": 1},
        {"type": "auto", "disable_parallel_tool_use": "false"},
        "auto",
        {"name": "n"},
    ],
)
def test_tool_choice_is_closed(choice: Any) -> None:
    with refused():
        gateway.validate_request(body(request(tool_choice=choice)), profile())


def test_metadata_is_bounded_to_a_user_id() -> None:
    assert gateway.validate_request(body(request(metadata={})), profile()) == 1024
    assert (
        gateway.validate_request(body(request(metadata={"user_id": "u" * 256})), profile()) == 1024
    )
    for metadata in ({"user_id": "u" * 257}, {"user_id": 5}, {"user_id": "u", "x": 1}, [], "u"):
        with refused():
            gateway.validate_request(body(request(metadata=metadata)), profile())


@pytest.mark.parametrize(
    ("temperature", "accepted"),
    [
        (0, True),
        (1, True),
        (0.5, True),
        (1.0, True),
        (-0.1, False),
        (1.1, False),
        (True, False),
        (False, False),
        ("0.5", False),
        (None, False),
    ],
)
def test_temperature_is_a_bounded_number(temperature: Any, accepted: bool) -> None:
    if accepted:
        assert gateway.validate_request(body(request(temperature=temperature)), profile()) == 1024
    else:
        with refused():
            gateway.validate_request(body(request(temperature=temperature)), profile())


def test_stop_sequences_are_bounded_text() -> None:
    assert gateway.validate_request(body(request(stop_sequences=["s"] * 16)), profile()) == 1024
    assert gateway.validate_request(body(request(stop_sequences=["s" * 256])), profile()) == 1024
    for stops in (["s"] * 17, [""], [5], ["s" * 257], "END", {}):
        with refused():
            gateway.validate_request(body(request(stop_sequences=stops)), profile())


@pytest.mark.parametrize(
    ("stream", "accepted"),
    [(True, True), (False, True), ("yes", False), (1, False), (None, False)],
)
def test_stream_must_be_a_bool_when_present(stream: Any, accepted: bool) -> None:
    if accepted:
        assert gateway.validate_request(body(request(stream=stream)), profile()) == 1024
    else:
        with refused():
            gateway.validate_request(body(request(stream=stream)), profile())


def test_system_is_a_string_or_closed_text_blocks() -> None:
    assert gateway.validate_request(body(request(system="be nice")), profile()) == 1024
    assert gateway.validate_request(body(request(system=[])), profile()) == 1024
    blocks = [{"type": "text", "text": "a"}, {"type": "text", "text": "b"}]
    assert gateway.validate_request(body(request(system=blocks)), profile()) == 1024
    for system in (1, [5], [{"type": "image"}], [{"type": "text", "text": "x", "y": 1}]):
        with refused():
            gateway.validate_request(body(request(system=system)), profile())


def test_a_tool_name_is_bounded_text() -> None:
    assert (
        gateway.validate_request(
            body(request(tools=[{"name": "n" * 256, "input_schema": {}}])), profile()
        )
        == 1024
    )
    with refused():
        gateway.validate_request(
            body(request(tools=[{"name": "n" * 257, "input_schema": {}}])), profile()
        )


# --- the closed authorizers ---


class ProductionLaunches:
    def __init__(self, *, live: bool = True) -> None:
        self.calls: list[tuple[identity.LaunchPeer, str]] = []
        self.live = live
        self.on_require: Any = None

    async def require_launch(
        self, launch: identity.LaunchPeer, *, execution_config_digest: str
    ) -> None:
        self.calls.append((launch, execution_config_digest))
        if self.on_require is not None:
            self.on_require()
        if not self.live:
            raise RuntimeError("secret launch detail")


class CampaignControl:
    def __init__(self, *, fresh: Any = True) -> None:
        self.calls: list[tuple[str, Any]] = []
        self.fresh = fresh
        self.on_require: Any = None
        self.on_consume: Any = None

    async def require_launch(
        self, launch_id: str, *, namespace: str, pod_name: str, pod_uid: str
    ) -> None:
        self.calls.append(("require", (launch_id, namespace, pod_name, pod_uid)))
        if self.on_require is not None:
            self.on_require()

    async def consume(
        self,
        operation_id: str,
        *,
        launch_id: str,
        pod_uid: str,
        request_sha256: str,
        output_tokens: int,
        spend_microusd: int,
    ) -> Any:
        self.calls.append(
            (
                "consume",
                (operation_id, launch_id, pod_uid, request_sha256, output_tokens, spend_microusd),
            )
        )
        if self.on_consume is not None:
            self.on_consume()
        return self.fresh


def test_the_production_authorizer_requires_a_launch_source_and_a_real_profile() -> None:
    with refused():
        gateway.ProductionModelAuthorizer(object(), profile())
    with refused():
        gateway.ProductionModelAuthorizer(ProductionLaunches(), object())  # type: ignore[arg-type]
    assert repr(gateway.ProductionModelAuthorizer(ProductionLaunches(), profile())) == (
        "ProductionModelAuthorizer()"
    )


def test_the_production_authorizer_passes_the_peer_and_its_own_digest() -> None:
    launches = ProductionLaunches()
    authorizer = gateway.ProductionModelAuthorizer(launches, profile())
    owner = peer(authority="production")
    run(authorizer.authorize(owner, "b" * 64, profile().charge(1)))
    assert launches.calls == [(owner, DIGEST)]


@pytest.mark.parametrize("launch_peer", [peer(), object(), None, "peer"])
def test_the_production_authorizer_refuses_anything_but_a_production_peer(
    launch_peer: Any,
) -> None:
    with refused():
        run(
            gateway.ProductionModelAuthorizer(ProductionLaunches(), profile()).authorize(
                launch_peer, "b" * 64, profile().charge(1)
            )
        )


def test_the_production_authorizer_refuses_a_launch_that_is_not_live() -> None:
    launches = ProductionLaunches(live=False)
    with refused() as caught:
        run(
            gateway.ProductionModelAuthorizer(launches, profile()).authorize(
                peer(authority="production"), "b" * 64, profile().charge(1)
            )
        )
    assert "secret launch detail" not in str(caught.value)
    assert caught.value.__cause__ is None and caught.value.__context__ is None


def test_the_commissioning_authorizer_requires_both_control_calls() -> None:
    with refused():
        gateway.CommissioningModelAuthorizer(object())
    with refused():
        gateway.CommissioningModelAuthorizer(
            type("OnlyRequire", (), {"require_launch": object()})()
        )
    with refused():
        gateway.CommissioningModelAuthorizer(type("OnlyConsume", (), {"consume": object()})())
    assert repr(gateway.CommissioningModelAuthorizer(CampaignControl())) == (
        "CommissioningModelAuthorizer()"
    )


@pytest.mark.parametrize("launch_peer", [peer(authority="production"), object(), None])
def test_the_commissioning_authorizer_refuses_anything_but_a_commissioning_peer(
    launch_peer: Any,
) -> None:
    with refused():
        run(
            gateway.CommissioningModelAuthorizer(CampaignControl()).authorize(
                launch_peer, "b" * 64, gateway.WorstCaseCharge(1, 1)
            )
        )


@pytest.mark.parametrize("charge", [object(), None, (1, 1), "charge"])
def test_the_commissioning_authorizer_requires_a_worst_case_charge(charge: Any) -> None:
    with refused():
        run(
            gateway.CommissioningModelAuthorizer(CampaignControl()).authorize(
                peer(), "b" * 64, charge
            )
        )


@pytest.mark.parametrize(
    "request_sha256",
    ["A" * 64, "a" * 63, "a" * 65, "a" * 63 + "g", "", 5, None],
)
def test_the_commissioning_authorizer_requires_a_lowercase_digest(
    request_sha256: Any,
) -> None:
    with refused():
        run(
            gateway.CommissioningModelAuthorizer(CampaignControl()).authorize(
                peer(), request_sha256, gateway.WorstCaseCharge(1, 1)
            )
        )


def test_the_commissioning_authorizer_binds_the_launch_before_consuming() -> None:
    control = CampaignControl()
    charge = gateway.WorstCaseCharge(output_tokens=7, spend_microusd=9)
    run(gateway.CommissioningModelAuthorizer(control).authorize(peer(), "c" * 64, charge))
    assert control.calls[0] == ("require", (LAUNCH, NAMESPACE, POD, POD_UID))
    (name, arguments) = control.calls[1]
    assert name == "consume"
    operation_id, launch_id, pod_uid, digest, output_tokens, spend = arguments
    assert uuid.UUID(operation_id).version == 4
    assert (launch_id, pod_uid, digest, output_tokens, spend) == (
        LAUNCH,
        POD_UID,
        "c" * 64,
        7,
        9,
    )


def test_each_commissioning_call_consumes_a_new_operation() -> None:
    control = CampaignControl()
    authorizer = gateway.CommissioningModelAuthorizer(control)
    run(authorizer.authorize(peer(), "c" * 64, gateway.WorstCaseCharge(1, 1)))
    run(authorizer.authorize(peer(), "c" * 64, gateway.WorstCaseCharge(1, 1)))
    operations = [arguments[0] for _, arguments in control.calls if _ == "consume"]
    assert len(operations) == 2 and operations[0] != operations[1]


@pytest.mark.parametrize("fresh", [False, None, 1, 0, "yes"])
def test_the_commissioning_authorizer_refuses_a_replayed_dispatch(fresh: Any) -> None:
    with refused():
        run(
            gateway.CommissioningModelAuthorizer(CampaignControl(fresh=fresh)).authorize(
                peer(), "c" * 64, gateway.WorstCaseCharge(1, 1)
            )
        )


def test_the_commissioning_authorizer_refuses_a_failing_control() -> None:
    control = CampaignControl()
    control.on_consume = lambda: (_ for _ in ()).throw(RuntimeError("secret control"))
    with refused() as caught:
        run(
            gateway.CommissioningModelAuthorizer(control).authorize(
                peer(), "c" * 64, gateway.WorstCaseCharge(1, 1)
            )
        )
    assert "secret control" not in str(caught.value)


# --- the production registry adapter ---


def running_registry(tmp_path: Path, digest: str) -> tuple[Any, Any]:
    location = tmp_path.resolve() / "registry"
    location.mkdir(mode=0o700)
    registry = registry_vectors.open_registry(location)
    row = registry_vectors.create(
        registry, ownership=registry_vectors.ownership(execution_config_digest=digest)
    )
    row = registry_vectors.objects(registry, row)
    row = registry.transition(registry_vectors.OWNER, row.launch_id, row.revision, "idle")
    started = registry.begin_operation(
        registry_vectors.OWNER,
        row.launch_id,
        row.revision,
        registry_vectors.OPERATION,
        "start",
        registry_vectors.DIGEST,
    )
    row = registry.finish_operation(
        registry_vectors.OWNER,
        row.launch_id,
        started.revision,
        registry_vectors.OPERATION,
        "applied",
        epoch=registry_vectors.EPOCH,
        state="running",
    )
    return registry, row


def test_the_registry_adapter_requires_the_registry_and_a_principal() -> None:
    with refused():
        gateway.RegistryProductionLaunches(object(), worker_principal_id="w")  # type: ignore[arg-type]


@pytest.mark.parametrize("principal", ["", "x" * 257, 5, None])
def test_the_registry_adapter_bounds_its_principal(tmp_path: Path, principal: Any) -> None:
    registry, _ = running_registry(tmp_path, DIGEST)
    with registry:
        with refused():
            gateway.RegistryProductionLaunches(registry, worker_principal_id=principal)


def test_the_registry_adapter_admits_the_running_row_of_this_pod(tmp_path: Path) -> None:
    registry, row = running_registry(tmp_path, DIGEST)
    with registry:
        launches = gateway.RegistryProductionLaunches(
            registry, worker_principal_id=registry_vectors.OWNER
        )
        exact = peer(
            authority="production",
            launch_id=row.launch_id,
            namespace=row.objects.namespace,
            pod_name=row.objects.pod_name,
            pod_uid=row.objects.pod_uid,
        )
        run(launches.require_launch(exact, execution_config_digest=DIGEST))
        assert repr(launches) == "RegistryProductionLaunches()"


def test_the_registry_adapter_refuses_every_mismatched_fact(tmp_path: Path) -> None:
    registry, row = running_registry(tmp_path, DIGEST)
    with registry:
        launches = gateway.RegistryProductionLaunches(
            registry, worker_principal_id=registry_vectors.OWNER
        )
        base = dict(
            authority="production",
            launch_id=row.launch_id,
            namespace=row.objects.namespace,
            pod_name=row.objects.pod_name,
            pod_uid=row.objects.pod_uid,
        )
        for change in (
            {"namespace": "other-ns"},
            {"pod_name": "other-pod"},
            {"pod_uid": registry_vectors.SERVICE_UID},
            {"launch_id": "b0000000-0000-4000-8000-0000000000ff"},
        ):
            with refused():
                run(
                    launches.require_launch(peer(**(base | change)), execution_config_digest=DIGEST)
                )
        for digest in ("A" * 64, "a" * 63, "b" * 64):
            with refused():
                run(launches.require_launch(peer(**base), execution_config_digest=digest))
        with refused():
            run(launches.require_launch(object(), execution_config_digest=DIGEST))


def test_the_registry_adapter_refuses_a_row_that_is_not_running(tmp_path: Path) -> None:
    location = tmp_path.resolve() / "idle"
    location.mkdir(mode=0o700)
    registry = registry_vectors.open_registry(location)
    row = registry_vectors.idle(registry)
    with registry:
        launches = gateway.RegistryProductionLaunches(
            registry, worker_principal_id=registry_vectors.OWNER
        )
        launch = peer(
            authority="production",
            launch_id=row.launch_id,
            namespace="acme",
            pod_name="acme-pod",
            pod_uid=POD_UID,
        )
        assert row.state == "idle"
        with refused():
            run(launches.require_launch(launch, execution_config_digest=DIGEST))


def test_an_upstream_reply_hides_its_body_from_repr() -> None:
    reply = gateway.UpstreamReply(200, "application/json", b'{"secret":"body"}')
    assert repr(reply) == "UpstreamReply()"
    assert (reply.status, reply.content_type, reply.body) == (
        200,
        "application/json",
        b'{"secret":"body"}',
    )


# --- the served gateway ---


class Upstream:
    """Synthetic fixed-origin provider recording every forwarded body."""

    def __init__(
        self,
        reply: gateway.UpstreamReply | None = None,
        *,
        error: bool = False,
    ) -> None:
        self.bodies: list[bytes] = []
        self.reply = reply or gateway.UpstreamReply(200, "application/json", b'{"id":"msg"}')
        self.error = error

    async def post(self, raw: bytes) -> gateway.UpstreamReply:
        self.bodies.append(raw)
        if self.error:
            raise RuntimeError("upstream secret sk-example")
        return self.reply


class Served:
    def __init__(
        self,
        tmp_path: Path,
        *,
        authority: str = "commissioning",
        upstream: Upstream | None = None,
        profile_: gateway.GatewayProfile | None = None,
    ) -> None:
        self.root = certificates(tmp_path / "pki")
        self.pods = Pods(pod())
        self.peers = identity.PeerRegistry(identity.PodFacts(self.pods))
        self.authority = authority
        self.upstream = upstream or Upstream()
        self.production = ProductionLaunches()
        self.control = CampaignControl()
        self.profile = profile_ or profile()

    def build(self, *, commissioning: bool = True) -> gateway.ProviderGateway:
        return gateway.ProviderGateway(
            profile=self.profile,
            peers=self.peers,
            production=gateway.ProductionModelAuthorizer(self.production, self.profile),
            commissioning=(
                gateway.CommissioningModelAuthorizer(self.control) if commissioning else None
            ),
            upstream=self.upstream,
        )

    @asynccontextmanager
    async def serving(self, *, commissioning: bool = True) -> Any:
        await self.peers.register(peer(authority=self.authority))
        server = self.build(commissioning=commissioning)
        runner = server.runner()
        await runner.setup()
        context = ssl.create_default_context(ssl.Purpose.CLIENT_AUTH)
        context.load_cert_chain(self.root / "server.pem", self.root / "server.key")
        site = gateway.web.TCPSite(runner, "127.0.0.1", 0, ssl_context=context)
        await site.start()
        try:
            async with httpx.AsyncClient(
                base_url=f"https://127.0.0.1:{runner.addresses[0][1]}",
                verify=ssl.create_default_context(cafile=str(self.root / "ca.pem")),
                trust_env=False,
                timeout=5,
            ) as http:
                yield http
        finally:
            await runner.cleanup()


def test_the_gateway_constructor_is_closed(tmp_path: Path) -> None:
    served = Served(tmp_path)
    production = gateway.ProductionModelAuthorizer(served.production, served.profile)
    commissioning = gateway.CommissioningModelAuthorizer(served.control)
    with refused():
        gateway.ProductionModelAuthorizer(served.production, object())  # type: ignore[arg-type]
    with refused():
        gateway.ProductionModelAuthorizer(object(), served.profile)  # type: ignore[arg-type]
    for kwargs in (
        {"production": commissioning, "commissioning": None},
        {"production": production, "commissioning": production},
        {"production": production, "commissioning": object()},
        {"production": production, "commissioning": None, "profile": object()},
        {"production": production, "commissioning": None, "peers": object()},
        {"production": production, "commissioning": None, "upstream": object()},
        {"production": production, "commissioning": None, "upstream": None},
    ):
        arguments = {
            "profile": served.profile,
            "peers": served.peers,
            "upstream": served.upstream,
        } | kwargs
        with refused():
            gateway.ProviderGateway(**arguments)


def test_the_gateway_application_is_wired_to_the_measured_bounds(tmp_path: Path) -> None:
    served = Served(tmp_path)
    built = served.build()
    assert repr(built) == "ProviderGateway()"
    assert built.application._client_max_size == 1_048_576
    assert len(built.application.middlewares) == 1
    assert built.application._handler_args == {"auto_decompress": False}
    routes = list(built.application.router.routes())
    assert [(route.method, route.resource.canonical) for route in routes] == [("*", "/{tail}")]
    assert isinstance(built.runner(), identity.PeerBoundRunner)
    assert set(built._authorizers) == {"production", "commissioning"}
    assert set(served.build(commissioning=False)._authorizers) == {"production"}


def test_the_refusal_middleware_answers_403_with_the_fixed_text(tmp_path: Path) -> None:
    served = Served(tmp_path)
    built = served.build()

    async def explode(_request: Any) -> web.StreamResponse:
        raise RuntimeError("secret handler detail")

    async def succeed(_request: Any) -> web.StreamResponse:
        return web.Response(text="fine")

    response = run(built._refusals(object(), explode))
    assert response.status == 403
    assert response.text == "provider gateway request refused"
    assert "secret handler detail" not in response.text
    assert run(built._refusals(object(), succeed)).text == "fine"


def test_a_commissioning_launch_consumes_the_measured_charge(tmp_path: Path) -> None:
    async def scenario() -> None:
        served = Served(tmp_path)
        raw = body()
        async with served.serving() as http:
            response = await http.post("/v1/messages", content=raw)
        assert response.status_code == 200
        charge = served.profile.charge(1024)
        assert served.upstream.bodies == [raw]
        assert served.control.calls[0] == ("require", (LAUNCH, NAMESPACE, POD, POD_UID))
        (_, arguments) = served.control.calls[1]
        assert arguments[3] == hashlib.sha256(raw).hexdigest()
        assert (arguments[4], arguments[5]) == (charge.output_tokens, charge.spend_microusd)
        assert served.production.calls == []

    run(scenario())


def test_a_production_launch_authorizes_with_the_peer_digest_and_charge(tmp_path: Path) -> None:
    async def scenario() -> None:
        served = Served(tmp_path, authority="production")
        owner = peer(authority="production")
        raw = body()
        async with served.serving() as http:
            response = await http.post("/v1/messages", content=raw)
        assert response.status_code == 200
        assert served.upstream.bodies == [raw]
        assert served.production.calls == [(owner, DIGEST)]
        assert served.control.calls == []

    run(scenario())


def test_an_authority_without_an_authorizer_refuses(tmp_path: Path) -> None:
    async def scenario() -> None:
        served = Served(tmp_path)
        async with served.serving(commissioning=False) as http:
            response = await http.post("/v1/messages", content=body())
        assert response.status_code == 403
        assert served.upstream.bodies == [] and served.production.calls == []

    run(scenario())


def test_the_peer_is_rechecked_after_production_authorization(tmp_path: Path) -> None:
    async def scenario() -> None:
        served = Served(tmp_path, authority="production")
        served.production.on_require = served.pods.objects.clear
        async with served.serving() as http:
            response = await http.post("/v1/messages", content=body())
        assert response.status_code == 403
        assert served.upstream.bodies == []

    run(scenario())


@pytest.mark.parametrize(
    ("reply", "accepted"),
    [
        (gateway.UpstreamReply(200, "text/event-stream", b"data: x"), True),
        (gateway.UpstreamReply(200, "application/json", b"{}"), True),
        (gateway.UpstreamReply(200, "application/json; charset=utf-8", b"{}"), False),
        (gateway.UpstreamReply(200, "text/html", b"{}"), False),
        (gateway.UpstreamReply(201, "application/json", b"{}"), False),
        (gateway.UpstreamReply(204, "application/json", b""), False),
        (gateway.UpstreamReply(200, "application/json", bytearray(b"{}")), False),
        (gateway.UpstreamReply(200, "application/json", "text"), False),
    ],
)
def test_an_upstream_reply_must_be_200_bounded_bytes_of_an_allowed_type(
    tmp_path: Path, reply: Any, accepted: bool
) -> None:
    async def scenario() -> None:
        served = Served(tmp_path, upstream=Upstream(reply))
        async with served.serving() as http:
            response = await http.post("/v1/messages", content=body())
        if accepted:
            assert response.status_code == 200
            assert response.content == reply.body
            assert response.headers["content-type"].startswith(reply.content_type)
        else:
            assert response.status_code == 403
            assert response.text == "provider gateway request refused"

    run(scenario())


def test_an_upstream_reply_body_is_bounded_by_max_reply(tmp_path: Path) -> None:
    async def scenario() -> None:
        exact = Served(
            tmp_path,
            upstream=Upstream(gateway.UpstreamReply(200, "application/json", b"x" * 8_388_608)),
        )
        async with exact.serving() as http:
            response = await http.post("/v1/messages", content=body())
        assert response.status_code == 200 and len(response.content) == 8_388_608
        over = Served(
            tmp_path,
            upstream=Upstream(gateway.UpstreamReply(200, "application/json", b"x" * 8_388_609)),
        )
        async with over.serving() as http:
            response = await http.post("/v1/messages", content=body())
        assert response.status_code == 403
        assert over.upstream.bodies != []

    run(scenario())


def test_an_upstream_failure_refuses_without_echoing_its_detail(tmp_path: Path) -> None:
    async def scenario() -> None:
        served = Served(tmp_path, upstream=Upstream(error=True))
        async with served.serving() as http:
            response = await http.post("/v1/messages", content=body())
        assert response.status_code == 403
        assert response.text == "provider gateway request refused"
        assert "sk-example" not in response.text

    run(scenario())


@pytest.mark.parametrize(
    ("method", "path", "headers", "accepted"),
    [
        ("POST", "/v1/messages", {}, True),
        ("POST", "/v1/messages", {"Content-Encoding": "identity"}, True),
        ("POST", "/v1/messages", {"Content-Encoding": "gzip"}, False),
        ("GET", "/v1/messages", {}, False),
        ("PUT", "/v1/messages", {}, False),
        ("POST", "/v1/messages/", {}, False),
        ("POST", "/v1/messages/count_tokens", {}, False),
        ("POST", "/v1/messages?beta=true", {}, False),
        ("POST", "/v1/complete", {}, False),
    ],
)
def test_only_the_fixed_route_and_method_reach_the_upstream(
    tmp_path: Path, method: str, path: str, headers: dict[str, str], accepted: bool
) -> None:
    async def scenario() -> None:
        served = Served(tmp_path)
        async with served.serving() as http:
            response = await http.request(method, path, content=body(), headers=headers)
        if accepted:
            assert response.status_code == 200
            assert served.upstream.bodies == [body()]
        else:
            assert response.status_code in (403, 413)
            assert served.upstream.bodies == []
            assert [name for name, _ in served.control.calls if name == "consume"] == []

    run(scenario())


def test_a_chunked_body_over_max_body_refuses_before_consuming(tmp_path: Path) -> None:
    async def scenario() -> None:
        served = Served(tmp_path)

        async def chunks() -> Any:
            for _ in range(20):
                yield b" " * 65_536

        async with served.serving() as http:
            response = await http.post("/v1/messages", content=chunks())
        assert response.status_code in (403, 413)
        assert served.upstream.bodies == []
        assert [name for name, _ in served.control.calls if name == "consume"] == []

    run(scenario())


def test_the_gateway_reloads_the_profile_charge_for_each_request(tmp_path: Path) -> None:
    """A mutated bound or echoed ceiling changes what the control is asked to consume."""

    async def scenario() -> None:
        served = Served(tmp_path, profile_=profile(max_output=64))
        raw = body(request(max_tokens=37))
        async with served.serving() as http:
            response = await http.post("/v1/messages", content=raw)
        assert response.status_code == 200
        charge = served.profile.charge(37)
        assert charge != served.profile.charge(36)
        (_, arguments) = served.control.calls[1]
        assert (arguments[4], arguments[5]) == (37, charge.spend_microusd)

    run(scenario())


def test_the_exact_max_body_is_forwarded_byte_for_byte(tmp_path: Path) -> None:
    async def scenario() -> None:
        served = Served(tmp_path)
        raw = body()
        padded = raw + b" " * (gateway.MAX_BODY - len(raw))
        async with served.serving() as http:
            response = await http.post("/v1/messages", content=padded)
        assert response.status_code == 200
        assert served.upstream.bodies == [padded]

    run(scenario())
