"""Mutation-targeted coverage for ``curie_worker.factory_credit``.

The existing ``test_factory_credit.py`` covers the integration path. This file
pins the small helpers, the exact OpenRouter response classification matrix,
the request arguments, the advisory-lock sequence, and the SQL literals the
writer depends on. Every assertion is on a concrete value, branch or call
argument, so a flipped comparison, changed constant or altered string fails.
"""

from __future__ import annotations

import asyncio
import logging
from datetime import UTC, datetime, timedelta
from decimal import Decimal

import curie_worker.factory_credit as factory_credit
import httpx
import pytest
from curie_worker.config import WorkerConfig
from curie_worker.factory_credit import (
    DEFAULT_OPENROUTER_API,
    EXPIRY_SECONDS,
    INTERVAL_SECONDS,
    LOCK_CLASS_ID,
    LOCK_OBJECT_ID,
    OPENROUTER_API_ENV,
    OPENROUTER_HOST,
    READ_DEADLINE_SECONDS,
    CreditObservation,
    FactoryCreditLoop,
    canonical_minimum,
    observe,
    read_openrouter,
    subject_digest,
)

KEY = "fixture-key"
OPENROUTER_BASE = "https://openrouter.ai/api"
KEY_HIGH = {"data": {"limit": 100, "limit_remaining": 50}}
KEY_LOW = {"data": {"limit": 100, "limit_remaining": 3}}
CREDITS_HIGH = {"data": {"total_credits": 20, "total_usage": 0}}
CREDITS_LOW = {"data": {"total_credits": 1, "total_usage": 0}}
# Digests pinned against the unmodified module, so any change to the payload
# keys, the separators, the sort order or the prefix fails.
DIGEST_OPENROUTER_10 = "sha256:fa72686eae6da7b902f52b587a792df782bd9a09c1eae8079006f5ed510cc535"
DIGEST_OPENROUTER_0 = "sha256:6d290b83d421ed6a01e10e3a46504c87b1e020864ecf282623cc18428d197461"
DIGEST_UNSUPPORTED_EXAMPLE_10 = (
    "sha256:350e8d317a3400b5d174bdb1bc630b72e4e284d000b6fcb746dedbb8b0e4c3a1"
)
DIGEST_UNSUPPORTED_EMPTY_10 = (
    "sha256:c29e7356edda093779ec66d90bbeffbae71373b101fff609ed4adfdc38b25696"
)


def _ok(status: int, body: object | None = None) -> httpx.Response:
    if body is None:
        return httpx.Response(status)
    return httpx.Response(status, json=body)


def make_config(**overrides: object) -> WorkerConfig:
    values: dict[str, object] = {
        "credentials": KEY,
        "model_base_url": OPENROUTER_BASE,
        "factory_min_model_credit_usd": 10,
    }
    values.update(overrides)
    return WorkerConfig(**values)  # type: ignore[arg-type]


class Script:
    def __init__(self, steps: list[object]) -> None:
        self.steps = list(steps)
        self.requests: list[httpx.Request] = []

    def __call__(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        if not self.steps:
            raise AssertionError(f"unexpected request {request.method} {request.url.path}")
        step = self.steps.pop(0)
        if isinstance(step, BaseException):
            raise step
        if not isinstance(step, httpx.Response):
            raise AssertionError("script step is not a response")
        return step


async def _classify(
    *,
    minimum: Decimal = Decimal("10"),
    key_code: int | None = None,
    key_body: object | None = None,
    credits_code: int | None = None,
    credits_body: object | None = None,
) -> CreditObservation:
    return factory_credit._classify(
        minimum=minimum,
        key_code=key_code,
        key_body=key_body,
        credits_code=credits_code,
        credits_body=credits_body,
    )


async def _read(script: Script, *, minimum: Decimal = Decimal("10")) -> CreditObservation:
    async with httpx.AsyncClient(transport=httpx.MockTransport(script)) as client:
        return await read_openrouter(
            KEY,
            minimum=minimum,
            api_url="https://credit.fixture.test/api/v1",
            client=client,
        )


def run(coro):
    return asyncio.run(coro)


# --------------------------------------------------------------------------
# Constants and canonical_minimum / subject_digest
# --------------------------------------------------------------------------


def test_module_constants_are_exact() -> None:
    assert INTERVAL_SECONDS == 300
    assert EXPIRY_SECONDS == 900
    assert LOCK_CLASS_ID == 5581
    assert LOCK_OBJECT_ID == 300
    assert DEFAULT_OPENROUTER_API == "https://openrouter.ai/api/v1"
    assert OPENROUTER_API_ENV == "CURIE_OPENROUTER_API_URL"
    assert OPENROUTER_HOST == "openrouter.ai"
    assert READ_DEADLINE_SECONDS == 10.0


def test_module_timeout_carries_the_connect_and_read_values() -> None:
    timeout = factory_credit._TIMEOUT
    assert timeout.connect == 5.0
    assert timeout.read == 10.0
    assert timeout.write == 10.0
    assert timeout.pool == 10.0


def test_lock_arguments_name_the_constant_ids() -> None:
    assert factory_credit._LOCK_ARGS == {"classid": LOCK_CLASS_ID, "objid": LOCK_OBJECT_ID}
    assert LOCK_CLASS_ID != LOCK_OBJECT_ID


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        (Decimal("10"), "10"),
        (Decimal("10.0"), "10"),
        (Decimal("10.50"), "10.5"),
        (Decimal("100.000"), "100"),
        (Decimal("0.000"), "0"),
        (Decimal("0"), "0"),
        (Decimal("0E-10"), "0"),
        (Decimal("1E+3"), "1000"),
        (Decimal("0.000001"), "0.000001"),
        (Decimal("-10.0"), "-10"),
        (Decimal("-0.50"), "-0.5"),
    ],
)
def test_canonical_minimum_gives_one_spelling(value: Decimal, expected: str) -> None:
    assert canonical_minimum(value) == expected


def test_canonical_minimum_keeps_a_negative_zero_sign() -> None:
    # A bare Decimal() renders "0"; a negative zero keeps its sign because the
    # strip path never empties the string.
    assert canonical_minimum(Decimal()) == "0"
    assert canonical_minimum(Decimal("-0")) == "-0"


def test_subject_digest_is_pinned_and_shape_is_sha256() -> None:
    digest = subject_digest("openrouter", "openrouter.ai", Decimal("10"))
    assert digest == DIGEST_OPENROUTER_10
    assert digest.startswith("sha256:")
    assert len(digest) == len("sha256:") + 64
    assert canonical_minimum(Decimal("10.0")) == "10"
    assert subject_digest("openrouter", "openrouter.ai", Decimal("10.0")) == DIGEST_OPENROUTER_10


def test_subject_digest_depends_on_each_field_independently() -> None:
    base = subject_digest("openrouter", "openrouter.ai", Decimal("10"))
    assert subject_digest("unsupported", "openrouter.ai", Decimal("10")) != base
    assert subject_digest("openrouter", "other.example", Decimal("10")) != base
    assert subject_digest("openrouter", "openrouter.ai", Decimal("0.1")) != base
    assert subject_digest("openrouter", "openrouter.ai", Decimal("0")) == DIGEST_OPENROUTER_0


def test_subject_digest_is_ascii_folded_through_ensure_ascii_false() -> None:
    # ensure_ascii=False keeps a non-ASCII provider name as UTF-8 bytes.
    assert (
        subject_digest("providér", "host.fixture", Decimal("3.17"))
        == "sha256:09c56fe9f4ead2532ccf675a329d30ce3018bcd2f9851f0bed45fc9cae98c4e4"
    )


def test_subject_digest_for_an_unsupported_empty_host_is_pinned() -> None:
    assert subject_digest("unsupported", "", Decimal("10")) == DIGEST_UNSUPPORTED_EMPTY_10
    assert (
        subject_digest("unsupported", "example.test", Decimal("10"))
        == DIGEST_UNSUPPORTED_EXAMPLE_10
    )


# --------------------------------------------------------------------------
# Small helpers: _minimum, _host, _api_url, _number, _json
# --------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("value", "expected"),
    [(10, Decimal("10")), (0.1, Decimal("0.1")), (3.17, Decimal("3.17")), (0, Decimal("0"))],
)
def test_minimum_uses_the_str_round_trip_not_the_binary_float(
    value: float, expected: Decimal
) -> None:
    assert factory_credit._minimum(value) == expected
    # The str() round trip is what keeps 0.1 from becoming 0.1000000000000000055.
    assert factory_credit._minimum(0.1) == Decimal("0.1")


@pytest.mark.parametrize(
    ("base_url", "expected"),
    [
        ("", ""),
        ("https://openrouter.ai/api", "openrouter.ai"),
        ("https://OpenRouter.AI/api", "openrouter.ai"),
        ("https://openrouter.ai:8443/x", "openrouter.ai"),
        ("https://user:pw@openrouter.ai", "openrouter.ai"),
        ("https://[::1]:443/x", "::1"),
        ("not a url", ""),
        ("https://", ""),
        (" file:///tmp/x", ""),
    ],
)
def test_host_lowercases_and_returns_empty_for_an_unparseable_url(
    base_url: str, expected: str
) -> None:
    assert factory_credit._host(base_url) == expected


def test_api_url_defaults_strips_and_trims_a_trailing_slash() -> None:
    assert factory_credit._api_url({}) == DEFAULT_OPENROUTER_API
    assert factory_credit._api_url({OPENROUTER_API_ENV: ""}) == DEFAULT_OPENROUTER_API
    assert factory_credit._api_url({OPENROUTER_API_ENV: "   "}) == DEFAULT_OPENROUTER_API
    assert (
        factory_credit._api_url({OPENROUTER_API_ENV: "  https://x.test/api/  "})
        == "https://x.test/api"
    )
    assert (
        factory_credit._api_url({OPENROUTER_API_ENV: "https://x.test/api///"})
        == "https://x.test/api"
    )


@pytest.mark.parametrize("value", [True, False, "5", None, Decimal("5"), [5], {"a": 5}])
def test_number_rejects_bools_strings_and_non_numbers(value: object) -> None:
    assert factory_credit._number(value) is None


@pytest.mark.parametrize(
    ("value", "expected"),
    [(5, Decimal("5")), (1.5, Decimal("1.5")), (0.1, Decimal("0.1")), (0, Decimal("0"))],
)
def test_number_accepts_ints_and_floats(value: object, expected: Decimal) -> None:
    assert factory_credit._number(value) == expected


@pytest.mark.parametrize(
    ("payload", "expected"),
    [
        (b"not json", None),
        (b"null", None),
        (b"true", True),
        (b"[1, 2]", [1, 2]),
        (b'"x"', "x"),
        (b"3", 3),
        (b"1.5", 1.5),
        (b'{"a": 1}', {"a": 1}),
    ],
)
def test_json_returns_the_decoded_body_or_none(payload: bytes, expected: object) -> None:
    assert factory_credit._json(httpx.Response(200, content=payload)) == expected


# --------------------------------------------------------------------------
# _declared_names / _credential
# --------------------------------------------------------------------------


def test_declared_names_defaults_to_the_credentials_env() -> None:
    assert factory_credit._declared_names({}) == (factory_credit.CREDENTIALS_ENV,)
    assert factory_credit._declared_names({factory_credit.MODEL_ENV_KEY_ENV: "   "}) == (
        factory_credit.CREDENTIALS_ENV,
    )


def test_declared_names_accepts_a_bare_name_and_a_quoted_name() -> None:
    assert factory_credit._declared_names({factory_credit.MODEL_ENV_KEY_ENV: "MY_KEY"}) == (
        "MY_KEY",
    )
    assert factory_credit._declared_names({factory_credit.MODEL_ENV_KEY_ENV: '"MY_KEY"'}) == (
        "MY_KEY",
    )


def test_declared_names_accepts_a_list_and_strips_blank_entries() -> None:
    raw = '[" A ", "", "B"]'
    assert factory_credit._declared_names({factory_credit.MODEL_ENV_KEY_ENV: raw}) == ("A", "B")


@pytest.mark.parametrize(
    "raw",
    ["[]", "[1]", "5", "true", '{"a": 1}', '["CURIE_OTHER"]', '"CURIE_OTHER"'],
)
def test_declared_names_refuses_bad_declarations(raw: str) -> None:
    assert factory_credit._declared_names({factory_credit.MODEL_ENV_KEY_ENV: raw}) is None


def test_declared_names_allows_curie_credentials_itself() -> None:
    raw = f'"{factory_credit.CREDENTIALS_ENV}"'
    assert factory_credit._declared_names({factory_credit.MODEL_ENV_KEY_ENV: raw}) == (
        factory_credit.CREDENTIALS_ENV,
    )


def test_credential_returns_the_first_nonempty_value_or_empty_string() -> None:
    assert factory_credit._credential({}) == ""
    assert factory_credit._credential({factory_credit.CREDENTIALS_ENV: ""}) == ""
    assert factory_credit._credential({factory_credit.CREDENTIALS_ENV: "first"}) == "first"


def test_credential_walks_declared_names_in_order() -> None:
    env = {factory_credit.MODEL_ENV_KEY_ENV: '["A", "B"]', "A": "", "B": "v"}
    assert factory_credit._credential(env) == "v"
    env = {factory_credit.MODEL_ENV_KEY_ENV: '["A", "B"]', "A": "first", "B": "second"}
    assert factory_credit._credential(env) == "first"


def test_credential_returns_none_for_a_refused_declaration() -> None:
    env = {factory_credit.MODEL_ENV_KEY_ENV: '"CURIE_OTHER"', "CURIE_OTHER": "v"}
    assert factory_credit._credential(env) is None


# --------------------------------------------------------------------------
# _key_half / _account_half / _classify matrix
# --------------------------------------------------------------------------


def test_key_half_null_limit_satisfies_and_reads_before_remaining() -> None:
    assert factory_credit._key_half({"data": {"limit": None}}, Decimal("10")) == "ok"
    # A non-null limit with a sufficient remainder is ok.
    assert factory_credit._key_half(
        {"data": {"limit": 5, "limit_remaining": 50}}, Decimal("10")
    ) == ("ok")


def test_key_half_compares_remaining_against_the_minimum_with_ge() -> None:
    minimum = Decimal("10")
    assert factory_credit._key_half({"data": {"limit_remaining": 10}}, minimum) == "ok"
    assert factory_credit._key_half({"data": {"limit_remaining": 9.999}}, minimum) == "low"


@pytest.mark.parametrize(
    "payload",
    [
        None,
        [],
        "x",
        {},
        {"data": None},
        {"data": []},
        {"data": {}},
        {"data": {"limit_remaining": "5"}},
        {"data": {"limit_remaining": True}},
    ],
)
def test_key_half_is_unreadable_without_a_numeric_limit_remaining(payload: object) -> None:
    assert factory_credit._key_half(payload, Decimal("10")) == "unreadable"


def test_account_half_subtracts_usage_from_total_with_ge() -> None:
    minimum = Decimal("10")
    assert factory_credit._account_half(
        {"data": {"total_credits": 20, "total_usage": 10}}, minimum
    ) == ("ok")
    assert factory_credit._account_half(
        {"data": {"total_credits": 20, "total_usage": 10.001}}, minimum
    ) == ("low")
    assert factory_credit._account_half(
        {"data": {"total_credits": 5, "total_usage": 0}}, minimum
    ) == ("low")


@pytest.mark.parametrize(
    "payload",
    [
        None,
        [],
        {},
        {"data": None},
        {"data": {}},
        {"data": {"total_credits": 20}},
        {"data": {"total_usage": 0}},
        {"data": {"total_credits": "20", "total_usage": 0}},
        {"data": {"total_credits": 20, "total_usage": True}},
    ],
)
def test_account_half_is_unreadable_without_two_numbers(payload: object) -> None:
    assert factory_credit._account_half(payload, Decimal("10")) == "unreadable"


def test_classify_401_short_circuits_to_credential_rejected() -> None:
    observation = run(_classify(key_code=401, credits_code=200, credits_body=CREDITS_HIGH))
    assert observation == CreditObservation("unknown", "credential_rejected")


def test_classify_zero_minimum_accepts_any_2xx_key_without_reading_bodies() -> None:
    assert run(_classify(minimum=Decimal("0"), key_code=204, key_body=None)) == CreditObservation(
        "sufficient", None
    )
    # 199 is not a 2xx; it must not take the zero-minimum shortcut.
    assert run(_classify(minimum=Decimal("0"), key_code=199)) == CreditObservation(
        "unknown", "unreadable"
    )
    # A zero minimum with no key response at all is unknown, not sufficient.
    assert run(_classify(minimum=Decimal("0"), key_code=None)) == CreditObservation(
        "unknown", "unreadable"
    )
    # A key that is rejected is still rejected at a zero minimum.
    assert run(_classify(minimum=Decimal("0"), key_code=401)) == CreditObservation(
        "unknown", "credential_rejected"
    )


def test_classify_zero_minimum_still_requires_a_2xx_key() -> None:
    # 300 is a redirect status, outside the 200 <= code < 300 window.
    assert run(_classify(minimum=Decimal("0"), key_code=300)) == CreditObservation(
        "unknown", "unreadable"
    )


def test_classify_low_on_either_half_wins_over_an_ok_half() -> None:
    assert run(
        _classify(key_code=200, key_body=KEY_LOW, credits_code=200, credits_body=CREDITS_HIGH)
    ) == CreditObservation("insufficient", None)
    assert run(
        _classify(key_code=200, key_body=KEY_HIGH, credits_code=200, credits_body=CREDITS_LOW)
    ) == CreditObservation("insufficient", None)
    assert run(
        _classify(key_code=200, key_body=KEY_LOW, credits_code=200, credits_body=CREDITS_LOW)
    ) == CreditObservation("insufficient", None)


def test_classify_both_ok_is_sufficient_and_any_unreadable_is_unknown() -> None:
    assert run(
        _classify(key_code=200, key_body=KEY_HIGH, credits_code=200, credits_body=CREDITS_HIGH)
    ) == CreditObservation("sufficient", None)
    assert run(
        _classify(key_code=200, key_body=KEY_HIGH, credits_code=200, credits_body={"data": {}})
    ) == CreditObservation("unknown", "unreadable")
    assert run(
        _classify(key_code=503, credits_code=200, credits_body=CREDITS_HIGH)
    ) == CreditObservation("unknown", "unreadable")


def test_classify_only_reads_a_2xx_response_body() -> None:
    # A high body on a 4xx must not be read.
    assert run(
        _classify(key_code=400, key_body=KEY_HIGH, credits_code=400, credits_body=CREDITS_HIGH)
    ) == CreditObservation("unknown", "unreadable")


# --------------------------------------------------------------------------
# CreditObservation repr
# --------------------------------------------------------------------------


def test_key_half_limit_remaining_of_none_is_unreadable() -> None:
    payload = {"data": {"limit": 5, "limit_remaining": None}}
    assert factory_credit._key_half(payload, Decimal("10")) == "unreadable"
    # A payload with no limit key and a numeric remainder is still ok.
    assert factory_credit._key_half({"data": {"limit_remaining": 50}}, Decimal("10")) == "ok"


def test_observation_repr_names_state_and_reason_only() -> None:
    assert repr(CreditObservation("sufficient", None)) == (
        "CreditObservation(state='sufficient', reason=None)"
    )
    assert repr(CreditObservation("unknown", "credential_rejected")) == (
        "CreditObservation(state='unknown', reason='credential_rejected')"
    )
    assert (
        repr(CreditObservation("insufficient", None))
        == "CreditObservation(state='insufficient', reason=None)"
    )


# --------------------------------------------------------------------------
# read_openrouter: request shape, ordering, status handling, deadline
# --------------------------------------------------------------------------


def test_read_openrouter_gets_key_then_credits_with_bearer_and_no_redirect() -> None:
    script = Script([_ok(200, KEY_HIGH), _ok(200, CREDITS_HIGH)])
    observation = run(_read(script))
    assert observation == CreditObservation("sufficient", None)
    assert [request.method for request in script.requests] == ["GET", "GET"]
    assert [request.url.path for request in script.requests] == ["/api/v1/key", "/api/v1/credits"]
    for request in script.requests:
        assert request.url.host == "credit.fixture.test"
        assert request.headers["authorization"] == f"Bearer {KEY}"
        assert request.headers.get("accept-encoding") is not None


def test_read_openrouter_401_stops_before_credits() -> None:
    script = Script([_ok(401, {"error": {"code": 401}})])
    observation = run(_read(script))
    assert observation == CreditObservation("unknown", "credential_rejected")
    assert [request.url.path for request in script.requests] == ["/api/v1/key"]


def test_read_openrouter_transport_error_on_credits_is_unknown() -> None:
    script = Script([_ok(200, KEY_HIGH), httpx.ReadTimeout("t")])
    assert run(_read(script)) == CreditObservation("unknown", "unreadable")


def test_read_openrouter_key_transport_error_still_asks_credits() -> None:
    script = Script([httpx.ConnectError("boom"), _ok(200, CREDITS_HIGH)])
    observation = run(_read(script))
    assert observation == CreditObservation("unknown", "unreadable")
    assert [request.url.path for request in script.requests] == ["/api/v1/key", "/api/v1/credits"]


def test_read_openrouter_a_non_json_key_body_is_unreadable_not_a_crash() -> None:
    script = Script([httpx.Response(200, content=b"not json"), _ok(200, CREDITS_HIGH)])
    assert run(_read(script)) == CreditObservation("unknown", "unreadable")


def test_read_openrouter_a_non_json_credits_body_is_unreadable() -> None:
    script = Script([_ok(200, KEY_HIGH), httpx.Response(200, content=b"not json")])
    assert run(_read(script)) == CreditObservation("unknown", "unreadable")


class _RecordingGet:
    def __init__(self, result: object) -> None:
        self.result = result
        self.calls: list[tuple[str, dict[str, str], bool]] = []

    async def get(self, url: str, *, headers: dict[str, str], follow_redirects: bool):
        self.calls.append((url, headers, follow_redirects))
        if isinstance(self.result, BaseException):
            raise self.result
        return self.result


def test_get_passes_the_bearer_header_and_refuses_redirects() -> None:
    response = _ok(200, KEY_HIGH)
    client = _RecordingGet(response)
    assert run(factory_credit._get(client, "https://x.test/key", "the-key")) is response  # type: ignore[arg-type]
    assert client.calls == [("https://x.test/key", {"Authorization": "Bearer the-key"}, False)]


@pytest.mark.parametrize(
    "error",
    [httpx.ConnectError("no"), httpx.ReadTimeout("slow"), httpx.TooManyRedirects("loop")],
)
def test_get_returns_none_on_any_http_error(error: httpx.HTTPError) -> None:
    client = _RecordingGet(error)
    assert run(factory_credit._get(client, "https://x.test/key", "k")) is None  # type: ignore[arg-type]


# --------------------------------------------------------------------------
# observe: provider selection, digest, and the no-request branches
# --------------------------------------------------------------------------


async def _observe(config: WorkerConfig, script: Script, environ=None):
    async with httpx.AsyncClient(transport=httpx.MockTransport(script)) as client:
        return await observe(config, client=client, environ=environ or {})


def test_observe_openrouter_host_reads_and_pins_the_digest() -> None:
    script = Script([_ok(200, KEY_HIGH), _ok(200, CREDITS_HIGH)])
    observation, digest = run(
        _observe(make_config(), script, {OPENROUTER_API_ENV: "https://credit.fixture.test/api/v1"})
    )
    assert observation == CreditObservation("sufficient", None)
    assert digest == DIGEST_OPENROUTER_10
    assert [request.url.path for request in script.requests] == ["/api/v1/key", "/api/v1/credits"]


def test_observe_unsupported_host_makes_no_request_and_names_unsupported() -> None:
    script = Script([_ok(200, KEY_HIGH)])
    observation, digest = run(
        _observe(make_config(model_base_url="https://example.test/v1"), script)
    )
    assert observation == CreditObservation("unknown", "provider_unsupported")
    assert script.requests == []
    assert digest == DIGEST_UNSUPPORTED_EXAMPLE_10


def test_observe_absent_base_url_with_openrouter_prefix_reads_openrouter() -> None:
    script = Script([_ok(200, KEY_HIGH), _ok(200, CREDITS_HIGH)])
    observation, digest = run(
        _observe(
            make_config(model_base_url="", credentials="sk-or-fixture"),
            script,
            {OPENROUTER_API_ENV: "https://credit.fixture.test/api/v1"},
        )
    )
    assert observation == CreditObservation("sufficient", None)
    assert digest == DIGEST_OPENROUTER_10
    assert len(script.requests) == 2


def test_observe_absent_base_url_without_the_prefix_is_provider_unsupported() -> None:
    script = Script([_ok(200, KEY_HIGH)])
    observation, digest = run(
        _observe(make_config(model_base_url="", credentials="placeholder-token"), script)
    )
    assert observation == CreditObservation("unknown", "provider_unsupported")
    assert script.requests == []
    assert digest == DIGEST_UNSUPPORTED_EMPTY_10


def test_observe_refused_credential_declaration_is_unreadable_without_a_request() -> None:
    script = Script([_ok(200, KEY_HIGH)])
    observation, digest = run(_observe(make_config(model_env_key='"CURIE_OTHER"'), script))
    assert observation == CreditObservation("unknown", "unreadable")
    assert script.requests == []
    # A refused declaration is provider "unsupported" over the resolved host.
    assert digest == "sha256:844722f63c5922e073f17b855e56010d96387c80ac27dc5969cdbed6d445f7bd"


def test_observe_empty_key_on_openrouter_is_unreadable_without_a_request() -> None:
    script = Script([_ok(200, KEY_HIGH)])
    observation, digest = run(_observe(make_config(credentials=""), script))
    assert observation == CreditObservation("unknown", "unreadable")
    assert script.requests == []
    assert digest == DIGEST_OPENROUTER_10


def test_observe_falls_back_to_the_default_api_url_when_the_env_is_absent() -> None:
    script = Script([_ok(200, KEY_HIGH), _ok(200, CREDITS_HIGH)])
    observation, _ = run(_observe(make_config(), script, {}))
    assert observation == CreditObservation("sufficient", None)
    assert [(request.url.host, request.url.path) for request in script.requests] == [
        ("openrouter.ai", "/api/v1/key"),
        ("openrouter.ai", "/api/v1/credits"),
    ]


def test_observe_unsupported_host_still_uses_the_openrouter_digest_shape() -> None:
    # A host that contains but does not equal openrouter.ai is unsupported.
    script = Script([_ok(200, KEY_HIGH)])
    observation, digest = run(
        _observe(make_config(model_base_url="https://openrouter.ai.example.test/api"), script)
    )
    assert observation == CreditObservation("unknown", "provider_unsupported")
    assert script.requests == []
    assert digest != DIGEST_OPENROUTER_10


# --------------------------------------------------------------------------
# FactoryCreditLoop: schema guard, lock sequence, clock handling
# --------------------------------------------------------------------------


class FakeResult:
    def __init__(self, scalar_value: object = None, rows: list[object] | None = None) -> None:
        self._scalar = scalar_value
        self._rows = rows or []

    def scalar(self) -> object:
        return self._scalar

    def scalars(self) -> FakeResult:
        return self

    def all(self) -> list[object]:
        return self._rows

    def __iter__(self):
        return iter(self._rows)


class _ExistingRow:
    def __init__(self, agent_id: str, state: str, reason: str | None, digest: str) -> None:
        self.agent_id = agent_id
        self.state = state
        self.reason = reason
        self.subject_digest = digest


class FakeConnection:
    def __init__(
        self,
        acquires: bool = True,
        agents: list[object] | None = None,
        existing: list[object] | None = None,
    ) -> None:
        self._acquires = acquires
        self._agents = agents if agents is not None else []
        self._existing = existing if existing is not None else []
        self.calls: list[tuple[str, object]] = []
        self.commits = 0
        self.begin_count = 0

    async def execute(self, statement, params=None) -> FakeResult:
        sql = str(statement)
        self.calls.append((sql, params))
        if "pg_try_advisory_lock" in sql:
            return FakeResult(scalar_value=self._acquires)
        if "pg_advisory_unlock" in sql:
            return FakeResult(scalar_value=True)
        if "SELECT DISTINCT agent_id" in sql:
            return FakeResult(rows=self._agents)
        if "SELECT agent_id, state, reason, subject_digest" in sql:
            return FakeResult(rows=self._existing)
        return FakeResult()

    async def commit(self) -> None:
        self.commits += 1

    def begin(self):
        return _FakeBegin(self)


class _FakeBegin:
    def __init__(self, connection: FakeConnection) -> None:
        self._connection = connection

    async def __aenter__(self):
        self._connection.begin_count += 1
        return self._connection

    async def __aexit__(self, *exc) -> bool:
        return False


class FakeConnect:
    def __init__(self, connection: FakeConnection) -> None:
        self._connection = connection

    async def __aenter__(self):
        return self._connection

    async def __aexit__(self, *exc) -> bool:
        return False


class FakeEngine:
    def __init__(self, connection: FakeConnection) -> None:
        self._connection = connection

    def connect(self) -> FakeConnect:
        return FakeConnect(self._connection)


class FakeClient:
    """A client whose GETs answer one key then one credits body."""

    def __init__(self) -> None:
        self.closed = False
        self.requests: list[str] = []
        self.steps: list[httpx.Response] = [_ok(200, KEY_HIGH), _ok(200, CREDITS_HIGH)]

    def is_closed(self) -> bool:
        return self.closed

    async def get(self, url: str, **kwargs: object) -> httpx.Response:
        assert kwargs["follow_redirects"] is False
        self.requests.append(url)
        return self.steps.pop(0)

    async def aclose(self) -> None:
        self.closed = True


def _loop(engine, config, **kwargs) -> FactoryCreditLoop:
    return FactoryCreditLoop(engine, config, **kwargs)


def test_tick_creates_and_closes_a_client_when_none_is_supplied(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    created: list[FakeClient] = []

    def factory(*args: object, **kwargs: object) -> FakeClient:
        assert kwargs["timeout"] is factory_credit._TIMEOUT
        assert kwargs["follow_redirects"] is False
        client = FakeClient()
        created.append(client)
        return client

    monkeypatch.setattr(factory_credit.httpx, "AsyncClient", factory)
    connection = FakeConnection()
    loop = _loop(FakeEngine(connection), make_config())  # type: ignore[arg-type]
    run(loop.tick())
    assert len(created) == 1
    assert created[0].closed is True
    assert loop._client is None


def test_tick_releases_the_lock_when_the_observation_raises(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    connection = FakeConnection(agents=["00000000-0000-0000-0000-0000000000b7"])

    async def explode(config, *, client, environ=None):
        raise RuntimeError("read failed")

    monkeypatch.setattr(factory_credit, "observe", explode)
    loop = _loop(FakeEngine(connection), make_config(), client=FakeClient())  # type: ignore[arg-type]
    with pytest.raises(RuntimeError, match="read failed"):
        run(loop.tick())
    statements = [sql for sql, _ in connection.calls]
    assert any("pg_advisory_unlock" in sql for sql in statements)
    assert not any("INSERT INTO" in sql for sql in statements)


def test_tick_rejects_an_unsafe_schema_before_touching_the_engine() -> None:
    connection = FakeConnection()
    loop = _loop(FakeEngine(connection), make_config(db_schema="curie-bad"), client=FakeClient())  # type: ignore[arg-type]
    with pytest.raises(ValueError, match="db_schema is not a safe identifier"):
        run(loop.tick())
    assert connection.calls == []


@pytest.mark.parametrize("schema", ["curie", "_curie", "Curie1", "a" * 63, "schema_1"])
def test_tick_accepts_each_safe_schema_spelling(schema: str) -> None:
    connection = FakeConnection()
    loop = _loop(FakeEngine(connection), make_config(db_schema=schema), client=FakeClient())  # type: ignore[arg-type]
    run(loop.tick())
    # The lock is attempted for every accepted schema.
    assert any("pg_try_advisory_lock" in sql for sql, _ in connection.calls)


@pytest.mark.parametrize(
    "schema", ["1curie", "curie-bad", "curie ", "curie\n", "", "a b", "curie.x"]
)
def test_tick_rejects_each_unsafe_schema_spelling(schema: str) -> None:
    loop = _loop(FakeEngine(FakeConnection()), make_config(db_schema=schema), client=FakeClient())  # type: ignore[arg-type]
    with pytest.raises(ValueError, match="db_schema is not a safe identifier"):
        run(loop.tick())


def test_locked_tick_acquires_and_releases_the_advisory_lock_in_order() -> None:
    connection = FakeConnection()
    loop = _loop(FakeEngine(connection), make_config(), client=FakeClient())  # type: ignore[arg-type]
    run(loop.tick())
    statements = [sql for sql, _ in connection.calls]
    assert "pg_try_advisory_lock" in statements[0]
    assert "pg_advisory_unlock" in statements[-1]
    lock_params = [params for sql, params in connection.calls if "pg_try_advisory_lock" in sql]
    assert lock_params == [{"classid": LOCK_CLASS_ID, "objid": LOCK_OBJECT_ID}]
    unlock_params = [params for sql, params in connection.calls if "pg_advisory_unlock" in sql]
    assert unlock_params == [{"classid": LOCK_CLASS_ID, "objid": LOCK_OBJECT_ID}]
    # One commit after the lock and one after the unlock, at minimum.
    assert connection.commits >= 2


def test_locked_tick_skips_the_read_and_write_when_the_lock_is_held(
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.DEBUG, logger="curie_worker.factory_credit")
    connection = FakeConnection(acquires=False)
    client = FakeClient()
    loop = _loop(FakeEngine(connection), make_config(), client=client)  # type: ignore[arg-type]
    run(loop.tick())
    assert client.requests == []
    statements = [sql for sql, _ in connection.calls]
    assert not any("SELECT DISTINCT agent_id" in sql for sql in statements)
    assert not any("INSERT INTO" in sql for sql in statements)
    assert "factory credit observation skipped; lock held" in caplog.text
    assert connection.commits == 1


def test_locked_tick_uses_the_configured_schema_in_its_selects() -> None:
    connection = FakeConnection()
    loop = _loop(FakeEngine(connection), make_config(db_schema="tenant_a"), client=FakeClient())  # type: ignore[arg-type]
    run(loop.tick())
    selects = [sql for sql, _ in connection.calls if "SELECT DISTINCT agent_id" in sql]
    assert len(selects) == 1
    assert "FROM tenant_a.agent_channels" in selects[0]
    assert "WHERE kind = 'github'" in selects[0]


def test_locked_tick_reads_the_existing_observation_keyed_by_agent() -> None:
    connection = FakeConnection(agents=["00000000-0000-0000-0000-0000000000a1"])
    loop = _loop(FakeEngine(connection), make_config(db_schema="tenant_a"), client=FakeClient())  # type: ignore[arg-type]
    run(loop.tick())
    existing = [
        sql
        for sql, _ in connection.calls
        if "SELECT agent_id, state, reason, subject_digest" in sql
    ]
    assert len(existing) == 1
    assert "FROM tenant_a.factory_fact_observations" in existing[0]
    assert "WHERE kind = 'model_credit' AND scope = '' AND item = ''" in existing[0]


def test_locked_tick_writes_one_statement_per_agent_with_the_observation_values() -> None:
    agent_one = "00000000-0000-0000-0000-0000000000a1"
    agent_two = "00000000-0000-0000-0000-0000000000b2"
    connection = FakeConnection(agents=[agent_one, agent_two])
    clock = datetime(2026, 11, 13, 12, 0, tzinfo=UTC)
    loop = _loop(
        FakeEngine(connection),
        make_config(db_schema="tenant_b"),
        client=FakeClient(),
        clock=lambda: clock,
    )  # type: ignore[arg-type]
    run(loop.tick())
    inserts = [
        params
        for sql, params in connection.calls
        if "INSERT INTO tenant_b.factory_fact_observations" in sql
    ]
    assert len(inserts) == 2
    assert {params["agent_id"] for params in inserts} == {agent_one, agent_two}
    for params in inserts:
        assert params["state"] == "sufficient"
        assert params["reason"] is None
        assert params["subject_digest"] == DIGEST_OPENROUTER_10
        assert params["observed_at"] == clock
        assert params["expires_at"] == clock + timedelta(seconds=EXPIRY_SECONDS)


def test_locked_tick_opens_one_write_transaction_even_with_no_agents() -> None:
    connection = FakeConnection(agents=[])
    loop = _loop(FakeEngine(connection), make_config(), client=FakeClient())  # type: ignore[arg-type]
    run(loop.tick())
    assert connection.begin_count == 1
    assert not any("INSERT INTO" in sql for sql, _ in connection.calls)


def test_locked_tick_opens_one_write_transaction_when_agents_exist() -> None:
    connection = FakeConnection(agents=["00000000-0000-0000-0000-0000000000c3"])
    loop = _loop(FakeEngine(connection), make_config(), client=FakeClient())  # type: ignore[arg-type]
    run(loop.tick())
    assert connection.begin_count == 1


def test_clock_naive_value_is_stamped_utc() -> None:
    connection = FakeConnection(agents=["00000000-0000-0000-0000-0000000000d4"])
    naive = datetime(2026, 11, 13, 12, 0)
    loop = _loop(FakeEngine(connection), make_config(), client=FakeClient(), clock=lambda: naive)  # type: ignore[arg-type]
    run(loop.tick())
    inserts = [params for sql, params in connection.calls if "INSERT INTO" in sql]
    assert inserts
    observed = inserts[0]["observed_at"]
    assert isinstance(observed, datetime)
    assert observed.utcoffset() == timedelta(0)
    assert observed == datetime(2026, 11, 13, 12, 0, tzinfo=UTC)


def test_clock_already_aware_is_left_untouched() -> None:
    connection = FakeConnection(agents=["00000000-0000-0000-0000-0000000000f6"])
    aware = datetime(2026, 11, 13, 12, 0, tzinfo=UTC)
    loop = _loop(FakeEngine(connection), make_config(), client=FakeClient(), clock=lambda: aware)  # type: ignore[arg-type]
    run(loop.tick())
    inserts = [params for sql, params in connection.calls if "INSERT INTO" in sql]
    assert inserts[0]["observed_at"] == aware


def test_expiry_is_computed_from_the_observed_clock() -> None:
    connection = FakeConnection(agents=["00000000-0000-0000-0000-0000000000e5"])
    clock = datetime(2026, 1, 2, 3, 4, 5, tzinfo=UTC)
    loop = _loop(FakeEngine(connection), make_config(), client=FakeClient(), clock=lambda: clock)  # type: ignore[arg-type]
    run(loop.tick())
    inserts = [params for sql, params in connection.calls if "INSERT INTO" in sql]
    assert inserts[0]["expires_at"] - inserts[0]["observed_at"] == timedelta(seconds=900)
    assert inserts[0]["expires_at"] == clock + timedelta(seconds=900)


def test_locked_tick_reads_the_configured_api_host_with_a_bearer() -> None:
    connection = FakeConnection(agents=["00000000-0000-0000-0000-0000000000a9"])
    client = FakeClient()
    loop = _loop(
        FakeEngine(connection),
        make_config(),
        client=client,
        environ={OPENROUTER_API_ENV: "https://credit.fixture.test/api/v1"},
    )  # type: ignore[arg-type]
    run(loop.tick())
    assert client.requests == [
        "https://credit.fixture.test/api/v1/key",
        "https://credit.fixture.test/api/v1/credits",
    ]


def test_insert_statement_names_the_conflict_target_and_every_column() -> None:
    connection = FakeConnection(agents=["00000000-0000-0000-0000-0000000000aa"])
    loop = _loop(FakeEngine(connection), make_config(db_schema="tenant_c"), client=FakeClient())  # type: ignore[arg-type]
    run(loop.tick())
    inserts = [
        sql
        for sql, _ in connection.calls
        if "INSERT INTO tenant_c.factory_fact_observations" in sql
    ]
    assert len(inserts) == 1
    statement = inserts[0]
    assert "VALUES ('model_credit', :agent_id, '', ''" in statement
    assert ":subject_digest, :state, :reason" in statement
    assert ":observed_at, :expires_at" in statement
    assert "ON CONFLICT (kind, agent_id, scope, item) DO UPDATE SET" in statement
    assert "subject_digest = EXCLUDED.subject_digest" in statement
    assert "state = EXCLUDED.state" in statement
    assert "reason = EXCLUDED.reason" in statement
    assert "observed_at = EXCLUDED.observed_at" in statement
    assert "expires_at = EXCLUDED.expires_at" in statement


def test_unchanged_observation_logs_at_debug_and_updated_logs_at_info(
    caplog: pytest.LogCaptureFixture,
) -> None:
    agent = "00000000-0000-0000-0000-0000000000ab"
    clock = datetime(2026, 11, 13, 12, 0, tzinfo=UTC)
    existing_row = _ExistingRow(agent, "sufficient", None, DIGEST_OPENROUTER_10)
    connection = FakeConnection(agents=[agent], existing=[existing_row])
    caplog.set_level(logging.DEBUG, logger="curie_worker.factory_credit")
    loop = _loop(FakeEngine(connection), make_config(), client=FakeClient(), clock=lambda: clock)  # type: ignore[arg-type]
    run(loop.tick())
    assert "factory credit observation unchanged" in caplog.text
    assert "factory credit observation updated" not in caplog.text

    caplog.clear()
    changed_row = _ExistingRow(agent, "insufficient", None, DIGEST_OPENROUTER_10)
    connection2 = FakeConnection(agents=[agent], existing=[changed_row])
    loop2 = _loop(FakeEngine(connection2), make_config(), client=FakeClient(), clock=lambda: clock)  # type: ignore[arg-type]
    run(loop2.tick())
    assert "factory credit observation updated" in caplog.text
    assert "agents=1" in caplog.text
    assert "state=sufficient" in caplog.text


def test_a_different_digest_alone_counts_as_changed(caplog: pytest.LogCaptureFixture) -> None:
    agent = "00000000-0000-0000-0000-0000000000ac"
    existing_row = _ExistingRow(agent, "sufficient", None, "sha256:" + "00" * 32)
    connection = FakeConnection(agents=[agent], existing=[existing_row])
    caplog.set_level(logging.DEBUG, logger="curie_worker.factory_credit")
    loop = _loop(FakeEngine(connection), make_config(), client=FakeClient())  # type: ignore[arg-type]
    run(loop.tick())
    assert "factory credit observation updated" in caplog.text


def test_one_new_agent_makes_the_whole_set_changed(caplog: pytest.LogCaptureFixture) -> None:
    known = "00000000-0000-0000-0000-0000000000ad"
    fresh = "00000000-0000-0000-0000-0000000000ae"
    existing_row = _ExistingRow(known, "sufficient", None, DIGEST_OPENROUTER_10)
    connection = FakeConnection(agents=[known, fresh], existing=[existing_row])
    caplog.set_level(logging.DEBUG, logger="curie_worker.factory_credit")
    loop = _loop(FakeEngine(connection), make_config(), client=FakeClient())  # type: ignore[arg-type]
    run(loop.tick())
    assert "factory credit observation updated agents=2" in caplog.text


def test_no_agents_logs_the_empty_message_and_writes_nothing(
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.DEBUG, logger="curie_worker.factory_credit")
    connection = FakeConnection(agents=[])
    loop = _loop(FakeEngine(connection), make_config(), client=FakeClient())  # type: ignore[arg-type]
    run(loop.tick())
    assert "factory credit observation has no factory agents" in caplog.text
    assert not any("INSERT INTO" in sql for sql, _ in connection.calls)


def test_run_forever_exits_once_stop_is_set_and_logs_lifecycle(
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.DEBUG, logger="curie_worker.factory_credit")
    connection = FakeConnection()
    stop = asyncio.Event()
    client = FakeClient()
    setter = client
    original_get = setter.get

    async def get(url: str, **kwargs: object) -> httpx.Response:
        stop.set()
        return await original_get(url, **kwargs)

    setter.get = get  # type: ignore[method-assign]
    loop = _loop(FakeEngine(connection), make_config(), client=client)  # type: ignore[arg-type]
    run(asyncio.wait_for(loop.run_forever(stop), timeout=2))
    assert "factory credit loop started" in caplog.text
    assert "interval=300s" in caplog.text
    assert "factory credit loop stopped" in caplog.text
    assert client.requests
    assert client.closed is False


def test_run_forever_survives_a_tick_exception() -> None:
    connection = FakeConnection()
    stop = asyncio.Event()
    calls: list[int] = []

    loop = _loop(FakeEngine(connection), make_config(), client=FakeClient())  # type: ignore[arg-type]

    async def boom() -> None:
        calls.append(1)
        stop.set()
        raise RuntimeError("tick failed")

    loop.tick = boom  # type: ignore[method-assign]
    run(asyncio.wait_for(loop.run_forever(stop), timeout=2))
    assert calls == [1]


def test_run_forever_closes_a_client_it_owns(monkeypatch: pytest.MonkeyPatch) -> None:
    created: list[FakeClient] = []

    def factory(*args: object, **kwargs: object) -> FakeClient:
        client = FakeClient()
        created.append(client)
        return client

    monkeypatch.setattr(factory_credit.httpx, "AsyncClient", factory)
    stop = asyncio.Event()
    stop.set()
    loop = _loop(FakeEngine(FakeConnection()), make_config())  # type: ignore[arg-type]
    run(asyncio.wait_for(loop.run_forever(stop), timeout=2))
    assert created and created[0].closed is True
    assert loop._client is None


def test_default_interval_and_client_ownership_are_kept() -> None:
    loop = _loop(FakeEngine(FakeConnection()), make_config())  # type: ignore[arg-type]
    assert loop._interval == INTERVAL_SECONDS == 300
    assert loop._client is None
    explicit = FakeClient()
    loop2 = _loop(FakeEngine(FakeConnection()), make_config(), client=explicit)  # type: ignore[arg-type]
    assert loop2._client is explicit
