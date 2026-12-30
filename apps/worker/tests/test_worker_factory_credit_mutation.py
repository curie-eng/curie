"""Mutation tests for factory credit reporting."""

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
    observe,
    subject_digest,
)

KEY = "fixture-key"
OPENROUTER_BASE = "https://openrouter.ai/api"
KEY_HIGH = {"data": {"limit": 100, "limit_remaining": 50}}
CREDITS_HIGH = {"data": {"total_credits": 20, "total_usage": 0}}
# Digests pinned against the unmodified module, so any change to the payload
# keys, the separators, the sort order or the prefix fails.
DIGEST_OPENROUTER_10 = "sha256:fa72686eae6da7b902f52b587a792df782bd9a09c1eae8079006f5ed510cc535"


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


def test_subject_digest_is_ascii_folded_through_ensure_ascii_false() -> None:
    # ensure_ascii=False keeps a non-ASCII provider name as UTF-8 bytes.
    assert (
        subject_digest("providér", "host.fixture", Decimal("3.17"))
        == "sha256:09c56fe9f4ead2532ccf675a329d30ce3018bcd2f9851f0bed45fc9cae98c4e4"
    )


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


def test_declared_names_allows_curie_credentials_itself() -> None:
    raw = f'"{factory_credit.CREDENTIALS_ENV}"'
    assert factory_credit._declared_names({factory_credit.MODEL_ENV_KEY_ENV: raw}) == (
        factory_credit.CREDENTIALS_ENV,
    )


def test_credential_returns_none_for_a_refused_declaration() -> None:
    env = {factory_credit.MODEL_ENV_KEY_ENV: '"CURIE_OTHER"', "CURIE_OTHER": "v"}
    assert factory_credit._credential(env) is None


# --------------------------------------------------------------------------
# _key_half / _account_half / _classify matrix
# --------------------------------------------------------------------------


def test_key_half_null_limit_satisfies_and_reads_before_remaining() -> None:
    assert factory_credit._key_half({"data": {"limit": None}}, Decimal("10")) == "ok"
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
        {"data": {"total_credits": 20}},
    ],
)
def test_account_half_is_unreadable_without_two_numbers(payload: object) -> None:
    assert factory_credit._account_half(payload, Decimal("10")) == "unreadable"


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


# --------------------------------------------------------------------------
# observe: provider selection, digest, and the no-request branches
# --------------------------------------------------------------------------


async def _observe(config: WorkerConfig, script: Script, environ=None):
    async with httpx.AsyncClient(transport=httpx.MockTransport(script)) as client:
        return await observe(config, client=client, environ=environ or {})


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


@pytest.mark.parametrize("schema", ["_curie", "Curie1", "a" * 63, "schema_1", "curie"])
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


def test_expiry_is_computed_from_the_observed_clock() -> None:
    connection = FakeConnection(agents=["00000000-0000-0000-0000-0000000000e5"])
    clock = datetime(2026, 1, 2, 3, 4, 5, tzinfo=UTC)
    loop = _loop(FakeEngine(connection), make_config(), client=FakeClient(), clock=lambda: clock)  # type: ignore[arg-type]
    run(loop.tick())
    inserts = [params for sql, params in connection.calls if "INSERT INTO" in sql]
    assert inserts[0]["expires_at"] - inserts[0]["observed_at"] == timedelta(seconds=900)
    assert inserts[0]["expires_at"] == clock + timedelta(seconds=900)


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
