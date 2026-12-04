"""Unit tests for curie_api.metrics (no I/O).

The Langfuse client is faked. Every public function is exercised, along with the
query builders, the reductions and the ordered concurrent dispatch, asserting
concrete values, exact query shapes, branch boundaries and error types.
"""

import asyncio
import uuid
from datetime import UTC, datetime
from typing import Any

import pytest
from curie_api import metrics
from curie_api.metrics import (
    _cost_known,
    _error_rate,
    _error_rate_series,
    _filters,
    _gather_ordered,
    _level_query,
    _num,
    _scalar_query,
    _scalar_value,
    agent_trace_filter,
    cost_known,
    resolve_window,
    series,
    summary,
)

_RUN_FILTER = {
    "column": "name",
    "operator": "contains",
    "value": "curie-run:",
    "type": "string",
}
_RUN_FILTER_OBS = {
    "column": "traceName",
    "operator": "contains",
    "value": "curie-run:",
    "type": "string",
}
_EVAL_EXCLUSION = {
    "column": "name",
    "operator": "does not contain",
    "value": "eval:",
    "type": "string",
}
_EVAL_EXCLUSION_OBS = {
    "column": "traceName",
    "operator": "does not contain",
    "value": "eval:",
    "type": "string",
}


@pytest.fixture
def anyio_backend() -> str:
    return "asyncio"


class _FakeLangfuse:
    """Records queries and answers them from a handler (default: no rows)."""

    def __init__(self, handler: Any = None) -> None:
        self.handler = handler
        self.queries: list[dict[str, Any]] = []

    async def query_metrics(self, query: dict[str, Any]) -> list[dict[str, Any]]:
        self.queries.append(query)
        return await self.handler(query) if self.handler else []


def _measure(query: dict[str, Any]) -> str:
    return query["metrics"][0]["measure"]


# --- agent_trace_filter -----------------------------------------------------


def test_agent_trace_filter_uses_the_uuid_value() -> None:
    agent_id = uuid.UUID("11111111-2222-3333-4444-555555555555")
    assert agent_trace_filter(agent_id) == "agent-11111111-2222-3333-4444-555555555555"


def test_agent_trace_filter_accepts_a_plain_string() -> None:
    assert agent_trace_filter("abc-123") == "agent-abc-123"


def test_agent_trace_filter_token_matches_a_runner_trace_name() -> None:
    token = agent_trace_filter("a1")
    assert token in "curie-run:agent-a1-thread-1720200000"


# --- resolve_window ---------------------------------------------------------


def test_resolve_window_keeps_explicit_bounds() -> None:
    start, end = resolve_window("2026-01-01T00:00:00+00:00", "2026-01-02T00:00:00+00:00", 24)
    assert start == "2026-01-01T00:00:00+00:00"
    assert end == "2026-01-02T00:00:00+00:00"


def test_resolve_window_parses_and_normalizes_a_z_suffix() -> None:
    # fromisoformat accepts the Z suffix; isoformat renders the +00:00 form.
    start, end = resolve_window("2026-02-01T03:04:05Z", "2026-02-01T04:05:06Z", 1)
    assert start == "2026-02-01T03:04:05+00:00"
    assert end == "2026-02-01T04:05:06+00:00"


def test_resolve_window_derives_start_from_explicit_end() -> None:
    start, end = resolve_window(None, "2026-01-08T00:00:00+00:00", 168)
    assert start == "2026-01-01T00:00:00+00:00"
    assert end == "2026-01-08T00:00:00+00:00"


def test_resolve_window_derives_start_with_a_fractional_window() -> None:
    start, _end = resolve_window(None, "2026-01-01T00:30:00+00:00", 1)
    assert start == "2025-12-31T23:30:00+00:00"


def test_resolve_window_defaults_end_to_now() -> None:
    before = datetime.now(UTC)
    start, end = resolve_window(None, None, 2)
    after = datetime.now(UTC)

    start_dt = datetime.fromisoformat(start)
    end_dt = datetime.fromisoformat(end)

    assert before <= end_dt <= after
    assert (end_dt - start_dt).total_seconds() == pytest.approx(2 * 3600)


def test_resolve_window_keeps_an_explicit_start_when_end_defaults() -> None:
    start, end = resolve_window("2026-03-04T05:06:07+00:00", None, 24)
    assert start == "2026-03-04T05:06:07+00:00"
    assert abs((datetime.fromisoformat(end) - datetime.now(UTC)).total_seconds()) < 60


# --- _filters ---------------------------------------------------------------


def test_filters_full_traces_shape_and_order() -> None:
    filters = _filters("traces", "prod", "agent-x")
    assert filters == [
        {"column": "environment", "operator": "=", "value": "prod", "type": "string"},
        _RUN_FILTER,
        {
            "column": "name",
            "operator": "contains",
            "value": "agent-x",
            "type": "string",
        },
        _EVAL_EXCLUSION,
    ]


def test_filters_full_observations_shape() -> None:
    filters = _filters("observations", "dev", "agent-y")
    assert filters == [
        {"column": "environment", "operator": "=", "value": "dev", "type": "string"},
        _RUN_FILTER_OBS,
        {
            "column": "traceName",
            "operator": "contains",
            "value": "agent-y",
            "type": "string",
        },
        _EVAL_EXCLUSION_OBS,
    ]


def test_filters_without_agent_runs_scope_keeps_eval_exclusion() -> None:
    # Tokens/cost are not narrowed to run traces, but never include eval traces.
    filters = _filters("observations", None, None, agent_runs_only=False)
    assert filters == [_EVAL_EXCLUSION_OBS]


def test_filters_agent_without_run_scope() -> None:
    filters = _filters("observations", None, "agent-z", agent_runs_only=False)
    assert filters == [
        {
            "column": "traceName",
            "operator": "contains",
            "value": "agent-z",
            "type": "string",
        },
        _EVAL_EXCLUSION_OBS,
    ]


def test_filters_skip_empty_environment_and_agent() -> None:
    # Both are guarded by truthiness, so empty strings add no filter at all.
    assert _filters("traces", "", "") == [_RUN_FILTER, _EVAL_EXCLUSION]
    assert _filters("traces", None, None, agent_runs_only=False) == [_EVAL_EXCLUSION]


# --- _num -------------------------------------------------------------------


def test_num_missing_and_none_are_zero() -> None:
    assert _num({}, "count_count") == 0.0
    assert _num({"count_count": None}, "count_count") == 0.0


def test_num_converts_zero_and_strings() -> None:
    # A truthiness check would collapse 0 to 0.0 anyway, but must not skip the
    # float() of a string, and 0 must not be treated as missing.
    assert _num({"v": 0}, "v") == 0.0
    assert _num({"v": "42"}, "v") == 42.0
    assert _num({"v": 42}, "v") == 42.0
    assert _num({"v": "0"}, "v") == 0.0
    assert _num({"v": "-1.5"}, "v") == -1.5


def test_num_propagates_conversion_errors() -> None:
    with pytest.raises(ValueError):
        _num({"v": "not-a-number"}, "v")


# --- _scalar_query ----------------------------------------------------------


def test_scalar_query_runs_is_run_scoped_on_traces() -> None:
    assert _scalar_query("runs", "s", "e", None, None) == {
        "view": "traces",
        "metrics": [{"measure": "count", "aggregation": "count"}],
        "filters": [_RUN_FILTER, _EVAL_EXCLUSION],
        "fromTimestamp": "s",
        "toTimestamp": "e",
    }


def test_scalar_query_latency_is_p95_on_traces() -> None:
    assert _scalar_query("latency_p95_ms", "s", "e", None, None) == {
        "view": "traces",
        "metrics": [{"measure": "latency", "aggregation": "p95"}],
        "filters": [_RUN_FILTER, _EVAL_EXCLUSION],
        "fromTimestamp": "s",
        "toTimestamp": "e",
    }


def test_scalar_query_tokens_is_an_unscoped_observation_sum() -> None:
    assert _scalar_query("tokens", "s", "e", None, None) == {
        "view": "observations",
        "metrics": [{"measure": "totalTokens", "aggregation": "sum"}],
        "filters": [_EVAL_EXCLUSION_OBS],
        "fromTimestamp": "s",
        "toTimestamp": "e",
    }


def test_scalar_query_cost_is_an_unscoped_observation_sum() -> None:
    assert _scalar_query("cost_usd", "s", "e", None, None) == {
        "view": "observations",
        "metrics": [{"measure": "totalCost", "aggregation": "sum"}],
        "filters": [_EVAL_EXCLUSION_OBS],
        "fromTimestamp": "s",
        "toTimestamp": "e",
    }


def test_scalar_query_threads_environment_and_agent_into_filters() -> None:
    for metric in metrics.SCALAR_METRICS:
        query = _scalar_query(metric, "s", "e", "prod", "agent-7")
        values = {f["value"] for f in query["filters"]}
        assert "prod" in values, metric
        assert "agent-7" in values, metric


def test_scalar_query_adds_time_dimension_only_when_granularity_given() -> None:
    with_granularity = _scalar_query("runs", "s", "e", None, None, "hour")
    assert with_granularity["timeDimension"] == {"granularity": "hour"}

    without = _scalar_query("runs", "s", "e", None, None, "")
    assert "timeDimension" not in without


def test_scalar_query_rejects_unknown_metric() -> None:
    with pytest.raises(KeyError):
        _scalar_query("bogus", "s", "e", None, None)


# --- _level_query -----------------------------------------------------------


def test_level_query_shape() -> None:
    assert _level_query("s", "e", None, None) == {
        "view": "observations",
        "metrics": [{"measure": "count", "aggregation": "count"}],
        "dimensions": [{"field": "level"}],
        "filters": [_RUN_FILTER_OBS, _EVAL_EXCLUSION_OBS],
        "fromTimestamp": "s",
        "toTimestamp": "e",
    }


def test_level_query_is_always_run_scoped_and_filters_agent() -> None:
    query = _level_query("s", "e", "prod", "agent-3")
    assert _RUN_FILTER_OBS in query["filters"]
    assert {
        "column": "environment",
        "operator": "=",
        "value": "prod",
        "type": "string",
    } in query["filters"]
    assert {
        "column": "traceName",
        "operator": "contains",
        "value": "agent-3",
        "type": "string",
    } in query["filters"]


def test_level_query_granularity_is_optional() -> None:
    assert "timeDimension" not in _level_query("s", "e", None, None)
    assert _level_query("s", "e", None, None, "minute")["timeDimension"] == {
        "granularity": "minute"
    }


# --- _error_rate ------------------------------------------------------------


def test_error_rate_counts_only_error_level_rows() -> None:
    rows = [
        {"level": "DEFAULT", "count_count": 6},
        {"level": "ERROR", "count_count": 2},
        {"level": "WARNING", "count_count": 2},
    ]
    assert _error_rate(rows) == 0.2


def test_error_rate_is_case_sensitive_and_ignores_missing_level() -> None:
    rows = [
        {"level": "error", "count_count": 5},
        {"count_count": 5},
        {"level": "ERROR", "count_count": 10},
    ]
    assert _error_rate(rows) == 0.5


def test_error_rate_none_and_zero_total_are_zero() -> None:
    assert _error_rate([]) == 0.0
    assert _error_rate([{"level": "DEFAULT", "count_count": 0}]) == 0.0
    assert _error_rate([{"level": "ERROR", "count_count": None}]) == 0.0


def test_error_rate_sums_string_counts() -> None:
    rows = [
        {"level": "ERROR", "count_count": "1"},
        {"level": "ERROR", "count_count": "2"},
        {"level": "DEFAULT", "count_count": "7"},
    ]
    assert _error_rate(rows) == 0.3


def test_error_rate_all_errors_is_one() -> None:
    assert _error_rate([{"level": "ERROR", "count_count": 4}]) == 1.0


# --- _gather_ordered --------------------------------------------------------


async def _returns(value: Any):
    return value


class _Fatal(BaseException):
    """BaseException, not Exception: used to pin the broad isinstance check."""


@pytest.mark.anyio
async def test_gather_ordered_preserves_argument_order() -> None:
    fast_done = asyncio.Event()

    async def slow() -> str:
        await fast_done.wait()
        return "first"

    async def fast() -> str:
        fast_done.set()
        return "second"

    assert await _gather_ordered(slow(), fast(), _returns("third")) == [
        "first",
        "second",
        "third",
    ]


@pytest.mark.anyio
async def test_gather_ordered_raises_the_earliest_failure_not_the_first_to_finish() -> None:
    finished: list[str] = []
    second_done = asyncio.Event()

    async def first() -> str:
        await second_done.wait()
        raise RuntimeError("earliest")

    async def second() -> str:
        finished.append("second")
        second_done.set()
        raise ValueError("later but instant")

    async def third() -> str:
        await second_done.wait()
        finished.append("third")
        return "third"

    with pytest.raises(RuntimeError, match="earliest"):
        await _gather_ordered(first(), second(), third())

    # Every unit is allowed to finish; the queries are read-only GETs.
    assert finished == ["second", "third"]


@pytest.mark.anyio
async def test_gather_ordered_raises_a_base_exception() -> None:
    async def fatal() -> str:
        raise _Fatal("fatal")

    with pytest.raises(_Fatal):
        await _gather_ordered(_returns("ok"), fatal())


@pytest.mark.anyio
async def test_gather_ordered_with_no_coroutines_is_empty() -> None:
    assert await _gather_ordered() == []


# --- _scalar_value ----------------------------------------------------------


@pytest.mark.anyio
async def test_scalar_value_converts_the_first_row() -> None:
    lf = _FakeLangfuse(handler=lambda _q: _returns([{"count_count": "9"}, {"count_count": "1"}]))
    value = await _scalar_value(lf, "runs", "s", "e", "prod", "agent-1")
    assert value == 9.0
    assert lf.queries == [_scalar_query("runs", "s", "e", "prod", "agent-1")]


@pytest.mark.anyio
async def test_scalar_value_empty_rows_is_zero() -> None:
    lf = _FakeLangfuse()
    assert await _scalar_value(lf, "cost_usd", "s", "e", None, None) == 0.0


@pytest.mark.anyio
async def test_scalar_value_uses_the_metric_specific_result_key() -> None:
    async def handler(query: dict[str, Any]) -> list[dict[str, Any]]:
        return {
            "count": [{"count_count": 1}],
            "latency": [{"p95_latency": 2.5}],
            "totalTokens": [{"sum_totalTokens": 3}],
            "totalCost": [{"sum_totalCost": 4.5}],
        }[_measure(query)]

    lf = _FakeLangfuse(handler=handler)
    assert await _scalar_value(lf, "latency_p95_ms", "s", "e", None, None) == 2.5
    assert await _scalar_value(lf, "tokens", "s", "e", None, None) == 3.0
    assert await _scalar_value(lf, "cost_usd", "s", "e", None, None) == 4.5


# --- summary ----------------------------------------------------------------


@pytest.mark.anyio
async def test_summary_assembles_every_field() -> None:
    async def handler(query: dict[str, Any]) -> list[dict[str, Any]]:
        if "dimensions" in query:
            return [
                {"level": "DEFAULT", "count_count": 3},
                {"level": "ERROR", "count_count": 1},
            ]
        return {
            "count": [{"count_count": 7.9}],
            "latency": [{"p95_latency": 123.5}],
            "totalTokens": [{"sum_totalTokens": 4242.9}],
            "totalCost": [{"sum_totalCost": 0.0506}],
        }[_measure(query)]

    lf = _FakeLangfuse(handler=handler)
    result = await summary(lf, "2026-01-01T00:00:00+00:00", "2026-01-02T00:00:00+00:00", None, None)

    assert result.start == "2026-01-01T00:00:00+00:00"
    assert result.end == "2026-01-02T00:00:00+00:00"
    # int() truncates the float the scalar conversion produced.
    assert result.runs == 7
    assert result.tokens == 4242
    assert result.latency_p95_ms == 123.5
    assert result.cost_usd == 0.0506
    assert result.cost_known is True
    assert result.error_rate == 0.25


@pytest.mark.anyio
async def test_summary_issues_four_scalars_then_the_level_query() -> None:
    lf = _FakeLangfuse()
    await summary(lf, "s", "e", None, None)

    assert len(lf.queries) == 5
    assert [_measure(q) for q in lf.queries[:4]] == [
        "count",
        "latency",
        "totalTokens",
        "totalCost",
    ]
    assert "dimensions" in lf.queries[4]
    assert all(q["fromTimestamp"] == "s" and q["toTimestamp"] == "e" for q in lf.queries)


@pytest.mark.anyio
async def test_summary_empty_responses_are_all_zero_and_cost_known() -> None:
    result = await summary(_FakeLangfuse(), "s", "e", None, None)

    assert result.runs == 0
    assert result.latency_p95_ms == 0.0
    assert result.tokens == 0
    assert result.cost_usd == 0.0
    assert result.cost_known is True
    assert result.error_rate == 0.0


@pytest.mark.anyio
async def test_summary_tokens_without_cost_flags_unknown() -> None:
    async def handler(query: dict[str, Any]) -> list[dict[str, Any]]:
        if "dimensions" in query:
            return []
        if _measure(query) == "totalTokens":
            return [{"sum_totalTokens": 100}]
        return [{"sum_totalCost": 0.0}] if _measure(query) == "totalCost" else []

    result = await summary(_FakeLangfuse(handler=handler), "s", "e", None, None)
    assert result.tokens == 100
    assert result.cost_usd == 0.0
    assert result.cost_known is False


@pytest.mark.anyio
async def test_summary_passes_environment_and_agent_to_all_filters() -> None:
    lf = _FakeLangfuse()
    await summary(lf, "s", "e", "prod", "agent-42")

    for query in lf.queries:
        values = {f["value"] for f in query["filters"]}
        assert "prod" in values
        assert "agent-42" in values


@pytest.mark.anyio
async def test_summary_raises_a_level_query_failure() -> None:
    async def handler(query: dict[str, Any]) -> list[dict[str, Any]]:
        if "dimensions" in query:
            raise LookupError("level failed")
        return []

    with pytest.raises(LookupError, match="level failed"):
        await summary(_FakeLangfuse(handler=handler), "s", "e", None, None)


# --- _cost_known ------------------------------------------------------------


def test_cost_known_boundaries() -> None:
    assert _cost_known(tokens=1, cost_usd=0.0) is False
    assert _cost_known(tokens=0.5, cost_usd=0.0) is False
    assert _cost_known(tokens=0, cost_usd=0.0) is True
    assert _cost_known(tokens=1, cost_usd=0.000001) is True
    assert _cost_known(tokens=0, cost_usd=5.0) is True
    assert _cost_known(tokens=2576, cost_usd=0.0506) is True


# --- cost_known -------------------------------------------------------------


@pytest.mark.anyio
async def test_cost_known_queries_cost_then_tokens() -> None:
    lf = _FakeLangfuse()
    await cost_known(lf, "s", "e", "prod", "agent-9")

    assert len(lf.queries) == 2
    assert lf.queries[0] == _scalar_query("cost_usd", "s", "e", "prod", "agent-9")
    assert lf.queries[1] == _scalar_query("tokens", "s", "e", "prod", "agent-9")
    assert [_measure(q) for q in lf.queries] == ["totalCost", "totalTokens"]


@pytest.mark.anyio
async def test_cost_known_values() -> None:
    async def handler(query: dict[str, Any]) -> list[dict[str, Any]]:
        if _measure(query) == "totalCost":
            return [{"sum_totalCost": "0.25"}]
        return [{"sum_totalTokens": 1000}]

    assert await cost_known(_FakeLangfuse(handler=handler), "s", "e", None, None) is True


@pytest.mark.anyio
async def test_cost_known_tokens_with_zero_cost_is_unknown() -> None:
    async def handler(query: dict[str, Any]) -> list[dict[str, Any]]:
        if _measure(query) == "totalCost":
            return [{"sum_totalCost": 0.0}]
        return [{"sum_totalTokens": 5}]

    assert await cost_known(_FakeLangfuse(handler=handler), "s", "e", None, None) is False


@pytest.mark.anyio
async def test_cost_known_empty_rows_are_known_and_zero() -> None:
    assert await cost_known(_FakeLangfuse(), "s", "e", None, None) is True


@pytest.mark.anyio
async def test_cost_known_cost_rows_present_tokens_rows_empty() -> None:
    async def handler(query: dict[str, Any]) -> list[dict[str, Any]]:
        if _measure(query) == "totalCost":
            return [{"sum_totalCost": 1.5}]
        return []

    assert await cost_known(_FakeLangfuse(handler=handler), "s", "e", None, None) is True


# --- series -----------------------------------------------------------------


@pytest.mark.anyio
async def test_series_scalar_maps_rows_and_filters_empty_timestamps() -> None:
    async def handler(_query: dict[str, Any]) -> list[dict[str, Any]]:
        return [
            {"time_dimension": "t1", "sum_totalCost": "0.5"},
            {"time_dimension": "", "sum_totalCost": "9"},
            {"time_dimension": "t2"},
            {},
        ]

    lf = _FakeLangfuse(handler=handler)
    result = await series(lf, "cost_usd", "s", "e", "day", "prod", None)

    assert lf.queries == [_scalar_query("cost_usd", "s", "e", "prod", None, "day")]
    assert result.metric == "cost_usd"
    assert result.granularity == "day"
    assert result.start == "s"
    assert result.end == "e"
    assert [(p.ts, p.value) for p in result.points] == [("t1", 0.5), ("t2", 0.0)]


@pytest.mark.anyio
async def test_series_stringifies_a_non_string_timestamp() -> None:
    async def handler(_query: dict[str, Any]) -> list[dict[str, Any]]:
        return [{"time_dimension": 1700000000, "count_count": 3}]

    result = await series(_FakeLangfuse(handler=handler), "runs", "s", "e", "hour", None, None)

    assert len(result.points) == 1
    assert result.points[0].ts == "1700000000"
    assert result.points[0].value == 3.0


@pytest.mark.anyio
async def test_series_scalar_with_no_rows_has_no_points() -> None:
    result = await series(_FakeLangfuse(), "tokens", "s", "e", "day", None, None)
    assert result.points == []
    assert result.metric == "tokens"


@pytest.mark.anyio
async def test_series_rejects_an_unknown_metric() -> None:
    with pytest.raises(KeyError):
        await series(_FakeLangfuse(), "nope", "s", "e", "day", None, None)


@pytest.mark.anyio
async def test_series_error_rate_buckets_sorts_and_skips_missing_ts() -> None:
    async def handler(_query: dict[str, Any]) -> list[dict[str, Any]]:
        return [
            {"time_dimension": "2026-01-02", "level": "ERROR", "count_count": 1},
            {"time_dimension": "2026-01-02", "level": "DEFAULT", "count_count": 3},
            {"time_dimension": "2026-01-01", "level": "DEFAULT", "count_count": 4},
            {"time_dimension": "2026-01-01", "level": "ERROR", "count_count": 4},
            {"level": "ERROR", "count_count": 9},
        ]

    lf = _FakeLangfuse(handler=handler)
    result = await series(lf, "error_rate", "s", "e", "hour", "prod", "agent-5")

    assert lf.queries == [_level_query("s", "e", "prod", "agent-5", "hour")]
    assert result.metric == "error_rate"
    assert result.granularity == "hour"
    assert [(p.ts, p.value) for p in result.points] == [
        ("2026-01-01", 0.5),
        ("2026-01-02", 0.25),
    ]


@pytest.mark.anyio
async def test_error_rate_series_returns_points_for_each_bucket() -> None:
    async def handler(_query: dict[str, Any]) -> list[dict[str, Any]]:
        return [
            {"time_dimension": "b", "level": "DEFAULT", "count_count": "2"},
            {"time_dimension": "a", "level": "ERROR", "count_count": "1"},
            {"time_dimension": "a", "level": "DEFAULT", "count_count": "1"},
        ]

    points = await _error_rate_series(_FakeLangfuse(handler=handler), "s", "e", "day", None, None)

    assert [(p.ts, p.value) for p in points] == [("a", 0.5), ("b", 0.0)]


def test_scalar_and_all_metric_constants() -> None:
    assert metrics.SCALAR_METRICS == ("runs", "latency_p95_ms", "tokens", "cost_usd")
    assert metrics.ALL_METRICS == (
        "runs",
        "latency_p95_ms",
        "tokens",
        "cost_usd",
        "error_rate",
    )
