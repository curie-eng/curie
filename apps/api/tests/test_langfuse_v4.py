"""LangfuseClient against the Langfuse v4 read API (``langfuse_api_version = "v4"``).

Langfuse Cloud is v4-only from 2026-11-16, when Langfuse removes the legacy
trace, observation and metrics reads there. The upstream here is an httpx.MockTransport that
serves ONLY the v2 endpoints and 404s everything else, so a call that still
reaches a legacy path fails the test. Request shapes follow Langfuse's published
OpenAPI spec (cursor pagination via ``meta.cursor``, ``fields`` groups, the
structured ``filter`` parameter). No live Langfuse v4 is involved.
Contract: https://cloud.langfuse.com/generated/api/openapi.yml
"""

import asyncio
import json
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
from typing import Any, Literal

import httpx
import pytest
from curie_api import langfuse as langfuse_module
from curie_api.config import Settings, get_settings
from curie_api.deps import get_langfuse
from curie_api.evalcase import trace_to_eval_case
from curie_api.evals import build_matrix
from curie_api.langfuse import (
    LangfuseClient,
    LangfuseReadLimitExceeded,
    LangfuseTraceNotFound,
    build_tree,
    to_v2_metrics_query,
)
from curie_api.routers.runs import router
from fastapi import FastAPI
from fastapi.testclient import TestClient

_OBS = "/api/public/v2/observations"
_METRICS = "/api/public/v2/metrics"

# Existing fixtures use 2026-11-17 timestamps; freeze the clock inside the
# seven-day trace-list window so the bounded read stays deterministic.
_FROZEN_NOW = datetime(2026, 11, 17, 12, 0, tzinfo=UTC)
_TRACE_LOOKBACK = timedelta(days=7)


@pytest.fixture(autouse=True)
def _frozen_langfuse_clock(monkeypatch: pytest.MonkeyPatch) -> None:
    class FrozenClock(datetime):
        @classmethod
        def now(cls, tz: Any = None) -> datetime:
            if tz is None:
                return _FROZEN_NOW.replace(tzinfo=None)
            return _FROZEN_NOW.astimezone(tz)

    monkeypatch.setattr(langfuse_module, "datetime", FrozenClock)


class _V2Upstream:
    """Serves Observations/Metrics API v2 from a fixed observation list.

    Observations are returned newest-first like the real endpoint, in cursor
    pages of the requested ``limit``. Every request is recorded.
    """

    def __init__(
        self, observations: list[dict[str, Any]], metrics_rows: list[dict[str, Any]] | None = None
    ) -> None:
        self.observations = sorted(
            observations, key=lambda o: o.get("startTime") or "", reverse=True
        )
        self.metrics_rows = metrics_rows or []
        self.requests: list[httpx.Request] = []

    def handle(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        params = request.url.params
        if request.url.path == _OBS:
            return self._observations(params)
        if request.url.path == _METRICS:
            return httpx.Response(200, json={"data": self.metrics_rows})
        return httpx.Response(404, json={"message": "removed in v4"})

    def _observations(self, params: httpx.QueryParams) -> httpx.Response:
        rows = self.observations
        if params.get("traceId"):
            rows = [o for o in rows if o["traceId"] == params["traceId"]]
        if params.get("isRootObservation") == "true":
            rows = [o for o in rows if o.get("isRootObservation")]
        if params.get("filter"):
            rows = [o for o in rows if _matches(o, json.loads(params["filter"]))]
        limit = int(params.get("limit", "50"))
        start = int(params.get("cursor", "0"))
        page = rows[start : start + limit]
        # The Observations API caps string metadata values unless expanded.
        # https://langfuse.com/docs/api-and-data-platform/features/public-api
        expanded = set(params.get("expandMetadata", "").split(","))
        page = [
            {
                **row,
                "metadata": {
                    key: value[:200] if isinstance(value, str) and key not in expanded else value
                    for key, value in row["metadata"].items()
                },
            }
            if isinstance(row.get("metadata"), dict)
            else row
            for row in page
        ]
        meta: dict[str, Any] = {}
        if start + limit < len(rows):
            meta["cursor"] = str(start + limit)
        return httpx.Response(200, json={"data": page, "meta": meta})


def _matches(obs: dict[str, Any], conditions: list[dict[str, Any]]) -> bool:
    for cond in conditions:
        column, operator, value = cond["column"], cond["operator"], cond["value"]
        if column == "isRootObservation" and obs.get("isRootObservation") != value:
            return False
        # Observations API v2 supports stringOptions on string columns, including traceId.
        # https://cloud.langfuse.com/generated/api/openapi.yml
        if column == "traceId" and operator == "any of" and obs.get("traceId") not in value:
            return False
        name = obs.get("traceName") or ""
        if column == "traceName" and operator == "contains" and value not in name:
            return False
        tags = set(obs.get("tags") or [])
        if column == "tags" and operator == "all of" and not set(value) <= tags:
            return False
        if column == "startTime" and operator == ">=" and (obs.get("startTime") or "") < value:
            return False
    return True


def _root(trace_id: str, start: str, **extra: Any) -> dict[str, Any]:
    return {
        "id": f"root-{trace_id}-{start}",
        "traceId": trace_id,
        "type": "SPAN",
        "name": "agent.run",
        "traceName": f"curie-run:agent-A-thread-{trace_id}",
        "startTime": start,
        "parentObservationId": None,
        "isRootObservation": True,
        "tags": [],
        **extra,
    }


def _client(upstream: _V2Upstream, version: Literal["v3", "v4"] = "v4") -> LangfuseClient:
    http = httpx.AsyncClient(transport=httpx.MockTransport(upstream.handle))
    return LangfuseClient(Settings(langfuse_api_version=version), http)


def _filters(request: httpx.Request) -> list[dict[str, Any]]:
    filters: list[dict[str, Any]] = json.loads(request.url.params["filter"])
    return filters


def test_default_api_version_is_v3() -> None:
    assert Settings().langfuse_api_version == "v3"


def test_list_traces_reads_root_observations_as_trace_dicts() -> None:
    upstream = _V2Upstream(
        [
            _root(
                "t1",
                "2026-11-17T10:00:00.000Z",
                input='[{"role": "user", "content": "hi"}]',
                output="plain text",
                metadata={"case_id": "c1"},
                latency=1.5,
                environment="prod",
            ),
            {**_root("t1", "2026-11-17T10:00:01.000Z"), "id": "child", "isRootObservation": False},
        ]
    )

    traces = asyncio.run(_client(upstream).list_traces(limit=20))

    assert [request.url.path for request in upstream.requests] == [_OBS, _OBS]
    assert len(traces) == 1
    trace = traces[0]
    assert trace["id"] == "t1"
    assert trace["name"] == "curie-run:agent-A-thread-t1"
    assert trace["timestamp"] == "2026-11-17T10:00:00.000Z"
    assert trace["input"] == [{"role": "user", "content": "hi"}]
    assert trace["output"] == "plain text"
    assert trace["metadata"] == {"case_id": "c1"}
    assert trace["latency"] == 1.5
    assert trace["environment"] == "prod"


def test_list_traces_filters_by_agent_token_on_the_server() -> None:
    upstream = _V2Upstream(
        [
            _root("a", "2026-11-17T10:00:00.000Z", traceName="curie-run:agent-A-thread-1"),
            _root("b", "2026-11-17T10:00:01.000Z", traceName="curie-run:agent-B-thread-1"),
        ]
    )

    traces = asyncio.run(_client(upstream).list_traces(limit=5, name_contains="agent-A"))

    assert [t["id"] for t in traces] == ["a"]
    assert {
        "type": "string",
        "column": "traceName",
        "operator": "contains",
        "value": "agent-A",
    } in _filters(upstream.requests[0])


def test_list_traces_pages_by_cursor_and_fetches_only_selected_summaries() -> None:
    upstream = _V2Upstream(
        [_root(f"t{i:04d}", f"2026-11-17T10:{i // 60:02d}:{i % 60:02d}.000Z") for i in range(450)]
    )

    traces = asyncio.run(_client(upstream).list_traces(limit=250))

    assert len(traces) == 250
    limits = [int(r.url.params["limit"]) for r in upstream.requests]
    assert max(limits) == 100
    discovery = [request for request in upstream.requests if request.url.params["fields"] == "core"]
    assert len(discovery) == 3
    summaries = [request for request in upstream.requests if request not in discovery]
    selected = [trace_id for request in summaries for trace_id in _filters(request)[0]["value"]]
    assert selected == [f"t{i:04d}" for i in range(449, 199, -1)]
    assert [trace["id"] for trace in traces] == selected


def test_trace_with_several_roots_is_one_row_with_the_earliest_root() -> None:
    upstream = _V2Upstream(
        [
            _root("t1", "2026-11-17T10:00:05.000Z", output="late"),
            _root("t1", "2026-11-17T10:00:00.000Z", output="first"),
        ]
    )

    traces = asyncio.run(_client(upstream).list_traces(limit=10))

    assert len(traces) == 1
    assert traces[0]["output"] == "first"


def test_trace_list_ranks_by_activity_and_reads_earliest_root_across_pages() -> None:
    upstream = _V2Upstream(
        [
            _root("multi", "2026-11-17T10:00:02.000Z", output="later root"),
            _root("single", "2026-11-17T10:00:01.000Z", output="single root"),
            _root("multi", "2026-11-17T09:00:00.000Z", output="earliest root"),
            *[
                _root(
                    "multi",
                    f"2026-11-17T10:00:02.{i:03d}Z",
                )
                for i in range(1, 101)
            ],
        ]
    )
    client = _client(upstream)

    first = asyncio.run(client.list_traces(limit=1))
    assert [(trace["id"], trace["output"]) for trace in first] == [("multi", "earliest root")]
    assert first[0]["timestamp"] == "2026-11-17T09:00:00.000Z"
    traces = asyncio.run(client.list_traces(limit=2))
    assert [(trace["id"], trace["output"]) for trace in traces] == [
        ("multi", "earliest root"),
        ("single", "single root"),
    ]


def test_get_trace_returns_the_trace_dict_or_raises_not_found() -> None:
    upstream = _V2Upstream([_root("t1", "2026-11-17T10:00:00.000Z", sessionId="s1")])
    client = _client(upstream)

    trace = asyncio.run(client.get_trace("t1"))
    assert trace["id"] == "t1"
    assert trace["sessionId"] == "s1"
    request = upstream.requests[0]
    assert request.url.path == _OBS
    assert request.url.params["traceId"] == "t1"
    assert request.url.params["isRootObservation"] == "true"
    assert "trace_context" in request.url.params["fields"]

    with pytest.raises(LangfuseTraceNotFound):
        asyncio.run(client.get_trace("missing"))


def test_get_observations_requests_field_groups_and_decodes_io() -> None:
    children = [
        {
            "id": f"o{i}",
            "traceId": "t1",
            "type": "GENERATION",
            "name": "llm",
            "startTime": f"2026-11-17T10:00:{i % 60:02d}.{i // 60:03d}Z",
            "parentObservationId": "root",
            "isRootObservation": False,
            "model": "m",
            "usageDetails": {"input": 3},
            "input": json.dumps({"q": i}),
            "output": "done",
        }
        for i in range(150)
    ]
    root = {**_root("t1", "2026-11-17T09:59:00.000Z"), "id": "root"}
    upstream = _V2Upstream([root, *children])

    observations = asyncio.run(_client(upstream).get_observations("t1"))

    # More than one page of 100: the v3 read silently stopped at the first.
    assert len(observations) == 151
    assert len(upstream.requests) == 2
    first = upstream.requests[0].url.params
    assert first["traceId"] == "t1"
    for group in ("io", "metadata", "model", "usage"):
        assert group in first["fields"].split(",")
    assert "curie.sandbox_id" in first["expandMetadata"]
    by_id = {o["id"]: o for o in observations}
    assert by_id["o7"]["input"] == {"q": 7}
    assert by_id["o7"]["output"] == "done"
    tree = build_tree(observations)
    assert [node.id for node in tree] == ["root"]
    assert len(tree[0].children) == 150


def test_list_traces_by_tags_reads_every_page_with_server_side_tags() -> None:
    upstream = _V2Upstream(
        [
            _root(
                f"e{i}",
                f"2026-11-17T10:{i // 60:02d}:{i % 60:02d}.000Z",
                tags=["eval", "suite:s1", "version:v1"],
                metadata={"case_id": f"case-{i}", "outcome": "pass"},
            )
            for i in range(230)
        ]
        + [_root("other", "2026-11-17T09:00:00.000Z", tags=["eval", "suite:s2"])]
    )

    traces = asyncio.run(
        _client(upstream).list_traces_by_tags(
            ["eval", "suite:s1"], fields="core,io", order_by="id.asc", require_complete=True
        )
    )

    assert len(traces) == 230
    assert {t["id"] for t in traces} == {f"e{i}" for i in range(230)}
    # v3-only parameters are not sent to v2.
    first = upstream.requests[0].url.params
    assert "orderBy" not in first
    tag_filter = {
        "type": "arrayOptions",
        "column": "tags",
        "operator": "all of",
        "value": ["eval", "suite:s1"],
    }
    assert tag_filter in _filters(upstream.requests[0])
    # What the matrix reads (tags, metadata, timestamp) survives the round trip.
    matrix = build_matrix(traces, "s1", limit_versions=5)
    assert matrix.versions == ["v1"]
    assert len(matrix.cases) == 230
    assert all(cell.status == "pass" for row in matrix.rows for cell in row.cells)


def test_eval_matrix_preserves_long_detail() -> None:
    detail = "Scorer explanation. " * 15
    upstream = _V2Upstream(
        [
            _root(
                "eval",
                "2026-11-17T10:00:00.000Z",
                tags=["eval", "suite:s1", "version:v1"],
                metadata={"case_id": "case-1", "outcome": "fail", "detail": detail},
            )
        ]
    )

    traces = asyncio.run(_client(upstream).list_traces_by_tags(["eval", "suite:s1"]))
    matrix = build_matrix(traces, "s1", limit_versions=5)

    assert matrix.rows[0].cells[0].detail == detail


def test_list_traces_by_tags_applies_from_timestamp() -> None:
    from datetime import UTC, datetime

    upstream = _V2Upstream(
        [
            _root("old", "2026-11-17T09:00:00.000Z", tags=["eval"]),
            _root("new", "2026-11-17T11:00:00.000Z", tags=["eval"]),
        ]
    )

    traces = asyncio.run(
        _client(upstream).list_traces_by_tags(
            ["eval"], from_timestamp=datetime(2026, 11, 17, 10, 0, tzinfo=UTC)
        )
    )

    assert [t["id"] for t in traces] == ["new"]


def test_complete_read_raises_when_the_page_bound_is_exceeded() -> None:
    class _Endless(_V2Upstream):
        def _observations(self, params: httpx.QueryParams) -> httpx.Response:
            row = _root(f"t{len(self.requests)}", "2026-11-17T10:00:00.000Z", tags=["eval"])
            return httpx.Response(200, json={"data": [row], "meta": {"cursor": "more"}})

    with pytest.raises(LangfuseReadLimitExceeded):
        asyncio.run(
            _client(_Endless([])).list_traces_by_tags(["eval"], require_complete=True)
        )


def test_trace_view_metrics_queries_become_root_observation_queries() -> None:
    legacy: dict[str, Any] = {
        "view": "traces",
        "metrics": [{"measure": "latency", "aggregation": "p95"}],
        "filters": [
            {"column": "environment", "operator": "=", "value": "prod", "type": "string"},
            {"column": "name", "operator": "contains", "value": "curie-run:", "type": "string"},
        ],
        "fromTimestamp": "2026-11-17T00:00:00+00:00",
        "toTimestamp": "2026-11-18T00:00:00+00:00",
    }

    rewritten = to_v2_metrics_query(legacy)

    assert rewritten["view"] == "observations"
    assert rewritten["metrics"] == legacy["metrics"]
    assert [f["column"] for f in rewritten["filters"]] == [
        "environment",
        "traceName",
        "isRootObservation",
    ]
    assert rewritten["filters"][-1] == {
        "type": "boolean",
        "column": "isRootObservation",
        "operator": "=",
        "value": True,
    }
    # The caller's query object is not mutated.
    assert legacy["view"] == "traces"
    assert legacy["filters"][1]["column"] == "name"


def test_observation_view_metrics_queries_pass_through() -> None:
    query = {"view": "observations", "metrics": [{"measure": "totalCost", "aggregation": "sum"}]}
    assert to_v2_metrics_query(query) == query


def test_query_metrics_calls_metrics_v2() -> None:
    upstream = _V2Upstream([], metrics_rows=[{"count_count": "7"}])
    query = {
        "view": "traces",
        "metrics": [{"measure": "count", "aggregation": "count"}],
        "filters": [],
    }

    rows = asyncio.run(_client(upstream).query_metrics(query))

    assert rows == [{"count_count": "7"}]
    assert [r.url.path for r in upstream.requests] == [_METRICS]
    sent = json.loads(upstream.requests[0].url.params["query"])
    assert sent["view"] == "observations"


def test_v3_mode_still_calls_legacy_endpoints() -> None:
    seen: list[str] = []

    def handle(request: httpx.Request) -> httpx.Response:
        seen.append(request.url.path)
        return httpx.Response(200, json={"data": [], "meta": {"totalPages": 1}})

    http = httpx.AsyncClient(transport=httpx.MockTransport(handle))
    client = LangfuseClient(Settings(), http)

    asyncio.run(client.list_traces(limit=5))
    asyncio.run(client.get_observations("t1"))
    asyncio.run(client.query_metrics({"view": "traces"}))

    assert seen == ["/api/public/traces", "/api/public/observations", "/api/public/metrics"]


def test_trace_to_eval_case_accepts_a_v4_trace_and_observations() -> None:
    upstream = _V2Upstream(
        [
            _root(
                "t1",
                "2026-11-17T10:00:00.000Z",
                input=json.dumps([{"role": "user", "content": "refund order 1"}]),
                output="Refunded.",
            )
        ]
    )
    client = _client(upstream)

    trace = asyncio.run(client.get_trace("t1"))
    observations = asyncio.run(client.get_observations("t1"))
    case = trace_to_eval_case("t1", trace, observations)

    assert "refund order 1" in json.dumps(case.model_dump())


@contextmanager
def _runs_client(upstream: _V2Upstream) -> Iterator[TestClient]:
    http = httpx.AsyncClient(transport=httpx.MockTransport(upstream.handle))
    app = FastAPI()
    app.include_router(router)
    app.dependency_overrides[get_langfuse] = lambda: LangfuseClient(
        Settings(langfuse_api_version="v4"), http
    )
    with TestClient(app, raise_server_exceptions=False) as client:
        yield client


def _headers() -> dict[str, str]:
    return {"X-API-Key": get_settings().api_key}


@contextmanager
def _route_client(
    handler: Callable[[httpx.Request], httpx.Response],
    version: Literal["v3", "v4"],
) -> Iterator[TestClient]:
    http = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    app = FastAPI()
    app.include_router(router)
    app.dependency_overrides[get_langfuse] = lambda: LangfuseClient(
        Settings(langfuse_api_version=version), http
    )
    with TestClient(app, raise_server_exceptions=False) as client:
        yield client


def _trace_list_handler(
    requests: list[httpx.Request],
) -> Callable[[httpx.Request], httpx.Response]:
    def handle(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        if request.url.path == "/api/public/traces":
            return httpx.Response(200, json={"data": [], "meta": {"totalPages": 1}})
        if request.url.path == _OBS:
            return httpx.Response(200, json={"data": [], "meta": {}})
        return httpx.Response(404, json={"message": "unexpected upstream path"})

    return handle


@pytest.mark.parametrize("version", ["v3", "v4"])
@pytest.mark.parametrize("agent_id", [None, "agent-A"])
def test_runs_router_bounds_trace_list_to_seven_days(
    version: Literal["v3", "v4"], agent_id: str | None
) -> None:
    requests: list[httpx.Request] = []
    url = "/langfuse/traces"
    if agent_id is not None:
        url += f"?agent_id={agent_id}"
    with _route_client(_trace_list_handler(requests), version) as client:
        response = client.get(url, headers=_headers())

    assert response.status_code == 200, response.text
    assert requests, "expected an upstream trace-list request"
    expected = _FROZEN_NOW - _TRACE_LOOKBACK
    if version == "v3":
        assert all(request.url.path == "/api/public/traces" for request in requests)
        for request in requests:
            sent = datetime.fromisoformat(request.url.params["fromTimestamp"])
            assert sent == expected
    else:
        assert all(request.url.path == _OBS for request in requests)
        for request in requests:
            conditions = json.loads(request.url.params["filter"])
            time_bounds = [
                condition
                for condition in conditions
                if condition.get("column") == "startTime"
                and condition.get("operator") == ">="
            ]
            assert len(time_bounds) == 1
            assert datetime.fromisoformat(time_bounds[0]["value"]) == expected
            if agent_id is not None:
                name_filters = [
                    condition
                    for condition in conditions
                    if condition.get("column") == "traceName"
                    and condition.get("operator") == "contains"
                ]
                assert [condition["value"] for condition in name_filters] == [
                    f"agent-{agent_id}"
                ]


_FAILURES: list[int | Literal["connect"]] = [422, 500, "connect"]
_ERROR_DETAILS: dict[int | str, str] = {
    422: "langfuse read failed: upstream 422",
    500: "langfuse read failed: upstream 500",
    "connect": "langfuse read failed: upstream unreachable",
}


def _failing_handler(
    *,
    version: Literal["v3", "v4"],
    failure: int | Literal["connect"],
    target: Literal["all", "trace", "observations"] = "all",
    trace_id: str = "abc",
) -> Callable[[httpx.Request], httpx.Response]:
    def is_trace_read(request: httpx.Request) -> bool:
        if version == "v3":
            return request.url.path == f"/api/public/traces/{trace_id}"
        return (
            request.url.path == _OBS
            and request.url.params.get("isRootObservation") == "true"
        )

    def is_observations_read(request: httpx.Request) -> bool:
        if version == "v3":
            return request.url.path == "/api/public/observations"
        return (
            request.url.path == _OBS
            and request.url.params.get("isRootObservation") != "true"
        )

    def should_fail(request: httpx.Request) -> bool:
        if target == "all":
            return True
        if target == "trace":
            return is_trace_read(request)
        return is_observations_read(request)

    def handle(request: httpx.Request) -> httpx.Response:
        if should_fail(request):
            if failure == "connect":
                raise httpx.ConnectError("upstream refused", request=request)
            return httpx.Response(failure, json={"message": "upstream failure body"})
        if version == "v3" and request.url.path == f"/api/public/traces/{trace_id}":
            return httpx.Response(200, json={"id": trace_id, "name": "demo"})
        if version == "v4" and is_trace_read(request):
            return httpx.Response(
                200,
                json={
                    "data": [
                        {
                            "id": f"root-{trace_id}",
                            "traceId": trace_id,
                            "type": "SPAN",
                            "name": "agent.run",
                            "traceName": f"curie-run:agent-A-thread-{trace_id}",
                            "startTime": "2026-11-17T10:00:00.000Z",
                            "parentObservationId": None,
                            "isRootObservation": True,
                            "tags": [],
                        }
                    ],
                    "meta": {},
                },
            )
        return httpx.Response(200, json={"data": [], "meta": {"totalPages": 1}})

    return handle


@pytest.mark.parametrize("version", ["v3", "v4"])
@pytest.mark.parametrize("failure", _FAILURES, ids=["422", "500", "connect"])
@pytest.mark.parametrize(
    "method,path",
    [
        ("get", "/langfuse/traces"),
        ("get", "/langfuse/traces/abc"),
        ("post", "/langfuse/traces/abc/eval-case"),
    ],
    ids=["list", "detail", "promote"],
)
def test_runs_router_maps_langfuse_read_failures_to_502(
    version: Literal["v3", "v4"],
    failure: int | Literal["connect"],
    method: str,
    path: str,
) -> None:
    handler = _failing_handler(version=version, failure=failure)
    with _route_client(handler, version) as client:
        response = client.request(method.upper(), path, headers=_headers())

    assert response.status_code == 502
    assert response.json() == {"detail": _ERROR_DETAILS[failure]}
    assert "upstream failure body" not in response.text


@pytest.mark.parametrize("version", ["v3", "v4"])
@pytest.mark.parametrize("failure", _FAILURES, ids=["422", "500", "connect"])
@pytest.mark.parametrize("target", ["trace", "observations"])
@pytest.mark.parametrize(
    "method,path",
    [
        ("get", "/langfuse/traces/abc"),
        ("post", "/langfuse/traces/abc/eval-case"),
    ],
    ids=["detail", "promote"],
)
def test_runs_router_maps_each_failed_upstream_read(
    version: Literal["v3", "v4"],
    failure: int | Literal["connect"],
    target: Literal["trace", "observations"],
    method: str,
    path: str,
) -> None:
    handler = _failing_handler(version=version, failure=failure, target=target)
    with _route_client(handler, version) as client:
        response = client.request(method.upper(), path, headers=_headers())

    assert response.status_code == 502, response.text
    assert response.json() == {"detail": _ERROR_DETAILS[failure]}


def test_runs_router_serves_a_v4_trace_tree() -> None:
    root = {**_root("abc", "2026-11-17T10:00:00.000Z"), "id": "root"}
    child = {
        "id": "kid",
        "traceId": "abc",
        "type": "GENERATION",
        "name": "llm",
        "startTime": "2026-11-17T10:00:01.000Z",
        "parentObservationId": "root",
        "isRootObservation": False,
    }
    with _runs_client(_V2Upstream([root, child])) as client:
        response = client.get("/langfuse/traces/abc", headers=_headers())

    assert response.status_code == 200
    body = response.json()
    assert body["trace"]["id"] == "abc"
    assert [node["id"] for node in body["tree"]] == ["root"]
    assert [node["id"] for node in body["tree"][0]["children"]] == ["kid"]


def test_runs_router_maps_a_missing_v4_trace_to_not_ready() -> None:
    with _runs_client(_V2Upstream([])) as client:
        response = client.get("/langfuse/traces/abc", headers=_headers())

    assert response.status_code == 404
    assert response.json()["detail"] == "trace has no observations yet"


def test_runs_router_maps_a_missing_v4_trace_to_not_ready_on_promote() -> None:
    with _runs_client(_V2Upstream([])) as client:
        response = client.post("/langfuse/traces/abc/eval-case", headers=_headers())

    assert response.status_code == 404
    assert response.json()["detail"] == "trace has no observations yet"


def test_runs_router_lists_and_reads_a_rootless_trace() -> None:
    # A physical parent may live in another project or service.
    # https://langfuse.com/docs/api-and-data-platform/features/public-api
    earliest = _root(
        "abc",
        "2026-11-17T10:00:01.000Z",
        id="kid",
        parentObservationId="external-root",
        isRootObservation=False,
        output="first exported observation",
    )
    later = _root(
        "abc",
        "2026-11-17T10:00:02.000Z",
        id="later",
        parentObservationId="kid",
        isRootObservation=False,
        output="later observation",
    )
    rooted = _root("other", "2026-11-17T10:00:00.000Z")
    with _runs_client(_V2Upstream([later, earliest, rooted])) as client:
        listing = client.get("/langfuse/traces", headers=_headers())
        response = client.get("/langfuse/traces/abc", headers=_headers())

    assert listing.status_code == response.status_code == 200
    trace = response.json()["trace"]
    assert [row["id"] for row in listing.json()] == ["abc", "other"]
    assert listing.json()[0] == trace
    assert trace["id"] == "abc"
    assert trace["output"] == "first exported observation"
    assert [node["id"] for node in response.json()["tree"]] == ["kid"]


class _UnboundedRoots(_V2Upstream):
    def _observations(self, params: httpx.QueryParams) -> httpx.Response:
        row = _root("abc", "2026-11-17T10:00:00.000Z")
        return httpx.Response(200, json={"data": [row], "meta": {"cursor": "next"}})


@pytest.mark.parametrize("method", ["get_trace", "get_observations"])
def test_resource_reads_refuse_to_return_a_truncated_trace(method: str) -> None:
    upstream = _UnboundedRoots([])
    client = _client(upstream)
    with pytest.raises(LangfuseReadLimitExceeded):
        asyncio.run(getattr(client, method)("abc"))


@pytest.mark.parametrize("method,suffix", [("get", ""), ("post", "/eval-case")])
def test_runs_router_reports_incomplete_observations_as_upstream_failure(
    method: str, suffix: str
) -> None:
    with _runs_client(_UnboundedRoots([])) as client:
        response = getattr(client, method)(f"/langfuse/traces/abc{suffix}", headers=_headers())
    assert response.status_code == 502
    assert response.json()["detail"] == "trace exceeds read limit"


class _UnboundedTraceRoots(_UnboundedRoots):
    def _observations(self, params: httpx.QueryParams) -> httpx.Response:
        if params.get("isRootObservation") != "true":
            row = _root("abc", "2026-11-17T10:00:00.000Z")
            return httpx.Response(200, json={"data": [row], "meta": {}})
        return super()._observations(params)


@pytest.mark.parametrize(
    "method,suffix", [("get", ""), ("get", "/abc"), ("post", "/abc/eval-case")]
)
def test_runs_router_reports_incomplete_roots_as_upstream_failure(
    method: str, suffix: str
) -> None:
    with _runs_client(_UnboundedTraceRoots([])) as client:
        response = getattr(client, method)(f"/langfuse/traces{suffix}", headers=_headers())
    assert response.status_code == 502
    assert response.json()["detail"] == "trace exceeds read limit"
