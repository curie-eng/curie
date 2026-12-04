"""Unit tests for the eval matrix pivot (no I/O).

These tests target the branch and boundary behavior of ``curie_api.evals``: the
trace metadata readers, the supersede rule, the grid pivot, and both model
rollups. Every assertion is on an observable value, so a changed comparison,
key, or default fails the suite.
"""

from typing import Any

import pytest
from curie_api.evals import (
    _case_count_of,
    _completed,
    _cost_of,
    _detail_of,
    _is_graded,
    _model_of,
    _model_summaries,
    _model_version_summaries,
    _outcome_of,
    _scorer_of,
    _stream_id_of,
    _supersedes,
    _version_of,
    build_matrix,
)
from curie_api.schemas.evals import EvalModelSummary, EvalModelVersionSummary

_UNSET = object()


def _trace(
    tid: str = "t1",
    *,
    version: str | None = "shaA",
    case: str | None = "c1",
    ts: str | None = "2026-07-01T00:00:00Z",
    outcome: str | None = None,
    passed: Any = _UNSET,
    extra: dict[str, Any] | None = None,
    tag_version: str | None = None,
    metadata: Any = _UNSET,
    tags: Any = _UNSET,
) -> dict[str, Any]:
    """A trace shaped like the recorder writes it.

    ``outcome=None`` omits the key entirely (a legacy trace). ``metadata`` and
    ``tags`` can be replaced wholesale for malformed-input cases.
    """
    if metadata is _UNSET:
        meta: Any = {"version": version, "case_id": case}
        if outcome is not None:
            meta["outcome"] = outcome
        if passed is not _UNSET:
            meta["passed"] = passed
        if extra:
            meta.update(extra)
    else:
        meta = metadata
    if tags is _UNSET:
        built: Any = ["eval"]
        if tag_version is not None:
            built.append(f"version:{tag_version}")
        elif version:
            built.append(f"version:{version}")
        built.append("suite:s")
        trace_tags: Any = built
    else:
        trace_tags = tags
    trace: dict[str, Any] = {"id": tid, "metadata": meta}
    if ts is not None:
        trace["timestamp"] = ts
    if trace_tags is not None:
        trace["tags"] = trace_tags
    return trace


# ---------------------------------------------------------------------------
# _outcome_of
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("metadata", "expected"),
    [
        ({"outcome": "plumbing_ok"}, "plumbing_ok"),
        # outcome is authoritative even when passed claims a verdict.
        ({"outcome": "plumbing_ok", "passed": True}, "plumbing_ok"),
        ({"outcome": "pass"}, "pass"),
        ({"outcome": "pass", "passed": False}, "pass"),
        ({"outcome": "fail"}, "fail"),
        ({"outcome": "fail", "passed": True}, "fail"),
        # An unrecognized outcome falls through to the legacy passed field.
        ({"outcome": "unknown", "passed": True}, "pass"),
        ({"outcome": "unknown", "passed": False}, "fail"),
        ({"outcome": "unknown", "passed": None}, "missing"),
        ({"outcome": None, "passed": None}, "missing"),
        ({"passed": True}, "pass"),
        ({"passed": False}, "fail"),
        ({"passed": 0}, "fail"),
        ({"passed": 1}, "pass"),
        ({}, "missing"),
    ],
)
def test_outcome_of_reads_outcome_first_then_passed(
    metadata: dict[str, Any], expected: str
) -> None:
    assert _outcome_of({"metadata": metadata}) == expected


@pytest.mark.parametrize("trace", [{}, {"metadata": None}, {"metadata": {}}])
def test_outcome_of_without_metadata_is_missing(trace: dict[str, Any]) -> None:
    assert _outcome_of(trace) == "missing"


@pytest.mark.parametrize(
    ("trace", "expected"),
    [
        (_trace(outcome="pass"), True),
        (_trace(outcome="fail"), True),
        (_trace(outcome="plumbing_ok"), False),
        (_trace(passed=True), True),
        (_trace(passed=False), True),
        (_trace(passed=None), False),
        ({}, False),
    ],
)
def test_is_graded_only_for_pass_and_fail(trace: dict[str, Any], expected: bool) -> None:
    assert _is_graded(trace) is expected


# ---------------------------------------------------------------------------
# _completed
# ---------------------------------------------------------------------------


def test_completed_pass_ignores_an_error_string() -> None:
    trace = _trace(outcome="pass", extra={"error": "stale error"})
    assert _completed(trace) is True


@pytest.mark.parametrize("error", [_UNSET, None, ""])
def test_completed_fail_without_a_truthy_error_is_completed(error: Any) -> None:
    extra = {} if error is _UNSET else {"error": error}
    assert _completed(_trace(outcome="fail", extra=extra)) is True


def test_completed_fail_with_an_error_is_not_completed() -> None:
    trace = _trace(outcome="fail", extra={"error": "runner classified a failure"})
    assert _completed(trace) is False


def test_completed_legacy_fail_without_error_is_completed() -> None:
    # A pre-#606 trace has no outcome key and no error key, so it must not
    # retroactively read as an incomplete turn.
    assert _completed(_trace(passed=False)) is True


@pytest.mark.parametrize(
    "trace",
    [
        _trace(outcome="plumbing_ok"),
        _trace(passed=None),
        {},
    ],
)
def test_completed_non_graded_is_not_completed(trace: dict[str, Any]) -> None:
    assert _completed(trace) is False


# ---------------------------------------------------------------------------
# _version_of
# ---------------------------------------------------------------------------


def test_version_of_metadata_string_wins_over_a_tag() -> None:
    trace = _trace(version="metaV", tags=["eval", "version:tagV"])
    assert _version_of(trace) == "metaV"


@pytest.mark.parametrize("metadata_version", ["", None, 123, 1.5])
def test_version_of_falls_back_to_the_tag_for_blank_or_non_string_metadata(
    metadata_version: Any,
) -> None:
    trace = {"metadata": {"version": metadata_version}, "tags": ["version:tagV"]}
    assert _version_of(trace) == "tagV"


def test_version_of_returns_the_first_version_tag() -> None:
    trace = {"metadata": {}, "tags": ["suite:s", "version:first", "version:second"]}
    assert _version_of(trace) == "first"


def test_version_of_skips_non_string_tags() -> None:
    trace = {"metadata": {}, "tags": [None, 7, "version:shaB"]}
    assert _version_of(trace) == "shaB"


def test_version_of_an_empty_version_tag_is_an_empty_string() -> None:
    trace = {"metadata": {}, "tags": ["version:"]}
    assert _version_of(trace) == ""


@pytest.mark.parametrize("tags", [None, [], ["suite:s"], "version:shaB"])
def test_version_of_absent_version_is_none(tags: Any) -> None:
    trace: dict[str, Any] = {"metadata": {}}
    if tags is not None:
        trace["tags"] = tags
    assert _version_of(trace) is None


def test_version_of_tolerates_missing_metadata() -> None:
    assert _version_of({"tags": ["version:shaB"]}) == "shaB"


# ---------------------------------------------------------------------------
# _model_of
# ---------------------------------------------------------------------------


def test_model_of_a_missing_trace_is_none() -> None:
    assert _model_of(None) is None


def test_model_of_metadata_string_wins_over_a_tag() -> None:
    trace = _trace(extra={"model": "metaM"}, tags=["eval", "model:tagM"])
    assert _model_of(trace) == "metaM"


@pytest.mark.parametrize("metadata_model", ["", None, 3])
def test_model_of_falls_back_to_the_tag_for_blank_or_non_string_metadata(
    metadata_model: Any,
) -> None:
    trace = {"metadata": {"model": metadata_model}, "tags": ["model:tagM"]}
    assert _model_of(trace) == "tagM"


def test_model_of_reads_the_first_model_tag() -> None:
    trace = {"metadata": {}, "tags": ["model:first", "model:second"]}
    assert _model_of(trace) == "first"


def test_model_of_an_empty_model_tag_is_an_empty_string() -> None:
    assert _model_of({"metadata": {}, "tags": ["model:"]}) == ""


@pytest.mark.parametrize(
    "trace",
    [
        {"metadata": {}},
        {"metadata": {}},
        {"metadata": {}, "tags": []},
        {"metadata": {}, "tags": ["version:shaA"]},
        {"metadata": None, "tags": None},
    ],
)
def test_model_of_unlabelled_trace_is_none(trace: dict[str, Any]) -> None:
    assert _model_of(trace) is None


# ---------------------------------------------------------------------------
# _cost_of
# ---------------------------------------------------------------------------


def test_cost_of_returns_a_float_for_numbers() -> None:
    cost = _cost_of({"metadata": {"cost_usd": 2}})
    assert cost == 2.0
    assert isinstance(cost, float)


def test_cost_of_zero_is_reported_not_treated_as_missing() -> None:
    assert _cost_of({"metadata": {"cost_usd": 0}}) == 0.0


@pytest.mark.parametrize("value", [True, False, "1.5", None, [], {}])
def test_cost_of_ignores_non_numeric_and_boolean_values(value: Any) -> None:
    assert _cost_of({"metadata": {"cost_usd": value}}) is None


@pytest.mark.parametrize("trace", [{}, {"metadata": None}, {"metadata": {}}])
def test_cost_of_absent_cost_is_none(trace: dict[str, Any]) -> None:
    assert _cost_of(trace) is None


# ---------------------------------------------------------------------------
# _detail_of, _stream_id_of, _scorer_of, _case_count_of
# ---------------------------------------------------------------------------


def test_detail_of_a_missing_trace_is_none() -> None:
    assert _detail_of(None) is None


def test_detail_of_returns_a_string_verbatim() -> None:
    assert _detail_of({"metadata": {"detail": "trajectory mismatch"}}) == ("trajectory mismatch")


def test_detail_of_keeps_an_empty_string() -> None:
    assert _detail_of({"metadata": {"detail": ""}}) == ""


@pytest.mark.parametrize(
    "trace",
    [
        {"metadata": {"detail": 5}},
        {"metadata": {"detail": None}},
        {"metadata": {}},
        {"metadata": None},
    ],
)
def test_detail_of_non_string_is_none(trace: dict[str, Any]) -> None:
    assert _detail_of(trace) is None


def test_stream_id_of_a_missing_trace_is_none() -> None:
    assert _stream_id_of(None) is None


def test_stream_id_of_returns_a_truthy_string() -> None:
    assert _stream_id_of({"metadata": {"stream_id": "2000-0"}}) == "2000-0"


@pytest.mark.parametrize(
    "metadata",
    [{"stream_id": ""}, {"stream_id": 12}, {"stream_id": None}, {}],
)
def test_stream_id_of_blank_or_non_string_is_none(metadata: dict[str, Any]) -> None:
    assert _stream_id_of({"metadata": metadata}) is None


def test_scorer_of_a_missing_trace_is_none() -> None:
    assert _scorer_of(None) is None


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        ("grader", "grader"),
        ("trajectory", "trajectory"),
        ("other", None),
        ("", None),
        (None, None),
        (1, None),
    ],
)
def test_scorer_of_accepts_only_the_two_known_scorers(value: Any, expected: Any) -> None:
    assert _scorer_of({"metadata": {"scorer": value}}) == expected


def test_case_count_of_a_missing_trace_is_none() -> None:
    assert _case_count_of(None) is None


def test_case_count_of_returns_zero_as_a_count() -> None:
    count = _case_count_of({"metadata": {"case_count": 0}})
    assert count == 0
    assert isinstance(count, int)


@pytest.mark.parametrize("value", [True, False, 1.5, "3", None])
def test_case_count_of_rejects_booleans_and_non_integers(value: Any) -> None:
    assert _case_count_of({"metadata": {"case_count": value}}) is None


# ---------------------------------------------------------------------------
# _supersedes
# ---------------------------------------------------------------------------


def test_supersedes_an_empty_cell() -> None:
    assert _supersedes(_trace(), None, "2026-07-01T00:00:00Z") is True


def test_supersedes_a_newer_timestamp_wins_within_the_same_kind() -> None:
    current = _trace("current", ts="2026-07-01T00:00:00Z", outcome="fail")
    newer = _trace("newer", ts="2026-07-02T00:00:00Z", outcome="pass")
    older = _trace("older", ts="2026-06-01T00:00:00Z", outcome="pass")
    assert _supersedes(newer, current, "2026-07-02T00:00:00Z") is True
    assert _supersedes(older, current, "2026-06-01T00:00:00Z") is False


def test_supersedes_an_equal_timestamp_replaces_the_current_trace() -> None:
    current = _trace("current", ts="2026-07-01T00:00:00Z", outcome="fail")
    tied = _trace("tied", ts="2026-07-01T00:00:00Z", outcome="pass")
    assert _supersedes(tied, current, "2026-07-01T00:00:00Z") is True


def test_supersedes_a_graded_trace_beats_a_newer_non_graded_one() -> None:
    graded = _trace("graded", ts="2026-07-01T00:00:00Z", outcome="pass")
    plumbing = _trace("plumbing", ts="2026-07-09T00:00:00Z", outcome="plumbing_ok")
    assert _supersedes(graded, plumbing, "2026-07-01T00:00:00Z") is True


def test_supersedes_a_non_graded_trace_never_beats_a_graded_one() -> None:
    graded = _trace("graded", ts="2026-07-01T00:00:00Z", outcome="fail")
    plumbing = _trace("plumbing", ts="2026-07-09T00:00:00Z", outcome="plumbing_ok")
    assert _supersedes(plumbing, graded, "2026-07-09T00:00:00Z") is False


def test_supersedes_within_non_graded_still_uses_the_timestamp() -> None:
    current = {
        "metadata": {"outcome": "plumbing_ok"},
        "timestamp": "2026-07-01T00:00:00Z",
    }
    newer = _trace(ts="2026-07-02T00:00:00Z", outcome="plumbing_ok")
    older = _trace(ts="2026-06-01T00:00:00Z", outcome="plumbing_ok")
    assert _supersedes(newer, current, "2026-07-02T00:00:00Z") is True
    assert _supersedes(older, current, "2026-06-01T00:00:00Z") is False


def test_supersedes_treats_a_missing_current_timestamp_as_empty() -> None:
    current = {"metadata": {"outcome": "pass"}}
    empty = _trace(ts="", outcome="pass")
    assert _supersedes(empty, current, "") is True
    # An empty timestamp loses to any real one.
    dated = _trace("dated", ts="2026-07-02T00:00:00Z", outcome="pass")
    assert _supersedes(empty, dated, "") is False


# ---------------------------------------------------------------------------
# build_matrix: the pivot
# ---------------------------------------------------------------------------


def test_build_matrix_pivots_cases_by_version_with_missing_cells() -> None:
    traces = [
        _trace("t1", version="shaA", case="c2", ts="2026-07-01T00:00:00Z", outcome="pass"),
        _trace("t2", version="shaA", case="c1", ts="2026-07-01T00:00:01Z", outcome="fail"),
        _trace("t3", version="shaB", case="c1", ts="2026-07-02T00:00:00Z", outcome="pass"),
    ]
    matrix = build_matrix(traces, "suite-x", 5)

    assert matrix.suite == "suite-x"
    assert matrix.versions == ["shaB", "shaA"]
    assert matrix.cases == ["c1", "c2"]
    assert [row.case_id for row in matrix.rows] == ["c1", "c2"]
    # Every row carries one cell per shown version, including missing ones.
    assert all(len(row.cells) == 2 for row in matrix.rows)

    cells = {(row.case_id, cell.version): cell for row in matrix.rows for cell in row.cells}
    assert cells[("c1", "shaB")].status == "pass"
    assert cells[("c1", "shaA")].status == "fail"
    assert cells[("c2", "shaA")].status == "pass"
    missing = cells[("c2", "shaB")]
    assert missing.status == "missing"
    assert missing.model is None
    assert missing.detail is None
    assert missing.stream_id is None
    assert missing.scorer is None
    assert missing.case_count is None


def test_build_matrix_drops_cases_from_versions_outside_the_window() -> None:
    traces = [
        _trace("t1", version="shaA", case="ancient", ts="2026-07-01T00:00:00Z", outcome="pass"),
        _trace("t2", version="shaB", case="middle", ts="2026-07-02T00:00:00Z", outcome="fail"),
        _trace("t3", version="shaC", case="recent", ts="2026-07-03T00:00:00Z", outcome="pass"),
    ]
    matrix = build_matrix(traces, "s", 2)

    assert matrix.versions == ["shaC", "shaB"]
    assert matrix.cases == ["middle", "recent"]
    assert [row.case_id for row in matrix.rows] == ["middle", "recent"]


def test_build_matrix_skips_traces_without_a_version_or_a_string_case() -> None:
    traces = [
        _trace("ok", version="shaA", case="kept", ts="2026-07-01T00:00:00Z", outcome="pass"),
        # No version anywhere.
        _trace(
            "no-version",
            version=None,
            case="dropped-1",
            ts="2026-07-02T00:00:00Z",
            outcome="pass",
        ),
        # A blank version is falsy, so the trace is dropped.
        _trace(
            "blank-version",
            version="",
            case="dropped-2",
            ts="2026-07-03T00:00:00Z",
            outcome="pass",
            tags=["version:"],
        ),
        # Non-string case ids are dropped.
        _trace("bad-case", version="shaB", case=None, ts="2026-07-04T00:00:00Z", outcome="pass"),
        _trace("int-case", version="shaB", case=7, ts="2026-07-05T00:00:00Z", outcome="pass"),
        # No case key at all.
        {
            "id": "missing-case",
            "timestamp": "2026-07-06T00:00:00Z",
            "tags": ["version:shaB"],
            "metadata": {"version": "shaB", "outcome": "pass"},
        },
    ]
    matrix = build_matrix(traces, "s", 5)

    assert matrix.versions == ["shaA"]
    assert matrix.cases == ["kept"]
    assert matrix.rows[0].cells[0].status == "pass"
    assert matrix.models == [None]
    assert [summary.total for summary in matrix.model_summaries] == [1]


def test_build_matrix_newest_run_wins_a_cell() -> None:
    traces = [
        _trace("old", ts="2026-07-01T00:00:00Z", outcome="fail"),
        _trace("new", ts="2026-07-02T00:00:00Z", outcome="pass"),
    ]
    matrix = build_matrix(traces, "s", 5)

    assert matrix.rows[0].cells[0].status == "pass"


def test_build_matrix_later_run_wins_a_timestamp_tie() -> None:
    traces = [
        _trace("first", ts="2026-07-01T00:00:00Z", outcome="fail"),
        _trace("second", ts="2026-07-01T00:00:00Z", outcome="pass"),
    ]
    matrix = build_matrix(traces, "s", 5)

    assert matrix.rows[0].cells[0].status == "pass"


def test_build_matrix_cell_carries_the_winning_traces_metadata() -> None:
    traces = [
        _trace(
            "old",
            ts="2026-07-01T00:00:00Z",
            outcome="fail",
            extra={
                "model": "opus",
                "detail": "old detail",
                "stream_id": "1-0",
                "scorer": "grader",
                "case_count": 1,
            },
        ),
        _trace(
            "new",
            ts="2026-07-02T00:00:00Z",
            outcome="pass",
            extra={
                "model": "sonnet",
                "detail": "trajectory mismatch",
                "stream_id": "2-0",
                "scorer": "trajectory",
                "case_count": 3,
            },
        ),
    ]
    cell = build_matrix(traces, "s", 5).rows[0].cells[0]

    assert cell.status == "pass"
    assert cell.model == "sonnet"
    assert cell.detail == "trajectory mismatch"
    assert cell.stream_id == "2-0"
    assert cell.scorer == "trajectory"
    assert cell.case_count == 3


def test_build_matrix_keeps_a_zero_case_count_distinct_from_missing() -> None:
    trace = _trace("t", outcome="pass", extra={"case_count": 0})
    cell = build_matrix([trace], "s", 5).rows[0].cells[0]

    assert cell.case_count == 0


def test_build_matrix_reads_version_and_model_from_tags_when_metadata_lacks_them() -> None:
    traces = [
        {
            "id": "t",
            "timestamp": "2026-07-01T00:00:00Z",
            "tags": ["eval", "version:tagV", "model:tagM"],
            "metadata": {"case_id": "c1", "outcome": "pass"},
        }
    ]
    matrix = build_matrix(traces, "s", 5)

    assert matrix.versions == ["tagV"]
    assert matrix.rows[0].cells[0].model == "tagM"
    assert matrix.models == ["tagM"]


def test_build_matrix_orders_versions_by_each_versions_latest_timestamp() -> None:
    # shaA's first trace is its newest; the later shaB trace must not reorder it.
    traces = [
        _trace("a1", version="shaA", case="c1", ts="2026-07-03T00:00:00Z", outcome="pass"),
        _trace("a2", version="shaA", case="c2", ts="2026-07-01T00:00:00Z", outcome="pass"),
        _trace("b1", version="shaB", case="c1", ts="2026-07-02T00:00:00Z", outcome="pass"),
    ]
    matrix = build_matrix(traces, "s", 5)

    assert matrix.versions == ["shaA", "shaB"]


def test_build_matrix_zero_version_limit_shows_nothing() -> None:
    traces = [_trace("t", outcome="pass")]
    matrix = build_matrix(traces, "s", 0)

    assert matrix.versions == []
    assert matrix.cases == []
    assert matrix.rows == []
    assert matrix.models == []
    assert matrix.model_summaries == []
    assert matrix.model_version_summaries == []


def test_build_matrix_with_no_traces_is_empty() -> None:
    matrix = build_matrix([], "s", 5)

    assert matrix.versions == []
    assert matrix.cases == []
    assert matrix.rows == []
    assert matrix.models == []


def test_build_matrix_same_version_sweep_keeps_every_model() -> None:
    traces = [
        _trace(
            "o1",
            ts="2026-07-01T00:00:00Z",
            outcome="pass",
            extra={"model": "opus", "cost_usd": 0.02},
        ),
        _trace(
            "s1",
            ts="2026-07-01T00:01:00Z",
            outcome="fail",
            extra={"model": "sonnet", "cost_usd": 0.01},
        ),
    ]
    matrix = build_matrix(traces, "s", 5)

    # One grid cell (newest wins), but both models roll up.
    assert matrix.versions == ["shaA"]
    assert matrix.rows[0].cells[0].model == "sonnet"
    assert matrix.models == ["opus", "sonnet"]
    summaries = {summary.model: summary for summary in matrix.model_summaries}
    assert summaries["opus"].passed == 1
    assert summaries["opus"].total == 1
    assert summaries["sonnet"].passed == 0
    assert summaries["sonnet"].total == 1
    assert abs(summaries["opus"].cost_usd - 0.02) < 1e-9
    assert abs(summaries["sonnet"].cost_usd - 0.01) < 1e-9


def test_build_matrix_unlabelled_model_sorts_last_and_keeps_its_cell() -> None:
    traces = [
        _trace("m1", ts="2026-07-01T00:00:00Z", outcome="pass", extra={"model": "opus"}),
        _trace("u1", version="shaB", ts="2026-07-02T00:00:00Z", outcome="fail"),
    ]
    matrix = build_matrix(traces, "s", 5)

    assert matrix.models == ["opus", None]
    cells = {cell.version: cell for cell in matrix.rows[0].cells}
    assert cells["shaA"].model == "opus"
    assert cells["shaB"].model is None


def test_build_matrix_plumbing_cell_beats_nothing_but_a_graded_cell_beats_it() -> None:
    traces = [
        _trace("graded", ts="2026-07-01T00:00:00Z", outcome="pass", extra={"model": "opus"}),
        _trace(
            "plumb",
            ts="2026-07-09T00:00:00Z",
            outcome="plumbing_ok",
            extra={"model": "fake"},
        ),
    ]
    matrix = build_matrix(traces, "s", 5)

    cell = matrix.rows[0].cells[0]
    assert cell.status == "pass"
    assert cell.model == "opus"
    # The fake run is still visible in its own rollup.
    assert matrix.models == ["fake", "opus"]
    summaries = {summary.model: summary for summary in matrix.model_summaries}
    assert summaries["fake"].plumbing == 1
    assert summaries["fake"].total == 0


# ---------------------------------------------------------------------------
# _model_summaries
# ---------------------------------------------------------------------------


def _summaries(
    latest_by_model: dict[tuple[str, str, str | None], dict[str, Any]],
    version_set: set[str],
) -> dict[str | None, EvalModelSummary]:
    return {summary.model: summary for summary in _model_summaries(latest_by_model, version_set)}


def test_model_summaries_count_passes_fails_plumbing_and_cost() -> None:
    latest_by_model = {
        ("shaA", "c1", "opus"): _trace("p", outcome="pass", extra={"cost_usd": 0.25}),
        ("shaA", "c2", "opus"): _trace("f", outcome="fail", extra={"cost_usd": 0.5}),
        ("shaA", "c3", "opus"): _trace("pl", outcome="plumbing_ok"),
        ("shaA", "c4", "opus"): _trace("m", passed=None),
    }
    summaries = _summaries(latest_by_model, {"shaA"})

    assert isinstance(summaries["opus"], EvalModelSummary)
    opus = summaries["opus"]
    assert opus.passed == 1
    assert opus.total == 2  # the plumbing and missing rows are not graded
    assert opus.plumbing == 1
    assert opus.completed == 2
    assert abs(opus.cost_usd - 0.75) < 1e-9


def test_model_summaries_exclude_versions_outside_the_window_entirely() -> None:
    latest_by_model = {
        ("shaA", "c1", "opus"): _trace("p", outcome="pass"),
        ("shaOld", "c1", "opus"): _trace("old", outcome="fail"),
        ("shaOld", "c2", "fake"): _trace("old-plumb", outcome="plumbing_ok"),
    }
    summaries = _summaries(latest_by_model, {"shaA"})

    assert set(summaries) == {"opus"}
    assert summaries["opus"].total == 1
    assert summaries["opus"].passed == 1


def test_model_summaries_keep_a_plumbing_only_model_visible() -> None:
    latest_by_model = {
        ("shaA", "c1", "fake"): _trace("f1", outcome="plumbing_ok"),
        ("shaA", "c2", "fake"): _trace("f2", outcome="plumbing_ok"),
    }
    summaries = _summaries(latest_by_model, {"shaA"})

    fake = summaries["fake"]
    assert fake.total == 0
    assert fake.passed == 0
    assert fake.plumbing == 2
    assert fake.cost_usd is None


def test_model_summaries_cost_is_none_when_no_row_reported_one() -> None:
    latest_by_model = {
        ("shaA", "c1", "free"): _trace("p", outcome="pass"),
    }
    summaries = _summaries(latest_by_model, {"shaA"})

    assert summaries["free"].cost_usd is None


def test_model_summaries_a_reported_zero_cost_is_zero_not_none() -> None:
    latest_by_model = {
        ("shaA", "c1", "free"): _trace("p", outcome="pass", extra={"cost_usd": 0}),
    }
    summaries = _summaries(latest_by_model, {"shaA"})

    assert summaries["free"].cost_usd == 0.0
    assert summaries["free"].cost_usd is not None


def test_model_summaries_a_boolean_cost_is_not_summed() -> None:
    latest_by_model = {
        ("shaA", "c1", "opus"): _trace("p", outcome="pass", extra={"cost_usd": True}),
        ("shaA", "c2", "opus"): _trace("q", outcome="pass", extra={"cost_usd": 0.5}),
    }
    summaries = _summaries(latest_by_model, {"shaA"})

    assert abs(summaries["opus"].cost_usd - 0.5) < 1e-9


def test_model_summaries_completed_excludes_fails_that_never_completed() -> None:
    latest_by_model = {
        ("shaA", "c1", "flaky"): _trace("a", outcome="fail"),
        ("shaA", "c2", "flaky"): _trace(
            "b", outcome="fail", extra={"error": "turn never completed"}
        ),
        ("shaA", "c3", "flaky"): _trace("c", outcome="pass"),
    }
    summaries = _summaries(latest_by_model, {"shaA"})

    flaky = summaries["flaky"]
    assert flaky.total == 3
    assert flaky.passed == 1
    assert flaky.completed == 2


def test_model_summaries_order_named_models_alphabetically_with_none_last() -> None:
    latest_by_model = {
        ("shaA", "c1", "zeta"): _trace("z", outcome="pass"),
        ("shaA", "c2", None): _trace("u", outcome="pass"),
        ("shaA", "c3", "alpha"): _trace("a", outcome="pass"),
    }
    summaries = _model_summaries(latest_by_model, {"shaA"})

    assert [summary.model for summary in summaries] == ["alpha", "zeta", None]


def test_model_summaries_of_an_empty_window_is_empty() -> None:
    assert _model_summaries({}, {"shaA"}) == []


# ---------------------------------------------------------------------------
# _model_version_summaries
# ---------------------------------------------------------------------------


def test_model_version_summaries_slice_counts_per_sha_and_model() -> None:
    latest_by_model = {
        ("shaB", "c1", "opus"): _trace("b1", outcome="pass"),
        ("shaB", "c2", "opus"): _trace("b2", outcome="fail", extra={"error": "never completed"}),
        ("shaA", "c1", "opus"): _trace("a1", outcome="pass"),
        ("shaA", "c1", None): _trace("a2", outcome="plumbing_ok"),
        ("shaA", "c2", "fake"): _trace("a3", outcome="plumbing_ok"),
        ("shaC", "c1", "opus"): _trace("c1", outcome="pass"),
    }
    summaries = _model_version_summaries(latest_by_model, {"shaA", "shaB"})

    assert all(isinstance(s, EvalModelVersionSummary) for s in summaries)
    assert [(s.version, s.model) for s in summaries] == [
        ("shaA", "fake"),
        ("shaA", "opus"),
        ("shaA", None),
        ("shaB", "opus"),
    ]
    by_key = {(s.version, s.model): s for s in summaries}

    assert by_key[("shaA", "opus")].passed == 1
    assert by_key[("shaA", "opus")].total == 1
    assert by_key[("shaA", "opus")].completed == 1
    assert by_key[("shaA", "opus")].plumbing == 0

    fake = by_key[("shaA", "fake")]
    assert fake.total == 0
    assert fake.plumbing == 1
    assert fake.completed == 0

    unlabelled = by_key[("shaA", None)]
    assert unlabelled.total == 0
    assert unlabelled.plumbing == 1

    # shaB keeps its own counts: the completed fail does not hide the pass.
    sha_b = by_key[("shaB", "opus")]
    assert sha_b.total == 2
    assert sha_b.passed == 1
    assert sha_b.completed == 1


def test_model_version_summaries_ignore_versions_outside_the_window() -> None:
    latest_by_model = {
        ("shaOld", "c1", "opus"): _trace("old", outcome="pass"),
        ("shaNew", "c1", "opus"): _trace("new", outcome="fail"),
    }
    summaries = _model_version_summaries(latest_by_model, {"shaNew"})

    assert [(s.version, s.model) for s in summaries] == [("shaNew", "opus")]
    assert summaries[0].total == 1
    assert summaries[0].passed == 0


def test_model_version_summaries_skip_missing_rows() -> None:
    latest_by_model = {
        ("shaA", "c1", "opus"): _trace("m", passed=None),
    }
    assert _model_version_summaries(latest_by_model, {"shaA"}) == []


def test_model_version_summaries_sort_versions_then_models() -> None:
    latest_by_model = {
        ("shaB", "c1", "zeta"): _trace("b1", outcome="pass"),
        ("shaB", "c2", "alpha"): _trace("b2", outcome="pass"),
        ("shaA", "c1", "zeta"): _trace("a1", outcome="pass"),
        ("shaA", "c2", "alpha"): _trace("a2", outcome="pass"),
    }
    summaries = _model_version_summaries(latest_by_model, {"shaA", "shaB"})

    assert [(s.version, s.model) for s in summaries] == [
        ("shaA", "alpha"),
        ("shaA", "zeta"),
        ("shaB", "alpha"),
        ("shaB", "zeta"),
    ]


def test_build_matrix_exposes_per_version_summaries_for_the_shown_window() -> None:
    traces = [
        _trace("older", version="shaA", ts="2026-07-01T00:00:00Z", outcome="pass"),
        _trace("shown-old", version="shaB", ts="2026-07-02T00:00:00Z", outcome="fail"),
        _trace("shown-new", version="shaC", ts="2026-07-03T00:00:00Z", outcome="pass"),
    ]
    matrix = build_matrix(traces, "s", 2)

    assert matrix.versions == ["shaC", "shaB"]
    # Only in-window versions contribute, so shaA (third newest) is absent.
    assert [(s.version, s.model) for s in matrix.model_version_summaries] == [
        ("shaB", None),
        ("shaC", None),
    ]
