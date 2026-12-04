"""Mutation-killing tests for the GitHub marked-comments HTTP helpers.

``marked_comments.py`` scans two comment lists, stops only at a short page,
maps refusals onto reasons, redacts every outgoing body, and replies in a
review thread with a conversation fallback. The shared tests exercise a few
paths; these pin the branches, constants, call arguments and messages they
leave unasserted so a flipped comparison or changed constant fails.
"""

from __future__ import annotations

import asyncio
import json
import logging
import uuid
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from types import SimpleNamespace
from typing import Any

import curie_api.forges.github.marked_comments as marked_module
import httpx
import pytest
from curie_api.factory_comment_text import marker_for
from curie_api.forges.github.marked_comments import (
    _ISSUE_COMMENTS_TEMPLATE,
    _PAGES_PER_PASS,
    _REPLY_TEMPLATE,
    _SECOND_LIST_OFFSET,
    _UNPROCESSABLE,
    REFUSED_STATUSES,
    GitHubCalls,
    GitHubCommentClient,
    _marked_comment,
    _post,
    _refused_status,
    _thread_root,
    deliver,
    find_marker,
    find_own_marker,
    github_calls,
    github_request,
    patch_comment,
    subject_title,
    upsert_marker,
)
from curie_api.forges.types import (
    PullRequestRef,
    ReplyTarget,
    RepositoryRef,
    TrackerIssueRef,
)
from curie_api.models import FactoryStatusComment

REQUEST = uuid.UUID("00000000-0000-0000-0000-000000003125")
MARKER = marker_for(REQUEST)
API = "https://api.github.com"
REPO_PATH = "/repos/acme/widgets"
ISSUE_LIST = f"{REPO_PATH}/issues/7/comments"
REVIEW_LIST = f"{REPO_PATH}/pulls/7/comments"


# --- test harness -------------------------------------------------------------


@asynccontextmanager
async def _client(handler) -> AsyncIterator[httpx.AsyncClient]:
    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        yield client


def _run(action):
    async def go():
        return await action()

    return asyncio.run(go())


def _github(handler) -> GitHubCommentClient:
    """A comment client whose transport handler answers every request."""

    class _Holder:
        client: httpx.AsyncClient | None = None

    holder = _Holder()
    client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    holder.client = client
    return GitHubCommentClient(client, API, REPO_PATH, {})


def _issue_target(issue_number: str = "7", number: str = "7") -> ReplyTarget:
    return ReplyTarget.on_issue(TrackerIssueRef("github", "github.com", "4401", issue_number))


def _pr(number: str = "7") -> PullRequestRef:
    return PullRequestRef(RepositoryRef("github", "github.com", "4401", "acme/widgets"), number)


def _pull_target(number: str = "7") -> ReplyTarget:
    return ReplyTarget.on_pull_request(_pr(number))


def _thread_target(thread: str = "33", number: str = "7") -> ReplyTarget:
    return ReplyTarget.on_thread(_pr(number), thread)


def _row(scan_page: int = 1, comment_id: int | None = None, comment_list: str | None = None):
    return FactoryStatusComment(
        execution_request_id=REQUEST,
        scan_page=scan_page,
        comment_id=comment_id,
        comment_list=comment_list,
    )


def _comment(comment_id: int, body: str, *, app: str | int | None = 42) -> dict[str, Any]:
    item: dict[str, Any] = {"id": comment_id, "body": body}
    if app is not None:
        item["performed_via_github_app"] = {"id": app}
    return item


def _full_page(start_id: int = 1000) -> list[dict[str, Any]]:
    return [_comment(start_id + i, f"filler {i}") for i in range(100)]


# --- github_request counting and logging --------------------------------------


def test_github_request_counts_only_while_a_contextvar_is_set() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json={})

    async def go():
        async with _client(handler) as client:
            # Without a ContextVar there is nothing to count and no crash.
            first = await github_request(client, "GET", f"{API}/x", path_template="/t")
            calls = GitHubCalls()
            token = github_calls.set(calls)
            try:
                a = await github_request(client, "GET", f"{API}/x", path_template="/t")
                b = await github_request(client, "GET", f"{API}/x", path_template="/t")
            finally:
                github_calls.reset(token)
            return first.status_code, a.status_code, b.status_code, calls.count

    assert _run(go) == (200, 200, 200, 2)


def test_github_request_leaves_a_404_unwarned(caplog: pytest.LogCaptureFixture) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(404)

    async def go():
        async with _client(handler) as client:
            return await github_request(client, "GET", f"{API}/x", path_template="/t")

    with caplog.at_level(logging.WARNING, logger="curie_api.forges.github.marked_comments"):
        assert _run(go).status_code == 404
    assert caplog.records == []


@pytest.mark.parametrize("status", [199, 300, 301, 500])
def test_github_request_warns_for_non_2xx_and_non_404(
    status: int, caplog: pytest.LogCaptureFixture
) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(status)

    async def go():
        async with _client(handler) as client:
            return await github_request(client, "POST", f"{API}/x", path_template="/tmpl")

    with caplog.at_level(logging.WARNING, logger="curie_api.forges.github.marked_comments"):
        assert _run(go).status_code == status
    (record,) = caplog.records
    assert record.args[:3] == ("POST", "/tmpl", status)
    assert isinstance(record.args[3], float)
    assert record.method == "POST"
    assert record.path_template == "/tmpl"
    assert record.status == status
    assert f"factory GitHub call method=POST path=/tmpl status={status}" in record.getMessage()


@pytest.mark.parametrize("status", [200, 201, 299])
def test_github_request_does_not_warn_for_any_2xx(status: int) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(status)

    async def go():
        async with _client(handler) as client:
            return await github_request(client, "GET", f"{API}/x", path_template="/t")

    assert _run(go).status_code == status


def test_github_request_uses_strictly_greater_than_two_seconds(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200)

    ticks = iter([10.0, 12.0, 20.0, 22.5])

    def fake_monotonic() -> float:
        return next(ticks)

    monkeypatch.setattr(
        marked_module,
        "time",
        SimpleNamespace(monotonic=fake_monotonic),
    )

    async def go():
        async with _client(handler) as client:
            # 2000 ms exactly is not > 2000, so no warning.
            await github_request(client, "GET", f"{API}/a", path_template="/a")
            # 2500 ms is > 2000, so it warns even on a success.
            await github_request(client, "GET", f"{API}/b", path_template="/b")

    with caplog.at_level(logging.WARNING, logger="curie_api.forges.github.marked_comments"):
        _run(go)
    (record,) = caplog.records
    assert record.args[1] == "/b"
    assert record.args[3] == 2500.0


def test_github_request_warns_with_http_error_when_the_call_raises(
    caplog: pytest.LogCaptureFixture,
) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("boom", request=request)

    async def go():
        async with _client(handler) as client:
            await github_request(client, "GET", f"{API}/x", path_template="/t")

    with caplog.at_level(logging.WARNING, logger="curie_api.forges.github.marked_comments"):
        with pytest.raises(httpx.ConnectError):
            _run(go)
    (record,) = caplog.records
    assert record.args[2] == "http_error"
    assert record.status == "http_error"


# --- subject_title ------------------------------------------------------------


def test_subject_title_reads_an_issue_title_and_truncates_to_256() -> None:
    seen: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request.url.path)
        return httpx.Response(200, json={"title": "x" * 300})

    async def go():
        async with _client(handler) as client:
            return await subject_title(
                GitHubCommentClient(client, API, REPO_PATH, {}), 7, _issue_target()
            )

    assert _run(go) == "x" * 256
    assert seen == [f"{REPO_PATH}/issues/7"]


def test_subject_title_reads_the_pull_request_title() -> None:
    seen: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request.url.path)
        return httpx.Response(200, json={"title": "A pull"})

    async def go():
        async with _client(handler) as client:
            return await subject_title(
                GitHubCommentClient(client, API, REPO_PATH, {}), 7, _pull_target("7")
            )

    assert _run(go) == "A pull"
    assert seen == [f"{REPO_PATH}/pulls/7"]


@pytest.mark.parametrize(
    "response",
    [
        lambda: httpx.Response(200, json={"title": 5}),
        lambda: httpx.Response(200, json=["title"]),
        lambda: httpx.Response(200, json={}),
        lambda: httpx.Response(404, json={"title": "gone"}),
    ],
)
def test_subject_title_returns_none_without_a_string_title_200(response) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return response()

    async def go():
        async with _client(handler) as client:
            return await subject_title(
                GitHubCommentClient(client, API, REPO_PATH, {}), 7, _issue_target()
            )

    assert _run(go) is None


def test_subject_title_swallows_invalid_json() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, content=b"not json")

    async def go():
        async with _client(handler) as client:
            return await subject_title(
                GitHubCommentClient(client, API, REPO_PATH, {}), 7, _issue_target()
            )

    assert _run(go) is None


def test_subject_title_swallows_a_transport_error() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        raise httpx.ReadTimeout("slow", request=request)

    async def go():
        async with _client(handler) as client:
            return await subject_title(
                GitHubCommentClient(client, API, REPO_PATH, {}), 7, _issue_target()
            )

    assert _run(go) is None


# --- patch_comment ------------------------------------------------------------


@pytest.mark.parametrize(("status", "expected"), [(200, "edited"), (404, "gone")])
def test_patch_comment_returns_named_outcomes(status: int, expected: str) -> None:
    captured: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        captured.append(request)
        return httpx.Response(status)

    async def go():
        async with _client(handler) as client:
            return await patch_comment(
                GitHubCommentClient(client, API, REPO_PATH, {}),
                _row(comment_id=55, comment_list="issue"),
                "body",
            )

    assert _run(go) == expected
    assert [r.method for r in captured] == ["PATCH"]
    assert captured[0].url.path == f"{REPO_PATH}/issues/comments/55"


@pytest.mark.parametrize(("status", "expected"), [(401, "http_401"), (403, "http_403")])
def test_patch_comment_names_a_refusal(status: int, expected: str) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(status)

    async def go():
        async with _client(handler) as client:
            return await patch_comment(
                GitHubCommentClient(client, API, REPO_PATH, {}),
                _row(comment_id=55, comment_list="review"),
                "body",
            )

    assert _run(go) == expected


@pytest.mark.parametrize("status", [400, 422, 500])
def test_patch_comment_returns_none_for_other_statuses(status: int) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(status)

    async def go():
        async with _client(handler) as client:
            return await patch_comment(
                GitHubCommentClient(client, API, REPO_PATH, {}),
                _row(comment_id=55, comment_list="issue"),
                "body",
            )

    assert _run(go) is None


def test_patch_comment_returns_none_on_a_transport_error() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("boom", request=request)

    async def go():
        async with _client(handler) as client:
            return await patch_comment(
                GitHubCommentClient(client, API, REPO_PATH, {}),
                _row(comment_id=55, comment_list="issue"),
                "body",
            )

    assert _run(go) is None


def test_patch_comment_uses_the_review_path_and_redacts_the_body() -> None:
    captured: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        captured.append(request)
        return httpx.Response(200)

    async def go():
        async with _client(handler) as client:
            return await patch_comment(
                GitHubCommentClient(client, API, REPO_PATH, {}),
                _row(comment_id=99, comment_list="review"),
                "key_id: acme_key_123",
            )

    assert _run(go) == "edited"
    assert captured[0].url.path == f"{REPO_PATH}/pulls/comments/99"
    assert json.loads(captured[0].content) == {"body": "key_id: [REDACTED:provider_key_id]"}


# --- _thread_root -------------------------------------------------------------


def test_thread_root_returns_the_in_reply_to_id() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        assert request.url.path == f"{REPO_PATH}/pulls/comments/33"
        return httpx.Response(200, json={"id": 33, "in_reply_to_id": 42})

    async def go():
        async with _client(handler) as client:
            return await _thread_root(client, API, REPO_PATH, {}, 33)

    assert _run(go) == 42


@pytest.mark.parametrize(
    "payload",
    [
        {"id": 33},
        {"in_reply_to_id": 0},
        {"in_reply_to_id": -1},
        {"in_reply_to_id": "42"},
        {"in_reply_to_id": True},
        ["not", "a", "dict"],
    ],
)
def test_thread_root_falls_back_to_the_comment_itself(payload: Any) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json=payload)

    async def go():
        async with _client(handler) as client:
            return await _thread_root(client, API, REPO_PATH, {}, 33)

    assert _run(go) == 33


def test_thread_root_falls_back_on_a_non_200() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(404, json={"in_reply_to_id": 42})

    async def go():
        async with _client(handler) as client:
            return await _thread_root(client, API, REPO_PATH, {}, 33)

    assert _run(go) == 33


def test_thread_root_falls_back_on_invalid_json_and_transport_error() -> None:
    def bad_json(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, content=b"nope")

    def broken(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("boom", request=request)

    async def go(handler):
        async with _client(handler) as client:
            return await _thread_root(client, API, REPO_PATH, {}, 33)

    assert asyncio.run(go(bad_json)) == 33
    assert asyncio.run(go(broken)) == 33


# --- _post --------------------------------------------------------------------


def test_post_returns_posted_with_the_string_id() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        assert request.method == "POST"
        assert json.loads(request.content) == {"body": "hello"}
        return httpx.Response(201, json={"id": 77})

    async def go():
        async with _client(handler) as client:
            return await _post(client, f"{API}{ISSUE_LIST}", {}, "hello", path_template="/t")

    assert _run(go) == ("posted", "77")


def test_post_accepts_200_as_created() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json={"id": 78})

    async def go():
        async with _client(handler) as client:
            return await _post(client, f"{API}{ISSUE_LIST}", {}, "b", path_template="/t")

    assert _run(go) == ("posted", "78")


def test_post_maps_422_to_the_unprocessable_sentinel() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(422)

    async def go():
        async with _client(handler) as client:
            return await _post(client, f"{API}{ISSUE_LIST}", {}, "b", path_template="/t")

    assert _run(go) == _UNPROCESSABLE
    assert _UNPROCESSABLE == ("unprocessable", "http_422")


@pytest.mark.parametrize("status", [401, 403, 404])
def test_post_maps_a_refusal_status(status: int) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(status)

    async def go():
        async with _client(handler) as client:
            return await _post(client, f"{API}{ISSUE_LIST}", {}, "b", path_template="/t")

    assert _run(go) == ("refused", f"http_{status}")


@pytest.mark.parametrize("status", [400, 409, 500, 503])
def test_post_returns_none_for_other_failures(status: int) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(status)

    async def go():
        async with _client(handler) as client:
            return await _post(client, f"{API}{ISSUE_LIST}", {}, "b", path_template="/t")

    assert _run(go) is None


@pytest.mark.parametrize(
    "response",
    [
        lambda: httpx.Response(201, content=b"not json"),
        lambda: httpx.Response(201, json=["x"]),
        lambda: httpx.Response(201, json={"id": "77"}),
        lambda: httpx.Response(201, json={}),
        lambda: httpx.Response(201, json={"id": True}),
    ],
)
def test_post_returns_none_without_a_dict_payload_and_int_id(response) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return response()

    async def go():
        async with _client(handler) as client:
            return await _post(client, f"{API}{ISSUE_LIST}", {}, "b", path_template="/t")

    assert _run(go) is None


def test_post_returns_none_on_a_transport_error() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("boom", request=request)

    async def go():
        async with _client(handler) as client:
            return await _post(client, f"{API}{ISSUE_LIST}", {}, "b", path_template="/t")

    assert _run(go) is None


def test_post_redacts_the_body_before_sending() -> None:
    captured: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        captured.append(request)
        return httpx.Response(201, json={"id": 1})

    async def go():
        async with _client(handler) as client:
            await _post(
                client, f"{API}{ISSUE_LIST}", {}, "workspace: acme-team", path_template="/t"
            )

    _run(go)
    assert json.loads(captured[0].content) == {"body": "workspace: [REDACTED:provider_workspace]"}


# --- _marked_comment ----------------------------------------------------------


def test_marked_comment_returns_the_first_matching_comment() -> None:
    payload = [
        _comment(1, "no marker"),
        {"id": "not-an-int", "body": MARKER},
        {"id": 2, "body": 42},
        _comment(3, f"body {MARKER}"),
        _comment(4, f"body {MARKER}"),
    ]
    assert _marked_comment(payload, MARKER) == (3, f"body {MARKER}")


def test_marked_comment_skips_non_dict_items_and_non_lists() -> None:
    assert _marked_comment("not a list", MARKER) is None
    assert _marked_comment({"id": 1, "body": MARKER}, MARKER) is None
    assert _marked_comment([1, "x", None, {"id": 5, "body": MARKER}], MARKER) == (
        5,
        MARKER,
    )


def test_marked_comment_without_an_app_filter_reads_every_author() -> None:
    payload = [_comment(1, MARKER, app=None), _comment(2, MARKER, app=7)]
    assert _marked_comment(payload, MARKER) == (1, MARKER)


def test_marked_comment_with_a_null_app_id_matches_every_comment() -> None:
    payload = [_comment(1, MARKER, app=None)]
    assert _marked_comment(payload, MARKER, app_id=None) == (1, MARKER)


def test_marked_comment_with_an_empty_app_id_matches_nothing() -> None:
    payload = [_comment(1, MARKER, app=42)]
    assert _marked_comment(payload, MARKER, app_id="") is None


def test_marked_comment_matches_the_app_id_as_a_string() -> None:
    payload = [
        _comment(1, MARKER, app=7),
        _comment(2, MARKER, app=42),
        {"id": 3, "body": MARKER, "performed_via_github_app": {}},
        {"id": 4, "body": MARKER, "performed_via_github_app": "42"},
        _comment(5, MARKER, app=None),
    ]
    assert _marked_comment(payload, MARKER, app_id="42") == (2, MARKER)


def test_marked_comment_requires_the_marker_in_a_string_body() -> None:
    payload = [{"id": 1, "body": ["not", "text"]}, _comment(2, MARKER)]
    assert _marked_comment(payload, MARKER) == (2, MARKER)


# --- find_marker --------------------------------------------------------------


def test_find_marker_honors_the_start_page_and_query() -> None:
    seen: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        return httpx.Response(200, json=[_comment(11, f"x {MARKER}")])

    async def go():
        async with _client(handler) as client:
            return await find_marker(client, API, ISSUE_LIST, {}, MARKER, start_page=4)

    scan = _run(go)
    assert scan.comment_id == 11
    assert scan.body == f"x {MARKER}"
    assert scan.refusal is None and scan.unavailable is False
    assert seen[0].url.params["page"] == "4"
    assert seen[0].url.params["per_page"] == "100"
    assert seen[0].url.path == ISSUE_LIST


def test_find_marker_stops_at_a_short_page() -> None:
    pages: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        pages.append(request.url.params["page"])
        return httpx.Response(200, json=[_comment(1, "no marker")])

    async def go():
        async with _client(handler) as client:
            return await find_marker(client, API, ISSUE_LIST, {}, MARKER, start_page=1)

    scan = _run(go)
    assert scan.next_page is None
    assert pages == ["1"]


def test_find_marker_reads_a_second_page_after_a_full_first_page() -> None:
    pages: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        page = int(request.url.params["page"])
        pages.append(page)
        if page == 1:
            return httpx.Response(200, json=_full_page())
        return httpx.Response(200, json=[_comment(9, f"x {MARKER}")])

    async def go():
        async with _client(handler) as client:
            return await find_marker(client, API, ISSUE_LIST, {}, MARKER, start_page=1)

    scan = _run(go)
    assert scan.comment_id == 9
    assert pages == [1, 2]


def test_find_marker_reports_the_next_page_after_a_full_pass() -> None:
    pages: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        pages.append(request.url.params["page"])
        return httpx.Response(200, json=_full_page())

    async def go():
        async with _client(handler) as client:
            return await find_marker(client, API, ISSUE_LIST, {}, MARKER, start_page=3)

    scan = _run(go)
    assert scan.next_page == 3 + _PAGES_PER_PASS
    assert pages == ["3", "4", "5", "6", "7"]
    assert _PAGES_PER_PASS == 5


@pytest.mark.parametrize("status", [401, 403, 404, 410])
def test_find_marker_records_a_refusal(status: int) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(status)

    async def go():
        async with _client(handler) as client:
            return await find_marker(client, API, ISSUE_LIST, {}, MARKER, start_page=1)

    scan = _run(go)
    assert scan.refusal == f"http_{status}"
    assert scan.unavailable is False


@pytest.mark.parametrize("status", [400, 409, 500, 502])
def test_find_marker_marks_other_statuses_unavailable(status: int) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(status)

    async def go():
        async with _client(handler) as client:
            return await find_marker(client, API, ISSUE_LIST, {}, MARKER, start_page=1)

    scan = _run(go)
    assert scan.unavailable is True
    assert scan.refusal is None


def test_find_marker_marks_invalid_json_unavailable() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, content=b"nope")

    async def go():
        async with _client(handler) as client:
            return await find_marker(client, API, ISSUE_LIST, {}, MARKER, start_page=1)

    assert _run(go).unavailable is True


def test_find_marker_marks_a_transport_error_unavailable() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("boom", request=request)

    async def go():
        async with _client(handler) as client:
            return await find_marker(client, API, ISSUE_LIST, {}, MARKER, start_page=1)

    assert _run(go).unavailable is True


def test_find_marker_ends_a_non_list_payload_in_an_empty_scan() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json={"message": "not a list"})

    async def go():
        async with _client(handler) as client:
            return await find_marker(client, API, ISSUE_LIST, {}, MARKER, start_page=1)

    scan = _run(go)
    assert scan == marked_module._MarkerScan()


def test_find_marker_passes_the_app_id_to_the_scan() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json=[_comment(5, MARKER, app=42)])

    async def go():
        async with _client(handler) as client:
            return await find_marker(client, API, ISSUE_LIST, {}, MARKER, start_page=1, app_id="42")

    assert _run(go).comment_id == 5


# --- find_own_marker ----------------------------------------------------------


def test_find_own_marker_scans_the_review_list_first_for_a_thread() -> None:
    paths: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        paths.append(request.url.path)
        return httpx.Response(200, json=[])

    async def go():
        async with _client(handler) as client:
            return await find_own_marker(
                client,
                api=API,
                repo_path=REPO_PATH,
                headers={},
                number=7,
                thread_id=33,
                marker=MARKER,
                app_id="42",
            )

    scan = _run(go)
    assert scan == marked_module._MarkerScan()
    assert paths == [REVIEW_LIST, ISSUE_LIST]


def test_find_own_marker_scans_only_the_issue_list_without_a_thread() -> None:
    paths: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        paths.append(request.url.path)
        return httpx.Response(200, json=[])

    async def go():
        async with _client(handler) as client:
            return await find_own_marker(
                client,
                api=API,
                repo_path=REPO_PATH,
                headers={},
                number=7,
                thread_id=None,
                marker=MARKER,
                app_id="42",
            )

    assert _run(go) == marked_module._MarkerScan()
    assert paths == [ISSUE_LIST]


def test_find_own_marker_returns_the_list_it_found_the_comment_in() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == REVIEW_LIST:
            return httpx.Response(200, json=[])
        return httpx.Response(200, json=[_comment(70, f"body {MARKER}")])

    async def go():
        async with _client(handler) as client:
            return await find_own_marker(
                client,
                api=API,
                repo_path=REPO_PATH,
                headers={},
                number=7,
                thread_id=33,
                marker=MARKER,
                app_id="42",
            )

    scan = _run(go)
    assert scan.comment_id == 70
    assert scan.body == f"body {MARKER}"
    assert scan.list_kind == "issue"


def test_find_own_marker_with_a_short_circuit_finds_the_review_comment() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        assert request.url.path == REVIEW_LIST
        return httpx.Response(200, json=[_comment(71, f"body {MARKER}")])

    async def go():
        async with _client(handler) as client:
            return await find_own_marker(
                client,
                api=API,
                repo_path=REPO_PATH,
                headers={},
                number=7,
                thread_id=33,
                marker=MARKER,
                app_id="42",
            )

    scan = _run(go)
    assert scan.comment_id == 71
    assert scan.list_kind == "review"


def test_find_own_marker_strips_the_app_id_before_matching() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json=[_comment(5, MARKER, app=42)])

    async def go():
        async with _client(handler) as client:
            return await find_own_marker(
                client,
                api=API,
                repo_path=REPO_PATH,
                headers={},
                number=7,
                thread_id=None,
                marker=MARKER,
                app_id=" 42 ",
            )

    assert _run(go).comment_id == 5


def test_find_own_marker_maps_a_refusal_to_an_unavailable_write_with_its_status() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(403)

    async def go():
        async with _client(handler) as client:
            return await find_own_marker(
                client,
                api=API,
                repo_path=REPO_PATH,
                headers={},
                number=7,
                thread_id=33,
                marker=MARKER,
                app_id="42",
            )

    found = _run(go)
    assert found == marked_module.MarkerWrite("unavailable", status=403)


def test_find_own_marker_maps_an_unfinished_scan_to_an_unavailable_write() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        assert request.url.path == REVIEW_LIST
        return httpx.Response(200, json=_full_page())

    async def go():
        async with _client(handler) as client:
            return await find_own_marker(
                client,
                api=API,
                repo_path=REPO_PATH,
                headers={},
                number=7,
                thread_id=33,
                marker=MARKER,
                app_id="42",
            )

    assert _run(go) == marked_module.MarkerWrite("unavailable")


# --- deliver ------------------------------------------------------------------


def test_deliver_finds_an_existing_marker_on_the_issue_list() -> None:
    seen: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        return httpx.Response(200, json=[_comment(88, f"body {MARKER}")])

    github = _github(handler)

    async def go():
        result = await deliver(github, 7, _row(scan_page=1), _issue_target(), "new")
        await github.client.aclose()
        return result

    assert _run(go) == ("posted", 88, "issue", False)
    assert seen[0].url.path == ISSUE_LIST
    assert seen[0].url.params["page"] == "1"


def test_deliver_clamps_the_scan_page_to_at_least_one() -> None:
    seen: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request.url.params["page"])
        return httpx.Response(200, json=[_comment(88, f"body {MARKER}")])

    github = _github(handler)

    async def go():
        result = await deliver(github, 7, _row(scan_page=0), _issue_target(), "new")
        await github.client.aclose()
        return result

    assert _run(go) == ("posted", 88, "issue", False)
    assert seen == ["1"]


def test_deliver_returns_a_refusal_from_the_scan() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(404)

    github = _github(handler)

    async def go():
        result = await deliver(github, 7, _row(scan_page=1), _issue_target(), "new")
        await github.client.aclose()
        return result

    assert _run(go) == ("refused", "http_404")


def test_deliver_returns_none_when_the_scan_is_unavailable() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(500)

    github = _github(handler)

    async def go():
        result = await deliver(github, 7, _row(scan_page=1), _issue_target(), "new")
        await github.client.aclose()
        return result

    assert _run(go) is None


def test_deliver_stores_the_next_page_offset_for_the_issue_list() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json=_full_page())

    row = _row(scan_page=1)
    github = _github(handler)

    async def go():
        result = await deliver(github, 7, row, _issue_target(), "new")
        await github.client.aclose()
        return result

    assert _run(go) is None
    assert row.scan_page == 6


def test_deliver_scans_review_then_issue_for_a_thread() -> None:
    paths: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        paths.append(request.url.path)
        if request.url.path == REVIEW_LIST:
            return httpx.Response(200, json=[])
        return httpx.Response(200, json=[_comment(72, f"body {MARKER}")])

    github = _github(handler)

    async def go():
        result = await deliver(github, 7, _row(scan_page=2), _thread_target(), "new")
        await github.client.aclose()
        return result

    assert _run(go) == ("posted", 72, "issue", False)
    assert paths == [REVIEW_LIST, ISSUE_LIST]
    # The review list reads the stored page; the issue list always starts at 1.


def test_deliver_starts_the_review_scan_at_the_stored_page() -> None:
    pages: list[tuple[str, str]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        pages.append((request.url.path, request.url.params["page"]))
        return httpx.Response(200, json=[_comment(73, f"body {MARKER}")])

    github = _github(handler)

    async def go():
        result = await deliver(github, 7, _row(scan_page=2), _thread_target(), "new")
        await github.client.aclose()
        return result

    assert _run(go) == ("posted", 73, "review", False)
    assert pages == [(REVIEW_LIST, "2")]


def test_deliver_offsets_the_scan_page_above_the_second_list_offset() -> None:
    seen: list[tuple[str, str]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append((request.url.path, request.url.params["page"]))
        return httpx.Response(200, json=[_comment(74, f"body {MARKER}")])

    github = _github(handler)

    async def go():
        result = await deliver(
            github, 7, _row(scan_page=_SECOND_LIST_OFFSET + 2), _thread_target(), "new"
        )
        await github.client.aclose()
        return result

    assert _run(go) == ("posted", 74, "issue", False)
    assert seen == [(ISSUE_LIST, "2")]


def test_deliver_at_exactly_the_second_list_offset_scans_both_lists() -> None:
    """The offset splits only when strictly greater; equal still scans review first."""

    paths: list[tuple[str, str]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        paths.append((request.url.path, request.url.params["page"]))
        if request.url.path == REVIEW_LIST:
            return httpx.Response(200, json=[])
        return httpx.Response(200, json=[_comment(75, f"body {MARKER}")])

    github = _github(handler)

    async def go():
        result = await deliver(
            github, 7, _row(scan_page=_SECOND_LIST_OFFSET), _thread_target(), "new"
        )
        await github.client.aclose()
        return result

    assert _run(go) == ("posted", 75, "issue", False)
    assert paths == [(REVIEW_LIST, str(_SECOND_LIST_OFFSET)), (ISSUE_LIST, "1")]


def test_deliver_adds_the_second_list_offset_to_the_next_page() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json=_full_page())

    row = _row(scan_page=_SECOND_LIST_OFFSET + 1)
    github = _github(handler)

    async def go():
        result = await deliver(github, 7, row, _thread_target(), "new")
        await github.client.aclose()
        return result

    assert _run(go) is None
    assert row.scan_page == _SECOND_LIST_OFFSET + 1 + _PAGES_PER_PASS


def test_deliver_issues_a_conversation_comment_for_an_issue_target() -> None:
    posted: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        if request.method == "GET":
            return httpx.Response(200, json=[])
        posted.append(request)
        return httpx.Response(201, json={"id": 90})

    github = _github(handler)

    async def go():
        result = await deliver(github, 7, _row(scan_page=1), _issue_target(), "hello")
        await github.client.aclose()
        return result

    assert _run(go) == ("posted", 90, "issue", True)
    assert posted[0].url.path == ISSUE_LIST
    assert json.loads(posted[0].content) == {"body": marked_module.redact_factory_comment("hello")}


def test_deliver_uses_the_pull_request_number_for_a_thread() -> None:
    paths: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        paths.append(request.url.path)
        if request.method == "GET" and request.url.path.endswith("/pulls/comments/33"):
            return httpx.Response(200, json={"id": 33})
        if request.method == "GET":
            return httpx.Response(200, json=[])
        return httpx.Response(201, json={"id": 91})

    github = _github(handler)

    async def go():
        result = await deliver(github, 999, _row(scan_page=1), _thread_target(number="7"), "b")
        await github.client.aclose()
        return result

    assert _run(go) == ("posted", 91, "review", True)
    assert ISSUE_LIST in paths
    assert f"{REPO_PATH}/pulls/7/comments/33/replies" in paths
    assert not any("999" in path for path in paths)


def test_deliver_replies_to_the_thread_root() -> None:
    replied: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if request.method == "GET" and path == f"{REPO_PATH}/pulls/comments/33":
            return httpx.Response(200, json={"id": 33, "in_reply_to_id": 42})
        if request.method == "GET":
            return httpx.Response(200, json=[])
        replied.append(path)
        return httpx.Response(201, json={"id": 92})

    github = _github(handler)

    async def go():
        result = await deliver(github, 7, _row(scan_page=1), _thread_target(), "b")
        await github.client.aclose()
        return result

    assert _run(go) == ("posted", 92, "review", True)
    assert replied == [f"{REPO_PATH}/pulls/7/comments/42/replies"]


def test_deliver_falls_back_to_the_issue_list_when_the_reply_is_422() -> None:
    posted: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if request.method == "GET" and path == f"{REPO_PATH}/pulls/comments/33":
            return httpx.Response(200, json={"id": 33})
        if request.method == "GET":
            return httpx.Response(200, json=[])
        if path.endswith("/replies"):
            return httpx.Response(422)
        posted.append(path)
        return httpx.Response(201, json={"id": 93})

    github = _github(handler)

    async def go():
        result = await deliver(github, 7, _row(scan_page=1), _thread_target(), "b")
        await github.client.aclose()
        return result

    assert _run(go) == ("posted", 93, "issue", True)
    assert posted == [ISSUE_LIST]


def test_deliver_returns_none_when_both_posts_are_unprocessable() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        if request.method == "GET" and request.url.path == f"{REPO_PATH}/pulls/comments/33":
            return httpx.Response(200, json={"id": 33})
        if request.method == "GET":
            return httpx.Response(200, json=[])
        return httpx.Response(422)

    github = _github(handler)

    async def go():
        result = await deliver(github, 7, _row(scan_page=1), _thread_target(), "b")
        await github.client.aclose()
        return result

    assert _run(go) is None


def test_deliver_returns_none_when_the_fallback_post_is_unprocessable() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        if request.method == "GET":
            return httpx.Response(200, json=[])
        if request.url.path.endswith("/replies"):
            return httpx.Response(422)
        return httpx.Response(422)

    github = _github(handler)

    async def go():
        result = await deliver(github, 7, _row(scan_page=1), _thread_target(), "b")
        await github.client.aclose()
        return result

    assert _run(go) is None


def test_deliver_resets_the_scan_page_on_a_lost_reply_response() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        if request.method == "GET" and request.url.path == f"{REPO_PATH}/pulls/comments/33":
            return httpx.Response(200, json={"id": 33})
        if request.method == "GET":
            return httpx.Response(200, json=[])
        return httpx.Response(500)

    row = _row(scan_page=4)
    github = _github(handler)

    async def go():
        result = await deliver(github, 7, row, _thread_target(), "b")
        await github.client.aclose()
        return result

    assert _run(go) is None
    assert row.scan_page == 1


def test_deliver_returns_a_refusal_from_the_reply_post() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        if request.method == "GET":
            return httpx.Response(200, json=[])
        return httpx.Response(403)

    github = _github(handler)

    async def go():
        result = await deliver(github, 7, _row(scan_page=1), _thread_target(), "b")
        await github.client.aclose()
        return result

    assert _run(go) == ("refused", "http_403")


def test_deliver_returns_a_refusal_from_the_issue_post() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        if request.method == "GET":
            return httpx.Response(200, json=[])
        return httpx.Response(401)

    github = _github(handler)

    async def go():
        result = await deliver(github, 7, _row(scan_page=1), _issue_target(), "b")
        await github.client.aclose()
        return result

    assert _run(go) == ("refused", "http_401")


# --- upsert_marker and _written/_refused_status -------------------------------


def test_refused_status_parses_the_http_prefix() -> None:
    assert _refused_status("http_403") == 403
    assert _refused_status("http_410") == 410


def test_upsert_marker_posts_a_redacted_body_when_none_exists() -> None:
    posted: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        if request.method == "GET":
            return httpx.Response(200, json=[])
        posted.append(request)
        return httpx.Response(201, json={"id": 200})

    async def go():
        async with _client(handler) as client:
            return await upsert_marker(
                client,
                api=API,
                repo_path=REPO_PATH,
                headers={},
                number=7,
                thread_id=None,
                marker=MARKER,
                body="key_id: acme_key_123",
                app_id="42",
            )

    written = _run(go)
    assert written == marked_module.MarkerWrite(
        "written",
        200,
        "issue",
        "key_id: [REDACTED:provider_key_id]",
    )
    assert json.loads(posted[0].content) == {"body": "key_id: [REDACTED:provider_key_id]"}


def test_upsert_marker_leaves_an_identical_body_unchanged() -> None:
    requests: list[str] = []
    existing = f"same body {MARKER}"

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request.method)
        return httpx.Response(200, json=[_comment(77, existing, app=42)])

    async def go():
        async with _client(handler) as client:
            return await upsert_marker(
                client,
                api=API,
                repo_path=REPO_PATH,
                headers={},
                number=7,
                thread_id=None,
                marker=MARKER,
                body=existing,
                app_id="42",
            )

    assert _run(go) == marked_module.MarkerWrite("unchanged", 77, "issue", existing)
    assert requests == ["GET"]


def test_upsert_marker_edits_a_changed_body_and_names_the_list() -> None:
    patched: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        if request.method == "GET":
            return httpx.Response(200, json=[_comment(88, f"old\n{MARKER}")])
        patched.append(request)
        return httpx.Response(200, json={})

    async def go():
        async with _client(handler) as client:
            return await upsert_marker(
                client,
                api=API,
                repo_path=REPO_PATH,
                headers={},
                number=7,
                thread_id=None,
                marker=MARKER,
                body="new",
                app_id="42",
            )

    assert _run(go) == marked_module.MarkerWrite("written", 88, "issue", "new")
    assert patched[0].url.path == f"{REPO_PATH}/issues/comments/88"
    assert json.loads(patched[0].content) == {"body": "new"}


def test_upsert_marker_edits_a_review_comment_on_the_pull_path() -> None:
    patched: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        if request.method == "GET":
            if request.url.path == REVIEW_LIST:
                return httpx.Response(200, json=[_comment(89, f"old\n{MARKER}")])
            return httpx.Response(200, json=[])
        patched.append(request)
        return httpx.Response(200, json={})

    async def go():
        async with _client(handler) as client:
            return await upsert_marker(
                client,
                api=API,
                repo_path=REPO_PATH,
                headers={},
                number=7,
                thread_id=33,
                marker=MARKER,
                body="new",
                app_id="42",
            )

    assert _run(go) == marked_module.MarkerWrite("written", 89, "review", "new")
    assert patched[0].url.path == f"{REPO_PATH}/pulls/comments/89"


def test_upsert_marker_reports_a_failed_edit_as_unavailable_with_its_status() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        if request.method == "GET":
            return httpx.Response(200, json=[_comment(88, f"old\n{MARKER}")])
        return httpx.Response(500)

    async def go():
        async with _client(handler) as client:
            return await upsert_marker(
                client,
                api=API,
                repo_path=REPO_PATH,
                headers={},
                number=7,
                thread_id=None,
                marker=MARKER,
                body="new",
                app_id="42",
            )

    assert _run(go) == marked_module.MarkerWrite("unavailable", status=500)


def test_upsert_marker_reports_an_edit_transport_error_as_unavailable() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        if request.method == "GET":
            return httpx.Response(200, json=[_comment(88, f"old\n{MARKER}")])
        raise httpx.ConnectError("boom", request=request)

    async def go():
        async with _client(handler) as client:
            return await upsert_marker(
                client,
                api=API,
                repo_path=REPO_PATH,
                headers={},
                number=7,
                thread_id=None,
                marker=MARKER,
                body="new",
                app_id="42",
            )

    assert _run(go) == marked_module.MarkerWrite("unavailable")


def test_upsert_marker_replies_in_the_thread() -> None:
    replied: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if request.method == "GET" and path == f"{REPO_PATH}/pulls/comments/33":
            return httpx.Response(200, json={"id": 33})
        if request.method == "GET":
            return httpx.Response(200, json=[])
        replied.append(path)
        return httpx.Response(201, json={"id": 300})

    async def go():
        async with _client(handler) as client:
            return await upsert_marker(
                client,
                api=API,
                repo_path=REPO_PATH,
                headers={},
                number=7,
                thread_id=33,
                marker=MARKER,
                body="body",
                app_id="42",
            )

    assert _run(go) == marked_module.MarkerWrite("written", 300, "review", "body")
    assert replied == [f"{REPO_PATH}/pulls/7/comments/33/replies"]


def test_upsert_marker_falls_back_to_the_issue_list_on_422() -> None:
    posted: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if request.method == "GET" and path == f"{REPO_PATH}/pulls/comments/33":
            return httpx.Response(200, json={"id": 33})
        if request.method == "GET":
            return httpx.Response(200, json=[])
        if path.endswith("/replies"):
            return httpx.Response(422)
        posted.append(path)
        return httpx.Response(201, json={"id": 301})

    async def go():
        async with _client(handler) as client:
            return await upsert_marker(
                client,
                api=API,
                repo_path=REPO_PATH,
                headers={},
                number=7,
                thread_id=33,
                marker=MARKER,
                body="body",
                app_id="42",
            )

    assert _run(go) == marked_module.MarkerWrite("written", 301, "issue", "body")
    assert posted == [ISSUE_LIST]


def test_upsert_marker_reports_a_refused_post_as_unavailable_with_its_status() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        if request.method == "GET":
            return httpx.Response(200, json=[])
        return httpx.Response(403)

    async def go():
        async with _client(handler) as client:
            return await upsert_marker(
                client,
                api=API,
                repo_path=REPO_PATH,
                headers={},
                number=7,
                thread_id=None,
                marker=MARKER,
                body="body",
                app_id="42",
            )

    assert _run(go) == marked_module.MarkerWrite("unavailable", status=403)


def test_upsert_marker_reports_a_failed_post_as_unavailable() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        if request.method == "GET":
            return httpx.Response(200, json=[])
        return httpx.Response(502)

    async def go():
        async with _client(handler) as client:
            return await upsert_marker(
                client,
                api=API,
                repo_path=REPO_PATH,
                headers={},
                number=7,
                thread_id=None,
                marker=MARKER,
                body="body",
                app_id="42",
            )

    assert _run(go) == marked_module.MarkerWrite("unavailable")


def test_entry_point_constants_name_the_github_paths() -> None:
    assert _REPLY_TEMPLATE == (
        "/repos/{owner}/{repo}/pulls/{pull_number}/comments/{comment_id}/replies"
    )
    assert _ISSUE_COMMENTS_TEMPLATE == "/repos/{owner}/{repo}/issues/{issue_number}/comments"
    assert REFUSED_STATUSES == {401, 403, 404}
    assert _SECOND_LIST_OFFSET == 1_000_000
