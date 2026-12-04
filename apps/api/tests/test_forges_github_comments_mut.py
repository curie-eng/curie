"""Mutation-killing tests for the GitHub marked-comments adapter (ADR 0197).

The adapter wraps GitHub's issue-comment and pull-request review-comment lists
behind the MarkedComments port. It carries the core's marker as an HTML comment
on its own line, honors only comments the App itself posted, maps an HTTP
refusal onto a typed error, and posts, edits or replies according to the
target. Every assertion here is on an observable value, branch, error or
request argument so a changed comparison, constant or call argument fails.
"""

from __future__ import annotations

import asyncio
import json
from types import SimpleNamespace

import curie_api.forges.github.comments as comments_module
import httpx
import pytest
from curie_api.forges.capabilities import MARKED_COMMENT_OPERATIONS, Support
from curie_api.forges.errors import NotFound, Unauthorized, Unavailable
from curie_api.forges.github.comments import GitHubMarkedComments, static_token
from curie_api.forges.github.marked_comments import MarkerWrite
from curie_api.forges.types import (
    GITHUB,
    MarkedComment,
    PullRequestRef,
    ReplyTarget,
    RepositoryRef,
    TrackerIssueRef,
)

REPO = "acme/widgets"
REPO_ID = 9001
API = "https://api.github.com"
APP_ID = "51"
NUMBER = 7
ISSUE_LIST = f"/repos/{REPO}/issues/{NUMBER}/comments"
REVIEW_LIST = f"/repos/{REPO}/pulls/{NUMBER}/comments"


def _comment(comment_id: int, body: str, *, app: str | int | None = APP_ID) -> dict[str, object]:
    item: dict[str, object] = {"id": comment_id, "body": body}
    if app is not None:
        item["performed_via_github_app"] = {"id": app}
    return item


def _embedded(marker: str, body: str = "body") -> str:
    return f"{body}\n\n<!-- {marker} -->\n"


def _issue_target(
    *, number: int = NUMBER, kind: str = GITHUB, scope: str = str(REPO_ID)
) -> ReplyTarget:
    return ReplyTarget.on_issue(TrackerIssueRef(kind, "github.com", scope, str(number)))


def _pull_request(
    *, number: str = str(NUMBER), kind: str = GITHUB, project: str = str(REPO_ID)
) -> PullRequestRef:
    return PullRequestRef(RepositoryRef(kind, "github.com", project, REPO), number)


def _pr_target(**kwargs: object) -> ReplyTarget:
    return ReplyTarget.on_pull_request(_pull_request(**kwargs))


def _thread_target(*, thread: str = "555", **kwargs: object) -> ReplyTarget:
    return ReplyTarget.on_thread(_pull_request(**kwargs), thread)


class _Server:
    """A MockTransport handler that records every request it answers."""

    def __init__(self, handle) -> None:
        self.requests: list[httpx.Request] = []
        self._handle = handle

    def __call__(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        return self._handle(request)


def _run(server, action, *, app_id: str = APP_ID, api: str = API):
    async def run():
        async with httpx.AsyncClient(transport=httpx.MockTransport(server)) as client:
            adapter = GitHubMarkedComments(
                client,
                api=api,
                host="github.com",
                repo_full_name=REPO,
                repository_id=REPO_ID,
                token=static_token("fixture-token"),
                app_id=app_id,
            )
            return await action(adapter)

    return asyncio.run(run())


def _never(request: httpx.Request) -> httpx.Response:
    raise AssertionError(f"unexpected request {request.method} {request.url}")


def test_static_token_returns_the_minted_token() -> None:
    source = static_token("abc123")
    assert asyncio.run(source()) == "abc123"


def test_embed_appends_the_marker_as_an_html_comment_after_the_body() -> None:
    assert GitHubMarkedComments.embed("M1", "hello") == "hello\n\n<!-- M1 -->\n"
    assert GitHubMarkedComments.embed("M1", "") == "\n\n<!-- M1 -->\n"


def test_the_adapter_declares_every_marked_comment_operation_supported() -> None:
    assert GitHubMarkedComments.kind == "github"
    assert GitHubMarkedComments.kind == GITHUB
    assert set(GitHubMarkedComments.capabilities) == set(MARKED_COMMENT_OPERATIONS)
    assert all(
        support is Support.SUPPORTED for support in GitHubMarkedComments.capabilities.values()
    )


def test_find_marked_returns_the_owned_comment_for_an_issue() -> None:
    body = _embedded("status", "the status")

    def handle(request: httpx.Request) -> httpx.Response:
        assert request.method == "GET"
        assert request.url.path == ISSUE_LIST
        assert request.url.params["per_page"] == "100"
        assert request.url.params["page"] == "1"
        assert request.headers["Authorization"] == "Bearer fixture-token"
        return httpx.Response(200, json=[_comment(41, body)])

    target = _issue_target()
    found = _run(_Server(handle), lambda adapter: adapter.find_marked(target, "status"))

    assert found == MarkedComment("41", target, body)
    assert found is not None
    assert found.id == "41"
    assert found.body == body
    assert found.target == target


def test_find_marked_requires_the_html_marker_with_its_exact_spacing() -> None:
    def handle(request: httpx.Request) -> httpx.Response:
        # Carries the words but not the marker template this adapter searches.
        return httpx.Response(200, json=[_comment(41, "the status\n\n<!--status-->\n")])

    found = _run(_Server(handle), lambda adapter: adapter.find_marked(_issue_target(), "status"))

    assert found is None


def test_find_marked_skips_comments_the_app_did_not_post() -> None:
    body = _embedded("status")

    def handle(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            json=[
                _comment(1, body, app=999),
                _comment(2, body, app=None),
                _comment(3, body, app=APP_ID),
            ],
        )

    found = _run(_Server(handle), lambda adapter: adapter.find_marked(_issue_target(), "status"))

    assert found is not None
    assert found.id == "3"


def test_find_marked_with_an_empty_app_id_matches_no_comment() -> None:
    def handle(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json=[_comment(41, _embedded("status"), app=APP_ID)])

    found = _run(
        _Server(handle),
        lambda adapter: adapter.find_marked(_issue_target(), "status"),
        app_id="",
    )

    assert found is None


def test_find_marked_strips_surrounding_space_from_the_app_id() -> None:
    def handle(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json=[_comment(41, _embedded("status"), app=APP_ID)])

    found = _run(
        _Server(handle),
        lambda adapter: adapter.find_marked(_issue_target(), "status"),
        app_id=" 51 ",
    )

    assert found is not None
    assert found.id == "41"


@pytest.mark.parametrize(
    ("status", "error"),
    [
        (401, Unauthorized),
        (403, Unauthorized),
        (404, NotFound),
        (410, NotFound),
        (500, Unavailable),
    ],
)
def test_find_marked_maps_a_refused_listing_to_a_typed_error(
    status: int, error: type[Exception]
) -> None:
    def handle(request: httpx.Request) -> httpx.Response:
        return httpx.Response(status)

    with pytest.raises(error) as caught:
        _run(_Server(handle), lambda adapter: adapter.find_marked(_issue_target(), "status"))

    assert str(caught.value) == "comments"


def test_find_marked_stops_at_the_first_refused_list_for_a_thread() -> None:
    server = _Server(lambda request: httpx.Response(403))

    with pytest.raises(Unauthorized) as caught:
        _run(server, lambda adapter: adapter.find_marked(_thread_target(), "status"))

    assert str(caught.value) == "comments"
    assert [request.url.path for request in server.requests] == [REVIEW_LIST]


def test_find_marked_scans_the_review_list_before_the_conversation_for_a_thread() -> None:
    review_body = _embedded("status")

    def handle(request: httpx.Request) -> httpx.Response:
        assert request.url.path == REVIEW_LIST
        return httpx.Response(200, json=[_comment(70, review_body)])

    server = _Server(handle)
    found = _run(server, lambda adapter: adapter.find_marked(_thread_target(), "status"))

    assert found is not None
    assert found.id == "70"
    assert [request.url.path for request in server.requests] == [REVIEW_LIST]


def test_find_marked_falls_through_to_the_conversation_for_a_thread() -> None:
    issue_body = _embedded("status")

    def handle(request: httpx.Request) -> httpx.Response:
        if request.url.path == REVIEW_LIST:
            return httpx.Response(200, json=[])
        assert request.url.path == ISSUE_LIST
        return httpx.Response(200, json=[_comment(71, issue_body)])

    server = _Server(handle)
    found = _run(server, lambda adapter: adapter.find_marked(_thread_target(), "status"))

    assert found is not None
    assert found.id == "71"
    assert [request.url.path for request in server.requests] == [REVIEW_LIST, ISSUE_LIST]


def test_find_marked_reports_a_listing_it_cannot_finish_as_unavailable() -> None:
    filler = [_comment(1000 + index, f"filler {index}") for index in range(100)]
    pages: list[int] = []

    def handle(request: httpx.Request) -> httpx.Response:
        pages.append(int(request.url.params["page"]))
        return httpx.Response(200, json=filler)

    with pytest.raises(Unavailable) as caught:
        _run(_Server(handle), lambda adapter: adapter.find_marked(_issue_target(), "status"))

    assert pages == [1, 2, 3, 4, 5]
    assert str(caught.value) == "comments"


@pytest.mark.parametrize(
    ("kind", "scope"),
    [("gitlab", str(REPO_ID)), (GITHUB, "9999")],
)
def test_find_marked_refuses_an_issue_outside_this_repository(kind: str, scope: str) -> None:
    server = _Server(_never)

    with pytest.raises(NotFound) as caught:
        _run(
            server,
            lambda adapter: adapter.find_marked(_issue_target(kind=kind, scope=scope), "s"),
        )

    assert str(caught.value) == "issue"
    assert server.requests == []


@pytest.mark.parametrize(
    ("kind", "project"),
    [("gitlab", str(REPO_ID)), (GITHUB, "9999")],
)
def test_find_marked_refuses_a_pull_request_from_another_repository(
    kind: str, project: str
) -> None:
    server = _Server(_never)

    with pytest.raises(NotFound) as caught:
        _run(
            server,
            lambda adapter: adapter.find_marked(
                _thread_target(kind=kind, project=project), "status"
            ),
        )

    assert str(caught.value) == "pull request"
    assert server.requests == []


def test_find_marked_uses_the_pull_request_number_for_both_lists() -> None:
    issue_list = f"/repos/{REPO}/issues/42/comments"
    review_list = f"/repos/{REPO}/pulls/42/comments"

    def handle(request: httpx.Request) -> httpx.Response:
        assert request.url.path in {issue_list, review_list}
        return httpx.Response(200, json=[])

    server = _Server(handle)
    found = _run(server, lambda adapter: adapter.find_marked(_thread_target(number="42"), "status"))

    assert found is None
    assert [request.url.path for request in server.requests] == [review_list, issue_list]


def test_find_marked_on_a_pull_request_conversation_scans_only_the_issue_list() -> None:
    issue_list = f"/repos/{REPO}/issues/42/comments"
    body = _embedded("status")

    def handle(request: httpx.Request) -> httpx.Response:
        assert request.url.path == issue_list
        return httpx.Response(200, json=[_comment(51, body)])

    server = _Server(handle)
    target = _pr_target(number="42")
    found = _run(server, lambda adapter: adapter.find_marked(target, "status"))

    assert found is not None
    assert found.id == "51"
    assert [request.url.path for request in server.requests] == [issue_list]


def test_upsert_marked_on_a_pull_request_conversation_posts_to_the_issue_list() -> None:
    posted: list[httpx.Request] = []

    def handle(request: httpx.Request) -> httpx.Response:
        if request.method == "GET":
            assert request.url.path == f"/repos/{REPO}/issues/42/comments"
            return httpx.Response(200, json=[])
        assert request.method == "POST"
        assert request.url.path == f"/repos/{REPO}/issues/42/comments"
        posted.append(request)
        return httpx.Response(201, json={"id": 950})

    result = _run(
        _Server(handle),
        lambda adapter: adapter.upsert_marked(_pr_target(number="42"), "status", "the body"),
    )

    assert result.written is True
    assert result.comment.id == "950"
    assert result.comment.body == _embedded("status", "the body")
    assert len(posted) == 1


def test_find_marked_strips_a_trailing_slash_from_the_api_base() -> None:
    def handle(request: httpx.Request) -> httpx.Response:
        assert request.url.path == ISSUE_LIST
        return httpx.Response(200, json=[])

    found = _run(
        _Server(handle),
        lambda adapter: adapter.find_marked(_issue_target(), "status"),
        api="https://api.github.com/",
    )

    assert found is None


def test_find_marked_returns_none_when_the_scan_lacks_an_id(monkeypatch) -> None:
    async def fake(*args: object, **kwargs: object) -> object:
        return SimpleNamespace(comment_id=None, body="found")

    monkeypatch.setattr(comments_module, "find_own_marker", fake)

    assert _run(_Server(_never), lambda adapter: adapter.find_marked(_issue_target(), "s")) is None


def test_find_marked_returns_none_when_the_scan_lacks_a_body(monkeypatch) -> None:
    async def fake(*args: object, **kwargs: object) -> object:
        return SimpleNamespace(comment_id=5, body=None)

    monkeypatch.setattr(comments_module, "find_own_marker", fake)

    assert _run(_Server(_never), lambda adapter: adapter.find_marked(_issue_target(), "s")) is None


def test_find_facts_searches_the_marker_prefix_verbatim() -> None:
    body = "curie-facts:sha256-deadbeef"

    def handle(request: httpx.Request) -> httpx.Response:
        assert request.url.path == ISSUE_LIST
        return httpx.Response(200, json=[_comment(52, body)])

    target = _issue_target()
    found = _run(_Server(handle), lambda adapter: adapter.find_facts(target, "curie-facts:"))

    assert found == MarkedComment("52", target, body)


def test_find_facts_maps_a_refusal_to_the_comments_reason() -> None:
    with pytest.raises(Unauthorized) as caught:
        _run(
            _Server(lambda request: httpx.Response(401)),
            lambda adapter: adapter.find_facts(_issue_target(), "curie-facts:"),
        )

    assert str(caught.value) == "comments"


def test_find_facts_returns_none_when_the_scan_lacks_a_body(monkeypatch) -> None:
    async def fake(*args: object, **kwargs: object) -> object:
        return SimpleNamespace(comment_id=6, body=None)

    monkeypatch.setattr(comments_module, "find_own_marker", fake)

    assert _run(_Server(_never), lambda adapter: adapter.find_facts(_issue_target(), "p")) is None


def test_upsert_marked_posts_the_embedded_body_when_none_exists() -> None:
    posted: list[httpx.Request] = []

    def handle(request: httpx.Request) -> httpx.Response:
        if request.method == "GET":
            assert request.url.path == ISSUE_LIST
            return httpx.Response(200, json=[])
        assert request.method == "POST"
        assert request.url.path == ISSUE_LIST
        assert request.headers["Authorization"] == "Bearer fixture-token"
        posted.append(request)
        return httpx.Response(201, json={"id": 4321})

    target = _issue_target()
    result = _run(
        _Server(handle), lambda adapter: adapter.upsert_marked(target, "status", "the body")
    )

    assert result.written is True
    assert result.comment.id == "4321"
    assert result.comment.target == target
    assert result.comment.body == _embedded("status", "the body")
    assert json.loads(posted[0].content) == {"body": _embedded("status", "the body")}


def test_upsert_marked_leaves_an_identical_body_unchanged() -> None:
    existing = _embedded("status", "the body")

    def handle(request: httpx.Request) -> httpx.Response:
        assert request.method == "GET"
        return httpx.Response(200, json=[_comment(77, existing)])

    server = _Server(handle)
    result = _run(
        server, lambda adapter: adapter.upsert_marked(_issue_target(), "status", "the body")
    )

    assert result.written is False
    assert result.comment.id == "77"
    assert result.comment.body == existing
    assert [request.method for request in server.requests] == ["GET"]


def test_upsert_marked_edits_a_changed_body_in_place() -> None:
    patched: list[httpx.Request] = []

    def handle(request: httpx.Request) -> httpx.Response:
        if request.method == "GET":
            return httpx.Response(200, json=[_comment(77, _embedded("status", "old"))])
        assert request.method == "PATCH"
        assert request.url.path == f"/repos/{REPO}/issues/comments/77"
        patched.append(request)
        return httpx.Response(200, json={})

    result = _run(
        _Server(handle), lambda adapter: adapter.upsert_marked(_issue_target(), "status", "new")
    )

    assert result.written is True
    assert result.comment.id == "77"
    assert result.comment.body == _embedded("status", "new")
    assert json.loads(patched[0].content) == {"body": _embedded("status", "new")}


def test_upsert_marked_edits_on_the_review_comment_path() -> None:
    patched: list[httpx.Request] = []

    def handle(request: httpx.Request) -> httpx.Response:
        if request.method == "GET":
            assert request.url.path == REVIEW_LIST
            return httpx.Response(200, json=[_comment(88, _embedded("status", "old"))])
        assert request.method == "PATCH"
        assert request.url.path == f"/repos/{REPO}/pulls/comments/88"
        patched.append(request)
        return httpx.Response(200, json={})

    result = _run(
        _Server(handle), lambda adapter: adapter.upsert_marked(_thread_target(), "status", "new")
    )

    assert result.written is True
    assert result.comment.id == "88"
    assert len(patched) == 1


def test_upsert_marked_raises_unavailable_when_the_post_fails() -> None:
    def handle(request: httpx.Request) -> httpx.Response:
        if request.method == "GET":
            return httpx.Response(200, json=[])
        return httpx.Response(500)

    with pytest.raises(Unavailable) as caught:
        _run(
            _Server(handle),
            lambda adapter: adapter.upsert_marked(_issue_target(), "status", "the body"),
        )

    assert str(caught.value) == "comment"


@pytest.mark.parametrize(
    ("status", "error"),
    [(403, Unauthorized), (401, Unauthorized), (404, NotFound)],
)
def test_upsert_marked_maps_a_refused_post_to_a_typed_error(
    status: int, error: type[Exception]
) -> None:
    def handle(request: httpx.Request) -> httpx.Response:
        if request.method == "GET":
            return httpx.Response(200, json=[])
        return httpx.Response(status)

    with pytest.raises(error) as caught:
        _run(
            _Server(handle),
            lambda adapter: adapter.upsert_marked(_issue_target(), "status", "the body"),
        )

    assert str(caught.value) == "comment"


def test_upsert_marked_raises_when_a_written_marker_has_no_comment_id(monkeypatch) -> None:
    async def fake(*args: object, **kwargs: object) -> MarkerWrite:
        return MarkerWrite("written")

    monkeypatch.setattr(comments_module, "upsert_marker", fake)

    with pytest.raises(Unavailable) as caught:
        _run(
            _Server(_never),
            lambda adapter: adapter.upsert_marked(_issue_target(), "status", "the body"),
        )

    assert str(caught.value) == "comment"


def test_upsert_marked_raises_on_an_unavailable_marker_even_with_an_id(monkeypatch) -> None:
    async def fake(*args: object, **kwargs: object) -> MarkerWrite:
        return MarkerWrite("unavailable", comment_id=5, status=500)

    monkeypatch.setattr(comments_module, "upsert_marker", fake)

    with pytest.raises(Unavailable) as caught:
        _run(
            _Server(_never),
            lambda adapter: adapter.upsert_marked(_issue_target(), "status", "the body"),
        )

    assert str(caught.value) == "comment"


def test_upsert_marked_replies_in_the_review_thread() -> None:
    def handle(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if request.method == "GET" and path == REVIEW_LIST:
            return httpx.Response(200, json=[])
        if request.method == "GET" and path == ISSUE_LIST:
            return httpx.Response(200, json=[])
        if request.method == "GET" and path == f"/repos/{REPO}/pulls/comments/555":
            return httpx.Response(200, json={"id": 555})
        assert request.method == "POST"
        assert path == f"/repos/{REPO}/pulls/{NUMBER}/comments/555/replies"
        return httpx.Response(201, json={"id": 900})

    server = _Server(handle)
    result = _run(
        server, lambda adapter: adapter.upsert_marked(_thread_target(), "status", "the body")
    )

    assert result.written is True
    assert result.comment.id == "900"
    assert result.comment.body == _embedded("status", "the body")
    assert [request.method for request in server.requests] == ["GET", "GET", "GET", "POST"]


def test_upsert_marked_replies_to_the_thread_root_when_the_target_is_a_reply() -> None:
    def handle(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if request.method == "GET" and path in {REVIEW_LIST, ISSUE_LIST}:
            return httpx.Response(200, json=[])
        if request.method == "GET" and path == f"/repos/{REPO}/pulls/comments/555":
            return httpx.Response(200, json={"id": 555, "in_reply_to_id": 42})
        assert path == f"/repos/{REPO}/pulls/{NUMBER}/comments/42/replies"
        return httpx.Response(201, json={"id": 901})

    result = _run(
        _Server(handle), lambda adapter: adapter.upsert_marked(_thread_target(), "status", "b")
    )

    assert result.written is True
    assert result.comment.id == "901"


def test_upsert_marked_falls_back_to_a_conversation_comment_when_the_reply_is_refused() -> None:
    def handle(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if request.method == "GET" and path in {REVIEW_LIST, ISSUE_LIST}:
            return httpx.Response(200, json=[])
        if request.method == "GET" and path == f"/repos/{REPO}/pulls/comments/555":
            return httpx.Response(200, json={"id": 555})
        if path == f"/repos/{REPO}/pulls/{NUMBER}/comments/555/replies":
            return httpx.Response(422)
        assert request.method == "POST"
        assert path == ISSUE_LIST
        return httpx.Response(201, json={"id": 902})

    result = _run(
        _Server(handle), lambda adapter: adapter.upsert_marked(_thread_target(), "status", "b")
    )

    assert result.written is True
    assert result.comment.id == "902"


def test_upsert_facts_posts_the_embedded_marker_body() -> None:
    posted: list[httpx.Request] = []

    def handle(request: httpx.Request) -> httpx.Response:
        if request.method == "GET":
            return httpx.Response(200, json=[])
        assert request.method == "POST"
        posted.append(request)
        return httpx.Response(201, json={"id": 610})

    result = _run(
        _Server(handle),
        lambda adapter: adapter.upsert_facts(
            _issue_target(), prefix="curie-facts:", marker="curie-facts:abc", body="payload"
        ),
    )

    assert result.written is True
    assert result.comment.id == "610"
    assert result.comment.body == "payload\n\n<!-- curie-facts:abc -->\n"
    assert json.loads(posted[0].content) == {"body": "payload\n\n<!-- curie-facts:abc -->\n"}


def test_upsert_facts_finds_an_existing_comment_by_the_raw_prefix() -> None:
    patched: list[httpx.Request] = []

    def handle(request: httpx.Request) -> httpx.Response:
        if request.method == "GET":
            return httpx.Response(200, json=[_comment(611, "old curie-facts:x")])
        assert request.method == "PATCH"
        patched.append(request)
        return httpx.Response(200, json={})

    result = _run(
        _Server(handle),
        lambda adapter: adapter.upsert_facts(
            _issue_target(), prefix="curie-facts:", marker="curie-facts:abc", body="payload"
        ),
    )

    assert result.written is True
    assert result.comment.id == "611"
    assert len(patched) == 1


def test_upsert_facts_leaves_an_identical_embedded_body_unchanged() -> None:
    existing = "payload\n\n<!-- curie-facts:abc -->\n"

    def handle(request: httpx.Request) -> httpx.Response:
        assert request.method == "GET"
        return httpx.Response(200, json=[_comment(612, existing)])

    result = _run(
        _Server(handle),
        lambda adapter: adapter.upsert_facts(
            _issue_target(), prefix="curie-facts:", marker="curie-facts:abc", body="payload"
        ),
    )

    assert result.written is False
    assert result.comment.id == "612"
    assert result.comment.body == existing


def test_upsert_facts_raises_unavailable_when_the_write_fails() -> None:
    def handle(request: httpx.Request) -> httpx.Response:
        if request.method == "GET":
            return httpx.Response(200, json=[])
        return httpx.Response(502)

    with pytest.raises(Unavailable) as caught:
        _run(
            _Server(handle),
            lambda adapter: adapter.upsert_facts(
                _issue_target(), prefix="curie-facts:", marker="curie-facts:abc", body="payload"
            ),
        )

    assert str(caught.value) == "comment"


def test_upsert_facts_replies_in_the_review_thread() -> None:
    def handle(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if request.method == "GET" and path in {REVIEW_LIST, ISSUE_LIST}:
            return httpx.Response(200, json=[])
        if request.method == "GET" and path == f"/repos/{REPO}/pulls/comments/555":
            return httpx.Response(200, json={"id": 555})
        assert path == f"/repos/{REPO}/pulls/{NUMBER}/comments/555/replies"
        return httpx.Response(201, json={"id": 903})

    result = _run(
        _Server(handle),
        lambda adapter: adapter.upsert_facts(
            _thread_target(), prefix="curie-facts:", marker="curie-facts:abc", body="payload"
        ),
    )

    assert result.written is True
    assert result.comment.id == "903"
