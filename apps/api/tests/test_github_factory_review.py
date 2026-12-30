"""Review feedback on a factory-owned pull request asks for one more revision (#2798).

A WorkItem owns its pull request through ``work_items.publication_lineage_id``.
Review feedback on that pull request must reach the factory, not the
Slack-bound review arm, and must pass the same authority checks.

Payload shapes follow GitHub's webhook catalog:
https://docs.github.com/en/webhooks/webhook-events-and-payloads#issue_comment
https://docs.github.com/en/webhooks/webhook-events-and-payloads#pull_request_review_comment
https://docs.github.com/en/webhooks/webhook-events-and-payloads#pull_request_review
Provider reads made by the truth verifier:
https://docs.github.com/en/rest/pulls/pulls#get-a-pull-request
https://docs.github.com/en/rest/issues/comments#get-an-issue-comment
https://docs.github.com/en/rest/pulls/comments#get-a-review-comment-for-a-pull-request
https://docs.github.com/en/rest/pulls/reviews#get-a-review-for-a-pull-request
https://docs.github.com/en/rest/collaborators/collaborators#get-repository-permissions-for-a-user
Review feedback is admitted per submitted review (#5794), which also reads the
review's comments; inline comments name their review as pull_request_review_id:
https://docs.github.com/en/rest/pulls/reviews#list-comments-for-a-pull-request-review
The reply side is covered in test_factory_terminus.py:
https://docs.github.com/en/rest/pulls/comments#create-a-reply-for-a-review-comment
https://docs.github.com/en/rest/issues/comments#create-an-issue-comment

Machine fixtures drive the events. They are not human-authored GitHub proof.
"""

from __future__ import annotations

import asyncio
import copy
import itertools
import json
import sys
import threading
import uuid
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

import httpx
import jwt
import pytest
import redis.asyncio as redis
from curie_api import github_app
from curie_api.config import get_settings
from curie_api.forges.github.identity import issue_lock_keys_for
from curie_api.github_factory_review import _objective, admit_parsed_feedback
from curie_api.github_review_events import parse_feedback
from curie_api.main import create_app
from curie_api.workitem_reconciler import WorkItemReconciler
from curie_internal.factory_draft import UNAPPROVED_DRAFT_LINE
from curie_test_support.valkey import VALKEY_HOST, VALKEY_PORT, VALKEY_PW
from fastapi.testclient import TestClient
from sqlalchemy import text
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

sys.path.insert(0, str(Path(__file__).resolve().parent))

from forge_fakes.github import (  # noqa: E402
    APP_SLUG,
    INSTALLATION_ID,
    LABEL,
    MENTION,
    REPO,
    REPO_ID,
    SENDER,
    SENDER_ID,
    GitHubAPI,
    _issue_event,
    _post,
    _sender,
    factory_env,
    fake_installation_tokens,
)
from test_github_factory_ingress import _code, _mark_running, _PermissionGate, _rows  # noqa: E402

HEAD = "4b825dc642cb6eb9a060e54bf8d69288fbee4904"
BASE_REF = "main"
_ISSUES = itertools.count(9400)
_PULLS = itertools.count(310)
_FEEDBACK = itertools.count(88001)
EVENTS = ("issue_comment", "pull_request_review_comment", "pull_request_review")
FRAGMENTS = {
    "issue_comment": "issuecomment-{id}",
    "pull_request_review_comment": "discussion_r{id}",
    "pull_request_review": "pullrequestreview-{id}",
}


def _branch(pr: int) -> str:
    return f"curie/publication-acme-{pr}"


def _pr_url(pr: int) -> str:
    return f"https://github.com/{REPO}/pull/{pr}"


class ReviewGitHubAPI(GitHubAPI):
    """Adds the pull request and feedback reads the review verifier makes, and
    the review's comment listing review admission makes (REST shapes, upper
    case review states)."""

    def __init__(self) -> None:
        super().__init__()
        self.pulls: dict[int, dict[str, Any]] = {}
        self.feedback: dict[str, dict[str, Any]] = {}
        self.review_comments: dict[str, list[dict[str, Any]]] = {}

    def open_pull(self, pr: int) -> None:
        repo = {"id": REPO_ID, "full_name": REPO}
        self.pulls[pr] = {
            "number": pr,
            "state": "open",
            "merged": False,
            "node_id": f"PR_acme_{pr}",
            "html_url": _pr_url(pr),
            "head": {"sha": HEAD, "ref": _branch(pr), "repo": dict(repo)},
            "base": {"ref": BASE_REF, "repo": dict(repo)},
        }

    def handle(self, request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path in self.review_comments:
            page = int(request.url.params.get("page", "1"))
            size = int(request.url.params.get("per_page", "30"))
            listed = self.review_comments[path][(page - 1) * size : page * size]
            return httpx.Response(200, json=listed)
        if path in self.feedback:
            return httpx.Response(200, json=self.feedback[path])
        prefix = f"/repos/{REPO}/pulls/"
        if path.startswith(prefix) and path[len(prefix) :].isdigit():
            pr = int(path[len(prefix) :])
            if pr in self.pulls:
                return httpx.Response(200, json=self.pulls[pr])
            return httpx.Response(404, json={"message": "missing fixture"})
        return super().handle(request)


def _feedback_event(
    api: ReviewGitHubAPI,
    event: str,
    pr: int,
    body: str,
    *,
    feedback_id: int | None = None,
    user: dict[str, Any] | None = None,
    app: dict[str, Any] | None = None,
    installation_id: int = INSTALLATION_ID,
    state: str = "open",
    review_id: int | None = None,
    review_state: str = "COMMENTED",
) -> tuple[dict[str, Any], int]:
    """Build one signed-payload shape and register the provider's current copy.

    An inline comment belongs to the submitted review ``review_id`` (a new one
    in ``review_state`` by default), which the App reads with its comments.
    """

    fid = feedback_id if feedback_id is not None else next(_FEEDBACK)
    author = user if user is not None else _sender()
    feedback: dict[str, Any] = {
        "id": fid,
        "body": body,
        "user": dict(author),
        "created_at": "2026-09-20T10:00:00Z",
        "updated_at": "2026-09-20T10:00:00Z",
        "performed_via_github_app": app,
        "author_association": "MEMBER",
        "html_url": f"{_pr_url(pr)}#{FRAGMENTS[event].format(id=fid)}",
    }
    pull = copy.deepcopy(api.pulls.get(pr)) if pr in api.pulls else None
    if pull is None:
        api.open_pull(pr)
        pull = copy.deepcopy(api.pulls[pr])
    pull["state"] = state
    payload: dict[str, Any] = {
        "action": "created",
        "installation": {"id": installation_id},
        "repository": {"id": REPO_ID, "full_name": REPO},
        "sender": dict(author),
    }
    api_base = get_settings().github_api_url.rstrip("/")
    current = copy.deepcopy(feedback)
    if event == "issue_comment":
        payload["issue"] = {
            "number": pr,
            "state": state,
            "pull_request": {
                "html_url": _pr_url(pr),
                "url": f"{api_base}/repos/{REPO}/pulls/{pr}",
            },
        }
        payload["comment"] = feedback
        current["issue_url"] = f"{api_base}/repos/{REPO}/issues/{pr}"
        api.feedback[f"/repos/{REPO}/issues/comments/{fid}"] = current
    elif event == "pull_request_review_comment":
        review = review_id if review_id is not None else fid + 500000
        feedback.update(
            {
                "commit_id": HEAD,
                "path": "src/acme/helper.py",
                "line": 12,
                "pull_request_review_id": review,
            }
        )
        current = copy.deepcopy(feedback)
        current["pull_request_url"] = f"{api_base}/repos/{REPO}/pulls/{pr}"
        payload.update({"pull_request": pull, "comment": feedback})
        api.feedback[f"/repos/{REPO}/pulls/comments/{fid}"] = current
        review_path = f"/repos/{REPO}/pulls/{pr}/reviews/{review}"
        api.feedback.setdefault(
            review_path,
            {
                "id": review,
                "body": "",
                "user": dict(author),
                "state": review_state,
                "commit_id": HEAD,
                "submitted_at": "2026-09-20T10:00:00Z",
                "author_association": "MEMBER",
                "html_url": f"{_pr_url(pr)}#pullrequestreview-{review}",
                "pull_request_url": f"{api_base}/repos/{REPO}/pulls/{pr}",
            },
        )
        api.review_comments.setdefault(f"{review_path}/comments", []).append(copy.deepcopy(current))
    else:
        feedback.update(
            {
                "commit_id": HEAD,
                "state": "changes_requested",
                "submitted_at": "2026-09-20T10:00:00Z",
            }
        )
        # The REST read names the state in upper case; the webhook in lower.
        current = copy.deepcopy(feedback)
        current["state"] = "CHANGES_REQUESTED"
        current["pull_request_url"] = f"{api_base}/repos/{REPO}/pulls/{pr}"
        payload.update({"action": "submitted", "pull_request": pull, "review": feedback})
        review_path = f"/repos/{REPO}/pulls/{pr}/reviews/{fid}"
        api.feedback[review_path] = current
        api.review_comments.setdefault(f"{review_path}/comments", [])
    return payload, fid


def _boot(
    monkeypatch: pytest.MonkeyPatch, api: ReviewGitHubAPI, env: dict[str, str], key_dir: Path
) -> Any:
    for key, value in {**factory_env(key_dir), **env}.items():
        monkeypatch.setenv(key, value)
    get_settings.cache_clear()
    fake_installation_tokens(monkeypatch)
    return api


@pytest.fixture
def review_api() -> ReviewGitHubAPI:
    return ReviewGitHubAPI()


def _client_with_agent(api: ReviewGitHubAPI) -> Any:
    client_cm = TestClient(create_app())
    client = client_cm.__enter__()
    external = httpx.AsyncClient(transport=httpx.MockTransport(api.handle))
    client.app.state.http_client = external
    created = client.post(
        "/agents",
        headers={"X-API-Key": get_settings().api_key},
        json={
            "name": f"acme-factory-{uuid.uuid4().hex[:8]}",
            "repo_full_name": REPO,
            "channel": {"kind": "github", "address": REPO},
        },
    )
    assert created.status_code == 201, created.text
    return client_cm, client, external


@pytest.fixture
def factory(
    monkeypatch: pytest.MonkeyPatch,
    clean_db: None,
    review_api: ReviewGitHubAPI,
    tmp_path: Path,
) -> Any:
    _boot(monkeypatch, review_api, {}, tmp_path)
    client_cm, client, external = _client_with_agent(review_api)
    try:
        yield client, review_api
    finally:
        client.portal.call(external.aclose)
        client_cm.__exit__(None, None, None)
        get_settings.cache_clear()


def _execute(statement: str, params: dict[str, Any]) -> None:
    async def go() -> None:
        engine = create_async_engine(get_settings().database_url)
        try:
            async with engine.begin() as connection:
                await connection.execute(text(statement), params)
        finally:
            await engine.dispose()

    asyncio.run(go())


def _admit_issue(client: TestClient, api: ReviewGitHubAPI) -> tuple[int, dict[str, Any]]:
    number = next(_ISSUES)
    api.issue_number = number
    response = _post(client, "issues", _issue_event("labeled", number, label={"name": LABEL}))
    assert response.status_code == 200, response.text
    assert response.json()["status"] == "factory_admitted"
    rows = _requests(number)
    assert len(rows) == 1
    return number, rows[0]


def _own_pull_request(
    work_item_id: uuid.UUID, pr: int, *, lineage_status: str = "open"
) -> uuid.UUID:
    """Seed the lineage a factory publication leaves behind, with GitHub identity."""

    async def go() -> uuid.UUID:
        engine = create_async_engine(get_settings().database_url)
        try:
            async with engine.begin() as conn:
                item = (
                    (
                        await conn.execute(
                            text(
                                "SELECT agent_id, conversation_id, version "
                                "FROM curie.work_items WHERE id = :id"
                            ),
                            {"id": work_item_id},
                        )
                    )
                    .mappings()
                    .one()
                )
                version_id, deployment_id, lineage_id = uuid.uuid4(), uuid.uuid4(), uuid.uuid4()
                await conn.execute(
                    text(
                        "INSERT INTO curie.agent_versions "
                        "(id, agent_id, version_label, created_by) "
                        "VALUES (:id, :agent, 'v1', 'fixture')"
                    ),
                    {"id": version_id, "agent": item["agent_id"]},
                )
                await conn.execute(
                    text(
                        "INSERT INTO curie.deployments "
                        "(id, agent_id, version_id, environment, status) VALUES "
                        "(:id, :agent, :version, CAST('dev' AS curie.environment), 'active')"
                    ),
                    {"id": deployment_id, "agent": item["agent_id"], "version": version_id},
                )
                await conn.execute(
                    text(
                        "INSERT INTO curie.thread_publication_lineages "
                        "(id, agent_id, deployment_id, conversation_id, repo_full_name, "
                        "base_sha, branch, pr_number, pr_url, head_sha, status, version, "
                        "latest_revision, code_host_kind, code_host_host, "
                        "repository_project_id, code_host_installation_id, "
                        "code_host_pr_id, base_ref) VALUES "
                        "(:id, :agent, :deployment, :conversation, :repo, :base, :branch, "
                        ":pr, :url, :head, :status, 1, 1, 'github', 'github.com', :repo_id, "
                        ":installation, :node, :base_ref)"
                    ),
                    {
                        "id": lineage_id,
                        "agent": item["agent_id"],
                        "deployment": deployment_id,
                        "conversation": item["conversation_id"],
                        "repo": REPO,
                        "base": "0123456789abcdef0123456789abcdef01234567",
                        "branch": _branch(pr),
                        "pr": pr,
                        "url": _pr_url(pr),
                        "head": HEAD,
                        "status": lineage_status,
                        "repo_id": str(REPO_ID),
                        "installation": INSTALLATION_ID,
                        "node": f"PR_acme_{pr}",
                        "base_ref": BASE_REF,
                    },
                )
                await conn.execute(
                    text(
                        "UPDATE curie.work_items SET publication_lineage_id = :lineage, "
                        "version = version + 1 WHERE id = :id"
                    ),
                    {"lineage": lineage_id, "id": work_item_id},
                )
                return lineage_id
        finally:
            await engine.dispose()

    return asyncio.run(go())


def _complete(client: TestClient, request_id: uuid.UUID) -> None:
    _mark_running(client, request_id)
    _execute(
        "UPDATE curie.execution_requests SET status = 'completed', "
        "terminal_at = clock_timestamp(), terminal_cause = 'completed', "
        "version = version + 1 WHERE id = :id AND status = 'running'",
        {"id": request_id},
    )


def _requests(number: int) -> list[dict[str, Any]]:
    return _rows(
        "SELECT r.id, r.sequence, r.status, r.terminal_cause, "
        "r.objective, r.requester, r.reply_kind, "
        "r.reply_address, r.reply_conversation_id, r.reply_target_kind, "
        "r.reply_target_pr_number, r.reply_target_comment_id, r.reply_target_url, "
        "w.id AS work_item_id, "
        "w.conversation_id AS work_item_conversation "
        "FROM curie.execution_requests r "
        "JOIN curie.work_items w ON w.id = r.work_item_id "
        "WHERE w.tracker_scope_id = :repo AND w.tracker_issue_id = :number "
        "ORDER BY r.sequence",
        {"repo": str(REPO_ID), "number": str(number)},
    )


def _all_requests() -> int:
    return len(_rows("SELECT id FROM curie.execution_requests"))


def _owned(client: TestClient, api: ReviewGitHubAPI) -> tuple[int, int, dict[str, Any]]:
    """An issue admitted, published as a PR and completed once."""

    number, first = _admit_issue(client, api)
    pr = next(_PULLS)
    api.open_pull(pr)
    _own_pull_request(first["work_item_id"], pr)
    _complete(client, first["id"])
    return number, pr, first


def _feedback_link(event: str, pr: int, fid: int) -> str:
    """The URL a revision stores for feedback ``fid``.

    Review feedback is admitted per submitted review (#5794): an inline comment
    of `_feedback_event` stores its review's URL, whichever piece came first.
    """

    if event == "pull_request_review_comment":
        return f"{_pr_url(pr)}#pullrequestreview-{fid + 500000}"
    return f"{_pr_url(pr)}#{FRAGMENTS[event].format(id=fid)}"


def _reply_target(event: str, pr: int, fid: int) -> dict[str, Any]:
    """Where the revision's status reply lands, as admission stores it (#3831).

    A submitted review, its inline comments included, is answered in the pull
    request conversation (#5794).
    """

    return {
        "reply_target_kind": "pull_request",
        "reply_target_pr_number": str(pr),
        "reply_target_comment_id": None,
        "reply_target_url": _feedback_link(event, pr, fid),
    }


def _stored_reply_target(row: dict[str, Any]) -> dict[str, Any]:
    return {key: value for key, value in row.items() if key.startswith("reply_target_")}


def _mention() -> str:
    return f"@{MENTION} please rename the helper before merge"


@pytest.mark.parametrize("event", EVENTS)
def test_authorized_mention_admits_the_next_request_on_the_same_work_item(
    factory: tuple[TestClient, ReviewGitHubAPI], event: str
) -> None:
    client, api = factory
    number, pr, first = _owned(client, api)
    payload, fid = _feedback_event(api, event, pr, _mention())

    response = _post(client, event, payload)

    assert response.status_code == 200, response.text
    assert response.json()["status"] == "factory_admitted", response.text
    rows = _requests(number)
    assert [row["sequence"] for row in rows] == [1, 2]
    revision = rows[1]
    assert revision["work_item_id"] == first["work_item_id"]
    assert revision["status"] == "waiting"
    objective = revision["objective"]
    assert objective.splitlines()[0] == _feedback_link(event, pr, fid)
    assert _mention() in objective
    assert revision["reply_kind"] == "github"
    assert revision["reply_address"] == REPO
    assert revision["reply_conversation_id"] == f"issue-{number}"
    assert revision["requester"] == f"github:{SENDER_ID}:{SENDER}"
    assert _stored_reply_target(revision) == _reply_target(event, pr, fid)
    assert _stored_reply_target(rows[0]) == {
        "reply_target_kind": "issue",
        "reply_target_pr_number": None,
        "reply_target_comment_id": None,
        "reply_target_url": None,
    }


def _review_publication(work_item_id: uuid.UUID, revision: int, status: str, body: str) -> None:
    stamp = datetime(2026, 1, 1) + timedelta(minutes=revision)
    _execute(
        "WITH approval AS ("
        "INSERT INTO curie.approvals "
        "(id, agent_id, conversation_id, author, summary, reply_kind, reply_channel, "
        "dedupe_key, status, purpose) "
        "SELECT :approval, agent_id, conversation_id, 'fixture', 'Publish changes', "
        "'github', repository_path, :dedupe, 'approved', 'publication' "
        "FROM curie.work_items WHERE id = :work_item RETURNING id) "
        "INSERT INTO curie.publications "
        "(id, approval_id, deployment_id, lineage_id, revision_number, repo_full_name, "
        "status, base_sha, changed_paths, title, body, reply_kind, reply_channel, "
        "created_at, terminal_at) "
        "SELECT :id, approval.id, lineage.deployment_id, lineage.id, :revision, "
        "lineage.repo_full_name, :status, lineage.base_sha, CAST('[]' AS jsonb), "
        "'Update parser', :body, 'github', lineage.repo_full_name, "
        ":created_at, :terminal_at "
        "FROM curie.thread_publication_lineages lineage "
        "JOIN curie.work_items item ON item.publication_lineage_id = lineage.id "
        "CROSS JOIN approval "
        "WHERE item.id = :work_item",
        {
            "id": uuid.uuid4(),
            "approval": uuid.uuid4(),
            "dedupe": f"review-body-{uuid.uuid4().hex}",
            "work_item": work_item_id,
            "revision": revision,
            "status": status,
            "body": body,
            "created_at": stamp,
            "terminal_at": None if status == "pending" else stamp,
        },
    )


@pytest.mark.parametrize(
    "publication_body",
    ["The parser accepts quoted fields.", "é" * 20000, "é" * 20001, None],
    ids=["latest-succeeded", "at-limit", "clipped", "no-succeeded"],
)
def test_review_objective_carries_latest_succeeded_pull_request_body(
    factory: tuple[TestClient, ReviewGitHubAPI], publication_body: str | None
) -> None:
    client, api = factory
    number, pr, first = _owned(client, api)
    api.pulls[pr]["body"] = "Provider description differs from the stored publication."
    if publication_body is not None:
        _review_publication(first["work_item_id"], 1, "succeeded", "Earlier description")
        _review_publication(first["work_item_id"], 2, "succeeded", publication_body)
    _review_publication(first["work_item_id"], 3, "failed", "Unpublished failed description")
    _review_publication(first["work_item_id"], 4, "pending", "Unpublished pending description")
    question = f"@{MENTION} why does the parser need this check?"
    payload, fid = _feedback_event(api, "pull_request_review_comment", pr, question)

    response = _post(client, "pull_request_review_comment", payload)

    assert response.status_code == 200, response.text
    assert response.json()["status"] == "factory_admitted", response.text
    revision = _requests(number)[1]
    prose, _separator, last_line = revision["objective"].rpartition("\n")
    assert (
        "Answer from the pull request body's Decisions section and the current diff first."
        in prose
    )
    assert "Start the revision pipeline only when the comment asks for a change." in prose
    provenance = json.loads(last_line)
    # The inline comment's review is submitted with no text of its own.
    assert provenance["body"] == ""
    assert provenance["sender"] == SENDER
    assert provenance["comments"] == [{"path": "src/acme/helper.py", "line": 12, "body": question}]
    assert revision["requester"] == f"github:{SENDER_ID}:{SENDER}"
    assert _stored_reply_target(revision) == _reply_target("pull_request_review_comment", pr, fid)
    if publication_body is None:
        assert "pull_request_body" not in provenance
        assert "pull_request_body_truncated" not in provenance
    else:
        assert provenance["pull_request_body"] == publication_body[:20000]
        if len(publication_body) > 20000:
            assert provenance["pull_request_body_truncated"] is True
        else:
            assert "pull_request_body_truncated" not in provenance


def test_review_objective_escapes_unicode_line_separators_in_the_json() -> None:
    """U+2028 and U+2029 are escaped, every other non-ASCII character stays (#5657)."""

    body = "why\u2028 this\u2029 approach? café"
    objective = _objective(
        {
            "event": "pull_request_review",
            "url": _pr_url(310),
            "sender": SENDER,
            "review_id": 88001,
            "state": "APPROVED",
            "comments": [{"path": "src/acme/helper.py", "line": 12, "body": body}],
        },
        _pr_url(310),
        {},
    )
    _prose, _separator, last_line = objective.rpartition("\n")

    assert "\\u2028" in last_line
    assert "\\u2029" in last_line
    assert "\u2028" not in last_line
    assert "\u2029" not in last_line
    assert "café" in last_line
    assert json.loads(last_line)["comments"][0]["body"] == body


def test_review_admission_retains_issue_lock_until_caller_commit(
    factory: tuple[TestClient, ReviewGitHubAPI],
) -> None:
    client, api = factory
    number, pr, _first = _owned(client, api)
    payload, _ = _feedback_event(api, "issue_comment", pr, _mention())
    feedback = parse_feedback(
        "issue_comment",
        payload,
        str(uuid.uuid4()),
        github_html_base=get_settings().github_html_base,
    )
    request_id = uuid.uuid5(uuid.NAMESPACE_URL, feedback.event_id)
    classid, objid = issue_lock_keys_for(REPO_ID, number)

    async def go() -> None:
        engine = create_async_engine(get_settings().database_url)
        sessions = async_sessionmaker(engine, expire_on_commit=False)
        try:
            async with (
                sessions() as session,
                engine.connect() as observer,
                httpx.AsyncClient(transport=httpx.MockTransport(api.handle)) as github,
            ):
                caller_pid = await session.scalar(text("SELECT pg_backend_pid()"))
                admitted = await admit_parsed_feedback(
                    session, feedback, settings=get_settings(), client=github, verified=None
                )
                assert admitted.status == "factory_admitted", admitted
                issue_lock_held = text(
                    "SELECT EXISTS (SELECT 1 FROM pg_locks WHERE locktype = 'advisory' "
                    "AND granted AND pid = :caller_pid AND objsubid = 2 "
                    "AND classid::bigint = :classid AND objid::bigint = :objid "
                    "AND database = (SELECT oid FROM pg_database "
                    "WHERE datname = current_database()))"
                )
                lock_params = {
                    "caller_pid": caller_pid,
                    "classid": classid & 0xFFFFFFFF,
                    "objid": objid & 0xFFFFFFFF,
                }
                assert await observer.scalar(issue_lock_held, lock_params)
                request_visible = text(
                    "SELECT EXISTS (SELECT 1 FROM curie.execution_requests WHERE id = :request_id)"
                )
                assert not await observer.scalar(request_visible, {"request_id": request_id})
                await session.commit()
                assert await observer.scalar(request_visible, {"request_id": request_id})
                assert not await observer.scalar(issue_lock_held, lock_params)
        finally:
            await engine.dispose()

    asyncio.run(go())


def test_unlabel_during_review_admission_waits_and_then_cancels(
    factory: tuple[TestClient, ReviewGitHubAPI],
) -> None:
    client, api = factory
    number, pr, _first = _owned(client, api)
    payload, _ = _feedback_event(api, "issue_comment", pr, _mention())
    review_delivery = uuid.uuid4()
    entered = threading.Event()
    release = asyncio.Event()
    classid, objid = issue_lock_keys_for(REPO_ID, number)

    async def observe_cancellation_blocked() -> None:
        engine = create_async_engine(get_settings().database_url)
        try:
            async with engine.connect() as observer, asyncio.timeout(5):
                while not await observer.scalar(
                    text(
                        "SELECT EXISTS (SELECT 1 FROM pg_locks waiting "
                        "JOIN pg_locks holder ON holder.locktype = waiting.locktype "
                        "AND holder.database = waiting.database "
                        "AND holder.classid = waiting.classid "
                        "AND holder.objid = waiting.objid "
                        "AND holder.objsubid = waiting.objsubid "
                        "WHERE waiting.locktype = 'advisory' AND NOT waiting.granted "
                        "AND holder.granted AND waiting.objsubid = 2 "
                        "AND waiting.database = (SELECT oid FROM pg_database "
                        "WHERE datname = current_database()) "
                        "AND waiting.classid::bigint = :classid "
                        "AND waiting.objid::bigint = :objid "
                        "AND holder.pid = ANY(pg_blocking_pids(waiting.pid)))"
                    ),
                    {"classid": classid & 0xFFFFFFFF, "objid": objid & 0xFFFFFFFF},
                ):
                    await asyncio.sleep(0.01)
        finally:
            await engine.dispose()

    previous = client.app.state.http_client
    github = httpx.AsyncClient(transport=_PermissionGate(api, entered, release))
    client.app.state.http_client = github
    try:
        with ThreadPoolExecutor(max_workers=2) as deliveries:
            try:
                admission = deliveries.submit(
                    _post, client, "issue_comment", payload, delivery=str(review_delivery)
                )
                assert entered.wait(5)
                api.labels = []
                cancellation = deliveries.submit(
                    _post,
                    client,
                    "issues",
                    _issue_event("unlabeled", number, label={"name": LABEL}),
                )
                asyncio.run(observe_cancellation_blocked())
                assert not cancellation.done()
                client.portal.call(release.set)
                admitted = admission.result(timeout=10)
                cancelled = cancellation.result(timeout=10)
            finally:
                client.portal.call(release.set)
    finally:
        client.app.state.http_client = previous
        client.portal.call(github.aclose)

    assert admitted.status_code == 200, admitted.text
    assert admitted.json()["status"] == "factory_admitted", admitted.text
    assert cancelled.status_code == 200, cancelled.text
    assert cancelled.json()["status"] == "factory_cancelled", cancelled.text
    assert _rows(
        "SELECT status FROM curie.github_review_deliveries WHERE delivery_id = :delivery",
        {"delivery": review_delivery},
    ) == [{"status": "accepted"}]
    rows = _requests(number)
    assert [row["sequence"] for row in rows] == [1, 2]
    assert rows[0]["status"] == "completed"
    assert rows[1]["status"] == "cancelled"
    assert rows[1]["terminal_cause"] == "issue_cancelled"


def test_redelivery_of_the_same_comment_is_a_duplicate(
    factory: tuple[TestClient, ReviewGitHubAPI],
) -> None:
    client, api = factory
    number, pr, _first = _owned(client, api)
    payload, _fid = _feedback_event(api, "pull_request_review_comment", pr, _mention())
    delivery = str(uuid.uuid4())

    first = _post(client, "pull_request_review_comment", payload, delivery=delivery)
    same = _post(client, "pull_request_review_comment", payload, delivery=delivery)
    fresh = _post(client, "pull_request_review_comment", payload, delivery=str(uuid.uuid4()))

    assert first.json()["status"] == "factory_admitted", first.text
    assert same.json()["status"] == "factory_duplicate", same.text
    assert fresh.json()["status"] == "factory_duplicate", fresh.text
    assert len(_requests(number)) == 2


def _refused(
    client: TestClient, number: int, event: str, payload: dict[str, Any], code: str
) -> None:
    before = _all_requests()
    response = _post(client, event, payload)
    assert response.status_code == 200, response.text
    assert response.json()["status"] == "factory_ignored", response.text
    assert _code(response) == code
    assert _all_requests() == before
    assert len(_requests(number)) == 1


@pytest.mark.parametrize("handle", (APP_SLUG, f"{APP_SLUG}[bot]"))
def test_app_slug_mention_on_a_factory_pr_is_admitted_once(
    factory: tuple[TestClient, ReviewGitHubAPI], handle: str
) -> None:
    client, api = factory
    number, pr, _first = _owned(client, api)
    payload, _fid = _feedback_event(api, "issue_comment", pr, f"@{handle} please look")
    delivery = str(uuid.uuid4())

    first = _post(client, "issue_comment", payload, delivery=delivery)
    same = _post(client, "issue_comment", payload, delivery=delivery)
    fresh = _post(client, "issue_comment", payload, delivery=str(uuid.uuid4()))

    assert first.json()["status"] == "factory_admitted", first.text
    assert same.json()["status"] == "factory_duplicate", same.text
    assert fresh.json()["status"] == "factory_duplicate", fresh.text
    assert len(_requests(number)) == 2


def test_ordinary_comment_without_the_mention_admits_one_revision(
    factory: tuple[TestClient, ReviewGitHubAPI],
) -> None:
    """A plain comment on a factory pull request asks for a revision (#5794)."""

    client, api = factory
    number, pr, first = _owned(client, api)
    payload, fid = _feedback_event(api, "issue_comment", pr, "please rename the helper")

    response = _post(client, "issue_comment", payload)
    replay = _post(client, "issue_comment", payload)

    assert response.json()["status"] == "factory_admitted", response.text
    assert replay.json()["status"] == "factory_duplicate", replay.text
    rows = _requests(number)
    assert [row["sequence"] for row in rows] == [1, 2]
    assert rows[1]["work_item_id"] == first["work_item_id"]
    assert rows[1]["objective"].splitlines()[0] == _feedback_link("issue_comment", pr, fid)
    assert _stored_reply_target(rows[1]) == _reply_target("issue_comment", pr, fid)
    assert _rows(
        "SELECT plain_feedback_revisions FROM curie.thread_publication_lineages "
        "WHERE pr_number = :pr",
        {"pr": pr},
    ) == [{"plain_feedback_revisions": 1}]


def test_bot_sender_is_refused(factory: tuple[TestClient, ReviewGitHubAPI]) -> None:
    client, api = factory
    number, pr, _first = _owned(client, api)
    bot = {"id": 4242, "login": "acme-helper", "type": "Bot"}
    payload, _ = _feedback_event(api, "issue_comment", pr, _mention(), user=bot)
    _refused(client, number, "issue_comment", payload, "non_human_sender")


def test_app_performed_comment_is_refused(factory: tuple[TestClient, ReviewGitHubAPI]) -> None:
    client, api = factory
    number, pr, _first = _owned(client, api)
    payload, _ = _feedback_event(api, "pull_request_review_comment", pr, _mention(), app={"id": 51})
    _refused(client, number, "pull_request_review_comment", payload, "app_authored")


def test_other_installation_is_refused(factory: tuple[TestClient, ReviewGitHubAPI]) -> None:
    client, api = factory
    number, pr, _first = _owned(client, api)
    payload, _ = _feedback_event(
        api, "issue_comment", pr, _mention(), installation_id=INSTALLATION_ID + 7
    )
    _refused(client, number, "issue_comment", payload, "installation_mismatch")


@pytest.mark.parametrize("permission", ["read", "none"])
def test_sender_without_write_permission_is_refused(
    factory: tuple[TestClient, ReviewGitHubAPI], permission: str
) -> None:
    client, api = factory
    number, pr, _first = _owned(client, api)
    api.permission = permission
    payload, _ = _feedback_event(api, "pull_request_review", pr, _mention())
    _refused(client, number, "pull_request_review", payload, "sender_permission_refused")


def test_closed_lineage_is_refused(factory: tuple[TestClient, ReviewGitHubAPI]) -> None:
    client, api = factory
    number, first = _admit_issue(client, api)
    pr = next(_PULLS)
    api.open_pull(pr)
    _own_pull_request(first["work_item_id"], pr, lineage_status="closed")
    _complete(client, first["id"])
    payload, _ = _feedback_event(api, "issue_comment", pr, _mention())
    _refused(client, number, "issue_comment", payload, "lineage_closed")


def test_cancelled_work_item_is_refused(factory: tuple[TestClient, ReviewGitHubAPI]) -> None:
    client, api = factory
    number, pr, first = _owned(client, api)
    _execute(
        "UPDATE curie.work_items SET cancelled_at = clock_timestamp(), "
        "version = version + 1 WHERE id = :id",
        {"id": first["work_item_id"]},
    )
    payload, _ = _feedback_event(api, "issue_comment", pr, _mention())
    _refused(client, number, "issue_comment", payload, "work_item_cancelled")


@pytest.mark.parametrize("event", ["issue_comment", "pull_request_review_comment"])
def test_closed_pull_request_is_refused(
    factory: tuple[TestClient, ReviewGitHubAPI], event: str
) -> None:
    client, api = factory
    number, pr, _first = _owned(client, api)
    payload, _ = _feedback_event(api, event, pr, _mention(), state="closed")
    _refused(client, number, event, payload, "terminal_pull_request")


def test_open_pull_request_without_an_owning_work_item_is_unbound(
    factory: tuple[TestClient, ReviewGitHubAPI],
) -> None:
    client, api = factory
    number, _pr, _first = _owned(client, api)
    stranger = next(_PULLS)
    api.open_pull(stranger)
    payload, _ = _feedback_event(api, "issue_comment", stranger, _mention())
    _refused(client, number, "issue_comment", payload, "lineage_unbound")


def _reconcile_queued_revisions(monkeypatch: pytest.MonkeyPatch) -> None:
    async def go() -> None:
        engine = create_async_engine(get_settings().database_url)
        maker = async_sessionmaker(engine, expire_on_commit=False)
        valkey = redis.Redis(host=VALKEY_HOST, port=VALKEY_PORT, password=VALKEY_PW or None)
        reconciler = WorkItemReconciler(maker, valkey, get_settings())

        async def skip_github_io() -> None:
            # GitHub reads and status delivery are covered by separate fixtures.
            return None

        monkeypatch.setattr(reconciler, "_reconcile_missed_labels", skip_github_io)
        monkeypatch.setattr(reconciler, "_sync_status_comments", skip_github_io)
        try:
            await reconciler.run_once()
        finally:
            await valkey.aclose()
            await engine.dispose()

    asyncio.run(go())


@pytest.mark.parametrize("event", EVENTS)
def test_review_mention_during_live_run_waits_then_becomes_next_request(
    factory: tuple[TestClient, ReviewGitHubAPI], monkeypatch: pytest.MonkeyPatch, event: str
) -> None:
    client, api = factory
    number, first = _admit_issue(client, api)
    pr = next(_PULLS)
    api.open_pull(pr)
    _own_pull_request(first["work_item_id"], pr)
    _mark_running(client, first["id"])
    payload, fid = _feedback_event(api, event, pr, _mention())
    delivery = str(uuid.uuid4())

    admitted = _post(client, event, payload, delivery=delivery)
    same_delivery = _post(client, event, payload, delivery=delivery)
    fresh_delivery = _post(client, event, payload, delivery=str(uuid.uuid4()))

    assert admitted.status_code == 200, admitted.text
    assert admitted.json()["status"] == "factory_queued", admitted.text
    assert same_delivery.json()["status"] == "factory_duplicate", same_delivery.text
    assert fresh_delivery.json()["status"] == "factory_duplicate", fresh_delivery.text
    rows = _requests(number)
    assert [row["sequence"] for row in rows] == [1, 2]
    assert rows[0]["status"] == "running"
    revision = rows[1]
    assert revision["status"] == "queued"
    assert revision["work_item_id"] == first["work_item_id"]
    assert revision["objective"].splitlines()[0] == _feedback_link(event, pr, fid)
    assert _stored_reply_target(revision) == _reply_target(event, pr, fid)
    assert (
        len(
            _rows(
                "SELECT execution_request_id FROM curie.factory_terminal_notices "
                "WHERE execution_request_id = :id",
                {"id": revision["id"]},
            )
        )
        == 1
    )

    _reconcile_queued_revisions(monkeypatch)
    assert _requests(number)[1]["status"] == "queued"

    _execute(
        "UPDATE curie.execution_requests SET status = 'completed', "
        "terminal_at = clock_timestamp(), terminal_cause = 'completed', "
        "version = version + 1 WHERE id = :id AND status = 'running'",
        {"id": first["id"]},
    )
    _reconcile_queued_revisions(monkeypatch)
    rows = _requests(number)
    assert [row["sequence"] for row in rows] == [1, 2]
    assert [row["status"] for row in rows] == ["completed", "waiting"]
    assert rows[1]["id"] == revision["id"]


def test_distinct_review_mentions_wait_in_order_until_each_live_run_ends(
    factory: tuple[TestClient, ReviewGitHubAPI], monkeypatch: pytest.MonkeyPatch
) -> None:
    client, api = factory
    number, first = _admit_issue(client, api)
    pr = next(_PULLS)
    api.open_pull(pr)
    _own_pull_request(first["work_item_id"], pr)
    _mark_running(client, first["id"])
    first_payload, first_fid = _feedback_event(
        api, "issue_comment", pr, f"@{MENTION} please change the first helper"
    )
    second_payload, second_fid = _feedback_event(
        api, "issue_comment", pr, f"@{MENTION} please change the second helper"
    )

    first_reply = _post(client, "issue_comment", first_payload)
    second_reply = _post(client, "issue_comment", second_payload)

    assert first_reply.json()["status"] == "factory_queued", first_reply.text
    assert second_reply.json()["status"] == "factory_queued", second_reply.text
    rows = _requests(number)
    assert [row["sequence"] for row in rows] == [1, 2, 3]
    assert [row["status"] for row in rows] == ["running", "queued", "queued"]
    assert [row["work_item_id"] for row in rows] == [first["work_item_id"]] * 3
    assert rows[1]["objective"].splitlines()[0].endswith(f"#issuecomment-{first_fid}")
    assert rows[2]["objective"].splitlines()[0].endswith(f"#issuecomment-{second_fid}")
    first_revision_id, second_revision_id = rows[1]["id"], rows[2]["id"]

    _execute(
        "UPDATE curie.execution_requests SET status = 'completed', "
        "terminal_at = clock_timestamp(), terminal_cause = 'completed', "
        "version = version + 1 WHERE id = :id AND status = 'running'",
        {"id": first["id"]},
    )
    _reconcile_queued_revisions(monkeypatch)
    rows = _requests(number)
    assert [row["status"] for row in rows] == ["completed", "waiting", "queued"]
    assert [row["id"] for row in rows[1:]] == [first_revision_id, second_revision_id]

    _mark_running(client, first_revision_id)
    _reconcile_queued_revisions(monkeypatch)
    assert [row["status"] for row in _requests(number)] == ["completed", "running", "queued"]
    _execute(
        "UPDATE curie.execution_requests SET status = 'completed', "
        "terminal_at = clock_timestamp(), terminal_cause = 'completed', "
        "version = version + 1 WHERE id = :id AND status = 'running'",
        {"id": first_revision_id},
    )
    _reconcile_queued_revisions(monkeypatch)
    rows = _requests(number)
    assert [row["status"] for row in rows] == ["completed", "completed", "waiting"]
    assert rows[2]["id"] == second_revision_id


def test_review_admission_survives_work_item_version_change_during_verification(
    factory: tuple[TestClient, ReviewGitHubAPI], monkeypatch: pytest.MonkeyPatch
) -> None:
    from curie_api import github_factory_review

    client, api = factory
    number, first = _admit_issue(client, api)
    pr = next(_PULLS)
    api.open_pull(pr)
    _own_pull_request(first["work_item_id"], pr)
    _mark_running(client, first["id"])
    payload, fid = _feedback_event(api, "issue_comment", pr, _mention())
    verify = github_factory_review.verify_feedback_in_repository
    bumped = False

    async def verify_with_version_change(
        feedback: Any,
        lineage: Any,
        verified: Any,
        *,
        settings: Any,
        client: httpx.AsyncClient,
    ) -> str:
        nonlocal bumped
        head = await verify(feedback, lineage, verified, settings=settings, client=client)
        if bumped:
            return head
        bumped = True
        engine = create_async_engine(get_settings().database_url)
        try:
            async with engine.begin() as connection:
                await connection.execute(
                    text("UPDATE curie.work_items SET version = version + 1 WHERE id = :id"),
                    {"id": first["work_item_id"]},
                )
        finally:
            await engine.dispose()
        return head

    monkeypatch.setattr(
        github_factory_review, "verify_feedback_in_repository", verify_with_version_change
    )

    response = _post(client, "issue_comment", payload)
    replay = _post(client, "issue_comment", payload, delivery=str(uuid.uuid4()))

    assert bumped
    assert response.status_code == 200, response.text
    assert response.json()["status"] == "factory_queued", response.text
    assert replay.json()["status"] == "factory_duplicate", replay.text
    rows = _requests(number)
    assert [row["status"] for row in rows] == ["running", "queued"]
    assert rows[1]["objective"].splitlines()[0].endswith(f"#issuecomment-{fid}")
    assert rows[1]["work_item_id"] == first["work_item_id"]


def test_unlabel_cancels_queued_review_revision_before_it_can_run(
    factory: tuple[TestClient, ReviewGitHubAPI], monkeypatch: pytest.MonkeyPatch
) -> None:
    client, api = factory
    number, first = _admit_issue(client, api)
    pr = next(_PULLS)
    api.open_pull(pr)
    _own_pull_request(first["work_item_id"], pr)
    _mark_running(client, first["id"])
    payload, _ = _feedback_event(api, "issue_comment", pr, _mention())
    queued = _post(client, "issue_comment", payload)
    assert queued.json()["status"] == "factory_queued", queued.text
    revision_id = _requests(number)[1]["id"]

    api.labels = []
    removed = _post(client, "issues", _issue_event("unlabeled", number, label={"name": LABEL}))

    assert removed.json()["status"] == "factory_cancellation_requested", removed.text
    _reconcile_queued_revisions(monkeypatch)
    rows = _requests(number)
    assert rows[0]["status"] == "cancellation_requested"
    assert rows[1]["id"] == revision_id
    assert rows[1]["status"] == "cancelled"
    assert rows[1]["terminal_cause"] == "issue_cancelled"
    _reconcile_queued_revisions(monkeypatch)
    assert _requests(number)[1]["status"] == "cancelled"


def test_closed_lineage_cancels_queued_review_revision_after_live_run_ends(
    factory: tuple[TestClient, ReviewGitHubAPI], monkeypatch: pytest.MonkeyPatch
) -> None:
    client, api = factory
    number, first = _admit_issue(client, api)
    pr = next(_PULLS)
    api.open_pull(pr)
    lineage_id = _own_pull_request(first["work_item_id"], pr)
    _mark_running(client, first["id"])
    payload, _ = _feedback_event(api, "pull_request_review_comment", pr, _mention())
    queued = _post(client, "pull_request_review_comment", payload)
    assert queued.json()["status"] == "factory_queued", queued.text
    revision_id = _requests(number)[1]["id"]

    _execute(
        "UPDATE curie.thread_publication_lineages SET status = 'closed', "
        "version = version + 1 WHERE id = :id",
        {"id": lineage_id},
    )
    _execute(
        "UPDATE curie.execution_requests SET status = 'completed', "
        "terminal_at = clock_timestamp(), terminal_cause = 'completed', "
        "version = version + 1 WHERE id = :id AND status = 'running'",
        {"id": first["id"]},
    )
    _reconcile_queued_revisions(monkeypatch)
    rows = _requests(number)
    assert rows[0]["status"] == "completed"
    assert rows[1]["id"] == revision_id
    assert rows[1]["status"] == "cancelled"
    assert rows[1]["terminal_cause"] == "lineage_closed"
    _reconcile_queued_revisions(monkeypatch)
    assert _requests(number)[1]["status"] == "cancelled"


def _rsa_pem() -> str:
    from cryptography.hazmat.primitives import serialization
    from cryptography.hazmat.primitives.asymmetric import rsa

    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    return key.private_bytes(
        serialization.Encoding.PEM,
        serialization.PrivateFormat.PKCS8,
        serialization.NoEncryption(),
    ).decode()


@pytest.fixture
def review_key() -> str:
    return _rsa_pem()


def test_review_ingress_still_owns_pull_requests_no_work_item_owns(
    monkeypatch: pytest.MonkeyPatch,
    clean_db: None,
    review_api: ReviewGitHubAPI,
    review_key: str,
    tmp_path: Path,
) -> None:
    stream = f"test:curie:factory-review:{uuid.uuid4().hex}"
    _boot(
        monkeypatch,
        review_api,
        {
            "GITHUB_REVIEW_INGRESS_ENABLED": "true",
            "GITHUB_APP_PRIVATE_KEY": review_key,
            "GITHUB_REVIEW_RECONCILER_INTERVAL_S": "3600",
            "RUNS_STREAM": stream,
            "KEY_PREFIX": f"{stream}:worker",
        },
        tmp_path,
    )
    client_cm, client, external = _client_with_agent(review_api)
    try:
        pr = next(_PULLS)
        review_api.open_pull(pr)
        payload, _ = _feedback_event(review_api, "issue_comment", pr, _mention())
        before = _all_requests()

        response = _post(client, "issue_comment", payload)

        status_value = response.json().get("status", "")
        assert status_value.startswith("feedback_"), response.text
        assert not status_value.startswith("factory_"), response.text
        assert _all_requests() == before
    finally:
        client.portal.call(external.aclose)
        client_cm.__exit__(None, None, None)
        get_settings.cache_clear()


def test_factory_review_truth_mints_with_the_code_host_credential(
    monkeypatch: pytest.MonkeyPatch,
    clean_db: None,
    review_api: ReviewGitHubAPI,
    tmp_path: Path,
) -> None:
    """#4397 R2 finding 2: factory review truth mints with the code host
    entry's App, never the non-factory settings App."""

    env = {
        **factory_env(tmp_path, app_id="2222", private_key=_rsa_pem()),
        "GITHUB_APP_ID": "1111",
        "GITHUB_APP_PRIVATE_KEY": _rsa_pem(),
    }
    for key, value in env.items():
        monkeypatch.setenv(key, value)
    get_settings.cache_clear()

    issuers: list[str] = []
    installation_path = f"/repos/{REPO}/installation"
    token_path = f"/app/installations/{INSTALLATION_ID}/access_tokens"

    def github_app_endpoints(request: httpx.Request) -> httpx.Response:
        # https://docs.github.com/en/rest/apps/apps#get-a-repository-installation-for-the-authenticated-app
        # https://docs.github.com/en/rest/apps/apps#create-an-installation-access-token-for-an-app
        authorization = request.headers.get("authorization", "")
        if authorization.startswith("Bearer "):
            app_jwt = authorization.removeprefix("Bearer ")
            issuers.append(jwt.decode(app_jwt, options={"verify_signature": False})["iss"])
        if request.method == "GET" and request.url.path == installation_path:
            return httpx.Response(200, json={"id": INSTALLATION_ID})
        if request.method == "GET" and request.url.path == "/app":
            # Rediscovery reads the publishing App's slug at admission (#4629).
            # https://docs.github.com/en/rest/apps/apps#get-the-authenticated-app
            return httpx.Response(200, json={"id": 1, "slug": "curie-fixture"})
        if request.method == "POST" and request.url.path == token_path:
            return httpx.Response(
                201,
                json={"token": "ghs_code_host_fixture", "expires_at": "2099-01-01T00:00:00Z"},
            )
        return httpx.Response(404, json={"message": "missing fixture"})

    transport = httpx.MockTransport(github_app_endpoints)
    real_client = httpx.Client

    def stub_client(**kwargs: Any) -> httpx.Client:
        kwargs.pop("verify", None)
        return real_client(transport=transport, **kwargs)

    github_app._RESOLVERS.clear()
    client_cm, client, external = _client_with_agent(review_api)
    try:
        monkeypatch.setattr("curie_api.github_app.httpx.Client", stub_client)
        number, pr, first = _owned(client, review_api)
        # The admission's rediscovery lists with the install's own publishing
        # App (#4629); the pin here is the review truth read that follows.
        issuers.clear()
        payload, _ = _feedback_event(review_api, "issue_comment", pr, _mention())

        response = _post(client, "issue_comment", payload)

        assert response.status_code == 200, response.text
        assert response.json()["status"] == "factory_admitted", response.text
        rows = _requests(number)
        assert [row["sequence"] for row in rows] == [1, 2]
        assert rows[1]["work_item_id"] == first["work_item_id"]
        assert set(issuers) == {"2222"}
    finally:
        client.portal.call(external.aclose)
        client_cm.__exit__(None, None, None)
        github_app._RESOLVERS.clear()
        get_settings.cache_clear()


# --- #5378: review feedback admits under the installation's mode ------------------------

PERSONAL_WORKER_TOKEN = "factory-review-personal-worker"
OWNER_MARK = "test-factory-review-owner-"
# The owner's enrollment generation; not 1, so a default generation is caught.
GENERATION = 2
_TUPLE = "tenant_id, model_auth_mode, owner_principal_id, enrollment_generation"


def _installation_mode(monkeypatch: pytest.MonkeyPatch, mode: str) -> None:
    """Switch the installation's ``FACTORY_MODEL_AUTH_MODE``, as an operator's
    restart does; the webhook route reads its settings anew on the next delivery."""

    monkeypatch.setenv("FACTORY_MODEL_AUTH_MODE", mode)
    get_settings.cache_clear()


def _owner_tuples(work_item_id: uuid.UUID) -> dict[uuid.UUID, tuple[Any, ...]]:
    """The owner tuple of the WorkItem and of every one of its requests, by id."""

    found = _rows(
        f"SELECT id, {_TUPLE} FROM curie.work_items WHERE id = :id "
        f"UNION ALL SELECT id, {_TUPLE} FROM curie.execution_requests WHERE work_item_id = :id",
        {"id": work_item_id},
    )
    return {
        row["id"]: (
            row["tenant_id"],
            row["model_auth_mode"],
            row["owner_principal_id"],
            row["enrollment_generation"],
        )
        for row in found
    }


def _seed_owner() -> uuid.UUID:
    """An active default-tenant principal enrolled at ``GENERATION`` (standing in for #5377)."""

    from curie_api.models import DEFAULT_TENANT_ID

    principal_id = uuid.uuid4()
    _execute(
        "INSERT INTO curie.principals (id, tenant_id, idp_subject, type, status, display_name) "
        "VALUES (:id, :tenant, :subject, 'human', 'active', 'Acme Owner')",
        {"id": principal_id, "tenant": DEFAULT_TENANT_ID, "subject": f"{OWNER_MARK}{principal_id}"},
    )
    _execute(
        "INSERT INTO curie.personal_claude_enrollments "
        "(id, tenant_id, principal_id, generation, active, version) "
        "VALUES (:id, :tenant, :principal, :generation, true, 1)",
        {
            "id": uuid.uuid4(),
            "tenant": DEFAULT_TENANT_ID,
            "principal": principal_id,
            "generation": GENERATION,
        },
    )
    return principal_id


def _drop_owners() -> None:
    """Remove the seeded owners with every WorkItem, request and enrollment naming them."""

    _execute(
        "TRUNCATE curie.execution_requests, curie.work_items, "
        "curie.personal_claude_enrollments CASCADE",
        {},
    )
    _execute(
        "DELETE FROM curie.principals WHERE idp_subject LIKE :mark", {"mark": f"{OWNER_MARK}%"}
    )


@pytest.fixture
def personal_factory(
    monkeypatch: pytest.MonkeyPatch,
    clean_db: None,
    review_api: ReviewGitHubAPI,
    tmp_path: Path,
) -> Any:
    """The ``factory`` app, also accepting the worker's trusted owner-bearing admission."""

    monkeypatch.delenv("FACTORY_MODEL_AUTH_MODE", raising=False)
    _boot(monkeypatch, review_api, {"INTERNAL_WORKER_TOKEN": PERSONAL_WORKER_TOKEN}, tmp_path)
    client_cm, client, external = _client_with_agent(review_api)
    try:
        yield client, review_api
    finally:
        client.portal.call(external.aclose)
        client_cm.__exit__(None, None, None)
        get_settings.cache_clear()
        _drop_owners()


def _owned_personal(
    client: TestClient, api: ReviewGitHubAPI, owner: uuid.UUID
) -> tuple[int, int, dict[str, Any]]:
    """``_owned`` for a personal WorkItem: the trusted admission names ``owner`` (#5376)."""

    from curie_api.models import DEFAULT_TENANT_ID

    number = next(_ISSUES)
    api.issue_number = number
    (agent,) = _rows("SELECT id FROM curie.agents")
    admitted = client.post(
        "/v1/internal/work-items/admissions",
        headers={"X-Curie-Worker-Token": PERSONAL_WORKER_TOKEN},
        json={
            "agent_id": str(agent["id"]),
            "kind": "github",
            "address": REPO,
            "reply_conversation_id": f"issue-{number}",
            "tracker": {
                "kind": "github",
                "host": "github.com",
                "scope_id": str(REPO_ID),
                "issue_id": str(number),
            },
            "repository": {
                "code_host_kind": "github",
                "host": "github.com",
                "project_id": str(REPO_ID),
                "path": REPO,
            },
            "code_host_installation_id": INSTALLATION_ID,
            "objective": f"Resolve {REPO}#{number}",
            "requester": f"github:{SENDER_ID}:{SENDER}",
            "request_id": str(uuid.uuid4()),
            "model_auth_mode": "personal",
            "owner": {
                "tenant_id": str(DEFAULT_TENANT_ID),
                "principal_id": str(owner),
                "enrollment_generation": GENERATION,
            },
        },
    )
    assert admitted.status_code == 200, admitted.text
    (first,) = _requests(number)
    pr = next(_PULLS)
    api.open_pull(pr)
    _own_pull_request(first["work_item_id"], pr)
    _complete(client, first["id"])
    return number, pr, first


@pytest.mark.parametrize("event", EVENTS)
def test_review_feedback_on_a_personal_installation_refuses_a_legacy_service_work_item(
    factory: tuple[TestClient, ReviewGitHubAPI], monkeypatch: pytest.MonkeyPatch, event: str
) -> None:
    """#5378: review feedback supplies the installation's mode, as tracker ingress does.

    A WorkItem admitted as service before the installation switched to
    personal mode has no owner. On the personal installation a writer's
    review mention on its pull request is refused ``personal_owner_required``:
    no revision, no owner invented, every tuple still service. Liveness: back
    on the service setting the same kind of feedback admits a service revision.

    Falsifiable: a review admission that passes service mode whatever the
    installation's mode admits the mention on the personal installation.
    """

    from curie_api.models import DEFAULT_TENANT_ID

    client, api = factory
    number, pr, first = _owned(client, api)
    service = (DEFAULT_TENANT_ID, "service", None, None)
    legacy = {first["work_item_id"]: service, first["id"]: service}
    assert _owner_tuples(first["work_item_id"]) == legacy

    _installation_mode(monkeypatch, "personal")
    payload, _ = _feedback_event(api, event, pr, _mention())
    _refused(client, number, event, payload, "personal_owner_required")
    assert _owner_tuples(first["work_item_id"]) == legacy

    _installation_mode(monkeypatch, "service")
    payload, _ = _feedback_event(api, event, pr, _mention())
    response = _post(client, event, payload)
    assert response.status_code == 200, response.text
    assert response.json()["status"] == "factory_admitted", response.text
    (_first, revision) = _requests(number)
    assert _owner_tuples(first["work_item_id"]) == {**legacy, revision["id"]: service}


@pytest.mark.parametrize("installation", ["service", "personal"])
def test_review_feedback_on_a_personal_work_item_keeps_its_owner_tuple(
    personal_factory: tuple[TestClient, ReviewGitHubAPI],
    monkeypatch: pytest.MonkeyPatch,
    installation: str,
) -> None:
    """#5378: a reviewer's revision of a personal WorkItem runs as the WorkItem's owner.

    The reviewer is a write collaborator, not the owner. On a service and a
    personal installation alike the revision is admitted with the reviewer as
    its requester and the locked WorkItem's tuple as its owner, and a
    reconstructed worker resolver projects that owner. Reviewers never supply
    ownership. Liveness for the refusal above on a personal installation.
    """

    import personal_execution_support as support
    from curie_api.models import DEFAULT_TENANT_ID

    client, api = personal_factory
    owner = _seed_owner()
    number, pr, first = _owned_personal(client, api, owner)
    personal = (DEFAULT_TENANT_ID, "personal", owner, GENERATION)
    work_item_id = first["work_item_id"]
    assert _owner_tuples(work_item_id) == {work_item_id: personal, first["id"]: personal}

    _installation_mode(monkeypatch, installation)
    payload, _ = _feedback_event(api, "pull_request_review_comment", pr, _mention())
    response = _post(client, "pull_request_review_comment", payload)

    assert response.status_code == 200, response.text
    assert response.json()["status"] == "factory_admitted", response.text
    (_first, revision) = _requests(number)
    assert revision["requester"] == f"github:{SENDER_ID}:{SENDER}"
    assert _owner_tuples(work_item_id) == {
        work_item_id: personal,
        first["id"]: personal,
        revision["id"]: personal,
    }
    projected = support.resolve_execution_owners([revision["id"]], tenant_id=DEFAULT_TENANT_ID)
    resolved = projected[revision["id"]]
    assert resolved is not None
    assert (
        resolved.work_item_id,
        resolved.tenant_id,
        resolved.model_auth_mode,
        resolved.owner_principal_id,
        resolved.enrollment_generation,
    ) == (work_item_id, *personal)


def test_a_comment_on_an_unapproved_draft_admits_a_revision_with_its_findings(
    factory: tuple[TestClient, ReviewGitHubAPI],
) -> None:
    """ADR 0321: a draft that review did not approve is an ordinary factory pull request."""

    client, api = factory
    number, first = _admit_issue(client, api)
    pr = next(_PULLS)
    api.open_pull(pr)
    api.pulls[pr]["draft"] = True
    _own_pull_request(first["work_item_id"], pr)
    body = f"{UNAPPROVED_DRAFT_LINE}\n\n> - AC2: the lookup fails on an empty team\n\n---\n\nChange."
    _review_publication(first["work_item_id"], 1, "succeeded", body)
    _mark_running(client, first["id"])
    _execute(
        "UPDATE curie.execution_requests SET status = 'failed', "
        "terminal_at = clock_timestamp(), terminal_cause = 'review_not_approved', "
        "version = version + 1 WHERE id = :id AND status = 'running'",
        {"id": first["id"]},
    )
    payload, _fid = _feedback_event(api, "issue_comment", pr, "Please fix the open findings.")

    response = _post(client, "issue_comment", payload)

    assert response.status_code == 200, response.text
    assert response.json()["status"] == "factory_admitted", response.text
    _, revision = _requests(number)
    assert revision["status"] == "waiting"
    assert json.loads(revision["objective"].rpartition("\n")[2])["pull_request_body"] == body
