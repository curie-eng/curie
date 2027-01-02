"""Polling is the default factory intake (#3745).

These tests drive ``poll_once``, ``WorkItemReconciler.run_once``, ``Settings``, and
``POST /github/webhook``. GitHub is an
in-process fixture. List and conditional reads follow:

https://docs.github.com/en/rest/issues/issues#list-repository-issues
https://docs.github.com/en/rest/issues/events#list-issue-events
https://docs.github.com/en/rest/issues/comments#list-issue-comments-for-a-repository
https://docs.github.com/en/rest/pulls/comments#list-review-comments-in-a-repository
https://docs.github.com/en/rest/pulls/reviews#list-reviews-for-a-pull-request
https://docs.github.com/en/rest/pulls/reviews#get-a-review-for-a-pull-request
https://docs.github.com/en/rest/pulls/reviews#list-comments-for-a-pull-request-review
https://docs.github.com/en/rest/git/refs#get-a-reference
https://docs.github.com/en/rest/issues/comments#create-an-issue-comment
https://docs.github.com/en/rest/issues/comments#update-an-issue-comment
https://docs.github.com/en/rest/using-the-rest-api/getting-started-with-the-rest-api#conditional-requests

Machine fixtures stand in for GitHub. They are not human-authored GitHub proof.
"""

from __future__ import annotations

import asyncio
import hashlib
import hmac
import itertools
import json
import sys
import threading
import uuid
from collections.abc import Iterator
from contextvars import ContextVar
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import asyncpg
import httpx
import pytest
import redis.asyncio as aioredis
from curie_api.config import Settings, get_settings
from curie_api.factory_poll_intake import poll_once
from curie_api.github_review_events import FeedbackIgnored, label_actor
from curie_api.main import create_app
from curie_api.models import ExecutionRequest
from curie_api.threadkeys import route_thread_key
from curie_api.workitem_reconciler import WorkItemReconciler
from curie_test_support.valkey import VALKEY_HOST, VALKEY_PORT, VALKEY_PW
from fastapi.testclient import TestClient
from sqlalchemy import make_url, text
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

sys.path.insert(0, str(Path(__file__).resolve().parent))

from forge_fakes import factory_wake  # noqa: E402
from forge_fakes import jira as jira_fake  # noqa: E402
from forge_fakes.github import (  # noqa: E402
    INSTALLATION_ID,
    LABEL,
    LABEL_ACTOR_PERMISSIONS,
    LABEL_ACTOR_REFUSAL_IDS,
    LABEL_ACTOR_REFUSALS,
    MENTION,
    REPO,
    REPO_ID,
    SENDER,
    SENDER_ID,
    _comment_event,
    _issue_event,
    _post,
    factory_env,
    fake_installation_tokens,
    forges_document,
    forges_env_json,
    github_repository_binding,
)
from test_github_factory_ingress import _rows  # noqa: E402
from test_github_factory_review import (  # noqa: E402
    BASE_REF,
    HEAD,
    _branch,
    _complete,
    _execute,
    _own_pull_request,
)

_ISSUES = itertools.count(9800)
_PULLS = itertools.count(410)
_MAIN_SHA = "1" * 40
_NEXT_SHA = "2" * 40
_POLL_LOCK = (3745, 187)


def _iso(moment: datetime) -> str:
    return moment.astimezone(UTC).isoformat().replace("+00:00", "Z")


def _user() -> dict[str, Any]:
    return {"id": SENDER_ID, "login": SENDER, "type": "User"}


def _label_request_id(number: int, event_id: int) -> uuid.UUID:
    return uuid.uuid5(
        uuid.NAMESPACE_URL,
        f"https://github.com/factory/label/{REPO_ID}/{number}/{event_id}",
    )


def _mention_request_id(comment_id: int) -> uuid.UUID:
    return uuid.uuid5(
        uuid.NAMESPACE_URL,
        f"https://github.com/factory/mention/{REPO_ID}/{comment_id}",
    )


def _feedback_request_id(event: str, feedback_id: int) -> uuid.UUID:
    identity = f"{REPO_ID}:{event}:{feedback_id}"
    event_id = f"github-feedback-{uuid.uuid5(uuid.NAMESPACE_URL, identity)}"
    return uuid.uuid5(uuid.NAMESPACE_URL, event_id)


def _review_request_id(pull: int, review_id: int) -> uuid.UUID:
    """Every piece of one submitted review admits under its review (#5794)."""

    return uuid.uuid5(uuid.NAMESPACE_URL, f"curie-review:{REPO_ID}:{pull}:{review_id}")


def _body_digest(payload: dict[str, Any]) -> str:
    return hashlib.sha256(json.dumps(payload).encode()).hexdigest()


def _public_review(review: dict[str, Any]) -> dict[str, Any]:
    return {key: value for key, value in review.items() if key != "pr"}


@dataclass
class _PlantedIssue:
    number: int
    state: str
    labeled: bool
    labeled_at: datetime
    event_id: int
    closed_event_id: int | None = None
    base_labels: tuple[str, ...] = ()
    label: str = LABEL
    unlabeled_event_id: int | None = None
    title: str = "Widget parser drops the last field"
    body: str = "Parsing a three-field line yields two fields."


@dataclass
class PollGitHub:
    """Records REST calls and answers the lists a poll pass reads."""

    calls: list[httpx.Request] = field(default_factory=list)
    saw_304: bool = False
    failures: dict[str, int] = field(default_factory=dict)
    permission_failures: set[int] = field(default_factory=set)
    failed_permissions: list[int] = field(default_factory=list)
    _permission_issue: ContextVar[int | None] = field(
        default_factory=lambda: ContextVar("permission_issue", default=None)
    )
    issues: dict[int, _PlantedIssue] = field(default_factory=dict)
    comments: dict[int, dict[str, Any]] = field(default_factory=dict)
    review_comments: dict[int, dict[str, Any]] = field(default_factory=dict)
    reviews: dict[int, dict[str, Any]] = field(default_factory=dict)
    pulls: dict[int, dict[str, Any]] = field(default_factory=dict)
    listed_pulls: set[int] = field(default_factory=set)
    permission: str = "write"
    role_name: str = "write"
    label_actor: Any = field(default_factory=_user)
    label_app: Any = None
    permission_user_id: int = SENDER_ID
    default_branch: str = "main"
    branches: dict[str, str] = field(default_factory=lambda: {"main": _MAIN_SHA, "next": _NEXT_SHA})
    _comment_ids: Iterator[int] = field(default_factory=lambda: itertools.count(880000))
    _etags: dict[str, str] = field(
        default_factory=lambda: {
            "issues": '"factory-issues"',
            "events": '"factory-events"',
            "issue-comments": '"factory-issue-comments"',
            "review-comments": '"factory-review-comments"',
            "reviews": '"factory-reviews"',
        }
    )

    def plant_issue(
        self,
        *,
        age: timedelta = timedelta(seconds=5),
        base_labels: tuple[str, ...] = (),
        label: str = LABEL,
    ) -> int:
        number = next(_ISSUES)
        self.issues[number] = _PlantedIssue(
            number=number,
            state="open",
            labeled=True,
            labeled_at=datetime.now(UTC) - age,
            event_id=810000 + number,
            base_labels=base_labels,
            label=label,
        )
        return number

    def unlabel_issue(self, number: int) -> None:
        issue = self.issues[number]
        issue.labeled = False
        issue.unlabeled_event_id = 830000 + number

    def close_issue(self, number: int) -> None:
        issue = self.issues[number]
        issue.state = "closed"
        issue.closed_event_id = 820000 + number

    def plant_pull(self) -> int:
        number = next(_PULLS)
        repo = {"id": REPO_ID, "full_name": REPO}
        self.pulls[number] = {
            "number": number,
            "state": "open",
            "merged": False,
            "node_id": f"PR_acme_{number}",
            "html_url": f"https://github.com/{REPO}/pull/{number}",
            "head": {"sha": HEAD, "ref": _branch(number), "repo": dict(repo)},
            "base": {"ref": BASE_REF, "repo": dict(repo)},
        }
        self.listed_pulls.add(number)
        return number

    def add_issue_comment(self, number: int, comment_id: int, body: str) -> dict[str, Any]:
        stamp = _iso(datetime.now(UTC))
        comment = {
            "id": comment_id,
            "body": body,
            "user": _user(),
            "created_at": stamp,
            "updated_at": stamp,
            "performed_via_github_app": None,
            "author_association": "MEMBER",
            "html_url": f"https://github.com/{REPO}/issues/{number}#issuecomment-{comment_id}",
            "issue_url": f"https://api.github.com/repos/{REPO}/issues/{number}",
        }
        self.comments[comment_id] = comment
        return comment

    def add_review_comment(
        self, pr: int, comment_id: int, body: str, *, review_id: int | None = None
    ) -> dict[str, Any]:
        """An inline comment of submitted review ``review_id``.

        GitHub creates every inline comment inside a review, which the reviews
        listing then shows; an unknown review is submitted as COMMENTED with
        no text of its own, as a single inline comment is.
        """

        stamp = _iso(datetime.now(UTC))
        review = review_id if review_id is not None else comment_id + 500000
        if review not in self.reviews:
            self.add_review(pr, review, "", state="COMMENTED")
        comment = {
            "id": comment_id,
            "body": body,
            "user": _user(),
            "created_at": stamp,
            "updated_at": stamp,
            "performed_via_github_app": None,
            "author_association": "MEMBER",
            "commit_id": HEAD,
            "path": "src/acme/helper.py",
            "line": 12,
            "pull_request_review_id": review,
            "html_url": f"https://github.com/{REPO}/pull/{pr}#discussion_r{comment_id}",
            "pull_request_url": f"https://api.github.com/repos/{REPO}/pulls/{pr}",
        }
        self.review_comments[comment_id] = comment
        return comment

    def add_review(
        self, pr: int, review_id: int, body: str, *, state: str = "CHANGES_REQUESTED"
    ) -> dict[str, Any]:
        review = {
            "id": review_id,
            "pr": pr,
            "body": body,
            "user": _user(),
            "commit_id": HEAD,
            "state": state,
            "submitted_at": _iso(datetime.now(UTC)),
            "html_url": f"https://github.com/{REPO}/pull/{pr}#pullrequestreview-{review_id}",
            "pull_request_url": f"https://api.github.com/repos/{REPO}/pulls/{pr}",
            "author_association": "MEMBER",
            "performed_via_github_app": None,
        }
        self.reviews[review_id] = review
        return review

    def _not_modified(self, request: httpx.Request, family: str) -> httpx.Response | None:
        etag = self._etags[family]
        if request.headers.get("if-none-match") == etag:
            self.saw_304 = True
            return httpx.Response(304, headers={"ETag": etag})
        return None

    def _page(self, request: httpx.Request, family: str, items: list[Any]) -> httpx.Response:
        cached = self._not_modified(request, family)
        if cached is not None:
            return cached
        per_page = int(request.url.params.get("per_page", "30"))
        page = int(request.url.params.get("page", "1"))
        start = (page - 1) * per_page
        return httpx.Response(
            200,
            json=items[start : start + per_page],
            headers={"ETag": self._etags[family]},
        )

    @staticmethod
    def _since(request: httpx.Request) -> datetime | None:
        raw = request.url.params.get("since")
        if not raw:
            return None
        try:
            parsed = datetime.fromisoformat(raw.replace("Z", "+00:00"))
        except ValueError:
            return None
        return parsed if parsed.tzinfo is not None else None

    def _recent(self, request: httpx.Request, items: list[dict[str, Any]]) -> list[dict[str, Any]]:
        since = self._since(request)
        if since is None:
            return items
        kept = []
        for item in items:
            raw = item.get("created_at") or item.get("submitted_at")
            if not isinstance(raw, str):
                continue
            moment = datetime.fromisoformat(raw.replace("Z", "+00:00"))
            if moment >= since:
                kept.append(item)
        return kept

    def _events(self, issue: _PlantedIssue) -> list[dict[str, Any]]:
        human = _user()
        events: list[dict[str, Any]] = [
            {
                "id": issue.event_id,
                "event": "labeled",
                "label": {"name": issue.label},
                "actor": self.label_actor,
                "performed_via_github_app": self.label_app,
                "created_at": _iso(issue.labeled_at),
            }
        ]
        if issue.unlabeled_event_id is not None:
            events.append(
                {
                    "id": issue.unlabeled_event_id,
                    "event": "unlabeled",
                    "label": {"name": issue.label},
                    "actor": human,
                    "performed_via_github_app": None,
                    "created_at": _iso(datetime.now(UTC)),
                }
            )
        if issue.closed_event_id is not None:
            events.append(
                {
                    "id": issue.closed_event_id,
                    "event": "closed",
                    "actor": human,
                    "performed_via_github_app": None,
                    "created_at": _iso(datetime.now(UTC)),
                }
            )
        return events

    def _issue_body(self, issue: _PlantedIssue) -> dict[str, Any]:
        return {
            "number": issue.number,
            "state": issue.state,
            "title": issue.title,
            "body": issue.body,
            "labels": [
                {"name": name}
                for name in ((issue.label,) if issue.labeled else ()) + issue.base_labels
            ],
            "user": _user(),
        }

    def handle(self, request: httpx.Request) -> httpx.Response:
        self.calls.append(request)
        path = request.url.path
        if path in self.failures:
            return httpx.Response(self.failures[path], json={"message": "Unavailable fixture"})
        root = f"/repos/{REPO}"
        if path in {root, f"/repositories/{REPO_ID}"}:
            return httpx.Response(
                200,
                json={
                    "id": REPO_ID,
                    "full_name": REPO,
                    "default_branch": self.default_branch,
                },
            )
        branch_prefix = f"{root}/git/ref/heads/"
        if path.startswith(branch_prefix):
            branch = path.removeprefix(branch_prefix)
            sha = self.branches.get(branch)
            if sha is None:
                return httpx.Response(404, json={"message": "Not Found"})
            return httpx.Response(200, json={"ref": f"refs/heads/{branch}", "object": {"sha": sha}})
        matching_prefix = f"{root}/git/matching-refs/heads/"
        if path.startswith(matching_prefix):
            # https://docs.github.com/en/rest/git/refs#list-matching-references
            prefix = path.removeprefix(matching_prefix)
            return httpx.Response(
                200,
                json=[
                    {"ref": f"refs/heads/{branch}", "object": {"type": "commit", "sha": sha}}
                    for branch, sha in self.branches.items()
                    if branch.startswith(prefix)
                ],
            )
        if path == f"{root}/issues":
            wanted = request.url.params.get("labels")
            listed = [
                self._issue_body(issue)
                for issue in self.issues.values()
                if issue.state == "open" and issue.labeled and wanted in (None, issue.label)
            ]
            for number in sorted(self.listed_pulls):
                listed.append(
                    {
                        "number": number,
                        "state": "open",
                        "labels": [{"name": LABEL}],
                        "pull_request": {
                            "url": f"https://api.github.com/repos/{REPO}/pulls/{number}",
                        },
                    }
                )
            return self._page(request, "issues", listed)
        if path == f"{root}/issues/comments":
            comments = self._recent(request, list(self.comments.values()))
            return self._page(request, "issue-comments", comments)
        if path == f"{root}/pulls" and request.method == "GET":
            # Rediscovery's repository-wide listing (#4629): no factory
            # publication exists in this stand-in.
            return httpx.Response(200, json=[])
        if path == f"{root}/pulls/comments":
            return self._page(
                request,
                "review-comments",
                self._recent(request, list(self.review_comments.values())),
            )
        if path.startswith(f"{root}/issues/comments/"):
            comment_id = int(path.rsplit("/", 1)[1])
            comment = self.comments.get(comment_id)
            if comment is None:
                return httpx.Response(404, json={"message": "missing fixture"})
            if request.method == "PATCH":
                comment["body"] = json.loads(request.content)["body"]
            return httpx.Response(200, json=comment)
        if path.startswith(f"{root}/pulls/comments/"):
            comment_id = int(path.rsplit("/", 1)[1])
            comment = self.review_comments.get(comment_id)
            if comment is None:
                return httpx.Response(404, json={"message": "missing fixture"})
            return httpx.Response(200, json=comment)
        if path.startswith(f"{root}/issues/") and path.endswith("/comments"):
            number = int(path.split("/")[-2])
            if request.method == "POST":
                comment = self.add_issue_comment(
                    number, next(self._comment_ids), json.loads(request.content)["body"]
                )
                comment["user"] = {"id": 99, "login": "curie[bot]", "type": "Bot"}
                comment["performed_via_github_app"] = {"id": 51, "slug": "curie"}
                return httpx.Response(201, json=comment)
            rows = [
                comment
                for comment in self.comments.values()
                if str(comment.get("issue_url", "")).endswith(f"/issues/{number}")
            ]
            return httpx.Response(200, json=rows)
        if path.startswith(f"{root}/issues/") and path.endswith("/events"):
            number = int(path.split("/")[-2])
            issue = self.issues.get(number)
            if issue is None:
                return httpx.Response(200, json=[])
            return self._page(request, "events", self._events(issue))
        reviews_prefix = f"{root}/pulls/"
        if path.startswith(reviews_prefix) and "/reviews" in path:
            tail = path[len(reviews_prefix) :]
            pr_text, _, review_tail = tail.partition("/reviews")
            pr = int(pr_text)
            if review_tail in ("", "/"):
                # GitHub lists reviews with pagination and no since filter:
                # https://docs.github.com/en/rest/pulls/reviews#list-reviews-for-a-pull-request
                assert "since" not in request.url.params
                owned = [
                    _public_review(review)
                    for review in self.reviews.values()
                    if review.get("pr") == pr
                ]
                return self._page(request, "reviews", owned)
            review_text, _, comments_tail = review_tail.strip("/").partition("/")
            review_id = int(review_text)
            review = self.reviews.get(review_id)
            if review is None or review.get("pr") != pr:
                return httpx.Response(404, json={"message": "missing fixture"})
            if comments_tail == "comments":
                # https://docs.github.com/en/rest/pulls/reviews#list-comments-for-a-pull-request-review
                listed = sorted(
                    (
                        comment
                        for comment in self.review_comments.values()
                        if comment.get("pull_request_review_id") == review_id
                    ),
                    key=lambda comment: comment["id"],
                )
                size = int(request.url.params.get("per_page", "30"))
                page = int(request.url.params.get("page", "1"))
                return httpx.Response(200, json=listed[(page - 1) * size : page * size])
            return httpx.Response(200, json=_public_review(review))
        if path.startswith(f"{root}/pulls/"):
            tail = path.rsplit("/", 1)[1]
            if not tail.isdigit():
                return httpx.Response(404, json={"message": "missing fixture"})
            number = int(tail)
            pull = self.pulls.get(number)
            if pull is None:
                return httpx.Response(404, json={"message": "missing fixture"})
            return httpx.Response(200, json=pull)
        if path.startswith(f"{root}/issues/"):
            tail = path.rsplit("/", 1)[1]
            if not tail.isdigit():
                return httpx.Response(404, json={"message": "missing fixture"})
            number = int(tail)
            if number in self.pulls and number not in self.issues:
                return httpx.Response(
                    200,
                    json={
                        "number": number,
                        "state": "open",
                        "labels": [{"name": LABEL}],
                        "pull_request": {
                            "url": f"https://api.github.com/repos/{REPO}/pulls/{number}",
                        },
                    },
                )
            issue = self.issues.get(number)
            if issue is None:
                return httpx.Response(404, json={"message": "missing fixture"})
            self._permission_issue.set(number)
            body = self._issue_body(issue)
            etag = f'"{hashlib.sha256(json.dumps(body, sort_keys=True).encode()).hexdigest()}"'
            if request.headers.get("if-none-match") == etag:
                self.saw_304 = True
                return httpx.Response(304, headers={"ETag": etag})
            return httpx.Response(200, json=body, headers={"ETag": etag})
        if path == f"{root}/collaborators/{SENDER}/permission":
            number = self._permission_issue.get()
            self._permission_issue.set(None)
            if number in self.permission_failures:
                assert number is not None
                self.failed_permissions.append(number)
                return httpx.Response(500, json={"message": "Permission unavailable"})
            return httpx.Response(
                200,
                json={
                    "permission": self.permission,
                    "role_name": self.role_name,
                    "user": {"id": self.permission_user_id, "login": SENDER},
                },
            )
        return httpx.Response(404, json={"message": "missing fixture"})


class _Credentials:
    def fresh_installation_token(
        self, repo: str, expected_installation_id: int | None = None
    ) -> tuple[int, str]:
        if repo != REPO or expected_installation_id not in (None, INSTALLATION_ID):
            raise RuntimeError("installation was not rediscovered")
        return INSTALLATION_ID, "fixture-installation-token"

    def token_for_verified_installation(self, repo: str, installation_id: int) -> str:
        return self.fresh_installation_token(repo, installation_id)[1]

    def token_for(self, repo: str) -> str:
        return self.fresh_installation_token(repo)[1]


def _patch_credentials(monkeypatch: pytest.MonkeyPatch) -> None:
    creds = _Credentials()
    fake_installation_tokens(monkeypatch, creds)


def _client_type(github: PollGitHub) -> type[httpx.AsyncClient]:
    transport = httpx.MockTransport(lambda request: github.handle(request))

    class _Client(httpx.AsyncClient):
        def __init__(self, *args: Any, **kwargs: Any) -> None:
            kwargs["transport"] = transport
            super().__init__(*args, **kwargs)

    return _Client


def _poll_env(key_dir: Path, intake: str, **forges: Any) -> dict[str, str]:
    if intake == "poll":
        forges.setdefault("poll_interval_s", 30.0)
    return factory_env(key_dir, intake=intake, **forges)


def _reconfigure(monkeypatch: pytest.MonkeyPatch, key_dir: Path, **forges: Any) -> None:
    """Re-point the running poll factory at a changed GitHub forge config."""

    for key, value in _poll_env(key_dir, "poll", **forges).items():
        monkeypatch.setenv(key, value)
    get_settings.cache_clear()


@pytest.fixture
def poll_factory(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, clean_db: None, valkey: object
) -> Any:
    yield from _factory(monkeypatch, tmp_path, "poll")


@pytest.fixture
def webhook_factory(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, clean_db: None, valkey: object
) -> Any:
    yield from _factory(monkeypatch, tmp_path, "webhook")


def _factory(monkeypatch: pytest.MonkeyPatch, key_dir: Path, intake: str) -> Any:
    for key, value in _poll_env(key_dir, intake).items():
        monkeypatch.setenv(key, value)
    monkeypatch.setenv("INTERNAL_WORKER_TOKEN", "factory-intake-worker")
    get_settings.cache_clear()
    _patch_credentials(monkeypatch)
    github = PollGitHub()
    original = httpx.AsyncClient
    httpx.AsyncClient = _client_type(github)  # type: ignore[misc]
    try:
        with TestClient(create_app()) as client:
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
            yield client, github
    finally:
        httpx.AsyncClient = original  # type: ignore[misc]
        get_settings.cache_clear()


def _run_once(github: PollGitHub) -> None:
    asyncio.run(_run_once_async(github))


async def _run_once_async(github: PollGitHub) -> None:
    engine = create_async_engine(get_settings().database_url)
    maker = async_sessionmaker(engine, expire_on_commit=False)
    client = aioredis.Redis(host=VALKEY_HOST, port=VALKEY_PORT, password=VALKEY_PW or None)
    try:
        if get_settings().factory_intake == "poll":
            async with httpx.AsyncClient() as http:
                await poll_once(maker, get_settings(), http)
        await WorkItemReconciler(maker, client, get_settings()).run_once()
    finally:
        await client.aclose()
        await engine.dispose()


def _requests(number: int) -> list[dict[str, Any]]:
    return _rows(
        "SELECT r.id, r.sequence, r.status, r.terminal_cause, r.objective, "
        "r.requester, w.id AS work_item_id, w.cancelled_at, "
        "w.base_branch, w.base_source, w.base_commit, w.base_resolved_request_id "
        "FROM curie.work_items w "
        "LEFT JOIN curie.execution_requests r ON r.work_item_id = w.id "
        "WHERE w.tracker_scope_id = :repo AND w.tracker_issue_id = :number "
        "ORDER BY r.sequence",
        {"repo": str(REPO_ID), "number": str(number)},
    )


def _delivery_ids() -> set[uuid.UUID]:
    rows = _rows("SELECT delivery_id FROM curie.github_review_deliveries")
    return {row["delivery_id"] for row in rows}


def _assert_receipt(delivery: str, payload: dict[str, Any], event: str) -> None:
    rows = _rows(
        "SELECT delivery_id, body_sha256, event_kind FROM curie.github_review_deliveries "
        "WHERE delivery_id = :id",
        {"id": uuid.UUID(delivery)},
    )
    assert len(rows) == 1
    assert rows[0]["event_kind"] == event
    assert rows[0]["body_sha256"] == _body_digest(payload)


def _admit_label(client: TestClient, github: PollGitHub) -> tuple[int, dict[str, Any]]:
    number = github.plant_issue()
    payload = _issue_event("labeled", number, label={"name": LABEL})
    response = _post(client, "issues", payload)
    assert response.status_code == 200, response.text
    assert response.json()["status"] == "factory_admitted", response.text
    rows = _requests(number)
    assert len(rows) == 1
    return number, rows[0]


def _acquire(client: TestClient, request_id: uuid.UUID) -> httpx.Response:
    async def body() -> dict[str, Any]:
        async with client.app.state.sessionmaker() as session:
            request = await session.get(ExecutionRequest, request_id)
            assert request is not None
            return {
                "owner": "factory-intake-owner",
                "generation": request.dispatch_generation,
                "wake": (await factory_wake(session, request_id)).model_dump(mode="json"),
                "context": None,
            }

    return client.post(
        f"/v1/internal/work-items/requests/{request_id}/acquire",
        headers={"X-Curie-Worker-Token": get_settings().internal_worker_token},
        json=client.portal.call(body),
    )


def _dispatch_state(request_id: uuid.UUID) -> dict[str, Any]:
    (row,) = _rows(
        "SELECT status, acquire_owner, start_deferrals, last_deferral_reason "
        "FROM curie.execution_requests WHERE id = :id",
        {"id": request_id},
    )
    return row


@pytest.mark.parametrize("changed", [False, True], ids=["unchanged-base", "changed-base"])
@pytest.mark.parametrize("intake", ["poll", "webhook"])
def test_first_acquire_racing_initial_base_observation(
    poll_factory: tuple[TestClient, PollGitHub],
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    changed: bool,
    intake: str,
) -> None:
    client, github = poll_factory
    _reconfigure(
        monkeypatch,
        tmp_path,
        bindings=[github_repository_binding(bases=["main", "next"], default_base="main")],
    )
    if intake == "poll":
        number = github.plant_issue()
        _run_once(github)
        [row] = _requests(number)
    else:
        number, row = _admit_label(client, github)
    original = github.handle
    observed = False

    async def observe_during_branch_read(request: httpx.Request) -> httpx.Response:
        nonlocal observed
        response = original(request)
        if request.url.path == f"/repos/{REPO}/git/ref/heads/main" and not observed:
            observed = True
            if changed:
                github.issues[number].base_labels = ("base:next",)
            github._etags["issues"] = f'"observe-base-{number}"'
            await _run_once_async(github)
        return response

    monkeypatch.setattr(github, "handle", observe_during_branch_read)
    acquired = _acquire(client, row["id"])

    assert observed
    if changed:
        assert acquired.status_code == 409, acquired.text
        assert acquired.json()["detail"]["code"] == "not_dispatchable"
        assert _requests(number)[0]["base_branch"] is None
        assert _dispatch_state(row["id"])["acquire_owner"] is None
    else:
        assert acquired.status_code == 200, acquired.text
        assert _requests(number)[0]["base_commit"] == _MAIN_SHA


def test_poll_admits_a_young_labeled_issue_once(
    poll_factory: tuple[TestClient, PollGitHub],
) -> None:
    _client, github = poll_factory
    number = github.plant_issue()
    pull = github.plant_pull()

    _run_once(github)

    rows = _requests(number)
    assert len(rows) == 1
    assert rows[0]["id"] == _label_request_id(number, github.issues[number].event_id)
    assert rows[0]["status"] == "waiting"
    assert rows[0]["objective"] == f"https://github.com/{REPO}/issues/{number}"
    assert rows[0]["requester"] == f"github:{SENDER_ID}:{SENDER}"
    assert _requests(pull) == []
    assert _delivery_ids() == set()

    _run_once(github)

    assert [row["id"] for row in _requests(number)] == [rows[0]["id"]]


@pytest.mark.parametrize(
    ("entry", "labels", "branch", "source", "commit"),
    [
        (None, (), "main", "default", _MAIN_SHA),
        (
            {"bases": ["main", "next"], "default_base": "next"},
            (),
            "next",
            "default",
            _NEXT_SHA,
        ),
        (
            {"bases": ["main", "next"], "default_base": "main"},
            ("base:next",),
            "next",
            "label",
            _NEXT_SHA,
        ),
        (
            {"bases": ["main", "maint", "release"], "default_base": "maint"},
            (),
            "maint",
            "default",
            _MAIN_SHA,
        ),
        (
            {"bases": ["main", "maint", "release"], "default_base": "maint"},
            ("base:release",),
            "release",
            "label",
            _NEXT_SHA,
        ),
    ],
)
def test_poll_defers_base_resolution_until_current_selection_is_acquired(
    poll_factory: tuple[TestClient, PollGitHub],
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    entry: dict[str, Any] | None,
    labels: tuple[str, ...],
    branch: str,
    source: str,
    commit: str,
) -> None:
    client, github = poll_factory
    github.branches[branch] = commit
    if entry is not None:
        _reconfigure(monkeypatch, tmp_path, bindings=[github_repository_binding(**entry)])
    number = github.plant_issue(base_labels=labels)

    _run_once(github)

    rows = _requests(number)
    assert len(rows) == 1
    request_id = rows[0]["id"]
    assert (rows[0]["base_branch"], rows[0]["base_source"], rows[0]["base_commit"]) == (
        None,
        None,
        None,
    )
    assert rows[0]["base_resolved_request_id"] is None
    assert not any("/git/ref/heads/" in request.url.path for request in github.calls)

    acquired = _acquire(client, request_id)

    assert acquired.status_code == 200, acquired.text
    [claimed] = _requests(number)
    assert claimed["id"] == request_id
    assert claimed["base_resolved_request_id"] == request_id
    assert (claimed["base_branch"], claimed["base_source"], claimed["base_commit"]) == (
        branch,
        source,
        commit,
    )
    branch_reads = [
        request.url.path
        for request in github.calls
        if request.url.path.startswith(f"/repos/{REPO}/git/ref/heads/")
    ]
    assert branch_reads == [f"/repos/{REPO}/git/ref/heads/{branch}"]


@pytest.mark.parametrize(
    ("labels", "allowed", "default_base", "reason"),
    [
        (("base:main", "base:next"), ["main", "next"], "main", "more than one base label"),
        (("base:next",), ["main"], "main", "not an allowed base"),
        (("base:missing",), ["main", "missing"], "main", "does not exist"),
        (("base:unapproved",), ["main", "maint", "release"], "maint", "not an allowed base"),
    ],
)
def test_poll_admits_invalid_base_then_acquisition_rechecks_the_same_request_after_correction(
    poll_factory: tuple[TestClient, PollGitHub],
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    labels: tuple[str, ...],
    allowed: list[str],
    default_base: str,
    reason: str,
) -> None:
    client, github = poll_factory
    github.branches[default_base] = _MAIN_SHA
    _reconfigure(
        monkeypatch,
        tmp_path,
        bindings=[github_repository_binding(bases=allowed, default_base=default_base)],
    )
    number = github.plant_issue(base_labels=labels)

    _run_once(github)

    [admitted] = _requests(number)
    request_id = admitted["id"]
    assert admitted["status"] == "waiting"
    assert (admitted["base_branch"], admitted["base_source"], admitted["base_commit"]) == (
        None,
        None,
        None,
    )
    assert admitted["base_resolved_request_id"] is None
    assert not any("/git/ref/heads/" in request.url.path for request in github.calls)
    [status] = _rows(
        "SELECT comment_id, posted_at FROM curie.factory_terminal_notices "
        "WHERE execution_request_id = :id",
        {"id": request_id},
    )
    assert status["posted_at"] is not None
    assert set(github.comments) == {status["comment_id"]}

    refused = _acquire(client, request_id)

    assert refused.status_code == 409, refused.text
    refusal = _dispatch_state(request_id)
    assert refusal["status"] == "waiting"
    assert refusal["acquire_owner"] is None
    assert refusal["start_deferrals"] == 0
    assert refusal["last_deferral_reason"].startswith("base_")
    comments = list(github.comments.values())
    assert len(comments) == 2
    [base_refusal] = [comment for comment in comments if comment["id"] != status["comment_id"]]
    assert "<!-- curie-factory-base-refusal -->" in base_refusal["body"]
    assert reason in base_refusal["body"]

    github._etags["issues"] = f'"retry-refusal-{number}"'
    _run_once(github)
    refused_again = _acquire(client, request_id)
    assert refused_again.status_code == 409, refused_again.text
    [waiting] = _requests(number)
    assert waiting["id"] == request_id
    assert waiting["status"] == "waiting"
    assert waiting["base_resolved_request_id"] is None
    assert _dispatch_state(request_id) == refusal
    assert list(github.comments.values()) == comments
    assert (
        len(
            [
                request
                for request in github.calls
                if request.method == "POST"
                and request.url.path == f"/repos/{REPO}/issues/{number}/comments"
            ]
        )
        == 2
    )

    github.issues[number].base_labels = ()
    github._etags["issues"] = f'"corrected-base-{number}"'
    _run_once(github)

    [waiting] = _requests(number)
    assert waiting["id"] == request_id
    assert waiting["base_resolved_request_id"] is None
    repaired = _acquire(client, request_id)

    assert repaired.status_code == 200, repaired.text
    rows = _requests(number)
    assert len(rows) == 1
    assert rows[0]["id"] == request_id
    assert rows[0]["base_resolved_request_id"] == request_id
    assert (rows[0]["base_branch"], rows[0]["base_source"], rows[0]["base_commit"]) == (
        default_base,
        "default",
        _MAIN_SHA,
    )


@pytest.mark.parametrize("running", [False, True], ids=["pinned-waiting", "running"])
def test_poll_uses_current_labels_at_claim_and_replaces_only_a_pinned_selection(
    poll_factory: tuple[TestClient, PollGitHub],
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    running: bool,
) -> None:
    client, github = poll_factory
    _reconfigure(
        monkeypatch,
        tmp_path,
        bindings=[github_repository_binding(bases=["main", "next"], default_base="main")],
    )
    number = github.plant_issue(base_labels=("base:next",))
    _run_once(github)
    first = _requests(number)
    assert len(first) == 1
    first_id = first[0]["id"]
    assert first[0]["base_branch"] is None
    assert first[0]["base_resolved_request_id"] is None
    github.calls.clear()

    github.issues[number].base_labels = ("base:main",)
    github._etags["issues"] = f'"changed-base-{number}"'
    _run_once(github)

    after = _requests(number)
    assert [row["id"] for row in after] == [first_id]
    assert (after[0]["base_branch"], after[0]["base_commit"]) == (None, None)
    assert after[0]["base_resolved_request_id"] is None
    assert after[0]["status"] == first[0]["status"]
    assert not any("/git/ref/heads/" in request.url.path for request in github.calls)

    acquired = _acquire(client, first_id)
    assert acquired.status_code == 200, acquired.text
    [pinned] = _requests(number)
    assert (pinned["base_branch"], pinned["base_commit"], pinned["base_resolved_request_id"]) == (
        "main",
        _MAIN_SHA,
        first_id,
    )
    if running:
        started = client.post(
            f"/v1/internal/work-items/requests/{first_id}/start",
            headers={"X-Curie-Worker-Token": get_settings().internal_worker_token},
            json={
                "owner": "factory-intake-owner",
                "generation": acquired.json()["generation"],
                "claim_name": "claim-poll-intake",
                "sandbox_name": "sandbox-poll-intake",
                "context": acquired.json()["context"],
                "delivered_limits": {
                    "memory_bytes": None,
                    "ephemeral_storage_bytes": None,
                    "scratch_bytes": {},
                    "max_turns": None,
                },
            },
        )
        assert started.status_code == 200, started.text

    github.issues[number].base_labels = ("base:next",)
    github._etags["issues"] = f'"restored-base-{number}"'
    _run_once(github)

    if running:
        [stopping] = _requests(number)
        assert stopping["id"] == first_id
        assert stopping["status"] == "cancellation_requested"
        assert (stopping["base_branch"], stopping["base_commit"]) == ("main", _MAIN_SHA)
        headers = {"X-Curie-Worker-Token": get_settings().internal_worker_token}
        teardown = client.post(
            f"/v1/internal/work-items/requests/{first_id}/termination/claim",
            headers=headers,
            json={"owner": "factory-intake-owner"},
        )
        assert teardown.status_code == 200, teardown.text
        stopped = client.post(
            f"/v1/internal/work-items/requests/{first_id}/termination",
            headers=headers,
            json={
                "runtime_epoch": teardown.json()["runtime_epoch"],
                "expected_request_version": teardown.json()["request_version"],
                "observation": "runtime stopped",
            },
        )
        assert stopped.status_code == 200, stopped.text
        _run_once(github)

    restored = _requests(number)
    assert [row["status"] for row in restored] == ["cancelled", "waiting"]
    assert restored[0]["id"] == first_id
    successor_id = restored[1]["id"]
    assert successor_id != first_id
    assert restored[1]["base_resolved_request_id"] != successor_id
    replacement = _acquire(client, successor_id)
    assert replacement.status_code == 200, replacement.text
    [_, claimed] = _requests(number)
    assert (
        claimed["base_branch"],
        claimed["base_commit"],
        claimed["base_resolved_request_id"],
    ) == (
        "next",
        _NEXT_SHA,
        successor_id,
    )
    _run_once(github)
    assert [row["id"] for row in _requests(number)] == [first_id, successor_id]


def test_poll_cancels_a_closed_labeled_issue(
    poll_factory: tuple[TestClient, PollGitHub],
) -> None:
    client, github = poll_factory
    number, _row = _admit_label(client, github)
    github.close_issue(number)

    _run_once(github)

    rows = _requests(number)
    assert rows[0]["cancelled_at"] is not None
    assert rows[0]["status"] == "cancelled"
    assert rows[0]["terminal_cause"] == "issue_cancelled"


@pytest.mark.parametrize(
    ("endpoint", "status"),
    [("issue", 404), ("issue", 301), ("events", 500), ("events", 301)],
)
def test_poll_defers_one_unreadable_issue_and_continues_other_intake(
    poll_factory: tuple[TestClient, PollGitHub], endpoint: str, status: int
) -> None:
    client, github = poll_factory
    unavailable, unavailable_request = _admit_label(client, github)
    closed, _closed_request = _admit_label(client, github)
    mentioned, _mentioned_request = _admit_label(client, github)
    reviewed, reviewed_request = _admit_label(client, github)
    _run_once(github)

    # A GitHub 404 can conceal permissions; it cannot prove an issue was closed.
    # https://docs.github.com/en/rest/issues/issues#get-an-issue
    # https://docs.github.com/en/rest/using-the-rest-api/troubleshooting-the-rest-api#404-not-found-for-an-existing-resource
    path = f"/repos/{REPO}/issues/{unavailable}"
    if endpoint == "events":
        github.close_issue(unavailable)
        path += "/events"
    github.failures[path] = status
    github.close_issue(closed)
    comment_id, review_id = 73501, 74501
    github.add_issue_comment(mentioned, comment_id, f"@{MENTION} please revise the helper")
    github._etags["issue-comments"] = '"healthy-mention-after-unavailable-issue"'
    pull = github.plant_pull()
    _own_pull_request(reviewed_request["work_item_id"], pull)
    _complete(client, reviewed_request["id"])
    github.add_review(pull, review_id, f"@{MENTION} please rename the helper")
    github.calls.clear()

    _run_once(github)

    assert any(request.url.path == path for request in github.calls)
    unreadable = _requests(unavailable)
    assert len(unreadable) == 1
    assert unreadable[0]["id"] == unavailable_request["id"]
    assert unreadable[0]["cancelled_at"] is None
    assert unreadable[0]["status"] != "cancelled"
    cancelled = _requests(closed)
    assert cancelled[0]["cancelled_at"] is not None
    assert cancelled[0]["terminal_cause"] == "issue_cancelled"
    assert _mention_request_id(comment_id) in {row["id"] for row in _requests(mentioned)}
    assert _review_request_id(pull, review_id) in {row["id"] for row in _requests(reviewed)}
    del github.failures[path]
    github.close_issue(unavailable)

    _run_once(github)

    recovered = _requests(unavailable)
    assert recovered[0]["cancelled_at"] is not None
    assert recovered[0]["terminal_cause"] == "issue_cancelled"


def test_poll_retries_a_new_label_after_event_read_failure_without_blocking_other_intake(
    poll_factory: tuple[TestClient, PollGitHub],
) -> None:
    client, github = poll_factory
    mentioned, _mentioned_request = _admit_label(client, github)
    unavailable = github.plant_issue()
    healthy = github.plant_issue()
    path = f"/repos/{REPO}/issues/{unavailable}/events"
    github.failures[path] = 500
    comment_id = 73502
    github.add_issue_comment(mentioned, comment_id, f"@{MENTION} please revise the helper")

    _run_once(github)

    assert _requests(unavailable) == []
    healthy_rows = _requests(healthy)
    assert len(healthy_rows) == 1
    assert healthy_rows[0]["id"] == _label_request_id(healthy, github.issues[healthy].event_id)
    mentioned_rows = _requests(mentioned)
    assert _mention_request_id(comment_id) in {row["id"] for row in mentioned_rows}
    del github.failures[path]
    github.calls.clear()

    _run_once(github)

    listings = [request for request in github.calls if request.url.path == f"/repos/{REPO}/issues"]
    assert len(listings) == 1
    assert "if-none-match" not in listings[0].headers
    recovered = _requests(unavailable)
    assert len(recovered) == 1
    assert recovered[0]["id"] == _label_request_id(unavailable, github.issues[unavailable].event_id)
    assert [row["id"] for row in _requests(healthy)] == [row["id"] for row in healthy_rows]
    assert [row["id"] for row in _requests(mentioned)] == [row["id"] for row in mentioned_rows]


@pytest.mark.parametrize("lane", ["labeled", "stale"])
def test_poll_retries_permission_failure_after_events_and_continues_other_intake(
    poll_factory: tuple[TestClient, PollGitHub], lane: str
) -> None:
    client, github = poll_factory
    mentioned, _mentioned_request = _admit_label(client, github)
    reviewed, reviewed_request = _admit_label(client, github)
    if lane == "labeled":
        unavailable = github.plant_issue()
    else:
        unavailable, _unavailable_request = _admit_label(client, github)
        github.close_issue(unavailable)
    healthy = github.plant_issue()
    github.permission_failures.add(unavailable)
    comment_id, review_id = 73503, 74503
    github.add_issue_comment(mentioned, comment_id, f"@{MENTION} please revise the helper")
    pull = github.plant_pull()
    _own_pull_request(reviewed_request["work_item_id"], pull)
    _complete(client, reviewed_request["id"])
    github.add_review(pull, review_id, f"@{MENTION} please rename the helper")
    github.calls.clear()

    _run_once(github)

    assert unavailable in github.failed_permissions
    events_path = f"/repos/{REPO}/issues/{unavailable}/events"
    event_index = next(
        index for index, request in enumerate(github.calls) if request.url.path == events_path
    )
    assert any(
        request.url.path == f"/repos/{REPO}/collaborators/{SENDER}/permission"
        for request in github.calls[event_index + 1 :]
    )
    unavailable_rows = _requests(unavailable)
    if lane == "labeled":
        assert unavailable_rows == []
    else:
        assert len(unavailable_rows) == 1
        assert unavailable_rows[0]["cancelled_at"] is None
        assert unavailable_rows[0]["status"] != "cancelled"
    healthy_rows = _requests(healthy)
    assert len(healthy_rows) == 1
    assert healthy_rows[0]["id"] == _label_request_id(healthy, github.issues[healthy].event_id)
    mentioned_rows = _requests(mentioned)
    reviewed_rows = _requests(reviewed)
    assert _mention_request_id(comment_id) in {row["id"] for row in mentioned_rows}
    assert _review_request_id(pull, review_id) in {row["id"] for row in reviewed_rows}
    github.permission_failures.remove(unavailable)

    _run_once(github)
    _run_once(github)

    recovered = _requests(unavailable)
    assert len(recovered) == 1
    if lane == "labeled":
        assert recovered[0]["id"] == _label_request_id(
            unavailable, github.issues[unavailable].event_id
        )
    else:
        assert recovered[0]["cancelled_at"] is not None
        assert recovered[0]["terminal_cause"] == "issue_cancelled"
    assert [row["id"] for row in _requests(healthy)] == [row["id"] for row in healthy_rows]
    assert [row["id"] for row in _requests(mentioned)] == [row["id"] for row in mentioned_rows]
    assert [row["id"] for row in _requests(reviewed)] == [row["id"] for row in reviewed_rows]


def test_poll_prunes_persisted_etags_for_cancelled_issues_and_closed_lineages(
    poll_factory: tuple[TestClient, PollGitHub],
) -> None:
    client, github = poll_factory
    cancelled, _cancelled_request = _admit_label(client, github)
    retired, retired_request = _admit_label(client, github)
    healthy, healthy_request = _admit_label(client, github)
    retired_pull, healthy_pull = github.plant_pull(), github.plant_pull()
    retired_lineage = _own_pull_request(retired_request["work_item_id"], retired_pull)
    _own_pull_request(healthy_request["work_item_id"], healthy_pull)
    _complete(client, healthy_request["id"])
    _run_once(github)
    before = _rows(
        "SELECT etags FROM curie.factory_poll_cursors WHERE tracker_kind = 'github' "
        "AND tracker_host = 'github.com' AND tracker_scope_id = :scope "
        "AND scope_path = :path",
        {"scope": str(REPO_ID), "path": REPO},
    )
    assert len(before) == 1
    cancelled_key = f"issue:{cancelled}:{LABEL}"
    retired_key, healthy_key = f"reviews:{retired_pull}", f"reviews:{healthy_pull}"
    assert cancelled_key in before[0]["etags"]
    assert retired_key in before[0]["etags"]
    assert healthy_key in before[0]["etags"]
    github.close_issue(cancelled)
    github.pulls[retired_pull]["state"] = "closed"
    _execute(
        "UPDATE curie.thread_publication_lineages SET status = 'closed', "
        "version = version + 1 WHERE id = :id",
        {"id": retired_lineage},
    )
    comment_id, review_id = 73504, 74504
    github.add_issue_comment(healthy, comment_id, f"@{MENTION} please revise the helper")
    github.add_review(healthy_pull, review_id, f"@{MENTION} please rename the helper")
    github._etags["issue-comments"] = '"healthy-mention-after-etag-pruning"'
    github._etags["reviews"] = '"healthy-review-after-etag-pruning"'

    _run_once(github)
    _run_once(github)

    assert _requests(cancelled)[0]["cancelled_at"] is not None
    after = _rows(
        "SELECT etags FROM curie.factory_poll_cursors WHERE tracker_kind = 'github' "
        "AND tracker_host = 'github.com' AND tracker_scope_id = :scope "
        "AND scope_path = :path",
        {"scope": str(REPO_ID), "path": REPO},
    )
    assert len(after) == 1
    assert cancelled_key not in after[0]["etags"]
    assert retired_key not in after[0]["etags"]
    assert after[0]["etags"][healthy_key] == github._etags["reviews"]
    assert f"issue:{healthy}:{LABEL}" in after[0]["etags"]
    healthy_rows = _requests(healthy)
    assert len(healthy_rows) == 3
    assert _mention_request_id(comment_id) in {row["id"] for row in healthy_rows}
    assert _review_request_id(healthy_pull, review_id) in {row["id"] for row in healthy_rows}


def test_stale_issue_conditional_read_still_cancels_after_an_issue_changes(
    poll_factory: tuple[TestClient, PollGitHub],
) -> None:
    client, github = poll_factory
    number, _row = _admit_label(client, github)
    _run_once(github)
    body = github._issue_body(github.issues[number])
    etag = f'"{hashlib.sha256(json.dumps(body, sort_keys=True).encode()).hexdigest()}"'
    github.calls.clear()
    github.saw_304 = False

    _run_once(github)

    reads = [
        request for request in github.calls if request.url.path == f"/repos/{REPO}/issues/{number}"
    ]
    # Current authority and status title reads may use the same issue route.
    # The stale scan itself must make exactly one authenticated conditional read.
    conditional = [request for request in reads if "if-none-match" in request.headers]
    assert len(conditional) == 1
    assert conditional[0].headers.get("authorization") == "Bearer fixture-installation-token"
    assert conditional[0].headers.get("if-none-match") == etag
    assert github.saw_304
    assert _requests(number)[0]["cancelled_at"] is None
    github.close_issue(number)
    github.calls.clear()

    _run_once(github)

    reads = [
        request for request in github.calls if request.url.path == f"/repos/{REPO}/issues/{number}"
    ]
    conditional = [request for request in reads if "if-none-match" in request.headers]
    assert len(conditional) == 1
    assert conditional[0].headers.get("if-none-match") == etag
    rows = _requests(number)
    assert rows[0]["cancelled_at"] is not None
    assert rows[0]["terminal_cause"] == "issue_cancelled"


def test_stale_issue_cache_does_not_cross_a_configured_label_change(
    poll_factory: tuple[TestClient, PollGitHub], monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """A WorkItem keeps the label that admitted it (#4361 decision 10).

    After the tracker label changes, removing the old label still cancels the
    WorkItem it admitted, and the new label admits new issues.
    """

    client, github = poll_factory
    number, _row = _admit_label(client, github)
    _run_once(github)
    changed = f"{LABEL}-changed"
    _reconfigure(monkeypatch, tmp_path, label=changed)
    github.unlabel_issue(number)
    fresh = github.plant_issue(label=changed)
    github.calls.clear()

    _run_once(github)

    reads = [
        request for request in github.calls if request.url.path == f"/repos/{REPO}/issues/{number}"
    ]
    # The cache is keyed on the stored label, so the configured change does not
    # reset it; the conditional read still sees the removal.
    assert reads
    assert any("if-none-match" in request.headers for request in reads)
    cancelled = _requests(number)
    assert cancelled[0]["cancelled_at"] is not None
    assert _stored_labels(number) == [LABEL]
    admitted = _requests(fresh)
    assert len(admitted) == 1
    assert admitted[0]["cancelled_at"] is None
    assert _stored_labels(fresh) == [changed]


def _stored_labels(number: int) -> list[str | None]:
    rows = _rows(
        "SELECT trigger_label FROM curie.work_items "
        "WHERE tracker_scope_id = :repo AND tracker_issue_id = :number",
        {"repo": str(REPO_ID), "number": str(number)},
    )
    return [row["trigger_label"] for row in rows]


def test_poll_admits_the_app_slug_once_and_refuses_status_and_lookalike_comments(
    poll_factory: tuple[TestClient, PollGitHub],
) -> None:
    """``poll_once`` admits ``@<slug>`` and ``@<slug>[bot]`` through ``_admit_mentions``.

    The same comment on the next pass is not a second request. A factory status
    comment that carries the ask line, and a login that only starts with the
    slug, are not admitted.
    """

    from curie_api.factory_comment_text import marker_for
    from forge_fakes.github import APP_SLUG

    client, github = poll_factory
    number, _row = _admit_label(client, github)
    slug_id, bot_id, status_id, lookalike_id = 73201, 73202, 73203, 73204
    github.add_issue_comment(number, slug_id, f"@{APP_SLUG} please revise the helper")
    github.add_issue_comment(number, bot_id, f"@{APP_SLUG}[bot] please revise the helper")
    github.add_issue_comment(
        number,
        status_id,
        (
            f"Status: QUEUED\n{marker_for(uuid.uuid4())}\n"
            f"Ask the factory: mention @{APP_SLUG} on this pull request."
        ),
    )
    github.add_issue_comment(number, lookalike_id, f"@{APP_SLUG}-x please revise the helper")

    _run_once(github)

    ids = [row["id"] for row in _requests(number)]
    assert _mention_request_id(slug_id) in ids
    assert _mention_request_id(bot_id) in ids
    assert _mention_request_id(status_id) not in ids
    assert _mention_request_id(lookalike_id) not in ids
    assert len(ids) == 3
    assert ids.count(_mention_request_id(slug_id)) == 1

    # The stored ETag would answer 304 and skip the comments. A new ETag makes
    # the second poll return 200. The cursor's inclusive ``since`` is the newest
    # comment, so these four keep that timestamp and are listed again.
    newest = max(comment["updated_at"] for comment in github.comments.values())
    for comment_id in (slug_id, bot_id, status_id, lookalike_id):
        github.comments[comment_id]["created_at"] = newest
        github.comments[comment_id]["updated_at"] = newest
    github._etags["issue-comments"] = '"slug-comments-redelivered"'
    statuses: list[int] = []
    pages: list[list[dict[str, Any]]] = []
    original = github._page

    def _page(request: httpx.Request, family: str, items: list[Any]) -> httpx.Response:
        response = original(request, family, items)
        if family == "issue-comments":
            statuses.append(response.status_code)
            if response.status_code == 200:
                pages.append(response.json())
        return response

    github._page = _page  # type: ignore[method-assign]
    _run_once(github)

    assert statuses == [200]
    redelivered = {item["id"] for page in pages for item in page}
    assert {slug_id, bot_id, status_id, lookalike_id} <= redelivered
    assert [row["id"] for row in _requests(number)] == ids


def test_tracker_poll_admits_the_app_slug_once_and_refuses_status_and_lookalike_comments() -> None:
    """``GitHubTracker.poll_marked`` is the other poll, at ``_mention_notice``."""

    from curie_api.factory_comment_text import marker_for
    from curie_api.forges.github.comments import static_token
    from curie_api.forges.github.tracker import GitHubTracker
    from curie_api.forges.types import Disposition
    from forge_fakes.github import APP_SLUG, REPO, REPO_ID

    slug = APP_SLUG
    comments = [
        _poll_comment(73211, 12, f"@{slug} please revise the helper"),
        _poll_comment(73212, 12, f"@{slug}[bot] please revise the helper"),
        _poll_comment(
            73213,
            12,
            (
                f"Status: QUEUED\n{marker_for(uuid.uuid4())}\n"
                f"Ask the factory: mention @{slug} on this pull request."
            ),
        ),
        _poll_comment(73214, 12, f"@{slug}-x please revise the helper"),
    ]

    async def own_login() -> str:
        return f"{slug}[bot]"

    def handle(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path.endswith("/issues/events"):
            return httpx.Response(200, json=[])
        if path.endswith("/issues/comments"):
            listed = sorted(comments, key=lambda item: int(item["id"]), reverse=True)
            return httpx.Response(200, json=listed)
        return httpx.Response(404, json={"message": "Not Found"})

    async def poll() -> None:
        async with httpx.AsyncClient(transport=httpx.MockTransport(handle)) as client:
            tracker = GitHubTracker(
                client,
                api="https://api.github.com",
                html_base="https://github.com",
                repo_full_name=REPO,
                repository_id=REPO_ID,
                token=static_token("fixture-installation-token"),
                label=LABEL,
                mention=MENTION,
                app_id="51",
                own_login=own_login,
                page_size=10,
            )
            first = await tracker.poll_marked(None, running=(), answering=())
            admitted = [
                notice for notice in first.notices if notice.disposition is Disposition.MENTION
            ]
            assert {int(notice.event_id) for notice in admitted} == {73211, 73212}
            again = await tracker.poll_marked(first.cursor, running=(), answering=())
            repeated = [
                notice for notice in again.notices if notice.disposition is Disposition.MENTION
            ]
            assert repeated == []

    asyncio.run(poll())


def _poll_comment(comment_id: int, number: int, body: str) -> dict[str, Any]:
    return {
        "id": comment_id,
        "body": body,
        "user": {"id": SENDER_ID, "login": SENDER, "type": "User"},
        "created_at": "2026-11-16T12:00:00Z",
        "updated_at": "2026-11-16T12:00:00Z",
        "performed_via_github_app": None,
        "html_url": f"https://github.com/{REPO}/issues/{number}#issuecomment-{comment_id}",
        "issue_url": f"https://api.github.com/repos/{REPO}/issues/{number}",
    }


def test_poll_admits_a_mention_once(poll_factory: tuple[TestClient, PollGitHub]) -> None:
    client, github = poll_factory
    number, _row = _admit_label(client, github)
    comment_id = 73001
    body = f"@{MENTION} please revise the helper"
    github.add_issue_comment(number, comment_id, body)
    before = _delivery_ids()

    _run_once(github)

    rows = _requests(number)
    assert len(rows) == 2
    assert rows[1]["id"] == _mention_request_id(comment_id)
    assert rows[1]["status"] == "queued"
    assert _delivery_ids() == before

    _run_once(github)

    assert [row["id"] for row in _requests(number)] == [row["id"] for row in rows]


@pytest.mark.parametrize(
    ("commented", "statuses"),
    [(-20, ["waiting"]), (-5, ["waiting", "queued"])],
    ids=["before-the-label", "after-the-label"],
)
def test_poll_ignores_a_mention_from_before_the_label(
    poll_factory: tuple[TestClient, PollGitHub], commented: int, statuses: list[str]
) -> None:
    """One pass finds the label and the comment together: the run reads an older
    comment with the ticket, so it is no revision of that run."""

    client, github = poll_factory
    _run_once(github)
    number = github.plant_issue(age=timedelta(seconds=10))
    comment = github.add_issue_comment(number, 73011, f"@{MENTION} use the blue one")
    stamp = _iso(datetime.now(UTC) + timedelta(seconds=commented))
    comment["created_at"] = comment["updated_at"] = stamp
    github._etags["issues"] = '"factory-issues-changed"'
    github._etags["issue-comments"] = '"factory-issue-comments-changed"'

    _run_once(github)
    assert [row["status"] for row in _requests(number)] == statuses

    # A mention on the running work is still a revision.
    github.add_issue_comment(number, 73012, f"@{MENTION} and a red one")
    github._etags["issue-comments"] = '"factory-issue-comments-again"'
    _run_once(github)
    assert [row["status"] for row in _requests(number)] == [*statuses, "queued"]


@pytest.mark.parametrize("intake", ["poll", "webhook"])
@pytest.mark.parametrize("plain_request", [False, True], ids=["quoted-marker", "request-on-pr"])
def test_facts_marker_on_owned_pull_does_not_hide_feedback(
    poll_factory: tuple[TestClient, PollGitHub], intake: str, plain_request: bool
) -> None:
    from curie_api.factory_facts_schema import REQUEST_MARKER
    from test_factory_facts import request_body

    client, github = poll_factory
    number, first = _admit_label(client, github)
    pull = github.plant_pull()
    _own_pull_request(first["work_item_id"], pull)
    _complete(client, first["id"])
    body = (
        request_body(
            {"schema_version": 1, "trigger_label": LABEL, "executables": [], "services": []},
            f"@{MENTION}",
        )
        if plain_request
        else f"@{MENTION} please preserve this quoted marker: `{REQUEST_MARKER}`"
    )
    comment_id = 731510 + pull
    github.add_issue_comment(pull, comment_id, body)
    if intake == "poll":
        _run_once(github)
    else:
        payload = _comment_event(pull, body, comment_id)
        payload["issue"]["pull_request"] = {}
        payload["comment"] = github.comments[comment_id]
        response = _post(client, "issue_comment", payload)
        assert response.status_code == 200, response.text
        assert response.json()["status"] != "ignored"
    assert _feedback_request_id("issue_comment", comment_id) in {
        row["id"] for row in _requests(number)
    }
    assert _rows("SELECT * FROM curie.factory_facts_requests") == []


@pytest.mark.parametrize("status", [404, 410, 503])
def test_owed_facts_failure_does_not_block_mentions_reviews_or_cursor(
    poll_factory: tuple[TestClient, PollGitHub], status: int
) -> None:
    client, github = poll_factory
    mentioned, _ = _admit_label(client, github)
    reviewed, first = _admit_label(client, github)
    pull = github.plant_pull()
    _own_pull_request(first["work_item_id"], pull)
    _complete(client, first["id"])
    _execute(
        "INSERT INTO curie.factory_facts_requests "
        "(tracker_host,repository_id,issue_number,trigger_label,"
        "request_comment_id,digest,actor_id,state) "
        "VALUES ('github.com',:repo,900999,:label,79999999,:digest,:actor,'owed')",
        {
            "repo": str(REPO_ID),
            "label": LABEL,
            "digest": "sha256:" + "a" * 64,
            "actor": str(SENDER_ID),
        },
    )
    github.failures[f"/repos/{REPO}/issues/900999/comments"] = status
    mention_id, review_id = 731520 + pull, 731530 + pull
    github.add_issue_comment(mentioned, mention_id, f"@{MENTION} please revise the helper")
    github.add_issue_comment(pull, review_id, f"@{MENTION} please address this review")
    github._etags["issue-comments"] = '"owed-failure-other-comments"'
    _run_once(github)
    assert _mention_request_id(mention_id) in {row["id"] for row in _requests(mentioned)}
    assert _feedback_request_id("issue_comment", review_id) in {
        row["id"] for row in _requests(reviewed)
    }
    [cursor] = _rows("SELECT comments_since,etags FROM curie.factory_poll_cursors")
    assert cursor["comments_since"] is not None
    assert cursor["etags"]["issue-comments"] == github._etags["issue-comments"]
    owed = _rows("SELECT * FROM curie.factory_facts_requests")
    assert len(owed) == (1 if status == 503 else 0)


def test_failed_facts_observation_advances_applied_comments_and_retries_by_id(
    poll_factory: tuple[TestClient, PollGitHub],
) -> None:
    from test_factory_facts import request_body

    client, github = poll_factory
    mentioned, _ = _admit_label(client, github)
    reviewed, first = _admit_label(client, github)
    pull = github.plant_pull()
    _own_pull_request(first["work_item_id"], pull)
    _complete(client, first["id"])
    failed = github.plant_issue(label="other-label")
    github.permission_failures.add(failed)
    github.add_issue_comment(
        failed,
        73154,
        request_body(
            {
                "schema_version": 1,
                "trigger_label": LABEL,
                "executables": [],
                "services": [],
            }
        ),
    )
    github.add_issue_comment(mentioned, 73155, f"@{MENTION} please revise the helper")
    github.add_issue_comment(pull, 73156, f"@{MENTION} please address this review")
    github._etags["issue-comments"] = '"mixed-facts-and-feedback"'
    _run_once(github)
    before = [_requests(mentioned), _requests(reviewed)]
    assert len(before[0]) == len(before[1]) == 2
    [cursor] = _rows("SELECT comments_since,etags FROM curie.factory_poll_cursors")
    assert cursor["comments_since"] is not None
    assert cursor["etags"]["issue-comments"] == github._etags["issue-comments"]
    assert cursor["etags"]["facts-retry:73154"] == "pending"
    assert _rows("SELECT * FROM curie.factory_facts_requests") == []
    github.permission_failures.clear()
    _run_once(github)
    assert [_requests(mentioned), _requests(reviewed)] == before
    [record] = _rows("SELECT state FROM curie.factory_facts_requests")
    assert record["state"] == "answered"
    pages = [r for r in github.calls if r.url.path.endswith("/issues/comments")]
    assert pages[-1].headers["if-none-match"] == github._etags["issue-comments"]


def test_poll_admits_review_feedback_once(
    poll_factory: tuple[TestClient, PollGitHub],
) -> None:
    client, github = poll_factory
    number, first = _admit_label(client, github)
    pull = github.plant_pull()
    _own_pull_request(first["work_item_id"], pull)
    _complete(client, first["id"])
    comment_body = f"@{MENTION} please rename the helper"
    review_body = f"@{MENTION} please rename the helper before merge"
    comment_id = 73101
    review_id = 74101
    github.add_review_comment(pull, comment_id, comment_body)
    github.add_review(pull, review_id, review_body)

    _run_once(github)

    rows = _requests(number)
    assert len(rows) == 3
    found = {row["id"] for row in rows}
    # The inline comment's own review and the separate review: one request each.
    assert _review_request_id(pull, comment_id + 500000) in found
    assert _review_request_id(pull, review_id) in found
    assert _requests(pull) == []

    _run_once(github)

    assert [row["id"] for row in _requests(number)] == [row["id"] for row in rows]


def _hand_to_jira(work_item_id: uuid.UUID) -> None:
    """Rewrite a WorkItem and its pull request lineage as a Jira issue whose
    code host is the GitHub repository: the rows a Jira admission writes. The
    identity trigger guards these columns, so it is off for this one
    transaction."""

    issue_id = "10042"

    async def go() -> None:
        engine = create_async_engine(get_settings().database_url)
        try:
            async with engine.begin() as conn:
                await conn.execute(text("SET LOCAL session_replication_role = replica"))
                await conn.execute(
                    text(
                        "UPDATE curie.work_items SET tracker_kind = 'jira_cloud', "
                        "tracker_host = :site, tracker_scope_id = :cloud, "
                        "tracker_issue_id = :issue, tracker_display_key = 'PROJ-42', "
                        "conversation_id = :conversation WHERE id = :id"
                    ),
                    {
                        "site": jira_fake.SITE_HOST,
                        "cloud": jira_fake.CLOUD_ID,
                        "issue": issue_id,
                        "conversation": route_thread_key(
                            "jira", None, jira_fake.BINDING_NAME, f"issue-{issue_id}"
                        ),
                        "id": work_item_id,
                    },
                )
                await conn.execute(
                    text(
                        "UPDATE curie.thread_publication_lineages l "
                        "SET conversation_id = w.conversation_id FROM curie.work_items w "
                        "WHERE w.id = :id AND l.id = w.publication_lineage_id"
                    ),
                    {"id": work_item_id},
                )
        finally:
            await engine.dispose()

    asyncio.run(go())


def _make_feedback_only(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    """The agent's surface is the Jira binding, not the GitHub repository: no
    GitHub surface serves it, so the poll pass walks it for another tracker's
    pull requests (#4358 plan D10) with serves False and feedback True."""

    _execute(
        "UPDATE curie.agent_channels SET kind = 'jira', address = :binding WHERE kind = 'github'",
        {"binding": jira_fake.BINDING_NAME},
    )
    document = forges_document(api_url=get_settings().github_api_url)
    jira = jira_fake.jira_document()
    document["trackers"].extend(jira["trackers"])
    document["bindings"].extend(jira["bindings"])
    monkeypatch.setenv("CURIE_FORGES", forges_env_json(document, tmp_path / "forges"))
    get_settings.cache_clear()


def _work_item_requests(work_item_id: uuid.UUID) -> list[uuid.UUID]:
    rows = _rows(
        "SELECT id FROM curie.execution_requests WHERE work_item_id = :id ORDER BY sequence",
        {"id": work_item_id},
    )
    return [row["id"] for row in rows]


def _jira_owned_pull(client: TestClient, github: PollGitHub) -> tuple[uuid.UUID, int]:
    _number, first = _admit_label(client, github)
    pull = github.plant_pull()
    _own_pull_request(first["work_item_id"], pull)
    _complete(client, first["id"])
    _hand_to_jira(first["work_item_id"])
    return first["work_item_id"], pull


def test_poll_feedback_only_conversation_comment_admits_one_revision(
    poll_factory: tuple[TestClient, PollGitHub],
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """A plain conversation comment on a Jira-owned pull request admits a
    revision, as a review body on it does (#4910)."""

    client, github = poll_factory
    work_item_id, pull = _jira_owned_pull(client, github)
    _make_feedback_only(monkeypatch, tmp_path)
    before = _work_item_requests(work_item_id)
    comment_id = 73201
    github.add_issue_comment(pull, comment_id, f"@{MENTION} please rename the helper")

    _run_once(github)

    after = _work_item_requests(work_item_id)
    assert after[: len(before)] == before
    assert after[len(before) :] == [_feedback_request_id("issue_comment", comment_id)]

    _run_once(github)

    assert _work_item_requests(work_item_id) == after


def test_poll_feedback_only_issue_mention_does_not_admit(
    poll_factory: tuple[TestClient, PollGitHub],
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """A repository walked for feedback only admits no issue intake: a mention
    on a GitHub factory issue there is not read as a notice (#4910)."""

    client, github = poll_factory
    _jira_owned_pull(client, github)
    # A GitHub factory issue still open in the repository: its number is one
    # the mention branch would match.
    number, row = _admit_label(client, github)
    _complete(client, row["id"])
    _make_feedback_only(monkeypatch, tmp_path)
    before = [found["id"] for found in _requests(number)]
    comment_id = 73211
    github.add_issue_comment(number, comment_id, f"@{MENTION} please revise the helper")
    github.calls.clear()

    _run_once(github)

    assert [found["id"] for found in _requests(number)] == before
    # The listing is read, but the mention is never verified: no read of the
    # comment and no permission read for its author.
    paths = [request.url.path for request in github.calls]
    assert f"/repos/{REPO}/issues/comments" in paths
    assert f"/repos/{REPO}/issues/comments/{comment_id}" not in paths
    assert f"/repos/{REPO}/collaborators/{SENDER}/permission" not in paths


def test_webhook_of_a_polled_label_stays_one_request(
    poll_factory: tuple[TestClient, PollGitHub],
) -> None:
    client, github = poll_factory
    number = github.plant_issue()
    _run_once(github)
    rows = _requests(number)
    assert len(rows) == 1
    assert rows[0]["id"] == _label_request_id(number, github.issues[number].event_id)
    assert _delivery_ids() == set()
    payload = _issue_event("labeled", number, label={"name": LABEL})
    delivery = str(uuid.uuid4())

    response = _post(client, "issues", payload, delivery=delivery)

    assert response.status_code == 200, response.text
    assert [row["id"] for row in _requests(number)] == [rows[0]["id"]]
    _assert_receipt(delivery, payload, "issues")
    assert _delivery_ids() == {uuid.UUID(delivery)}


def test_webhook_of_a_polled_mention_stays_one_revision(
    poll_factory: tuple[TestClient, PollGitHub],
) -> None:
    client, github = poll_factory
    number, _row = _admit_label(client, github)
    comment_id = 73011
    body = f"@{MENTION} please revise the helper"
    github.add_issue_comment(number, comment_id, body)
    _run_once(github)
    rows = _requests(number)
    assert len(rows) == 2
    assert rows[1]["id"] == _mention_request_id(comment_id)
    before = _delivery_ids()
    payload = _comment_event(number, body, comment_id)
    delivery = str(uuid.uuid4())

    response = _post(client, "issue_comment", payload, delivery=delivery)

    assert response.status_code == 200, response.text
    assert len(_requests(number)) == 2
    assert _delivery_ids() == before | {uuid.UUID(delivery)}
    _assert_receipt(delivery, payload, "issue_comment")


def test_webhook_of_a_polled_review_stays_one_request(
    poll_factory: tuple[TestClient, PollGitHub],
) -> None:
    client, github = poll_factory
    number, first = _admit_label(client, github)
    pull = github.plant_pull()
    _own_pull_request(first["work_item_id"], pull)
    _complete(client, first["id"])
    review_id = 74111
    review = github.add_review(pull, review_id, f"@{MENTION} please rename the helper")
    _run_once(github)
    assert _review_request_id(pull, review_id) in {row["id"] for row in _requests(number)}
    count = len(_requests(number))
    before = _delivery_ids()
    payload = {
        "action": "submitted",
        "installation": {"id": INSTALLATION_ID},
        "repository": {"id": REPO_ID, "full_name": REPO},
        "sender": _user(),
        "pull_request": github.pulls[pull],
        "review": _public_review(review),
    }
    delivery = str(uuid.uuid4())

    response = _post(client, "pull_request_review", payload, delivery=delivery)

    assert response.status_code == 200, response.text
    assert len(_requests(number)) == count
    assert _delivery_ids() == before | {uuid.UUID(delivery)}
    _assert_receipt(delivery, payload, "pull_request_review")


def test_webhook_label_then_poll_does_not_add_a_request(
    poll_factory: tuple[TestClient, PollGitHub],
) -> None:
    client, github = poll_factory
    number = github.plant_issue()
    payload = _issue_event("labeled", number, label={"name": LABEL})
    delivery = str(uuid.uuid4())

    response = _post(client, "issues", payload, delivery=delivery)

    assert response.status_code == 200, response.text
    rows = _requests(number)
    assert len(rows) == 1
    assert rows[0]["id"] == _label_request_id(number, github.issues[number].event_id)
    _assert_receipt(delivery, payload, "issues")

    _run_once(github)

    assert [row["id"] for row in _requests(number)] == [rows[0]["id"]]


def test_second_poll_sends_a_conditional_request(
    poll_factory: tuple[TestClient, PollGitHub],
) -> None:
    _client, github = poll_factory
    number = github.plant_issue()

    _run_once(github)

    assert len(_requests(number)) == 1
    github.calls.clear()
    github.saw_304 = False

    _run_once(github)

    issue_listings = [
        request for request in github.calls if request.url.path == f"/repos/{REPO}/issues"
    ]
    assert len(issue_listings) == 1
    assert issue_listings[0].headers.get("if-none-match") == github._etags["issues"]
    assert github.saw_304
    assert len(_requests(number)) == 1


def test_locked_poll_makes_no_github_request(
    poll_factory: tuple[TestClient, PollGitHub],
) -> None:
    _client, github = poll_factory
    github.plant_issue()
    held = threading.Event()
    release = threading.Event()
    errors: list[BaseException] = []

    def hold() -> None:
        async def inner() -> None:
            url = make_url(get_settings().database_url).set(drivername="postgresql")
            connection = await asyncpg.connect(url.render_as_string(hide_password=False))
            try:
                locked = await connection.fetchval(
                    "SELECT pg_try_advisory_lock($1, $2)", *_POLL_LOCK
                )
                if locked is not True:
                    raise RuntimeError("poll lock was not acquired")
                held.set()
                while not release.wait(0.1):
                    pass
                await connection.execute("SELECT pg_advisory_unlock($1, $2)", *_POLL_LOCK)
            finally:
                await connection.close()

        try:
            asyncio.run(inner())
        except BaseException as exc:  # noqa: BLE001 - existing broad catch retained
            errors.append(exc)
            held.set()

    holder = threading.Thread(target=hold)
    holder.start()
    assert held.wait(10)
    try:
        if errors:
            raise errors[0]
        github.calls.clear()
        outcome: list[BaseException] = []

        def once() -> None:
            try:
                _run_once(github)
            except BaseException as exc:  # noqa: BLE001 - existing broad catch retained
                outcome.append(exc)

        runner = threading.Thread(target=once)
        runner.start()
        runner.join(20)
        assert not runner.is_alive(), "run_once blocked while the poll lock was held"
        if outcome:
            raise outcome[0]
        assert github.calls == []
    finally:
        release.set()
        holder.join(10)
        if errors:
            raise errors[0]


def test_webhook_mode_does_not_admit_inside_the_grace_period(
    webhook_factory: tuple[TestClient, PollGitHub],
) -> None:
    _client, github = webhook_factory
    number = github.plant_issue(age=timedelta(seconds=5))

    _run_once(github)

    assert any(request.url.path == f"/repos/{REPO}/issues" for request in github.calls)
    assert _requests(number) == []


def _prod_settings(**overrides: Any) -> Settings:
    values: dict[str, Any] = {
        "environment": "prod",
        "api_key": "a-real-key",
        "approval_chat_attester_secret": "a-real-chat-attester-secret",
        "internal_worker_token": "a-real-worker-token",
        "github_webhook_secret": "",
        "factory_enabled": True,
        "forges": forges_document(label=LABEL, mention=MENTION),
        "github_review_ingress_enabled": False,
        "github_app_id": "51",
        "github_app_private_key": "example-private-key",
        "github_repo_allowlist": ("acme-corp/*",),
        "factory_intake": "poll",
    }
    values.update(overrides)
    return Settings(_env_file=None, **values)


def test_prod_poll_intake_boots_with_an_empty_webhook_secret() -> None:
    settings = _prod_settings()

    assert settings.factory_enabled is True
    assert settings.github_webhook_secret == ""
    assert settings.github_review_ingress_enabled is False


def test_prod_webhook_intake_refuses_an_empty_webhook_secret() -> None:
    with pytest.raises(ValueError, match="GITHUB_WEBHOOK_SECRET"):
        _prod_settings(factory_intake="webhook")


def test_poll_intake_with_review_ingress_still_requires_a_webhook_secret() -> None:
    with pytest.raises(ValueError, match="GITHUB_WEBHOOK_SECRET"):
        _prod_settings(github_review_ingress_enabled=True)


def _signed_webhook(client: TestClient, secret: str) -> httpx.Response:
    body = b'{"action":"labeled"}'
    signature = "sha256=" + hmac.new(secret.encode(), body, hashlib.sha256).hexdigest()
    return client.post(
        "/github/webhook",
        content=body,
        headers={
            "X-GitHub-Delivery": str(uuid.uuid4()),
            "X-GitHub-Event": "issues",
            "X-Hub-Signature-256": signature,
            "Content-Type": "application/json",
        },
    )


def test_empty_webhook_secret_rejects_its_own_hmac(
    monkeypatch: pytest.MonkeyPatch, clean_db: None, valkey: object
) -> None:
    monkeypatch.setenv("ENVIRONMENT", "dev")
    monkeypatch.setenv("FACTORY_ENABLED", "false")
    monkeypatch.setenv("GITHUB_REVIEW_INGRESS_ENABLED", "false")
    monkeypatch.setenv("GITHUB_WEBHOOK_SECRET", "")
    monkeypatch.setenv("CURIE_WORK_ITEM_RECONCILER_ENABLED", "false")
    monkeypatch.setenv("RESUME_RECONCILER_ENABLED", "false")
    monkeypatch.setenv("APPROVAL_SWEEP_INTERVAL_S", "0")
    monkeypatch.setenv("DEAD_LETTER_WATCH_INTERVAL_S", "0")
    get_settings.cache_clear()
    try:
        with TestClient(create_app()) as client:
            response = _signed_webhook(client, "")
    finally:
        get_settings.cache_clear()

    assert response.status_code == 401, response.text


def test_configured_webhook_secret_accepts_a_valid_signature(
    monkeypatch: pytest.MonkeyPatch, clean_db: None, valkey: object
) -> None:
    monkeypatch.setenv("ENVIRONMENT", "dev")
    monkeypatch.setenv("FACTORY_ENABLED", "false")
    monkeypatch.setenv("GITHUB_REVIEW_INGRESS_ENABLED", "false")
    monkeypatch.setenv("GITHUB_WEBHOOK_SECRET", "example-factory-hmac-secret")
    monkeypatch.setenv("CURIE_WORK_ITEM_RECONCILER_ENABLED", "false")
    monkeypatch.setenv("RESUME_RECONCILER_ENABLED", "false")
    monkeypatch.setenv("APPROVAL_SWEEP_INTERVAL_S", "0")
    monkeypatch.setenv("DEAD_LETTER_WATCH_INTERVAL_S", "0")
    get_settings.cache_clear()
    try:
        with TestClient(create_app()) as client:
            response = _signed_webhook(client, "example-factory-hmac-secret")
    finally:
        get_settings.cache_clear()

    assert response.status_code == 200, response.text
    assert response.json()["status"] == "ignored"


# Attribution shapes and provider references are shared with label_actor tests
# in test_github_factory_ingress.py, including the observed #5510 and #4485 events.
@pytest.mark.parametrize("app", [None, {"id": 52}])
def test_label_actor_admission(
    poll_factory: tuple[TestClient, PollGitHub], app: dict[str, Any] | None
) -> None:
    _client, github = poll_factory
    github.label_app = app
    number = github.plant_issue()
    _run_once(github)
    _run_once(github)
    assert [r["requester"] for r in _requests(number)] == [f"github:{SENDER_ID}:{SENDER}"]


@pytest.mark.parametrize("permission", LABEL_ACTOR_PERMISSIONS)
def test_label_actor_permission(
    poll_factory: tuple[TestClient, PollGitHub], permission: str
) -> None:
    _client, github = poll_factory
    github.label_app = {"id": 52}
    github.permission = "write" if permission == "maintain" else permission
    github.role_name = permission
    number = github.plant_issue()
    _run_once(github)
    assert len(_requests(number)) == int(permission in {"write", "maintain", "admin"})


def test_label_actor_permission_retry(poll_factory: tuple[TestClient, PollGitHub]) -> None:
    _client, github = poll_factory
    github.label_app = {"id": 52}
    number = github.plant_issue()
    github.permission_failures.add(number)
    _run_once(github)
    assert _requests(number) == []
    github.permission_failures.clear()
    _run_once(github)
    assert len(_requests(number)) == 1


@pytest.mark.parametrize("actor,app,reason", LABEL_ACTOR_REFUSALS, ids=LABEL_ACTOR_REFUSAL_IDS)
def test_label_actor_own_app_bot_or_unverifiable(
    poll_factory: tuple[TestClient, PollGitHub],
    actor: Any,
    app: Any,
    reason: str,
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level("INFO", logger="curie_api.factory_poll_intake")
    _client, github = poll_factory
    github.label_actor, github.label_app = actor, app
    number = github.plant_issue()
    _run_once(github)
    assert _requests(number) == []
    assert (REPO, number, reason) in [
        record.args for record in caplog.records if record.name == "curie_api.factory_poll_intake"
    ]
    github.label_actor, github.label_app = _user(), {"id": 52}
    # A new observation with a usable person must still make progress.
    github._etags["issues"] = '"reapplied"'
    github.issues[number].event_id += 1
    _run_once(github)
    assert len(_requests(number)) == 1


def test_label_actor_permission_identity_mismatch(
    poll_factory: tuple[TestClient, PollGitHub],
) -> None:
    _client, github = poll_factory
    github.label_app, github.permission_user_id = {"id": 52}, SENDER_ID + 1
    number = github.plant_issue()
    _run_once(github)
    assert _requests(number) == []
    github.permission_user_id = SENDER_ID
    github._etags["issues"] = '"permission-fixed"'
    github.issues[number].event_id += 1
    _run_once(github)
    assert len(_requests(number)) == 1


def test_label_actor_reader_preserves_app_review_refusal(
    poll_factory: tuple[TestClient, PollGitHub],
) -> None:
    client, github = poll_factory
    number, first = _admit_label(client, github)
    pull = github.plant_pull()
    _own_pull_request(first["work_item_id"], pull)
    _complete(client, first["id"])
    comment = github.add_issue_comment(pull, 73991, f"@{MENTION} revise this")
    comment["performed_via_github_app"] = {"id": 52}
    _run_once(github)
    assert len(_requests(number)) == 1
    github.add_issue_comment(pull, 73992, f"@{MENTION} revise this")
    github._etags["issue-comments"] = '"human-comment"'
    _run_once(github)
    assert len(_requests(number)) == 2


@pytest.mark.parametrize("via", ["invalid", [], {}, {"id": "52"}, {"id": True}, {"id": 52.0}])
def test_label_actor_reader_refuses_malformed_app(via: Any) -> None:
    with pytest.raises(FeedbackIgnored) as refused:
        label_actor({"actor": _user(), "performed_via_github_app": via}, app_id="51")
    assert refused.value.code == "actor_unverifiable"


@pytest.mark.parametrize("via", [None, {"id": 52}])
def test_label_actor_reader_accepts_direct_or_other_app(via: Any) -> None:
    assert label_actor({"actor": _user(), "performed_via_github_app": via}, app_id="51") == (
        SENDER_ID,
        SENDER,
    )


@pytest.mark.parametrize("write_status", [201, 403, 503])
def test_cadence_status_answer_terminal_refusal_and_transient_retry(
    poll_factory: tuple[TestClient, PollGitHub],
    monkeypatch: pytest.MonkeyPatch,
    write_status: int,
) -> None:
    from curie_api.factory_poll_intake import Cadence, IntakeClock

    _client, github = poll_factory
    number = github.plant_issue()
    original = PollGitHub.handle

    def handle(self: PollGitHub, request: httpx.Request) -> httpx.Response:
        if (
            request.method == "POST"
            and request.url.path == f"/repos/{REPO}/issues/{number}/comments"
            and write_status != 201
        ):
            return httpx.Response(write_status, json={"message": "Fixture write failure"})
        return original(self, request)

    monkeypatch.setattr(PollGitHub, "handle", handle)

    async def observe() -> list[tuple[dict[str, Any], dict[str, float]]]:
        engine = create_async_engine(get_settings().database_url)
        maker = async_sessionmaker(engine, expire_on_commit=False)
        now = 10.0

        async def wait(delay: float) -> None:
            raise AssertionError("poll_once must not wait for its timer")

        cadence = Cadence(IntakeClock(lambda: now, wait), 45, last_clean={REPO: 0.0})
        snapshots = []
        try:
            async with httpx.AsyncClient() as http:
                for instant in (10.0, 80.0):
                    now = instant
                    await poll_once(maker, get_settings(), http, cadence=cadence)
                    async with maker() as session:
                        etags = await session.scalar(
                            text("SELECT etags FROM curie.factory_poll_cursors")
                        )
                    snapshots.append((dict(etags), dict(cadence.last_clean)))
        finally:
            await engine.dispose()
        return snapshots

    first, second = asyncio.run(observe())
    [status] = _rows("SELECT posted_at,refused_at FROM curie.factory_terminal_notices")
    assert (status["posted_at"] is not None) == (write_status == 201)
    assert (status["refused_at"] is not None) == (write_status == 403)
    for (etags, last_clean), instant in zip((first, second), (10.0, 80.0), strict=True):
        if write_status == 503:
            assert f"issues:{LABEL}" not in etags
            assert last_clean[REPO] == 0.0
        else:
            assert etags[f"issues:{LABEL}"] == github._etags["issues"]
            assert last_clean[REPO] == instant
    assert len(_requests(number)) == 1


# --- normalized tracker selections (ADR 0312, #6380) -----------------------------------


def _occurrences(number: int) -> list[dict[str, Any]]:
    return _rows(
        "SELECT * FROM curie.signal_occurrences "
        "WHERE signal_key = 'tracker.issue_selected' AND source_system_kind = 'github' "
        "AND resource_native_id = :repo AND subject_native_id = :number "
        "ORDER BY created_at, id",
        {"repo": str(REPO_ID), "number": str(number)},
    )


def test_poll_and_webhook_share_one_selection_occurrence_across_replay(
    poll_factory: tuple[TestClient, PollGitHub],
) -> None:
    from curie_api.signal_occurrences import tracker_issue_logical_work_key

    client, github = poll_factory
    number = github.plant_issue()

    _run_once(github)

    [occurrence] = _occurrences(number)
    event_id = github.issues[number].event_id
    assert occurrence["provider_event_id"] == str(event_id)
    assert occurrence["sub_result_key"] == ""
    assert occurrence["schema_version"] == "1"
    assert occurrence["state"] == "selected"
    assert occurrence["logical_work_key"] == tracker_issue_logical_work_key(
        kind="github",
        host="github.com",
        scope_id=str(REPO_ID),
        issue_id=str(number),
    )
    assert occurrence["envelope"]["label"] == LABEL
    assert "do not store this issue body" not in json.dumps(occurrence, default=str)
    assert [row["id"] for row in _requests(number)] == [
        _label_request_id(number, event_id)
    ]

    _run_once(github)
    assert [row["id"] for row in _occurrences(number)] == [occurrence["id"]]
    assert len(_requests(number)) == 1

    # The webhook of the same canonical timeline event replays through the
    # occurrence fence and keeps the original request identity.
    payload = _issue_event("labeled", number, label={"name": LABEL})
    response = _post(client, "issues", payload, delivery=str(uuid.uuid4()))
    assert response.status_code == 200, response.text
    assert [row["id"] for row in _occurrences(number)] == [occurrence["id"]]
    assert [row["id"] for row in _requests(number)] == [
        _label_request_id(number, event_id)
    ]


def test_refused_label_actor_writes_no_selection_occurrence(
    poll_factory: tuple[TestClient, PollGitHub],
) -> None:
    _client, github = poll_factory
    github.label_app = {"id": 51}
    number = github.plant_issue()

    _run_once(github)

    assert _requests(number) == []
    assert _occurrences(number) == []


def test_content_edit_keeps_the_occurrence_and_relabel_creates_a_new_one(
    poll_factory: tuple[TestClient, PollGitHub],
) -> None:
    _client, github = poll_factory
    number = github.plant_issue()
    _run_once(github)
    [first] = _occurrences(number)
    [first_request] = _requests(number)
    first_event = github.issues[number].event_id

    # A title/body edit after admission returns changed issue content while
    # keeping the same canonical label event and the same occurrence/WorkItem.
    github.issues[number].title = "Widget parser drops the last field (edited)"
    github.issues[number].body = "Parsing an edited issue body yields two fields."
    github._etags["issues"] = '"edited-content"'
    github._etags["events"] = '"edited-events"'
    _run_once(github)
    edited_body = github._issue_body(github.issues[number])
    assert edited_body["title"] == "Widget parser drops the last field (edited)"
    assert edited_body["body"] == "Parsing an edited issue body yields two fields."
    assert github.issues[number].event_id == first_event
    assert [row["id"] for row in _occurrences(number)] == [first["id"]]
    assert _requests(number) == [first_request]

    # Remove then re-add the trigger label: a new canonical label event.
    github.unlabel_issue(number)
    github._etags["issues"] = '"unlabeled"'
    github._etags["events"] = '"unlabeled-events"'
    _run_once(github)
    assert _requests(number)[0]["cancelled_at"] is not None

    github.issues[number].labeled = True
    github.issues[number].unlabeled_event_id = None
    github.issues[number].labeled_at = datetime.now(UTC)
    github.issues[number].event_id = first_event + 1
    github._etags["issues"] = '"relabeled"'
    github._etags["events"] = '"relabeled-events"'
    _run_once(github)

    occurrences = _occurrences(number)
    assert {row["provider_event_id"] for row in occurrences} == {
        str(first_event),
        str(first_event + 1),
    }
    assert len(occurrences) == 2


def _clear_occurrences(number: int) -> None:
    async def clear() -> None:
        engine = create_async_engine(get_settings().database_url)
        try:
            async with engine.begin() as connection:
                await connection.execute(
                    text(
                        "DELETE FROM curie.signal_occurrences "
                        "WHERE subject_native_id = :number"
                    ),
                    {"number": str(number)},
                )
        finally:
            await engine.dispose()

    asyncio.run(clear())


def _base_selection(number: int) -> dict[str, Any]:
    [row] = _rows(
        "SELECT base_selection_fingerprint, version FROM curie.work_items "
        "WHERE tracker_scope_id = :repo AND tracker_issue_id = :number",
        {"repo": str(REPO_ID), "number": str(number)},
    )
    return row


def test_base_label_provider_feedback_failure_keeps_committed_reconcile_and_occurrence(
    poll_factory: tuple[TestClient, PollGitHub],
) -> None:
    _client, github = poll_factory
    number = github.plant_issue()
    _run_once(github)
    event_id = github.issues[number].event_id
    before = _base_selection(number)
    _clear_occurrences(number)

    # A real base-selection refusal commits its fingerprint and version before
    # posting feedback. The provider feedback write then fails.
    github.issues[number].base_labels = ("base:missing",)
    github._etags["issues"] = '"base-feedback-failure"'
    github._etags["events"] = '"base-feedback-failure-events"'
    github.failures[f"/repos/{REPO}/issues/{number}/comments"] = 503

    _run_once(github)

    after = _base_selection(number)
    assert after["base_selection_fingerprint"] != before["base_selection_fingerprint"]
    assert after["version"] > before["version"]
    [occurrence] = _occurrences(number)
    assert occurrence["provider_event_id"] == str(event_id)
    assert len(_requests(number)) == 1


def test_missing_binding_refusal_precedes_provider_permission_read(
    poll_factory: tuple[TestClient, PollGitHub],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from curie_api import github_factory

    _client, github = poll_factory
    number = github.plant_issue()

    async def no_bindings(*args: Any, **kwargs: Any) -> dict[str, Any]:
        return {}

    monkeypatch.setattr(github_factory, "bound_labels", no_bindings)
    github.failures[f"/repos/{REPO}/collaborators/{SENDER}/permission"] = 503

    _run_once(github)

    assert _requests(number) == []
    assert not any(
        "/collaborators/" in request.url.path for request in github.calls
    )


def test_webhook_first_records_canonical_occurrence_and_poll_preserves_it(
    poll_factory: tuple[TestClient, PollGitHub],
) -> None:
    client, github = poll_factory
    number = github.plant_issue()
    event_id = github.issues[number].event_id
    payload = _issue_event("labeled", number, label={"name": LABEL})
    delivery = str(uuid.uuid4())

    response = _post(client, "issues", payload, delivery=delivery)

    assert response.status_code == 200, response.text
    [occurrence] = _occurrences(number)
    assert occurrence["provider_event_id"] == str(event_id)
    assert [row["id"] for row in _requests(number)] == [
        _label_request_id(number, event_id)
    ]

    _run_once(github)

    [preserved] = _occurrences(number)
    assert preserved["id"] == occurrence["id"]
    assert preserved["provider_event_id"] == str(event_id)
    assert [row["id"] for row in _requests(number)] == [
        _label_request_id(number, event_id)
    ]


def test_backfill_transient_failure_retries_without_an_issue_edit(
    poll_factory: tuple[TestClient, PollGitHub],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _client, github = poll_factory
    number = github.plant_issue()
    _run_once(github)
    [first] = _occurrences(number)
    event_id = github.issues[number].event_id
    _clear_occurrences(number)
    [before_cursor] = _rows("SELECT etags FROM curie.factory_poll_cursors")
    before_etag = before_cursor["etags"][f"issues:{LABEL}"]

    original = github.handle

    def permission_unavailable(request: httpx.Request) -> httpx.Response:
        if request.url.path == f"/repos/{REPO}/collaborators/{SENDER}/permission":
            return httpx.Response(503, json={"message": "Permission unavailable"})
        return original(request)

    monkeypatch.setattr(github, "handle", permission_unavailable)
    github._etags["issues"] = '"backfill-retry"'
    github._etags["events"] = '"backfill-retry-events"'
    _run_once(github)

    assert _occurrences(number) == []
    assert [row["id"] for row in _requests(number)] == [
        _label_request_id(number, event_id)
    ]
    [after_failed] = _rows("SELECT etags FROM curie.factory_poll_cursors")
    assert after_failed["etags"][f"issues:{LABEL}"] == before_etag
    assert after_failed["etags"][f"issues:{LABEL}"] != github._etags["issues"]

    # No issue edit: the failed backfill kept the listing uncached, so the next
    # poll retries the same unchanged canonical event.
    monkeypatch.setattr(github, "handle", original)
    _run_once(github)

    [recovered] = _occurrences(number)
    assert recovered["provider_event_id"] == str(event_id)
    assert recovered["id"] != first["id"]
    assert [row["id"] for row in _requests(number)] == [
        _label_request_id(number, event_id)
    ]


def test_backfill_shares_one_permission_read_across_answered_issues_for_one_actor(
    poll_factory: tuple[TestClient, PollGitHub],
) -> None:
    _client, github = poll_factory
    first = github.plant_issue()
    second = github.plant_issue()
    _run_once(github)
    event_ids = {number: github.issues[number].event_id for number in (first, second)}
    first_request = _requests(first)
    second_request = _requests(second)

    _clear_occurrences(first)
    _clear_occurrences(second)
    github.calls.clear()
    github._etags["issues"] = '"shared-backfill"'
    github._etags["events"] = '"shared-backfill-events"'
    _run_once(github)

    permission_reads = [
        request
        for request in github.calls
        if request.url.path == f"/repos/{REPO}/collaborators/{SENDER}/permission"
    ]
    assert len(permission_reads) == 1
    for number in (first, second):
        [occurrence] = _occurrences(number)
        assert occurrence["provider_event_id"] == str(event_ids[number])
    assert _requests(first) == first_request
    assert _requests(second) == second_request


def test_backfill_shares_failed_permission_read_and_retries_next_pass(
    poll_factory: tuple[TestClient, PollGitHub],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _client, github = poll_factory
    first = github.plant_issue()
    second = github.plant_issue()
    _run_once(github)
    event_ids = {number: github.issues[number].event_id for number in (first, second)}
    _clear_occurrences(first)
    _clear_occurrences(second)
    [before_cursor] = _rows("SELECT etags FROM curie.factory_poll_cursors")
    before_etag = before_cursor["etags"][f"issues:{LABEL}"]

    permission_path = f"/repos/{REPO}/collaborators/{SENDER}/permission"
    original = github.handle
    failed_attempts: list[httpx.Request] = []

    def permission_unavailable(request: httpx.Request) -> httpx.Response:
        if request.url.path == permission_path:
            failed_attempts.append(request)
            return httpx.Response(503, json={"message": "Permission unavailable"})
        return original(request)

    monkeypatch.setattr(github, "handle", permission_unavailable)
    github.calls.clear()
    github._etags["issues"] = '"shared-backfill-failed"'
    github._etags["events"] = '"shared-backfill-failed-events"'
    _run_once(github)

    assert len(failed_attempts) == 1
    assert _occurrences(first) == []
    assert _occurrences(second) == []
    [after_failed] = _rows("SELECT etags FROM curie.factory_poll_cursors")
    assert after_failed["etags"][f"issues:{LABEL}"] == before_etag
    assert after_failed["etags"][f"issues:{LABEL}"] != github._etags["issues"]

    # A fresh pass retries the provider read without an issue edit.
    monkeypatch.setattr(github, "handle", original)
    github.calls.clear()
    _run_once(github)

    assert len([r for r in github.calls if r.url.path == permission_path]) == 1
    for number in (first, second):
        [recovered] = _occurrences(number)
        assert recovered["provider_event_id"] == str(event_ids[number])


def test_pass_permissions_shares_an_in_flight_failure_and_retries_next_pass() -> None:
    from types import SimpleNamespace

    from curie_api.factory_poll_intake import _PassPermissions
    from curie_api.forges.errors import Unavailable

    class Tracker:
        def __init__(self, *, fail: bool) -> None:
            self.fail = fail
            self.calls = 0
            self.started = asyncio.Event()
            self.release = asyncio.Event()

        async def label_permission(self, notice: Any) -> str | None:
            self.calls += 1
            self.started.set()
            await self.release.wait()
            if self.fail:
                raise Unavailable("permission")
            return None

    async def exercise() -> None:
        first = SimpleNamespace(sender_id=1, sender_login="example-reviewer")
        second = SimpleNamespace(sender_id=1, sender_login="example-reviewer")
        failing = Tracker(fail=True)
        cache = _PassPermissions()
        one = asyncio.create_task(cache.check(failing, first))
        await failing.started.wait()
        assert not one.done()
        two = asyncio.create_task(cache.check(failing, second))
        await asyncio.sleep(0)
        # The second eligible issue is waiting on the in-flight shared read.
        assert not two.done()
        failing.release.set()
        outcomes = await asyncio.gather(one, two, return_exceptions=True)
        assert all(isinstance(outcome, Unavailable) for outcome in outcomes)
        assert failing.calls == 1

        recovering = Tracker(fail=False)
        recovering.release.set()
        next_pass = _PassPermissions()
        assert await next_pass.check(recovering, first) is None
        assert recovering.calls == 1

    asyncio.run(exercise())
