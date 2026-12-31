"""The worker's pull request, branch and commit calls, answered by the API (#3831).

ADR 0197 "Two ports" item 6: the worker names one stored publication and the
API acts through its code host. A publication with an open pull request is
seeded through the real admission, publication and lineage routes; only the
code host is a fake, so these tests pin the routes' authority and contract.
"""

from __future__ import annotations

import asyncio
import base64
import hashlib
import json
import logging
import re
import socket
import uuid
from collections.abc import Iterator
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any, cast

import httpx
import pytest
import redis
import redis.asyncio as async_redis
from curie_api.config import get_settings
from curie_api.crud import publication_queries
from curie_api.crud.errors import PublicationLineageConflict
from curie_api.crud.lineages import advance_publication_lineage
from curie_api.factory_rediscovery import issue_marker
from curie_api.forges.bitbucket_cloud.comments import BitbucketCloudMarkedComments
from curie_api.forges.capabilities import Operation
from curie_api.forges.errors import Ambiguous, NotFound, Unavailable, Unsupported
from curie_api.forges.github.code_host import GitHubCodeHost
from curie_api.forges.registry import forges_registry
from curie_api.forges.types import (
    Commit,
    FactoryPublication,
    PullRequest,
    PullRequestRef,
    PullRequestState,
    ReplyTarget,
    RepositoryRef,
)
from curie_api.github_app import GitHubAuth, GitHubCredentials
from curie_api.models import (
    Approval,
    ApprovalStatus,
    ExecutionRequest,
    Publication,
    ThreadPublicationLineage,
    WorkItem,
)
from curie_api.publication_authority import VerifiedPublicationIdentity
from curie_api.publication_pulls import PullRequestRefused
from curie_api.publication_verification import (
    VerifiedPublicationCommit,
    publication_base_ref,
    verify_publication_commit,
)
from curie_api.routers import publication_code_host
from curie_api.schemas.publications import PublicationLineageAdvance
from curie_test_support.valkey import NO_RETRY
from fastapi.testclient import TestClient
from forge_fakes.github import (
    GitHubAPI,
    _Credentials,
    fake_installation_tokens,
    forges_document,
    forges_env_json,
    github_repository_binding,
)
from sqlalchemy import select, text
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from apps.api.tests.test_workitem_outcomes import (  # noqa: F401 - the stack fixture
    BASE_SHA,
    HEAD_SHA,
    PR_NUMBER,
    PR_URL,
    REPO,
    WORKER_HEADERS,
    _agent,
    _completed,
    _execute,
    _open_pr,
    _publish,
    _resolve,
    stack,
    with_session,
)

ROUTES = (
    ("GET", "pull-request?pr_number=1", None),
    ("GET", "branch-head", None),
    (
        "POST",
        "revision-commit",
        {"commit_sha": "b" * 40, "revision_id": str(uuid.uuid4()), "expected_parent": "a" * 40},
    ),
    ("POST", "pull-request", {"expected_head_sha": "b" * 40, "adopt_only": False}),
    ("POST", "pull-request/metadata", None),
    ("POST", "pull-request/text", {"expected_head_sha": "b" * 40}),
)
UPDATED_AT = datetime(2026, 10, 5, 12, 0, tzinfo=UTC)
_COMMIT_SHA = re.compile(r"[0-9a-f]{40,64}")
REFERENCE_BODY = (
    "The reminder is sent only once.\n\n"
    "**See it in the code**\n\n"
    "- [The reminder is sent only once](code:src/reminders.py#L40-L52)\n"
    "- [The check runs once](code:src/check.py#L12)\n"
    "Bare code:src/raw.py#L7 stays as written.\n"
)


def _linked_body(body: str, *, commit: str, repository: str = REPO) -> str:
    return body.replace(
        "code:src/reminders.py#L40-L52",
        f"https://github.com/{repository}/blob/{commit}/src/reminders.py#L40-L52",
    ).replace(
        "code:src/check.py#L12",
        f"https://github.com/{repository}/blob/{commit}/src/check.py#L12",
    )


class _MarkedComments:
    def __init__(self, host: _CodeHost) -> None:
        self._host = host

    async def upsert_marked(self, target: ReplyTarget, marker: str, body: str) -> Any:
        key = (target, marker)
        exists = key in self._host.comments
        self._host.comment_calls.append((target, marker, body))
        if self._host.comment_delay:
            await asyncio.sleep(self._host.comment_delay)
        if self._host.comment_fail is not None:
            raise self._host.comment_fail
        if not exists:
            self._host.comment_creates += 1
        self._host.comments[key] = body
        return None


class _CodeHost:
    def __init__(self) -> None:
        self.fail: Exception | None = None
        self.branch: str | None = None
        self.head: str | None = HEAD_SHA
        self.pull_head_sha = HEAD_SHA
        self.existing: PullRequest | None = None
        self.opened: list[dict[str, Any]] = []
        self.label_calls: list[tuple[PullRequestRef, list[str]]] = []
        self.label_fail: Exception | None = None
        self.calls: list[str] = []
        self.publications: tuple[FactoryPublication, ...] = ()
        self.commit = Commit(sha=HEAD_SHA, parents=("0" * 40,), message="unmarked")
        self.commits: dict[str, Commit] = {}
        self.base_head: str | None = BASE_SHA
        self.default_branch = "main"
        self.kind = "github"
        self.host = "github.com"
        self.project_path = REPO
        self.resolved_path = REPO
        self.reads: list[str] = []
        self.ancestry_calls: list[tuple[str, str]] = []
        self.ancestry_fail: Exception | None = None
        self.branch_reads: list[str] = []
        self.read_delay = 0.0
        self.on_read: Any = None
        self.read_state = PullRequestState.MERGED
        self.title = "Old title"
        self.body = "Old body"
        self.updated: list[dict[str, Any]] = []
        self.update_fail: Exception | None = None
        self.on_update: Any = None
        self.comments: dict[tuple[ReplyTarget, str], str] = {}
        self.comment_calls: list[tuple[ReplyTarget, str, str]] = []
        self.comment_creates = 0
        self.comment_fail: Exception | None = None
        self.comment_delay = 0.0
        self.marked_comments_override: Any = None
        self.marked_comments_requests = 0
        self.marked_comments_fail: Exception | None = None

    @property
    def marked_comments(self) -> Any:
        if self.marked_comments_override is not None:
            return self.marked_comments_override
        self.marked_comments_requests += 1
        if self.marked_comments_fail is not None:
            raise self.marked_comments_fail
        return _MarkedComments(self)

    def _pull(self, repository: RepositoryRef, **overrides: Any) -> PullRequest:
        values: dict[str, Any] = {
            "ref": PullRequestRef(repository, str(PR_NUMBER)),
            "head_sha": self.pull_head_sha,
            "head_ref": self.branch or "",
            "base_ref": "main",
            "state": PullRequestState.OPEN,
            "url": PR_URL,
        }
        values.update(overrides)
        return PullRequest(**values)

    def _maybe_fail(self) -> None:
        if self.fail is not None:
            raise self.fail

    async def read_pull_request(self, pull_request: PullRequestRef) -> PullRequest:
        self._maybe_fail()
        return self._pull(
            pull_request.repository, state=self.read_state, title=self.title, body=self.body
        )

    async def update_pull_request(
        self, pull_request: PullRequestRef, *, title: str | None, body: str | None
    ) -> PullRequest:
        if self.on_update is not None:
            await self.on_update()
        if self.update_fail is not None:
            raise self.update_fail
        self.updated.append({"title": title, "body": body})
        self.title = title if title is not None else self.title
        self.body = body if body is not None else self.body
        return self._pull(
            pull_request.repository, title=self.title, body=self.body, updated_at=UPDATED_AT
        )

    async def add_pull_request_labels(
        self, pull_request: PullRequestRef, labels: list[str]
    ) -> None:
        self.label_calls.append((pull_request, list(labels)))
        if self.label_fail is not None:
            raise self.label_fail

    async def branch_head(self, repository: RepositoryRef, branch: str) -> str | None:
        self.calls.append("branch_head")
        self._maybe_fail()
        self.branch_reads.append(branch)
        return self.head if branch == self.branch else self.base_head

    async def read_commit(self, repository: RepositoryRef, sha: str) -> Commit:
        self._maybe_fail()
        self.reads.append(sha)
        if self.on_read is not None:
            callback, self.on_read = self.on_read, None
            await callback()
        if self.read_delay and sha != HEAD_SHA:
            await asyncio.sleep(self.read_delay)
        if sha not in self.commits:
            raise NotFound("commit_not_found")
        return self.commits[sha]

    async def is_ancestor(self, repository: RepositoryRef, ancestor: str, descendant: str) -> bool:
        # One forge call, like a compare or merge-base request, answered from the whole graph.
        self.ancestry_calls.append((ancestor, descendant))
        self._maybe_fail()
        if self.ancestry_fail is not None:
            raise self.ancestry_fail
        if ancestor == descendant:
            return True
        pending = [descendant]
        visited: set[str] = set()
        while pending:
            sha = pending.pop()
            if sha in visited:
                continue
            visited.add(sha)
            commit = self.commits.get(sha)
            if commit is None or commit.sha != sha:
                raise Unavailable("commit_unreadable")
            for parent in commit.parents:
                if not _COMMIT_SHA.fullmatch(parent):
                    raise Unavailable("commit_unreadable")
                if parent == ancestor:
                    return True
                pending.append(parent)
        return False

    async def resolve_repository(self, project_id: str) -> RepositoryRef:
        assert project_id == (f"path:{self.project_path}" if self.kind == "github" else "101")
        return RepositoryRef(
            self.kind, self.host, "101", self.resolved_path, default_branch=self.default_branch
        )

    async def find_pull_request(
        self, repository: RepositoryRef, *, head_ref: str
    ) -> PullRequest | None:
        self.calls.append("find_pull_request")
        self._maybe_fail()
        assert head_ref == self.branch
        return self.existing

    async def list_factory_publications(
        self, repository: RepositoryRef
    ) -> tuple[FactoryPublication, ...]:
        self.calls.append("list_factory_publications")
        self._maybe_fail()
        return self.publications

    async def open_pull_request(self, repository: RepositoryRef, **fields: Any) -> PullRequest:
        self.calls.append("open_pull_request")
        self.opened.append(fields)
        # A pull request opens on whatever the branch holds.
        return self._pull(
            repository,
            head_sha=self.head if self.head is not None else HEAD_SHA,
            title=fields["title"],
            body=fields["body"],
            base_ref=fields["base_ref"],
            draft=fields["draft"],
        )


Seeded = tuple[TestClient, dict[str, Any], _CodeHost]


def _seed(
    client: TestClient,
    auth_headers: dict[str, str],
    monkeypatch: pytest.MonkeyPatch,
    *,
    open_pr: bool,
    trigger_label: str | None = None,
    body: str | None = None,
) -> Seeded:
    agent = _agent(client, auth_headers)
    _completed(client, agent, trigger_label=trigger_label)
    publication = _publish(client, agent["deployment_id"], body=body)
    _resolve(client, auth_headers, publication["approval_id"])
    if open_pr:
        _open_pr(client, publication["id"])
    code_host = _CodeHost()
    code_host.commits = {
        BASE_SHA: Commit(sha=BASE_SHA, parents=(), message="Original base"),
        HEAD_SHA: Commit(
            sha=HEAD_SHA,
            parents=(BASE_SHA,),
            message=f"Publish\n\nCurie-Revision: {publication['id']}\n",
        ),
    }
    code_host.branch = with_session(
        lambda session: session.scalar(
            text("SELECT branch FROM curie.thread_publication_lineages WHERE id = :id"),
            {"id": uuid.UUID(publication["lineage_id"])},
        )
    )
    monkeypatch.setattr(publication_code_host, "publishing_code_host", lambda _s, _c, _r: code_host)
    return client, publication, code_host


@pytest.fixture
def seeded(
    stack: TestClient,  # noqa: F811
    auth_headers: dict[str, str],
    monkeypatch: pytest.MonkeyPatch,
) -> Seeded:
    """An approved publication whose pull request is open on its lineage."""

    return _seed(stack, auth_headers, monkeypatch, open_pr=True)


@pytest.fixture
def approved(
    stack: TestClient,  # noqa: F811
    auth_headers: dict[str, str],
    monkeypatch: pytest.MonkeyPatch,
) -> Seeded:
    """An approved publication whose pull request was never recorded: the recovery case."""

    return _seed(stack, auth_headers, monkeypatch, open_pr=False)


@pytest.fixture
def referenced_seeded(
    stack: TestClient,  # noqa: F811
    auth_headers: dict[str, str],
    monkeypatch: pytest.MonkeyPatch,
) -> Seeded:
    """An open-pull-request publication whose stored body has code references."""

    return _seed(stack, auth_headers, monkeypatch, open_pr=True, body=REFERENCE_BODY)


@pytest.fixture
def referenced_approved(
    stack: TestClient,  # noqa: F811
    auth_headers: dict[str, str],
    monkeypatch: pytest.MonkeyPatch,
) -> Seeded:
    """A recovery publication whose stored body has code references."""

    return _seed(stack, auth_headers, monkeypatch, open_pr=False, body=REFERENCE_BODY)


@pytest.fixture
def factory_approved(
    stack: TestClient,  # noqa: F811
    auth_headers: dict[str, str],
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> Iterator[Seeded]:
    label = "curie:implement"
    document = forges_document(
        api_url=get_settings().github_api_url,
        label=label,
        bindings=[
            github_repository_binding(repo=REPO, repo_id=101, bases=["main"], default_base="main")
        ],
    )
    monkeypatch.setenv("FACTORY_BASE_LABEL_SETTLE_S", "0")
    monkeypatch.setenv("CURIE_FORGES", forges_env_json(document, tmp_path))
    get_settings.cache_clear()
    stack.app.state.forges = forges_registry(get_settings())

    class PublicationCredentials(_Credentials):
        def token_for_verified_installation(self, repo: str, installation_id: int) -> str:
            assert installation_id == 202
            return self.token_for(repo)

    fake_installation_tokens(monkeypatch, PublicationCredentials())
    github = GitHubAPI()
    github.repository_id = 101
    github.labels = [label]

    def handle(request: httpx.Request) -> httpx.Response:
        response = github.handle(request)
        if request.url.path == f"/repos/{REPO}/git/ref/heads/main":
            # https://docs.github.com/en/rest/git/refs#get-a-reference
            payload = response.json()
            payload["object"]["sha"] = BASE_SHA
            return httpx.Response(response.status_code, json=payload)
        return response

    original = stack.app.state.http_client
    external = httpx.AsyncClient(transport=httpx.MockTransport(handle))
    stack.app.state.http_client = external
    try:
        yield _seed(stack, auth_headers, monkeypatch, open_pr=False, trigger_label=label)
    finally:
        stack.app.state.http_client = original
        stack.portal.call(external.aclose)


def _matching_pull(publication: dict[str, Any], code_host: _CodeHost) -> PullRequest:
    repository = RepositoryRef("github", "github.com", "101", REPO)
    return code_host._pull(
        repository,
        title=publication["title"],
        body=publication["body"],
        draft=publication["open_as_draft"],
    )


def _url(publication_id: object, suffix: str) -> str:
    return f"/v1/internal/publications/{publication_id}/{suffix}"


Labelled = tuple[TestClient, dict[str, Any], _CodeHost, redis.Redis]


@pytest.fixture
def publication_labels(approved: Seeded, monkeypatch: pytest.MonkeyPatch) -> Iterator[Labelled]:
    client, publication, code_host = approved
    monkeypatch.setenv(
        "CURIE_FACTORY_PUBLICATION_LABELS", json.dumps({REPO.upper(): ["SMOKE", "ready"]})
    )
    get_settings.cache_clear()
    valkey = redis.Redis.from_url(get_settings().valkey_dsn(), decode_responses=True)
    valkey.ping()
    try:
        yield client, publication, code_host, valkey
    finally:
        ids = with_session(
            lambda session: session.scalars(
                select(Publication.id).where(
                    Publication.lineage_id == uuid.UUID(publication["lineage_id"])
                )
            )
        )
        for publication_id in ids:
            valkey.delete(f"curie:publication-labels:{publication_id}")
        valkey.close()
        get_settings.cache_clear()


def _recover_labels(client: TestClient, publication: dict[str, Any], **fields: Any) -> Any:
    return client.post(
        _url(publication["id"], "pull-request"),
        json={"expected_head_sha": HEAD_SHA, "adopt_only": False, **fields},
        headers=WORKER_HEADERS,
    )


def test_publication_labels_apply_once_per_revision_and_keep_a_bounded_marker(
    publication_labels: Labelled, auth_headers: dict[str, str]
) -> None:
    client, publication, code_host, valkey = publication_labels
    first = _recover_labels(client, publication)

    assert first.status_code == 200, first.text
    assert code_host.label_calls == [
        (
            PullRequestRef(RepositoryRef("github", "github.com", "101", REPO), str(PR_NUMBER)),
            ["SMOKE", "ready"],
        )
    ]
    key = f"curie:publication-labels:{publication['id']}"
    assert valkey.exists(key) == 1
    assert 0 < valkey.ttl(key) <= 30 * 24 * 60 * 60
    code_host.existing = _matching_pull(publication, code_host)

    repeat = _recover_labels(client, publication)

    assert repeat.status_code == 200, repeat.text
    assert len(code_host.label_calls) == 1
    _open_pr(client, publication["id"])
    _execute(
        "UPDATE curie.publications SET outcome_history_ready_at = now() WHERE id = :id",
        {"id": uuid.UUID(publication["id"])},
    )
    deployment_id = with_session(
        lambda session: session.scalar(
            select(Publication.deployment_id).where(Publication.id == uuid.UUID(publication["id"]))
        )
    )
    second = _publish(client, str(deployment_id), base_sha=HEAD_SHA)
    _resolve(client, auth_headers, second["approval_id"])
    assert second["lineage_id"] == publication["lineage_id"]
    assert second["id"] != publication["id"]
    code_host.existing = _matching_pull(second, code_host)

    revised = _recover_labels(client, second)

    assert revised.status_code == 200, revised.text
    assert len(code_host.label_calls) == 2
    assert valkey.exists(f"curie:publication-labels:{second['id']}") == 1


def test_publication_labels_apply_when_adopting_an_existing_open_pull_request(
    publication_labels: Labelled,
) -> None:
    client, publication, code_host, _valkey = publication_labels
    code_host.existing = _matching_pull(publication, code_host)

    response = _recover_labels(client, publication, adopt_only=True)

    assert response.status_code == 200, response.text
    assert len(code_host.label_calls) == 1
    assert code_host.opened == []


@pytest.mark.parametrize(
    "excluded",
    ["draft", "closed", "merged", "adopt-miss", "unconfigured", "empty", "non-github"],
)
def test_publication_labels_exclude_ineligible_pull_requests_and_repositories(
    publication_labels: Labelled, monkeypatch: pytest.MonkeyPatch, excluded: str
) -> None:
    client, publication, code_host, valkey = publication_labels
    if excluded in {"draft", "closed", "merged"}:
        code_host.existing = replace(
            _matching_pull(publication, code_host),
            draft=excluded == "draft",
            state={"closed": PullRequestState.CLOSED, "merged": PullRequestState.MERGED}.get(
                excluded, PullRequestState.OPEN
            ),
        )
    elif excluded in {"unconfigured", "empty"}:
        monkeypatch.setenv(
            "CURIE_FACTORY_PUBLICATION_LABELS",
            json.dumps({REPO: []} if excluded == "empty" else {}),
        )
        get_settings.cache_clear()
    elif excluded == "non-github":
        code_host.kind = "gitlab"
        code_host.host = "gitlab.example.com"
        _execute(
            "UPDATE curie.thread_publication_lineages SET code_host_kind = 'gitlab', "
            "code_host_host = 'gitlab.example.com', repository_project_id = '101', "
            "code_host_pr_id = 'merge-request-example', base_ref = 'main', "
            "pr_number = :number, pr_url = :url, head_sha = :head "
            "WHERE id = :id",
            {
                "id": uuid.UUID(publication["lineage_id"]),
                "number": PR_NUMBER,
                "url": "https://gitlab.example.com/acme-corp/acme-bot/-/merge_requests/123",
                "head": HEAD_SHA,
            },
        )
        code_host.existing = replace(
            _matching_pull(publication, code_host),
            ref=PullRequestRef(
                RepositoryRef("gitlab", "gitlab.example.com", "101", REPO), str(PR_NUMBER)
            ),
        )

    response = _recover_labels(client, publication, adopt_only=excluded == "adopt-miss")

    assert response.status_code == (204 if excluded == "adopt-miss" else 200), response.text
    assert code_host.label_calls == []
    assert valkey.exists(f"curie:publication-labels:{publication['id']}") == 0


def test_publication_labels_failure_is_warned_without_a_marker_and_retries(
    publication_labels: Labelled, caplog: pytest.LogCaptureFixture
) -> None:
    client, publication, code_host, valkey = publication_labels
    code_host.label_fail = Unavailable("private-provider-payload")

    with caplog.at_level(logging.WARNING, logger=publication_code_host.__name__):
        failed = _recover_labels(client, publication)

    assert failed.status_code == 200, failed.text
    assert failed.json()["number"] == PR_NUMBER
    warnings = [
        record for record in caplog.records if record.name == publication_code_host.__name__
    ]
    assert len(warnings) == 1
    assert publication["id"] in warnings[0].getMessage()
    assert REPO in warnings[0].getMessage()
    assert "Unavailable" in warnings[0].getMessage()
    assert "private-provider-payload" not in caplog.text
    assert valkey.exists(f"curie:publication-labels:{publication['id']}") == 0
    code_host.label_fail = None
    code_host.existing = _matching_pull(publication, code_host)

    retried = _recover_labels(client, publication)

    assert retried.status_code == 200, retried.text
    assert len(code_host.label_calls) == 2
    assert valkey.exists(f"curie:publication-labels:{publication['id']}") == 1


def test_publication_labels_failure_when_valkey_is_unreachable_keeps_the_pull_request(
    publication_labels: Labelled, caplog: pytest.LogCaptureFixture
) -> None:
    client, publication, code_host, valkey = publication_labels
    original = client.app.state.valkey
    with socket.socket() as unavailable:
        unavailable.bind(("127.0.0.1", 0))
        broken = async_redis.Redis(
            host="127.0.0.1",
            port=unavailable.getsockname()[1],
            socket_connect_timeout=0.1,
            socket_timeout=0.1,
            retry=NO_RETRY,
        )
        client.app.state.valkey = broken
        try:
            with caplog.at_level(logging.WARNING, logger=publication_code_host.__name__):
                response = _recover_labels(client, publication)
        finally:
            client.app.state.valkey = original
            client.portal.call(broken.aclose)

    assert response.status_code == 200, response.text
    assert response.json()["number"] == PR_NUMBER
    assert code_host.label_calls == []
    assert valkey.exists(f"curie:publication-labels:{publication['id']}") == 0
    warnings = [
        record for record in caplog.records if record.name == publication_code_host.__name__
    ]
    assert len(warnings) == 1
    assert publication["id"] in warnings[0].getMessage()
    assert "ConnectionError" in warnings[0].getMessage()
    code_host.existing = _matching_pull(publication, code_host)

    recovered = _recover_labels(client, publication)

    assert recovered.status_code == 200, recovered.text
    assert len(code_host.label_calls) == 1
    assert valkey.exists(f"curie:publication-labels:{publication['id']}") == 1


@pytest.mark.parametrize(("method", "suffix", "body"), ROUTES)
def test_every_route_requires_the_internal_worker_token(
    stack: TestClient,  # noqa: F811
    method: str,
    suffix: str,
    body: dict[str, Any] | None,
) -> None:
    for headers in ({}, {"X-Curie-Worker-Token": "wrong-token"}):
        response = stack.request(method, _url(uuid.uuid4(), suffix), json=body, headers=headers)
        assert response.status_code == 401, response.text


@pytest.mark.parametrize(("method", "suffix", "body"), ROUTES)
def test_an_unknown_publication_is_not_found(
    stack: TestClient,  # noqa: F811
    method: str,
    suffix: str,
    body: dict[str, Any] | None,
) -> None:
    response = stack.request(method, _url(uuid.uuid4(), suffix), json=body, headers=WORKER_HEADERS)

    assert response.status_code == 404, response.text
    assert response.headers["Cache-Control"] == "no-store"


def test_the_stored_pull_request_is_read_only_by_its_stored_number(
    seeded: Seeded,
) -> None:
    client, publication, _code_host = seeded

    stale = client.get(
        _url(publication["id"], "pull-request"),
        params={"pr_number": PR_NUMBER + 1},
        headers=WORKER_HEADERS,
    )
    read = client.get(
        _url(publication["id"], "pull-request"),
        params={"pr_number": PR_NUMBER},
        headers=WORKER_HEADERS,
    )

    assert stale.status_code == 409
    assert stale.json()["detail"]["code"] == "publication.lineage_stale"
    assert read.status_code == 200, read.text
    assert read.json() == {
        "number": PR_NUMBER,
        "url": PR_URL,
        "state": "merged",
        "head_sha": HEAD_SHA,
        "head_ref": _code_host.branch,
        "updated_at": None,
    }


def test_the_branch_head_is_read_for_the_lineage_branch(
    seeded: Seeded,
) -> None:
    client, publication, code_host = seeded
    code_host.head = None

    response = client.get(_url(publication["id"], "branch-head"), headers=WORKER_HEADERS)

    assert response.status_code == 200, response.text
    assert response.json() == {"head_sha": None, "base_branch": "main"}


def test_a_revision_is_verified_only_for_this_publication_and_its_marker(
    seeded: Seeded,
) -> None:
    client, publication, _code_host = seeded

    other = client.post(
        _url(publication["id"], "revision-commit"),
        json={
            "commit_sha": HEAD_SHA,
            "revision_id": str(uuid.uuid4()),
            "expected_parent": "0" * 40,
        },
        headers=WORKER_HEADERS,
    )

    assert other.status_code == 409
    assert other.json()["detail"]["code"] == "publication.revision_mismatch"


def test_a_code_host_outage_is_a_payload_free_503(
    seeded: Seeded, caplog: pytest.LogCaptureFixture
) -> None:
    client, publication, code_host = seeded
    code_host.fail = Unavailable("github_rate_limited")

    with caplog.at_level(logging.WARNING, logger=publication_code_host.__name__):
        response = client.get(_url(publication["id"], "branch-head"), headers=WORKER_HEADERS)

    assert response.status_code == 503
    assert response.json()["detail"] == {
        "code": "publication.code_host_unavailable",
        "message": "the code host answered github_rate_limited",
    }
    warnings = [
        record for record in caplog.records if record.name == publication_code_host.__name__
    ]
    assert len(warnings) == 1
    assert warnings[0].levelno == logging.WARNING
    assert warnings[0].getMessage() == (
        f"Publication branch lookup failed publication_id={publication['id']} "
        "error=Unavailable reason=github_rate_limited"
    )
    assert warnings[0].exc_info is None


def test_recovery_opens_the_stored_contract_once_and_adopts_it(
    approved: Seeded,
) -> None:
    client, publication, code_host = approved

    response = client.post(
        _url(publication["id"], "pull-request"),
        json={"expected_head_sha": HEAD_SHA, "adopt_only": False},
        headers=WORKER_HEADERS,
    )

    assert response.status_code == 200, response.text
    assert response.json()["number"] == PR_NUMBER
    [opened] = code_host.opened
    assert opened["head_ref"] == code_host.branch
    assert opened["base_ref"] == "main"


def test_recovery_of_a_moved_branch_is_refused(
    approved: Seeded,
) -> None:
    client, publication, code_host = approved
    code_host.head = "c" * 40

    response = client.post(
        _url(publication["id"], "pull-request"),
        json={"expected_head_sha": HEAD_SHA, "adopt_only": False},
        headers=WORKER_HEADERS,
    )

    assert response.status_code == 409
    assert response.json()["detail"]["code"] == "publication.branch_moved"
    assert code_host.opened == []


def test_recovery_of_an_absent_branch_is_no_content(
    approved: Seeded,
) -> None:
    client, publication, code_host = approved
    code_host.head = None

    response = client.post(
        _url(publication["id"], "pull-request"),
        json={"expected_head_sha": HEAD_SHA, "adopt_only": False},
        headers=WORKER_HEADERS,
    )

    assert response.status_code == 204
    assert code_host.opened == []


# A publication recovery adopts a failed predecessor's pushed commit (#5429).
PREDECESSOR_REVISION = uuid.UUID("99999999-9999-4999-8999-999999999999")
PREDECESSOR_HEAD = "e" * 40


def _predecessor_pushed(code_host: _CodeHost, *, adoptable: bool, publication_id: str) -> None:
    """The branch holds the predecessor revision's marked commit on the approved base."""

    from test_publications import _arrange_adoptable_revisions

    code_host.head = PREDECESSOR_HEAD
    code_host.commits[PREDECESSOR_HEAD] = Commit(
        sha=PREDECESSOR_HEAD,
        parents=(BASE_SHA,),
        message=f"Publish\n\nCurie-Revision: {PREDECESSOR_REVISION}\n",
    )
    if adoptable:
        _arrange_adoptable_revisions(publication_id, [PREDECESSOR_REVISION])


def _prior_head(publication: dict[str, Any]) -> str:
    head = with_session(
        lambda session: session.scalar(
            text("SELECT expected_prior_head FROM curie.publications WHERE id = :id"),
            {"id": uuid.UUID(publication["id"])},
        )
    )
    assert isinstance(head, str)
    return head


@pytest.mark.parametrize(
    ("revision", "status"),
    [("predecessor", 200), ("own", 409), ("unrelated", 409)],
)
def test_a_recovery_proves_only_the_named_adoptable_revision_marker(
    approved: Seeded, revision: str, status: int
) -> None:
    client, publication, code_host = approved
    _predecessor_pushed(code_host, adoptable=True, publication_id=publication["id"])
    revision_id = {
        "predecessor": str(PREDECESSOR_REVISION),
        "own": publication["id"],
        "unrelated": str(uuid.uuid4()),
    }[revision]

    response = client.post(
        _url(publication["id"], "revision-commit"),
        json={
            "commit_sha": PREDECESSOR_HEAD,
            "revision_id": revision_id,
            "expected_parent": _prior_head(publication),
        },
        headers=WORKER_HEADERS,
    )

    assert response.status_code == status, response.text
    if status == 200:
        assert response.json() == {"commit_sha": PREDECESSOR_HEAD, "parent_sha": BASE_SHA}
    else:
        assert response.json()["detail"]["code"] == "publication.revision_mismatch"


@pytest.mark.parametrize("existing", ["none", "matching", "mismatching"])
def test_a_recovery_adopts_or_opens_one_pull_request_for_the_predecessor_commit(
    approved: Seeded, existing: str
) -> None:
    client, publication, code_host = approved
    _predecessor_pushed(code_host, adoptable=True, publication_id=publication["id"])
    repository = RepositoryRef("github", "github.com", "101", REPO)
    if existing != "none":
        code_host.existing = code_host._pull(
            repository,
            head_sha=PREDECESSOR_HEAD,
            title=publication["title"] if existing == "matching" else "Another title",
            body=publication["body"],
            draft=publication["open_as_draft"],
        )

    response = client.post(
        _url(publication["id"], "pull-request"),
        json={"expected_head_sha": PREDECESSOR_HEAD, "adopt_only": False},
        headers=WORKER_HEADERS,
    )

    if existing == "mismatching":
        assert response.status_code == 409, response.text
        assert response.json()["detail"]["code"] == "publication.pull_request_mismatch"
        assert code_host.opened == []
        return
    assert response.status_code == 200, response.text
    assert response.json()["head_sha"] == PREDECESSOR_HEAD
    assert len(code_host.opened) == (1 if existing == "none" else 0)


def test_an_ordinary_publication_never_adopts_a_predecessor_commit(approved: Seeded) -> None:
    client, publication, code_host = approved
    _predecessor_pushed(code_host, adoptable=False, publication_id=publication["id"])

    refused = client.post(
        _url(publication["id"], "pull-request"),
        json={"expected_head_sha": PREDECESSOR_HEAD, "adopt_only": False},
        headers=WORKER_HEADERS,
    )

    assert refused.status_code == 409, refused.text
    assert refused.json()["detail"]["code"] == "publication.revision_mismatch"
    assert code_host.opened == []
    # Liveness: the same publication's own marked commit opens its pull request.
    code_host.head = HEAD_SHA
    own = client.post(
        _url(publication["id"], "pull-request"),
        json={"expected_head_sha": HEAD_SHA, "adopt_only": False},
        headers=WORKER_HEADERS,
    )
    assert own.status_code == 200, own.text
    assert len(code_host.opened) == 1


@pytest.mark.parametrize(
    ("fields", "error_type"),
    [({}, "missing"), ({"adopt_only": None}, "bool_type")],
    ids=["omitted", "null"],
)
def test_adopt_only_is_a_required_non_null_boolean(
    factory_approved: Seeded, fields: dict[str, Any], error_type: str
) -> None:
    client, publication, code_host = factory_approved

    response = client.post(
        _url(publication["id"], "pull-request"),
        json={"expected_head_sha": HEAD_SHA, **fields},
        headers=WORKER_HEADERS,
    )

    assert response.status_code == 422, response.text
    [error] = response.json()["detail"]
    assert error["loc"] == ["body", "adopt_only"]
    assert error["type"] == error_type
    assert code_host.calls == []
    assert code_host.opened == []


@pytest.mark.parametrize("publication_status", ["approved", "launching", "running"])
def test_adopt_only_adopts_a_matching_existing_pull_request(
    factory_approved: Seeded, publication_status: str
) -> None:
    client, publication, code_host = factory_approved
    _execute(
        "UPDATE curie.publications SET status = :status WHERE id = :id",
        {"id": uuid.UUID(publication["id"]), "status": publication_status},
    )
    code_host.existing = _matching_pull(publication, code_host)

    response = client.post(
        _url(publication["id"], "pull-request"),
        json={"expected_head_sha": HEAD_SHA, "adopt_only": True},
        headers=WORKER_HEADERS,
    )

    assert response.status_code == 200, response.text
    assert response.json() == {
        "number": PR_NUMBER,
        "url": PR_URL,
        "state": "open",
        "head_sha": HEAD_SHA,
        "head_ref": code_host.branch,
        "updated_at": None,
    }
    assert response.headers["Cache-Control"] == "no-store"
    assert code_host.calls == ["branch_head", "branch_head", "find_pull_request"]
    assert code_host.opened == []


@pytest.mark.parametrize("branch_head", [HEAD_SHA, None], ids=["expected-head", "absent"])
def test_adopt_only_without_a_pull_request_returns_204_without_open_or_before_open(
    factory_approved: Seeded, branch_head: str | None
) -> None:
    client, publication, code_host = factory_approved
    code_host.head = branch_head

    response = client.post(
        _url(publication["id"], "pull-request"),
        json={"expected_head_sha": HEAD_SHA, "adopt_only": True},
        headers=WORKER_HEADERS,
    )

    assert response.status_code == 204, response.text
    assert response.content == b""
    assert response.headers["Cache-Control"] == "no-store"
    assert code_host.calls == (
        ["branch_head", "branch_head", "find_pull_request", "branch_head"]
        if branch_head is not None
        else ["branch_head"]
    )
    assert code_host.opened == []


def test_adopt_only_false_opens_the_stored_contract_after_before_open(
    factory_approved: Seeded,
) -> None:
    client, publication, code_host = factory_approved

    response = client.post(
        _url(publication["id"], "pull-request"),
        json={"expected_head_sha": HEAD_SHA, "adopt_only": False},
        headers=WORKER_HEADERS,
    )

    assert response.status_code == 200, response.text
    assert response.json()["number"] == PR_NUMBER
    assert code_host.calls == [
        "branch_head",
        "branch_head",
        "find_pull_request",
        "branch_head",
        "list_factory_publications",
        "open_pull_request",
    ]
    assert code_host.opened == [
        {
            "head_ref": code_host.branch,
            "base_ref": "main",
            "title": publication["title"],
            "body": publication["body"],
            "draft": publication["open_as_draft"],
        }
    ]


def test_adopt_only_false_keeps_the_rediscovery_refusal_and_can_later_open(
    factory_approved: Seeded,
) -> None:
    client, publication, code_host = factory_approved
    matching = _matching_pull(publication, code_host)
    work_item = with_session(
        lambda session: session.scalar(
            select(WorkItem)
            .join(ExecutionRequest, ExecutionRequest.work_item_id == WorkItem.id)
            .join(Publication, Publication.execution_request_id == ExecutionRequest.id)
            .where(Publication.id == uuid.UUID(publication["id"]))
        )
    )
    assert work_item is not None
    code_host.publications = (
        FactoryPublication(
            ref=PullRequestRef(matching.ref.repository, str(PR_NUMBER + 1)),
            url=f"https://github.com/{REPO}/pull/{PR_NUMBER + 1}",
            head_ref="curie/publication-" + "d" * 32,
            state=PullRequestState.OPEN,
            body=f"{matching.body}\n\n{issue_marker(work_item.tracker_issue)}",
            closed_at=None,
            owner_verified=True,
        ),
    )

    refused = client.post(
        _url(publication["id"], "pull-request"),
        json={"expected_head_sha": HEAD_SHA, "adopt_only": False},
        headers=WORKER_HEADERS,
    )

    assert refused.status_code == 409, refused.text
    assert refused.json()["detail"]["code"] == "publication.publication_exists"
    assert code_host.calls == [
        "branch_head",
        "branch_head",
        "find_pull_request",
        "branch_head",
        "list_factory_publications",
    ]
    assert code_host.opened == []

    code_host.publications = ()
    opened = client.post(
        _url(publication["id"], "pull-request"),
        json={"expected_head_sha": HEAD_SHA, "adopt_only": False},
        headers=WORKER_HEADERS,
    )

    assert opened.status_code == 200, opened.text
    assert opened.json()["number"] == PR_NUMBER
    assert len(code_host.opened) == 1


def test_adopt_only_refuses_a_moved_branch_and_can_later_adopt(
    factory_approved: Seeded,
) -> None:
    client, publication, code_host = factory_approved
    code_host.head = "c" * 40

    refused = client.post(
        _url(publication["id"], "pull-request"),
        json={"expected_head_sha": HEAD_SHA, "adopt_only": True},
        headers=WORKER_HEADERS,
    )

    assert refused.status_code == 409, refused.text
    assert refused.json()["detail"]["code"] == "publication.branch_moved"
    assert code_host.calls == ["branch_head"]
    assert code_host.opened == []

    code_host.head = HEAD_SHA
    code_host.existing = _matching_pull(publication, code_host)
    adopted = client.post(
        _url(publication["id"], "pull-request"),
        json={"expected_head_sha": HEAD_SHA, "adopt_only": True},
        headers=WORKER_HEADERS,
    )

    assert adopted.status_code == 200, adopted.text
    assert adopted.json()["number"] == PR_NUMBER
    assert code_host.opened == []


@pytest.mark.parametrize(
    ("field", "foreign_value"),
    [
        ("title", "Unapproved title"),
        ("body", "Unapproved body"),
        ("head_ref", "another-branch"),
        ("base_ref", "another-base"),
        ("head_sha", "c" * 40),
        ("draft", False),
    ],
)
def test_adopt_only_refuses_a_foreign_contract_and_can_later_adopt(
    factory_approved: Seeded, field: str, foreign_value: str | bool
) -> None:
    client, publication, code_host = factory_approved
    _execute(
        "UPDATE curie.publications SET open_as_draft = true WHERE id = :id",
        {"id": uuid.UUID(publication["id"])},
    )
    matching = replace(_matching_pull(publication, code_host), draft=True)
    code_host.existing = replace(matching, **{field: foreign_value})

    refused = client.post(
        _url(publication["id"], "pull-request"),
        json={"expected_head_sha": HEAD_SHA, "adopt_only": True},
        headers=WORKER_HEADERS,
    )

    assert refused.status_code == 409, refused.text
    assert refused.json()["detail"]["code"] == "publication.pull_request_mismatch"
    assert code_host.calls == ["branch_head", "branch_head", "find_pull_request"]
    assert code_host.opened == []

    code_host.existing = matching
    adopted = client.post(
        _url(publication["id"], "pull-request"),
        json={"expected_head_sha": HEAD_SHA, "adopt_only": True},
        headers=WORKER_HEADERS,
    )

    assert adopted.status_code == 200, adopted.text
    assert adopted.json()["number"] == PR_NUMBER
    assert code_host.calls == ["branch_head", "branch_head", "find_pull_request"] * 2
    assert code_host.opened == []


def test_adopt_only_refuses_ambiguous_pull_requests_and_can_later_adopt(
    factory_approved: Seeded, monkeypatch: pytest.MonkeyPatch
) -> None:
    client, publication, code_host = factory_approved
    find_pull_request = code_host.find_pull_request

    async def ambiguous(repository: RepositoryRef, *, head_ref: str) -> PullRequest | None:
        code_host.calls.append("find_pull_request")
        raise Ambiguous("multiple_pull_requests")

    monkeypatch.setattr(code_host, "find_pull_request", ambiguous)

    refused = client.post(
        _url(publication["id"], "pull-request"),
        json={"expected_head_sha": HEAD_SHA, "adopt_only": True},
        headers=WORKER_HEADERS,
    )

    assert refused.status_code == 409, refused.text
    assert refused.json()["detail"]["code"] == "publication.multiple_pull_requests"
    assert code_host.calls == ["branch_head", "branch_head", "find_pull_request"]
    assert code_host.opened == []

    monkeypatch.setattr(code_host, "find_pull_request", find_pull_request)
    code_host.existing = _matching_pull(publication, code_host)
    adopted = client.post(
        _url(publication["id"], "pull-request"),
        json={"expected_head_sha": HEAD_SHA, "adopt_only": True},
        headers=WORKER_HEADERS,
    )

    assert adopted.status_code == 200, adopted.text
    assert adopted.json()["number"] == PR_NUMBER
    assert code_host.opened == []


@pytest.mark.parametrize(
    ("publication_status", "lineage_status", "refusal_code"),
    [
        ("pending", "open", "not_approved"),
        ("failed", "open", "not_approved"),
        ("succeeded", "open", "not_approved"),
        ("approved", "merged", "lineage_terminal"),
        ("approved", "closed", "lineage_terminal"),
    ],
)
def test_adopt_only_preserves_publication_and_lineage_authority(
    factory_approved: Seeded, publication_status: str, lineage_status: str, refusal_code: str
) -> None:
    client, publication, code_host = factory_approved
    code_host.existing = _matching_pull(publication, code_host)
    params = {
        "publication_id": uuid.UUID(publication["id"]),
        "publication_status": publication_status,
        "lineage_id": uuid.UUID(publication["lineage_id"]),
        "lineage_status": lineage_status,
    }
    _execute(
        "UPDATE curie.publications SET status = :publication_status WHERE id = :publication_id",
        params,
    )
    _execute(
        "UPDATE curie.thread_publication_lineages SET status = :lineage_status "
        "WHERE id = :lineage_id",
        params,
    )

    refused = client.post(
        _url(publication["id"], "pull-request"),
        json={"expected_head_sha": HEAD_SHA, "adopt_only": True},
        headers=WORKER_HEADERS,
    )

    assert refused.status_code == 409, refused.text
    assert refused.json()["detail"]["code"] == f"publication.{refusal_code}"
    assert code_host.calls == []
    assert code_host.opened == []

    _execute("UPDATE curie.publications SET status = 'approved' WHERE id = :publication_id", params)
    _execute(
        "UPDATE curie.thread_publication_lineages SET status = 'open' WHERE id = :lineage_id",
        params,
    )
    adopted = client.post(
        _url(publication["id"], "pull-request"),
        json={"expected_head_sha": HEAD_SHA, "adopt_only": True},
        headers=WORKER_HEADERS,
    )

    assert adopted.status_code == 200, adopted.text
    assert adopted.json()["number"] == PR_NUMBER
    assert code_host.calls == ["branch_head", "branch_head", "find_pull_request"]
    assert code_host.opened == []


def _metadata_only(
    publication: dict[str, Any], *, observed_title: str, observed_body: str
) -> dict[str, str]:
    """Turn the seeded revision into a running metadata-only one on the open pull request."""

    _execute(
        "UPDATE curie.publications SET status = 'running', patch_bytes = ''::bytea, "
        "changed_paths = '[]'::jsonb, base_sha = :head, "
        "observed_title_sha256 = :title, observed_body_sha256 = :body "
        "WHERE id = :id",
        {
            "id": uuid.UUID(publication["id"]),
            "head": HEAD_SHA,
            "title": hashlib.sha256(observed_title.encode()).hexdigest(),
            "body": hashlib.sha256(observed_body.encode()).hexdigest(),
        },
    )

    async def proposal(session: Any) -> dict[str, str]:
        row = (
            (
                await session.execute(
                    text("SELECT title, body FROM curie.publications WHERE id = :id"),
                    {"id": uuid.UUID(publication["id"])},
                )
            )
            .mappings()
            .one()
        )
        return dict(row)

    return with_session(proposal)


def _lineage_text_hashes(publication: dict[str, Any]) -> tuple[str | None, str | None]:
    async def read(session: AsyncSession) -> tuple[str | None, str | None]:
        row = (
            await session.execute(
                text(
                    "SELECT published_title_sha256, published_body_sha256 "
                    "FROM curie.thread_publication_lineages WHERE id = :id"
                ),
                {"id": uuid.UUID(publication["lineage_id"])},
            )
        ).one()
        return row[0], row[1]

    return with_session(read)


def _digest(text: str) -> str:
    return hashlib.sha256(text.encode()).hexdigest()


def _stored_publication_body(publication: dict[str, Any]) -> str:
    async def read(session: AsyncSession) -> str:
        return str(
            (
                await session.execute(
                    text("SELECT body FROM curie.publications WHERE id = :id"),
                    {"id": uuid.UUID(publication["id"])},
                )
            ).scalar_one()
        )

    return with_session(read)


def _activate_patch_publication(publication: dict[str, Any]) -> None:
    _execute(
        "UPDATE curie.publications SET status = 'running', "
        "patch_bytes = decode('00', 'hex'), terminal_at = NULL WHERE id = :id",
        {"id": uuid.UUID(publication["id"])},
    )


def _complete_publication(publication: dict[str, Any]) -> None:
    _execute(
        "UPDATE curie.publications SET status = 'succeeded', patch_bytes = NULL, "
        "terminal_at = now(), outcome_history_ready_at = now() WHERE id = :id",
        {"id": uuid.UUID(publication["id"])},
    )


def _advance_lineage_head(publication: dict[str, Any], head_sha: str) -> None:
    _execute(
        "UPDATE curie.thread_publication_lineages SET head_sha = :head, "
        "version = version + 1 WHERE id = :id",
        {"id": uuid.UUID(publication["lineage_id"]), "head": head_sha},
    )


def _next_publication(
    client: TestClient,
    auth_headers: dict[str, str],
    previous: dict[str, Any],
    *,
    base_sha: str,
    title: str,
    body: str,
) -> dict[str, Any]:
    _complete_publication(previous)
    next_publication = _publish(
        client,
        previous["deployment_id"],
        base_sha=base_sha,
        title=title,
        body=body,
        patch_b64=base64.b64encode(b"diff --git a/README.md b/README.md\n+next\n").decode(),
        changed_paths=["README.md"],
    )
    _resolve(client, auth_headers, next_publication["approval_id"])
    return next_publication


def test_a_publication_with_a_patch_is_pushed_not_applied_as_metadata(
    seeded: Seeded,
) -> None:
    client, publication, code_host = seeded
    # The seeded revision is the next one, still running, on the open lineage.
    _execute(
        "UPDATE curie.publications SET status = 'running' WHERE id = :id",
        {"id": uuid.UUID(publication["id"])},
    )

    response = client.post(_url(publication["id"], "pull-request/metadata"), headers=WORKER_HEADERS)

    assert response.status_code == 409
    assert response.json()["detail"]["code"] == "publication.not_metadata_only"
    assert code_host.updated == []


def test_a_metadata_only_revision_updates_the_stored_pull_request_through_the_code_host(
    seeded: Seeded,
) -> None:
    client, publication, code_host = seeded
    code_host.read_state = PullRequestState.OPEN
    proposal = _metadata_only(publication, observed_title="Old title", observed_body="Old body")

    response = client.post(_url(publication["id"], "pull-request/metadata"), headers=WORKER_HEADERS)

    assert response.status_code == 200, response.text
    assert response.json()["state"] == "open"
    assert response.json()["head_sha"] == HEAD_SHA
    assert datetime.fromisoformat(response.json()["updated_at"]) == UPDATED_AT
    assert code_host.updated == [{"title": proposal["title"], "body": proposal["body"]}]


def test_a_metadata_update_refuses_an_edit_made_after_approval(
    seeded: Seeded,
) -> None:
    client, publication, code_host = seeded
    code_host.read_state = PullRequestState.OPEN
    _metadata_only(publication, observed_title="Old title", observed_body="Another body")

    response = client.post(_url(publication["id"], "pull-request/metadata"), headers=WORKER_HEADERS)

    assert response.status_code == 409
    assert response.json()["detail"]["code"] == "publication.metadata_changed"
    assert code_host.updated == []


def test_a_merged_pull_request_is_answered_unchanged_for_the_worker_to_record(
    seeded: Seeded,
) -> None:
    client, publication, code_host = seeded
    _metadata_only(publication, observed_title="Old title", observed_body="Old body")

    response = client.post(_url(publication["id"], "pull-request/metadata"), headers=WORKER_HEADERS)

    assert response.status_code == 200, response.text
    assert response.json()["state"] == "merged"
    assert code_host.updated == []


def test_text_refresh_follows_commits_and_respects_person_edits_and_failures(
    approved: Seeded, auth_headers: dict[str, str]
) -> None:
    client, first, code_host = approved
    code_host.read_state = PullRequestState.OPEN
    code_host.title = first["title"]
    code_host.body = first["body"]
    code_host.existing = _matching_pull(first, code_host)

    adopted = client.post(
        _url(first["id"], "pull-request"),
        json={"expected_head_sha": HEAD_SHA, "adopt_only": True},
        headers=WORKER_HEADERS,
    )
    assert adopted.status_code == 200, adopted.text
    _open_pr(client, first["id"])

    second_title, second_body = "Second title", "Second body"
    second = _next_publication(
        client,
        auth_headers,
        first,
        base_sha=HEAD_SHA,
        title=second_title,
        body=second_body,
    )
    code_host.pull_head_sha = "2" * 40
    refreshed = client.post(
        _url(second["id"], "pull-request/text"),
        json={"expected_head_sha": "2" * 40},
        headers=WORKER_HEADERS,
    )
    assert refreshed.status_code == 200, refreshed.text
    assert code_host.updated[-1] == {"title": second_title, "body": second_body}
    assert (code_host.title, code_host.body) == (second_title, second_body)
    assert _lineage_text_hashes(second) == (_digest(second_title), _digest(second_body))
    _advance_lineage_head(second, "2" * 40)

    third_title, third_body = "Third title", "Third body"
    third = _next_publication(
        client,
        auth_headers,
        second,
        base_sha="2" * 40,
        title=third_title,
        body=third_body,
    )
    code_host.pull_head_sha = "3" * 40
    code_host.update_fail = Unavailable("github_unavailable")
    failed = client.post(
        _url(third["id"], "pull-request/text"),
        json={"expected_head_sha": "3" * 40},
        headers=WORKER_HEADERS,
    )
    assert failed.status_code == 503, failed.text
    assert (code_host.title, code_host.body) == (second_title, second_body)
    assert _lineage_text_hashes(third) == (_digest(second_title), _digest(second_body))
    code_host.update_fail = None
    _advance_lineage_head(third, "3" * 40)

    fourth_title, fourth_body = "Fourth title", "Fourth body"
    fourth = _next_publication(
        client,
        auth_headers,
        third,
        base_sha="3" * 40,
        title=fourth_title,
        body=fourth_body,
    )
    code_host.pull_head_sha = "4" * 40
    recovered = client.post(
        _url(fourth["id"], "pull-request/text"),
        json={"expected_head_sha": "4" * 40},
        headers=WORKER_HEADERS,
    )
    assert recovered.status_code == 200, recovered.text
    assert (code_host.title, code_host.body) == (fourth_title, fourth_body)
    assert _lineage_text_hashes(fourth) == (_digest(fourth_title), _digest(fourth_body))
    _advance_lineage_head(fourth, "4" * 40)

    code_host.title = "Person title"
    fifth_title, fifth_body = "Fifth title", "Fifth body"
    fifth = _next_publication(
        client,
        auth_headers,
        fourth,
        base_sha="4" * 40,
        title=fifth_title,
        body=fifth_body,
    )
    code_host.pull_head_sha = "5" * 40
    edited = client.post(
        _url(fifth["id"], "pull-request/text"),
        json={"expected_head_sha": "5" * 40},
        headers=WORKER_HEADERS,
    )
    assert edited.status_code == 200, edited.text
    assert code_host.updated[-1] == {"title": None, "body": fifth_body}
    assert (code_host.title, code_host.body) == ("Person title", fifth_body)
    assert _lineage_text_hashes(fifth) == (_digest(fourth_title), _digest(fifth_body))


def test_metadata_update_remembers_its_text_for_the_next_commit(
    seeded: Seeded, auth_headers: dict[str, str]
) -> None:
    client, publication, code_host = seeded
    code_host.read_state = PullRequestState.OPEN
    code_host.title = "Old title"
    code_host.body = "Old body"
    _metadata_only(publication, observed_title="Old title", observed_body="Old body")

    updated = client.post(_url(publication["id"], "pull-request/metadata"), headers=WORKER_HEADERS)
    assert updated.status_code == 200, updated.text

    next_title, next_body = "Next title", "Next body"
    next_publication = _next_publication(
        client,
        auth_headers,
        publication,
        base_sha=HEAD_SHA,
        title=next_title,
        body=next_body,
    )
    code_host.pull_head_sha = "2" * 40
    refreshed = client.post(
        _url(next_publication["id"], "pull-request/text"),
        json={"expected_head_sha": "2" * 40},
        headers=WORKER_HEADERS,
    )
    assert refreshed.status_code == 200, refreshed.text
    assert (code_host.title, code_host.body) == (next_title, next_body)
    assert _lineage_text_hashes(next_publication) == (_digest(next_title), _digest(next_body))


@pytest.mark.parametrize("mutation", ["version", "digest"])
def test_text_refresh_does_not_overwrite_a_newer_lineage_baseline(
    seeded: Seeded, auth_headers: dict[str, str], mutation: str
) -> None:
    client, publication, code_host = seeded
    code_host.read_state = PullRequestState.OPEN
    code_host.title = "Old title"
    code_host.body = "Old body"
    proposal = _metadata_only(publication, observed_title="Old title", observed_body="Old body")

    updated = client.post(_url(publication["id"], "pull-request/metadata"), headers=WORKER_HEADERS)
    assert updated.status_code == 200, updated.text
    baseline_title, baseline_body = proposal["title"], proposal["body"]

    next_publication = _next_publication(
        client,
        auth_headers,
        publication,
        base_sha=HEAD_SHA,
        title="New title",
        body="New body",
    )

    async def advance_lineage() -> None:
        async with client.app.state.sessionmaker() as session:
            if mutation == "version":
                await session.execute(
                    text(
                        "UPDATE curie.thread_publication_lineages "
                        "SET version = version + 1 WHERE id = :id"
                    ),
                    {"id": uuid.UUID(next_publication["lineage_id"])},
                )
            else:
                await session.execute(
                    text(
                        "UPDATE curie.thread_publication_lineages "
                        "SET published_title_sha256 = :title, "
                        "published_body_sha256 = :body WHERE id = :id"
                    ),
                    {
                        "id": uuid.UUID(next_publication["lineage_id"]),
                        "title": _digest("Newer title"),
                        "body": _digest("Newer body"),
                    },
                )
            await session.commit()

    code_host.on_update = advance_lineage
    response = client.post(
        _url(next_publication["id"], "pull-request/text"),
        json={"expected_head_sha": HEAD_SHA},
        headers=WORKER_HEADERS,
    )

    assert response.status_code == 200, response.text
    assert code_host.updated[-1] == {"title": "New title", "body": "New body"}
    if mutation == "version":
        assert _lineage_text_hashes(next_publication) == (
            _digest(baseline_title),
            _digest(baseline_body),
        )
    else:
        assert _lineage_text_hashes(next_publication) == (
            _digest("Newer title"),
            _digest("Newer body"),
        )


def test_text_refresh_refuses_a_publication_that_is_not_active(seeded: Seeded) -> None:
    client, publication, code_host = seeded
    code_host.read_state = PullRequestState.OPEN
    _execute(
        "UPDATE curie.publications SET status = 'succeeded' WHERE id = :id",
        {"id": uuid.UUID(publication["id"])},
    )

    response = client.post(
        _url(publication["id"], "pull-request/text"),
        json={"expected_head_sha": HEAD_SHA},
        headers=WORKER_HEADERS,
    )

    assert response.status_code == 409
    assert response.json()["detail"]["code"] == "publication.not_approved"
    assert code_host.updated == []


def test_text_refresh_refuses_a_metadata_only_publication(seeded: Seeded) -> None:
    client, publication, code_host = seeded
    code_host.read_state = PullRequestState.OPEN
    _metadata_only(publication, observed_title="Old title", observed_body="Old body")

    response = client.post(
        _url(publication["id"], "pull-request/text"),
        json={"expected_head_sha": HEAD_SHA},
        headers=WORKER_HEADERS,
    )

    assert response.status_code == 409
    assert response.json()["detail"]["code"] == "publication.not_patch_publication"
    assert code_host.updated == []


def test_text_refresh_refuses_a_base_conflict_merge(
    repair_revision: RepairRevision,
) -> None:
    client, _previous, repair, code_host = repair_revision
    code_host.read_state = PullRequestState.OPEN

    response = client.post(
        _url(repair["id"], "pull-request/text"),
        json={"expected_head_sha": HEAD_SHA},
        headers=WORKER_HEADERS,
    )

    assert response.status_code == 409
    assert response.json()["detail"]["code"] == "publication.not_patch_publication"
    assert code_host.updated == []


def test_text_refresh_refuses_a_terminal_lineage(seeded: Seeded) -> None:
    client, publication, code_host = seeded
    _activate_patch_publication(publication)
    code_host.read_state = PullRequestState.OPEN
    _execute(
        "UPDATE curie.thread_publication_lineages SET status = 'merged' WHERE id = :id",
        {"id": uuid.UUID(publication["lineage_id"])},
    )

    response = client.post(
        _url(publication["id"], "pull-request/text"),
        json={"expected_head_sha": HEAD_SHA},
        headers=WORKER_HEADERS,
    )

    assert response.status_code == 409
    assert response.json()["detail"]["code"] == "publication.lineage_terminal"
    assert code_host.updated == []


def test_text_refresh_refuses_a_lineage_without_a_stored_pull_request(approved: Seeded) -> None:
    client, publication, code_host = approved
    code_host.read_state = PullRequestState.OPEN

    response = client.post(
        _url(publication["id"], "pull-request/text"),
        json={"expected_head_sha": HEAD_SHA},
        headers=WORKER_HEADERS,
    )

    assert response.status_code == 409
    assert response.json()["detail"]["code"] == "publication.pull_request_absent"
    assert code_host.updated == []


def test_recovery_opens_against_the_work_items_recorded_base(
    approved: Seeded,
) -> None:
    """The base the publication Job used to read from BASE_REF is the API's now (#3095)."""

    client, publication, code_host = approved
    _execute(
        "UPDATE curie.work_items SET base_branch = 'next', base_commit = :commit, "
        "base_source = 'label' WHERE id = ("
        "SELECT r.work_item_id FROM curie.execution_requests r "
        "JOIN curie.publications p ON p.execution_request_id = r.id WHERE p.id = :id)",
        {"id": uuid.UUID(publication["id"]), "commit": "e" * 40},
    )

    response = client.post(
        _url(publication["id"], "pull-request"),
        json={"expected_head_sha": HEAD_SHA, "adopt_only": False},
        headers=WORKER_HEADERS,
    )

    assert response.status_code == 200, response.text
    [opened] = code_host.opened
    assert opened["base_ref"] == "next"


def _sha(number: int) -> str:
    return f"{number:040x}"


def _graph_commit(code_host: _CodeHost, sha: str, *parents: str) -> str:
    code_host.commits[sha] = Commit(sha=sha, parents=parents, message="Base history")
    return sha


def _published_parent(publication: dict[str, Any], code_host: _CodeHost, parent: str) -> None:
    code_host.commits[HEAD_SHA] = Commit(
        sha=HEAD_SHA,
        parents=(parent,),
        message=f"Approved patch\n\nCurie-Revision: {publication['id']}\n",
    )


def _verify(client: TestClient, publication: dict[str, Any]) -> Any:
    return client.post(
        _url(publication["id"], "revision-commit"),
        json={
            "commit_sha": HEAD_SHA,
            "revision_id": publication["id"],
            "expected_parent": BASE_SHA,
        },
        headers=WORKER_HEADERS,
    )


def _stored_state(publication: dict[str, Any]) -> dict[str, Any]:
    async def read(session: Any) -> dict[str, Any]:
        result = await session.execute(
            text(
                "SELECT p.base_sha AS original_base, p.expected_prior_head, p.status, "
                "p.version AS publication_version, p.patch_bytes, p.lease_owner, "
                "l.base_sha, l.head_sha, l.pr_number, l.version AS lineage_version, "
                "to_jsonb(p) AS publication, to_jsonb(l) AS lineage, "
                "to_jsonb(r) AS execution_request, to_jsonb(w) AS work_item "
                "FROM curie.publications p JOIN curie.thread_publication_lineages l "
                "ON l.id = p.lineage_id "
                "LEFT JOIN curie.execution_requests r ON r.id = p.execution_request_id "
                "LEFT JOIN curie.work_items w ON w.id = r.work_item_id WHERE p.id = :id"
            ),
            {"id": uuid.UUID(publication["id"])},
        )
        return dict(result.mappings().one())

    return with_session(read)


def _assert_stored_state(
    before: dict[str, Any],
    after: dict[str, Any],
    *,
    opened: bool,
    publication: dict[str, Any],
) -> None:
    if opened:
        lineage = after["lineage"]
        assert lineage["published_title_sha256"] == _digest(publication["title"])
        assert lineage["published_body_sha256"] == _digest(publication["body"])
        after = {
            **after,
            "lineage": {
                **lineage,
                "published_title_sha256": before["lineage"]["published_title_sha256"],
                "published_body_sha256": before["lineage"]["published_body_sha256"],
            },
        }
    assert after == before


@pytest.mark.parametrize("branch", ["main", "next", "release/stable"])
def test_branch_context_uses_the_admitted_branch(approved: Seeded, branch: str) -> None:
    client, publication, code_host = approved
    _execute(
        "UPDATE curie.work_items SET base_branch = :branch WHERE id = ("
        "SELECT r.work_item_id FROM curie.execution_requests r "
        "JOIN curie.publications p ON p.execution_request_id = r.id WHERE p.id = :id)",
        {"id": uuid.UUID(publication["id"]), "branch": branch},
    )
    code_host.head = None

    response = client.get(_url(publication["id"], "branch-head"), headers=WORKER_HEADERS)

    assert response.status_code == 200, response.text
    assert response.headers["Cache-Control"] == "no-store"
    assert response.json() == {"head_sha": None, "base_branch": branch}


def test_branch_context_without_execution_uses_repository_default(approved: Seeded) -> None:
    client, publication, code_host = approved
    _execute(
        "UPDATE curie.publications SET execution_request_id = NULL WHERE id = :id",
        {"id": uuid.UUID(publication["id"])},
    )
    code_host.default_branch = "trunk"

    response = client.get(_url(publication["id"], "branch-head"), headers=WORKER_HEADERS)

    assert response.status_code == 200, response.text
    assert response.json() == {"head_sha": HEAD_SHA, "base_branch": "trunk"}


def test_branch_context_preserves_verified_lineage_base(seeded: Seeded) -> None:
    client, publication, code_host = seeded
    _execute(
        "UPDATE curie.thread_publication_lineages SET base_ref = 'release/stable' WHERE id = :id",
        {"id": uuid.UUID(publication["lineage_id"])},
    )
    code_host.default_branch = "unrelated-default"

    response = client.get(_url(publication["id"], "branch-head"), headers=WORKER_HEADERS)

    assert response.status_code == 200, response.text
    assert response.json()["base_branch"] == "release/stable"


@pytest.mark.parametrize(
    ("branch", "source", "commit"),
    [
        ("", "default", BASE_SHA),
        ("refs/heads//main", "default", BASE_SHA),
        ("bad..branch", "default", BASE_SHA),
        ("x" * 1025, "default", BASE_SHA),
        ("main", "default", "not-a-sha"),
        ("main", "default", "A" * 40),
    ],
)
def test_malformed_admitted_base_cannot_use_repository_default(
    factory_approved: Seeded, branch: str, source: str, commit: str
) -> None:
    client, publication, code_host = factory_approved
    _execute(
        "UPDATE curie.work_items SET base_branch = :branch, base_source = :source, "
        "base_commit = :commit "
        "WHERE id = ("
        "SELECT r.work_item_id FROM curie.execution_requests r "
        "JOIN curie.publications p ON p.execution_request_id = r.id WHERE p.id = :id)",
        {"id": uuid.UUID(publication["id"]), "branch": branch, "source": source, "commit": commit},
    )
    before = _stored_state(publication)

    response = client.get(_url(publication["id"], "branch-head"), headers=WORKER_HEADERS)

    assert response.status_code in (409, 503), response.text
    assert code_host.opened == []
    assert _stored_state(publication) == before

    _execute(
        "UPDATE curie.work_items SET base_branch = 'main', base_source = 'default', "
        "base_commit = :base WHERE id = ("
        "SELECT r.work_item_id FROM curie.execution_requests r "
        "JOIN curie.publications p ON p.execution_request_id = r.id WHERE p.id = :id)",
        {"id": uuid.UUID(publication["id"]), "base": BASE_SHA},
    )
    healthy = client.get(_url(publication["id"], "branch-head"), headers=WORKER_HEADERS)
    assert healthy.status_code == 200, healthy.text
    assert healthy.json()["base_branch"] == "main"
    verified = _verify(client, publication)
    assert verified.status_code == 200, verified.text


@pytest.mark.parametrize(
    ("branch", "source", "commit"),
    [
        (None, "default", BASE_SHA),
        ("main", None, BASE_SHA),
        ("main", "default", None),
        (None, None, BASE_SHA),
        (None, "default", None),
        ("main", None, None),
        ("main", "unknown", BASE_SHA),
    ],
)
def test_partial_or_invalid_base_authority_cannot_use_repository_default(
    factory_approved: Seeded, branch: str | None, source: str | None, commit: str | None
) -> None:
    from curie_api.models import ExecutionRequest, Publication, ThreadPublicationLineage, WorkItem
    from curie_api.publication_verification import stored_publication_base_ref

    _, publication, code_host = factory_approved
    before = _stored_state(publication)

    async def classify(session: Any) -> None:
        stored = await session.get(Publication, uuid.UUID(publication["id"]))
        assert stored is not None
        execution = await session.get(ExecutionRequest, stored.execution_request_id)
        assert execution is not None
        item = await session.get(WorkItem, execution.work_item_id)
        lineage = await session.get(ThreadPublicationLineage, stored.lineage_id)
        assert item is not None and lineage is not None
        item.base_branch, item.base_source, item.base_commit = branch, source, commit

        with pytest.raises(Unavailable, match="publication_base_branch_unproved"):
            stored_publication_base_ref(stored, lineage, execution, item)

    with_session(classify)
    assert code_host.opened == []
    assert _stored_state(publication) == before


@pytest.mark.parametrize("failure", ["empty", "malformed", "outage"])
def test_repository_default_base_failure_can_retry(approved: Seeded, failure: str) -> None:
    client, publication, code_host = approved
    _execute(
        "UPDATE curie.work_items SET base_branch = NULL, base_source = NULL, "
        "base_commit = NULL WHERE id = ("
        "SELECT r.work_item_id FROM curie.execution_requests r "
        "JOIN curie.publications p ON p.execution_request_id = r.id WHERE p.id = :id)",
        {"id": uuid.UUID(publication["id"])},
    )
    code_host.default_branch = {"empty": "", "malformed": "bad..branch", "outage": "trunk"}[failure]
    if failure == "outage":
        code_host.fail = Unavailable("github_unavailable")
    before = _stored_state(publication)

    refused = client.get(_url(publication["id"], "branch-head"), headers=WORKER_HEADERS)

    assert refused.status_code == 503, refused.text
    assert code_host.opened == []
    assert _stored_state(publication) == before
    code_host.default_branch, code_host.fail = "trunk", None
    healthy = client.get(_url(publication["id"], "branch-head"), headers=WORKER_HEADERS)
    assert healthy.status_code == 200, healthy.text
    assert healthy.json() == {"head_sha": HEAD_SHA, "base_branch": "trunk"}
    verified = _verify(client, publication)
    assert verified.status_code == 200, verified.text


@pytest.mark.parametrize("missing", ["execution-request", "work-item"])
def test_missing_execution_relation_cannot_use_repository_default(
    approved: Seeded, missing: str
) -> None:
    client, publication, code_host = approved
    original = with_session(
        lambda session: session.scalar(
            text("SELECT execution_request_id FROM curie.publications WHERE id = :id"),
            {"id": uuid.UUID(publication["id"])},
        )
    )
    assert original is not None
    query = (
        "UPDATE curie.publications SET execution_request_id = :missing WHERE id = :id"
        if missing == "execution-request"
        else "UPDATE curie.execution_requests SET work_item_id = :missing, "
        "coding_instructions_selection_id = :missing WHERE id = :request"
    )
    work_item_id = with_session(
        lambda session: session.scalar(
            text("SELECT work_item_id FROM curie.execution_requests WHERE id = :id"),
            {"id": original},
        )
    )

    async def break_relation(session: Any) -> None:
        # Inject a dangling persisted relation, without replacing the reader (#4943).
        await session.execute(text("SET LOCAL session_replication_role = replica"))
        await session.execute(
            text(query),
            {"id": uuid.UUID(publication["id"]), "request": original, "missing": uuid.uuid4()},
        )
        await session.commit()

    with_session(break_relation)
    before = _stored_state(publication)
    try:
        response = client.get(_url(publication["id"], "branch-head"), headers=WORKER_HEADERS)
        assert response.status_code in (409, 503), response.text
        assert code_host.opened == []
        assert _stored_state(publication) == before
    finally:
        if missing == "execution-request":
            _execute(
                "UPDATE curie.publications SET execution_request_id = :request WHERE id = :id",
                {"id": uuid.UUID(publication["id"]), "request": original},
            )
        else:

            async def restore_relation(session: Any) -> None:
                await session.execute(text("SET LOCAL session_replication_role = replica"))
                await session.execute(
                    text(
                        "UPDATE curie.execution_requests SET work_item_id = :item, "
                        "coding_instructions_selection_id = :item "
                        "WHERE id = :request"
                    ),
                    {"item": work_item_id, "request": original},
                )
                await session.commit()

            with_session(restore_relation)
    healthy = client.get(_url(publication["id"], "branch-head"), headers=WORKER_HEADERS)
    assert healthy.status_code == 200, healthy.text


@pytest.mark.parametrize("scenario", ["unchanged", "moved", "moved-again", "merge-parent"])
def test_first_publication_proves_both_ancestry_relations(approved: Seeded, scenario: str) -> None:
    client, publication, code_host = approved
    parent = BASE_SHA
    if scenario != "unchanged":
        if scenario == "merge-parent":
            other = _graph_commit(code_host, _sha(21))
            parent = _graph_commit(code_host, _sha(22), other, BASE_SHA)
            # Membership also needs an all-parent path, independently of O <= P.
            code_host.base_head = _graph_commit(code_host, _sha(23), other, parent)
        else:
            parent = _graph_commit(code_host, _sha(24), BASE_SHA)
            code_host.base_head = parent
            if scenario == "moved-again":
                code_host.base_head = _graph_commit(code_host, _sha(25), parent)
    _published_parent(publication, code_host, parent)
    before = _stored_state(publication)

    response = _verify(client, publication)

    assert response.status_code == 200, response.text
    assert response.headers["Cache-Control"] == "no-store"
    assert response.json() == {"commit_sha": HEAD_SHA, "parent_sha": parent}
    assert len(code_host.reads) == len(set(code_host.reads))
    assert _stored_state(publication) == before


def test_merge_heavy_first_parent_history_stays_within_a_small_read_count(approved: Seeded) -> None:
    client, publication, code_host = approved
    mainline = BASE_SHA
    parent = BASE_SHA
    for merge in range(24):
        side = mainline
        for commit in range(80):
            side = _graph_commit(code_host, _sha(1000 + merge * 100 + commit), side)
        mainline = _graph_commit(code_host, _sha(5000 + merge), mainline, side)
        if merge == 11:
            parent = mainline
    code_host.base_head = mainline
    _published_parent(publication, code_host, parent)

    response = _verify(client, publication)

    assert response.status_code == 200, response.text
    assert response.json() == {"commit_sha": HEAD_SHA, "parent_sha": parent}
    assert len(code_host.reads) <= 30
    assert len(code_host.reads) == len(set(code_host.reads))


@pytest.mark.parametrize("scenario", ["off-branch", "unrelated", "rewound"])
def test_first_publication_rejects_a_parent_outside_the_authoritative_base(
    approved: Seeded, scenario: str
) -> None:
    client, publication, code_host = approved
    parent = _graph_commit(code_host, _sha(31), BASE_SHA)
    code_host.base_head = _graph_commit(code_host, _sha(32), BASE_SHA)
    if scenario == "unrelated":
        parent = _graph_commit(code_host, _sha(33))
        code_host.base_head = parent
    elif scenario == "rewound":
        code_host.base_head = BASE_SHA
    _published_parent(publication, code_host, parent)
    before = _stored_state(publication)

    for suffix in ("revision-commit", "pull-request"):
        response = (
            _verify(client, publication)
            if suffix == "revision-commit"
            else client.post(
                _url(publication["id"], suffix),
                json={"expected_head_sha": HEAD_SHA, "adopt_only": False},
                headers=WORKER_HEADERS,
            )
        )
        assert response.status_code == 409, response.text
        assert response.json()["detail"]["code"] == "publication.base_ancestry_mismatch"
        assert code_host.opened == []
        assert _stored_state(publication) == before


@pytest.mark.parametrize("defect", ["sha", "marker", "inline-marker", "no-parent", "merge"])
def test_first_publication_still_requires_exact_marker_sha_and_single_parent(
    approved: Seeded, defect: str
) -> None:
    client, publication, code_host = approved
    values: dict[str, Any] = {
        "sha": HEAD_SHA,
        "parents": (BASE_SHA,),
        "message": f"Publish\n\nCurie-Revision: {publication['id']}\n",
    }
    if defect == "sha":
        values["sha"] = _sha(40)
    elif defect == "marker":
        values["message"] = f"Curie-Revision: {uuid.uuid4()}\n"
    elif defect == "inline-marker":
        values["message"] = f"Quoted Curie-Revision: {publication['id']} inline\n"
    else:
        values["parents"] = () if defect == "no-parent" else (BASE_SHA, _sha(41))
    code_host.commits[HEAD_SHA] = Commit(**values)
    before = _stored_state(publication)

    response = _verify(client, publication)

    assert response.status_code == 409, response.text
    assert response.json()["detail"]["code"] == "publication.revision_mismatch"
    assert _stored_state(publication) == before
    assert code_host.opened == []
    recovery = client.post(
        _url(publication["id"], "pull-request"),
        json={"expected_head_sha": HEAD_SHA, "adopt_only": False},
        headers=WORKER_HEADERS,
    )
    assert recovery.status_code == 409, recovery.text
    assert recovery.json()["detail"]["code"] == "publication.revision_mismatch"
    assert code_host.opened == []
    assert _stored_state(publication) == before
    _published_parent(publication, code_host, BASE_SHA)
    assert _verify(client, publication).status_code == 200


@pytest.mark.parametrize("defect", ["missing-branch", "missing-commit", "wrong-sha", "bad-parent"])
def test_unreadable_or_malformed_ancestry_fails_closed_and_healthy_retry_progresses(
    approved: Seeded, defect: str
) -> None:
    client, publication, code_host = approved
    parent = _graph_commit(code_host, _sha(51), BASE_SHA)
    code_host.base_head = parent
    _published_parent(publication, code_host, parent)
    if defect == "missing-branch":
        code_host.base_head = None
    elif defect == "missing-commit":
        del code_host.commits[parent]
    elif defect == "wrong-sha":
        code_host.commits[parent] = Commit(sha=_sha(52), parents=(BASE_SHA,), message="wrong")
    else:
        code_host.commits[parent] = Commit(sha=parent, parents=("not-a-sha",), message="bad")
    before = _stored_state(publication)

    refused = _verify(client, publication)

    assert refused.status_code == 503, refused.text
    assert refused.json()["detail"]["code"] == "publication.code_host_unavailable"
    assert "publication_ancestry_unproved" in refused.json()["detail"]["message"]
    assert _stored_state(publication) == before
    assert code_host.opened == []
    recovery = client.post(
        _url(publication["id"], "pull-request"),
        json={"expected_head_sha": HEAD_SHA, "adopt_only": False},
        headers=WORKER_HEADERS,
    )
    assert recovery.status_code == 503, recovery.text
    assert "publication_ancestry_unproved" in recovery.json()["detail"]["message"]
    assert code_host.opened == []
    assert _stored_state(publication) == before
    _graph_commit(code_host, parent, BASE_SHA)
    code_host.base_head = parent
    healthy = _verify(client, publication)
    assert healthy.status_code == 200, healthy.text
    assert healthy.json()["parent_sha"] == parent


def test_ancestry_read_budget_is_shared_by_both_proofs(approved: Seeded) -> None:
    client, publication, code_host = approved
    cursor = BASE_SHA
    for index in range(1100):
        cursor = _graph_commit(code_host, _sha(10000 + index), cursor)
        if index == 599:
            _published_parent(publication, code_host, cursor)
            parent = cursor
    code_host.base_head = cursor
    before = _stored_state(publication)

    response = _verify(client, publication)

    # Depth costs nothing: both relations are one forge question each (#5094).
    assert response.status_code == 200, response.text
    assert response.json() == {"commit_sha": HEAD_SHA, "parent_sha": parent}
    assert code_host.reads == [HEAD_SHA]
    assert code_host.ancestry_calls == [(BASE_SHA, parent), (parent, cursor)]
    assert _stored_state(publication) == before
    assert code_host.opened == []
    code_host.base_head = BASE_SHA
    _published_parent(publication, code_host, BASE_SHA)
    assert _verify(client, publication).status_code == 200


def test_ancestry_has_a_whole_operation_deadline_and_can_retry(approved: Seeded) -> None:
    client, publication, code_host = approved
    intermediate = _graph_commit(code_host, _sha(59), BASE_SHA)
    parent = _graph_commit(code_host, _sha(60), intermediate)
    code_host.base_head = parent
    _published_parent(publication, code_host, parent)
    # The HTTP client timeout is the bound; it surfaces from the forge as Unavailable.
    code_host.ancestry_fail = Unavailable("github_timeout")
    before = _stored_state(publication)

    response = _verify(client, publication)

    assert response.status_code == 503, response.text
    assert response.json()["detail"]["code"] == "publication.code_host_unavailable"
    assert "publication_ancestry_unproved" in response.json()["detail"]["message"]
    assert _stored_state(publication) == before
    assert code_host.opened == []
    code_host.ancestry_fail = None
    assert _verify(client, publication).status_code == 200


@pytest.mark.parametrize("operation", ["revision-commit", "pull-request"])
def test_paced_ancestry_obeys_wallclock_limit_below_read_cap_and_same_graph_retry_progresses(
    approved: Seeded, operation: str
) -> None:
    client, publication, code_host = approved
    cursor = BASE_SHA
    parent = BASE_SHA
    for index in range(120):
        cursor = _graph_commit(code_host, _sha(20000 + index), cursor)
        if index == 59:
            parent = cursor
    code_host.base_head = cursor
    _published_parent(publication, code_host, parent)
    # Slow commit reads no longer matter: only the publication commit is read.
    code_host.read_delay = 0.1
    before = _stored_state(publication)
    body = (
        {"commit_sha": HEAD_SHA, "revision_id": publication["id"], "expected_parent": BASE_SHA}
        if operation == "revision-commit"
        else {"expected_head_sha": HEAD_SHA, "adopt_only": False}
    )

    response = client.post(_url(publication["id"], operation), json=body, headers=WORKER_HEADERS)

    assert response.status_code == 200, response.text
    assert code_host.reads == [HEAD_SHA]
    assert len(code_host.ancestry_calls) == 2
    if operation == "revision-commit":
        assert response.json() == {"commit_sha": HEAD_SHA, "parent_sha": parent}
        assert code_host.opened == []
    else:
        assert len(code_host.opened) == 1
    _assert_stored_state(
        before,
        _stored_state(publication),
        opened=operation == "pull-request",
        publication=publication,
    )

    code_host.base_head = _graph_commit(code_host, _sha(21000), BASE_SHA)
    _published_parent(publication, code_host, code_host.base_head)
    code_host.reads.clear()
    code_host.ancestry_calls.clear()
    code_host.opened.clear()
    paced = client.post(_url(publication["id"], operation), json=body, headers=WORKER_HEADERS)

    assert paced.status_code == 200, paced.text
    assert code_host.reads == [HEAD_SHA]
    assert len(code_host.ancestry_calls) == 2
    if operation == "revision-commit":
        assert paced.json() == {"commit_sha": HEAD_SHA, "parent_sha": code_host.base_head}
    else:
        assert len(code_host.opened) == 1
    _assert_stored_state(
        before,
        _stored_state(publication),
        opened=operation == "pull-request",
        publication=publication,
    )

    code_host.base_head = cursor
    _published_parent(publication, code_host, parent)
    code_host.read_delay = 0
    code_host.reads.clear()
    code_host.ancestry_calls.clear()
    code_host.opened.clear()
    healthy = client.post(_url(publication["id"], operation), json=body, headers=WORKER_HEADERS)

    assert healthy.status_code == 200, healthy.text
    assert code_host.reads == [HEAD_SHA]
    assert len(code_host.ancestry_calls) == 2
    if operation == "revision-commit":
        assert healthy.json() == {"commit_sha": HEAD_SHA, "parent_sha": parent}
        assert code_host.opened == []
    else:
        assert len(code_host.opened) == 1
        assert code_host.opened[0]["base_ref"] == "main"
    _assert_stored_state(
        before,
        _stored_state(publication),
        opened=operation == "pull-request",
        publication=publication,
    )


def test_first_publication_ancestry_is_constant_forge_calls_when_the_base_is_100_commits_ahead(
    approved: Seeded,
) -> None:
    # Fix pin for #5094: a base that moved while the agent worked cost one commit read per
    # commit, ran past the deadline on a healthy forge, and answered 503.
    client, publication, code_host = approved
    parent = _graph_commit(code_host, _sha(30000), BASE_SHA)
    tip = parent
    for index in range(1, 121):
        side = _graph_commit(code_host, _sha(31000 + index), tip)
        tip = _graph_commit(code_host, _sha(30000 + index), tip, side) if index % 10 == 0 else side
    code_host.base_head = tip
    _published_parent(publication, code_host, parent)
    before = _stored_state(publication)

    for operation in ("revision-commit", "pull-request"):
        code_host.reads.clear()
        code_host.ancestry_calls.clear()
        body = (
            {"commit_sha": HEAD_SHA, "revision_id": publication["id"], "expected_parent": BASE_SHA}
            if operation == "revision-commit"
            else {"expected_head_sha": HEAD_SHA, "adopt_only": False}
        )

        response = client.post(
            _url(publication["id"], operation), json=body, headers=WORKER_HEADERS
        )

        assert response.status_code == 200, (operation, response.text)
        assert code_host.reads == [HEAD_SHA], operation
        assert code_host.ancestry_calls == [(BASE_SHA, parent), (parent, tip)], operation
        if operation == "revision-commit":
            assert response.json() == {"commit_sha": HEAD_SHA, "parent_sha": parent}
            assert code_host.opened == []
        else:
            assert len(code_host.opened) == 1
            assert code_host.opened[0]["base_ref"] == "main"
    _assert_stored_state(
        before,
        _stored_state(publication),
        opened=True,
        publication=publication,
    )


def test_provider_outage_does_not_settle_or_open_and_retry_is_live(approved: Seeded) -> None:
    client, publication, code_host = approved
    parent = _graph_commit(code_host, _sha(69), BASE_SHA)
    code_host.base_head = parent
    _published_parent(publication, code_host, parent)
    before = _stored_state(publication)

    async def unavailable_after_revision_read() -> None:
        code_host.fail = Unavailable("provider_unavailable")

    code_host.on_read = unavailable_after_revision_read

    response = _verify(client, publication)

    assert response.status_code == 503, response.text
    assert "publication_ancestry_unproved" in response.json()["detail"]["message"]
    assert _stored_state(publication) == before
    assert code_host.opened == []
    code_host.fail = None
    assert _verify(client, publication).status_code == 200


def test_later_revision_never_uses_first_publication_ancestry_relaxation(seeded: Seeded) -> None:
    client, publication, code_host = seeded
    parent = _graph_commit(code_host, _sha(70), BASE_SHA)
    code_host.base_head = parent
    _published_parent(publication, code_host, parent)
    before = _stored_state(publication)

    refused = _verify(client, publication)

    assert refused.status_code == 409, refused.text
    assert refused.json()["detail"]["code"] == "publication.revision_mismatch"
    assert _stored_state(publication) == before
    _published_parent(publication, code_host, BASE_SHA)
    accepted = _verify(client, publication)
    assert accepted.status_code == 200, accepted.text
    assert accepted.json() == {"commit_sha": HEAD_SHA, "parent_sha": BASE_SHA}


def test_base_can_advance_after_push_before_opening_without_changing_actual_parent(
    approved: Seeded,
) -> None:
    client, publication, code_host = approved
    parent = _graph_commit(code_host, _sha(80), BASE_SHA)
    _published_parent(publication, code_host, parent)
    code_host.base_head = parent
    assert _verify(client, publication).json()["parent_sha"] == parent
    code_host.base_head = _graph_commit(code_host, _sha(81), parent)

    opened = client.post(
        _url(publication["id"], "pull-request"),
        json={"expected_head_sha": HEAD_SHA, "adopt_only": False},
        headers=WORKER_HEADERS,
    )

    assert opened.status_code == 200, opened.text
    assert len(code_host.opened) == 1
    assert code_host.opened[0]["base_ref"] == "main"
    assert _verify(client, publication).json()["parent_sha"] == parent


def test_headless_lineage_with_a_later_revision_number_is_still_a_first_publication(
    approved: Seeded,
) -> None:
    client, publication, code_host = approved
    _execute(
        "UPDATE curie.publications SET revision_number = 2 WHERE id = :id",
        {"id": uuid.UUID(publication["id"])},
    )
    _execute(
        "UPDATE curie.thread_publication_lineages SET latest_revision = 2 WHERE id = :id",
        {"id": uuid.UUID(publication["lineage_id"])},
    )
    parent = _graph_commit(code_host, _sha(90), BASE_SHA)
    code_host.base_head = parent
    _published_parent(publication, code_host, parent)

    response = _verify(client, publication)

    assert response.status_code == 200, response.text
    assert response.json()["parent_sha"] == parent


@pytest.mark.parametrize("partial", ["head-only", "pr-only"])
def test_partial_lineage_identity_cannot_be_classified_as_first_publication(
    approved: Seeded, partial: str
) -> None:
    client, publication, code_host = approved
    if partial == "head-only":
        assignment = "head_sha = :head"
        params: dict[str, Any] = {"head": HEAD_SHA}
    else:
        assignment = "pr_number = :number, pr_url = :url"
        params = {"number": PR_NUMBER, "url": PR_URL}
    _execute(
        f"UPDATE curie.thread_publication_lineages SET {assignment} WHERE id = :id",
        {**params, "id": uuid.UUID(publication["lineage_id"])},
    )
    parent = _graph_commit(code_host, _sha(91), BASE_SHA)
    code_host.base_head = parent
    _published_parent(publication, code_host, parent)
    before = _stored_state(publication)

    response = _verify(client, publication)

    assert response.status_code == 409, response.text
    assert _stored_state(publication) == before
    assert code_host.opened == []


def test_worker_cannot_choose_the_parent_that_the_api_should_trust(approved: Seeded) -> None:
    client, publication, code_host = approved
    parent = _graph_commit(code_host, _sha(92), BASE_SHA)
    code_host.base_head = parent
    _published_parent(publication, code_host, parent)

    response = client.post(
        _url(publication["id"], "revision-commit"),
        json={"commit_sha": HEAD_SHA, "revision_id": publication["id"], "expected_parent": parent},
        headers=WORKER_HEADERS,
    )

    assert response.status_code == 409, response.text
    assert response.json()["detail"]["code"] == "publication.revision_mismatch"
    assert code_host.reads == []
    assert _verify(client, publication).status_code == 200


def test_first_publication_requires_the_stored_expected_parent_to_equal_its_approved_base(
    approved: Seeded,
) -> None:
    client, publication, code_host = approved
    parent = _graph_commit(code_host, _sha(93), BASE_SHA)
    code_host.base_head = parent
    _published_parent(publication, code_host, parent)
    _execute(
        "UPDATE curie.publications SET expected_prior_head = :parent WHERE id = :id",
        {"id": uuid.UUID(publication["id"]), "parent": parent},
    )
    before = _stored_state(publication)

    response = client.post(
        _url(publication["id"], "revision-commit"),
        json={"commit_sha": HEAD_SHA, "revision_id": publication["id"], "expected_parent": parent},
        headers=WORKER_HEADERS,
    )

    assert response.status_code == 409, response.text
    assert _stored_state(publication) == before
    assert code_host.opened == []


@pytest.mark.parametrize("base", [None, "", "x" * 1025])
def test_branch_response_requires_a_bounded_nonempty_base_branch(base: str | None) -> None:
    from curie_api.schemas.publications import PublicationBranchHeadOut
    from pydantic import ValidationError

    payload = {"head_sha": None, **({"base_branch": base} if base is not None else {})}
    with pytest.raises(ValidationError):
        PublicationBranchHeadOut.model_validate(payload)
    assert (
        PublicationBranchHeadOut.model_validate(
            {
                "head_sha": None,
                "base_branch": "release/stable",
            }
        ).base_branch
        == "release/stable"
    )


@pytest.mark.parametrize("parent", [None, "", "invalid", "A" * 40, "a" * 39, "a" * 65])
@pytest.mark.parametrize("field", ["commit_sha", "parent_sha"])
def test_revision_response_requires_full_lowercase_commit_ids(
    parent: str | None, field: str
) -> None:
    from curie_api.schemas.publications import PublicationRevisionOut
    from pydantic import ValidationError

    payload = {"commit_sha": HEAD_SHA, "parent_sha": BASE_SHA}
    if parent is None:
        del payload[field]
    else:
        payload[field] = parent
    with pytest.raises(ValidationError):
        PublicationRevisionOut.model_validate(payload)
    assert (
        PublicationRevisionOut.model_validate(
            {
                "commit_sha": HEAD_SHA,
                "parent_sha": BASE_SHA,
            }
        ).parent_sha
        == BASE_SHA
    )


_REPAIR_MODE = "base_conflict_merge"
_ADMITTED_BASE = _sha(600)
_LATER_BASE = _sha(601)
_REPAIRED_HEAD = _sha(602)
_FOREIGN = _sha(603)


def _repair_graph(code_host: _CodeHost, revision_id: uuid.UUID) -> None:
    _graph_commit(code_host, BASE_SHA)
    _graph_commit(code_host, HEAD_SHA, BASE_SHA)
    _graph_commit(code_host, _ADMITTED_BASE, BASE_SHA)
    _graph_commit(code_host, _LATER_BASE, _ADMITTED_BASE)
    _graph_commit(code_host, _FOREIGN)
    code_host.commits[_REPAIRED_HEAD] = Commit(
        sha=_REPAIRED_HEAD,
        parents=(HEAD_SHA, _ADMITTED_BASE),
        message=f"Resolve release tag conflict\n\nCurie-Revision: {revision_id}\n",
    )
    code_host.head = _REPAIRED_HEAD
    code_host.base_head = _LATER_BASE


def _in_memory_repair() -> tuple[Publication, _CodeHost, RepositoryRef]:
    lineage = ThreadPublicationLineage(
        id=uuid.uuid4(),
        status="open",
        version=4,
        latest_revision=2,
        pr_number=PR_NUMBER,
        base_ref="release/stable",
        base_sha=BASE_SHA,
        head_sha=HEAD_SHA,
    )
    publication = Publication(
        id=uuid.uuid4(),
        status="running",
        version=7,
        revision_number=2,
        publication_mode=_REPAIR_MODE,
        expected_merge_sha=_REPAIRED_HEAD,
        expected_prior_head=HEAD_SHA,
        base_sha=_ADMITTED_BASE,
        adoptable_revision_ids=[],
        lineage_id=lineage.id,
        lineage=lineage,
    )
    code_host = _CodeHost()
    _repair_graph(code_host, publication.id)
    repository = RepositoryRef("github", "github.com", "101", REPO, default_branch="main")
    return publication, code_host, repository


@pytest.mark.parametrize("tip", [_ADMITTED_BASE, _LATER_BASE], ids=["admitted-tip", "advanced"])
def test_repair_commit_proves_both_parents_against_the_original_named_base(tip: str) -> None:
    publication, code_host, repository = _in_memory_repair()
    code_host.base_head = tip
    proof = asyncio.run(
        verify_publication_commit(
            code_host,
            repository,
            publication,
            commit_sha=_REPAIRED_HEAD,
            base_branch="release/stable",
            revision_ids=frozenset({publication.id}),
        )
    )

    assert publication.lineage is not None
    assert proof == VerifiedPublicationCommit(
        publication_id=publication.id,
        publication_version=7,
        lineage_id=publication.lineage.id,
        lineage_version=4,
        approved_base_sha=_ADMITTED_BASE,
        expected_prior_head=HEAD_SHA,
        commit_sha=_REPAIRED_HEAD,
        parent_sha=HEAD_SHA,
        second_parent_sha=_ADMITTED_BASE,
        base_branch="release/stable",
        first_publication=False,
    )
    assert code_host.branch_reads == ["release/stable"]


@pytest.mark.parametrize(
    ("defect", "refusal"),
    [
        ("unprepared", "revision_mismatch"),
        ("different-prepared-commit", "revision_mismatch"),
        ("one-parent", "revision_mismatch"),
        ("reversed-parents", "revision_mismatch"),
        ("foreign-parent", "revision_mismatch"),
        ("extra-parent", "revision_mismatch"),
        ("ordinary-merge", "revision_mismatch"),
        ("stale-lineage-head", "revision_mismatch"),
        ("duplicate-marker", "revision_mismatch"),
        ("extra-foreign-marker", "revision_mismatch"),
        ("marker-suffix", "revision_mismatch"),
        ("adopted-marker", "revision_mismatch"),
        ("retarget", "revision_mismatch"),
        ("foreign-lineage-base", "base_ancestry_mismatch"),
        ("admitted-tip-off-base", "base_ancestry_mismatch"),
        ("old-head-already-contains-base", "base_ancestry_mismatch"),
    ],
)
def test_repair_commit_refuses_unproved_merge_authority(defect: str, refusal: str) -> None:
    publication, code_host, repository = _in_memory_repair()
    commit = code_host.commits[_REPAIRED_HEAD]
    marker = f"Curie-Revision: {publication.id}"
    revision_id = publication.id
    base_branch = "release/stable"
    if defect == "unprepared":
        publication.expected_merge_sha = None
    elif defect == "different-prepared-commit":
        publication.expected_merge_sha = _FOREIGN
    elif defect == "one-parent":
        commit = replace(commit, parents=(HEAD_SHA,))
    elif defect == "reversed-parents":
        commit = replace(commit, parents=(_ADMITTED_BASE, HEAD_SHA))
    elif defect == "foreign-parent":
        commit = replace(commit, parents=(HEAD_SHA, _FOREIGN))
    elif defect == "extra-parent":
        commit = replace(commit, parents=(HEAD_SHA, _ADMITTED_BASE, _FOREIGN))
    elif defect == "ordinary-merge":
        publication.publication_mode = None
    elif defect == "stale-lineage-head":
        assert publication.lineage is not None
        publication.lineage.head_sha = _FOREIGN
    elif defect == "duplicate-marker":
        commit = replace(commit, message=f"{marker}\n{marker}\n")
    elif defect == "extra-foreign-marker":
        commit = replace(commit, message=f"{marker}\nCurie-Revision: {uuid.uuid4()}\n")
    elif defect == "marker-suffix":
        commit = replace(commit, message=f"{marker} suffix\n")
    elif defect == "adopted-marker":
        revision_id = uuid.uuid4()
        publication.adoptable_revision_ids = [revision_id]
        commit = replace(commit, message=f"Curie-Revision: {revision_id}\n")
    elif defect == "retarget":
        base_branch = "main"
    elif defect == "foreign-lineage-base":
        _graph_commit(code_host, _ADMITTED_BASE, _FOREIGN)
    elif defect == "admitted-tip-off-base":
        _graph_commit(code_host, _LATER_BASE, BASE_SHA)
    elif defect == "old-head-already-contains-base":
        _graph_commit(code_host, HEAD_SHA, BASE_SHA, _ADMITTED_BASE)
    code_host.commits[_REPAIRED_HEAD] = commit

    with pytest.raises(PullRequestRefused) as exc:
        asyncio.run(
            verify_publication_commit(
                code_host,
                repository,
                publication,
                commit_sha=_REPAIRED_HEAD,
                base_branch=base_branch,
                revision_ids=frozenset({revision_id}),
            )
        )

    assert exc.value.code == refusal


RepairRevision = tuple[TestClient, dict[str, Any], dict[str, Any], _CodeHost]


@pytest.fixture
def repair_revision(seeded: Seeded) -> RepairRevision:
    return _insert_repair_revision(seeded, patch=b"release tag conflict repair")


def _insert_repair_revision(seeded: Seeded, *, patch: bytes | None) -> RepairRevision:
    client, previous, code_host = seeded
    revision_id = uuid.uuid4()

    async def insert(session: AsyncSession) -> None:
        original = await publication_queries.get_publication(
            session, uuid.UUID(previous["id"]), tenant_id=None
        )
        assert original is not None and original.lineage is not None
        lineage = original.lineage
        approved = await session.get(Approval, original.approval_id)
        assert approved is not None
        approval = Approval(
            agent_id=lineage.agent_id,
            conversation_id=approved.conversation_id,
            author=approved.author,
            summary="Apply the release tag conflict repair",
            status=ApprovalStatus.approved,
            purpose="publication",
            dedupe_key=f"repair-{revision_id}",
            reply_kind=original.reply_kind,
            reply_channel=original.reply_channel,
            resolved_at=datetime.now(UTC).replace(tzinfo=None),
        )
        lineage.latest_revision += 1
        lineage.version += 1
        session.add(
            Publication(
                id=revision_id,
                approval=approval,
                deployment_id=original.deployment_id,
                workspace_conversation_id=original.workspace_conversation_id,
                lineage=lineage,
                revision_number=lineage.latest_revision,
                publication_mode=_REPAIR_MODE,
                expected_prior_head=HEAD_SHA,
                base_sha=_ADMITTED_BASE,
                status="running",
                lease_owner="repair-test-worker",
                lease_expires_at=datetime.now(UTC).replace(tzinfo=None) + timedelta(minutes=1),
                repo_full_name=REPO,
                title=original.title,
                body=original.body,
                patch_bytes=patch,
                changed_paths=["release_tag.py"],
                reply_kind=original.reply_kind,
                reply_channel=original.reply_channel,
            )
        )
        await session.commit()

    with_session(insert)
    _repair_graph(code_host, revision_id)
    return client, previous, {"id": str(revision_id)}, code_host


@pytest.mark.parametrize("patch", [None, b""])
def test_database_requires_patch_bytes_for_a_runnable_conflict_publication(
    seeded: Seeded, patch: bytes | None
) -> None:
    with pytest.raises(IntegrityError, match="publications_conflict_mode_ck"):
        _insert_repair_revision(seeded, patch=patch)


def test_database_preserves_the_approved_patch_until_terminal_cleanup(
    repair_revision: RepairRevision,
) -> None:
    _, _, repair, _ = repair_revision
    approved = _stored_state(repair)["patch_bytes"]
    update_patch = "UPDATE curie.publications SET patch_bytes = :patch WHERE id = :id"
    for replacement in (b"changed", b"", None):
        with pytest.raises(IntegrityError):
            _execute(update_patch, {"patch": replacement, "id": repair["id"]})
        assert _stored_state(repair)["patch_bytes"] == approved
    _execute(
        "UPDATE curie.publications SET status = 'failed', patch_bytes = NULL WHERE id = :id",
        {"id": repair["id"]},
    )
    assert _stored_state(repair)["patch_bytes"] is None
    with pytest.raises(IntegrityError):
        _execute(update_patch, {"patch": approved, "id": repair["id"]})


def _record_merge_sha(publication: dict[str, Any], sha: str | None) -> None:
    _execute(
        "UPDATE curie.publications SET expected_merge_sha = :sha WHERE id = :id",
        {"sha": sha, "id": publication["id"]},
    )


def test_database_only_records_one_valid_merge_sha_for_a_conflict(
    repair_revision: RepairRevision,
) -> None:
    _, previous, repair, _ = repair_revision
    with pytest.raises(IntegrityError, match="publications_expected_merge_sha_ck"):
        _record_merge_sha(previous, _REPAIRED_HEAD)
    for invalid in (HEAD_SHA, _ADMITTED_BASE, "A" * 40, "?" * 40, "a" * 39, "a" * 65):
        with pytest.raises(IntegrityError, match="publications_expected_merge_sha_ck"):
            _record_merge_sha(repair, invalid)
    assert _stored_state(repair)["publication"]["expected_merge_sha"] is None
    prepared = "a" * 64
    _record_merge_sha(repair, prepared)
    _record_merge_sha(repair, prepared)
    for changed in (_FOREIGN, None):
        with pytest.raises(IntegrityError, match="prepared conflict merge SHA is immutable"):
            _record_merge_sha(repair, changed)
    assert _stored_state(repair)["publication"]["expected_merge_sha"] == prepared


def test_repair_verification_route_requires_the_stored_second_parent(
    repair_revision: RepairRevision,
) -> None:
    client, previous, repair, code_host = repair_revision
    body = {
        "commit_sha": _REPAIRED_HEAD,
        "revision_id": repair["id"],
        "expected_parent": HEAD_SHA,
    }
    history = _stored_state(previous)
    url = _url(repair["id"], "revision-commit")
    valid = {**body, "expected_second_parent": _ADMITTED_BASE}
    unprepared = client.post(url, json=valid, headers=WORKER_HEADERS)
    assert unprepared.status_code == 409, unprepared.text
    assert unprepared.json()["detail"]["code"] == "publication.revision_mismatch"
    _record_merge_sha(repair, _REPAIRED_HEAD)
    before = _stored_state(repair)
    for override in ({}, {"expected_second_parent": _LATER_BASE}):
        refused = client.post(url, json={**body, **override}, headers=WORKER_HEADERS)
        assert refused.status_code == 409, refused.text
        assert refused.json()["detail"]["code"] == "publication.revision_mismatch"
    ordinary = client.post(
        _url(previous["id"], "revision-commit"),
        json={
            "commit_sha": HEAD_SHA,
            "revision_id": previous["id"],
            "expected_parent": BASE_SHA,
            "expected_second_parent": _ADMITTED_BASE,
        },
        headers=WORKER_HEADERS,
    )
    assert ordinary.status_code == 409, ordinary.text
    assert ordinary.json()["detail"]["code"] == "publication.revision_mismatch"
    code_host.commits[_FOREIGN] = replace(code_host.commits[_REPAIRED_HEAD], sha=_FOREIGN)
    foreign = client.post(url, json={**valid, "commit_sha": _FOREIGN}, headers=WORKER_HEADERS)
    assert foreign.status_code == 409, foreign.text
    assert foreign.json()["detail"]["code"] == "publication.revision_mismatch"
    assert code_host.reads == []

    accepted = client.post(url, json=valid, headers=WORKER_HEADERS)

    assert accepted.status_code == 200, accepted.text
    assert accepted.json() == {
        "commit_sha": _REPAIRED_HEAD,
        "parent_sha": HEAD_SHA,
        "second_parent_sha": _ADMITTED_BASE,
    }
    assert code_host.reads == [_REPAIRED_HEAD]
    assert _stored_state(repair) == before
    assert _stored_state(previous) == history
    assert not (code_host.opened or code_host.updated or code_host.label_calls)


def test_repair_lineage_cas_requires_the_second_parent_bound_to_the_verified_snapshot(
    repair_revision: RepairRevision,
) -> None:
    _, previous, repair, code_host = repair_revision
    before = _stored_state(repair)
    history = _stored_state(previous)
    repair_id = uuid.UUID(repair["id"])
    identity = VerifiedPublicationIdentity(
        host="github.com",
        repository_id=101,
        installation_id=202,
        pr_node_id="PR_example_123",
        base_ref="main",
    )
    outcome = PublicationLineageAdvance(
        expected_version=before["lineage_version"],
        expected_head_sha=HEAD_SHA,
        expected_publication_version=before["publication_version"],
        lease_owner=before["lease_owner"],
        state="open",
        pr_number=PR_NUMBER,
        pr_url=PR_URL,
        head_sha=_REPAIRED_HEAD,
        metadata_updated_at=None,
    )

    async def prove_before_rollback(session: AsyncSession) -> VerifiedPublicationCommit:
        publication = await publication_queries.get_publication(session, repair_id, tenant_id=None)
        assert publication is not None
        publication.expected_merge_sha = _REPAIRED_HEAD
        await session.flush()
        repository = RepositoryRef("github", "github.com", "101", REPO, default_branch="main")
        proof = await verify_publication_commit(
            code_host,
            repository,
            publication,
            commit_sha=_REPAIRED_HEAD,
            base_branch=await publication_base_ref(session, code_host, publication, repository),
            revision_ids=frozenset({repair_id}),
        )
        await session.rollback()
        return proof

    async def advance(
        session: AsyncSession, proof: VerifiedPublicationCommit | None, head: str = _REPAIRED_HEAD
    ) -> None:
        await advance_publication_lineage(
            session,
            repair_id,
            outcome.model_copy(update={"head_sha": head}),
            github_html_base="https://github.com",
            first_parent_proof=proof,
            identity=identity,
        )

    proof = with_session(prove_before_rollback)
    with pytest.raises(PublicationLineageConflict) as unprepared:
        with_session(lambda session: advance(session, proof))
    assert unprepared.value.code == "publication.lineage_stale"
    assert _stored_state(repair) == before
    _record_merge_sha(repair, _REPAIRED_HEAD)
    before = _stored_state(repair)
    for refusal in (
        None,
        replace(proof, second_parent_sha=None),
        replace(proof, second_parent_sha=_LATER_BASE),
    ):
        with pytest.raises(PublicationLineageConflict) as exc:
            with_session(lambda session, proof=refusal: advance(session, proof))
        assert exc.value.code == "publication.lineage_stale"
        assert _stored_state(repair) == before
    with pytest.raises(PublicationLineageConflict) as crossed:
        foreign_proof = replace(proof, commit_sha=_FOREIGN)
        with_session(lambda session: advance(session, foreign_proof, _FOREIGN))
    assert crossed.value.code == "publication.lineage_stale"
    assert _stored_state(repair) == before
    with_session(lambda session: advance(session, proof))

    after = _stored_state(repair)
    assert after["status"] == "succeeded"
    assert after["head_sha"] == _REPAIRED_HEAD
    assert after["lineage_version"] == before["lineage_version"] + 1
    assert after["lineage"]["base_ref"] == before["lineage"]["base_ref"] == "main"
    assert after["lineage"]["branch"] == before["lineage"]["branch"]
    assert after["pr_number"] == before["pr_number"] == PR_NUMBER
    assert after["lease_owner"] is None and after["patch_bytes"] is None
    assert _stored_state(previous)["publication"] == history["publication"]
    assert not (code_host.opened or code_host.updated or code_host.label_calls)


def test_recovery_opens_a_new_pull_request_with_linked_references_and_repeats_as_adoption(
    referenced_approved: Seeded,
) -> None:
    client, publication, code_host = referenced_approved
    expected_body = _linked_body(REFERENCE_BODY, commit=HEAD_SHA)

    first = client.post(
        _url(publication["id"], "pull-request"),
        json={"expected_head_sha": HEAD_SHA, "adopt_only": False},
        headers=WORKER_HEADERS,
    )

    assert first.status_code == 200, first.text
    assert first.json()["number"] == PR_NUMBER
    [opened] = code_host.opened
    assert opened["body"] == expected_body
    assert _stored_publication_body(publication) == REFERENCE_BODY

    captured = code_host._pull(
        RepositoryRef("github", "github.com", "101", REPO),
        title=opened["title"],
        body=opened["body"],
        head_ref=opened["head_ref"],
        base_ref=opened["base_ref"],
        draft=opened["draft"],
    )
    code_host.existing = captured
    retry = client.post(
        _url(publication["id"], "pull-request"),
        json={"expected_head_sha": HEAD_SHA, "adopt_only": False},
        headers=WORKER_HEADERS,
    )

    assert retry.status_code == 200, retry.text
    assert retry.json()["number"] == PR_NUMBER
    assert len(code_host.opened) == 1
    assert _stored_publication_body(publication) == REFERENCE_BODY
    assert _lineage_text_hashes(publication) == (
        _digest(publication["title"]),
        _digest(expected_body),
    )


def test_metadata_only_update_links_references_to_the_pull_request_head(
    referenced_seeded: Seeded,
) -> None:
    client, publication, code_host = referenced_seeded
    code_host.read_state = PullRequestState.OPEN
    proposal = _metadata_only(publication, observed_title="Old title", observed_body="Old body")

    response = client.post(_url(publication["id"], "pull-request/metadata"), headers=WORKER_HEADERS)

    expected_body = _linked_body(REFERENCE_BODY, commit=HEAD_SHA)
    assert response.status_code == 200, response.text
    assert code_host.updated == [{"title": proposal["title"], "body": expected_body}]
    assert _stored_publication_body(publication) == REFERENCE_BODY
    assert _lineage_text_hashes(publication) == (
        _digest(proposal["title"]),
        _digest(expected_body),
    )


def test_text_refresh_links_commits_and_preserves_a_person_edited_body(
    referenced_approved: Seeded, auth_headers: dict[str, str]
) -> None:
    client, first, code_host = referenced_approved
    code_host.read_state = PullRequestState.OPEN
    code_host.title = first["title"]
    code_host.body = _linked_body(REFERENCE_BODY, commit=HEAD_SHA)
    code_host.existing = code_host._pull(
        RepositoryRef("github", "github.com", "101", REPO),
        title=code_host.title,
        body=code_host.body,
        draft=first["open_as_draft"],
    )
    adopted = client.post(
        _url(first["id"], "pull-request"),
        json={"expected_head_sha": HEAD_SHA, "adopt_only": True},
        headers=WORKER_HEADERS,
    )
    assert adopted.status_code == 200, adopted.text
    _open_pr(client, first["id"])

    second_title = "Second title"
    second = _next_publication(
        client,
        auth_headers,
        first,
        base_sha=HEAD_SHA,
        title=second_title,
        body=REFERENCE_BODY,
    )
    code_host.pull_head_sha = "2" * 40
    second_linked = _linked_body(REFERENCE_BODY, commit="2" * 40)
    refreshed = client.post(
        _url(second["id"], "pull-request/text"),
        json={"expected_head_sha": "2" * 40},
        headers=WORKER_HEADERS,
    )
    assert refreshed.status_code == 200, refreshed.text
    assert code_host.updated[-1] == {"title": second_title, "body": second_linked}
    assert _lineage_text_hashes(second) == (_digest(second_title), _digest(second_linked))
    _advance_lineage_head(second, "2" * 40)

    third_title = "Third title"
    third = _next_publication(
        client,
        auth_headers,
        second,
        base_sha="2" * 40,
        title=third_title,
        body=REFERENCE_BODY,
    )
    code_host.pull_head_sha = "3" * 40
    third_linked = _linked_body(REFERENCE_BODY, commit="3" * 40)
    refreshed_again = client.post(
        _url(third["id"], "pull-request/text"),
        json={"expected_head_sha": "3" * 40},
        headers=WORKER_HEADERS,
    )
    assert refreshed_again.status_code == 200, refreshed_again.text
    assert code_host.updated[-1] == {"title": third_title, "body": third_linked}
    assert _lineage_text_hashes(third) == (_digest(third_title), _digest(third_linked))
    _advance_lineage_head(third, "3" * 40)

    person_body = (
        "A person edited this text.\n\n"
        f"[The reminder is sent only once]"
        f"(https://github.com/{REPO}/blob/{'2' * 40}/src/reminders.py#L40-L52)\n"
    )
    code_host.body = person_body
    updates_before = list(code_host.updated)
    fourth = _next_publication(
        client,
        auth_headers,
        third,
        base_sha="3" * 40,
        title=third_title,
        body=REFERENCE_BODY,
    )
    code_host.pull_head_sha = "4" * 40
    edited = client.post(
        _url(fourth["id"], "pull-request/text"),
        json={"expected_head_sha": "4" * 40},
        headers=WORKER_HEADERS,
    )
    assert edited.status_code == 200, edited.text
    assert code_host.updated == updates_before
    assert code_host.body == person_body
    assert _lineage_text_hashes(fourth) == (_digest(third_title), _digest(third_linked))


def test_mixed_case_repository_spelling_round_trips_through_metadata_and_adoption(
    referenced_seeded: Seeded,
) -> None:
    client, publication, code_host = referenced_seeded
    mixed = "Acme-Corp/Acme-Bot"
    _execute(
        "UPDATE curie.thread_publication_lineages SET repo_full_name = :repo WHERE id = :id",
        {"repo": mixed, "id": uuid.UUID(publication["lineage_id"])},
    )
    code_host.project_path = mixed
    code_host.resolved_path = REPO
    code_host.read_state = PullRequestState.OPEN
    proposal = _metadata_only(publication, observed_title="Old title", observed_body="Old body")

    response = client.post(_url(publication["id"], "pull-request/metadata"), headers=WORKER_HEADERS)

    expected_body = _linked_body(REFERENCE_BODY, commit=HEAD_SHA, repository=mixed)
    assert response.status_code == 200, response.text
    assert code_host.updated == [{"title": proposal["title"], "body": expected_body}]
    assert _stored_publication_body(publication) == REFERENCE_BODY

    code_host.existing = code_host._pull(
        RepositoryRef("github", "github.com", "101", mixed),
        title=code_host.title,
        body=code_host.body,
        draft=publication["open_as_draft"],
    )
    recovered = client.post(
        _url(publication["id"], "pull-request"),
        json={"expected_head_sha": HEAD_SHA, "adopt_only": True},
        headers=WORKER_HEADERS,
    )

    assert recovered.status_code == 200, recovered.text
    assert recovered.json()["number"] == PR_NUMBER
    assert code_host.opened == []


def _unlinked_sha(sha: str) -> str:
    return f"{sha[:1]}\u200b{sha[1:]}"


def _commit_body(note: str | None) -> str:
    note_section = f"\n\n## This commit\n\n{note}" if note is not None else ""
    return (
        "## What changed\n\nSomething changed."
        "\n\n<details>\n<summary>Technical details</summary>\n\n"
        f"## Checks\n\nran tests{note_section}\n\n</details>\n"
    )


def _open_approved_pull_request(
    client: TestClient, publication: dict[str, Any], code_host: _CodeHost
) -> None:
    code_host.read_state = PullRequestState.OPEN
    code_host.title = publication["title"]
    code_host.body = publication["body"]
    code_host.existing = _matching_pull(publication, code_host)
    adopted = client.post(
        _url(publication["id"], "pull-request"),
        json={"expected_head_sha": HEAD_SHA, "adopt_only": True},
        headers=WORKER_HEADERS,
    )
    assert adopted.status_code == 200, adopted.text
    _open_pr(client, publication["id"])


def _refresh_text(client: TestClient, publication: dict[str, Any], head_sha: str) -> Any:
    return client.post(
        _url(publication["id"], "pull-request/text"),
        json={"expected_head_sha": head_sha},
        headers=WORKER_HEADERS,
    )


def test_commit_note_posts_one_comment_per_later_commit_and_repeats_do_not_duplicate(
    approved: Seeded, auth_headers: dict[str, str]
) -> None:
    client, first, code_host = approved
    _open_approved_pull_request(client, first, code_host)

    second = _next_publication(
        client,
        auth_headers,
        first,
        base_sha=HEAD_SHA,
        title="Second title",
        body=_commit_body("Adds the guard."),
    )
    code_host.pull_head_sha = "2" * 40
    refreshed_second = _refresh_text(client, second, "2" * 40)
    assert refreshed_second.status_code == 200, refreshed_second.text
    _advance_lineage_head(second, "2" * 40)

    third = _next_publication(
        client,
        auth_headers,
        second,
        base_sha="2" * 40,
        title="Third title",
        body=_commit_body("Adds only tests."),
    )
    code_host.pull_head_sha = "3" * 40
    refreshed_third = _refresh_text(client, third, "3" * 40)
    assert refreshed_third.status_code == 200, refreshed_third.text

    assert second["id"] != third["id"]
    assert len(code_host.comments) == 2
    notes = {key[1]: body for key, body in code_host.comments.items()}
    assert notes[f"curie-commit-note:{'2' * 40}"] == (
        f"**What this commit changed**\n\nAdds the guard.\n\nCommit {_unlinked_sha('2' * 40)}"
    )
    assert notes[f"curie-commit-note:{'3' * 40}"] == (
        f"**What this commit changed**\n\nAdds only tests.\n\nCommit {_unlinked_sha('3' * 40)}"
    )
    target = ReplyTarget(
        "pull_request",
        pull_request=PullRequestRef(
            RepositoryRef("github", "github.com", "101", REPO), str(PR_NUMBER)
        ),
    )
    assert all(key[0] == target for key in code_host.comments)

    repeated = _refresh_text(client, third, "3" * 40)
    assert repeated.status_code == 200, repeated.text
    assert len(code_host.comments) == 2
    assert len(code_host.comment_calls) == 3
    assert code_host.comment_creates == 2


def test_commit_note_serializes_overlapping_posts_for_one_commit(approved: Seeded) -> None:
    client, first, code_host = approved
    repository = RepositoryRef("github", "github.com", "101", REPO)
    pull = code_host._pull(
        repository,
        head_sha="2" * 40,
        head_ref="curie/publication-commit-note",
        state=PullRequestState.OPEN,
    )
    code_host.comment_delay = 0.05

    async def post_twice() -> None:
        await asyncio.gather(
            publication_code_host._post_commit_note(
                code_host,
                PullRequestRef(repository, str(PR_NUMBER)),
                publication_id=uuid.uuid4(),
                body=_commit_body("Adds the guard."),
                expected_head_sha="2" * 40,
                pull=pull,
            ),
            publication_code_host._post_commit_note(
                code_host,
                PullRequestRef(repository, str(PR_NUMBER)),
                publication_id=uuid.uuid4(),
                body=_commit_body("Adds the guard."),
                expected_head_sha="2" * 40,
                pull=pull,
            ),
        )

    asyncio.run(post_twice())

    assert code_host.comment_creates == 1
    assert len(code_host.comments) == 1
    assert len(code_host.comment_calls) == 2


def test_commit_note_uses_one_comment_for_the_same_commit_through_two_publications(
    approved: Seeded, auth_headers: dict[str, str]
) -> None:
    client, first, code_host = approved
    _open_approved_pull_request(client, first, code_host)

    second = _next_publication(
        client,
        auth_headers,
        first,
        base_sha=HEAD_SHA,
        title="Second title",
        body=_commit_body("Adds the guard."),
    )
    code_host.pull_head_sha = "2" * 40
    assert _refresh_text(client, second, "2" * 40).status_code == 200
    assert len(code_host.comments) == 1
    _advance_lineage_head(second, "2" * 40)

    recovered = _next_publication(
        client,
        auth_headers,
        second,
        base_sha="2" * 40,
        title="Second title",
        body=_commit_body("Adds the guard."),
    )
    assert recovered["id"] != second["id"]
    response = _refresh_text(client, recovered, "2" * 40)
    assert response.status_code == 200, response.text
    assert len(code_host.comments) == 1
    assert len(code_host.comment_calls) == 2
    assert code_host.comment_creates == 1
    [key] = code_host.comments
    assert key[1] == f"curie-commit-note:{'2' * 40}"


def test_commit_note_refuses_bitbucket_cloud_when_identity_is_unverified(
    approved: Seeded,
    auth_headers: dict[str, str],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client, first, code_host = approved
    _open_approved_pull_request(client, first, code_host)

    second = _next_publication(
        client,
        auth_headers,
        first,
        base_sha=HEAD_SHA,
        title="Second title",
        body=_commit_body("Adds the guard."),
    )
    code_host.pull_head_sha = "2" * 40
    comments = BitbucketCloudMarkedComments(cast(Any, object()))
    repository = RepositoryRef("bitbucket_cloud", "bitbucket.org", "uuid-1", "team/repo")
    target = ReplyTarget("pull_request", pull_request=PullRequestRef(repository, str(PR_NUMBER)))
    assert asyncio.run(comments.lookup_matches_writer(target)) is False
    calls: list[tuple[ReplyTarget, str, str]] = []

    async def upsert_marked(target: ReplyTarget, marker: str, body: str) -> Any:
        calls.append((target, marker, body))
        raise AssertionError("commit note must not reach Bitbucket write")

    monkeypatch.setattr(comments, "upsert_marked", upsert_marked)
    code_host.marked_comments_override = comments

    response = _refresh_text(client, second, "2" * 40)
    assert response.status_code == 200, response.text
    assert calls == []
    assert code_host.comment_calls == []
    assert code_host.body == second["body"]
    assert _lineage_text_hashes(second) == (_digest(second["title"]), _digest(second["body"]))


def test_commit_note_refuses_half_configured_github_app_and_leaves_refresh_unchanged(
    approved: Seeded, auth_headers: dict[str, str]
) -> None:
    client, first, code_host = approved
    _open_approved_pull_request(client, first, code_host)

    second = _next_publication(
        client,
        auth_headers,
        first,
        base_sha=HEAD_SHA,
        title="Second title",
        body=_commit_body("Adds the guard."),
    )
    code_host.pull_head_sha = "2" * 40
    settings = get_settings()
    auth = GitHubAuth(
        app_id="12345",
        private_key="",
        token="ghp_operator",
        api_url=settings.github_api_url,
        timeout_s=settings.github_app_timeout_seconds,
        ca_bundle="",
    )
    real_github = GitHubCodeHost(
        cast(Any, object()),
        api_url=auth.api_url,
        html_base=settings.github_html_base,
        timeout_s=auth.timeout_s,
        credentials=GitHubCredentials(auth=auth),
    )
    repository = RepositoryRef("github", "github.com", "101", REPO)
    with pytest.raises(Unsupported):
        real_github.marked_comments_for(repository)
    code_host.marked_comments_for = real_github.marked_comments_for

    response = _refresh_text(client, second, "2" * 40)
    assert response.status_code == 200, response.text
    assert code_host.comment_calls == []
    assert code_host.comments == {}
    assert code_host.updated[-1] == {"title": second["title"], "body": second["body"]}
    assert code_host.body == second["body"]
    assert _lineage_text_hashes(second) == (_digest(second["title"]), _digest(second["body"]))


def test_commit_note_skips_a_publication_without_a_note_after_an_eligible_comment(
    approved: Seeded, auth_headers: dict[str, str]
) -> None:
    client, first, code_host = approved
    _open_approved_pull_request(client, first, code_host)

    second = _next_publication(
        client,
        auth_headers,
        first,
        base_sha=HEAD_SHA,
        title="Second title",
        body=_commit_body("Adds the guard."),
    )
    code_host.pull_head_sha = "2" * 40
    assert _refresh_text(client, second, "2" * 40).status_code == 200
    assert len(code_host.comments) == 1
    _advance_lineage_head(second, "2" * 40)

    third = _next_publication(
        client,
        auth_headers,
        second,
        base_sha="2" * 40,
        title="Third title",
        body=_commit_body(None),
    )
    code_host.pull_head_sha = "3" * 40
    response = _refresh_text(client, third, "3" * 40)
    assert response.status_code == 200, response.text
    assert len(code_host.comments) == 1
    assert len(code_host.comment_calls) == 1
    assert _lineage_text_hashes(third) == (_digest(third["title"]), _digest(third["body"]))


def test_commit_note_skips_a_closed_pull_request_after_an_eligible_comment(
    approved: Seeded, auth_headers: dict[str, str]
) -> None:
    client, first, code_host = approved
    _open_approved_pull_request(client, first, code_host)

    second = _next_publication(
        client,
        auth_headers,
        first,
        base_sha=HEAD_SHA,
        title="Second title",
        body=_commit_body("Adds the guard."),
    )
    code_host.pull_head_sha = "2" * 40
    assert _refresh_text(client, second, "2" * 40).status_code == 200
    assert len(code_host.comments) == 1
    _advance_lineage_head(second, "2" * 40)

    third = _next_publication(
        client,
        auth_headers,
        second,
        base_sha="2" * 40,
        title="Third title",
        body=_commit_body("Adds tests."),
    )
    code_host.pull_head_sha = "3" * 40
    code_host.read_state = PullRequestState.CLOSED
    response = _refresh_text(client, third, "3" * 40)
    assert response.status_code == 200, response.text
    assert response.json()["state"] == "closed"
    assert len(code_host.comments) == 1
    assert len(code_host.comment_calls) == 1


def test_commit_note_skips_a_pull_request_at_another_head_after_an_eligible_comment(
    approved: Seeded, auth_headers: dict[str, str]
) -> None:
    client, first, code_host = approved
    _open_approved_pull_request(client, first, code_host)

    second = _next_publication(
        client,
        auth_headers,
        first,
        base_sha=HEAD_SHA,
        title="Second title",
        body=_commit_body("Adds the guard."),
    )
    code_host.pull_head_sha = "2" * 40
    assert _refresh_text(client, second, "2" * 40).status_code == 200
    assert len(code_host.comments) == 1
    _advance_lineage_head(second, "2" * 40)

    third = _next_publication(
        client,
        auth_headers,
        second,
        base_sha="2" * 40,
        title="Third title",
        body=_commit_body("Adds tests."),
    )
    code_host.pull_head_sha = "4" * 40
    response = _refresh_text(client, third, "3" * 40)
    assert response.status_code == 200, response.text
    assert response.json()["head_sha"] == "4" * 40
    assert len(code_host.comments) == 1
    assert len(code_host.comment_calls) == 1


@pytest.mark.parametrize("failure", ["refused", "timeout", "no_marked_comments"])
def test_commit_note_failure_leaves_the_refresh_answer_and_saved_text_unchanged(
    failure: str,
    approved: Seeded,
    auth_headers: dict[str, str],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client, first, code_host = approved
    _open_approved_pull_request(client, first, code_host)

    second = _next_publication(
        client,
        auth_headers,
        first,
        base_sha=HEAD_SHA,
        title="Second title",
        body=_commit_body("Adds the guard."),
    )
    code_host.pull_head_sha = "2" * 40
    if failure == "refused":
        code_host.comment_fail = Unavailable("github_unavailable")
    elif failure == "timeout":
        code_host.comment_delay = 1.0
        monkeypatch.setattr(
            publication_code_host, "COMMIT_NOTE_TIMEOUT_SECONDS", 0.05, raising=False
        )
    else:
        code_host.marked_comments_fail = Unsupported(Operation.UPSERT_MARKED)

    response = _refresh_text(client, second, "2" * 40)
    assert response.status_code == 200, response.text
    payload = response.json()
    assert datetime.fromisoformat(payload.pop("updated_at")) == UPDATED_AT
    assert payload == {
        "number": PR_NUMBER,
        "url": PR_URL,
        "state": "open",
        "head_sha": "2" * 40,
        "head_ref": code_host.branch,
    }
    assert code_host.updated[-1] == {"title": second["title"], "body": second["body"]}
    assert code_host.body == second["body"]
    assert _lineage_text_hashes(second) == (_digest(second["title"]), _digest(second["body"]))
    if failure == "no_marked_comments":
        assert code_host.marked_comments_requests == 1
        assert code_host.comment_calls == []
    else:
        assert len(code_host.comment_calls) == 1
    assert code_host.comments == {}
