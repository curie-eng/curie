"""A refused nightly dispatch ends a scheduled repair; an ambiguous one waits.

Every test drives the real gate pass (``observe`` and ``recorded_dispatch``)
over the real GitHub adapter, with GitHub faked at the HTTP boundary and the
claim kept in a real Valkey.
"""

import asyncio
from collections.abc import Callable
from types import SimpleNamespace
from typing import Any
from uuid import UUID, uuid4

import httpx
import pytest
import redis
import redis.asyncio as redis_asyncio
from curie_api import factory_scheduled_verification
from curie_api.factory_ci import Verdict, terminal_cause
from curie_api.factory_scheduled_verification import (
    NIGHTLY_DISPATCH_REFUSED,
    RepairVerdict,
    observe,
)
from curie_api.forges.github.scheduled_runs import GitHubScheduledRuns
from curie_api.models import FactoryScheduledItem
from curie_internal.factory_cause import cause_text
from curie_test_support.valkey import VALKEY_HOST, VALKEY_PORT, VALKEY_PW, connect_or_skip
from test_factory_scheduled_verification import BASE, BRANCH, HEAD, PULL, SOURCE
from test_scheduled_nightly_resolver import API, PILOT, TEST_FILE, TOKEN

PULL_RUN = 5303
REPOSITORY = SOURCE.workflow.repository
DISPATCHES = f"/actions/workflows/{SOURCE.child_workflow_id}/dispatches"


def _job() -> dict[str, Any]:
    return {
        "id": 501,
        "name": PILOT.job,
        "run_id": PULL_RUN,
        "run_attempt": 1,
        "head_sha": HEAD,
        "status": "completed",
        "conclusion": "success",
        "steps": [{"number": 1, "name": PILOT.test_step, "conclusion": "success"}],
    }


def _pull_request_runs() -> dict[str, Any]:
    return {
        "total_count": 1,
        "workflow_runs": [
            {
                "id": PULL_RUN,
                "event": "pull_request",
                "workflow_id": SOURCE.child_workflow_id,
                "repository": {"id": int(REPOSITORY.project_id), "full_name": REPOSITORY.path},
                "head_sha": HEAD,
                "head_branch": BRANCH,
                "pull_requests": [{"number": PULL}],
                "run_attempt": 1,
                "created_at": "2026-12-07T12:00:00Z",
            }
        ],
    }


class FakeGitHub:
    """Answers the green PR job reads and the branch read; the dispatch is scripted."""

    def __init__(self, dispatch: Callable[[], httpx.Response]) -> None:
        self.dispatch = dispatch
        self.posts = 0

    def __call__(self, request: httpx.Request) -> httpx.Response:
        path = request.url.path.removeprefix(f"/repos/{REPOSITORY.path}")
        if request.method == "POST":
            assert path == DISPATCHES
            self.posts += 1
            return self.dispatch()
        if path == f"/actions/workflows/{SOURCE.child_workflow_id}/runs":
            return httpx.Response(200, json=_pull_request_runs())
        if path == f"/actions/runs/{PULL_RUN}/attempts/1/jobs":
            return httpx.Response(200, json={"total_count": 1, "jobs": [_job()]})
        if path == f"/branches/{BRANCH}":
            return httpx.Response(200, json={"commit": {"sha": HEAD}})
        raise AssertionError(f"unexpected GitHub read {request.method} {path}")


def _item() -> FactoryScheduledItem:
    return FactoryScheduledItem(
        code_host_kind=REPOSITORY.kind,
        code_host_host=REPOSITORY.host,
        repository_project_id=REPOSITORY.project_id,
        repository_path=REPOSITORY.path,
        work_item_key="scheduled-ci:v1:fixture",
        generation=1,
        wrapper_workflow_id=SOURCE.workflow.workflow_id,
        wrapper_run_id=21,
        wrapper_attempt=1,
        cron=SOURCE.cron,
        target_ref=PILOT.target_ref,
        child_workflow_id=SOURCE.child_workflow_id,
        child_run_id=22,
        child_attempt=1,
        job=PILOT.job,
        assertion=f"{TEST_FILE} > original assertion",
        head_sha=BASE,
    )


@pytest.fixture
def cache() -> Any:
    """A sync client on the real Valkey; claims written under a request are removed."""

    client = connect_or_skip()
    yield client
    for key in client.scan_iter(match="curie:work-item:nightly-dispatch:*"):
        if _claim_owner(key) in _used:
            client.delete(key)
    client.close()


_used: set[str] = set()


def _claim_owner(key: object) -> str:
    text = key.decode() if isinstance(key, bytes) else str(key)
    return text.split(":")[3]


@pytest.fixture
def gate(monkeypatch: pytest.MonkeyPatch) -> Callable[..., RepairVerdict]:
    """One gate pass per call; each pass builds a fresh GitHub poller."""

    async def runs(
        _registry: object,
        client: httpx.AsyncClient,
        *,
        repository: Any,
        installation_id: int,
        pilot: Any,
    ) -> GitHubScheduledRuns:
        return GitHubScheduledRuns(client, api=API, token=TOKEN, repository=repository, pilot=pilot)

    monkeypatch.setattr(factory_scheduled_verification, "factory_repair_runs", runs)
    monkeypatch.setattr(factory_scheduled_verification, "forges_registry", lambda _settings: None)
    settings = SimpleNamespace(factory_scheduled_pilot=PILOT)
    item = _item()

    def run(github: FakeGitHub, request_id: UUID, *, before_deadline: bool) -> RepairVerdict:
        _used.add(str(request_id))

        async def go() -> RepairVerdict:
            async with (
                redis_asyncio.Redis(
                    host=VALKEY_HOST, port=VALKEY_PORT, password=VALKEY_PW or None
                ) as valkey,
                httpx.AsyncClient(transport=httpx.MockTransport(github)) as client,
            ):
                return await observe(
                    valkey,
                    settings,  # type: ignore[arg-type]
                    client,
                    item,
                    request_id=request_id,
                    repository=REPOSITORY,
                    installation_id=7,
                    pull_number=PULL,
                    branch=BRANCH,
                    head_sha=HEAD,
                    before_deadline=before_deadline,
                )

        return asyncio.run(go())

    return run


def _claim_key(request_id: UUID) -> str:
    return f"curie:work-item:nightly-dispatch:{request_id}:{SOURCE.child_workflow_id}:{HEAD}"


@pytest.mark.parametrize("status", [403, 404, 422])
def test_second_definite_refusal_ends_the_repair(
    gate: Callable[..., RepairVerdict], cache: redis.Redis, status: int
) -> None:
    github = FakeGitHub(
        lambda: httpx.Response(status, json={"message": "Resource not accessible by integration"})
    )
    request_id = uuid4()

    first = gate(github, request_id, before_deadline=True)
    assert first.pending and not first.verified
    assert github.posts == 1

    second = gate(github, request_id, before_deadline=True)
    assert second == RepairVerdict(NIGHTLY_DISPATCH_REFUSED)
    assert "Reason: `nightly_dispatch_refused`." in second.summary(HEAD)
    assert github.posts == 2
    assert cache.get(_claim_key(request_id)) == "refused"
    assert 0 < cache.ttl(_claim_key(request_id)) <= 86_400

    assert gate(github, request_id, before_deadline=True) == second
    assert github.posts == 2


@pytest.mark.parametrize("unsent", [False, True], ids=["definite-response", "unsent"])
def test_definite_failed_dispatch_retries_and_records_the_new_run(
    gate: Callable[..., RepairVerdict], cache: redis.Redis, unsent: bool
) -> None:
    def dispatch() -> httpx.Response:
        if github.posts == 1:
            if unsent:
                raise httpx.ConnectTimeout("could not establish a connection")
            return httpx.Response(422, json={"message": "Validation failed"})
        return httpx.Response(200, json={"workflow_run_id": 5304})

    class WithPendingNightly(FakeGitHub):
        def __call__(self, request: httpx.Request) -> httpx.Response:
            if request.url.path.endswith("/actions/runs/5304"):
                return httpx.Response(404, json={"message": "Not Found"})
            return super().__call__(request)

    github = WithPendingNightly(dispatch)
    request_id = uuid4()
    assert gate(github, request_id, before_deadline=True).pending
    assert github.posts == 1
    assert gate(github, request_id, before_deadline=True).pending
    assert github.posts == 2
    assert cache.get(_claim_key(request_id)) == "5304"
    assert gate(github, request_id, before_deadline=True).pending
    assert github.posts == 2


def test_two_unsent_dispatch_attempts_leave_ci_unverified(
    gate: Callable[..., RepairVerdict], cache: redis.Redis
) -> None:
    def unsent() -> httpx.Response:
        raise httpx.ConnectTimeout("could not establish a connection")

    github = FakeGitHub(unsent)
    request_id = uuid4()
    assert gate(github, request_id, before_deadline=True).pending
    assert github.posts == 1

    assert gate(github, request_id, before_deadline=True).pending
    assert github.posts == 2
    assert gate(github, request_id, before_deadline=True).pending
    assert github.posts == 2

    expired = gate(github, request_id, before_deadline=False)
    assert expired == RepairVerdict("nightly_dispatch_unconfirmed")
    assert terminal_cause(Verdict(kind="unverified", reason=expired.reason)) == "ci_unverified"

    other_request = uuid4()
    assert gate(github, other_request, before_deadline=True).pending
    assert gate(github, other_request, before_deadline=False) == expired
    assert github.posts == 3


def test_terminal_cause_names_a_refused_nightly_dispatch() -> None:
    refused = Verdict(kind="unverified", reason="nightly_dispatch_refused")
    assert terminal_cause(refused) == "nightly_dispatch_refused"
    other = Verdict(kind="unverified", reason="nightly_dispatch_unconfirmed")
    assert terminal_cause(other) == "ci_unverified"
    # The reason alone does not pick the cause; only an unverified verdict does.
    assert terminal_cause(Verdict(kind="timed_out", reason="nightly_dispatch_refused")) == (
        "ci_timeout"
    )


def test_refused_dispatch_cause_text_names_the_actions_permission() -> None:
    text = cause_text("nightly_dispatch_refused")
    assert "refused" in text
    assert "Actions: Read and write" in text
    assert text != cause_text("ci_unverified")


def _timeout() -> httpx.Response:
    raise httpx.ReadTimeout("no answer")


@pytest.mark.parametrize(
    "dispatch",
    [
        _timeout,
        lambda: httpx.Response(500, json={"message": "Server Error"}),
        lambda: httpx.Response(503, json={"message": "Try again"}),
        lambda: httpx.Response(408, json={"message": "Request Timeout"}),
        lambda: httpx.Response(429, json={"message": "Too many requests"}),
        lambda: httpx.Response(200, json={}),
        # GitHub's own signals for an exhausted primary budget and a secondary
        # limit on a 403: both pass when sent again, so neither is a refusal.
        lambda: httpx.Response(
            403, headers={"x-ratelimit-remaining": "0"}, json={"message": "API rate limit exceeded"}
        ),
        lambda: httpx.Response(
            403, headers={"retry-after": "60"}, json={"message": "secondary rate limit"}
        ),
    ],
    ids=[
        "timeout",
        "status_500",
        "status_503",
        "status_408",
        "status_429",
        "status_200_empty",
        "status_403_primary_limit",
        "status_403_secondary_limit",
    ],
)
def test_ambiguous_dispatch_waits_for_the_deadline_without_redispatch(
    gate: Callable[..., RepairVerdict],
    cache: redis.Redis,
    dispatch: Callable[[], httpx.Response],
) -> None:
    github = FakeGitHub(dispatch)
    request_id = uuid4()

    first = gate(github, request_id, before_deadline=True)
    assert first == RepairVerdict("nightly_dispatch_unconfirmed", pending=True)
    assert github.posts == 1
    assert cache.get(_claim_key(request_id)) == "dispatching"
    assert 0 < cache.ttl(_claim_key(request_id)) <= 86_400

    second = gate(github, request_id, before_deadline=True)
    assert second == RepairVerdict("nightly_dispatch_unconfirmed", pending=True)
    assert github.posts == 1

    late = gate(github, request_id, before_deadline=False)
    assert late == RepairVerdict("nightly_dispatch_unconfirmed", pending=False)
    assert not late.verified
    assert github.posts == 1
    assert terminal_cause(Verdict(kind="unverified", reason=late.reason)) == "ci_unverified"
