"""A refused nightly dispatch ends a scheduled repair; an ambiguous one waits.

Every test drives the real gate pass (``observe`` and ``recorded_dispatch``)
over the real GitHub adapter, with GitHub faked at the HTTP boundary and an
in-memory stand-in for the Valkey calls the claim makes.
"""

import asyncio
from collections.abc import Callable
from types import SimpleNamespace
from typing import Any
from uuid import UUID, uuid4

import httpx
import pytest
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
from test_factory_scheduled_verification import BASE, BRANCH, HEAD, PULL, SOURCE
from test_scheduled_nightly_resolver import API, PILOT, TEST_FILE, TOKEN

PULL_RUN = 5303
REPOSITORY = SOURCE.workflow.repository
DISPATCHES = f"/actions/workflows/{SOURCE.child_workflow_id}/dispatches"


class MemoryValkey:
    """Exactly the Valkey calls the dispatch claim makes, kept in memory.

    Values come back as bytes, as the real client returns them. Expiry is not
    modelled: no test here outlives the claim.
    """

    def __init__(self) -> None:
        self.values: dict[str, bytes] = {}

    async def get(self, key: str) -> bytes | None:
        return self.values.get(key)

    async def set(
        self,
        key: str,
        value: str,
        *,
        nx: bool = False,
        xx: bool = False,
        ex: int | None = None,
        keepttl: bool = False,
    ) -> bool | None:
        if (nx and key in self.values) or (xx and key not in self.values):
            return None
        self.values[key] = value.encode()
        return True

    async def delete(self, *keys: str) -> int:
        return sum(self.values.pop(key, None) is not None for key in keys)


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

    def run(
        github: FakeGitHub, valkey: MemoryValkey, request_id: UUID, *, before_deadline: bool
    ) -> RepairVerdict:
        async def go() -> RepairVerdict:
            async with httpx.AsyncClient(transport=httpx.MockTransport(github)) as client:
                return await observe(
                    valkey,  # type: ignore[arg-type]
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
def test_refused_dispatch_ends_the_repair_once_without_waiting(
    gate: Callable[..., RepairVerdict], status: int
) -> None:
    github = FakeGitHub(
        lambda: httpx.Response(status, json={"message": "Resource not accessible by integration"})
    )
    valkey = MemoryValkey()
    request_id = uuid4()

    first = gate(github, valkey, request_id, before_deadline=True)
    assert first == RepairVerdict(NIGHTLY_DISPATCH_REFUSED)
    assert first.pending is False and not first.verified
    assert "Reason: `nightly_dispatch_refused`." in first.summary(HEAD)
    assert github.posts == 1
    assert valkey.values[_claim_key(request_id)] == b"refused"

    # A later pass (settlement retry or another poller) ends the same way and
    # never dispatches again, although it may still dispatch by the clock.
    second = gate(github, valkey, request_id, before_deadline=True)
    assert second == RepairVerdict(NIGHTLY_DISPATCH_REFUSED)
    assert github.posts == 1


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
    ],
    ids=["timeout", "status_500", "status_503", "status_408", "status_429", "status_200_empty"],
)
def test_ambiguous_dispatch_waits_for_the_deadline_without_redispatch(
    gate: Callable[..., RepairVerdict], dispatch: Callable[[], httpx.Response]
) -> None:
    github = FakeGitHub(dispatch)
    valkey = MemoryValkey()
    request_id = uuid4()

    first = gate(github, valkey, request_id, before_deadline=True)
    assert first == RepairVerdict("nightly_dispatch_unconfirmed", pending=True)
    assert github.posts == 1
    assert valkey.values[_claim_key(request_id)] == b"dispatching"

    second = gate(github, valkey, request_id, before_deadline=True)
    assert second == RepairVerdict("nightly_dispatch_unconfirmed", pending=True)
    assert github.posts == 1

    late = gate(github, valkey, request_id, before_deadline=False)
    assert late == RepairVerdict("nightly_dispatch_unconfirmed", pending=False)
    assert not late.verified
    assert github.posts == 1
    assert terminal_cause(Verdict(kind="unverified", reason=late.reason)) == "ci_unverified"
