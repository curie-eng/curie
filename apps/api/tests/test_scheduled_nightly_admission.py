"""Scheduled CI intake admits a repair without a label (ADR 0299 decision 2, #6065).

These tests drive the real poll pass (``poll_once``) over a migrated disposable
Postgres. GitHub REST is the in-process `PollGitHub` stand-in, extended here
with issue creation, the created-since issue listing and issue closing:

https://docs.github.com/en/rest/issues/issues#create-an-issue
https://docs.github.com/en/rest/issues/issues#list-repository-issues
https://docs.github.com/en/rest/issues/issues#update-an-issue

The scheduled run resolver is a fake with the production call shape
(`factory_scheduled_intake.ScheduledRuns`), injected at `scheduled_runs`,
while policy and admission run against the real co-worker team store and
real `workitem_dispatch.admit`. Each test names, in a comment, the source
change that makes it fail.
"""

from __future__ import annotations

import asyncio
import hashlib
import itertools
import json
import sys
import time
import uuid
from collections.abc import Callable, Iterator
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import httpx
import pytest
from curie_api import factory_scheduled_intake
from curie_api.config import get_settings, parse_scheduled_sources
from curie_api.factory_autonomy import (
    AutonomyLevel,
    BoundWorkflow,
    ChildRun,
    EffectivePolicy,
    FailingTest,
    ScheduledAdmission,
    ScheduledExclusion,
    ScheduledRunPending,
    ScheduledRunUnavailable,
    ScheduledSource,
    WrapperRun,
)
from curie_api.factory_base_reconcile import base_selection_unchanged, observe_base_labels
from curie_api.factory_poll_intake import Cadence, IntakeClock, poll_once
from curie_api.forges.types import RepositoryRef
from curie_api.models import WorkItem
from fastapi.testclient import TestClient
from sqlalchemy import select, text
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

sys.path.insert(0, str(Path(__file__).resolve().parent))

from coworker_team_support import seed_default_team  # noqa: E402
from forge_fakes.github import (  # noqa: E402
    APP_SLUG,
    LABEL,
    REPO,
    REPO_ID,
    forges_document,
    github_repository_binding,
)
from test_factory_poll_intake import (  # noqa: E402
    PollGitHub,
    _PlantedIssue,
    _reconfigure,
    poll_factory,
)

__all__ = ["poll_factory"]

# The production wiring, kept before the fixture swaps in the fake policy.
_STORE_POLICY_SETTINGS = factory_scheduled_intake.policy_settings

WRAPPER = 364994617
CHILD = 307513450
CRON = "15 6 * * *"
JOB = "UI (lint + vitest + build + Playwright)"
STEP = "Unit tests (vitest)"
ASSERTION = "src/app.test.ts > App > renders the header"
HEAD = "a" * 40
LATER_HEAD = "b" * 40
# The fake's heads are ordered by their text: a later commit sorts after.
NEWEST_HEAD = "f" * 40
CREATOR = f"{APP_SLUG}[bot]"
_NUMBERS = itertools.count(7100)
_RUNS = itertools.count(91000)


def _sql(statement: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
    """Run one statement in its own committed transaction."""

    async def go() -> list[dict[str, Any]]:
        engine = create_async_engine(get_settings().database_url)
        try:
            async with engine.begin() as connection:
                result = await connection.execute(text(statement), params or {})
                return [dict(row) for row in result.mappings()] if result.returns_rows else []
        finally:
            await engine.dispose()

    return asyncio.run(go())


def _repository() -> RepositoryRef:
    return RepositoryRef("github", "github.com", str(REPO_ID), REPO)


def _source() -> ScheduledSource:
    return ScheduledSource(
        workflow=BoundWorkflow(_repository(), WRAPPER),
        cron=CRON,
        target_ref="main",
        child_workflow_id=CHILD,
        job=JOB,
        test_step=STEP,
    )


def _key(assertion: str) -> str:
    return "scheduled-ci:v1:" + hashlib.sha256(assertion.encode()).hexdigest()


def admission(
    run_id: int,
    *,
    assertion: str = ASSERTION,
    cron: str = CRON,
    head: str = HEAD,
) -> ScheduledAdmission:
    return ScheduledAdmission(
        repository=_repository(),
        wrapper=WrapperRun(WRAPPER, run_id, 1, cron),
        target_ref="main",
        child=ChildRun(CHILD, run_id + 500000, 1),
        head_sha=head,
        failing_test=FailingTest(JOB, assertion),
        work_item_key=_key(assertion),
    )


Answer = tuple[ScheduledAdmission, ...] | ScheduledExclusion | BaseException


@dataclass
class FakeRuns:
    """The resolver: listed runs and one answer (or a queue of answers) per run."""

    listed: list[int] = field(default_factory=list)
    answers: dict[int, list[Answer]] = field(default_factory=dict)
    calls: list[int] = field(default_factory=list)
    # The creation time and head of a green child run on the target ref;
    # None while there is none. `already_fixed` answers True only when that
    # run is newer than the cutoff intake passes and its head is ahead of the
    # head intake passes, as the resolver does (compare "ahead").
    green_at: datetime | None = None
    green_head: str = NEWEST_HEAD
    fixed_calls: int = 0
    cutoffs: list[datetime] = field(default_factory=list)
    heads: list[str] = field(default_factory=list)
    # GitHub's created_at per wrapper run; unset runs were created just now.
    created: dict[int, datetime] = field(default_factory=dict)

    def answer(self, run_id: int, *answers: Answer) -> None:
        if run_id not in self.listed:
            self.listed.append(run_id)
        self.answers[run_id] = list(answers)

    async def completed_schedule_runs(
        self, source: ScheduledSource, *, since: datetime
    ) -> list[int]:
        assert source.workflow.workflow_id == WRAPPER
        return list(self.listed)

    async def __call__(
        self, source: ScheduledSource, wrapper_run_id: int
    ) -> tuple[ScheduledAdmission, ...] | ScheduledExclusion:
        self.calls.append(wrapper_run_id)
        queue = self.answers[wrapper_run_id]
        result = queue.pop(0) if len(queue) > 1 else queue[0]
        if isinstance(result, BaseException):
            raise result
        return result

    async def already_fixed(
        self, source: ScheduledSource, *, target_ref: str, head_sha: str, after: datetime
    ) -> bool:
        assert after.tzinfo is not None and target_ref == "main"
        self.fixed_calls += 1
        self.cutoffs.append(after)
        self.heads.append(head_sha)
        return self.green_at is not None and self.green_at > after and self.green_head > head_sha

    async def wrapper_created_at(self, source: ScheduledSource, wrapper_run_id: int) -> datetime:
        return self.created.get(wrapper_run_id, datetime.now(UTC))


@dataclass
class ScheduledHub:
    """GitHub issue creation, listing and closing over `PollGitHub`."""

    github: PollGitHub
    original: Callable[[httpx.Request], httpx.Response]
    created: dict[int, dict[str, Any]] = field(default_factory=dict)
    posts: int = 0
    # Each POST takes the next mode: "ok", "lands" (created, answers 504),
    # "lost" (nothing created, answers 504), or a status code string such as
    # "422" (nothing created, answers that status). Empty means "ok".
    post_modes: list[str] = field(default_factory=list)
    actions: list[str] = field(default_factory=list)
    patches: list[int] = field(default_factory=list)
    # The next this many issue PATCHes answer 503 and change nothing.
    patch_failures: int = 0
    # Deleted issues: every request on one answers this status (404 or 410).
    gone: dict[int, int] = field(default_factory=dict)

    def land(self, title: str, body: str) -> int:
        number = next(_NUMBERS)
        self.created[number] = {
            "number": number,
            "title": title,
            "body": body,
            "user": {"id": 1001, "login": CREATOR, "type": "Bot"},
            "created_at": datetime.now(UTC).isoformat().replace("+00:00", "Z"),
        }
        self.github.issues[number] = _PlantedIssue(
            number=number,
            state="open",
            labeled=False,
            labeled_at=datetime.now(UTC),
            event_id=850000 + number,
        )
        return number

    def view(self, number: int) -> dict[str, Any]:
        issue = self.github.issues[number]
        return {
            **self.created[number],
            "state": issue.state,
            "labels": [{"name": name} for name in issue.base_labels],
            "updated_at": self.created[number]["created_at"],
        }

    def handle(self, request: httpx.Request) -> httpx.Response:
        path = request.url.path
        root = f"/repos/{REPO}"
        for number, status in self.gone.items():
            if path == f"{root}/issues/{number}" or path.startswith(f"{root}/issues/{number}/"):
                return httpx.Response(status, json={"message": "Gone"})
        if "/actions/" in path:
            self.actions.append(path)
            return httpx.Response(404, json={"message": "Not Found"})
        if path == f"{root}/issues" and request.method == "POST":
            self.posts += 1
            mode = self.post_modes.pop(0) if self.post_modes else "ok"
            payload = json.loads(request.content)
            if mode.isdigit():
                return httpx.Response(int(mode), json={"message": "refused"})
            number = None
            if mode in ("ok", "lands"):
                number = self.land(payload["title"], payload["body"])
            if mode == "ok":
                assert number is not None
                return httpx.Response(201, json=self.view(number))
            return httpx.Response(504, json={"message": "Gateway Timeout"})
        if path == f"{root}/issues" and "creator" in request.url.params:
            params = request.url.params
            assert params["state"] == "all" and params["sort"] == "created"
            assert params["direction"] == "asc"
            listed = [
                self.view(number)
                for number in sorted(self.created)
                if self.created[number]["user"]["login"] == params["creator"]
            ]
            size, page = int(params.get("per_page", "30")), int(params.get("page", "1"))
            return httpx.Response(200, json=listed[(page - 1) * size : page * size])
        tail = path.rsplit("/", 1)[-1]
        if request.method == "PATCH" and path == f"{root}/issues/{tail}" and tail.isdigit():
            number = int(tail)
            if self.patch_failures:
                self.patch_failures -= 1
                return httpx.Response(503, json={"message": "Service Unavailable"})
            self.patches.append(number)
            if json.loads(request.content).get("state") == "closed":
                self.github.issues[number].state = "closed"
            return httpx.Response(200, json=self.view(number))
        return self.original(request)


@dataclass
class Scheduled:
    client: TestClient
    github: PollGitHub
    hub: ScheduledHub
    runs: FakeRuns


def _sources_env() -> str:
    return json.dumps(
        [
            {
                "repository": REPO,
                "repository_id": REPO_ID,
                "wrapper_workflow_id": WRAPPER,
                "cron": CRON,
                "target_ref": "main",
                "child_workflow_id": CHILD,
                "job": JOB,
                "test_step": STEP,
            }
        ]
    )


def _configure(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    *,
    sources: bool = True,
    bases: tuple[list[str], str] = (["main", "next"], "main"),
    **env: str,
) -> None:
    _reconfigure(
        monkeypatch,
        tmp_path,
        bindings=[github_repository_binding(bases=bases[0], default_base=bases[1])],
    )
    monkeypatch.setenv("FACTORY_SCHEDULED_SOURCES", _sources_env() if sources else "[]")
    monkeypatch.setenv(
        "FACTORY_SCHEDULED_PILOT",
        json.dumps(
            {
                "target_ref": "main",
                "job": JOB,
                "test_step": STEP,
                "dispatch_job": "Dispatch scheduled kind CI",
                "verify_job": "Verify scheduled kind CI",
            }
        ),
    )
    for key, value in env.items():
        monkeypatch.setenv(key, value)
    get_settings.cache_clear()


@pytest.fixture
def scheduled(
    poll_factory: tuple[TestClient, PollGitHub], monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> Iterator[Scheduled]:
    client, github = poll_factory
    _sql("TRUNCATE curie.factory_scheduled_observations, curie.coworker_teams CASCADE")
    hub = ScheduledHub(github, github.handle)
    monkeypatch.setattr(github, "handle", hub.handle)
    runs = FakeRuns()
    monkeypatch.setattr(factory_scheduled_intake, "scheduled_runs", lambda *_a, **_k: runs)
    _configure(monkeypatch, tmp_path)

    [agent] = _sql(
        "SELECT agent_id FROM curie.agent_channels WHERE kind = 'github' AND address = :r",
        {"r": REPO},
    )

    async def seed_enrolled() -> None:
        engine = create_async_engine(get_settings().database_url)
        try:
            sessions = async_sessionmaker(engine, expire_on_commit=False)
            await seed_default_team(
                sessions,
                agent["agent_id"],
                default_level=int(AutonomyLevel.GUIDED),
                ci_workflow=_source().workflow,
                ci_override=int(AutonomyLevel.TRUSTED),
            )
        finally:
            await engine.dispose()

    asyncio.run(seed_enrolled())
    try:
        yield Scheduled(client, github, hub, runs)
    finally:
        _sql("TRUNCATE curie.work_items, curie.coworker_teams CASCADE")


def _pass() -> None:
    async def go() -> None:
        engine = create_async_engine(get_settings().database_url)
        try:
            async with httpx.AsyncClient() as http:
                await poll_once(
                    async_sessionmaker(engine, expire_on_commit=False), get_settings(), http
                )
        finally:
            await engine.dispose()

    asyncio.run(go())


def _items() -> list[dict[str, Any]]:
    return _sql("SELECT * FROM curie.factory_scheduled_items ORDER BY created_at")


def _signals() -> list[dict[str, Any]]:
    return _sql("SELECT * FROM curie.factory_scheduled_signals ORDER BY observed_at")


def _observations() -> list[dict[str, Any]]:
    return _sql("SELECT * FROM curie.factory_scheduled_observations ORDER BY wrapper_run_id")


def _work_items() -> list[dict[str, Any]]:
    return _sql(
        "SELECT w.*, (SELECT count(*) FROM curie.execution_requests r "
        "WHERE r.work_item_id = w.id) AS requests FROM curie.work_items w"
    )


def _backdate_post(minutes: int = 11) -> None:
    _sql(
        "UPDATE curie.factory_scheduled_items SET "
        "issue_post_started_at = issue_post_started_at - make_interval(mins => :m), "
        "issue_post_ambiguous_at = issue_post_ambiguous_at - make_interval(mins => :m), "
        "created_at = created_at - make_interval(mins => :m)",
        {"m": minutes},
    )


def _admitted_once(env: Scheduled) -> tuple[dict[str, Any], dict[str, Any]]:
    run_id = next(_RUNS)
    env.runs.answer(run_id, (admission(run_id),))
    _pass()
    [item] = _items()
    [work_item] = _work_items()
    return item, work_item


# 1 ---------------------------------------------------------------------------------------


def test_no_sources_makes_no_actions_request(
    scheduled: Scheduled, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    # Breaks if `_poll_repository` runs the scheduled step without a source
    # naming the repository. The positive control below proves the probe sees
    # Actions traffic when a source is configured.
    monkeypatch.setattr(factory_scheduled_intake, "scheduled_runs", _production_runs)
    _configure(monkeypatch, tmp_path, sources=False)
    _pass()
    assert scheduled.hub.actions == []
    assert _observations() == []

    _configure(monkeypatch, tmp_path, sources=True)
    _pass()
    assert scheduled.hub.actions, "a configured source reads the Actions API"


def _production_runs(*args: Any, **kwargs: Any) -> Any:
    from curie_api.forges.github.scheduled_runs import GitHubScheduledRuns

    return GitHubScheduledRuns(*args, **kwargs)


# 2 ---------------------------------------------------------------------------------------


def test_one_admission_starts_one_repair(scheduled: Scheduled) -> None:
    # Breaks if the item, issue or WorkItem is written more than once, if the
    # policy is not captured, or if the WorkItem is admitted with a label, a
    # floating base or a request id other than the item's.
    item, work_item = _admitted_once(scheduled)

    assert scheduled.hub.posts == 1
    assert item["issue_number"] in scheduled.hub.created
    issue = scheduled.hub.created[item["issue_number"]]
    assert issue["title"] == f"Scheduled CI regression: {ASSERTION}"
    assert f"<!-- curie-scheduled-item:{item['id']} -->" in issue["body"]
    assert "\u2014" not in issue["body"]
    # Review r2 finding 10. Breaks if the repair procedure names a package
    # manager or directory instead of the failing step of the child workflow.
    assert f"step `{STEP}` in job `{JOB}`" in issue["body"]
    assert f"child workflow {CHILD}" in issue["body"]
    assert "pnpm" not in issue["body"] and "apps/ui" not in issue["body"]
    assert (item["policy_level"], item["policy_version"], item["policy_source"]) == (
        int(AutonomyLevel.TRUSTED),
        1,
        "override",
    )
    assert work_item["team_id"] is not None
    assert work_item["work_type_id"] is not None
    assert work_item["work_type_source"] == "admitted"
    assert work_item["autonomy_level_at_intake"] == int(AutonomyLevel.TRUSTED)
    assert item["work_item_id"] == work_item["id"]
    assert work_item["requests"] == 1
    [request] = _sql(
        "SELECT id, requester, objective FROM curie.execution_requests WHERE work_item_id = :w",
        {"w": work_item["id"]},
    )
    assert request["id"] == item["request_id"]
    assert request["objective"] == f"https://github.com/{REPO}/issues/{item['issue_number']}"
    assert request["requester"].startswith("github:app-") and request["requester"].endswith(CREATOR)
    assert work_item["trigger_label"] is None
    assert work_item["tracker_issue_id"] == str(item["issue_number"])
    assert (work_item["base_branch"], work_item["base_source"]) == ("main", "default")
    assert item["memory_rules_state"] == work_item["memory_rules_state"]
    assert item["memory_rules_sha256"] == work_item["memory_rules_sha256"]
    [observation] = _observations()
    assert observation["outcome"] == "admitted"
    assert len(_signals()) == 1


# 3, 4 ------------------------------------------------------------------------------------


def test_duplicate_poll_adds_nothing(scheduled: Scheduled) -> None:
    # Breaks if a settled run is resolved again or a receipt is not keyed by
    # (item, wrapper run).
    _admitted_once(scheduled)
    calls = len(scheduled.runs.calls)
    _pass()
    _pass()
    assert len(scheduled.runs.calls) == calls
    assert scheduled.hub.posts == 1
    assert len(_signals()) == 1
    assert len(_work_items()) == 1


def test_later_nightly_with_the_same_assertion_adds_a_receipt(scheduled: Scheduled) -> None:
    # Breaks if the item key took the cron, wrapper run or head into account,
    # or if the later signal replaced the first origin.
    item, _ = _admitted_once(scheduled)
    later = next(_RUNS)
    scheduled.runs.answer(later, (admission(later, cron="45 5 * * *", head=LATER_HEAD),))
    _pass()
    [same] = _items()
    assert same["id"] == item["id"]
    assert (same["wrapper_run_id"], same["head_sha"]) == (item["wrapper_run_id"], HEAD)
    receipts = _signals()
    assert [r["wrapper_run_id"] for r in receipts] == [item["wrapper_run_id"], later]
    assert receipts[1]["head_sha"] == LATER_HEAD and receipts[1]["cron"] == "45 5 * * *"
    assert scheduled.hub.posts == 1
    assert len(_work_items()) == 1


# Recurrence --------------------------------------------------------------------------------


def _settle_by_closing(env: Scheduled) -> tuple[dict[str, Any], datetime]:
    """One admitted repair whose tracking issue a person closed: the poll pass
    cancels its WorkItem. Answers the item and the cancellation time."""

    item, _ = _admitted_once(env)
    env.github.close_issue(item["issue_number"])
    _pass()
    [work_item] = _work_items()
    assert work_item["cancelled_at"] is not None
    return item, work_item["cancelled_at"]


def test_later_nightly_after_settlement_starts_the_next_generation(scheduled: Scheduled) -> None:
    # Breaks if a key maps to one item forever: a settled item would then only
    # gain a receipt and the regression would never be repaired again.
    first, cancelled_at = _settle_by_closing(scheduled)
    later = next(_RUNS)
    scheduled.runs.answer(later, (admission(later, head=LATER_HEAD),))
    scheduled.runs.created[later] = cancelled_at + timedelta(minutes=1)
    _pass()
    _pass()  # a duplicate poll resolves to the same generation
    old, new = sorted(_items(), key=lambda row: row["generation"])
    assert (old["id"], old["generation"], new["generation"]) == (first["id"], 1, 2)
    assert old["settled_at"] == cancelled_at and new["settled_at"] is None
    assert new["work_item_key"] == old["work_item_key"]
    assert new["request_id"] != old["request_id"]
    assert (new["wrapper_run_id"], new["head_sha"]) == (later, LATER_HEAD)
    assert scheduled.hub.posts == 2
    assert new["issue_number"] not in (None, old["issue_number"])
    assert (
        f"<!-- curie-scheduled-item:{new['id']} -->"
        in (scheduled.hub.created[new["issue_number"]]["body"])
    )
    work_items = {row["id"]: row for row in _work_items()}
    assert set(work_items) == {old["work_item_id"], new["work_item_id"]}
    assert work_items[new["work_item_id"]]["cancelled_at"] is None
    assert work_items[new["work_item_id"]]["requests"] == 1
    [request] = _sql(
        "SELECT id FROM curie.execution_requests WHERE work_item_id = :w",
        {"w": new["work_item_id"]},
    )
    assert request["id"] == new["request_id"]
    receipts = {(r["item_id"], r["wrapper_run_id"]) for r in _signals()}
    assert receipts == {(old["id"], old["wrapper_run_id"]), (new["id"], later)}


def test_run_created_before_settlement_only_adds_a_receipt(scheduled: Scheduled) -> None:
    # Breaks if a nightly that started before the item settled (and reports
    # the failure only now) opens a second repair.
    first, cancelled_at = _settle_by_closing(scheduled)
    earlier = next(_RUNS)
    scheduled.runs.answer(earlier, (admission(earlier, head=LATER_HEAD),))
    scheduled.runs.created[earlier] = cancelled_at - timedelta(minutes=1)
    _pass()
    [item] = _items()
    assert item["id"] == first["id"] and item["settled_at"] == cancelled_at
    receipts = [(r["item_id"], r["wrapper_run_id"]) for r in _signals()]
    assert receipts == [(first["id"], first["wrapper_run_id"]), (first["id"], earlier)]
    assert scheduled.hub.posts == 1 and len(_work_items()) == 1
    assert {o["wrapper_run_id"]: o["outcome"] for o in _observations()}[earlier] == "admitted"


def test_concurrent_admissions_never_leave_two_unsettled_items(scheduled: Scheduled) -> None:
    # Breaks if the key's advisory lock or the partial unique index on
    # unsettled items is dropped: concurrent passes would then start two
    # generations of one key (or fail on the index).
    first, cancelled_at = _settle_by_closing(scheduled)
    policy = EffectivePolicy(AutonomyLevel.TRUSTED, 7, "override")
    fresh = "src/other.test.ts > Other > renders"

    async def go() -> tuple[list[uuid.UUID], list[uuid.UUID]]:
        engine = create_async_engine(get_settings().database_url, pool_size=12)
        maker = async_sessionmaker(engine, expire_on_commit=False)

        async def admit(assertion: str) -> uuid.UUID:
            run_id = next(_RUNS)
            items = factory_scheduled_intake.ScheduledItems(
                maker,
                agent_id=first["agent_id"],
                binding_id=first["binding_id"],
                policy=policy,
                wrapper_created_at=cancelled_at + timedelta(minutes=1),
            )
            return await items(admission(run_id, assertion=assertion))

        try:
            settled_key = await asyncio.gather(*(admit(ASSERTION) for _ in range(6)))
            new_key = await asyncio.gather(*(admit(fresh) for _ in range(6)))
            return list(settled_key), list(new_key)
        finally:
            await engine.dispose()

    settled_key, new_key = asyncio.run(go())
    assert len(set(settled_key)) == 1 and settled_key[0] != first["id"]
    assert len(set(new_key)) == 1
    unsettled = _sql(
        "SELECT work_item_key, generation FROM curie.factory_scheduled_items "
        "WHERE settled_at IS NULL ORDER BY work_item_key"
    )
    assert sorted((row["work_item_key"], row["generation"]) for row in unsettled) == sorted(
        [(_key(ASSERTION), 2), (_key(fresh), 1)]
    )
    assert len(_signals()) == 13

    # The database refuses a second unsettled generation whoever writes it.
    [row] = _sql(
        "SELECT * FROM curie.factory_scheduled_items WHERE work_item_key = :k AND generation = 2",
        {"k": _key(ASSERTION)},
    )
    row.update(id=uuid.uuid4(), request_id=uuid.uuid4(), generation=3)
    columns = ", ".join(row)
    values = ", ".join(f":{name}" for name in row)
    with pytest.raises(Exception, match="factory_scheduled_items_unsettled_key"):
        _sql(f"INSERT INTO curie.factory_scheduled_items ({columns}) VALUES ({values})", row)


# 5, 6, 7 and R10 -------------------------------------------------------------------------


def test_interrupted_delivery_adopts_the_posted_issue(
    scheduled: Scheduled, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Breaks if a retry POSTs again without listing, or if a POST that never
    # recorded its number is not treated as ambiguous.
    original = factory_scheduled_intake._record_posted

    async def crash(*args: Any) -> None:
        raise RuntimeError("process stopped after the POST")

    monkeypatch.setattr(factory_scheduled_intake, "_record_posted", crash)
    run_id = next(_RUNS)
    scheduled.runs.answer(run_id, (admission(run_id),))
    _pass()
    [item] = _items()
    assert item["issue_number"] is None and scheduled.hub.posts == 1
    monkeypatch.setattr(factory_scheduled_intake, "_record_posted", original)
    _pass()  # inside ten minutes of the unknown POST: defers
    assert _items()[0]["issue_number"] is None and scheduled.hub.posts == 1
    _backdate_post()
    _pass()
    [item] = _items()
    assert item["issue_number"] == next(iter(scheduled.hub.created))
    assert scheduled.hub.posts == 1
    [work_item] = _work_items()
    assert work_item["requests"] == 1


def test_timed_out_post_whose_issue_lands_later(scheduled: Scheduled) -> None:
    # Breaks if the ten minute deferral or the marker lookup is dropped.
    scheduled.hub.post_modes = ["lost"]
    run_id = next(_RUNS)
    scheduled.runs.answer(run_id, (admission(run_id),))
    _pass()
    [item] = _items()
    assert item["issue_post_ambiguous_at"] is not None and item["issue_number"] is None
    _pass()
    assert scheduled.hub.posts == 1, "a retry within ten minutes defers"
    landed = scheduled.hub.land("late", f"body\n<!-- curie-scheduled-item:{item['id']} -->")
    _backdate_post()
    _pass()
    assert scheduled.hub.posts == 1
    assert _items()[0]["issue_number"] == landed
    assert len(_work_items()) == 1


def test_two_marker_issues_lowest_linked_other_closed(scheduled: Scheduled) -> None:
    # Breaks if adoption picks any but the lowest, or duplicates stay open.
    scheduled.hub.post_modes = ["lands"]
    run_id = next(_RUNS)
    scheduled.runs.answer(run_id, (admission(run_id),))
    _pass()
    [item] = _items()
    [first] = scheduled.hub.created
    second = scheduled.hub.land("again", f"x\n<!-- curie-scheduled-item:{item['id']} -->")
    _backdate_post()
    _pass()
    assert _items()[0]["issue_number"] == first
    assert scheduled.github.issues[second].state == "closed"
    assert scheduled.github.issues[first].state == "open"
    closing = [
        c for c in scheduled.github.comments.values() if c["issue_url"].endswith(f"/{second}")
    ]
    assert any(f"#{first}" in c["body"] for c in closing)
    assert scheduled.hub.posts == 1


def test_late_duplicate_after_the_retry_is_swept(scheduled: Scheduled) -> None:
    # R10, the other ordering: the lost POST's issue lands after the retry
    # linked a new one. Breaks if the day-long duplicate sweep is dropped.
    scheduled.hub.post_modes = ["lost", "ok"]
    run_id = next(_RUNS)
    scheduled.runs.answer(run_id, (admission(run_id),))
    _pass()
    _backdate_post()
    _pass()
    [item] = _items()
    linked = item["issue_number"]
    assert linked is not None and scheduled.hub.posts == 2
    late = scheduled.hub.land("late", f"x\n<!-- curie-scheduled-item:{item['id']} -->")
    _pass()
    assert scheduled.github.issues[late].state == "closed"
    assert scheduled.github.issues[linked].state == "open"
    assert _items()[0]["issue_number"] == linked
    assert len(_work_items()) == 1


# 8, 9 ------------------------------------------------------------------------------------


@pytest.mark.parametrize(
    "reason",
    [
        "not_scheduled",
        "wrapper_rerun",
        "cron_not_selected",
        "wrong_branch",
        "no_child",
        "job_not_failed",
        "failed_before_tests",
        "no_assertion",
        "too_many_failures",
        "already_fixed",
        "unresolved",
    ],
)
def test_exclusion_settles_one_row_and_starts_nothing(scheduled: Scheduled, reason: str) -> None:
    # Breaks if an exclusion creates an item or is resolved again.
    run_id = next(_RUNS)
    scheduled.runs.answer(run_id, ScheduledExclusion(_repository(), run_id, reason))  # type: ignore[arg-type]
    _pass()
    _pass()
    [observation] = _observations()
    assert (observation["wrapper_run_id"], observation["outcome"]) == (run_id, reason)
    assert scheduled.runs.calls == [run_id]
    assert _items() == [] and scheduled.hub.posts == 0 and _work_items() == []


@pytest.mark.parametrize(
    "failure",
    [ScheduledRunPending("in progress"), ScheduledRunUnavailable("503")],
    ids=["pending", "unavailable"],
)
def test_pending_run_is_retried_then_expires(scheduled: Scheduled, failure: BaseException) -> None:
    # Breaks if a retryable answer settles the run, or if a pending row never
    # settles once it leaves the lookback (restart safe: the row is durable).
    run_id = next(_RUNS)
    scheduled.runs.answer(run_id, failure)
    _pass()
    [observation] = _observations()
    assert observation["outcome"] is None
    _pass()
    assert scheduled.runs.calls == [run_id, run_id]
    scheduled.runs.listed.clear()  # the listing no longer shows it
    _sql(
        "UPDATE curie.factory_scheduled_observations "
        "SET first_seen_at = first_seen_at - interval '49 hours'"
    )
    _pass()
    [observation] = _observations()
    assert observation["outcome"] == "unresolved"
    assert scheduled.runs.calls == [run_id, run_id]
    assert _items() == []


def test_unavailable_then_success_admits(scheduled: Scheduled) -> None:
    # Breaks if a transient resolver failure settles the run.
    run_id = next(_RUNS)
    scheduled.runs.answer(run_id, ScheduledRunUnavailable("503"), (admission(run_id),))
    _pass()
    assert _items() == []
    _pass()
    assert len(_items()) == 1 and _observations()[0]["outcome"] == "admitted"


# 10 --------------------------------------------------------------------------------------


def test_no_policy_wiring_resolves_nothing(
    scheduled: Scheduled, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Breaks if the step lists or resolves runs without a policy store (R9).
    monkeypatch.setattr(factory_scheduled_intake, "policy_settings", lambda _settings: None)
    run_id = next(_RUNS)
    scheduled.runs.answer(run_id, (admission(run_id),))
    _pass()
    assert scheduled.runs.calls == [] and _observations() == [] and _items() == []


def test_production_policy_wiring_is_the_factory_store() -> None:
    # Breaks if production wiring answers no store (intake would never run)
    # or a store other than the factory policy tables.
    from curie_api.factory_autonomy_store import PostgresPolicySettings

    maker = async_sessionmaker(create_async_engine(get_settings().database_url))
    assert isinstance(_STORE_POLICY_SETTINGS(maker), PostgresPolicySettings)


@pytest.mark.parametrize("answer", ["off", "not_enrolled"])
def test_a_workflow_off_or_not_enrolled_records_the_verified_occurrence_without_repair(
    scheduled: Scheduled, answer: str
) -> None:
    # Breaks if `_observe_runs` refuses before verifying and recording an
    # otherwise eligible failed observation, or admits repair work for a
    # workflow its factory has set to Off or never enrolled.
    if answer == "not_enrolled":
        _sql("TRUNCATE curie.coworker_teams CASCADE")
    else:
        _sql(
            "UPDATE curie.coworker_work_types SET autonomy_override = :lvl"
            " WHERE slug = 'scheduled-ci-repair'",
            {"lvl": int(AutonomyLevel.OFF)},
        )
    run_id = next(_RUNS)
    scheduled.runs.answer(run_id, (admission(run_id),))
    _pass()
    assert scheduled.runs.calls == [run_id]
    occurrences = _occurrences()
    assert len(occurrences) == 1
    [occurrence] = occurrences
    assert occurrence["provider_event_id"] == str(run_id)
    assert occurrence["logical_work_key"] == _key(ASSERTION)
    [observation] = _observations()
    assert observation["wrapper_run_id"] == run_id and observation["outcome"] is None
    assert _items() == [] and _signals() == [] and _work_items() == []
    assert scheduled.hub.posts == 0
    _pass()
    assert len(_occurrences()) == 1


def test_the_factory_policy_store_gates_and_records_admission(
    scheduled: Scheduled,
) -> None:
    # The production store end to end: breaks if intake admits before the
    # wrapper workflow is enrolled in the agent's factory, or records a
    # policy other than the store's effective level and version.
    from curie_api.factory_autonomy_store import PostgresPolicySettings
    from curie_api.forges.config import ForgesConfig
    from curie_api.forges.types import Actor

    _sql("TRUNCATE curie.coworker_teams CASCADE")
    run_id = next(_RUNS)
    scheduled.runs.answer(run_id, (admission(run_id),))
    _pass()
    assert scheduled.runs.calls == [run_id]
    assert len(_occurrences()) == 1
    [observation] = _observations()
    assert observation["outcome"] is None
    assert _items() == [] and _work_items() == [] and scheduled.hub.posts == 0

    [agent] = _sql(
        "SELECT agent_id FROM curie.agent_channels WHERE kind = 'github' AND address = :r",
        {"r": REPO},
    )
    workflow = BoundWorkflow(
        RepositoryRef(kind="github", host="github.com", project_id=str(REPO_ID), path=REPO),
        WRAPPER,
    )
    forges = ForgesConfig.model_validate(
        forges_document(bindings=[github_repository_binding(repo=REPO, repo_id=REPO_ID)])
    )
    actor = Actor(id="principal:00000000-0000-0000-0000-00000000a0da", login="Ada")

    async def enroll() -> EffectivePolicy:
        engine = create_async_engine(get_settings().database_url)
        try:
            store = PostgresPolicySettings(async_sessionmaker(engine, expire_on_commit=False))
            await store.enroll_workflow(agent["agent_id"], workflow, actor, forges)
            return await store.resolve(agent["agent_id"], workflow)
        finally:
            await engine.dispose()

    effective = asyncio.run(enroll())
    assert effective.level != AutonomyLevel.OFF
    _pass()
    [item] = _items()
    assert (item["policy_level"], item["policy_version"], item["policy_source"]) == (
        int(effective.level),
        effective.version,
        effective.source,
    )
    assert item["work_item_id"] is not None


def test_admission_holds_policy_lock_through_its_write(
    scheduled: Scheduled, monkeypatch: pytest.MonkeyPatch
) -> None:
    from curie_api.factory_autonomy import PolicyUpdated, WorkflowSetting
    from curie_api.factory_autonomy_store import PostgresPolicySettings, compare_and_set_in
    from curie_api.forges.config import ForgesConfig
    from curie_api.forges.types import Actor
    from sqlalchemy.exc import DBAPIError

    _sql("TRUNCATE curie.coworker_teams CASCADE")
    [agent] = _sql(
        "SELECT agent_id FROM curie.agent_channels WHERE kind = 'github' AND address = :r",
        {"r": REPO},
    )
    agent_id = agent["agent_id"]
    workflow = _source().workflow
    actor = Actor(id="principal:00000000-0000-0000-0000-00000000a0da", login="Ada")
    forges = ForgesConfig.model_validate(
        forges_document(bindings=[github_repository_binding(repo=REPO, repo_id=REPO_ID)])
    )
    original = factory_scheduled_intake.ScheduledItems.write
    blocked: list[int] = []

    async def go() -> None:
        engine = create_async_engine(get_settings().database_url)
        sessions = async_sessionmaker(engine, expire_on_commit=False)
        store = PostgresPolicySettings(sessions)
        try:
            enrollment = await store.enroll_workflow(agent_id, workflow, actor, forges)
            change = WorkflowSetting(workflow, AutonomyLevel.OFF)

            async def write(self: Any, session: Any, signal: ScheduledAdmission) -> Any:
                async with sessions() as writer:
                    await writer.execute(text("SET LOCAL lock_timeout = '250ms'"))
                    with pytest.raises(DBAPIError) as error:
                        await compare_and_set_in(
                            writer, agent_id, change, enrollment.version, actor
                        )
                    assert error.value.orig.sqlstate == "55P03"
                    blocked.append(signal.wrapper.run_id)
                return await original(self, session, signal)

            monkeypatch.setattr(factory_scheduled_intake.ScheduledItems, "write", write)
            async with httpx.AsyncClient() as http:
                await poll_once(sessions, get_settings(), http)

            off = await store.compare_and_set(agent_id, change, enrollment.version, actor)
            assert off == PolicyUpdated(version=enrollment.version + 1)
            assert (await store.resolve(agent_id, workflow)).level == AutonomyLevel.OFF
        finally:
            await engine.dispose()

    run_id = next(_RUNS)
    scheduled.runs.answer(run_id, (admission(run_id),))
    asyncio.run(go())
    assert blocked == [run_id]
    [item] = _items()
    assert item["work_item_id"] is not None


def test_policy_switched_off_during_resolution_defers_admission(
    scheduled: Scheduled, monkeypatch: pytest.MonkeyPatch
) -> None:
    from curie_api.factory_autonomy import WorkflowSetting
    from curie_api.factory_autonomy_store import PostgresPolicySettings
    from curie_api.forges.config import ForgesConfig
    from curie_api.forges.types import Actor

    _sql("TRUNCATE curie.coworker_teams CASCADE")
    [agent] = _sql(
        "SELECT agent_id FROM curie.agent_channels WHERE kind = 'github' AND address = :r",
        {"r": REPO},
    )
    workflow = _source().workflow
    actor = Actor(id="principal:00000000-0000-0000-0000-00000000a0da", login="Ada")
    forges = ForgesConfig.model_validate(
        forges_document(bindings=[github_repository_binding(repo=REPO, repo_id=REPO_ID)])
    )

    async def enroll() -> None:
        engine = create_async_engine(get_settings().database_url)
        try:
            store = PostgresPolicySettings(async_sessionmaker(engine, expire_on_commit=False))
            await store.enroll_workflow(agent["agent_id"], workflow, actor, forges)
        finally:
            await engine.dispose()

    asyncio.run(enroll())
    from curie_api import coworker_policy

    original_resolve = coworker_policy.resolve_admission
    flipped = False

    async def switch_off_after_preflight(*args: Any, **kwargs: Any) -> Any:
        nonlocal flipped
        decision = await original_resolve(*args, **kwargs)
        if not flipped:
            flipped = True
            engine = create_async_engine(get_settings().database_url)
            try:
                store = PostgresPolicySettings(
                    async_sessionmaker(engine, expire_on_commit=False)
                )
                current = await store.resolve(agent["agent_id"], workflow)
                await store.compare_and_set(
                    agent["agent_id"],
                    WorkflowSetting(workflow, AutonomyLevel.OFF),
                    current.version,
                    actor,
                )
            finally:
                await engine.dispose()
        return decision

    monkeypatch.setattr(coworker_policy, "resolve_admission", switch_off_after_preflight)
    run_id = next(_RUNS)
    scheduled.runs.answer(run_id, (admission(run_id),))
    _pass()
    assert flipped
    occurrences = _occurrences()
    assert len(occurrences) == 1
    [occurrence] = occurrences
    assert occurrence["provider_event_id"] == str(run_id)
    assert _items() == [] and _signals() == [] and _work_items() == []
    assert scheduled.hub.posts == 0
    assert all(row["outcome"] is None for row in _observations())

    async def resume_policy() -> EffectivePolicy:
        engine = create_async_engine(get_settings().database_url)
        try:
            store = PostgresPolicySettings(async_sessionmaker(engine, expire_on_commit=False))
            current = await store.resolve(agent["agent_id"], workflow)
            await store.compare_and_set(
                agent["agent_id"],
                WorkflowSetting(workflow, AutonomyLevel.GUIDED),
                current.version,
                actor,
            )
            return await store.resolve(agent["agent_id"], workflow)
        finally:
            await engine.dispose()

    expected = asyncio.run(resume_policy())

    async def switch_to_trusted_after_preflight(*args: Any, **kwargs: Any) -> Any:
        decision = await original_resolve(*args, **kwargs)
        engine = create_async_engine(get_settings().database_url)
        try:
            store = PostgresPolicySettings(async_sessionmaker(engine, expire_on_commit=False))
            await store.compare_and_set(
                agent["agent_id"],
                WorkflowSetting(workflow, AutonomyLevel.TRUSTED),
                expected.version,
                actor,
            )
        finally:
            await engine.dispose()
        return decision

    monkeypatch.setattr(coworker_policy, "resolve_admission", switch_to_trusted_after_preflight)
    _pass()
    [item] = _items()
    assert (item["policy_level"], item["policy_version"], item["policy_source"]) == (
        int(AutonomyLevel.TRUSTED),
        expected.version + 1,
        "override",
    )
    assert item["work_item_id"] is not None
    assert len(_occurrences()) == 1


@pytest.mark.parametrize("path", ["freshness", "refusal"])
def test_disappearing_comment_does_not_settle_an_open_issue(
    scheduled: Scheduled, monkeypatch: pytest.MonkeyPatch, path: str
) -> None:
    resume = _stop_admission(monkeypatch)
    run_id = next(_RUNS)
    scheduled.runs.answer(run_id, (admission(run_id),))
    _pass()
    [item] = _items()
    resume()
    marker = (
        factory_scheduled_intake.ALREADY_FIXED_MARKER
        if path == "freshness"
        else factory_scheduled_intake.BINDING_CHANGED_MARKER
    )
    comment_id = 9876543
    comment = scheduled.github.add_issue_comment(
        item["issue_number"], comment_id, f"<!-- {marker} --> old"
    )
    comment["user"] = {"id": 99, "login": "curie[bot]", "type": "Bot"}
    comment["performed_via_github_app"] = {"id": 51, "slug": "curie"}
    original = scheduled.hub.handle
    vanished = []

    def handle(request: httpx.Request) -> httpx.Response:
        if request.method == "PATCH" and request.url.path.endswith(
            f"/issues/comments/{comment_id}"
        ):
            vanished.append(True)
            return httpx.Response(404, json={"message": "Not Found"})
        return original(request)

    monkeypatch.setattr(scheduled.github, "handle", handle)
    if path == "freshness":
        scheduled.runs.green_at = datetime.now(UTC)
    else:
        _sql("DELETE FROM curie.agent_channels WHERE kind = 'github' AND address = :r", {"r": REPO})
    _pass()
    assert vanished
    [pending] = _items()
    assert pending["terminal_reason"] is None
    assert scheduled.github.issues[item["issue_number"]].state == "open"
    scheduled.github.comments.pop(comment_id)
    _pass()
    [ended] = _items()
    assert ended["terminal_reason"] == (
        "already_fixed" if path == "freshness" else "binding_changed"
    )
    if path == "freshness":
        assert scheduled.github.issues[item["issue_number"]].state == "closed"


def test_ambiguous_binding_starts_nothing_and_is_retried(scheduled: Scheduled) -> None:
    # Breaks if intake picks one of two bindings, or settles the run.
    other = scheduled.client.post(
        "/agents",
        headers={"X-API-Key": get_settings().api_key},
        json={
            "name": f"acme-other-{uuid.uuid4().hex[:8]}",
            "repo_full_name": REPO,
            # A second surface on one repository serves its own label (#4361).
            "channel": {"kind": "github", "address": REPO, "trigger_label": "factory-b"},
        },
    )
    assert other.status_code == 201, other.text
    other_id = other.json()["id"]
    run_id = next(_RUNS)
    scheduled.runs.answer(run_id, (admission(run_id),))
    _pass()
    assert scheduled.runs.calls == [] and _items() == [] and scheduled.hub.posts == 0
    _sql("DELETE FROM curie.agent_channels WHERE agent_id = :agent", {"agent": other_id})
    _pass()
    assert len(_items()) == 1 and scheduled.hub.posts == 1


# R16 -------------------------------------------------------------------------------------


def test_replaced_binding_ends_the_item_before_dispatch(
    scheduled: Scheduled, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Breaks if dispatch runs under a binding other than the one that resolved
    # the item's policy.
    async def stop(*args: Any) -> None:
        raise RuntimeError("process stopped before dispatch")

    original = factory_scheduled_intake._admit_work_item
    monkeypatch.setattr(factory_scheduled_intake, "_admit_work_item", stop)
    run_id = next(_RUNS)
    scheduled.runs.answer(run_id, (admission(run_id),))
    _pass()
    [item] = _items()
    assert item["issue_number"] is not None and item["work_item_id"] is None
    monkeypatch.setattr(factory_scheduled_intake, "_admit_work_item", original)
    _sql("DELETE FROM curie.agent_channels WHERE kind = 'github' AND address = :r", {"r": REPO})
    other = scheduled.client.post(
        "/agents",
        headers={"X-API-Key": get_settings().api_key},
        json={
            "name": f"acme-next-{uuid.uuid4().hex[:8]}",
            "repo_full_name": REPO,
            "channel": {"kind": "github", "address": REPO},
        },
    )
    assert other.status_code == 201, other.text
    _pass()
    [item] = _items()
    assert item["terminal_reason"] == "binding_changed" and item["work_item_id"] is None
    assert _work_items() == []
    issue_comments = [
        c
        for c in scheduled.github.comments.values()
        if c["issue_url"].endswith(f"/{item['issue_number']}")
    ]
    assert any("no longer serves" in c["body"] for c in issue_comments)


def test_personal_model_auth_refuses_before_any_item(
    scheduled: Scheduled, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    # Breaks if personal mode creates an item or issue, or retries the run.
    _configure(monkeypatch, tmp_path, FACTORY_MODEL_AUTH_MODE="personal")
    run_id = next(_RUNS)
    scheduled.runs.answer(run_id, (admission(run_id),))
    _pass()
    _pass()
    [observation] = _observations()
    assert (observation["outcome"], observation["reason"]) == (
        "refused",
        "personal_owner_required",
    )
    assert scheduled.runs.calls == [run_id]
    assert _items() == [] and scheduled.hub.posts == 0


# 11, R14, R17 ----------------------------------------------------------------------------


def test_label_removal_never_cancels_and_closing_does(scheduled: Scheduled) -> None:
    # Breaks if `kickoff_work_items` stops exempting scheduled WorkItems: the
    # human unlabeled event planted here would then cancel the run.
    item, work_item = _admitted_once(scheduled)
    planted = scheduled.github.issues[item["issue_number"]]
    planted.label = LABEL
    planted.unlabeled_event_id = 830000 + item["issue_number"]
    _pass()
    assert _work_items()[0]["cancelled_at"] is None
    scheduled.github.close_issue(item["issue_number"])
    _pass()
    assert _work_items()[0]["cancelled_at"] is not None


@pytest.mark.parametrize("state", ["open", "closed"])
def test_ci_recovery_reads_a_scheduled_issue_state(scheduled: Scheduled, state: str) -> None:
    # Breaks if `_read` keeps the label based CANCEL check for a scheduled
    # item: an open unlabeled issue would then read as cancelled.
    from curie_api import factory_ci_recovery

    item, _ = _admitted_once(scheduled)
    if state == "closed":
        scheduled.github.issues[item["issue_number"]].state = "closed"

    async def read() -> tuple[str, str | None]:
        engine = create_async_engine(get_settings().database_url)
        maker = async_sessionmaker(engine, expire_on_commit=False)
        try:
            async with maker() as session:
                work_item = await session.scalar(
                    select(WorkItem).where(WorkItem.id == item["work_item_id"])
                )
            lineage = SimpleNamespace(
                code_host_kind=None,
                code_host_host=None,
                repo_full_name=None,
                repository_project_id=None,
                code_host_installation_id=None,
                pr_number=4242,
            )
            claim = factory_ci_recovery._Claim(
                uuid.uuid4(),
                item["work_item_id"],
                uuid.uuid4(),
                1,
                HEAD,
                1,
                1,
                1,
                SimpleNamespace(work_item=work_item, lineage=lineage),  # type: ignore[arg-type]
            )
            async with httpx.AsyncClient() as http:
                return await factory_ci_recovery._read(
                    maker,
                    None,  # type: ignore[arg-type]
                    get_settings(),
                    http,
                    claim,
                )
        finally:
            await engine.dispose()

    status, reason = asyncio.run(read())
    if state == "closed":
        assert (status, reason) == ("invalidated", "tracker_cancelled")
    else:
        assert status == "observing" and reason != "tracker_cancelled"


def test_base_label_never_moves_a_scheduled_repair(scheduled: Scheduled) -> None:
    # R5, R17. Breaks if `observe_base_labels` or `base_selection_unchanged`
    # applies label selection to a scheduled item: base:next is allowed here.
    item, _ = _admitted_once(scheduled)
    scheduled.github.issues[item["issue_number"]].base_labels = ("base:next",)

    async def observe() -> bool:
        engine = create_async_engine(get_settings().database_url)
        maker = async_sessionmaker(engine, expire_on_commit=False)
        try:
            async with maker() as session, httpx.AsyncClient() as http:
                work_item = await session.get(WorkItem, item["work_item_id"])
                assert work_item is not None
                await observe_base_labels(
                    session,
                    item=work_item,
                    labels={"base:next"},
                    default_branch="main",
                    event_identity="scheduled-base-control",
                    settings=get_settings(),
                    client=http,
                )
                await session.commit()
            async with maker() as session:
                work_item = await session.get(WorkItem, item["work_item_id"])
                assert work_item is not None
                return await base_selection_unchanged(
                    session,
                    work_item,
                    labels={"base:next"},
                    default_branch="main",
                    settings=get_settings(),
                )
        finally:
            await engine.dispose()

    assert asyncio.run(observe()) is True, "the maintenance observer sees no retarget"
    _pass()
    [work_item] = _work_items()
    assert work_item["base_branch"] == "main"
    assert work_item["base_requested_branch"] is None
    assert work_item["requests"] == 1


def test_target_green_after_admission_cancels_and_closes(scheduled: Scheduled) -> None:
    # R14. Breaks if the per-pass freshness check is dropped.
    item, _ = _admitted_once(scheduled)
    assert scheduled.runs.fixed_calls >= 1
    scheduled.runs.green_at = datetime.now(UTC)
    _pass()
    [ended] = _items()
    assert ended["terminal_reason"] == "already_fixed"
    assert _work_items()[0]["cancelled_at"] is not None
    assert scheduled.github.issues[item["issue_number"]].state == "closed"
    assert _sql("SELECT count(*) AS n FROM curie.thread_publication_lineages")[0]["n"] == 0
    calls = scheduled.runs.fixed_calls
    _pass()
    assert scheduled.runs.fixed_calls == calls, "an ended item is not checked again"


# 12 --------------------------------------------------------------------------------------


def test_labeled_admission_in_the_same_repository_still_works(scheduled: Scheduled) -> None:
    # Breaks if the scheduled step disturbs the label pass of its repository.
    number = scheduled.github.plant_issue()
    run_id = next(_RUNS)
    scheduled.runs.answer(run_id, (admission(run_id),))
    _pass()
    labeled = _sql(
        "SELECT trigger_label FROM curie.work_items WHERE tracker_issue_id = :n",
        {"n": str(number)},
    )
    assert labeled == [{"trigger_label": LABEL}]
    assert len(_work_items()) == 2


# Review r1 fixes ------------------------------------------------------------------------


def _stop_admission(monkeypatch: pytest.MonkeyPatch) -> Callable[[], None]:
    """Stop every pass before WorkItem admission; answers the undo."""

    async def stop(*args: Any) -> None:
        raise RuntimeError("process stopped before dispatch")

    original = factory_scheduled_intake._admit_work_item
    monkeypatch.setattr(factory_scheduled_intake, "_admit_work_item", stop)
    return lambda: monkeypatch.setattr(factory_scheduled_intake, "_admit_work_item", original)


def test_repair_starts_on_the_failing_commit(scheduled: Scheduled) -> None:
    # F1. Breaks if `_admit_work_item` pins the base to the target ref's
    # current head (`branch_head`) instead of the failing child's head SHA:
    # the worker checks the base commit out, so the repair would never see
    # the failing commit.
    assert scheduled.github.branches["main"] != HEAD
    item, work_item = _admitted_once(scheduled)
    assert (work_item["base_branch"], work_item["base_commit"]) == ("main", HEAD)
    assert item["head_sha"] == HEAD


def test_freshness_cutoff_is_the_failure_not_the_item_row(scheduled: Scheduled) -> None:
    # F3. Breaks if `already_fixed` gets the item row's creation time as its
    # cutoff: the green run below started after the failing nightly and
    # before the item row was written, so that cutoff misses it.
    run_id = next(_RUNS)
    failed = datetime.now(UTC) - timedelta(hours=2)
    scheduled.runs.created[run_id] = failed
    scheduled.runs.answer(run_id, (admission(run_id),))
    _pass()
    [item] = _items()
    assert item["failed_at"] == failed and item["work_item_id"] is not None
    assert scheduled.runs.cutoffs and set(scheduled.runs.cutoffs) == {failed}
    scheduled.runs.green_at = item["created_at"] - timedelta(minutes=30)
    _pass()
    [ended] = _items()
    assert ended["terminal_reason"] == "already_fixed"
    assert _work_items()[0]["cancelled_at"] is not None
    assert scheduled.github.issues[item["issue_number"]].state == "closed"


def test_later_receipt_moves_the_freshness_cutoff(scheduled: Scheduled) -> None:
    # F3. Breaks if a later failing nightly of the same key leaves the cutoff
    # at the first failure: a green run between the two failures would then
    # end a repair the later nightly shows is still needed.
    run_id = next(_RUNS)
    scheduled.runs.created[run_id] = datetime.now(UTC) - timedelta(hours=3)
    item, _ = _admitted_once_with(scheduled, run_id)
    later = next(_RUNS)
    again = datetime.now(UTC) - timedelta(hours=1)
    scheduled.runs.created[later] = again
    scheduled.runs.green_at = datetime.now(UTC) - timedelta(hours=2)
    scheduled.runs.answer(later, (admission(later, head=LATER_HEAD),))
    _pass()
    [same] = _items()
    assert same["id"] == item["id"] and same["failed_at"] == again
    assert same["terminal_reason"] is None
    assert _work_items()[0]["cancelled_at"] is None


def _admitted_once_with(env: Scheduled, run_id: int) -> tuple[dict[str, Any], dict[str, Any]]:
    env.runs.answer(run_id, (admission(run_id),))
    _pass()
    [item] = _items()
    [work_item] = _work_items()
    return item, work_item


def test_target_green_before_allocation_starts_nothing(scheduled: Scheduled) -> None:
    # F3. Breaks if freshness is not checked before the issue POST: the item
    # would open an issue and start a repair the target ref no longer needs.
    run_id = next(_RUNS)
    scheduled.runs.created[run_id] = datetime.now(UTC) - timedelta(hours=2)
    scheduled.runs.green_at = datetime.now(UTC) - timedelta(hours=1)
    scheduled.runs.answer(run_id, (admission(run_id),))
    _pass()
    [item] = _items()
    assert (item["terminal_reason"], item["issue_number"]) == ("already_fixed", None)
    assert scheduled.hub.posts == 0 and _work_items() == []


def test_resumed_item_rechecks_freshness_before_dispatch(
    scheduled: Scheduled, monkeypatch: pytest.MonkeyPatch
) -> None:
    # F3. Breaks if an interrupted item (issue linked, no WorkItem) resumes
    # into WorkItem admission without the freshness check.
    resume = _stop_admission(monkeypatch)
    run_id = next(_RUNS)
    scheduled.runs.answer(run_id, (admission(run_id),))
    _pass()
    [item] = _items()
    assert item["issue_number"] is not None and item["work_item_id"] is None
    resume()
    scheduled.runs.green_at = datetime.now(UTC)
    _pass()
    [ended] = _items()
    assert ended["terminal_reason"] == "already_fixed" and ended["work_item_id"] is None
    assert _work_items() == []
    assert scheduled.github.issues[item["issue_number"]].state == "closed"


def test_freshness_cancel_conflict_changes_nothing(
    scheduled: Scheduled, monkeypatch: pytest.MonkeyPatch
) -> None:
    # F4. Breaks if the issue is closed or already_fixed recorded while the
    # WorkItem cancel answers a conflict (the old order closed first).
    from curie_api import factory_admission

    item, _ = _admitted_once(scheduled)
    original = factory_admission.cancel_work_item

    async def conflict(*args: Any, **kwargs: Any) -> Any:
        return factory_admission.ignored("stale_version")

    monkeypatch.setattr(factory_admission, "cancel_work_item", conflict)
    scheduled.runs.green_at = datetime.now(UTC)
    _pass()
    [same] = _items()
    assert (same["terminal_reason"], same["fixed_at"]) == (None, None)
    assert scheduled.github.issues[item["issue_number"]].state == "open"
    assert _work_items()[0]["cancelled_at"] is None
    monkeypatch.setattr(factory_admission, "cancel_work_item", original)
    _pass()
    [ended] = _items()
    assert ended["terminal_reason"] == "already_fixed"
    assert _work_items()[0]["cancelled_at"] is not None
    assert scheduled.github.issues[item["issue_number"]].state == "closed"


def test_close_failing_after_the_cancel_is_finished_next_pass(scheduled: Scheduled) -> None:
    # F4. Breaks if the issue is closed before the WorkItem is cancelled (the
    # WorkItem would still be open after the first pass), or if a stop whose
    # close failed after its cancel is never finished (the cancelled WorkItem
    # settles the item, so the freshness check never sees it again).
    item, _ = _admitted_once(scheduled)
    scheduled.runs.green_at = datetime.now(UTC)
    scheduled.hub.patch_failures = 1
    _pass()
    [stopped] = _items()
    assert _work_items()[0]["cancelled_at"] is not None
    assert stopped["fixed_at"] is not None and stopped["terminal_reason"] is None
    assert scheduled.github.issues[item["issue_number"]].state == "open"
    _pass()
    [ended] = _items()
    assert ended["terminal_reason"] == "already_fixed"
    assert scheduled.github.issues[item["issue_number"]].state == "closed"
    calls = scheduled.runs.fixed_calls
    _pass()
    assert scheduled.runs.fixed_calls == calls


def test_closed_marker_issue_ends_the_item_without_a_repair(scheduled: Scheduled) -> None:
    # F5. Breaks if adoption links a closed marker issue and admits a
    # WorkItem on it.
    scheduled.hub.post_modes = ["lands"]
    run_id = next(_RUNS)
    scheduled.runs.answer(run_id, (admission(run_id),))
    _pass()
    [landed] = scheduled.hub.created
    scheduled.github.issues[landed].state = "closed"
    _backdate_post()
    _pass()
    [item] = _items()
    assert (item["terminal_reason"], item["issue_number"]) == ("tracker_cancelled", landed)
    assert item["settled_at"] is not None
    assert _work_items() == [] and scheduled.hub.posts == 1


def test_binding_replaced_inside_the_pass_ends_the_item(
    scheduled: Scheduled, monkeypatch: pytest.MonkeyPatch
) -> None:
    # F6. Breaks if the admission transaction does not read the binding again
    # and compare its id with the item's: the binding is replaced after the
    # pass's own check and before dispatch.
    original = factory_scheduled_intake._creator
    replaced: list[bool] = []

    async def replace_then_answer(run: Any) -> str:
        if not replaced:
            engine = create_async_engine(get_settings().database_url)
            try:
                async with engine.begin() as connection:
                    await connection.execute(
                        text(
                            "UPDATE curie.agent_channels SET id = gen_random_uuid() "
                            "WHERE kind = 'github' AND address = :r"
                        ),
                        {"r": REPO},
                    )
            finally:
                await engine.dispose()
            replaced.append(True)
        return await original(run)

    monkeypatch.setattr(factory_scheduled_intake, "_creator", replace_then_answer)
    run_id = next(_RUNS)
    scheduled.runs.answer(run_id, (admission(run_id),))
    _pass()
    [item] = _items()
    assert replaced
    assert (item["terminal_reason"], item["work_item_id"]) == ("binding_changed", None)
    assert _work_items() == []


def test_unbound_repository_still_settles_scheduled_rows(
    scheduled: Scheduled, monkeypatch: pytest.MonkeyPatch
) -> None:
    # F7. Breaks if a repository with no binding and no WorkItem leaves the
    # poll set while it owes scheduled rows (`scheduled_repositories`), or if
    # no binding stops items ending binding_changed or runs expiring.
    resume = _stop_admission(monkeypatch)
    admitted_run, pending_run = next(_RUNS), next(_RUNS)
    scheduled.runs.answer(admitted_run, (admission(admitted_run),))
    scheduled.runs.answer(pending_run, ScheduledRunPending("in progress"))
    _pass()
    [item] = _items()
    assert item["issue_number"] is not None and item["work_item_id"] is None
    resume()
    _sql("DELETE FROM curie.agent_channels WHERE kind = 'github' AND address = :r", {"r": REPO})
    _pass()
    [item] = _items()
    assert item["terminal_reason"] == "binding_changed"
    outcomes = {o["wrapper_run_id"]: o["outcome"] for o in _observations()}
    assert outcomes[pending_run] is None
    _sql(
        "UPDATE curie.factory_scheduled_observations "
        "SET first_seen_at = first_seen_at - interval '49 hours' WHERE outcome IS NULL"
    )
    _pass()
    outcomes = {o["wrapper_run_id"]: o["outcome"] for o in _observations()}
    assert outcomes[pending_run] == "unresolved"
    assert _work_items() == []


@pytest.mark.parametrize(
    ("status", "ends"), [("422", True), ("410", True), ("429", False), ("403", False)]
)
def test_definitive_issue_refusal_ends_the_item(
    scheduled: Scheduled, status: str, ends: bool
) -> None:
    # F7. Breaks if a definitive refusal (422, 410) is retried on every pass
    # forever, or if one that may clear (rate limit, permission) ends the item.
    scheduled.hub.post_modes = [status]
    run_id = next(_RUNS)
    scheduled.runs.answer(run_id, (admission(run_id),))
    _pass()
    [item] = _items()
    assert scheduled.hub.posts == 1 and item["issue_number"] is None
    _pass()
    [item] = _items()
    if ends:
        assert (item["terminal_reason"], item["issue_post_started_at"]) == ("issue_refused", None)
        assert item["settled_at"] is not None
        assert scheduled.hub.posts == 1 and _work_items() == []
    else:
        assert item["terminal_reason"] is None and item["issue_number"] is not None
        assert scheduled.hub.posts == 2 and len(_work_items()) == 1


def test_failing_scheduled_step_runs_after_the_label_pass(
    scheduled: Scheduled, monkeypatch: pytest.MonkeyPatch
) -> None:
    # F8. Breaks if the scheduled step runs inside `_poll_repository`, before
    # the label pass (it would see no labeled WorkItem), or if its failure is
    # not contained (the pass would raise and admit nothing).
    number = scheduled.github.plant_issue()
    seen: list[int] = []

    async def fail(*args: Any, **kwargs: Any) -> None:
        engine = create_async_engine(get_settings().database_url)
        try:
            async with engine.connect() as connection:
                count = await connection.scalar(
                    text("SELECT count(*) FROM curie.work_items WHERE tracker_issue_id = :n"),
                    {"n": str(number)},
                )
        finally:
            await engine.dispose()
        seen.append(int(count or 0))
        raise RuntimeError("scheduled step failed")

    monkeypatch.setattr(factory_scheduled_intake, "poll_scheduled", fail)
    _pass()
    assert seen == [1]
    labeled = _sql(
        "SELECT trigger_label FROM curie.work_items WHERE tracker_issue_id = :n",
        {"n": str(number)},
    )
    assert labeled == [{"trigger_label": LABEL}]


def test_hung_scheduled_step_ends_with_the_pass_budget(
    scheduled: Scheduled, monkeypatch: pytest.MonkeyPatch
) -> None:
    # F8. Breaks if a scheduled step that never returns holds the pass: it
    # would block the label pass (old order) or run past the cadence budget.
    number = scheduled.github.plant_issue()
    started: list[bool] = []

    async def hang(*args: Any, **kwargs: Any) -> None:
        started.append(True)
        await asyncio.Event().wait()

    monkeypatch.setattr(factory_scheduled_intake, "poll_scheduled", hang)

    async def go() -> None:
        engine = create_async_engine(get_settings().database_url)
        try:
            clock = IntakeClock.production()
            cadence = Cadence(clock, 5.0, due=clock.time() + 5.0)
            async with httpx.AsyncClient() as http:
                await asyncio.wait_for(
                    poll_once(
                        async_sessionmaker(engine, expire_on_commit=False),
                        get_settings(),
                        http,
                        cadence=cadence,
                    ),
                    60,
                )
        finally:
            await engine.dispose()

    asyncio.run(go())
    labeled = _sql(
        "SELECT trigger_label FROM curie.work_items WHERE tracker_issue_id = :n",
        {"n": str(number)},
    )
    assert labeled == [{"trigger_label": LABEL}]
    assert started == [True]


# Settings --------------------------------------------------------------------------------


def test_malformed_sources_refuse_boot() -> None:
    # Breaks if a malformed or duplicated source is accepted.
    good = json.loads(_sources_env())[0]
    assert parse_scheduled_sources(json.dumps([good]))[0].repository_id == REPO_ID
    assert parse_scheduled_sources("") == ()
    for bad in (
        "{}",
        "not json",
        json.dumps([{**good, "repository_id": 0}]),
        json.dumps([{**good, "cron": " "}]),
        json.dumps([{**good, "extra": 1}]),
        json.dumps([good, good]),
    ):
        with pytest.raises(ValueError):
            parse_scheduled_sources(bad)


# Seam: the real resolver inside the real intake step --------------------------------------
#
# The tests above give intake a fake resolver, and test_scheduled_nightly_resolver.py
# runs the resolver alone. These run the production `scheduled_runs` wiring
# (`GitHubScheduledRuns`, which also reads the wrapper's creation time) inside `poll_once`, with
# every Actions, check-run and compare read and every signed log fetch answered by a
# replay of a recording in fixtures/scheduled_nightly/. Issues, branches and the
# repository read stay on the `ScheduledHub` and `PollGitHub` fakes.

SEAM_FIXTURES = Path(__file__).resolve().parent / "fixtures" / "scheduled_nightly"
# Captured at import, before the `scheduled` fixture swaps in `FakeRuns`.
_REAL_SCHEDULED_RUNS = factory_scheduled_intake.scheduled_runs
SEAM_WRAPPER = 70000000102
SEAM_CHILD = 70000000103
SEAM_HEAD = "c0ffee0000000000000000000000000000000001"
SEAM_WRAPPER_RUN = f"/actions/runs/{SEAM_WRAPPER}"
SEAM_ANNOTATIONS = "/check-runs/70000000203/annotations?per_page=100&page=1"
SEAM_FIXED_RUNS = "/actions/workflows/700000012/runs?branch=main&status=completed&per_page=20"
SEAM_LISTING = (
    "/actions/workflows/700000011/runs?event=schedule&status=completed&per_page=50&page=1"
)
# The fixture seeds two regressions by design: the seeded one and the shared meter.
SEEDED = "tests/conversion.test.js > one hundred centimeters is one meter"
SHARED = "tests/conversion.test.js > the shared meter symbol is m"
_SEAM_API = "https://api.github.com"


def _seam_recording(name: str) -> dict[str, Any]:
    """A recording re-homed onto the poll fake's repository.

    Harness edit, made here and nowhere else: the poll fake serves REPO with id
    REPO_ID, so every recorded ``repository: {"id": <recorded id>}`` becomes
    REPO_ID. Exchange URLs are repository relative and need no edit.
    """

    record = json.loads((SEAM_FIXTURES / f"{name}.json").read_text(encoding="utf-8"))
    recorded = int(record["repository"]["project_id"])
    rehomed = 0

    def walk(node: Any) -> None:
        nonlocal rehomed
        if isinstance(node, dict):
            if node.get("repository") == {"id": recorded}:
                node["repository"] = {"id": REPO_ID}
                rehomed += 1
            for value in node.values():
                walk(value)
        elif isinstance(node, list):
            for value in node:
                walk(value)

    walk(record["exchanges"])
    # The wrapper run, the child run and the two runs of the newer-runs listing.
    assert rehomed == 4
    return record


def _seam_exchange(record: dict[str, Any], url: str) -> dict[str, Any]:
    (found,) = [e for e in record["exchanges"] if e["url"] == url]
    return found


def _schedule_listing(record: dict[str, Any]) -> dict[str, Any]:
    """The wrapper's completed schedule runs, constructed (the recordings hold
    none for this wrapper): one page holding the recording's own wrapper run body."""

    run = json.loads(json.dumps(_seam_exchange(record, SEAM_WRAPPER_RUN)["json"]))
    return {
        "method": "GET",
        "url": SEAM_LISTING,
        "status": 200,
        "json": {"total_count": 1, "workflow_runs": [run]},
    }


@dataclass
class SeamReplay:
    """Answers the resolver's reads from a recording, exactly, and nothing else.

    Intake swallows every exception of its step (`poll_scheduled`), so an
    unrecorded request or a credential on the signed log URL is recorded in
    ``problems`` (and raised, so the read gets no answer); each test asserts
    ``problems`` is empty after every pass.
    """

    exchanges: list[dict[str, Any]]
    requested: list[str] = field(default_factory=list)
    problems: list[str] = field(default_factory=list)

    def owns(self, request: httpx.Request) -> bool:
        path = request.url.path
        root = f"/repos/{REPO}"
        return request.url.host.endswith(".blob.core.windows.net") or any(
            path.startswith(f"{root}/{part}/") for part in ("actions", "check-runs", "compare")
        )

    def answer(self, request: httpx.Request) -> httpx.Response:
        url = str(request.url)
        self.requested.append(url)
        for exchange in self.exchanges:
            full = exchange["url"]
            if not full.startswith("https://"):
                full = f"{_SEAM_API}/repos/{REPO}{full}"
            if exchange["method"] != request.method or full != url:
                continue
            if url.startswith(_SEAM_API):
                if not request.headers.get("authorization", "").startswith("Bearer "):
                    self.problems.append(f"no installation token: {url}")
            elif "authorization" in request.headers or "cookie" in request.headers:
                self.problems.append(f"credential sent to the signed log URL: {url}")
            kwargs: dict[str, Any] = {"headers": exchange.get("headers", {})}
            if "json" in exchange:
                kwargs["json"] = exchange["json"]
            elif "text" in exchange:
                kwargs["content"] = exchange["text"].encode("utf-8")
            return httpx.Response(exchange["status"], **kwargs)
        self.problems.append(f"unrecorded request: {request.method} {url}")
        raise AssertionError(self.problems[-1])

    def paths(self) -> list[str]:
        return [url.split(f"/repos/{REPO}", 1)[-1] for url in self.requested]


def _seam(
    env: Scheduled,
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    record: dict[str, Any],
) -> SeamReplay:
    """Configure the recording's source and route its reads to a replay."""

    source = record["source"]
    replay = SeamReplay(record["exchanges"])
    hub = env.hub.handle

    def route(request: httpx.Request) -> httpx.Response:
        return replay.answer(request) if replay.owns(request) else hub(request)

    monkeypatch.setattr(env.github, "handle", route)
    monkeypatch.setattr(factory_scheduled_intake, "scheduled_runs", _REAL_SCHEDULED_RUNS)
    _sql(
        "UPDATE curie.coworker_work_type_triggers SET workflow_id = :wf"
        " WHERE trigger_kind = 'ci_workflow'",
        {"wf": source["workflow"]["workflow_id"]},
    )
    _configure(
        monkeypatch,
        tmp_path,
        FACTORY_SCHEDULED_SOURCES=json.dumps(
            [
                {
                    "repository": REPO,
                    "repository_id": REPO_ID,
                    "wrapper_workflow_id": source["workflow"]["workflow_id"],
                    "cron": source["cron"],
                    "target_ref": source["target_ref"],
                    "child_workflow_id": source["child_workflow_id"],
                    "job": source["job"],
                    "test_step": source["test_step"],
                }
            ]
        ),
        # The recording's wrapper run was created on 2026-12-04; the default
        # 48 hour lookback would age it out of the listing's `since` later.
        FACTORY_SCHEDULED_LOOKBACK_S=str(20 * 365 * 86400),
    )
    return replay


def _seam_pass(replay: SeamReplay) -> list[str]:
    """One poll pass; answers the paths it read from the recording."""

    replay.requested.clear()
    _pass()
    assert replay.problems == []
    return replay.paths()


def _seam_key(record: dict[str, Any], assertion: str) -> str:
    from curie_api.forges.github.scheduled_runs import work_item_key

    source = record["source"]
    return work_item_key(
        _repository(),
        ScheduledSource(
            workflow=BoundWorkflow(_repository(), source["workflow"]["workflow_id"]),
            cron=source["cron"],
            target_ref=source["target_ref"],
            child_workflow_id=source["child_workflow_id"],
            job=source["job"],
            test_step=source["test_step"],
        ),
        assertion,
    )


# The resolver's reads of one wrapper run, in order, when it reaches the
# already-fixed check: every recorded exchange of fixture-manual-dispatch.json.
_SEAM_RESOLUTION = [
    SEAM_WRAPPER_RUN,
    f"{SEAM_WRAPPER_RUN}/attempts/1/jobs?per_page=30&page=1",
    "/actions/jobs/70000000202/logs",
    "https://productionresultssa1.blob.core.windows.net/actions-results/"
    "00000000-0000-4000-8000-000000000001/workflow-job-run-00000000-0000-4000-8000-000000000003"
    "/logs/job/job-logs.txt?sig=recorded",
    "/actions/jobs/70000000204/logs",
    "https://productionresultssa1.blob.core.windows.net/actions-results/"
    "00000000-0000-4000-8000-000000000001/workflow-job-run-00000000-0000-4000-8000-000000000002"
    "/logs/job/job-logs.txt?sig=recorded",
    f"/actions/runs/{SEAM_CHILD}",
    f"/actions/runs/{SEAM_CHILD}/attempts/1/jobs?per_page=30&page=1",
    SEAM_ANNOTATIONS,
    SEAM_FIXED_RUNS,
]


def test_seam_recorded_manual_dispatch_settles_not_scheduled(
    scheduled: Scheduled, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    record = _seam_recording("fixture-manual-dispatch")
    # Constructed listing: GitHub's own event=schedule filter would leave the
    # manual run out; it is kept in to prove intake's listing drops it anyway.
    record["exchanges"].append(_schedule_listing(record))
    replay = _seam(scheduled, monkeypatch, tmp_path, record)

    # Breaks if `completed_schedule_runs` stops checking each run's event: the
    # manual run would then get an observation row and be resolved.
    assert _seam_pass(replay) == [SEAM_LISTING]
    assert _observations() == []

    # So the listing never hands intake a manual run; an unsettled row is the
    # only way one reaches the resolver (planted here, as a row seen before).
    _sql(
        "INSERT INTO curie.factory_scheduled_observations (id, code_host_kind, code_host_host,"
        " repository_project_id, wrapper_workflow_id, wrapper_run_id, cron) VALUES"
        " (:id, 'github', 'github.com', :project, 700000011, :run, :cron)",
        {
            "id": uuid.uuid4(),
            "project": str(REPO_ID),
            "run": SEAM_WRAPPER,
            "cron": record["source"]["cron"],
        },
    )
    # Breaks if the resolver judges the recorded workflow_dispatch event as
    # anything but not_scheduled (predicate 2), or if intake settles an
    # exclusion as anything but its reason. The full read sequence proves the
    # real resolver ran: `observe` reads on past the event to the end.
    assert _seam_pass(replay) == [SEAM_LISTING, *_SEAM_RESOLUTION]
    [observation] = _observations()
    assert (observation["wrapper_run_id"], observation["outcome"], observation["reason"]) == (
        SEAM_WRAPPER,
        "not_scheduled",
        None,
    )
    # Breaks if an exclusion writes an item, posts an issue or admits work.
    assert _items() == [] and _signals() == [] and _work_items() == []
    assert scheduled.hub.posts == 0

    # Breaks if a settled observation is resolved again.
    assert _seam_pass(replay) == [SEAM_LISTING]
    assert [o["outcome"] for o in _observations()] == ["not_scheduled"]


def _seam_admissible(
    scheduled: Scheduled, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> tuple[dict[str, Any], SeamReplay]:
    record = _seam_recording("seam-fixture-admissible")
    record["exchanges"].append(_schedule_listing(record))
    return record, _seam(scheduled, monkeypatch, tmp_path, record)


def test_seam_admissible_recording_starts_one_repair_per_assertion(
    scheduled: Scheduled, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    record, replay = _seam_admissible(scheduled, monkeypatch, tmp_path)
    _seam_pass(replay)

    # Breaks if the resolver stops admitting one signal per distinct assertion
    # title (predicate 17), or intake writes admissions to one item instead of
    # one per work item key.
    [observation] = _observations()
    assert (observation["wrapper_run_id"], observation["outcome"]) == (SEAM_WRAPPER, "admitted")
    items = _items()
    assert [item["assertion"] for item in items] == [SHARED, SEEDED], "annotation order"
    job, cron = record["source"]["job"], record["source"]["cron"]
    for item in items:
        # Breaks if the item's origin is taken from anything but the child run
        # (head SHA, attempt) or the dispatch log (cron), or the key is not
        # the resolver's.
        assert item["work_item_key"] == _seam_key(record, item["assertion"])
        assert (
            item["wrapper_workflow_id"],
            item["wrapper_run_id"],
            item["wrapper_attempt"],
            item["cron"],
            item["target_ref"],
        ) == (700000011, SEAM_WRAPPER, 1, cron, "main")
        assert (item["child_workflow_id"], item["child_run_id"], item["child_attempt"]) == (
            700000012,
            SEAM_CHILD,
            1,
        )
        assert (item["job"], item["head_sha"], item["generation"]) == (job, SEAM_HEAD, 1)
        assert item["terminal_reason"] is None
        issue = scheduled.hub.created[item["issue_number"]]
        assert issue["title"] == f"Scheduled CI regression: {item['assertion']}"
        assert f"<!-- curie-scheduled-item:{item['id']} -->" in issue["body"]
        assert f"run {SEAM_CHILD} (attempt 1)" in issue["body"]
        assert f"Head SHA `{SEAM_HEAD}`" in issue["body"]
    # Breaks if a receipt does not link the wrapper run, cron, child run and
    # attempt, job and head SHA to its item.
    receipts = sorted(
        (
            r["item_id"],
            r["wrapper_run_id"],
            r["wrapper_workflow_id"],
            r["wrapper_attempt"],
            r["cron"],
            r["child_workflow_id"],
            r["child_run_id"],
            r["child_attempt"],
            r["job"],
            r["assertion"],
            r["head_sha"],
        )
        for r in _signals()
    )
    assert receipts == sorted(
        (
            item["id"],
            SEAM_WRAPPER,
            700000011,
            1,
            cron,
            700000012,
            SEAM_CHILD,
            1,
            job,
            item["assertion"],
            SEAM_HEAD,
        )
        for item in items
    )
    # Breaks if an item gets no issue or WorkItem, or more than one of each.
    assert scheduled.hub.posts == 2
    assert len({item["issue_number"] for item in items}) == 2
    work_items = {row["id"]: row for row in _work_items()}
    assert set(work_items) == {item["work_item_id"] for item in items}
    for item in items:
        work_item = work_items[item["work_item_id"]]
        assert work_item["requests"] == 1
        assert work_item["tracker_issue_id"] == str(item["issue_number"])
        assert work_item["trigger_label"] is None and work_item["cancelled_at"] is None

    # Breaks if a settled run is resolved again or a later pass adds a
    # receipt, issue or WorkItem. The pass still rechecks each open repair
    # against the target ref (one newer-runs listing per item).
    assert _seam_pass(replay) == [SEAM_LISTING, SEAM_FIXED_RUNS, SEAM_FIXED_RUNS]
    assert [item["id"] for item in _items()] == [item["id"] for item in items]
    assert len(_signals()) == 2 and scheduled.hub.posts == 2 and len(_work_items()) == 2
    assert all(item["terminal_reason"] is None for item in _items())


def test_seam_without_the_seeded_annotation_admits_only_the_shared_assertion(
    scheduled: Scheduled, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    record, replay = _seam_admissible(scheduled, monkeypatch, tmp_path)
    annotations = _seam_exchange(record, SEAM_ANNOTATIONS)["json"]
    # Edit: drop the seeded assertion's annotation; the untitled runner
    # annotation and the shared-meter assertion stay.
    kept = [a for a in annotations if a["title"] != SEEDED]
    assert len(kept) == len(annotations) - 1
    annotations[:] = kept
    _seam_pass(replay)

    # Per the resolver's rules the run still admits as a whole: the untitled
    # runner annotation is dropped and every titled failure left is an
    # assertion (predicate 15), so predicate 17 admits the one title. Breaks
    # if the untitled annotation counted as a non-assertion (no_assertion) or
    # an item were written for an assertion the check run no longer reports.
    [observation] = _observations()
    assert observation["outcome"] == "admitted"
    [item] = _items()
    assert item["assertion"] == SHARED
    assert [r["assertion"] for r in _signals()] == [SHARED]
    assert scheduled.hub.posts == 1 and len(_work_items()) == 1


def test_seam_recorded_newer_runs_do_not_mark_the_admissible_run_fixed(
    scheduled: Scheduled, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    record, replay = _seam_admissible(scheduled, monkeypatch, tmp_path)
    listed = _seam_exchange(record, SEAM_FIXED_RUNS)["json"]["workflow_runs"]
    assert [run["id"] for run in listed] == [SEAM_CHILD, 70000000101]

    # The recorded newer-runs listing holds only the child itself and an
    # older run, so no newer green head exists and the run admits: the
    # already_fixed read reaches a terminal answer (False) instead of leaving
    # the run unresolved. Breaks if the resolver skips the already-fixed read
    # (the sequence below would lack SEAM_FIXED_RUNS), if it treats the child
    # or the older run as newer (it would read their jobs or a compare, which
    # are unrecorded), or if intake reads the wrapper's creation time from
    # anywhere but the recorded wrapper run.
    paths = _seam_pass(replay)
    assert paths == [
        SEAM_LISTING,
        *_SEAM_RESOLUTION,
        SEAM_WRAPPER_RUN,  # `wrapper_created_at` for the generation rule
        SEAM_FIXED_RUNS,  # freshness before each item's issue and WorkItem
        SEAM_FIXED_RUNS,
        SEAM_FIXED_RUNS,  # the post-admission freshness check, one per item
        SEAM_FIXED_RUNS,
    ]
    assert not any("/compare/" in path for path in paths)
    assert _observations()[0]["outcome"] == "admitted"
    assert len(_items()) == 2
    assert all(item["terminal_reason"] is None for item in _items())


# Review r2 fixes ------------------------------------------------------------------------


def test_crash_between_the_cancel_and_fixed_at_leaves_neither(
    scheduled: Scheduled, monkeypatch: pytest.MonkeyPatch
) -> None:
    # F4 (r2). Breaks if `_settle_fixed` lets `cancel_work_item` commit on its
    # own (no savepoint of the transaction that records fixed_at): the stop
    # below would leave the WorkItem cancelled with fixed_at unset, the item
    # settled by that cancel, and its issue open for good.
    from curie_api import factory_admission

    item, _ = _admitted_once(scheduled)
    original = factory_admission.cancel_work_item

    async def cancel_then_stop(*args: Any, **kwargs: Any) -> Any:
        await original(*args, **kwargs)
        raise RuntimeError("process stopped after the cancel")

    monkeypatch.setattr(factory_admission, "cancel_work_item", cancel_then_stop)
    scheduled.runs.green_at = datetime.now(UTC)
    _pass()
    [same] = _items()
    assert (same["fixed_at"], same["terminal_reason"], same["settled_at"]) == (None, None, None)
    assert _work_items()[0]["cancelled_at"] is None
    assert scheduled.github.issues[item["issue_number"]].state == "open"
    monkeypatch.setattr(factory_admission, "cancel_work_item", original)
    _pass()
    [ended] = _items()
    assert ended["terminal_reason"] == "already_fixed" and ended["fixed_at"] is not None
    assert _work_items()[0]["cancelled_at"] is not None
    assert scheduled.github.issues[item["issue_number"]].state == "closed"


def test_linked_issue_closed_during_downtime_ends_the_item(
    scheduled: Scheduled, monkeypatch: pytest.MonkeyPatch
) -> None:
    # F5 (r2). Breaks if `_admit_work_item` does not read the linked issue's
    # state before creating the execution request: the closure below has no
    # event the cancellation pass would see, so a repair would start on a
    # closed issue and never be cancelled.
    resume = _stop_admission(monkeypatch)
    run_id = next(_RUNS)
    scheduled.runs.answer(run_id, (admission(run_id),))
    _pass()
    [item] = _items()
    assert item["issue_number"] is not None and item["work_item_id"] is None
    resume()
    scheduled.github.issues[item["issue_number"]].state = "closed"
    _pass()
    [ended] = _items()
    assert (ended["terminal_reason"], ended["work_item_id"]) == ("tracker_cancelled", None)
    assert ended["settled_at"] is not None
    assert _work_items() == [] and scheduled.hub.posts == 1


@pytest.mark.parametrize("unknown", ["timeout", "crash"])
def test_ambiguous_post_then_green_closes_the_landed_issue(
    scheduled: Scheduled, monkeypatch: pytest.MonkeyPatch, unknown: str
) -> None:
    # R10 (r2). Breaks if an item ends with no linked issue after a POST
    # whose result is unknown without listing its marker issues: the issue
    # the POST created would stay open with nothing tracking it. The crash
    # case (the POST answered, the process stopped before recording it)
    # breaks if ending the item clears ``issue_post_started_at`` without
    # first counting it as ambiguous (`_close_unlinked_markers`): no sweep
    # would ever list that issue.
    if unknown == "timeout":
        scheduled.hub.post_modes = ["lands"]
    else:
        original = factory_scheduled_intake._record_posted

        async def crash(*args: Any) -> None:
            raise RuntimeError("process stopped after the POST")

        monkeypatch.setattr(factory_scheduled_intake, "_record_posted", crash)
    run_id = next(_RUNS)
    scheduled.runs.answer(run_id, (admission(run_id),))
    _pass()
    [landed] = scheduled.hub.created
    assert scheduled.github.issues[landed].state == "open"
    if unknown == "crash":
        monkeypatch.setattr(factory_scheduled_intake, "_record_posted", original)
        [pending] = _items()
        assert pending["issue_post_started_at"] is not None
        assert pending["issue_post_ambiguous_at"] is None
    scheduled.runs.green_at = datetime.now(UTC)
    _pass()
    [item] = _items()
    assert (item["terminal_reason"], item["issue_number"]) == ("already_fixed", None)
    assert item["issue_post_ambiguous_at"] is not None
    assert scheduled.github.issues[landed].state == "closed"
    assert scheduled.hub.posts == 1 and _work_items() == []


def test_issue_landing_after_the_item_ended_is_swept_for_a_day(scheduled: Scheduled) -> None:
    # R10 (r2). Breaks if ended items leave the duplicate sweep
    # (`_sweep_ended`): the lost POST's issue lands after the item ended and
    # would stay open. The sweep stops a day after the ambiguous POST.
    scheduled.hub.post_modes = ["lost"]
    run_id = next(_RUNS)
    scheduled.runs.answer(run_id, (admission(run_id),))
    _pass()
    scheduled.runs.green_at = datetime.now(UTC)
    _pass()
    [item] = _items()
    assert (item["terminal_reason"], item["issue_number"]) == ("already_fixed", None)
    late = scheduled.hub.land("late", f"x\n<!-- curie-scheduled-item:{item['id']} -->")
    _pass()
    assert scheduled.github.issues[late].state == "closed"
    _backdate_post(minutes=25 * 60)
    later = scheduled.hub.land("later", f"x\n<!-- curie-scheduled-item:{item['id']} -->")
    _pass()
    assert scheduled.github.issues[later].state == "open", "the sweep window is a day"


def test_green_on_the_unchanged_later_failing_head_does_not_cancel(scheduled: Scheduled) -> None:
    # F3 (r2). Breaks if freshness pairs the first failure's head with the
    # latest failure's time: failures at A then B, and a green run on the
    # unchanged B is not ahead of B, so the regression still stands.
    first = next(_RUNS)
    scheduled.runs.created[first] = datetime.now(UTC) - timedelta(hours=3)
    item, _ = _admitted_once_with(scheduled, first)
    later = next(_RUNS)
    scheduled.runs.created[later] = datetime.now(UTC) - timedelta(hours=1)
    scheduled.runs.answer(later, (admission(later, head=LATER_HEAD),))
    scheduled.runs.green_at = datetime.now(UTC) - timedelta(minutes=30)
    scheduled.runs.green_head = LATER_HEAD
    _pass()
    [same] = _items()
    assert (same["head_sha"], same["failed_head_sha"]) == (HEAD, LATER_HEAD)
    assert same["terminal_reason"] is None and _work_items()[0]["cancelled_at"] is None
    assert scheduled.runs.heads[-1] == LATER_HEAD
    # Control: a green run at a head ahead of B does end it.
    scheduled.runs.green_head = NEWEST_HEAD
    _pass()
    assert _items()[0]["terminal_reason"] == "already_fixed"


def test_publication_recorded_before_the_cancel_is_left_alone(scheduled: Scheduled) -> None:
    # R14 (r2). Breaks if `_settle_fixed` cancels without rechecking
    # publication under the WorkItem row lock: the worker links a publication
    # after `_check_fixed` selected the item and before it cancels.
    item, work_item = _admitted_once(scheduled)
    fake = scheduled.runs
    answer = FakeRuns.already_fixed

    async def publish_then_answer(source: ScheduledSource, **kwargs: Any) -> bool:
        await _link_publication(work_item)
        return await answer(fake, source, **kwargs)

    fake.already_fixed = publish_then_answer  # type: ignore[method-assign]
    fake.green_at = datetime.now(UTC)
    _pass()
    [same] = _items()
    assert (same["fixed_at"], same["terminal_reason"]) == (None, None)
    assert _work_items()[0]["cancelled_at"] is None
    assert scheduled.github.issues[item["issue_number"]].state == "open"
    calls = fake.fixed_calls
    _pass()
    assert fake.fixed_calls == calls, "a publishing WorkItem is not checked again"


async def _link_publication(work_item: dict[str, Any]) -> None:
    """Link a publication lineage with a pull request to the WorkItem, as the
    worker does once it publishes (`crud.lineages`)."""

    engine = create_async_engine(get_settings().database_url)
    version_id, deployment_id, lineage_id = uuid.uuid4(), uuid.uuid4(), uuid.uuid4()
    try:
        async with engine.begin() as connection:
            await connection.execute(
                text(
                    "INSERT INTO curie.agent_versions (id, agent_id, version_label, created_by)"
                    " VALUES (:id, :agent, 'v1', 'fixture')"
                ),
                {"id": version_id, "agent": work_item["agent_id"]},
            )
            await connection.execute(
                text(
                    "INSERT INTO curie.deployments (id, agent_id, version_id, environment,"
                    " status) VALUES (:id, :agent, :version, CAST('dev' AS curie.environment),"
                    " 'active')"
                ),
                {"id": deployment_id, "agent": work_item["agent_id"], "version": version_id},
            )
            await connection.execute(
                text(
                    "INSERT INTO curie.thread_publication_lineages (id, agent_id,"
                    " deployment_id, conversation_id, repo_full_name, base_sha, branch,"
                    " pr_number, pr_url, head_sha, status, version, latest_revision) VALUES"
                    " (:id, :agent, :deployment, :conversation, :repo, :base, :branch, 4242,"
                    " :url, :head, 'open', 1, 1)"
                ),
                {
                    "id": lineage_id,
                    "agent": work_item["agent_id"],
                    "deployment": deployment_id,
                    "conversation": work_item["conversation_id"],
                    "repo": REPO,
                    "base": HEAD,
                    "branch": f"curie/publication-{lineage_id.hex}",
                    "url": f"https://github.com/{REPO}/pull/4242",
                    "head": LATER_HEAD,
                },
            )
            await connection.execute(
                text(
                    "UPDATE curie.work_items SET publication_lineage_id = :lineage,"
                    " version = version + 1 WHERE id = :id"
                ),
                {"lineage": lineage_id, "id": work_item["id"]},
            )
    finally:
        await engine.dispose()


def test_second_binding_ends_an_unadmitted_item(
    scheduled: Scheduled, monkeypatch: pytest.MonkeyPatch
) -> None:
    # R16 (r2). Breaks if several bindings leave an unadmitted item
    # undecided: it would wait for ever. The item's binding is no longer the
    # sole one, so it ends binding_changed.
    resume = _stop_admission(monkeypatch)
    run_id = next(_RUNS)
    scheduled.runs.answer(run_id, (admission(run_id),))
    _pass()
    [item] = _items()
    assert item["issue_number"] is not None and item["work_item_id"] is None
    resume()
    other = scheduled.client.post(
        "/agents",
        headers={"X-API-Key": get_settings().api_key},
        json={
            "name": f"acme-second-{uuid.uuid4().hex[:8]}",
            "repo_full_name": REPO,
            "channel": {"kind": "github", "address": REPO, "trigger_label": "factory-b"},
        },
    )
    assert other.status_code == 201, other.text
    _pass()
    [ended] = _items()
    assert (ended["terminal_reason"], ended["work_item_id"]) == ("binding_changed", None)
    assert _work_items() == []


def test_admission_set_and_outcome_commit_together(
    scheduled: Scheduled, monkeypatch: pytest.MonkeyPatch
) -> None:
    # AC5 (r2). Breaks if each admission of one run commits on its own: the
    # stop after the first write would leave one item and receipt durable,
    # and the wrapper rerun answer below would then settle the run with only
    # part of its admissions.
    writes: list[str] = []
    original = factory_scheduled_intake.ScheduledItems.write

    async def stop_on_second(self: Any, session: Any, admission: ScheduledAdmission) -> uuid.UUID:
        writes.append(admission.failing_test.assertion)
        if len(writes) == 2:
            raise RuntimeError("process stopped part way through the set")
        return await original(self, session, admission)

    monkeypatch.setattr(factory_scheduled_intake.ScheduledItems, "write", stop_on_second)
    other = "src/other.test.ts > Other > renders"
    run_id = next(_RUNS)
    scheduled.runs.answer(run_id, (admission(run_id), admission(run_id, assertion=other)))
    _pass()
    assert writes == [ASSERTION, other]
    assert _items() == [] and _signals() == []
    assert _observations()[0]["outcome"] is None
    monkeypatch.setattr(factory_scheduled_intake.ScheduledItems, "write", original)
    scheduled.runs.answer(run_id, ScheduledExclusion(_repository(), run_id, "wrapper_rerun"))
    _pass()
    assert _observations()[0]["outcome"] == "wrapper_rerun"
    assert _items() == [] and _signals() == [] and scheduled.hub.posts == 0


def test_target_ref_outside_the_allowed_bases_admits_nothing(
    scheduled: Scheduled, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    # Review r2 finding 8. Breaks if scheduled admission skips the binding's
    # allowed-base check: main is not an allowed base here, so the repair
    # would start on a base the deployment refuses for labelled work.
    _configure(monkeypatch, tmp_path, bases=(["next"], "next"))
    run_id = next(_RUNS)
    scheduled.runs.answer(run_id, (admission(run_id),))
    _pass()
    [item] = _items()
    assert (item["terminal_reason"], item["issue_number"]) == ("base_not_allowed", None)
    assert item["settled_at"] is not None
    assert scheduled.hub.posts == 0 and _work_items() == []
    assert _observations()[0]["outcome"] == "admitted"


# Review r3 fixes ------------------------------------------------------------------------


async def _execute(statement: str, params: dict[str, Any]) -> None:
    engine = create_async_engine(get_settings().database_url)
    try:
        async with engine.begin() as connection:
            await connection.execute(text(statement), params)
    finally:
        await engine.dispose()


def test_binding_writer_holding_its_rows_never_deadlocks_admission(
    scheduled: Scheduled, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Review r3 finding 1. Breaks if `_admit_work_item` takes the pair lock
    # (`lock_pair`) before it holds the binding rows: a binding writer holds
    # the agent's rows FOR UPDATE (`lock_agent_bindings`) and then asks for the
    # pair lock, so the two wait on each other and Postgres aborts the
    # admission, which then starts no WorkItem.
    from curie_api.crud.channels import lock_agent_bindings, lock_pair

    resume = _stop_admission(monkeypatch)
    run_id = next(_RUNS)
    scheduled.runs.answer(run_id, (admission(run_id),))
    _pass()
    [item] = _items()
    assert item["issue_number"] is not None and item["work_item_id"] is None
    resume()

    async def go() -> int:
        engine = create_async_engine(get_settings().database_url)
        maker = async_sessionmaker(engine, expire_on_commit=False)
        try:
            async with httpx.AsyncClient() as http, maker() as writer:
                await lock_agent_bindings(writer, item["agent_id"])
                passing = asyncio.create_task(poll_once(maker, get_settings(), http))
                waiting = 0
                deadline = time.monotonic() + 20
                while time.monotonic() < deadline:
                    async with engine.connect() as probe:
                        waiting = int(
                            await probe.scalar(
                                text(
                                    "SELECT count(*) FROM pg_stat_activity"
                                    " WHERE wait_event_type = 'Lock'"
                                    " AND query ILIKE '%agent_channels%FOR KEY SHARE%'"
                                )
                            )
                            or 0
                        )
                    if waiting or passing.done():
                        break
                    await asyncio.sleep(0)
                await asyncio.wait_for(lock_pair(writer, "github", REPO), 20)
                await writer.commit()
                await passing
                return waiting
        finally:
            await engine.dispose()

    assert asyncio.run(go()) == 1, "admission waited on the writer's binding rows"
    [admitted] = _items()
    assert admitted["work_item_id"] is not None and admitted["terminal_reason"] is None


def test_running_execution_is_left_alone_until_it_ends_unpublished(scheduled: Scheduled) -> None:
    # Review r3 finding 2. Breaks if `_settle_fixed` cancels a WorkItem whose
    # execution request is still running: its worker may hold a pull request
    # it has not linked yet, which the cancel would strand. The run starts
    # after `_check_fixed` selected the item, so the recheck under the
    # WorkItem row lock decides; the next pass's selection skips it (breaks
    # if `_check_fixed` drops `_execution_in_flight`).
    item, work_item = _admitted_once(scheduled)
    fake = scheduled.runs
    answer = FakeRuns.already_fixed
    started: list[bool] = []

    async def start_then_answer(source: ScheduledSource, **kwargs: Any) -> bool:
        if not started:
            started.append(True)
            await _execute(
                "UPDATE curie.execution_requests SET status = 'running',"
                " started_at = now(), execution_deadline = now() + interval '1 hour',"
                " execution_attempts = 1, version = version + 1"
                " WHERE work_item_id = :id AND status = 'waiting'",
                {"id": work_item["id"]},
            )
        return await answer(fake, source, **kwargs)

    fake.already_fixed = start_then_answer  # type: ignore[method-assign]
    fake.green_at = datetime.now(UTC)
    _pass()
    assert started
    [same] = _items()
    assert (same["fixed_at"], same["terminal_reason"]) == (None, None)
    assert _work_items()[0]["cancelled_at"] is None
    assert scheduled.github.issues[item["issue_number"]].state == "open"
    calls = fake.fixed_calls
    _pass()
    assert fake.fixed_calls == calls, "a WorkItem with a running execution is not checked"
    _sql(
        "UPDATE curie.execution_requests SET status = 'failed', terminal_at = now(),"
        " terminal_cause = 'no_pull_request', version = version + 1 WHERE work_item_id = :id",
        {"id": work_item["id"]},
    )
    _pass()
    [ended] = _items()
    assert ended["terminal_reason"] == "already_fixed"
    assert _work_items()[0]["cancelled_at"] is not None
    assert scheduled.github.issues[item["issue_number"]].state == "closed"


def test_unknown_issue_state_defers_admission(
    scheduled: Scheduled, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Review r3 finding 4. Breaks if `_admit_work_item` treats an issue state
    # that is neither open nor closed as closed: the item would end
    # tracker_cancelled on a read it cannot interpret.
    resume = _stop_admission(monkeypatch)
    run_id = next(_RUNS)
    scheduled.runs.answer(run_id, (admission(run_id),))
    _pass()
    [item] = _items()
    assert item["issue_number"] is not None and item["work_item_id"] is None
    resume()
    planted = scheduled.github.issues[item["issue_number"]]
    planted.state = None  # type: ignore[assignment]
    _pass()
    [deferred] = _items()
    assert (deferred["terminal_reason"], deferred["work_item_id"]) == (None, None)
    assert _work_items() == []
    planted.state = "open"
    _pass()
    [admitted] = _items()
    assert admitted["work_item_id"] is not None and admitted["terminal_reason"] is None


def test_deleted_issue_finishes_the_freshness_stop(scheduled: Scheduled) -> None:
    # Review r3 finding 5. Breaks if `_close_fixed` retries a deleted issue
    # (410) for ever: fixed_at is committed, so only the close remains and the
    # item would never record already_fixed.
    item, _ = _admitted_once(scheduled)
    scheduled.runs.green_at = datetime.now(UTC)
    scheduled.hub.patch_failures = 1
    _pass()
    [stopped] = _items()
    assert stopped["fixed_at"] is not None and stopped["terminal_reason"] is None
    scheduled.hub.gone[item["issue_number"]] = 410
    _pass()
    [ended] = _items()
    assert ended["terminal_reason"] == "already_fixed" and ended["settled_at"] is not None


def test_deleted_issue_settles_a_binding_refusal(
    scheduled: Scheduled, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Review r3 finding 5. Breaks if `_end_with_comment` lets a 404 on the
    # refusal comment stop the ending: the item would retry for ever.
    resume = _stop_admission(monkeypatch)
    run_id = next(_RUNS)
    scheduled.runs.answer(run_id, (admission(run_id),))
    _pass()
    [item] = _items()
    assert item["issue_number"] is not None and item["work_item_id"] is None
    resume()
    scheduled.hub.gone[item["issue_number"]] = 404
    _sql("DELETE FROM curie.agent_channels WHERE kind = 'github' AND address = :r", {"r": REPO})
    _pass()
    [ended] = _items()
    assert (ended["terminal_reason"], ended["work_item_id"]) == ("binding_changed", None)
    assert ended["settled_at"] is not None and _work_items() == []


def test_personal_auth_ends_an_item_before_its_issue(
    scheduled: Scheduled, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    # Review r3 finding 6. Breaks if `_drive` posts the issue before checking
    # personal model auth: an issue would exist that never gets a WorkItem.
    scheduled.hub.post_modes = ["403"]
    run_id = next(_RUNS)
    scheduled.runs.answer(run_id, (admission(run_id),))
    _pass()
    [item] = _items()
    assert (item["issue_number"], item["terminal_reason"]) == (None, None)
    assert scheduled.hub.posts == 1
    _configure(monkeypatch, tmp_path, FACTORY_MODEL_AUTH_MODE="personal")
    _pass()
    [ended] = _items()
    assert (ended["terminal_reason"], ended["issue_number"]) == ("personal_owner_required", None)
    assert ended["settled_at"] is not None
    assert scheduled.hub.posts == 1 and _work_items() == []


def test_personal_auth_after_the_issue_ends_the_item_with_a_comment(
    scheduled: Scheduled, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    # Review r3 finding 6. Breaks if an item whose issue exists only logs
    # under personal model auth: it would stay unfinished on every pass.
    resume = _stop_admission(monkeypatch)
    run_id = next(_RUNS)
    scheduled.runs.answer(run_id, (admission(run_id),))
    _pass()
    [item] = _items()
    assert item["issue_number"] is not None and item["work_item_id"] is None
    resume()
    _configure(monkeypatch, tmp_path, FACTORY_MODEL_AUTH_MODE="personal")
    _pass()
    [ended] = _items()
    assert (ended["terminal_reason"], ended["work_item_id"]) == ("personal_owner_required", None)
    assert ended["settled_at"] is not None and _work_items() == []
    issue_comments = [
        c
        for c in scheduled.github.comments.values()
        if c["issue_url"].endswith(f"/{item['issue_number']}")
    ]
    assert any("no person to own" in c["body"] for c in issue_comments)


# --- normalized scheduled failures (ADR 0312, #6380) ------------------------------------


def _occurrences() -> list[dict[str, Any]]:
    return _sql(
        "SELECT * FROM curie.signal_occurrences "
        "WHERE signal_key = 'ci.scheduled_test_failure' AND source_system_kind = 'github' "
        "ORDER BY created_at, id"
    )


def test_one_admission_emits_one_scheduled_failure_occurrence(scheduled: Scheduled) -> None:
    item, _work_item = _admitted_once(scheduled)

    [occurrence] = _occurrences()
    assert occurrence["signal_family"] == "ci"
    assert occurrence["schema_version"] == "1"
    assert occurrence["state"] == "failed"
    assert occurrence["source_system_kind"] == "github"
    assert occurrence["source_host"] == "github.com"
    assert occurrence["resource_native_id"] == str(REPO_ID)
    assert occurrence["subject_native_id"] == item["work_item_key"]
    assert occurrence["logical_work_key"] == item["work_item_key"]
    assert occurrence["provider_event_id"] == str(item["wrapper_run_id"])
    assert occurrence["sub_result_key"].startswith("sha256:")
    assert len(occurrence["sub_result_key"]) <= 80
    assert occurrence["envelope"]["job"] == JOB
    assert occurrence["envelope"]["assertion"] == ASSERTION
    assert occurrence["connection_provenance"]["code_host_installation_id"] is not None

    _pass()
    _pass()
    assert [row["id"] for row in _occurrences()] == [occurrence["id"]]
    assert len(_signals()) == 1


def test_two_failures_in_one_wrapper_emit_two_distinct_occurrences(
    scheduled: Scheduled,
) -> None:
    run_id = next(_RUNS)
    other = "src/other.test.ts > Other > renders"
    scheduled.runs.answer(run_id, (admission(run_id), admission(run_id, assertion=other)))

    _pass()
    _pass()

    occurrences = _occurrences()
    assert len(occurrences) == 2
    assert {row["provider_event_id"] for row in occurrences} == {str(run_id)}
    assert len({row["sub_result_key"] for row in occurrences}) == 2
    assert {row["logical_work_key"] for row in occurrences} == {
        _key(ASSERTION),
        _key(other),
    }
    assert len(_signals()) == 2
    assert len(_items()) == 2


def test_excluded_observation_emits_no_scheduled_failure_occurrence(
    scheduled: Scheduled,
) -> None:
    run_id = next(_RUNS)
    scheduled.runs.answer(run_id, ScheduledExclusion(_repository(), run_id, "wrapper_rerun"))

    _pass()

    assert _occurrences() == []
    assert _items() == []


def test_already_fixed_exclusion_records_no_occurrence_and_admits_nothing(
    scheduled: Scheduled,
) -> None:
    # A source-level already-fixed exclusion is resolved before the qualifying
    # failure tuple exists; it emits no occurrence and admits no repair.
    run_id = next(_RUNS)
    scheduled.runs.answer(run_id, ScheduledExclusion(_repository(), run_id, "already_fixed"))

    _pass()
    _pass()

    assert _occurrences() == []
    [observation] = _observations()
    assert observation["outcome"] == "already_fixed"
    assert _items() == [] and _signals() == [] and _work_items() == []
    assert scheduled.hub.posts == 0


def test_autonomy_off_records_verified_occurrence_without_repair_work(
    scheduled: Scheduled,
) -> None:
    _sql(
        "UPDATE curie.coworker_work_types SET autonomy_override = :lvl"
        " WHERE slug = 'scheduled-ci-repair'",
        {"lvl": int(AutonomyLevel.OFF)},
    )
    run_id = next(_RUNS)
    scheduled.runs.answer(run_id, (admission(run_id),))

    _pass()

    occurrences = _occurrences()
    assert len(occurrences) == 1
    [occurrence] = occurrences
    assert occurrence["provider_event_id"] == str(run_id)
    assert occurrence["logical_work_key"] == _key(ASSERTION)
    [observation] = _observations()
    assert observation["wrapper_run_id"] == run_id and observation["outcome"] is None
    assert _items() == [] and _signals() == [] and _work_items() == []
    assert scheduled.hub.posts == 0

    _sql(
        "UPDATE curie.coworker_work_types SET autonomy_override = :lvl"
        " WHERE slug = 'scheduled-ci-repair'",
        {"lvl": int(AutonomyLevel.TRUSTED)},
    )
    _pass()
    [item] = _items()
    assert item["work_item_id"] is not None
    assert [row["id"] for row in _occurrences()] == [occurrence["id"]]
    assert len(_signals()) == 1 and len(_work_items()) == 1


def test_admission_denied_records_verified_occurrence_without_repair_work(
    scheduled: Scheduled,
) -> None:
    _sql(
        "UPDATE curie.coworker_work_types SET admission_mode = 'deny'"
        " WHERE slug = 'scheduled-ci-repair'"
    )
    run_id = next(_RUNS)
    scheduled.runs.answer(run_id, (admission(run_id),))

    _pass()

    occurrences = _occurrences()
    assert len(occurrences) == 1
    [occurrence] = occurrences
    assert occurrence["provider_event_id"] == str(run_id)
    assert occurrence["logical_work_key"] == _key(ASSERTION)
    [observation] = _observations()
    assert observation["wrapper_run_id"] == run_id and observation["outcome"] is None
    assert _items() == [] and _signals() == [] and _work_items() == []
    assert scheduled.hub.posts == 0
    _pass()
    assert len(_occurrences()) == 1

    _sql(
        "UPDATE curie.coworker_work_types SET admission_mode = 'allow'"
        " WHERE slug = 'scheduled-ci-repair'"
    )
    _pass()
    [item] = _items()
    assert item["work_item_id"] is not None
    assert [row["id"] for row in _occurrences()] == [occurrence["id"]]
    assert len(_signals()) == 1 and len(_work_items()) == 1


def test_scheduled_occurrence_is_durable_before_policy_and_survives_rollback(
    scheduled: Scheduled, monkeypatch: pytest.MonkeyPatch
) -> None:
    from curie_api.factory_autonomy_store import PostgresPolicySettings

    run_id = next(_RUNS)
    scheduled.runs.answer(run_id, (admission(run_id),))
    visible_at_policy: list[list[str]] = []
    original_resolve = PostgresPolicySettings.resolve

    async def probe_resolve(self: Any, factory: Any, workflow: Any) -> Any:
        engine = create_async_engine(get_settings().database_url)
        try:
            maker = async_sessionmaker(engine, expire_on_commit=False)
            async with maker() as session:
                rows = await session.scalars(
                    text(
                        "SELECT provider_event_id FROM curie.signal_occurrences"
                        " WHERE signal_key = 'ci.scheduled_test_failure'"
                    )
                )
                visible_at_policy.append([str(row) for row in rows])
        finally:
            await engine.dispose()
        return await original_resolve(self, factory, workflow)

    monkeypatch.setattr(PostgresPolicySettings, "resolve", probe_resolve)
    original_settle = factory_scheduled_intake._settle_in

    async def rollback_settlement(*args: Any, **kwargs: Any) -> bool:
        return False

    monkeypatch.setattr(factory_scheduled_intake, "_settle_in", rollback_settlement)

    _pass()

    assert visible_at_policy == [[str(run_id)]]
    occurrences = _occurrences()
    assert len(occurrences) == 1
    [occurrence] = occurrences
    assert occurrence["provider_event_id"] == str(run_id)
    assert _items() == [] and _signals() == [] and _work_items() == []
    [observation] = _observations()
    assert observation["outcome"] is None

    monkeypatch.setattr(factory_scheduled_intake, "_settle_in", original_settle)
    _pass()
    [item] = _items()
    assert item["work_item_id"] is not None
    assert [row["id"] for row in _occurrences()] == [occurrence["id"]]
    assert len(_signals()) == 1 and len(_items()) == 1 and len(_work_items()) == 1
    [settled] = _observations()
    assert settled["outcome"] == "admitted"


def test_retry_and_repeated_observation_emit_one_occurrence(
    scheduled: Scheduled,
) -> None:
    run_id = next(_RUNS)
    scheduled.runs.answer(run_id, ScheduledRunUnavailable("503"), (admission(run_id),))

    _pass()
    assert _occurrences() == []
    [pending] = _observations()
    assert pending["outcome"] is None

    _pass()
    [occurrence] = _occurrences()
    assert occurrence["provider_event_id"] == str(run_id)
    assert len(_signals()) == 1

    _pass()
    assert [row["id"] for row in _occurrences()] == [occurrence["id"]]
    assert len(_signals()) == 1 and len(_items()) == 1 and len(_work_items()) == 1


def test_later_generation_keeps_its_own_occurrence_identity(scheduled: Scheduled) -> None:
    first, cancelled_at = _settle_by_closing(scheduled)
    later = next(_RUNS)
    scheduled.runs.answer(later, (admission(later, head=LATER_HEAD),))
    scheduled.runs.created[later] = cancelled_at + timedelta(minutes=1)

    _pass()
    _pass()

    occurrences = _occurrences()
    assert {row["provider_event_id"] for row in occurrences} == {
        str(first["wrapper_run_id"]),
        str(later),
    }
    assert {row["logical_work_key"] for row in occurrences} == {_key(ASSERTION)}
    assert len(occurrences) == 2


def test_concurrent_replay_of_one_observation_emits_one_occurrence_and_receipt(
    scheduled: Scheduled, monkeypatch: pytest.MonkeyPatch
) -> None:
    from curie_api.forges.hosts import factory_tracker
    from curie_api.forges.registry import forges_registry
    from forge_fakes.github import INSTALLATION_ID

    async def noop_items(*_args: Any, **_kwargs: Any) -> None:
        return None

    monkeypatch.setattr(factory_scheduled_intake, "_drive_items", noop_items)
    run_id = next(_RUNS)
    scheduled.runs.answer(run_id, (admission(run_id),))
    settings = get_settings()
    api = factory_tracker(forges_registry(settings)).config.api_url.rstrip("/")

    async def go() -> None:
        engine = create_async_engine(get_settings().database_url, pool_size=12)
        maker = async_sessionmaker(engine, expire_on_commit=False)

        async def observe() -> None:
            async with httpx.AsyncClient() as http:
                await factory_scheduled_intake.poll_scheduled(
                    maker,
                    settings,
                    http,
                    repo=REPO,
                    api=api,
                    token="installation-token",
                    installation_id=INSTALLATION_ID,
                    repository={"id": REPO_ID, "full_name": REPO, "default_branch": "main"},
                )

        try:
            await asyncio.gather(*(observe() for _ in range(6)))
        finally:
            await engine.dispose()

    asyncio.run(go())

    assert len(_occurrences()) == 1
    assert len(_items()) == 1
    assert [row["wrapper_run_id"] for row in _signals()].count(run_id) == 1
    [observation] = _observations()
    assert observation["outcome"] == "admitted"


def test_long_annotation_keeps_a_bounded_occurrence_key_and_admits(scheduled: Scheduled) -> None:
    long_assertion = "suite > renders " + "x" * 5000
    run_id = next(_RUNS)
    scheduled.runs.answer(run_id, (admission(run_id, assertion=long_assertion),))

    _pass()

    [occurrence] = _occurrences()
    assert occurrence["sub_result_key"].startswith("sha256:")
    assert len(occurrence["sub_result_key"]) <= 80
    assert occurrence["envelope"]["assertion"] == long_assertion
    assert len(_signals()) == 1
    assert len(_items()) == 1
