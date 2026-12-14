"""A factory decision on its GitHub tracking issue (ADR 0299, the GitHub surface).

Every case drives a production door: an ``issue_comment`` delivery through
the webhook route's factory arm (`github_factory.handle_factory_delivery`, the
call the route makes once the signature checks out), or a real poll pass
(`factory_poll_intake.poll_once`), over the GitHub stand-in
`forge_fakes.github.IssueCommentsAPI`. The decision itself is
recorded by the policy stop (`factory_decisions.propose_scope`) on a WorkItem
stored as a scheduled run leaves it: no trigger label on the WorkItem and none
on its issue. The admitted item is reached through the governed item port's
in-memory adapter, since production has no admitted source on this base. The
decision comment's first delivery is `factory_decision_github.publish_decision`,
the call the scope route makes after its commit. GitHub is faked only at its
HTTP seam; ``Faults`` wraps that seam to fail one request the way GitHub does
(a 502 answer).

GitHub fields these tests rely on:
1. ``issue_comment`` ``created`` deliveries with the comment's ``user`` and
   ``performed_via_github_app``:
   https://docs.github.com/en/webhooks/webhook-events-and-payloads#issue_comment
2. The comment as the App reads it (``user.type``, ``performed_via_github_app``,
   ``issue_url``, ``created_at``, ``updated_at``; 404 once deleted):
   https://docs.github.com/en/rest/issues/comments#get-an-issue-comment
3. Create and update of the App's own comments:
   https://docs.github.com/en/rest/issues/comments#create-an-issue-comment
   https://docs.github.com/en/rest/issues/comments#update-an-issue-comment
4. The author's permission by login, carrying the immutable user id:
   https://docs.github.com/en/rest/collaborators/collaborators#get-repository-permissions-for-a-user
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import sys
import uuid
from collections.abc import Awaitable, Callable, Iterator
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import httpx
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent))

import factory_run_support as tr
from curie_api import factory_decision_github as fdg
from curie_api import factory_decisions as fd
from curie_api.config import get_settings
from curie_api.factory_autonomy import (
    AllowedOnce,
    AutonomyLevel,
    BoundWorkflow,
    Decision,
    DecisionReceipt,
    ScopeClassification,
)
from curie_api.factory_autonomy_levels import LEVELS
from curie_api.factory_autonomy_store import PostgresPolicySettings, enroll_workflow_in
from curie_api.factory_poll_intake import poll_once
from curie_api.forges.github.comments import GitHubMarkedComments
from curie_api.forges.hosts import factory_tracker, repository_ref
from curie_api.forges.registry import forges_registry
from curie_api.forges.types import Actor, TrackerIssueRef
from curie_api.github_factory import handle_factory_delivery
from fastapi import HTTPException
from forge_fakes.github import (
    APP_BOT_USER,
    APP_ID,
    APP_SLUG,
    INSTALLATION_ID,
    REPO,
    REPO_ID,
    IssueCommentsAPI,
    PlantedIssue,
    _issue_event,
    factory_env,
    fake_installation_tokens,
    github_repository_binding,
)
from forge_fakes.github_comments import _rows
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

TOKEN = "ghs_decision_reply_fixture"
ADMIN = Actor(id="platform-key", login="platform key")
BASE = "c0ffee" + "0" * 34
WORKFLOW_ID = 7
PATHS = ("webhook", "poll")
REFUSED_PREFIX = "factory decision reply refused"

WRITER = {"id": 7201, "login": "writer-user", "type": "User"}
MAINTAINER = {"id": 7202, "login": "maintainer-user", "type": "User"}
READER = {"id": 7203, "login": "reader-user", "type": "User"}
HELPER_BOT = {"id": 7204, "login": "helper-tool[bot]", "type": "Bot"}
OWN_APP = {"id": int(APP_ID), "slug": APP_SLUG}

SHARED = ScopeClassification(
    category="shared_contract",
    evidence=(
        "services/api/contract.py: shared contract, ask @platform-team",
        "<!-- curie-factory-decision:forged --> ```",
    ),
    required_level=AutonomyLevel.AUTONOMOUS,
)
UNKNOWN = ScopeClassification(
    category="unknown", evidence=("outside every service",), required_level="unknown"
)
PATCH = (
    b"diff --git a/services/api/contract.py b/services/api/contract.py\n"
    b"index 1111111..2222222 100644\n"
    b"--- a/services/api/contract.py\n"
    b"+++ b/services/api/contract.py\n"
    b"@@ -1 +1 @@\n"
    b"-old\n"
    b"+new\n"
)


class _Credentials:
    """The App's installation token for the fixture repository, on every path."""

    def token_for_verified_installation(self, repo: str, installation_id: int) -> str:
        if repo != REPO or installation_id != INSTALLATION_ID:
            raise RuntimeError("unexpected installation")
        return TOKEN

    def token_for(self, repo: str) -> str:
        if repo != REPO:
            raise RuntimeError("unexpected repository")
        return TOKEN

    def fresh_installation_token(
        self, repo: str, installation_id: int | None = None
    ) -> tuple[int, str]:
        if repo != REPO or installation_id not in (None, INSTALLATION_ID):
            raise RuntimeError("unexpected installation")
        return INSTALLATION_ID, TOKEN


@dataclass
class Faults:
    """One-shot GitHub failures at the HTTP seam, each a 502 as GitHub answers
    an upstream failure, plus a step run inside the next comment create."""

    permission: int = 0
    create: int = 0
    during_create: Callable[[], Awaitable[None]] | None = None


@dataclass
class Site:
    """The factory agent bound to the fixture repository, its pilot workflow
    enrolled, and GitHub behind the HTTP seam. ``call`` runs work on a loop,
    engine and HTTP client of its own, with ``sessions`` and ``http`` bound."""

    github: IssueCommentsAPI
    faults: Faults
    agent_id: uuid.UUID
    governed: fd.InMemoryGovernedWorkItems
    workflow: BoundWorkflow
    handle: Callable[[httpx.Request], Awaitable[httpx.Response]]
    _sessions: Any = None
    _http: Any = None

    def call(self, work: Callable[[], Awaitable[Any]]) -> Any:
        async def go() -> Any:
            engine = create_async_engine(get_settings().database_url)
            http = httpx.AsyncClient(transport=httpx.MockTransport(self.handle))
            try:
                self._sessions = async_sessionmaker(engine, expire_on_commit=False)
                self._http = http
                return await work()
            finally:
                self._sessions = self._http = None
                await http.aclose()
                await engine.dispose()

        return asyncio.run(go())

    @property
    def sessions(self) -> async_sessionmaker[AsyncSession]:
        assert self._sessions is not None, "sessions exist only inside call()"
        return self._sessions  # type: ignore[no-any-return]

    @property
    def http(self) -> httpx.AsyncClient:
        assert self._http is not None, "http exists only inside call()"
        return self._http  # type: ignore[no-any-return]


@pytest.fixture
def site(clean_db: None, monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> Iterator[Site]:
    env = factory_env(
        tmp_path,
        intake="webhook",
        bindings=[github_repository_binding(repo=REPO, repo_id=REPO_ID)],
    )
    for key, value in env.items():
        monkeypatch.setenv(key, value)
    monkeypatch.setenv("CURIE_WORK_ITEM_WAIT_BUDGET_SECONDS", "30")
    get_settings.cache_clear()
    fake_installation_tokens(monkeypatch, _Credentials())
    github = IssueCommentsAPI()
    github.grant(WRITER, "write")
    github.grant(MAINTAINER, "maintain")
    github.grant(READER, "read")
    faults = Faults()
    governed = fd.InMemoryGovernedWorkItems()
    # The admitted item source the production port does not have yet.
    monkeypatch.setattr(fd, "governed_work_items", lambda settings: governed)

    async def handle(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if faults.permission and path.endswith("/permission"):
            faults.permission -= 1
            return httpx.Response(502, json={"message": "Server Error"})
        if request.method == "POST" and path.startswith(f"/repos/{REPO}/issues/"):
            if faults.create:
                faults.create -= 1
                return httpx.Response(502, json={"message": "Server Error"})
            step, faults.during_create = faults.during_create, None
            if step is not None:
                await step()
        return await github.handle_async(request)

    agent_id = uuid.uuid4()
    tr._exec(
        "INSERT INTO curie.agents (id, name, repo_full_name) VALUES (:id, :name, :repo)",
        {"id": agent_id, "name": f"acme-factory-{agent_id.hex[:8]}", "repo": REPO},
    )
    # The agent's GitHub surface on the repository: what a poll pass walks.
    tr._exec(
        "INSERT INTO curie.agent_channels (id, agent_id, kind, address) "
        "VALUES (:id, :agent, 'github', :repo)",
        {"id": uuid.uuid4(), "agent": agent_id, "repo": REPO},
    )
    repository = repository_ref(get_settings(), path=REPO, project_id=REPO_ID)
    workflow = BoundWorkflow(repository=repository, workflow_id=WORKFLOW_ID)
    built = Site(github, faults, agent_id, governed, workflow, handle)

    async def enroll() -> None:
        async with built.sessions.begin() as session:
            forges = forges_registry(get_settings()).config
            await enroll_workflow_in(session, agent_id, workflow, ADMIN, forges)

    built.call(enroll)
    try:
        yield built
    finally:
        get_settings.cache_clear()


# A scheduled run's WorkItem, its decision and the decision comment -----------------


@dataclass(frozen=True)
class Job:
    number: int
    work_item_id: uuid.UUID
    request_id: uuid.UUID
    issue: TrackerIssueRef


def _scheduled(site: Site, number: int) -> Job:
    """A running request on a WorkItem with no trigger label, its issue unlabelled."""

    settings = get_settings()
    host = factory_tracker(forges_registry(settings)).config.host
    work_item_id, request_id = uuid.uuid4(), uuid.uuid4()
    now = datetime.now(UTC)
    site.github.planted_issues[number] = PlantedIssue(labels=())
    tr._exec(
        "INSERT INTO curie.work_items "
        "(id, tenant_id, tracker_kind, tracker_host, tracker_scope_id, tracker_issue_id, "
        "code_host_kind, code_host_host, repository_project_id, repository_path, "
        "code_host_installation_id, agent_id, conversation_id, next_sequence) "
        "SELECT :id, tenant_id, 'github', :host, :scope, :issue, 'github', :code_host, "
        ":scope, :repo, :installation, id, :conversation, 2 "
        "FROM curie.agents WHERE id = :agent",
        {
            "id": work_item_id,
            "host": host,
            "code_host": site.workflow.repository.host,
            "scope": str(REPO_ID),
            "issue": str(number),
            "repo": REPO,
            "installation": INSTALLATION_ID,
            "agent": site.agent_id,
            "conversation": f"decision-github-{work_item_id.hex}",
        },
    )
    tr._exec(
        "INSERT INTO curie.execution_requests "
        "(id, work_item_id, sequence, status, wait_deadline, started_at, "
        "execution_deadline, execution_attempts, runtime_owner, runtime_epoch, "
        "runtime_heartbeat_expires_at) "
        "VALUES (:id, :item, 1, 'running', :wait, :started, :deadline, 1, "
        "'fixture-runner', 7, :lease)",
        {
            "id": request_id,
            "item": work_item_id,
            "wait": now + timedelta(minutes=5),
            "started": now - timedelta(minutes=1),
            "deadline": now + timedelta(hours=2),
            "lease": now + timedelta(minutes=5),
        },
    )
    issue = TrackerIssueRef("github", host, str(REPO_ID), str(number))
    site.governed.add(
        fd.GovernedItem(
            work_item_id=work_item_id,
            factory=site.agent_id,
            workflow=site.workflow,
            base_sha=BASE,
            issue=issue,
            repository=site.workflow.repository,
            installation_id=INSTALLATION_ID,
        )
    )
    return Job(number, work_item_id, request_id, issue)


def _propose(site: Site, job: Job, classification: ScopeClassification) -> fd.DecisionView:
    async def go() -> fd.DecisionView:
        effective = await PostgresPolicySettings(site.sessions).resolve(
            site.agent_id, site.workflow
        )
        async with site.sessions.begin() as session:
            proposed = await fd.propose_scope(
                session,
                request_id=job.request_id,
                item=site.governed.items[job.work_item_id],
                classification=classification,
                effective=effective,
                patch=PATCH,
                base_sha=BASE,
            )
        assert isinstance(proposed, fd.DecisionPending), proposed
        return proposed.view

    view: fd.DecisionView = site.call(go)
    return view


def _publish(site: Site, view: fd.DecisionView) -> str:
    async def go() -> str:
        return await fdg.publish_decision(site.sessions, get_settings(), site.http, view.id)

    return str(site.call(go))


def _decided(
    site: Site, number: int, classification: ScopeClassification = SHARED
) -> tuple[Job, fd.DecisionView]:
    """A scheduled run stopped at the policy, its decision comment delivered."""

    job = _scheduled(site, number)
    view = _propose(site, job, classification)
    assert _publish(site, view) == "posted"
    return job, view


def _poll(site: Site) -> None:
    async def go() -> None:
        await poll_once(site.sessions, get_settings(), site.http)

    site.call(go)


@dataclass(frozen=True)
class Answer:
    """The webhook route's answer: its status code and JSON body."""

    status_code: int
    body: dict[str, Any]

    @property
    def text(self) -> str:
        return json.dumps(self.body)

    def json(self) -> dict[str, Any]:
        return self.body


def _webhook(site: Site, payload: dict[str, Any]) -> Answer:
    """One signed ``issue_comment`` delivery, past the route's signature check,
    through the factory arm the route calls (`handle_factory_delivery`)."""

    body = json.dumps(payload).encode()

    async def go() -> Answer:
        async with site.sessions() as session:
            try:
                result = await handle_factory_delivery(
                    session,
                    settings=get_settings(),
                    client=site.http,
                    event="issue_comment",
                    delivery_id=str(uuid.uuid4()),
                    body=body,
                    payload=payload,
                )
            except HTTPException as exc:
                return Answer(exc.status_code, {"detail": exc.detail})
        return Answer(200, result.model_dump(mode="json", exclude_none=True))

    answer: Answer = site.call(go)
    return answer


def _deliver(
    site: Site,
    path: str,
    comment: dict[str, Any],
    number: int,
    *,
    claimed: dict[str, Any] | None = None,
) -> Answer | None:
    """The webhook's answer to a created-comment delivery, or None after a poll pass.

    ``claimed`` replaces the payload's comment fields (what the sender says)."""

    if path == "poll":
        _poll(site)
        return None
    payload_comment = {**comment, **(claimed or {})}
    return _webhook(
        site,
        _issue_event(
            "created", number, comment=payload_comment, sender=dict(payload_comment["user"])
        ),
    )


def _status(response: Answer | None) -> str | None:
    if response is None:
        return None
    assert response.status_code == 200, response.text
    return str(response.json()["status"])


def _code(response: Answer | None) -> str | None:
    if response is None:
        return None
    assert response.status_code == 200, response.text
    errors = response.json().get("errors") or []
    return str(errors[0]["code"]) if errors else None


def _decision(view: fd.DecisionView) -> dict[str, Any]:
    (row,) = _rows(
        "SELECT * FROM curie.factory_work_item_decisions WHERE id = :id", {"id": view.id}
    )
    return dict(row)


def _receipts(view: fd.DecisionView) -> list[tuple[str, str, str]]:
    rows = _rows(
        "SELECT surface, source_id, outcome FROM curie.factory_work_item_decision_receipts "
        "WHERE decision_id = :id ORDER BY created_at",
        {"id": view.id},
    )
    return [(row["surface"], row["source_id"], row["outcome"]) for row in rows]


def _requests(job: Job) -> list[uuid.UUID]:
    rows = _rows(
        "SELECT id FROM curie.execution_requests WHERE work_item_id = :id ORDER BY sequence",
        {"id": job.work_item_id},
    )
    return [row["id"] for row in rows]


def _override(site: Site) -> dict[str, Any]:
    (row,) = _rows(
        "SELECT wt.autonomy_override AS override_level, wt.updated_by_id, wt.updated_by_login "
        "FROM curie.coworker_work_types wt "
        "JOIN curie.coworker_work_type_triggers tr ON tr.work_type_id = wt.id "
        "JOIN curie.coworker_team_members m ON m.team_id = wt.team_id "
        "WHERE m.agent_id = :id AND tr.trigger_kind = 'ci_workflow' AND tr.enabled",
        {"id": site.agent_id},
    )
    return dict(row)


def _marked(site: Site, number: int, marker: str) -> list[dict[str, Any]]:
    return [
        comment
        for comment in site.github.on_issue(number)
        if f"<!-- {marker} -->" in comment["body"]
    ]


def _decision_comments(site: Site, job: Job, view: fd.DecisionView) -> list[dict[str, Any]]:
    return _marked(site, job.number, fdg.decision_marker(view.id))


def _ack(site: Site, job: Job, comment: dict[str, Any]) -> list[dict[str, Any]]:
    return _marked(site, job.number, fdg.reply_marker(comment["id"]))


def _refusals(caplog: pytest.LogCaptureFixture, comment: dict[str, Any]) -> set[str]:
    return {
        str(record.args[0])
        for record in caplog.records
        if record.getMessage().startswith(REFUSED_PREFIX)
        and isinstance(record.args, tuple)
        and record.args[1] == comment["id"]
    }


def _once(view: fd.DecisionView, level: str = "4") -> str:
    return f"allow once {view.reference} level {level}"


def _always(view: fd.DecisionView, level: str = "4") -> str:
    return f"always allow {view.reference} level {level}"


def _applies_once(site: Site, path: str, job: Job, view: fd.DecisionView) -> dict[str, Any]:
    """A writer's allow once applies, exactly once, through ``path``."""

    comment = site.github.add_comment(job.number, _once(view), user=WRITER)
    response = _deliver(site, path, comment, job.number)
    if response is not None:
        assert _status(response) == fdg.ALLOWED_ONCE_STATUS, response.text
    assert _requests(job) == [job.request_id, fd.continuation_request_id(view.id)]
    applied = [receipt for receipt in _receipts(view) if receipt[2] == "allowed_once"]
    assert applied == [("github", str(comment["id"]), "allowed_once")]
    return comment


# Delivery: the decision comment ---------------------------------------------------


@pytest.mark.parametrize(
    ("required", "question", "why"),
    [
        (AutonomyLevel.AUTONOMOUS, "at Autonomous",
         "Why: this repair is shared_contract, above this workflow's level (Trusted)."),
        ("unknown", "of unknown scope",
         "Why: the scope of this repair could not be classified, and unknown scope always asks."),
    ],
)
def test_outstanding_decision_has_terse_prompt_and_collapsed_evidence(
    required: Any, question: str, why: str
) -> None:
    view = SimpleNamespace(
        reference="D-12345678v1", category="shared_contract", required_level=required,
        effective=SimpleNamespace(level=AutonomyLevel.TRUSTED, source="override"),
        evidence=("Evidence from the change",), offered=("once", "always"), outstanding=True,
        state=fd.OUTSTANDING,
    )
    body = fdg.render_decision(view)
    assert body.splitlines()[0] == (
        f"**Curie needs one call (D-12345678v1): allow this repair {question}?**"
    )
    assert why in body
    before, details = body.split("<details><summary>Details</summary>", 1)
    assert "allow once D-12345678v1 level" in before
    assert "Evidence from the change" in details


def test_decision_comment_offers_both_replies_and_mentions_no_one(site: Site) -> None:
    job, view = _decided(site, 7001)

    (posted,) = _decision_comments(site, job, view)
    body = fdg.render_decision(view)
    assert posted["body"] == GitHubMarkedComments.embed(fdg.decision_marker(view.id), body)
    assert posted["user"] == APP_BOT_USER
    ref = view.reference
    assert ref == f"D-{view.id.hex[:8]}v1"
    assert f"`allow once {ref} level 4`" in body
    assert f"`always allow {ref} level 4`" in body
    assert f"level 4 ({LEVELS[4].name}): {LEVELS[4].description}" in body
    assert "shared_contract" in body and "level 4 (Autonomous)" in body
    # The workflow's effective level is the pilot override, set explicitly.
    assert "currently runs at level 3 (Trusted), set explicitly for this workflow" in body
    assert "Anyone who may start factory work on this repository can answer." in body
    # Model evidence is inert: no live mention, no marker, no code fence.
    assert "@platform-team" not in body and "@​platform-team" in body
    assert "<!--" not in body and "```" not in body
    assert "@" not in body.replace("@​", "")
    row = _decision(view)
    assert (row["github_comment_state"], row["github_comment_id"]) == ("posted", str(posted["id"]))
    assert row["github_body_sha256"] == hashlib.sha256(body.encode()).hexdigest()

    # Delivered again with nothing changed, it is current and writes nothing.
    assert _publish(site, view) == "current"
    _poll(site)
    assert _decision_comments(site, job, view) == [posted]


@pytest.mark.parametrize(
    "mode", ["removed", "replaced", "moved_address", "moved_kind", "unchanged"]
)
def test_reconciliation_closes_question_after_binding_removal(
    site: Site, monkeypatch: pytest.MonkeyPatch, mode: str
) -> None:
    number = 7020
    job, view = _decided(site, number)
    tr._exec(
        """
        INSERT INTO curie.factory_scheduled_items (
            id, code_host_kind, code_host_host, repository_project_id, repository_path,
            work_item_key, generation, agent_id, binding_id, request_id, policy_level,
            policy_version, policy_source, wrapper_workflow_id, wrapper_run_id, wrapper_attempt,
            cron, target_ref, child_workflow_id, child_run_id, child_attempt, job, assertion,
            head_sha, failed_head_sha, failed_at, issue_number, work_item_id
        )
        SELECT gen_random_uuid(), 'github', :host, :scope, :repo, 'fixture-scheduled', 1,
            binding.agent_id, binding.id, :request, 2, 1, 'default', :workflow, 1, 1,
            '0 3 * * *', 'main', 77, 2, 1, 'test', 'shared contract holds', :sha, :sha,
            now(), :number, :work_item
        FROM curie.agent_channels AS binding
        WHERE binding.agent_id = :agent AND binding.kind = 'github' AND binding.address = :repo
        """,
        {
            "host": site.workflow.repository.host,
            "scope": str(REPO_ID),
            "repo": REPO,
            "request": job.request_id,
            "workflow": WORKFLOW_ID,
            "sha": BASE,
            "number": number,
            "work_item": job.work_item_id,
            "agent": site.agent_id,
        },
    )
    monkeypatch.setattr(
        fd, "governed_work_items", lambda _settings: fd.ScheduledGovernedWorkItems()
    )

    async def delivery_tick() -> None:
        await fdg.deliver_owed_decisions(site.sessions, get_settings(), site.http)

    site.call(delivery_tick)
    [initial] = _decision_comments(site, job, view)
    assert _decision(view)["state"] == "outstanding"
    assert _once(view) in initial["body"]

    where = "WHERE agent_id = :agent AND kind = 'github'"
    if mode in ("removed", "replaced"):
        tr._exec(f"DELETE FROM curie.agent_channels {where}", {"agent": site.agent_id})
    elif mode == "moved_address":
        # What PATCH /agents/{agent_id}/channels does: the id stays.
        tr._exec(
            f"UPDATE curie.agent_channels SET address = 'other/repo', "
            f"generation = generation + 1 {where}",
            {"agent": site.agent_id},
        )
    elif mode == "moved_kind":
        tr._exec(
            f"UPDATE curie.agent_channels SET kind = 'gitlab', generation = generation + 1 {where}",
            {"agent": site.agent_id},
        )
    if mode == "replaced":
        tr._exec(
            "INSERT INTO curie.agent_channels (id, agent_id, kind, address) "
            "VALUES (gen_random_uuid(), :agent, 'github', :repo)",
            {"agent": site.agent_id, "repo": REPO},
        )

    site.call(delivery_tick)
    if mode == "unchanged":
        assert _decision(view)["state"] == "outstanding"
        return
    closed = _decision(view)
    assert closed["state"] == "binding_removed"
    assert closed["resolved_at"] is not None and closed["continuation_request_id"] is None
    [updated] = _decision_comments(site, job, view)
    assert updated["id"] == initial["id"]
    assert "repository binding was removed" in updated["body"]
    assert _once(view) not in updated["body"]
    site.call(delivery_tick)
    assert _decision(view)["resolved_at"] == closed["resolved_at"]

    policy = _override(site)
    answer = site.github.add_comment(number, _always(view), user=MAINTAINER)
    response = _deliver(site, "webhook", answer, number)
    assert _code(response) == fdg.CLOSED
    assert _requests(job) == [job.request_id]
    assert _receipts(view) == []
    assert _override(site) == policy


def test_unknown_scope_offers_only_allow_once(site: Site) -> None:
    job, view = _decided(site, 7002, UNKNOWN)

    (posted,) = _decision_comments(site, job, view)
    assert f"`allow once {view.reference} level unknown`" in posted["body"]
    assert "always allow" not in posted["body"]
    assert "unknown scope" in posted["body"]


def test_failed_post_is_delivered_by_the_next_poll_pass(site: Site) -> None:
    job = _scheduled(site, 7003)
    view = _propose(site, job, SHARED)
    site.faults.create = 1

    assert _publish(site, view) == "deferred"
    assert _decision_comments(site, job, view) == []
    assert _decision(view)["github_comment_state"] == "pending"

    _poll(site)

    (posted,) = _decision_comments(site, job, view)
    row = _decision(view)
    assert (row["github_comment_state"], row["github_comment_id"]) == ("posted", str(posted["id"]))


def test_post_accepted_but_answer_lost_leaves_one_comment(site: Site) -> None:
    job = _scheduled(site, 7004)
    view = _propose(site, job, SHARED)
    # GitHub stores the comment, then the answer is lost (a 502 after the write).
    site.github.store_then_fail = 502

    assert _publish(site, view) == "deferred"
    (stored,) = _decision_comments(site, job, view)
    assert _decision(view)["github_comment_state"] == "pending"

    _poll(site)
    _poll(site)

    assert _decision_comments(site, job, view) == [stored]
    row = _decision(view)
    assert (row["github_comment_state"], row["github_comment_id"]) == ("posted", str(stored["id"]))


def test_overlapping_initial_delivery_and_poll_post_once(site: Site) -> None:
    job = _scheduled(site, 7005)
    view = _propose(site, job, SHARED)
    overlapped: list[bool] = []

    async def poll_pass_meanwhile() -> None:
        # The poll pass runs while the first sender's create is in flight and
        # GitHub has not stored it yet: its marker scan would find nothing.
        await poll_once(site.sessions, get_settings(), site.http)
        overlapped.append(True)

    site.faults.during_create = poll_pass_meanwhile

    assert _publish(site, view) == "posted"

    assert overlapped == [True]
    (posted,) = _decision_comments(site, job, view)
    assert _decision(view)["github_comment_id"] == str(posted["id"])


def test_a_resolution_during_the_post_leaves_the_comment_owed(site: Site) -> None:
    job = _scheduled(site, 7006)
    view = _propose(site, job, SHARED)

    async def resolve_meanwhile() -> None:
        # The comment is being created from the outstanding view when the
        # decision is answered elsewhere: the body sent is already out of date.
        applied = await fd.apply_decision(
            site.sessions,
            Decision(
                work_item_id=view.work_item_id,
                question_id=view.id,
                question_version=view.question_version,
                choice="once",
                displayed_level=view.required_level,
                actor=Actor(str(WRITER["id"]), WRITER["login"]),
                receipt=DecisionReceipt(surface="console", source_id="answered-meanwhile"),
            ),
            governed=site.governed,
        )
        assert isinstance(applied.result, AllowedOnce)

    site.faults.during_create = resolve_meanwhile

    assert _publish(site, view) == "busy"
    row = _decision(view)
    assert (row["state"], row["github_comment_state"]) == ("allowed_once", "pending")

    # Liveness: the next pass edits the same comment to the resolution and records it.
    assert _publish(site, view) == "posted"
    (comment,) = _decision_comments(site, job, view)
    row = _decision(view)
    assert (row["github_comment_state"], row["github_comment_id"]) == ("posted", str(comment["id"]))
    assert _publish(site, view) == "current"


def test_a_reused_repository_name_gets_no_decision_comment(
    site: Site, caplog: pytest.LogCaptureFixture
) -> None:
    """The stored path is posted to only while it still names the bound
    repository. A repository renamed away and its old name reused by another
    one receives nothing; the decision stays owed. Once the name answers the
    bound id again, the comment is delivered (as every posted case above)."""

    job = _scheduled(site, 7007)
    view = _propose(site, job, SHARED)
    bound = site.handle
    reads: list[str] = []

    async def reused(request: httpx.Request) -> httpx.Response:
        # https://docs.github.com/en/rest/repos/repos#get-a-repository
        if request.method == "GET" and request.url.path == f"/repos/{REPO}":
            reads.append(request.url.path)
            return httpx.Response(200, json={"id": REPO_ID + 1, "full_name": REPO})
        return await bound(request)

    site.handle = reused
    with caplog.at_level(logging.INFO, logger=fdg.__name__):
        assert _publish(site, view) == "deferred"
    assert reads == [f"/repos/{REPO}"]
    assert site.github.on_issue(job.number) == []
    row = _decision(view)
    assert (row["github_comment_state"], row["github_comment_id"]) == ("pending", None)
    assert row["github_attempted_at"] is not None
    assert any(
        str(view.id) in record.getMessage() and "repository_not_bound" in record.getMessage()
        for record in caplog.records
    )

    site.handle = bound
    assert _publish(site, view) == "posted"
    (posted,) = _decision_comments(site, job, view)
    assert _decision(view)["github_comment_id"] == str(posted["id"])


def _deliver_owed(site: Site) -> int:
    async def go() -> int:
        return await fdg.deliver_owed_decisions(site.sessions, get_settings(), site.http)

    return int(site.call(go))


def _creates_by_issue(site: Site, failing: set[int]) -> dict[int, int]:
    """Answer every comment create on an issue in ``failing`` with a 502 and
    count the creates per issue number."""

    inner = site.handle
    creates: dict[int, int] = {}

    async def counted(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        prefix = f"/repos/{REPO}/issues/"
        if request.method == "POST" and path.startswith(prefix) and path.endswith("/comments"):
            number = int(path[len(prefix) :].split("/")[0])
            creates[number] = creates.get(number, 0) + 1
            if number in failing:
                return httpx.Response(502, json={"message": "Server Error"})
        return await inner(request)

    site.handle = counted
    return creates


def test_decisions_that_keep_failing_do_not_starve_a_later_one(site: Site) -> None:
    """The reconciler's tick takes 50 owed decisions. Fifty that always defer
    are not retried inside the retry interval, so the 51st is delivered on the
    next tick instead of waiting behind them forever."""

    numbers = list(range(7100, 7151))
    jobs = [_scheduled(site, number) for number in numbers]

    async def propose_all() -> list[fd.DecisionView]:
        effective = await PostgresPolicySettings(site.sessions).resolve(
            site.agent_id, site.workflow
        )
        views = []
        for job in jobs:
            async with site.sessions.begin() as session:
                proposed = await fd.propose_scope(
                    session,
                    request_id=job.request_id,
                    item=site.governed.items[job.work_item_id],
                    classification=SHARED,
                    effective=effective,
                    patch=PATCH,
                    base_sha=BASE,
                )
            assert isinstance(proposed, fd.DecisionPending), proposed
            views.append(proposed.view)
        return views

    views = site.call(propose_all)
    failing = set(numbers[:50])
    creates = _creates_by_issue(site, failing)

    assert _deliver_owed(site) == 0
    assert creates == dict.fromkeys(numbers[:50], 1)
    assert _deliver_owed(site) == 1
    assert creates == {**dict.fromkeys(numbers[:50], 1), numbers[50]: 1}
    assert len(_decision_comments(site, jobs[50], views[50])) == 1
    assert _decision(views[50])["github_comment_state"] == "posted"
    assert all(_decision(view)["github_comment_state"] == "pending" for view in views[:50])


def test_a_deferred_decision_is_retried_only_after_the_retry_interval(site: Site) -> None:
    job = _scheduled(site, 7008)
    view = _propose(site, job, SHARED)
    bound = site.handle
    creates = _creates_by_issue(site, {job.number})

    assert _deliver_owed(site) == 0
    assert creates == {job.number: 1}
    attempted = _decision(view)["github_attempted_at"]
    assert attempted is not None

    # Inside the interval the tick does not try it again.
    assert _deliver_owed(site) == 0
    assert creates == {job.number: 1}

    # Past the interval it does; GitHub now takes the comment.
    tr._exec(
        "UPDATE curie.factory_work_item_decisions "
        "SET github_attempted_at = github_attempted_at - make_interval(secs => :back) "
        "WHERE id = :id",
        {"id": view.id, "back": fd.GITHUB_RETRY_INTERVAL.total_seconds() + 1},
    )
    site.handle = bound
    assert _deliver_owed(site) == 1
    (posted,) = _decision_comments(site, job, view)
    row = _decision(view)
    assert (row["github_comment_state"], row["github_comment_id"]) == ("posted", str(posted["id"]))


# Replies: applied --------------------------------------------------------------------


@pytest.mark.parametrize("path", PATHS)
def test_allow_once_by_a_write_collaborator_applies(site: Site, path: str) -> None:
    job, view = _decided(site, 7010 if path == "webhook" else 7011)
    (offer,) = _decision_comments(site, job, view)
    policy_before = _override(site)

    comment = _applies_once(site, path, job, view)

    row = _decision(view)
    assert (row["state"], row["choice"], row["actor_id"], row["actor_login"]) == (
        "allowed_once",
        "once",
        str(WRITER["id"]),
        WRITER["login"],
    )
    assert (row["surface"], row["source_id"]) == ("github", str(comment["id"]))
    assert _override(site) == policy_before
    # The same decision comment now shows the outcome and who decided.
    (resolved,) = _decision_comments(site, job, view)
    assert resolved["id"] == offer["id"]
    assert f"resolved: allowed once by {WRITER['login']}" in resolved["body"]
    assert "allow once D-" not in resolved["body"]
    (ack,) = _ack(site, job, comment)
    assert f"Decision {view.reference} recorded: allowed once by writer-user" in ack["body"]
    assert "@" not in ack["body"]


def test_always_allow_by_a_maintainer_sets_the_workflow_level(site: Site) -> None:
    job, view = _decided(site, 7012)

    comment = site.github.add_comment(job.number, _always(view), user=MAINTAINER)
    response = _deliver(site, "webhook", comment, job.number)

    assert _status(response) == fdg.ALLOWED_ALWAYS_STATUS
    assert _override(site) == {
        "override_level": 4,
        "updated_by_id": str(MAINTAINER["id"]),
        "updated_by_login": MAINTAINER["login"],
    }
    assert _requests(job) == [job.request_id, fd.continuation_request_id(view.id)]
    (resolved,) = _decision_comments(site, job, view)
    assert f"always allowed by {MAINTAINER['login']}" in resolved["body"]
    assert "now runs at level 4 (Autonomous)" in resolved["body"]
    (ack,) = _ack(site, job, comment)
    assert "This workflow now runs at level 4 (Autonomous)." in ack["body"]


# Replies: refused, the decision stays open ---------------------------------------------

AUTHOR_REFUSALS: dict[str, tuple[dict[str, Any], dict[str, Any] | None, str]] = {
    "read_collaborator": (READER, None, fdg.NOT_ELIGIBLE),
    "bot": (HELPER_BOT, None, fdg.FROM_BOT),
    "factory_app": (APP_BOT_USER, OWN_APP, fdg.FROM_BOT),
    "own_app_user": (WRITER, OWN_APP, fdg.FROM_BOT),
}


@pytest.mark.parametrize("case", sorted(AUTHOR_REFUSALS))
@pytest.mark.parametrize("path", PATHS)
def test_refused_author_writes_nothing(
    site: Site, caplog: pytest.LogCaptureFixture, path: str, case: str
) -> None:
    caplog.set_level(logging.INFO)
    number = 7020 + sorted(AUTHOR_REFUSALS).index(case) * 2 + (0 if path == "webhook" else 1)
    job, view = _decided(site, number)
    user, app, reason = AUTHOR_REFUSALS[case]
    before = _decision(view)

    refused = site.github.add_comment(number, _once(view), user=user, app=app)
    response = _deliver(site, path, refused, number)

    if response is not None:
        assert _code(response) == reason, response.text
    assert _refusals(caplog, refused) == {reason}
    assert _decision(view) == before
    assert _receipts(view) == []
    assert _requests(job) == [job.request_id]
    # Only a person is answered; a bot or the App itself is not.
    assert len(_ack(site, job, refused)) == (1 if reason == fdg.NOT_ELIGIBLE else 0)
    # The decision is still open to someone who may start factory work.
    _applies_once(site, path, job, view)


COMMENT_REFUSALS = ("edited", "deleted", "author_changed")


@pytest.mark.parametrize("case", COMMENT_REFUSALS)
def test_webhook_refuses_a_comment_github_no_longer_shows_as_sent(
    site: Site, caplog: pytest.LogCaptureFixture, case: str
) -> None:
    caplog.set_level(logging.INFO)
    job, view = _decided(site, 7040 + COMMENT_REFUSALS.index(case))
    if case == "author_changed":
        # The payload says a writer sent it; GitHub says another account wrote it.
        comment = site.github.add_comment(job.number, _once(view), user=MAINTAINER)
        claimed: dict[str, Any] = {"user": dict(WRITER)}
        reason = fdg.COMMENT_CHANGED
    else:
        comment = dict(site.github.add_comment(job.number, _once(view), user=WRITER))
        claimed = {}
        if case == "edited":
            site.github.tick()
            site.github.edit_comment(comment["id"], _always(view))
            reason = fdg.COMMENT_CHANGED
        else:
            del site.github.stored[comment["id"]]
            reason = fdg.COMMENT_UNAVAILABLE

    response = _deliver(site, "webhook", comment, job.number, claimed=claimed)

    assert _code(response) == reason
    assert _refusals(caplog, comment) == {reason}
    assert _decision(view)["state"] == "outstanding" and _receipts(view) == []
    assert _requests(job) == [job.request_id]
    _applies_once(site, "webhook", job, view)


def test_poll_refuses_an_edited_reply(site: Site, caplog: pytest.LogCaptureFixture) -> None:
    caplog.set_level(logging.INFO)
    job, view = _decided(site, 7045)
    draft = site.github.add_comment(job.number, "Looking at this now.", user=WRITER)
    site.github.tick()
    site.github.edit_comment(draft["id"], _once(view))

    _poll(site)

    assert _refusals(caplog, draft) == {fdg.COMMENT_CHANGED}
    assert _decision(view)["state"] == "outstanding" and _receipts(view) == []
    site.github.tick()
    _applies_once(site, "poll", job, view)


def test_stale_reference_and_wrong_level_change_nothing(
    site: Site, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.INFO)
    job, view = _decided(site, 7050)
    old = f"allow once D-{view.id.hex[:8]}v9 level 4"
    stale = site.github.add_comment(job.number, old, user=WRITER)
    wrong = site.github.add_comment(job.number, _once(view, level="3"), user=WRITER)
    always_wrong = site.github.add_comment(job.number, _always(view, level="3"), user=WRITER)

    assert _code(_deliver(site, "webhook", stale, job.number)) == fdg.STALE
    assert _code(_deliver(site, "webhook", wrong, job.number)) == fdg.STALE
    assert _code(_deliver(site, "webhook", always_wrong, job.number)) == fdg.STALE

    row = _decision(view)
    assert (row["state"], row["question_version"]) == ("outstanding", 1)
    assert [outcome for _, _, outcome in _receipts(view)] == ["stale", "stale", "stale"]
    assert _requests(job) == [job.request_id]
    (ack,) = _ack(site, job, stale)
    assert f"current decision is {view.reference} at level 4" in ack["body"]
    _applies_once(site, "webhook", job, view)


def test_always_on_an_unknown_scope_offer_changes_nothing(site: Site) -> None:
    job, view = _decided(site, 7051, UNKNOWN)
    comment = site.github.add_comment(
        job.number, f"always allow {view.reference} level 4", user=WRITER
    )

    # The offer shows unknown scope, so a level 4 reply names the wrong level.
    assert _code(_deliver(site, "webhook", comment, job.number)) == fdg.STALE
    assert _decision(view)["state"] == "outstanding"

    once = site.github.add_comment(job.number, _once(view, level="unknown"), user=WRITER)
    assert _status(_deliver(site, "webhook", once, job.number)) == fdg.ALLOWED_ONCE_STATUS
    assert _override(site)["override_level"] == 3


# Durability: provider failures and repeated delivery -------------------------------


def test_permission_read_failure_leaves_it_pending_and_a_later_poll_applies_once(
    site: Site,
) -> None:
    job, view = _decided(site, 7060)
    comment = site.github.add_comment(job.number, _once(view), user=WRITER)
    site.faults.permission = 1

    response = _deliver(site, "webhook", comment, job.number)

    assert response is not None and response.status_code == 503, response.text
    assert _decision(view)["state"] == "outstanding" and _receipts(view) == []
    assert _requests(job) == [job.request_id]

    _poll(site)
    _poll(site)

    assert _requests(job) == [job.request_id, fd.continuation_request_id(view.id)]
    assert _receipts(view) == [("github", str(comment["id"]), "allowed_once")]
    assert len(_ack(site, job, comment)) == 1


def test_poll_keeps_a_reply_it_cannot_decide_yet(site: Site) -> None:
    job, view = _decided(site, 7061)
    comment = site.github.add_comment(job.number, _once(view), user=WRITER)
    site.faults.permission = 1

    _poll(site)

    assert _decision(view)["state"] == "outstanding" and _receipts(view) == []
    keys = _rows(
        "SELECT etags FROM curie.factory_poll_cursors WHERE tracker_scope_id = :scope",
        {"scope": str(REPO_ID)},
    )
    assert any(f"answer-retry:{comment['id']}" in row["etags"] for row in keys)

    _poll(site)

    assert _requests(job) == [job.request_id, fd.continuation_request_id(view.id)]
    assert _receipts(view) == [("github", str(comment["id"]), "allowed_once")]


@pytest.mark.parametrize("first", PATHS)
def test_one_reply_by_both_doors_applies_once(site: Site, first: str) -> None:
    job, view = _decided(site, 7062 if first == "webhook" else 7063)

    comment = _applies_once(site, first, job, view)
    second = _deliver(site, "poll" if first == "webhook" else "webhook", comment, job.number)

    if second is not None:
        assert _status(second) == "factory_duplicate"
    assert _requests(job) == [job.request_id, fd.continuation_request_id(view.id)]
    assert _receipts(view) == [("github", str(comment["id"]), "allowed_once")]
    assert len(_ack(site, job, comment)) == 1
    assert len(_decision_comments(site, job, view)) == 1


def test_a_later_reply_sees_the_recorded_outcome(site: Site) -> None:
    job, view = _decided(site, 7064)
    first = _applies_once(site, "webhook", job, view)

    later = site.github.add_comment(job.number, _always(view), user=MAINTAINER)
    assert _code(_deliver(site, "webhook", later, job.number)) == fdg.SUPERSEDED

    assert _receipts(view) == [
        ("github", str(first["id"]), "allowed_once"),
        ("github", str(later["id"]), "superseded"),
    ]
    assert _override(site)["override_level"] == 3
    (ack,) = _ack(site, job, later)
    assert "already decided (allowed once by writer-user)" in ack["body"]


# Liveness: other comments keep today's rules -----------------------------------------


@pytest.mark.parametrize("path", PATHS)
def test_plain_comment_on_a_label_less_decision_issue_is_refused_as_before(
    site: Site, caplog: pytest.LogCaptureFixture, path: str
) -> None:
    caplog.set_level(logging.INFO)
    job, view = _decided(site, 7070 if path == "webhook" else 7071)
    plain = site.github.add_comment(job.number, "Thanks, looking.", user=WRITER)

    response = _deliver(site, path, plain, job.number)

    if response is not None:
        assert _code(response) == "ordinary_comment", response.text
    assert _refusals(caplog, plain) == set()
    assert _decision(view)["state"] == "outstanding" and _receipts(view) == []
    assert _requests(job) == [job.request_id]
    assert _ack(site, job, plain) == []


@pytest.mark.parametrize("path", PATHS)
def test_plain_answer_on_a_label_less_question_issue_is_refused_as_before(
    site: Site, caplog: pytest.LogCaptureFixture, path: str
) -> None:
    caplog.set_level(logging.INFO)
    job, view = _decided(site, 7072 if path == "webhook" else 7073)
    # A question round is open on the same WorkItem, its comment already posted.
    asked = site.github.add_comment(job.number, "Which table?", user=APP_BOT_USER, app=OWN_APP)
    site.github.tick()
    tr._exec(
        "INSERT INTO curie.factory_question_rounds "
        "(work_item_id, rounds_used, state, asking_request_id, comment_id, body_sha256, "
        "answer_after) VALUES (:item, 1, 'outstanding', :request, :comment, :digest, :after)",
        {
            "item": job.work_item_id,
            "request": job.request_id,
            "comment": str(asked["id"]),
            "digest": "0" * 64,
            "after": datetime.now(UTC) - timedelta(minutes=1),
        },
    )
    plain = site.github.add_comment(job.number, "Replace the rows.", user=WRITER)

    response = _deliver(site, path, plain, job.number)

    if response is not None:
        assert _code(response) == "trigger_label_absent", response.text
    assert "trigger_label_absent" in {
        str(record.args[0])
        for record in caplog.records
        if record.getMessage().startswith("factory answer refused")
        and isinstance(record.args, tuple)
        and record.args[2] == plain["id"]
    }
    assert _decision(view)["state"] == "outstanding" and _receipts(view) == []
    assert _requests(job) == [job.request_id]


@pytest.mark.parametrize("path", PATHS)
def test_reply_on_an_issue_without_a_decision_keeps_todays_rules(
    site: Site, caplog: pytest.LogCaptureFixture, path: str
) -> None:
    caplog.set_level(logging.INFO)
    job = _scheduled(site, 7074 if path == "webhook" else 7075)
    comment = site.github.add_comment(
        job.number, f"allow once D-{uuid.uuid4().hex[:8]}v1 level 4", user=WRITER
    )

    response = _deliver(site, path, comment, job.number)

    if response is not None:
        assert _code(response) == "ordinary_comment", response.text
    assert _refusals(caplog, comment) == set()
    assert _requests(job) == [job.request_id]
    assert _ack(site, job, comment) == []
