"""Factory work-item decisions: the policy stop, the record and the one apply (ADR 0299).

Real Postgres, no app. Each case stores a factory agent, a GitHub work item
on the fixture repository and its running request as the dispatch path leaves
them, configures the fixture forges binding, enrolls the pilot workflow of the
work item's repository in the factory's autonomy policy, and governs the work
item through the in-memory port. The core functions run on their own loop and
engine; outcomes are read back from the tables.
"""

from __future__ import annotations

import asyncio
import concurrent.futures
import dataclasses
import sys
import time
import uuid
from collections.abc import Iterator
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import httpx
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent))

import factory_run_support as tr
import personal_enrollment_support as enrollment
from curie_api import factory_decisions as fd
from curie_api import workitem_dispatch
from curie_api.config import get_settings
from curie_api.crud.channels import _pair_lock_keys
from curie_api.factory_autonomy import (
    AllowedOnce,
    AlwaysAllowed,
    AutonomyLevel,
    BoundWorkflow,
    Decision,
    DecisionReceipt,
    DecisionRefused,
    DecisionStale,
    DecisionSuperseded,
    FactoryDefault,
    PolicyUpdated,
    ScopeClassification,
    WorkflowSetting,
)
from curie_api.factory_autonomy_levels import LEVELS
from curie_api.factory_autonomy_store import (
    PostgresPolicySettings,
    compare_and_set_in,
    enroll_workflow_in,
)
from curie_api.factory_scope import classify
from curie_api.forges.errors import Unavailable
from curie_api.forges.github.tracker import GitHubTracker
from curie_api.forges.memory import InMemoryTracker
from curie_api.forges.registry import forges_registry
from curie_api.forges.types import Actor, RepositoryRef, TrackerIssueRef
from curie_api.workitem_dispatch import DispatchConflict
from curie_api.workitems import lifecycle
from curie_internal.factory_scope import BoundaryCatalog, load_catalog
from forge_fakes.github import REPO, REPO_ID, factory_env, github_repository_binding
from forge_fakes.github_comments import _rows
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError, IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

ADMIN = Actor(id="platform-key", login="platform key")
ADA = Actor(id="583231", login="octocat")
GRACE = Actor(id="9919", login="grace")
BASE = "c0ffee" + "0" * 34
OTHER_BASE = "bead" + "0" * 36
WORKFLOW_ID = 7
ISSUE = 41
INSTALLATION = 202

SHARED = ScopeClassification(
    category="shared_contract",
    evidence=("services/api/contract.py: shared service contract",),
    required_level=AutonomyLevel.AUTONOMOUS,
)
STRUCTURE = ScopeClassification(
    category="service_structure",
    evidence=("services/api/handler.py: inside service api",),
    required_level=AutonomyLevel.TRUSTED,
)
UNKNOWN = ScopeClassification(
    category="unknown", evidence=("unknown: outside every service",), required_level="unknown"
)
ARCHITECTURE = ScopeClassification(
    category="architecture",
    evidence=("boundaries.toml: boundary definition changed",),
    required_level="unknown",
)


def _diff(*paths: str) -> bytes:
    return "".join(
        f"diff --git a/{path} b/{path}\n"
        "index 1111111..2222222 100644\n"
        f"--- a/{path}\n"
        f"+++ b/{path}\n"
        "@@ -1 +1 @@\n"
        "-old\n"
        "+new\n"
        for path in paths
    ).encode()


PATCH = _diff("services/api/handler.py", "services/api/contract.py")
UNPARSEABLE = b"this is not a patch\n"


@pytest.fixture
def factory_db(monkeypatch: pytest.MonkeyPatch, clean_db: None, tmp_path: Path) -> Iterator[None]:
    """The fixture forges binding (the GitHub fixture repository) on a clean database."""

    tr._exec("TRUNCATE curie.coworker_teams, curie.principals CASCADE")
    binding = github_repository_binding(repo=REPO, repo_id=REPO_ID)
    for key, value in factory_env(tmp_path, bindings=[binding]).items():
        monkeypatch.setenv(key, value)
    monkeypatch.setenv("CURIE_WORK_ITEM_WAIT_BUDGET_SECONDS", "30")
    get_settings.cache_clear()
    try:
        yield
    finally:
        get_settings.cache_clear()


@dataclass
class _Job:
    work_item_id: uuid.UUID
    request_id: uuid.UUID


@dataclass
class _Case:
    job: _Job
    factory: uuid.UUID
    workflow: BoundWorkflow
    governed: fd.InMemoryGovernedWorkItems
    item: fd.GovernedItem
    _sessions: Any = field(default=None, repr=False)

    def call(self, work: Any, *args: Any) -> Any:
        """Run ``work`` on a loop and engine of its own, with `sessions` bound to it."""

        async def go() -> Any:
            engine = create_async_engine(get_settings().database_url)
            try:
                self._sessions = async_sessionmaker(engine, expire_on_commit=False)
                return await work(*args)
            finally:
                self._sessions = None
                await engine.dispose()

        return asyncio.run(go())

    @property
    def sessions(self) -> async_sessionmaker[AsyncSession]:
        assert self._sessions is not None, "sessions exist only inside call()"
        return self._sessions  # type: ignore[no-any-return]


def _case() -> _Case:
    """A factory agent, its GitHub work item and running request, the pilot enrolled."""

    factory, work_item_id, request_id = uuid.uuid4(), uuid.uuid4(), uuid.uuid4()
    now = datetime.now(UTC)
    tr._exec(
        "INSERT INTO curie.agents (id, name) VALUES (:id, :name)",
        {"id": factory, "name": f"acme-factory-{factory.hex[:8]}"},
    )
    tr._exec(
        "INSERT INTO curie.work_items "
        "(id, tracker_kind, tracker_host, tracker_scope_id, tracker_issue_id, "
        "code_host_kind, code_host_host, repository_project_id, repository_path, "
        "code_host_installation_id, agent_id, conversation_id, next_sequence) "
        "VALUES (:id, 'github', 'github.com', :scope, :issue, 'github', 'github.com', "
        ":scope, :repo, :installation, :agent, :conversation, 2)",
        {
            "id": work_item_id,
            "scope": str(REPO_ID),
            "issue": str(ISSUE),
            "repo": REPO,
            "installation": INSTALLATION,
            "agent": factory,
            "conversation": f"decisions-{work_item_id.hex}",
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
    repository = RepositoryRef(kind="github", host="github.com", project_id=str(REPO_ID), path=REPO)
    workflow = BoundWorkflow(repository=repository, workflow_id=WORKFLOW_ID)
    item = fd.GovernedItem(
        work_item_id=work_item_id,
        factory=factory,
        workflow=workflow,
        base_sha=BASE,
        issue=TrackerIssueRef(
            kind="github", host="github.com", scope_id=str(REPO_ID), issue_id=str(ISSUE)
        ),
        repository=repository,
        installation_id=INSTALLATION,
    )
    case = _Case(
        _Job(work_item_id, request_id),
        factory,
        workflow,
        fd.InMemoryGovernedWorkItems(item),
        item,
    )
    _enroll(case, factory)
    return case


def _other_request(case: _Case) -> uuid.UUID:
    """Another request of the case's WorkItem, ended (as one that asked would be)."""

    request_id = uuid.uuid4()
    now = datetime.now(UTC)
    tr._exec(
        "WITH taken AS (UPDATE curie.work_items SET next_sequence = next_sequence + 1 "
        "WHERE id = :item RETURNING next_sequence - 1 AS sequence) "
        "INSERT INTO curie.execution_requests "
        "(id, work_item_id, sequence, status, wait_deadline, started_at, "
        "execution_deadline, terminal_at, terminal_cause, execution_attempts) "
        "SELECT :id, :item, sequence, 'completed', :wait, :started, :deadline, :ended, "
        "'completed', 1 FROM taken",
        {
            "id": request_id,
            "item": case.job.work_item_id,
            "wait": now + timedelta(minutes=5),
            "started": now - timedelta(minutes=2),
            "deadline": now + timedelta(hours=2),
            "ended": now - timedelta(minutes=1),
        },
    )
    return request_id


def _end_request(case: _Case) -> None:
    """The asking request ends on its question, as the runner leaves it."""

    tr._exec(
        "UPDATE curie.execution_requests SET status = 'completed', "
        "terminal_at = clock_timestamp(), terminal_cause = 'completed', "
        "runtime_owner = NULL, runtime_heartbeat_expires_at = NULL, "
        "version = version + 1 WHERE id = :id",
        {"id": case.job.request_id},
    )


def _publish(case: _Case, request_id: uuid.UUID) -> uuid.UUID:
    """A publication of ``request_id``, committed as publication creation leaves it."""

    publication_id, approval_id = uuid.uuid4(), uuid.uuid4()
    version_id, deployment_id = uuid.uuid4(), uuid.uuid4()
    conversation = f"decisions-{case.job.work_item_id.hex}"
    tr._exec(
        "INSERT INTO curie.agent_versions (id, agent_id, version_label, created_by) "
        "VALUES (:id, :agent, 'v1', 'fixture')",
        {"id": version_id, "agent": case.factory},
    )
    tr._exec(
        "INSERT INTO curie.deployments (id, agent_id, version_id, environment, status) "
        "VALUES (:id, :agent, :version, CAST('dev' AS curie.environment), 'active')",
        {"id": deployment_id, "agent": case.factory, "version": version_id},
    )
    tr._exec(
        "INSERT INTO curie.approvals "
        "(id, agent_id, conversation_id, author, summary, reply_kind, reply_channel, "
        "dedupe_key, status, purpose) VALUES (:id, :agent, :conversation, 'U0REQUEST1', "
        "'Publish repository changes', 'github', :repo, :dedupe, 'approved', 'publication')",
        {
            "id": approval_id,
            "agent": case.factory,
            "conversation": conversation,
            "repo": REPO,
            "dedupe": f"decisions-{publication_id.hex}",
        },
    )
    tr._exec(
        "INSERT INTO curie.publications "
        "(id, approval_id, deployment_id, workspace_conversation_id, execution_request_id, "
        "revision_number, repo_full_name, status, base_sha, changed_paths, title, body, "
        "reply_kind, reply_channel, terminal_at) "
        "VALUES (:id, :approval, :deployment, :conversation, :request, 1, :repo, "
        "'succeeded', :base, CAST('[\"services/api/handler.py\"]' AS jsonb), "
        "'Repair', 'Approved platform publication.', 'github', :repo, clock_timestamp())",
        {
            "id": publication_id,
            "approval": approval_id,
            "deployment": deployment_id,
            "conversation": conversation,
            "request": request_id,
            "repo": REPO,
            "base": BASE,
        },
    )
    return publication_id


def _enroll(case: _Case, factory: uuid.UUID) -> None:
    async def go() -> None:
        async with case.sessions.begin() as session:
            forges = forges_registry(get_settings()).config
            await enroll_workflow_in(session, factory, case.workflow, ADMIN, forges)

    case.call(go)


def _second_factory(case: _Case) -> uuid.UUID:
    """Another factory with the same workflow enrolled: an unrelated policy."""

    agent_id = uuid.uuid4()
    tr._exec(
        "INSERT INTO curie.agents (id, name) VALUES (:id, :name)",
        {"id": agent_id, "name": f"other-factory-{agent_id.hex[:8]}"},
    )
    _enroll(case, agent_id)
    return agent_id


def _effective(case: _Case) -> Any:
    async def go() -> Any:
        return await PostgresPolicySettings(case.sessions).resolve(case.factory, case.workflow)

    return case.call(go)


def _propose(
    case: _Case,
    classification: ScopeClassification,
    patch: bytes = PATCH,
    *,
    request_id: uuid.UUID | None = None,
    base_sha: str = BASE,
) -> fd.Proceed | fd.DecisionPending:
    effective = _effective(case)

    async def go() -> fd.Proceed | fd.DecisionPending:
        async with case.sessions.begin() as session:
            return await fd.propose_scope(
                session,
                request_id=request_id or case.job.request_id,
                item=case.item,
                classification=classification,
                effective=effective,
                patch=patch,
                base_sha=base_sha,
            )

    return case.call(go)


def _pending(case: _Case, classification: ScopeClassification = SHARED, **kw: Any) -> Any:
    proposed = _propose(case, classification, **kw)
    assert isinstance(proposed, fd.DecisionPending), proposed
    return proposed.view


def _decision(
    view: fd.DecisionView,
    choice: str = "once",
    *,
    source: str = "9001",
    surface: str = "github",
    actor: Actor = ADA,
    version: int | None = None,
    level: Any = None,
) -> Decision:
    return Decision(
        work_item_id=view.work_item_id,
        question_id=view.id,
        question_version=view.question_version if version is None else version,
        choice=choice,  # type: ignore[arg-type]
        displayed_level=view.required_level if level is None else level,
        actor=actor,
        receipt=DecisionReceipt(surface=surface, source_id=source),  # type: ignore[arg-type]
    )


def _apply(case: _Case, decision: Decision, **kw: Any) -> fd.ApplyOutcome:
    async def go() -> fd.ApplyOutcome:
        return await fd.apply_decision(case.sessions, decision, governed=case.governed, **kw)

    return case.call(go)


def _row(view: fd.DecisionView) -> dict[str, Any]:
    (row,) = _rows(
        "SELECT * FROM curie.factory_work_item_decisions WHERE id = :id", {"id": view.id}
    )
    return dict(row)


def _decisions(case: _Case) -> list[dict[str, Any]]:
    return _rows(
        "SELECT * FROM curie.factory_work_item_decisions WHERE work_item_id = :id "
        "ORDER BY created_at",
        {"id": case.job.work_item_id},
    )


def _requests(case: _Case) -> list[dict[str, Any]]:
    return _rows(
        "SELECT id, status FROM curie.execution_requests WHERE work_item_id = :id "
        "ORDER BY sequence",
        {"id": case.job.work_item_id},
    )


def _receipts(view: fd.DecisionView) -> list[dict[str, Any]]:
    return _rows(
        "SELECT surface, source_id, outcome, question_version, required_level "
        "FROM curie.factory_work_item_decision_receipts WHERE decision_id = :id "
        "ORDER BY created_at, source_id",
        {"id": view.id},
    )


def _policy(factory: uuid.UUID) -> tuple[Any, ...]:
    """Every stored column of the factory's co-worker team policy rows."""

    assert (
        _rows("SELECT * FROM curie.factory_autonomy_policies WHERE agent_id = :id", {"id": factory})
        == []
    )
    assert (
        _rows(
            "SELECT * FROM curie.factory_autonomy_workflows WHERE agent_id = :id", {"id": factory}
        )
        == []
    )
    teams = _rows(
        "SELECT t.* FROM curie.coworker_teams t "
        "JOIN curie.coworker_team_members m ON m.team_id = t.id "
        "WHERE m.agent_id = :id ORDER BY t.id",
        {"id": factory},
    )
    work_types = _rows(
        "SELECT wt.id, wt.slug, wt.autonomy_override, wt.updated_by_id, wt.updated_by_login, "
        "tr.trigger_kind, tr.workflow_id, tr.enabled "
        "FROM curie.coworker_work_types wt "
        "JOIN curie.coworker_team_members m ON m.team_id = wt.team_id "
        "LEFT JOIN curie.coworker_work_type_triggers tr ON tr.work_type_id = wt.id "
        "WHERE m.agent_id = :id ORDER BY wt.slug, tr.trigger_kind, tr.workflow_id",
        {"id": factory},
    )
    return tuple(tuple(row.items()) for row in teams + work_types)


def _snapshot(case: _Case) -> tuple[Any, ...]:
    return (
        _decisions(case),
        _requests(case),
        _rows("SELECT * FROM curie.factory_work_item_decision_receipts ORDER BY source_id"),
        _policy(case.factory),
    )


def _set_policy(case: _Case, change: FactoryDefault | WorkflowSetting) -> int:
    version = _effective_version(case)

    async def go() -> int:
        async with case.sessions.begin() as session:
            changed = await compare_and_set_in(session, case.factory, change, version, ADMIN)
            assert isinstance(changed, PolicyUpdated), changed
            return changed.version

    return int(case.call(go))


def _effective_version(case: _Case) -> int:
    (row,) = _rows(
        "SELECT t.policy_version AS version FROM curie.coworker_teams t "
        "JOIN curie.coworker_team_members m ON m.team_id = t.id WHERE m.agent_id = :id",
        {"id": case.factory},
    )
    return int(row["version"])


# The policy stop ----------------------------------------------------------------


def test_policy_stop_above_the_level_records_exactly_one_outstanding_decision(
    factory_db: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    case = _case()
    effective = _effective(case)
    assert effective.level == AutonomyLevel.TRUSTED  # the pilot override
    view = _pending(case, SHARED)
    row = _row(view)
    assert row | {"id": None, "created_at": None, "updated_at": None} == {
        "id": None,
        "created_at": None,
        "updated_at": None,
        "work_item_id": case.job.work_item_id,
        "agent_id": case.factory,
        "asking_request_id": case.job.request_id,
        "repo_kind": case.workflow.repository.kind,
        "repo_host": case.workflow.repository.host,
        "repo_project_id": case.workflow.repository.project_id,
        "repo_path": case.workflow.repository.path,
        "workflow_id": WORKFLOW_ID,
        "base_sha": BASE,
        "approved_paths": ["services/api/contract.py", "services/api/handler.py"],
        "paths_known": True,
        "patch_sha256": fd.patch_sha256(PATCH),
        "category": "shared_contract",
        "evidence": list(SHARED.evidence),
        "required_level": 4,
        "offered_always": True,
        "effective_level": 3,
        "effective_source": "override",
        "offered_policy_version": effective.version,
        "question_version": 1,
        "state": "outstanding",
        "choice": None,
        "actor_id": None,
        "actor_login": None,
        "surface": None,
        "source_id": None,
        "policy_version": None,
        "continuation_request_id": None,
        "resolved_at": None,
        "github_comment_id": None,
        "github_comment_state": "pending",
        "github_body_sha256": None,
        "github_attempted_at": None,
    }
    assert view.reference == f"D-{view.id.hex[:8]}v1"
    assert view.offered == ("once", "always")
    assert view.permitted_by(AutonomyLevel.AUTONOMOUS) == LEVELS[4].description

    # Idempotent per asking request, and one outstanding per work item.
    assert _pending(case, SHARED).id == view.id
    assert len(_decisions(case)) == 1

    async def reads() -> tuple[bool, bool, bool, bool, Any]:
        async with case.sessions() as session:
            return (
                await fd.has_outstanding_decision(session, case.job.work_item_id),
                await fd.outstanding_decision_asked_by(session, case.job.request_id),
                await fd.request_asked_decision(session, case.job.request_id),
                await fd.request_asked_decision(session, uuid.uuid4()),
                await fd.decision_view(session, case.job.work_item_id),
            )

    assert case.call(reads) == (True, True, True, False, view)


def test_another_request_gets_the_outstanding_decision(
    factory_db: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    case = _case()
    view = _pending(case, SHARED)
    assert _pending(case, UNKNOWN, request_id=_other_request(case)).id == view.id
    assert [row["id"] for row in _decisions(case)] == [view.id]


@pytest.mark.parametrize("classification", [UNKNOWN, ARCHITECTURE], ids=["unknown", "arch"])
def test_unknown_and_architecture_ask_and_offer_only_once(
    factory_db: None, classification: ScopeClassification
) -> None:
    case = _case()
    # Even at Autonomous, these scopes always ask.
    _set_policy(case, WorkflowSetting(workflow=case.workflow, override=AutonomyLevel.AUTONOMOUS))
    view = _pending(case, classification)
    assert view.required_level == "unknown"
    assert view.offered == ("once",)
    row = _row(view)
    assert (row["required_level"], row["offered_always"], row["effective_level"]) == (
        None,
        False,
        4,
    )


def test_an_admitted_scope_proceeds_with_no_row(
    factory_db: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    case = _case()
    proceeded = _propose(case, STRUCTURE)
    assert proceeded == fd.Proceed(reason="policy", effective=_effective(case))
    assert _decisions(case) == []


# Allow once -----------------------------------------------------------------------


def test_allow_once_resolves_writes_no_policy_and_creates_one_continuation(
    factory_db: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    case = _case()
    view = _pending(case, SHARED)
    policy_before = _policy(case.factory)
    seen: list[fd.DecisionView] = []

    async def hook(session: Any, changed: fd.DecisionView) -> None:
        seen.append(changed)

    decision = _decision(view, "once")
    applied = _apply(case, decision, on_change=[hook])
    assert applied.result == AllowedOnce(decision=decision)
    continuation = fd.continuation_request_id(view.id)
    assert [request["id"] for request in _requests(case)] == [case.job.request_id, continuation]
    row = _row(view)
    assert (row["state"], row["choice"], row["actor_id"], row["actor_login"]) == (
        "allowed_once",
        "once",
        ADA.id,
        ADA.login,
    )
    assert (row["surface"], row["source_id"], row["policy_version"]) == ("github", "9001", None)
    assert row["continuation_request_id"] == continuation and row["resolved_at"] is not None
    assert _receipts(view) == [
        {
            "surface": "github",
            "source_id": "9001",
            "outcome": "allowed_once",
            "question_version": 1,
            "required_level": 4,
        }
    ]
    assert _policy(case.factory) == policy_before
    assert [changed.state for changed in seen] == ["allowed_once"]
    assert applied.view == seen[0]

    # The continuation's scope call on the same work item is covered.
    assert _propose(case, SHARED, request_id=continuation) == fd.Proceed(
        reason="allowed_once", effective=_effective(case)
    )
    assert len(_decisions(case)) == 1


def test_the_cover_rule_binds_base_paths_category_and_level(
    factory_db: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    case = _case()
    view = _pending(case, SHARED)
    _apply(case, _decision(view, "once"))

    lower = dataclasses.replace(SHARED, required_level=AutonomyLevel.TRUSTED)
    other_category = dataclasses.replace(STRUCTURE, required_level=AutonomyLevel.AUTONOMOUS)
    cases = [
        (BASE, PATCH, SHARED, True),
        (BASE, _diff("services/api/handler.py"), SHARED, True),  # a subset
        (BASE, PATCH, lower, True),  # a lower known level
        (BASE, _diff("services/api/handler.py", "services/web/app.py"), SHARED, False),
        (OTHER_BASE, PATCH, SHARED, False),
        (BASE, PATCH, other_category, False),
        (BASE, PATCH, UNKNOWN, False),  # unknown never borrows a known approval
        (BASE, UNPARSEABLE, SHARED, False),
    ]

    async def go() -> list[bool]:
        async with case.sessions() as session:
            return [
                await fd.authorized_by_decision(
                    session, case.job.work_item_id, base, patch, classification=scope
                )
                for base, patch, scope, _ in cases
            ]

    assert case.call(go) == [expected for *_, expected in cases]
    # A scope it does not cover asks again: a new outstanding decision.
    wider = _propose(case, SHARED, _diff("services/web/app.py"), request_id=_other_request(case))
    assert isinstance(wider, fd.DecisionPending) and wider.view.id != view.id


def test_an_unparseable_patch_is_covered_only_by_identical_bytes(
    factory_db: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    case = _case()
    view = _pending(case, UNKNOWN, patch=UNPARSEABLE)
    row = _row(view)
    assert (row["paths_known"], row["approved_paths"], row["patch_sha256"]) == (
        False,
        [],
        fd.patch_sha256(UNPARSEABLE),
    )
    applied = _apply(case, _decision(view, "once", level="unknown"))
    assert isinstance(applied.result, AllowedOnce)

    async def go() -> list[bool]:
        async with case.sessions() as session:
            return [
                await fd.authorized_by_decision(
                    session, case.job.work_item_id, BASE, patch, classification=UNKNOWN
                )
                for patch in (UNPARSEABLE, UNPARSEABLE + b"x", _diff("a/b.py"))
            ]

    assert case.call(go) == [True, False, False]
    continuation = fd.continuation_request_id(view.id)
    assert isinstance(_propose(case, UNKNOWN, UNPARSEABLE, request_id=continuation), fd.Proceed)
    asked = _propose(case, UNKNOWN, UNPARSEABLE + b"x", request_id=continuation)
    assert isinstance(asked, fd.DecisionPending) and asked.view.id != view.id


def test_an_unknown_level_approval_covers_parseable_scope(
    factory_db: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    case = _case()
    first = _diff("services/api/handler.py")
    snapshot = first.replace(b"1111111..2222222", b"1" * 40 + b".." + b"2" * 40)
    wider = _diff("services/api/handler.py", "services/web/app.py")
    assert first != snapshot
    view = _pending(case, UNKNOWN, patch=first)
    assert _row(view)["paths_known"] is True
    applied = _apply(case, _decision(view, "once", level="unknown"))
    assert isinstance(applied.result, AllowedOnce)

    async def go() -> list[bool]:
        async with case.sessions() as session:
            return [
                await fd.authorized_by_decision(
                    session, case.job.work_item_id, BASE, patch, classification=scope
                )
                for patch in (first, snapshot, wider)
                for scope in (UNKNOWN, SHARED)
            ]

    # A known classification never borrows an unknown-level approval.
    assert case.call(go) == [True, False, True, False, False, False]
    continuation = fd.continuation_request_id(view.id)
    assert isinstance(_propose(case, UNKNOWN, snapshot, request_id=continuation), fd.Proceed)
    asked = _propose(case, UNKNOWN, wider, request_id=continuation)
    assert isinstance(asked, fd.DecisionPending) and asked.view.id != view.id


# Always allow --------------------------------------------------------------------


def test_always_allow_sets_only_this_workflow_to_the_required_level(
    factory_db: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    case = _case()
    other = _second_factory(case)
    other_before = _policy(other)
    view = _pending(case, SHARED)
    (default_before,) = _rows(
        "SELECT t.default_autonomy_level FROM curie.coworker_teams t "
        "JOIN curie.coworker_team_members m ON m.team_id = t.id WHERE m.agent_id = :id",
        {"id": case.factory},
    )
    version = _effective_version(case)

    decision = _decision(view, "always", actor=GRACE, surface="console", source="key-1")
    applied = _apply(case, decision)
    assert applied.result == AlwaysAllowed(decision=decision, policy_version=version + 1)
    (workflow,) = _rows(
        "SELECT wt.autonomy_override AS override_level, wt.updated_by_id, wt.updated_by_login "
        "FROM curie.coworker_work_types wt "
        "JOIN curie.coworker_work_type_triggers tr ON tr.work_type_id = wt.id "
        "JOIN curie.coworker_team_members m ON m.team_id = wt.team_id "
        "WHERE m.agent_id = :id AND tr.trigger_kind = 'ci_workflow' AND tr.enabled",
        {"id": case.factory},
    )
    assert dict(workflow) == {
        "override_level": 4,
        "updated_by_id": GRACE.id,
        "updated_by_login": GRACE.login,
    }
    (default_after,) = _rows(
        "SELECT t.default_autonomy_level FROM curie.coworker_teams t "
        "JOIN curie.coworker_team_members m ON m.team_id = t.id WHERE m.agent_id = :id",
        {"id": case.factory},
    )
    assert default_after == default_before
    assert _policy(other) == other_before
    row = _row(view)
    assert (row["state"], row["choice"], row["policy_version"]) == (
        "always_allowed",
        "always",
        version + 1,
    )
    assert [r["id"] for r in _requests(case)] == [
        case.job.request_id,
        fd.continuation_request_id(view.id),
    ]
    # The continuation's call is now admitted by the policy itself.
    assert _propose(case, SHARED, request_id=uuid.uuid4()).reason == "policy"  # type: ignore[union-attr]


@pytest.mark.parametrize("classification", [UNKNOWN, ARCHITECTURE], ids=["unknown", "arch"])
def test_always_is_refused_for_unknown_and_architecture(
    factory_db: None, classification: ScopeClassification
) -> None:
    case = _case()
    view = _pending(case, classification)
    policy_before = _policy(case.factory)
    for level in ("unknown", AutonomyLevel.AUTONOMOUS):
        applied = _apply(case, _decision(view, "always", level=level, source=f"s-{level}"))
        if level == "unknown":
            assert applied.result == DecisionRefused(reason="choice_not_offered")
        else:
            assert isinstance(applied.result, DecisionStale)
    assert _policy(case.factory) == policy_before
    assert _row(view)["state"] == "outstanding"
    assert [r["id"] for r in _requests(case)] == [case.job.request_id]
    # Liveness: allow once still resolves it.
    assert isinstance(_apply(case, _decision(view, "once", source="s-once")).result, AllowedOnce)


def test_a_newer_workflow_setting_refreshes_the_offer_then_the_new_version_applies(
    factory_db: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    case = _case()
    view = _pending(case, SHARED)
    changed = _set_policy(
        case, WorkflowSetting(workflow=case.workflow, override=AutonomyLevel.GUIDED)
    )
    policy_before = _policy(case.factory)

    stale = _apply(case, _decision(view, "always", source="first"))
    assert stale.result == DecisionStale(question_version=2, required_level=AutonomyLevel(4))
    assert _policy(case.factory) == policy_before
    row = _row(view)
    assert (row["state"], row["question_version"], row["offered_policy_version"]) == (
        "outstanding",
        2,
        changed,
    )
    assert (row["effective_level"], row["effective_source"]) == (2, "override")
    assert stale.view is not None and stale.view.reference == f"D-{view.id.hex[:8]}v2"
    assert [r["id"] for r in _requests(case)] == [case.job.request_id]

    applied = _apply(case, _decision(view, "always", source="second", version=2))
    assert isinstance(applied.result, AlwaysAllowed)
    assert applied.result.policy_version == changed + 1


def test_a_changed_default_moves_the_version_and_refreshes_too(
    factory_db: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    case = _case()
    view = _pending(case, SHARED)
    _set_policy(case, FactoryDefault(level=AutonomyLevel.SUPERVISED))
    applied = _apply(case, _decision(view, "always"))
    assert applied.result == DecisionStale(question_version=2, required_level=AutonomyLevel(4))
    # The override still decides this workflow, so its effective level is unchanged.
    assert (_row(view)["effective_level"], _row(view)["effective_source"]) == (3, "override")


def test_a_workflow_that_left_the_policy_is_not_offered_always(
    factory_db: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    case = _case()
    view = _pending(case, SHARED)
    tr._exec(
        "DELETE FROM curie.coworker_work_type_triggers "
        "WHERE team_id IN (SELECT team_id FROM curie.coworker_team_members WHERE agent_id = :id) "
        "AND trigger_kind = 'ci_workflow'",
        {"id": case.factory},
    )
    applied = _apply(case, _decision(view, "always"))
    assert applied.result == DecisionRefused(reason="choice_not_offered")
    assert _row(view)["state"] == "outstanding"
    assert [r["id"] for r in _requests(case)] == [case.job.request_id]


# Staleness, replay and supersession ---------------------------------------------


@pytest.mark.parametrize(
    "stale",
    [{"version": 2}, {"level": AutonomyLevel.TRUSTED}, {"level": "unknown"}],
    ids=["version", "level", "unknown-level"],
)
def test_a_reply_naming_another_version_or_level_is_stale_and_never_applied(
    factory_db: None, stale: dict[str, Any]
) -> None:
    case = _case()
    view = _pending(case, SHARED)
    for choice in ("once", "always"):
        applied = _apply(case, _decision(view, choice, source=f"stale-{choice}", **stale))
        assert applied.result == DecisionStale(
            question_version=1, required_level=AutonomyLevel.AUTONOMOUS
        )
    assert _row(view)["state"] == "outstanding"
    assert [r["id"] for r in _requests(case)] == [case.job.request_id]
    assert isinstance(_apply(case, _decision(view, "once", source="right")).result, AllowedOnce)


def test_a_repeated_reply_returns_its_recorded_result_and_writes_nothing(
    factory_db: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    case = _case()
    view = _pending(case, SHARED)
    first = _apply(case, _decision(view, "always"))
    assert isinstance(first.result, AlwaysAllowed)
    before = _snapshot(case)
    again = _apply(case, _decision(view, "always"))
    assert again.result == first.result
    assert _snapshot(case) == before

    stale_source = _decision(view, "once", source="old", version=7)
    superseded = _apply(case, stale_source)
    assert superseded.result == DecisionSuperseded(by=first.result)
    after = _snapshot(case)
    assert _apply(case, stale_source).result == superseded.result
    assert _snapshot(case) == after


def test_a_second_source_after_resolution_is_superseded(
    factory_db: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    case = _case()
    view = _pending(case, SHARED)
    first = _apply(case, _decision(view, "once"))
    policy = _policy(case.factory)
    second = _apply(case, _decision(view, "always", surface="slack", source="Ev01", actor=GRACE))
    assert second.result == DecisionSuperseded(by=first.result)  # type: ignore[arg-type]
    assert _policy(case.factory) == policy
    assert len(_requests(case)) == 2
    assert [r["outcome"] for r in _receipts(view)] == ["allowed_once", "superseded"]


def test_two_concurrent_answers_resolve_exactly_once(
    factory_db: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    case = _case()
    view = _pending(case, SHARED)
    version = _effective_version(case)
    held = asyncio.Event()

    async def go() -> list[fd.ApplyOutcome]:
        # A third session holds the WorkItem row until both answers wait on it.
        async with case.sessions() as blocker:
            await blocker.execute(
                text("SELECT 1 FROM curie.work_items WHERE id = :id FOR UPDATE"),
                {"id": case.job.work_item_id},
            )
            answers = [
                asyncio.ensure_future(
                    fd.apply_decision(
                        case.sessions,
                        _decision(view, "always", surface=surface, source=source, actor=actor),
                        governed=case.governed,
                    )
                )
                for surface, source, actor in (("github", "9001", ADA), ("slack", "Ev1", GRACE))
            ]
            await _waiting_on_lock(case, 2)
            held.set()
            await blocker.rollback()
        return list(await asyncio.gather(*answers))

    outcomes = case.call(go)
    assert held.is_set()
    kinds = sorted(type(outcome.result).__name__ for outcome in outcomes)
    assert kinds == ["AlwaysAllowed", "DecisionSuperseded"]
    assert len(_requests(case)) == 2
    assert _effective_version(case) == version + 1
    assert len(_receipts(view)) == 2


async def _waiting_on_lock(case: _Case, count: int) -> None:
    deadline = time.monotonic() + 10.0
    while time.monotonic() < deadline:
        async with case.sessions() as session:
            waiting = await session.scalar(
                text(
                    "SELECT count(*) FROM pg_stat_activity "
                    "WHERE datname = current_database() AND wait_event_type = 'Lock'"
                )
            )
        if waiting is not None and waiting >= count:
            return
        await asyncio.sleep(0)
    raise AssertionError("the answers never waited on the held row")


def test_a_failure_after_the_policy_write_leaves_nothing_and_a_retry_applies_once(
    factory_db: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    case = _case()
    view = _pending(case, SHARED)
    before = _snapshot(case)
    bumped = _effective_version(case) + 1

    class _ProcessLost(Exception):
        pass

    async def crash(session: Any, changed: fd.DecisionView) -> None:
        # The policy write and the continuation are in this transaction already.
        version = await session.scalar(
            text(
                "SELECT t.policy_version FROM curie.coworker_teams t "
                "JOIN curie.coworker_team_members m ON m.team_id = t.id WHERE m.agent_id = :id"
            ),
            {"id": case.factory},
        )
        assert version == bumped
        raise _ProcessLost

    with pytest.raises(_ProcessLost):
        _apply(case, _decision(view, "always"), on_change=[crash])
    assert _snapshot(case) == before

    retried = _apply(case, _decision(view, "always"))
    assert isinstance(retried.result, AlwaysAllowed)
    assert len(_requests(case)) == 2
    assert _apply(case, _decision(view, "always")).result == retried.result
    assert len(_requests(case)) == 2


# Closed, refused and unavailable ------------------------------------------------


def test_a_cancelled_work_item_closes_the_decision_with_no_write(
    factory_db: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    case = _case()
    view = _pending(case, SHARED)
    tr._exec(
        "UPDATE curie.work_items SET cancelled_at = clock_timestamp(), version = version + 1 "
        "WHERE id = :id",
        {"id": case.job.work_item_id},
    )
    before = _snapshot(case)
    applied = _apply(case, _decision(view, "always"))
    assert applied.result == fd.DecisionClosed(reason="work_item_cancelled")
    assert _snapshot(case) == before


def test_a_request_that_published_or_is_gone_never_records_a_decision(
    factory_db: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    case = _case()
    _publish(case, case.job.request_id)
    before = _snapshot(case)
    with pytest.raises(fd.AskingRequestClosed):
        _propose(case, SHARED)
    with pytest.raises(fd.AskingRequestClosed):
        _propose(case, SHARED, request_id=uuid.uuid4())
    assert _snapshot(case) == before


@pytest.mark.parametrize("closed_by", ["published", "gone"])
@pytest.mark.parametrize("choice", ["once", "always"])
def test_an_answer_after_the_asking_request_published_or_vanished_closes_with_no_write(
    factory_db: None, monkeypatch: pytest.MonkeyPatch, closed_by: str, choice: str
) -> None:
    case = _case()
    view = _pending(case, SHARED)
    _end_request(case)
    if closed_by == "published":
        _publish(case, case.job.request_id)
    else:
        tr._exec("DELETE FROM curie.execution_requests WHERE id = :id", {"id": case.job.request_id})
    before = _snapshot(case)
    applied = _apply(case, _decision(view, choice))
    assert applied.result == fd.DecisionClosed(reason="not_governed")
    assert _snapshot(case) == before


def test_a_request_that_ended_on_its_question_stays_answerable(
    factory_db: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    case = _case()
    view = _pending(case, SHARED)
    _end_request(case)
    decision = _decision(view, "always")
    applied = _apply(case, decision)
    assert isinstance(applied.result, AlwaysAllowed), applied.result
    assert _row(view)["state"] == "always_allowed"
    assert fd.continuation_request_id(view.id) in [row["id"] for row in _requests(case)]


def test_a_recorded_answer_replays_after_its_work_item_closed(
    factory_db: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    case = _case()
    view = _pending(case, SHARED)
    first = _apply(case, _decision(view, "once"))
    assert isinstance(first.result, AllowedOnce)
    tr._exec(
        "UPDATE curie.work_items SET cancelled_at = clock_timestamp(), version = version + 1 "
        "WHERE id = :id",
        {"id": case.job.work_item_id},
    )
    case.governed.governed = False
    before = _snapshot(case)
    assert _apply(case, _decision(view, "once")).result == first.result
    assert _snapshot(case) == before
    # A new source is closed, not superseded, once the work item is.
    assert _apply(case, _decision(view, "once", source="late")).result == fd.DecisionClosed(
        reason="not_governed"
    )


def test_an_item_no_longer_governed_closes_the_decision_until_it_is_again(
    factory_db: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    case = _case()
    view = _pending(case, SHARED)
    before = _snapshot(case)
    case.governed.governed = False
    assert _apply(case, _decision(view, "once")).result == fd.DecisionClosed(reason="not_governed")
    assert case.governed.rechecked == 1
    assert _snapshot(case) == before
    case.governed.governed = True
    assert isinstance(_apply(case, _decision(view, "once")).result, AllowedOnce)


def test_a_fence_refusal_writes_nothing_and_binds_no_receipt(
    factory_db: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    case = _case()
    view = _pending(case, SHARED)
    before = _snapshot(case)

    async def fence(session: Any) -> DecisionRefused:
        return fd.refused("actor_not_eligible")

    applied = _apply(case, _decision(view, "once"), revalidate=fence)
    assert applied == fd.ApplyOutcome(result=DecisionRefused("actor_not_eligible"), view=None)
    assert _snapshot(case) == before

    async def passes(session: Any) -> None:
        return None

    later = _apply(case, _decision(view, "once"), revalidate=passes)
    assert isinstance(later.result, AllowedOnce)


def test_a_dispatch_conflict_rolls_back_the_whole_apply(
    factory_db: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    case = _case()
    view = _pending(case, SHARED)
    before = _snapshot(case)
    real = workitem_dispatch.create_answer_request

    async def refuse(*args: Any, **kwargs: Any) -> DispatchConflict:
        return DispatchConflict(code="work_item_version_conflict")  # type: ignore[arg-type]

    monkeypatch.setattr(workitem_dispatch, "create_answer_request", refuse)
    with pytest.raises(fd.ContinuationUnavailable):
        _apply(case, _decision(view, "always"))
    assert _snapshot(case) == before
    monkeypatch.setattr(workitem_dispatch, "create_answer_request", real)
    assert isinstance(_apply(case, _decision(view, "always")).result, AlwaysAllowed)


def test_agent_deletion_committed_first_leaves_nothing_to_apply(
    factory_db: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    case = _case()
    view = _pending(case, SHARED)

    async def go() -> BaseException | None:
        async with case.sessions() as deleting:
            await deleting.execute(
                text("DELETE FROM curie.agents WHERE id = :id"), {"id": case.factory}
            )
            answer = asyncio.ensure_future(
                fd.apply_decision(case.sessions, _decision(view, "once"), governed=case.governed)
            )
            await _waiting_on_lock(case, 1)
            await deleting.commit()
        try:
            await answer
        except BaseException as exc:  # noqa: BLE001
            return exc
        return None

    raised = case.call(go)
    assert isinstance(raised, fd.DecisionNotFound)
    assert _rows("SELECT count(*) AS n FROM curie.factory_work_item_decisions") == [{"n": 0}]
    assert _rows("SELECT count(*) AS n FROM curie.execution_requests") == [{"n": 0}]


def test_the_outcome_check_refuses_a_resolution_without_its_continuation(
    factory_db: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    case = _case()
    view = _pending(case, SHARED)
    with pytest.raises(IntegrityError, match="factory_work_item_decisions_outcome_ck"):
        tr._exec(
            "UPDATE curie.factory_work_item_decisions SET state = 'allowed_once', "
            "choice = 'once', actor_id = '1', actor_login = 'a', surface = 'github', "
            "source_id = '1', resolved_at = now() WHERE id = :id",
            {"id": view.id},
        )


# References and GitHub reconciliation -------------------------------------------


def test_resolve_reference_maps_a_displayed_reference_to_its_decision(
    factory_db: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    case = _case()
    view = _pending(case, SHARED)
    _apply(case, _decision(view, "once"))
    second = _pending(
        case, SHARED, patch=_diff("services/web/app.py"), request_id=_other_request(case)
    )

    async def resolve(work_item_id: uuid.UUID, reference: str) -> uuid.UUID | None:
        async with case.sessions() as session:
            return await fd.resolve_reference(session, work_item_id, reference)

    def call(reference: str, work_item_id: uuid.UUID | None = None) -> uuid.UUID | None:
        return case.call(resolve, work_item_id or case.job.work_item_id, reference)

    assert call(view.reference) == view.id
    assert call(f"D-{view.id.hex[:8]}v9") == view.id  # the version is judged by apply
    assert call(second.reference) == second.id
    assert call(view.reference, uuid.uuid4()) is None
    assert call("D-00000000v1") is None
    assert call("D-XYZ") is None

    # Two decisions of one work item sharing a prefix: refused, never guessed.
    colliding = uuid.UUID(view.id.hex[:8] + second.id.hex[8:])
    tr._exec(
        "UPDATE curie.factory_work_item_decisions SET id = :new WHERE id = :old",
        {"new": colliding, "old": second.id},
    )
    assert call(view.reference) is None


def test_github_reconciliation_reads_pending_and_posted_digests(
    factory_db: None, monkeypatch: pytest.MonkeyPatch, client: Any, auth_headers: dict[str, str]
) -> None:
    case = _case()
    view = _pending(case, SHARED)
    digest = "b" * 64

    async def needing(repository: RepositoryRef) -> list[fd.DecisionView]:
        async with case.sessions() as session:
            return await fd.decisions_needing_github(session, repository)

    (owed,) = case.call(needing, case.workflow.repository)
    assert (owed.id, owed.github_comment_state, owed.github_body_sha256) == (
        view.id,
        "pending",
        None,
    )
    pending = client.get(f"/work-items/{view.work_item_id}", headers=auth_headers)
    assert pending.status_code == 200, pending.text
    assert pending.json()["decision"]["url"] is None
    other = dataclasses.replace(case.workflow.repository, project_id="424242")
    assert case.call(needing, other) == []

    async def post() -> None:
        async with case.sessions.begin() as session:
            await fd.mark_github_posted(
                session,
                view.id,
                "77001",
                digest,
                state=view.state,
                question_version=view.question_version,
            )

    case.call(post)
    (posted,) = case.call(needing, case.workflow.repository)
    assert (posted.github_comment_state, posted.github_comment_id) == ("posted", "77001")
    assert posted.github_body_sha256 == digest
    detail = client.get(f"/work-items/{view.work_item_id}", headers=auth_headers)
    assert detail.status_code == 200, detail.text
    result = detail.json()
    assert result["decision"]["url"] == f'{result["tracker"]["url"]}#issuecomment-77001'


def test_a_stale_view_cannot_mark_the_comment_posted(factory_db: None) -> None:
    case = _case()
    view = _pending(case, SHARED)
    digest = "c" * 64

    async def mark(state: str, question_version: int) -> bool:
        async with case.sessions.begin() as session:
            return await fd.mark_github_posted(
                session, view.id, "77002", digest, state=state, question_version=question_version
            )

    async def state() -> str:
        async with case.sessions() as session:
            current = await fd.decision_view(session, view.work_item_id)
        assert current is not None
        return current.github_comment_state

    assert case.call(mark, view.state, view.question_version + 1) is False
    assert case.call(mark, "allowed_once", view.question_version) is False
    assert case.call(state) == "pending"
    assert case.call(mark, view.state, view.question_version) is True
    assert case.call(state) == "posted"


def _cancel(case: _Case) -> None:
    (row,) = _rows(
        "SELECT version FROM curie.work_items WHERE id = :id", {"id": case.job.work_item_id}
    )

    async def go() -> Any:
        async with case.sessions() as session:
            result = await lifecycle.request_cancellation(
                session,
                work_item_id=case.job.work_item_id,
                expected_work_item_version=row["version"],
            )
            await session.commit()
            return result

    assert isinstance(case.call(go), lifecycle.WorkItemOutcome)


def test_cancellation_ends_the_outstanding_decision_and_keeps_resolved_ones(
    factory_db: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Cancellation is sticky (ADR 0161): the open question goes with its
    receipts, so no later reply answers it and a readmission asks afresh;
    an answered decision is history and stays."""

    case = _case()
    answered = _pending(case, SHARED)
    assert isinstance(_apply(case, _decision(answered, "once")).result, AllowedOnce)
    continuation = fd.continuation_request_id(answered.id)
    wider = _diff("services/web/app.py")
    open_view = _pending(case, SHARED, patch=wider, request_id=continuation)
    assert open_view.id != answered.id
    # A stale reply left a receipt on the open question.
    stale = _apply(case, _decision(open_view, "once", version=open_view.question_version + 1))
    assert isinstance(stale.result, DecisionStale)
    receipts = "SELECT count(*) AS n FROM curie.factory_work_item_decision_receipts"
    assert _rows(receipts) == [{"n": 2}]

    _cancel(case)

    assert [(row["id"], row["state"]) for row in _decisions(case)] == [
        (answered.id, "allowed_once")
    ]
    assert _rows(receipts) == [{"n": 1}]

    async def answer() -> BaseException | None:
        try:
            await fd.apply_decision(
                case.sessions, _decision(open_view, "once"), governed=case.governed
            )
        except BaseException as exc:  # noqa: BLE001
            return exc
        return None

    assert isinstance(case.call(answer), fd.DecisionNotFound)
    # A readmission clears the cancellation; its first scope check asks anew.
    tr._exec(
        "UPDATE curie.work_items SET cancelled_at = NULL WHERE id = :id",
        {"id": case.job.work_item_id},
    )
    readmitted = _pending(case, SHARED, patch=wider, request_id=_other_request(case))
    assert readmitted.id not in {answered.id, open_view.id}
    assert readmitted.question_version == 1


def test_a_symlink_replacing_an_approved_file_is_not_authorized(
    factory_db: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Paths alone never authorize: the same path replaced by a symlink
    classifies unknown, so an "allow once" of the regular edit does not
    cover it, and the cover rule cannot be asked without a classification."""

    files = {
        "AGENTS.md": (
            "# Agent instructions\n\n## Directory map\n\n"
            "| Path | Language | Scoped rules |\n|---|---|---|\n"
            "| `services/api` | Python | [`services/api/CLAUDE.md`](services/api/CLAUDE.md) |\n"
            "\n## Parallel work\n"
        ),
        "docs/interfaces.md": "| Contract | [Contract](interfaces/contract/INTERFACE.md) |\n",
        "docs/interfaces/contract/INTERFACE.md": "The contract is `services/api/contract.py`.\n",
        "docs/parity-seams.md": "[vector: `tests/vectors/contract.json`]\n",
        "tests/vectors/contract.json": "{}",
    }

    async def read(path: str) -> str | None:
        return files.get(path)

    catalog = asyncio.run(load_catalog(read))
    assert isinstance(catalog, BoundaryCatalog), catalog
    regular = _diff("services/api/contract.py")
    # The file's type changes to a symlink at the same path (git's mode lines).
    symlink = (
        b"diff --git a/services/api/contract.py b/services/api/contract.py\n"
        b"old mode 100644\n"
        b"new mode 120000\n"
        b"index 1111111..2222222\n"
        b"--- a/services/api/contract.py\n"
        b"+++ b/services/api/contract.py\n"
        b"@@ -1 +1 @@\n"
        b"-old\n"
        b"+../../../etc/passwd\n"
        b"\\ No newline at end of file\n"
    )
    approved, replaced = classify(catalog, regular), classify(catalog, symlink)
    assert (approved.category, approved.required_level) == (
        "shared_contract",
        AutonomyLevel.AUTONOMOUS,
    )
    assert (replaced.category, replaced.required_level) == ("unknown", "unknown")
    assert fd._paths(symlink) == fd._paths(regular)

    case = _case()
    view = _pending(case, approved, patch=regular)
    assert isinstance(_apply(case, _decision(view, "once")).result, AllowedOnce)

    async def go() -> tuple[bool, bool]:
        async with case.sessions() as session:
            return (
                await fd.authorized_by_decision(
                    session, case.job.work_item_id, BASE, regular, classification=approved
                ),
                await fd.authorized_by_decision(
                    session, case.job.work_item_id, BASE, symlink, classification=replaced
                ),
            )

    assert case.call(go) == (True, False)

    async def unclassified() -> object:
        async with case.sessions() as session:
            return await fd.authorized_by_decision(  # type: ignore[call-arg]
                session, case.job.work_item_id, BASE, symlink
            )

    with pytest.raises(TypeError, match="classification"):
        case.call(unclassified)
    continuation = fd.continuation_request_id(view.id)
    asked = _propose(case, replaced, symlink, request_id=continuation)
    assert isinstance(asked, fd.DecisionPending) and asked.view.id != view.id


def test_a_duplicate_answer_that_reads_the_receipt_after_the_winner_commits_replays_it(
    factory_db: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A redelivered answer racing the first: the first commits between the
    duplicate's reads. The duplicate replays the recorded result against the
    decision as resolved, and writes nothing."""

    case = _case()
    view = _pending(case, SHARED)
    decision = _decision(view, "once")
    original = fd._receipt
    raced: list[fd.ApplyOutcome] = []
    started: list[bool] = []

    async def receipt(session: AsyncSession, answer: Decision) -> Any:
        if not started:
            started.append(True)
            # The winning apply runs to its commit on its own connection.
            raced.append(await fd.apply_decision(case.sessions, answer, governed=case.governed))
        return await original(session, answer)

    monkeypatch.setattr(fd, "_receipt", receipt)
    duplicate = _apply(case, decision)
    monkeypatch.setattr(fd, "_receipt", original)

    assert raced and raced[0].result == AllowedOnce(decision=decision)
    after_winner = _snapshot(case)
    assert duplicate.result == raced[0].result
    assert duplicate.view is not None and duplicate.view.state == "allowed_once"
    assert _snapshot(case) == after_winner
    assert len(_receipts(view)) == 1
    assert [r["id"] for r in _requests(case)] == [
        case.job.request_id,
        fd.continuation_request_id(view.id),
    ]


def test_the_policy_stop_waits_for_a_holder_of_the_asking_request_row(
    factory_db: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Publication creation locks the request row before its decision fence.
    A stop on the same request waits for that lock before it records the
    decision, so a publication either sees the decision or ends first."""

    case = _case()
    pool = concurrent.futures.ThreadPoolExecutor(max_workers=1)
    try:
        with enrollment.row_locked(
            "SELECT id FROM curie.execution_requests WHERE id = :id FOR UPDATE",
            {"id": case.job.request_id},
        ):
            stopping = pool.submit(_propose, case, SHARED)
            deadline = time.monotonic() + 30.0
            while time.monotonic() < deadline and not stopping.done():
                (row,) = _rows(
                    "SELECT count(*) AS waiting FROM pg_stat_activity "
                    "WHERE datname = current_database() AND wait_event_type = 'Lock'"
                )
                if row["waiting"] >= 1:
                    break
                time.sleep(0)  # each pass is a database round trip
            assert not stopping.done(), "the stop did not wait on the request row"
            assert row["waiting"] >= 1, "the stop never waited on the held request row"
            assert _decisions(case) == []
        proposed = stopping.result(timeout=60)
    finally:
        pool.shutdown(wait=True)
    assert isinstance(proposed, fd.DecisionPending)
    assert [row["id"] for row in _decisions(case)] == [proposed.view.id]


@pytest.mark.parametrize("path", ["readmit", "pending_readmit"])
def test_readmission_drops_a_decision_an_older_replicas_cancellation_kept(
    factory_db: None, monkeypatch: pytest.MonkeyPatch, path: str
) -> None:
    """An older API replica's cancellation does not delete the outstanding
    decision. The readmission that clears the cancellation does, so its first
    scope check asks afresh instead of reviving the cancelled question."""

    case = _case()
    kept = _pending(case, SHARED)
    readmitted_id = uuid.uuid4()
    # The run ended, then the older replica cancelled and kept the decision.
    tr._exec(
        "UPDATE curie.execution_requests SET status = 'completed', terminal_cause = 'completed', "
        "terminal_at = clock_timestamp(), version = version + 1 WHERE id = :id",
        {"id": case.job.request_id},
    )
    tr._exec(
        "UPDATE curie.work_items SET cancelled_at = clock_timestamp(), version = version + 1 "
        "WHERE id = :id",
        {"id": case.job.work_item_id},
    )
    if path == "pending_readmit":
        tr._exec(
            "UPDATE curie.work_items SET readmit_request_id = :request, "
            "readmit_requester = 'U0REQUEST1', readmit_objective = 'Repair the admitted item' "
            "WHERE id = :id",
            {"id": case.job.work_item_id, "request": readmitted_id},
        )
    assert [row["state"] for row in _decisions(case)] == ["outstanding"]

    async def readmit() -> Any:
        async with case.sessions() as session:
            wait = datetime.now(UTC) + timedelta(hours=1)
            if path == "readmit":
                result = await lifecycle.readmit(
                    session,
                    work_item_id=case.job.work_item_id,
                    request_id=readmitted_id,
                    wait_deadline=wait,
                    objective="Repair the admitted item",
                    requester="U0REQUEST1",
                    trigger_label=None,
                )
            else:
                result = await lifecycle.admit_pending_readmit(
                    session, work_item_id=case.job.work_item_id, wait_deadline=wait
                )
            await session.commit()
            return result

    assert isinstance(case.call(readmit), lifecycle.WorkItemOutcome)
    assert _decisions(case) == []
    assert readmitted_id in [row["id"] for row in _requests(case)]
    asked = _pending(case, SHARED, request_id=readmitted_id)
    assert asked.id != kept.id and asked.question_version == 1
    assert [(row["id"], row["asking_request_id"]) for row in _decisions(case)] == [
        (asked.id, readmitted_id)
    ]


# Authority ------------------------------------------------------------------------


def test_decision_authority_is_the_bindings_start_authority(
    factory_db: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    case = _case()
    # The repository's in-memory tracker adapter stands in for GitHub's write check.
    tracker = InMemoryTracker(kind="github", host="github.com", scope_id=str(REPO_ID))
    tracker.seed_issue("Export drops a row", "Reported symptom.", issue_id=str(ISSUE))
    tracker.grant(ADA)
    monkeypatch.setattr(fd, "tracker_for_work_item", lambda *args, **kwargs: tracker)
    registry = forges_registry(get_settings())
    # Never reached: the tracker is the in-memory one above.
    client = httpx.AsyncClient(transport=httpx.MockTransport(lambda _: httpx.Response(599)))

    def decide(item: fd.GovernedItem, actor: Actor) -> bool:
        return bool(case.call(fd.decision_authority, registry, client, item, actor))

    item = case.item
    assert decide(item, ADA) is True
    assert decide(item, GRACE) is False
    unlisted = dataclasses.replace(
        item, repository=dataclasses.replace(item.repository, project_id="424242")
    )
    assert decide(unlisted, ADA) is False
    unbound = dataclasses.replace(item, issue=dataclasses.replace(item.issue, scope_id="424242"))
    assert decide(unbound, ADA) is False

    def unavailable(*args: Any, **kwargs: Any) -> Any:
        raise Unavailable("tracker")

    monkeypatch.setattr(fd, "tracker_for_work_item", unavailable)
    with pytest.raises(fd.AuthorityUnavailable):
        decide(item, ADA)


def test_decision_authority_refuses_a_reused_repository_name(
    factory_db: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The write check asks the stored path only once that path still names the
    bound repository: a repository renamed away and its old name reused by
    another one in the installation answers for nobody.

    GitHub REST, answered in its shapes:
    ``GET /repos/{owner}/{repo}`` returns the repository with its immutable
    ``id`` and ``full_name``
    (https://docs.github.com/en/rest/repos/repos#get-a-repository), and
    ``GET /repos/{owner}/{repo}/collaborators/{username}/permission`` returns
    ``permission`` and ``user``
    (https://docs.github.com/en/rest/collaborators/collaborators#get-repository-permissions-for-a-user).
    """

    case = _case()
    answered_id = {"id": REPO_ID}
    seen: list[str] = []

    def github(request: httpx.Request) -> httpx.Response:
        seen.append(request.url.path)
        if request.url.path == f"/repos/{REPO}":
            return httpx.Response(200, json={"id": answered_id["id"], "full_name": REPO})
        if request.url.path == f"/repos/{REPO}/collaborators/{ADA.login}/permission":
            user = {"id": int(ADA.id), "login": ADA.login}
            return httpx.Response(200, json={"permission": "write", "user": user})
        return httpx.Response(404, json={"message": "Not Found"})

    client = httpx.AsyncClient(transport=httpx.MockTransport(github))

    async def token() -> str:
        return "ghs_example"

    tracker = GitHubTracker(
        client,
        api="https://api.github.com",
        html_base="https://github.com",
        repo_full_name=REPO,
        repository_id=REPO_ID,
        token=token,
        label="factory",
        mention="curie",
        app_id="51",
        own_login=token,
    )
    monkeypatch.setattr(fd, "tracker_for_work_item", lambda *args, **kwargs: tracker)
    registry = forges_registry(get_settings())

    def decide() -> bool:
        return bool(case.call(fd.decision_authority, registry, client, case.item, ADA))

    # The bound repository still answers its stored name: the writer decides.
    assert decide() is True
    assert seen == [f"/repos/{REPO}", f"/repos/{REPO}/collaborators/{ADA.login}/permission"]
    # The name now belongs to another repository: no permission is read there.
    seen.clear()
    answered_id["id"] = REPO_ID + 1
    assert decide() is False
    assert seen == [f"/repos/{REPO}"]


# The reply grammar --------------------------------------------------------------


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        ("allow once D-0a1b2c3dv1", None),  # the displayed level is required
        ("  Allow Once d-0A1B2C3Dv12 Level 1  ", ("once", "D-0a1b2c3dv12", AutonomyLevel(1))),
        ("allow once D-0a1b2c3dv1 level 3", ("once", "D-0a1b2c3dv1", AutonomyLevel(3))),
        ("allow once D-0a1b2c3dv1 level unknown", ("once", "D-0a1b2c3dv1", "unknown")),
        ("always allow D-0a1b2c3dv2 level 4", ("always", "D-0a1b2c3dv2", AutonomyLevel(4))),
        ("ALWAYS  ALLOW D-0a1b2c3dv2\tLEVEL 0", ("always", "D-0a1b2c3dv2", AutonomyLevel(0))),
        ("<@U0EXAMPLE1> allow once D-0a1b2c3dv1 level 2", ("once", "D-0a1b2c3dv1", 2)),
        ("<@U0EXAMPLE1|curie> always allow D-0a1b2c3dv1 level 2", ("always", "D-0a1b2c3dv1", 2)),
        ("@curie-bot allow once D-0a1b2c3dv1 level unknown", ("once", "D-0a1b2c3dv1", "unknown")),
        ("", None),
        ("   ", None),
        ("allow once", None),
        ("allow once D-0a1b2c3d", None),
        ("allow once D-0a1b2c3v1", None),  # seven hex digits
        ("allow once D-0a1b2c3dv1 please", None),
        ("please allow once D-0a1b2c3dv1", None),
        ("allow once D-0a1b2c3dv1 D-0a1b2c3dv2", None),
        ("allow once D-0a1b2c3dv1 always allow D-0a1b2c3dv1 level 4", None),
        ("always allow D-0a1b2c3dv1", None),  # always needs its level
        ("always allow D-0a1b2c3dv1 level 5", None),
        ("always allow D-0a1b2c3dv1 level unknown", None),
        ("allow once D-0a1b2c3dv1\nalways allow D-0a1b2c3dv1 level 4", None),
        ("<@U0EXAMPLE1> <@U0EXAMPLE2> allow once D-0a1b2c3dv1", None),
        ("allow  twice D-0a1b2c3dv1", None),
    ],
)
def test_parse_reply_accepts_exactly_the_reply_grammar(text: str, expected: Any) -> None:
    parsed = fd.parse_reply(text)
    if expected is None:
        assert parsed is None
    else:
        assert parsed == fd.ParsedReply(*expected)
        assert parsed is not None and parsed.prefix == "0a1b2c3d"
        assert parsed.version == int(expected[1].split("v")[1])


def _admit_scheduled(case: _Case) -> uuid.UUID:
    """The case's WorkItem as scheduled intake leaves it admitted: the factory's
    sole GitHub binding on the repository and an unsettled scheduled item
    naming that binding, the WorkItem and its issue. Returns the binding id."""

    binding_id = uuid.uuid4()
    tr._exec(
        "INSERT INTO curie.agent_channels (id, agent_id, kind, address) "
        "VALUES (:id, :agent, 'github', :repo)",
        {"id": binding_id, "agent": case.factory, "repo": REPO},
    )
    tr._exec(
        "INSERT INTO curie.factory_scheduled_items "
        "(id, code_host_kind, code_host_host, repository_project_id, repository_path, "
        "work_item_key, generation, agent_id, binding_id, request_id, policy_level, "
        "policy_version, policy_source, wrapper_workflow_id, wrapper_run_id, "
        "wrapper_attempt, cron, target_ref, child_workflow_id, child_run_id, "
        "child_attempt, job, assertion, head_sha, failed_at, failed_head_sha, "
        "issue_number, work_item_id) "
        "VALUES (:id, 'github', 'github.com', :scope, :repo, 'nightly/test::shared', 1, "
        ":agent, :binding, :request, 2, 1, 'default', :workflow, 9100, 1, '0 3 * * *', "
        "'main', 77, 9101, 1, 'test', 'shared contract holds', :base, now(), :base, "
        ":issue, :item)",
        {
            "id": uuid.uuid4(),
            "scope": str(REPO_ID),
            "repo": REPO,
            "agent": case.factory,
            "binding": binding_id,
            "request": case.job.request_id,
            "workflow": WORKFLOW_ID,
            "base": BASE,
            "issue": ISSUE,
            "item": case.job.work_item_id,
        },
    )
    return binding_id


def _port_answers(case: _Case) -> tuple[fd.GovernedItem | None, bool]:
    port = fd.governed_work_items(get_settings())

    async def go() -> tuple[fd.GovernedItem | None, bool]:
        async with case.sessions.begin() as session:
            found = await port.lookup(session, case.job.work_item_id)
            return found, await port.recheck(session, case.item)

    return case.call(go)  # type: ignore[no-any-return]


@pytest.mark.parametrize(
    "settle",
    [
        "UPDATE curie.factory_scheduled_items SET terminal_reason = 'already_fixed', "
        "terminal_at = now(), settled_at = now()",
        "UPDATE curie.factory_scheduled_items SET fixed_at = now()",
        "UPDATE curie.factory_scheduled_items SET settled_at = now()",
        "INSERT INTO curie.agent_channels (id, agent_id, kind, address, trigger_label) "
        "VALUES (gen_random_uuid(), :other, 'github', :repo, 'other-factory')",
        "DELETE FROM curie.agent_channels WHERE kind = 'github'",
    ],
    ids=["terminal", "fixed", "settled", "second_binding", "binding_removed"],
)
def test_the_production_port_governs_an_unsettled_scheduled_item_only(
    factory_db: None, settle: str
) -> None:
    """@spec FACTORY-DECISION-GOVERNED: the production port reads scheduled
    intake's admitted item; a WorkItem it did not admit, a settled item and an
    item whose binding no longer solely serves it are not governed."""

    case = _case()
    assert _port_answers(case) == (None, False)
    _admit_scheduled(case)
    found, rechecked = _port_answers(case)
    assert found == case.item
    assert (found.issue, found.installation_id, found.base_sha) == (
        case.item.issue,
        INSTALLATION,
        BASE,
    )
    assert rechecked is True

    tr._exec(settle, {"other": _second_factory(case), "repo": REPO})
    found, rechecked = _port_answers(case)
    assert rechecked is False
    if "agent_channels" not in settle:
        assert found is None


def test_the_production_recheck_holds_the_item_and_binding_pair_to_the_save(
    factory_db: None,
) -> None:
    """@spec FACTORY-DECISION-GOVERNED: between the recheck and the commit no
    settlement of the scheduled item and no binding write on the repository can
    land: both wait for the save."""

    case = _case()
    _admit_scheduled(case)
    port = fd.governed_work_items(get_settings())
    classid, objid = _pair_lock_keys("github", REPO)

    async def go() -> tuple[bool, list[str], bool]:
        async with case.sessions.begin() as holder:
            assert await port.recheck(holder, case.item) is True
            refused: list[str] = []
            async with case.sessions.begin() as other:
                await other.execute(text("SET LOCAL lock_timeout = '100ms'"))
                try:
                    async with other.begin_nested():
                        await other.execute(
                            text("UPDATE curie.factory_scheduled_items SET settled_at = now()")
                        )
                except DBAPIError as exc:
                    refused.append(str(getattr(exc.orig, "sqlstate", "")))
                pair = await other.scalar(
                    text("SELECT pg_try_advisory_xact_lock(:c, :o)"),
                    {"c": classid, "o": objid},
                )
        async with case.sessions.begin() as after:
            await after.execute(text("UPDATE curie.factory_scheduled_items SET settled_at = now()"))
            free = await after.scalar(
                text("SELECT pg_try_advisory_xact_lock(:c, :o)"), {"c": classid, "o": objid}
            )
        return bool(pair), refused, bool(free)

    pair, refused, free = case.call(go)
    assert refused == ["55P03"], refused  # lock_not_available
    assert pair is False
    assert free is True


def test_an_answer_racing_a_settlement_closes_not_governed_and_writes_nothing(
    factory_db: None,
) -> None:
    """@spec FACTORY-DECISION-GOVERNED: an always-allow answer that reaches the
    save while scheduled intake settles the item waits on the item row, then
    reads it settled: no policy write, no continuation, the decision stays
    outstanding."""

    case = _case()
    _admit_scheduled(case)
    port = fd.governed_work_items(get_settings())
    view = _pending(case)
    before = _snapshot(case)

    async def go() -> Any:
        async with case.sessions.begin() as settling:
            await settling.execute(
                text(
                    "SELECT 1 FROM curie.factory_scheduled_items "
                    "WHERE work_item_id = :item FOR UPDATE"
                ),
                {"item": case.job.work_item_id},
            )
            await settling.execute(
                text("UPDATE curie.factory_scheduled_items SET fixed_at = now()")
            )
            answer = asyncio.create_task(
                fd.apply_decision(case.sessions, _decision(view, "always"), governed=port)
            )
            deadline = time.monotonic() + 30.0
            while True:
                async with case.sessions() as probe:
                    waiting = await probe.scalar(
                        text(
                            "SELECT count(*) FROM pg_stat_activity WHERE datname = "
                            "current_database() AND wait_event_type = 'Lock'"
                        )
                    )
                if waiting or answer.done() or time.monotonic() > deadline:
                    break
                await asyncio.sleep(0)
            assert not answer.done(), "the answer did not wait on the settling item row"
        return await answer

    applied = case.call(go)
    assert applied.result == fd.DecisionClosed(reason="not_governed")
    assert _snapshot(case) == before
    assert _decisions(case)[0]["state"] == fd.OUTSTANDING
