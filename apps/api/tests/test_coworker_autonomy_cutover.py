"""Co-worker teams autonomy, decision, and publication scope cutover proofs (ADR 0307).

Real Postgres and the real FastAPI app with zero store or policy fakes. Proves:
1. Runtime modules do not read or write legacy factory autonomy tables.
2. Fresh agent version-0 readback and concurrent first PUT serialization.
3. Cross-visibility between co-worker team store writes and legacy autonomy routes.
4. Non-policy edits preserve pending decisions and normal/recovered verdicts while
   policy edits invalidate both normal and recovered verdicts.
5. Multi-repository always-allow fence at both offer and apply time.
6. Stamped work_type_id resolution pins to the work type's own team.
"""

from __future__ import annotations

import ast
import asyncio
import base64
import time
import uuid
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import httpx
import personal_enrollment_support as enrollment
import personal_execution_support as pe
import pytest
from coworker_team_support import seed_agent
from curie_api import (
    coworker_team_store,
    factory_decisions,
    factory_publication_scope,
    factory_scheduled_intake,
)
from curie_api.config import get_settings
from curie_api.crud.errors import PublicationLineageConflict
from curie_api.factory_autonomy import (
    INITIAL_FACTORY_LEVEL,
    PILOT_CI_OVERRIDE,
    AllowedOnce,
    AlwaysAllowed,
    AutonomyLevel,
    BoundWorkflow,
    ChildRun,
    Decision,
    DecisionReceipt,
    DecisionRefused,
    DecisionStale,
    FailingTest,
    ScheduledAdmission,
    ScopeClassification,
    WrapperRun,
)
from curie_api.factory_autonomy_store import PostgresPolicySettings, enroll_workflow_in
from curie_api.forges import hosts
from curie_api.forges.config import ForgesConfig
from curie_api.forges.types import Actor, RepositoryRef, TrackerIssueRef
from curie_api.models import (
    DEFAULT_TENANT_ID,
    Agent,
    AgentChannel,
    ExecutionRequest,
    FactoryScheduledItem,
    FactoryScheduledSignal,
    FactoryWorkItemDecision,
    PublicationCandidate,
    PublicationCandidateGroup,
    WorkItem,
)
from curie_api.routers import work_item_issue
from curie_api.schemas.publications import PublicationCreate, ValidatedPublicationChange
from fastapi.testclient import TestClient
from forge_fakes.github import (
    REPO,
    REPO_ID,
    factory_env,
    forges_document,
    forges_env_json,
    github_repository_binding,
)
from sqlalchemy import select, text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from test_factory_scope import BASE as SCOPE_CATALOG
from test_factory_scope import DictFiles, Opener, modify

ADA = Actor(id="principal:00000000-0000-0000-0000-00000000a0da", login="Ada")
GRACE = Actor(id="principal:00000000-0000-0000-0000-00000000c0de", login="Grace")
REPOSITORY = RepositoryRef(kind="github", host="github.com", project_id=str(REPO_ID), path=REPO)
OTHER_REPO = "acme-corp/other-repo"
WORKFLOW_ID = 7
OTHER_WORKFLOW_ID = 8
PILOT = BoundWorkflow(repository=REPOSITORY, workflow_id=WORKFLOW_ID)
BASE_SHA = "c0ffee" + "0" * 34
ISSUE_NUMBER = 41
INSTALLATION_ID = 202
PATCH = (
    b"diff --git a/services/api/contract.py b/services/api/contract.py\n"
    b"index 1111111..2222222 100644\n"
    b"--- a/services/api/contract.py\n"
    b"+++ b/services/api/contract.py\n"
    b"@@ -1 +1 @@\n"
    b"-old\n"
    b"+new\n"
)
SHARED = ScopeClassification(
    category="shared_contract",
    evidence=("services/api/contract.py: shared service contract",),
    required_level=AutonomyLevel.AUTONOMOUS,
)
FORGES = ForgesConfig.model_validate(
    forges_document(bindings=[github_repository_binding(repo=REPO, repo_id=REPO_ID)])
)

_LEGACY_TOKENS = frozenset(
    {
        "factory_autonomy_policies",
        "factory_autonomy_workflows",
        "FactoryAutonomyPolicy",
        "FactoryAutonomyWorkflow",
    }
)
# models.py retains the ORM classes for expand-only migrations and backfill;
# coworker_backfill.py is the one-shot Phase 1 and reconciliation reader.
_STATIC_ALLOWLIST = frozenset({"models.py", "coworker_backfill.py"})


def _legacy_references(path: Path) -> set[str]:
    tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
    found: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Name) and node.id in _LEGACY_TOKENS:
            found.add(node.id)
        elif isinstance(node, ast.Attribute) and node.attr in _LEGACY_TOKENS:
            found.add(node.attr)
        elif isinstance(node, ast.alias):
            if node.name in _LEGACY_TOKENS:
                found.add(node.name)
            if node.asname in _LEGACY_TOKENS:
                found.add(node.asname)
        elif isinstance(node, ast.Constant) and isinstance(node.value, str):
            for token in _LEGACY_TOKENS:
                if token in node.value:
                    found.add(token)
    return found


def test_zero_legacy_autonomy_reads_or_writes_in_runtime_modules() -> None:
    """Every runtime API module outside backfill and ORM definitions avoids legacy tables."""

    root = Path(__file__).resolve().parents[1] / "src" / "curie_api"
    offenders: dict[str, list[str]] = {}
    for file_path in sorted(root.rglob("*.py")):
        rel = file_path.relative_to(root).as_posix()
        if rel in _STATIC_ALLOWLIST:
            continue
        refs = _legacy_references(file_path)
        if refs:
            offenders[rel] = sorted(refs)
    assert offenders == {}, f"Unexpected legacy autonomy references: {offenders}"


def _cleanup_owned() -> int:
    owned = "SELECT id FROM curie.tenants WHERE deployment_id LIKE :mark"
    pe.rows(
        f"DELETE FROM curie.coworker_teams WHERE tenant_id IN ({owned})",
        {"mark": f"{pe.MARK}%"},
    )
    return pe.cleanup_owned()


def _truncate_teams() -> None:
    pe.rows("TRUNCATE curie.coworker_teams, curie.principals CASCADE")


def _assert_zero_legacy_rows() -> None:
    assert pe.rows("SELECT count(*) AS n FROM curie.factory_autonomy_policies") == [{"n": 0}]
    assert pe.rows("SELECT count(*) AS n FROM curie.factory_autonomy_workflows") == [{"n": 0}]


@pytest.fixture
def cutover_env(monkeypatch: pytest.MonkeyPatch, clean_db: None, tmp_path: Path) -> Iterator[None]:
    _truncate_teams()
    binding = github_repository_binding(repo=REPO, repo_id=REPO_ID)
    for key, value in factory_env(tmp_path, bindings=[binding]).items():
        monkeypatch.setenv(key, value)
    monkeypatch.setenv("CURIE_WORK_ITEM_WAIT_BUDGET_SECONDS", "30")
    get_settings.cache_clear()
    try:
        yield
    finally:
        _truncate_teams()
        get_settings.cache_clear()


@pytest.fixture
def api_stack(clean_db: None, tmp_path: Path) -> Iterator[tuple[TestClient, uuid.UUID, uuid.UUID]]:
    _cleanup_owned()
    _truncate_teams()
    document = forges_document(bindings=[github_repository_binding(repo=REPO, repo_id=REPO_ID)])
    forges = forges_env_json(document, tmp_path)
    with (
        enrollment.identity_provider(),
        enrollment.environment({"CURIE_FORGES": forges}),
        enrollment.enrollment_app(enrollment.FakeCustodyStore()) as client,
    ):
        tenant_id = enrollment.seed_tenant()
        agent_id = pe.insert_agent(tenant_id)
        yield client, tenant_id, agent_id
    _truncate_teams()
    assert _cleanup_owned() == 0


def _run_async[T](coro: Any) -> T:
    async def runner() -> T:
        engine = create_async_engine(get_settings().database_url)
        try:
            sessions = async_sessionmaker(engine, expire_on_commit=False)
            return await coro(sessions)
        finally:
            await engine.dispose()

    return asyncio.run(runner())


def test_fresh_agent_reads_version_zero_and_concurrent_first_put_serializes(
    api_stack: tuple[TestClient, uuid.UUID, uuid.UUID],
) -> None:
    """Fresh agent reads Guided at v0; two racing PUT .../default calls serialize 200 vs 409."""

    client, _tenant_id, agent_id = api_stack
    headers = {"X-API-Key": get_settings().api_key}
    route = f"/agents/{agent_id}/factory-autonomy"

    initial = client.get(route, headers=headers)
    assert initial.status_code == 200, initial.text
    body = initial.json()
    assert body["version"] == 0
    assert body["default"] == {
        "level": int(INITIAL_FACTORY_LEVEL),
        "updated_by": None,
        "updated_at": None,
    }
    assert body["workflows"] == []

    async def race_puts() -> list[tuple[int, dict[str, Any]]]:
        sessions: async_sessionmaker[AsyncSession] = client.app.state.sessionmaker  # type: ignore[union-attr]
        transport = httpx.ASGITransport(app=client.app)
        async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as ac:

            async def send_put(level: int) -> tuple[int, dict[str, Any]]:
                response = await ac.put(
                    f"{route}/default",
                    headers=headers,
                    json={"level": level, "expected_version": 0},
                )
                return response.status_code, response.json()

            async with sessions() as blocker:
                await blocker.execute(
                    text("SELECT id FROM curie.agents WHERE id = :id FOR UPDATE"),
                    {"id": agent_id},
                )
                tasks = [asyncio.create_task(send_put(1)), asyncio.create_task(send_put(4))]
                deadline = time.monotonic() + 30.0
                while True:
                    async with sessions() as probe:
                        waiting = await probe.scalar(
                            text(
                                "SELECT count(*) FROM pg_stat_activity "
                                "WHERE datname = current_database() AND wait_event_type = 'Lock'"
                            )
                        )
                    if waiting is not None and waiting >= 2:
                        break
                    assert time.monotonic() < deadline, "PUT writers never queued on agent row"
                    assert not any(t.done() for t in tasks), [t.result() for t in tasks if t.done()]
                await blocker.rollback()
            return list(await asyncio.gather(*tasks))

    assert client.portal is not None
    results = client.portal.call(race_puts)

    statuses = sorted(status for status, _payload in results)
    assert statuses == [200, 409], results
    ok_payload = next(payload for status, payload in results if status == 200)
    conflict_payload = next(payload for status, payload in results if status == 409)
    assert ok_payload["version"] == 1
    assert conflict_payload["detail"]["code"] == "policy_version_conflict"
    assert conflict_payload["detail"]["current_version"] == 1
    assert conflict_payload["detail"]["current"]["version"] == 1
    assert (
        conflict_payload["detail"]["current"]["default"]["level"] == ok_payload["default"]["level"]
    )

    teams = pe.rows(
        "SELECT t.version, t.policy_version FROM curie.coworker_teams t "
        "JOIN curie.coworker_team_members m ON m.team_id = t.id WHERE m.agent_id = :id",
        {"id": agent_id},
    )
    assert teams == [{"version": 1, "policy_version": 1}]
    _assert_zero_legacy_rows()


def test_team_store_writes_reflect_in_factory_autonomy_routes_and_vice_versa(
    api_stack: tuple[TestClient, uuid.UUID, uuid.UUID],
) -> None:
    """Co-worker team writes and legacy /factory-autonomy routes share one live backing store."""

    client, tenant_id, agent_id = api_stack
    headers = {"X-API-Key": get_settings().api_key}
    route = f"/agents/{agent_id}/factory-autonomy"
    repo_json = {"kind": "github", "host": "github.com", "project_id": str(REPO_ID)}

    # Unenrolled workflow returns 404 workflow_not_enrolled.
    missing = client.put(
        f"{route}/workflow",
        headers=headers,
        json={
            "repository": repo_json,
            "workflow_id": WORKFLOW_ID,
            "override": 4,
            "expected_version": 0,
        },
    )
    assert missing.status_code == 404, missing.text
    assert missing.json()["detail"]["code"] == "workflow_not_enrolled"

    async def seed_via_store(
        sessions: async_sessionmaker[AsyncSession],
    ) -> coworker_team_store.TeamReadback:
        async with sessions.begin() as session:
            created = await coworker_team_store.create_team_in(
                session,
                coworker_team_store.TeamCreate(
                    tenant_id=tenant_id,
                    slug=f"cutover-{agent_id.hex[:8]}",
                    name="Cutover team",
                    member_agent_ids=(agent_id,),
                    default_autonomy_level=AutonomyLevel.TRUSTED,
                ),
                ADA,
            )
            written = await coworker_team_store.upsert_work_type_in(
                session,
                created.id,
                None,
                coworker_team_store.WorkTypeSpec(
                    slug="scheduled-ci-repair",
                    name="Scheduled CI repair",
                    objective="Fix scheduled CI failures.",
                    acceptable_result="Passing PR.",
                    admission_rule="Admit enrolled CI workflow failures.",
                    triggers=(
                        coworker_team_store.TriggerSpec(trigger_kind="ci_workflow", workflow=PILOT),
                    ),
                    autonomy_override=AutonomyLevel.AUTONOMOUS,
                ),
                expected_version=created.version,
                actor=ADA,
                forges=FORGES,
            )
            assert isinstance(written, coworker_team_store.TeamWritten)
            return written.team

    team = _run_async(seed_via_store)
    read = client.get(route, headers=headers)
    assert read.status_code == 200, read.text
    body = read.json()
    assert body["version"] == team.policy_version
    assert body["default"]["level"] == int(AutonomyLevel.TRUSTED)
    (workflow,) = body["workflows"]
    assert workflow["workflow_id"] == WORKFLOW_ID
    assert workflow["override"] == int(AutonomyLevel.AUTONOMOUS)
    assert workflow["effective"] == {"level": int(AutonomyLevel.AUTONOMOUS), "source": "override"}

    # Second distinct workflow through legacy POST returns 409 pilot_workflow_already_enrolled.
    second = client.post(
        f"{route}/workflows",
        headers=headers,
        json={"repository": {**repo_json, "path": REPO}, "workflow_id": OTHER_WORKFLOW_ID},
    )
    assert second.status_code == 409, second.text
    assert second.json()["detail"]["code"] == "pilot_workflow_already_enrolled"

    # Legacy PUT writes immediately reflect in coworker_team_store readback.
    updated_default = client.put(
        f"{route}/default",
        headers=headers,
        json={"level": int(AutonomyLevel.SUPERVISED), "expected_version": body["version"]},
    )
    assert updated_default.status_code == 200, updated_default.text
    next_version = updated_default.json()["version"]
    updated_wf = client.put(
        f"{route}/workflow",
        headers=headers,
        json={
            "repository": repo_json,
            "workflow_id": WORKFLOW_ID,
            "override": "inherit",
            "expected_version": next_version,
        },
    )
    assert updated_wf.status_code == 200, updated_wf.text

    async def read_store(
        sessions: async_sessionmaker[AsyncSession],
    ) -> coworker_team_store.TeamReadback | None:
        async with sessions.begin() as session:
            return await coworker_team_store.read_team_for_agent_in(session, agent_id)

    after_team = _run_async(read_store)
    assert after_team is not None
    assert after_team.default_autonomy_level == AutonomyLevel.SUPERVISED
    assert after_team.policy_version == updated_wf.json()["version"]
    (ci_wt,) = [wt for wt in after_team.work_types if wt.slug == "scheduled-ci-repair"]
    assert ci_wt.autonomy_override is None
    assert ci_wt.effective.level == AutonomyLevel.SUPERVISED
    assert ci_wt.effective.source == "default"
    _assert_zero_legacy_rows()


async def _seed_scheduled_work_item(
    session: AsyncSession,
    *,
    agent_id: uuid.UUID,
    team_id: uuid.UUID | None,
    work_type_id: uuid.UUID | None,
    policy_version: int,
    tenant_id: uuid.UUID = DEFAULT_TENANT_ID,
    verdict_team_id: uuid.UUID | None = None,
    verdict_work_type_id: uuid.UUID | None = None,
    seed_verdict: bool = True,
    with_recovery: bool = False,
    issue_number: int = ISSUE_NUMBER,
    patch: bytes = PATCH,
    failed_at: datetime | None = None,
    work_item_key: str | None = None,
) -> tuple[WorkItem, ExecutionRequest, ExecutionRequest | None, factory_decisions.GovernedItem]:
    now = datetime.now(UTC)
    binding_id = await session.scalar(
        select(AgentChannel.id).where(
            AgentChannel.agent_id == agent_id,
            AgentChannel.kind == "github",
            AgentChannel.address == REPO,
        )
    )
    if binding_id is None:
        binding_id = uuid.uuid4()
        session.add(
            AgentChannel(
                id=binding_id,
                agent_id=agent_id,
                tenant_id=tenant_id,
                kind="github",
                address=REPO,
            )
        )
    work_item_id = uuid.uuid4()
    conversation_id = f"cutover-{work_item_id.hex}"
    work_item = WorkItem(
        id=work_item_id,
        tenant_id=tenant_id,
        tracker_kind="github",
        tracker_host="github.com",
        tracker_scope_id=str(REPO_ID),
        tracker_issue_id=str(issue_number),
        code_host_kind="github",
        code_host_host="github.com",
        repository_project_id=str(REPO_ID),
        repository_path=REPO,
        code_host_installation_id=INSTALLATION_ID,
        agent_id=agent_id,
        conversation_id=conversation_id,
        next_sequence=3 if with_recovery else 2,
        team_id=team_id,
        work_type_id=work_type_id,
        work_type_source="admitted" if work_type_id is not None else None,
        autonomy_level_at_intake=int(PILOT_CI_OVERRIDE) if work_type_id is not None else None,
    )
    session.add(work_item)
    await session.flush()

    bound_team_id = verdict_team_id or team_id
    bound_work_type_id = verdict_work_type_id or work_type_id
    verdict: dict[str, Any] | None = None
    if seed_verdict:
        verdict = {
            "base_sha": BASE_SHA,
            "patch_sha256": factory_decisions.patch_sha256(patch),
            "runtime_epoch": 7,
            "reason": "policy",
            "policy_version": policy_version,
        }
        if bound_team_id is not None:
            verdict["team_id"] = str(bound_team_id)
        if bound_work_type_id is not None:
            verdict["work_type_id"] = str(bound_work_type_id)
    normal_request_id = uuid.uuid4()
    normal_request = ExecutionRequest(
        id=normal_request_id,
        work_item_id=work_item_id,
        sequence=1,
        status="failed" if with_recovery else "running",
        wait_deadline=now + timedelta(minutes=5),
        started_at=now - timedelta(minutes=2),
        execution_deadline=now + timedelta(hours=2),
        terminal_at=now - timedelta(minutes=1) if with_recovery else None,
        terminal_cause="publication_failed" if with_recovery else None,
        execution_attempts=1,
        runtime_owner=None if with_recovery else "fixture-runner",
        runtime_epoch=7,
        runtime_heartbeat_expires_at=None if with_recovery else now + timedelta(minutes=5),
        publication_scope_verdict=verdict,
    )
    session.add(normal_request)
    await session.flush()

    recovery_request: ExecutionRequest | None = None
    if with_recovery:
        candidate_id = uuid.uuid4()
        session.add(
            PublicationCandidateGroup(
                work_item_id=work_item_id,
                repository_provider="github",
                repository_host="github.com",
                repository_project_id=str(REPO_ID),
                repository_path=REPO,
                base_commit=BASE_SHA,
                target_branch="main",
                base_sha256="b" * 64,
            )
        )
        await session.flush()
        session.add(
            PublicationCandidate(
                id=candidate_id,
                work_item_id=work_item_id,
                origin_request_id=normal_request_id,
                owner_request_id=normal_request_id,
                runtime_epoch=7,
                dispatch_generation=1,
                idempotency_key=f"cutover-{candidate_id}",
                content_sha256=factory_decisions.patch_sha256(patch),
                changed_paths=["services/api/contract.py"],
                contains_workflow_files=False,
                title="Repair contract",
                body="Restore expected contract behavior.",
                status="complete",
                capture_deadline=now + timedelta(hours=1),
                staging_expires_at=now + timedelta(hours=1),
                created_at=now,
                completed_at=now,
                expires_at=now + timedelta(hours=4),
            )
        )
        await session.flush()
        recovery_request = ExecutionRequest(
            id=uuid.uuid4(),
            work_item_id=work_item_id,
            sequence=2,
            status="running",
            execution_kind="publication_recovery",
            retry_of_request_id=normal_request_id,
            retry_origin_request_id=normal_request_id,
            recovery_candidate_id=candidate_id,
            recovery_candidate_sha256=factory_decisions.patch_sha256(patch),
            wait_deadline=now + timedelta(minutes=5),
            started_at=now - timedelta(minutes=1),
            execution_deadline=now + timedelta(hours=2),
            execution_attempts=1,
            runtime_owner="fixture-runner",
            runtime_epoch=7,
            runtime_heartbeat_expires_at=now + timedelta(minutes=5),
            publication_scope_verdict=dict(verdict) if verdict is not None else None,
        )
        session.add(recovery_request)
        await session.flush()

    session.add(
        FactoryScheduledItem(
            id=uuid.uuid4(),
            code_host_kind="github",
            code_host_host="github.com",
            repository_project_id=str(REPO_ID),
            repository_path=REPO,
            work_item_key=work_item_key or f"cutover:{work_item_id}",
            generation=1,
            agent_id=agent_id,
            binding_id=binding_id,
            request_id=normal_request_id,
            policy_level=int(PILOT_CI_OVERRIDE),
            policy_version=policy_version,
            policy_source="override",
            wrapper_workflow_id=WORKFLOW_ID,
            wrapper_run_id=9100,
            wrapper_attempt=1,
            cron="0 3 * * *",
            target_ref="main",
            child_workflow_id=77,
            child_run_id=9101,
            child_attempt=1,
            job="test",
            assertion="contract holds",
            head_sha=BASE_SHA,
            failed_at=failed_at or now,
            failed_head_sha=BASE_SHA,
            issue_number=issue_number,
            work_item_id=work_item_id,
        )
    )
    await session.flush()

    item = factory_decisions.GovernedItem(
        work_item_id=work_item_id,
        factory=agent_id,
        workflow=PILOT,
        base_sha=BASE_SHA,
        issue=TrackerIssueRef(
            kind="github", host="github.com", scope_id=str(REPO_ID), issue_id=str(issue_number)
        ),
        repository=REPOSITORY,
        installation_id=INSTALLATION_ID,
    )
    return work_item, normal_request, recovery_request, item


@pytest.mark.parametrize("stamped", [True, False], ids=["stamped-work-type", "pre-cutover-null"])
def test_non_policy_edit_keeps_decisions_and_verdicts_valid_while_policy_edit_invalidates(
    cutover_env: None, stamped: bool
) -> None:
    """Non-policy edits bump version only; autonomy edits bump policy_version."""

    async def body(sessions: async_sessionmaker[AsyncSession]) -> None:
        agent_id = await seed_agent(sessions)
        async with sessions.begin() as session:
            enrollment_result = await enroll_workflow_in(session, agent_id, PILOT, ADA, FORGES)
            assert enrollment_result.version == 1
            team = await coworker_team_store.read_team_for_agent_in(session, agent_id)
            assert team is not None
            assert team.seeded_ci_work_type_id is not None
            verdict_item, normal_req, _none, _verdict_gov = await _seed_scheduled_work_item(
                session,
                agent_id=agent_id,
                team_id=team.id if stamped else None,
                work_type_id=team.seeded_ci_work_type_id if stamped else None,
                verdict_team_id=team.id,
                verdict_work_type_id=team.seeded_ci_work_type_id,
                policy_version=team.policy_version,
                with_recovery=False,
                issue_number=ISSUE_NUMBER,
            )
            recovery_item, _failed_req, recovery_req, _rec_gov = await _seed_scheduled_work_item(
                session,
                agent_id=agent_id,
                team_id=team.id if stamped else None,
                work_type_id=team.seeded_ci_work_type_id if stamped else None,
                verdict_team_id=team.id,
                verdict_work_type_id=team.seeded_ci_work_type_id,
                policy_version=team.policy_version,
                with_recovery=True,
                issue_number=ISSUE_NUMBER + 1,
            )
            decision_item, asking_req, _none2, item = await _seed_scheduled_work_item(
                session,
                agent_id=agent_id,
                team_id=team.id if stamped else None,
                work_type_id=team.seeded_ci_work_type_id if stamped else None,
                policy_version=team.policy_version,
                seed_verdict=False,
                with_recovery=False,
                issue_number=ISSUE_NUMBER + 2,
            )
            assert recovery_req is not None
            effective = await PostgresPolicySettings(sessions).resolve_in(session, agent_id, PILOT)
            proposed = await factory_decisions.propose_scope(
                session,
                request_id=asking_req.id,
                item=item,
                classification=SHARED,
                effective=effective,
                patch=PATCH,
                base_sha=BASE_SHA,
            )
            assert isinstance(proposed, factory_decisions.DecisionPending)
            decision_view = proposed.view
            assert decision_view.offered == ("once", "always")

        targets = (
            (normal_req.id, verdict_item.conversation_id),
            (recovery_req.id, recovery_item.conversation_id),
        )

        # Both normal and recovered verdicts pass before any edit.
        async with sessions.begin() as session:
            for req_id, conv_id in targets:
                req = await session.get(ExecutionRequest, req_id)
                assert req is not None
                await factory_publication_scope.require_scope_verdict(
                    session,
                    request=req,
                    agent_id=agent_id,
                    conversations=(conv_id,),
                    base_sha=BASE_SHA,
                    patch=PATCH,
                )

        # Non-policy edit bumps version only; policy_version stays 1.
        async with sessions.begin() as session:
            patched = await coworker_team_store.patch_team_in(
                session,
                team.id,
                coworker_team_store.TeamPatch(
                    name="Renamed team",
                    description="Updated non-policy metadata",
                    default_question_policy="Ask on Slack.",
                ),
                expected_version=team.version,
                actor=GRACE,
            )
            assert isinstance(patched, coworker_team_store.TeamWritten)
            assert patched.changed is True
            assert patched.team.version == team.version + 1
            assert patched.team.policy_version == 1

        # Normal and recovered verdicts remain valid after the non-policy edit.
        async with sessions.begin() as session:
            for req_id, conv_id in targets:
                req = await session.get(ExecutionRequest, req_id)
                assert req is not None
                await factory_publication_scope.require_scope_verdict(
                    session,
                    request=req,
                    agent_id=agent_id,
                    conversations=(conv_id,),
                    base_sha=BASE_SHA,
                    patch=PATCH,
                )

        # Pending decision offer stays valid and applies "always" cleanly without stale refresh.
        governed = factory_decisions.InMemoryGovernedWorkItems(item)
        applied = await factory_decisions.apply_decision(
            sessions,
            Decision(
                work_item_id=decision_item.id,
                question_id=decision_view.id,
                question_version=decision_view.question_version,
                choice="always",
                displayed_level=AutonomyLevel.AUTONOMOUS,
                actor=GRACE,
                receipt=DecisionReceipt(surface="console", source_id="non-policy-valid"),
            ),
            governed=governed,
        )
        assert isinstance(applied.result, AlwaysAllowed), applied.result
        assert applied.result.policy_version == 2

        # Autonomy edit bumped policy_version to 2: normal and recovered verdicts are refused.
        async with sessions.begin() as session:
            for req_id, conv_id in targets:
                req = await session.get(ExecutionRequest, req_id)
                assert req is not None
                with pytest.raises(PublicationLineageConflict) as exc_info:
                    await factory_publication_scope.require_scope_verdict(
                        session,
                        request=req,
                        agent_id=agent_id,
                        conversations=(conv_id,),
                        base_sha=BASE_SHA,
                        patch=PATCH,
                    )
                assert exc_info.value.code == factory_publication_scope.VERDICT_REQUIRED

    _run_async(body)
    _assert_zero_legacy_rows()


@pytest.mark.parametrize("second_repo_via", ["scope", "member_binding"])
def test_multi_repository_work_type_offers_once_only_and_refuses_always(
    cutover_env: None, second_repo_via: str
) -> None:
    """A work type carrying another enabled trigger across a second repo refuses always."""

    async def body(sessions: async_sessionmaker[AsyncSession]) -> None:
        agent_id = await seed_agent(sessions)
        async with sessions.begin() as session:
            await enroll_workflow_in(session, agent_id, PILOT, ADA, FORGES)
            team = await coworker_team_store.read_team_for_agent_in(session, agent_id)
            assert team is not None
            assert team.seeded_ci_work_type_id is not None
            assert team.seeded_selected_work_type_id is not None

            # Move the enabled label trigger onto the CI work type.
            selected_wt = next(
                wt for wt in team.work_types if wt.id == team.seeded_selected_work_type_id
            )
            updated = await coworker_team_store.upsert_work_type_in(
                session,
                team.id,
                selected_wt.id,
                coworker_team_store.WorkTypeSpec(
                    slug=selected_wt.slug,
                    name=selected_wt.name,
                    objective=selected_wt.objective,
                    acceptable_result=selected_wt.acceptable_result,
                    admission_rule=selected_wt.admission_rule,
                    triggers=(
                        coworker_team_store.TriggerSpec(trigger_kind="slack_kickoff"),
                        coworker_team_store.TriggerSpec(trigger_kind="manual_api"),
                    ),
                ),
                expected_version=team.version,
                actor=ADA,
                forges=FORGES,
            )
            assert isinstance(updated, coworker_team_store.TeamWritten)
            ci_wt = next(
                wt for wt in updated.team.work_types if wt.id == team.seeded_ci_work_type_id
            )
            updated = await coworker_team_store.upsert_work_type_in(
                session,
                team.id,
                ci_wt.id,
                coworker_team_store.WorkTypeSpec(
                    slug=ci_wt.slug,
                    name=ci_wt.name,
                    objective=ci_wt.objective,
                    acceptable_result=ci_wt.acceptable_result,
                    admission_rule=ci_wt.admission_rule,
                    triggers=(
                        coworker_team_store.TriggerSpec(trigger_kind="ci_workflow", workflow=PILOT),
                        coworker_team_store.TriggerSpec(trigger_kind="label"),
                    ),
                    autonomy_override=PILOT_CI_OVERRIDE,
                ),
                expected_version=updated.team.version,
                actor=ADA,
                forges=FORGES,
            )
            assert isinstance(updated, coworker_team_store.TeamWritten)

            if second_repo_via == "scope":
                patched = await coworker_team_store.patch_team_in(
                    session,
                    team.id,
                    coworker_team_store.TeamPatch(
                        scopes=(
                            coworker_team_store.ScopeSpec(
                                resource_kind="repository",
                                provider_kind="github",
                                host="github.com",
                                external_id=OTHER_REPO,
                                display_name=OTHER_REPO,
                            ),
                        )
                    ),
                    expected_version=updated.team.version,
                    actor=ADA,
                )
                assert isinstance(patched, coworker_team_store.TeamWritten)
                current_team = patched.team
            else:
                session.add(
                    AgentChannel(
                        id=uuid.uuid4(),
                        agent_id=agent_id,
                        tenant_id=DEFAULT_TENANT_ID,
                        kind="github",
                        address=OTHER_REPO,
                    )
                )
                await session.flush()
                current_team = updated.team

            work_item, req, _recovery, item = await _seed_scheduled_work_item(
                session,
                agent_id=agent_id,
                team_id=current_team.id,
                work_type_id=team.seeded_ci_work_type_id,
                policy_version=current_team.policy_version,
            )
            effective = await PostgresPolicySettings(sessions).resolve_in(session, agent_id, PILOT)
            proposed = await factory_decisions.propose_scope(
                session,
                request_id=req.id,
                item=item,
                classification=SHARED,
                effective=effective,
                patch=PATCH,
                base_sha=BASE_SHA,
            )
            assert isinstance(proposed, factory_decisions.DecisionPending)
            view = proposed.view

        assert view.offered == ("once",)
        governed = factory_decisions.InMemoryGovernedWorkItems(item)
        refused = await factory_decisions.apply_decision(
            sessions,
            Decision(
                work_item_id=work_item.id,
                question_id=view.id,
                question_version=view.question_version,
                choice="always",
                displayed_level=AutonomyLevel.AUTONOMOUS,
                actor=GRACE,
                receipt=DecisionReceipt(surface="console", source_id="multi-repo-always"),
            ),
            governed=governed,
        )
        assert refused.result == DecisionRefused(reason="choice_not_offered")

        # Liveness: allow once still resolves it without modifying work-type override.
        once = await factory_decisions.apply_decision(
            sessions,
            Decision(
                work_item_id=work_item.id,
                question_id=view.id,
                question_version=view.question_version,
                choice="once",
                displayed_level=AutonomyLevel.AUTONOMOUS,
                actor=GRACE,
                receipt=DecisionReceipt(surface="console", source_id="multi-repo-once"),
            ),
            governed=governed,
        )
        assert isinstance(once.result, AllowedOnce)
        async with sessions.begin() as session:
            final_team = await coworker_team_store.read_team_for_agent_in(session, agent_id)
            assert final_team is not None
            ci_after = next(
                wt for wt in final_team.work_types if wt.id == team.seeded_ci_work_type_id
            )
            assert ci_after.autonomy_override == PILOT_CI_OVERRIDE

    _run_async(body)
    _assert_zero_legacy_rows()


def test_apply_decision_rechecks_multi_repo_fence_after_offer(cutover_env: None) -> None:
    """Adding a second trigger and repo after offer still blocks always at apply time."""

    async def body(sessions: async_sessionmaker[AsyncSession]) -> None:
        agent_id = await seed_agent(sessions)
        async with sessions.begin() as session:
            await enroll_workflow_in(session, agent_id, PILOT, ADA, FORGES)
            team = await coworker_team_store.read_team_for_agent_in(session, agent_id)
            assert team is not None and team.seeded_ci_work_type_id is not None
            assert team.seeded_selected_work_type_id is not None
            work_item, req, _recovery, item = await _seed_scheduled_work_item(
                session,
                agent_id=agent_id,
                team_id=team.id,
                work_type_id=team.seeded_ci_work_type_id,
                policy_version=team.policy_version,
            )
            effective = await PostgresPolicySettings(sessions).resolve_in(session, agent_id, PILOT)
            proposed = await factory_decisions.propose_scope(
                session,
                request_id=req.id,
                item=item,
                classification=SHARED,
                effective=effective,
                patch=PATCH,
                base_sha=BASE_SHA,
            )
            assert isinstance(proposed, factory_decisions.DecisionPending)
            view = proposed.view
            assert view.offered == ("once", "always")

            # Now expand the CI work type with a label trigger and a second repo scope.
            selected_wt = next(
                wt for wt in team.work_types if wt.id == team.seeded_selected_work_type_id
            )
            updated = await coworker_team_store.upsert_work_type_in(
                session,
                team.id,
                selected_wt.id,
                coworker_team_store.WorkTypeSpec(
                    slug=selected_wt.slug,
                    name=selected_wt.name,
                    objective=selected_wt.objective,
                    acceptable_result=selected_wt.acceptable_result,
                    admission_rule=selected_wt.admission_rule,
                    triggers=(
                        coworker_team_store.TriggerSpec(trigger_kind="slack_kickoff"),
                        coworker_team_store.TriggerSpec(trigger_kind="manual_api"),
                    ),
                ),
                expected_version=team.version,
                actor=ADA,
                forges=FORGES,
            )
            assert isinstance(updated, coworker_team_store.TeamWritten)
            ci_wt = next(
                wt for wt in updated.team.work_types if wt.id == team.seeded_ci_work_type_id
            )
            updated = await coworker_team_store.upsert_work_type_in(
                session,
                team.id,
                ci_wt.id,
                coworker_team_store.WorkTypeSpec(
                    slug=ci_wt.slug,
                    name=ci_wt.name,
                    objective=ci_wt.objective,
                    acceptable_result=ci_wt.acceptable_result,
                    admission_rule=ci_wt.admission_rule,
                    triggers=(
                        coworker_team_store.TriggerSpec(trigger_kind="ci_workflow", workflow=PILOT),
                        coworker_team_store.TriggerSpec(trigger_kind="label"),
                    ),
                    autonomy_override=PILOT_CI_OVERRIDE,
                ),
                expected_version=updated.team.version,
                actor=ADA,
                forges=FORGES,
            )
            assert isinstance(updated, coworker_team_store.TeamWritten)
            patched = await coworker_team_store.patch_team_in(
                session,
                team.id,
                coworker_team_store.TeamPatch(
                    scopes=(
                        coworker_team_store.ScopeSpec(
                            resource_kind="repository",
                            provider_kind="github",
                            host="github.com",
                            external_id=OTHER_REPO,
                            display_name=OTHER_REPO,
                        ),
                    )
                ),
                expected_version=updated.team.version,
                actor=ADA,
            )
            assert isinstance(patched, coworker_team_store.TeamWritten)
            assert patched.team.policy_version == team.policy_version

        governed = factory_decisions.InMemoryGovernedWorkItems(item)
        refused = await factory_decisions.apply_decision(
            sessions,
            Decision(
                work_item_id=work_item.id,
                question_id=view.id,
                question_version=view.question_version,
                choice="always",
                displayed_level=AutonomyLevel.AUTONOMOUS,
                actor=GRACE,
                receipt=DecisionReceipt(surface="console", source_id="post-offer-fence"),
            ),
            governed=governed,
        )
        assert refused.result == DecisionRefused(reason="choice_not_offered")

    _run_async(body)
    _assert_zero_legacy_rows()


def test_stamped_work_type_resolves_its_own_team_after_agent_reassignment(
    cutover_env: None,
) -> None:
    """Decisions and publication scope follow work_item.work_type_id across team moves."""

    async def body(sessions: async_sessionmaker[AsyncSession]) -> None:
        agent_id = await seed_agent(sessions)
        async with sessions.begin() as session:
            await enroll_workflow_in(session, agent_id, PILOT, ADA, FORGES)
            team_a = await coworker_team_store.read_team_for_agent_in(session, agent_id)
            assert team_a is not None and team_a.seeded_ci_work_type_id is not None
            verdict_item, verdict_req, _recovery0, _verdict_gov = await _seed_scheduled_work_item(
                session,
                agent_id=agent_id,
                team_id=team_a.id,
                work_type_id=team_a.seeded_ci_work_type_id,
                policy_version=team_a.policy_version,
                issue_number=ISSUE_NUMBER,
            )
            work_item, req, _recovery, item = await _seed_scheduled_work_item(
                session,
                agent_id=agent_id,
                team_id=team_a.id,
                work_type_id=team_a.seeded_ci_work_type_id,
                policy_version=team_a.policy_version,
                seed_verdict=False,
                issue_number=ISSUE_NUMBER + 1,
            )
            effective = await PostgresPolicySettings(sessions).resolve_in(session, agent_id, PILOT)
            proposed = await factory_decisions.propose_scope(
                session,
                request_id=req.id,
                item=item,
                classification=SHARED,
                effective=effective,
                patch=PATCH,
                base_sha=BASE_SHA,
            )
            assert isinstance(proposed, factory_decisions.DecisionPending)
            view = proposed.view

            # Move the agent off Team A into a brand-new Team B with different policy settings.
            unassigned = await coworker_team_store.patch_team_in(
                session,
                team_a.id,
                coworker_team_store.TeamPatch(member_agent_ids=()),
                expected_version=team_a.version,
                actor=ADA,
            )
            assert isinstance(unassigned, coworker_team_store.TeamWritten)
            team_b = await coworker_team_store.create_team_in(
                session,
                coworker_team_store.TeamCreate(
                    tenant_id=DEFAULT_TENANT_ID,
                    slug=f"other-{agent_id.hex[:8]}",
                    name="Other team",
                    member_agent_ids=(agent_id,),
                    default_autonomy_level=AutonomyLevel.OFF,
                ),
                ADA,
            )
            # Ensure agent row lock order stays valid on subsequent checks.
            assert await session.scalar(select(Agent.id).where(Agent.id == agent_id)) == agent_id

        # Publication verdict against Team A still passes even though agent moved to Team B.
        async with sessions.begin() as session:
            req_row = await session.get(ExecutionRequest, verdict_req.id)
            assert req_row is not None
            await factory_publication_scope.require_scope_verdict(
                session,
                request=req_row,
                agent_id=agent_id,
                conversations=(verdict_item.conversation_id,),
                base_sha=BASE_SHA,
                patch=PATCH,
            )

        # Answering "always" updates Team A's work type, leaving Team B untouched.
        governed = factory_decisions.InMemoryGovernedWorkItems(item)
        applied = await factory_decisions.apply_decision(
            sessions,
            Decision(
                work_item_id=work_item.id,
                question_id=view.id,
                question_version=view.question_version,
                choice="always",
                displayed_level=AutonomyLevel.AUTONOMOUS,
                actor=GRACE,
                receipt=DecisionReceipt(surface="console", source_id="moved-agent-always"),
            ),
            governed=governed,
        )
        assert isinstance(applied.result, AlwaysAllowed)
        assert applied.result.policy_version == team_a.policy_version + 1

        async with sessions.begin() as session:
            team_a_after = await coworker_team_store.read_team_in(session, team_a.id)
            team_b_after = await coworker_team_store.read_team_in(session, team_b.id)
            ci_a = next(
                wt for wt in team_a_after.work_types if wt.id == team_a.seeded_ci_work_type_id
            )
            assert ci_a.autonomy_override == AutonomyLevel.AUTONOMOUS
            assert team_a_after.policy_version == team_a.policy_version + 1
            assert team_b_after.policy_version == team_b.policy_version

    _run_async(body)
    _assert_zero_legacy_rows()


def test_first_guided_put_provisions_team_at_version_one(
    api_stack: tuple[TestClient, uuid.UUID, uuid.UUID],
) -> None:
    """First Guided PUT at expected_version=0 provisions the team at version 1."""

    client, _tenant_id, agent_id = api_stack
    headers = {"X-API-Key": get_settings().api_key}
    before = client.get(f"/agents/{agent_id}/factory-autonomy", headers=headers)
    assert before.status_code == 200, before.text
    assert before.json()["version"] == 0
    assert before.json()["default"]["level"] == int(INITIAL_FACTORY_LEVEL)

    put_resp = client.put(
        f"/agents/{agent_id}/factory-autonomy/default",
        headers=headers,
        json={"level": int(INITIAL_FACTORY_LEVEL), "expected_version": 0},
    )
    assert put_resp.status_code == 200, put_resp.text
    body = put_resp.json()
    assert body["version"] == 1
    assert body["default"]["level"] == int(INITIAL_FACTORY_LEVEL)
    assert body["default"]["updated_by"] is not None

    async def read_team() -> coworker_team_store.TeamReadback | None:
        async with client.app.state.sessionmaker.begin() as session:
            return await coworker_team_store.read_team_for_agent_in(session, agent_id)

    team = client.portal.call(read_team)
    assert team is not None
    assert (team.version, team.policy_version, team.default_autonomy_level) == (
        1,
        1,
        INITIAL_FACTORY_LEVEL,
    )
    _assert_zero_legacy_rows()


def test_scope_endpoint_uses_stamped_work_type_after_reassignment(
    api_stack: tuple[TestClient, uuid.UUID, uuid.UUID],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """POST /work-items/scope uses stamped work_type_id instead of the agent's current team."""

    client, tenant_id, agent_id = api_stack
    contract_patch = modify("apps/api/src/curie_api/approval_principal.py").encode()
    opener = Opener(DictFiles(SCOPE_CATALOG))
    monkeypatch.setattr(work_item_issue, "scope_base_files", lambda _s, _c, _i: opener)

    async def seed_reassigned() -> tuple[uuid.UUID, uuid.UUID, uuid.UUID, uuid.UUID]:
        async with client.app.state.sessionmaker.begin() as session:
            await enroll_workflow_in(session, agent_id, PILOT, ADA, FORGES)
            team_a = await coworker_team_store.read_team_for_agent_in(session, agent_id)
            assert team_a is not None and team_a.seeded_ci_work_type_id is not None
            work_item, req, _rec, _gov = await _seed_scheduled_work_item(
                session,
                agent_id=agent_id,
                tenant_id=tenant_id,
                team_id=team_a.id,
                work_type_id=team_a.seeded_ci_work_type_id,
                policy_version=team_a.policy_version,
                seed_verdict=False,
                issue_number=ISSUE_NUMBER + 10,
                patch=contract_patch,
            )
            # Reassign the agent to Team B with the same workflow enrolled at Autonomous.
            unassigned = await coworker_team_store.patch_team_in(
                session,
                team_a.id,
                coworker_team_store.TeamPatch(member_agent_ids=()),
                expected_version=team_a.version,
                actor=ADA,
            )
            assert isinstance(unassigned, coworker_team_store.TeamWritten)
            team_b = await coworker_team_store.create_team_in(
                session,
                coworker_team_store.TeamCreate(
                    tenant_id=team_a.tenant_id,
                    slug=f"scope-b-{agent_id.hex[:8]}",
                    name="Scope Team B",
                    member_agent_ids=(agent_id,),
                    default_autonomy_level=AutonomyLevel.AUTONOMOUS,
                ),
                ADA,
            )
            enrolled_b = await coworker_team_store.enroll_ci_workflow_in(
                session,
                team_b.id,
                PILOT,
                AutonomyLevel.AUTONOMOUS,
                ADA,
                FORGES,
            )
            assert enrolled_b.changed is True
            return work_item.id, req.id, team_a.id, team_a.seeded_ci_work_type_id

    work_item_id, request_id, team_a_id, team_a_wt_id = client.portal.call(seed_reassigned)
    worker_headers = {"X-Curie-Worker-Token": get_settings().internal_worker_token}
    minted = client.post(
        "/v1/internal/work-items/issue-read/context",
        headers=worker_headers,
        json={"execution_request_id": str(request_id), "publication_recovery": False},
    )
    assert minted.status_code == 200, minted.text

    scoped = client.post(
        "/work-items/scope",
        headers={"X-Curie-Issue-Read": minted.json()["capability"]},
        json={
            "patch": contract_patch.decode("utf-8"),
            "category": "implementation",
            "evidence": ["touches approval principal contract"],
            "required_level": 2,
        },
    )
    assert scoped.status_code == 200, scoped.text
    payload = scoped.json()
    assert payload["outcome"] == "decision_pending", payload

    async def inspect_offer() -> tuple[FactoryWorkItemDecision, ExecutionRequest]:
        async with client.app.state.sessionmaker.begin() as session:
            decision_row = await session.scalar(
                select(FactoryWorkItemDecision).where(
                    FactoryWorkItemDecision.work_item_id == work_item_id
                )
            )
            req_row = await session.get(ExecutionRequest, request_id)
            assert decision_row is not None and req_row is not None
            return decision_row, req_row

    decision_row, req_row = client.portal.call(inspect_offer)
    assert decision_row.effective_level == int(PILOT_CI_OVERRIDE)
    assert decision_row.offered_policy_version == 1
    assert isinstance(req_row.publication_scope_verdict, dict)
    assert req_row.publication_scope_verdict["kind"] == "decision_offer"
    assert req_row.publication_scope_verdict["team_id"] == str(team_a_id)
    assert req_row.publication_scope_verdict["work_type_id"] == str(team_a_wt_id)
    _assert_zero_legacy_rows()


def test_newer_ci_failure_and_always_answer_race_without_deadlock(cutover_env: None) -> None:
    """Scheduled observer and always apply follow the same lock order without deadlocking."""

    async def body(sessions: async_sessionmaker[AsyncSession]) -> None:
        agent_id = await seed_agent(sessions)
        initial_failed_at = datetime.now(UTC) - timedelta(minutes=10)
        newer_failed_at = datetime.now(UTC) - timedelta(minutes=1)
        work_item_key = f"race-key:{agent_id.hex}"

        async with sessions.begin() as session:
            await enroll_workflow_in(session, agent_id, PILOT, ADA, FORGES)
            team = await coworker_team_store.read_team_for_agent_in(session, agent_id)
            assert team is not None and team.seeded_ci_work_type_id is not None
            work_item, req, _rec, item = await _seed_scheduled_work_item(
                session,
                agent_id=agent_id,
                team_id=team.id,
                work_type_id=team.seeded_ci_work_type_id,
                policy_version=team.policy_version,
                seed_verdict=False,
                issue_number=ISSUE_NUMBER + 20,
                failed_at=initial_failed_at,
                work_item_key=work_item_key,
            )
            binding_id = await session.scalar(
                select(AgentChannel.id).where(
                    AgentChannel.agent_id == agent_id,
                    AgentChannel.kind == "github",
                    AgentChannel.address == REPO,
                )
            )
            assert binding_id is not None
            effective = await PostgresPolicySettings(sessions).resolve_in(session, agent_id, PILOT)
            proposed = await factory_decisions.propose_scope(
                session,
                request_id=req.id,
                item=item,
                classification=SHARED,
                effective=effective,
                patch=PATCH,
                base_sha=BASE_SHA,
            )
            assert isinstance(proposed, factory_decisions.DecisionPending)
            decision_view = proposed.view

        observer_has_item_lock = asyncio.Event()
        newer_head = "deadbeef" + "0" * 32
        newer_admission = ScheduledAdmission(
            repository=REPOSITORY,
            wrapper=WrapperRun(workflow_id=WORKFLOW_ID, run_id=9200, attempt=1, cron="0 3 * * *"),
            target_ref="main",
            child=ChildRun(workflow_id=77, run_id=9201, attempt=1),
            head_sha=newer_head,
            failing_test=FailingTest(job="test", assertion="contract holds"),
            work_item_key=work_item_key,
        )

        async def wait_for_blocked_locker(holder_pid: int) -> None:
            deadline = time.monotonic() + 5.0
            while time.monotonic() < deadline:
                async with sessions() as probe:
                    waiting = await probe.scalar(
                        text(
                            "SELECT count(*) FROM pg_stat_activity "
                            "WHERE datname = current_database() "
                            "AND pid <> :holder_pid "
                            "AND wait_event_type = 'Lock' "
                            "AND state = 'active'"
                        ),
                        {"holder_pid": holder_pid},
                    )
                if waiting and waiting >= 1:
                    return
            raise AssertionError(
                "apply_decision did not block waiting on factory_scheduled_items lock"
            )

        async def run_observer() -> None:
            async with sessions() as session:
                holder_pid = await session.scalar(text("SELECT pg_backend_pid()"))
                assert isinstance(holder_pid, int)
                await session.scalar(
                    select(Agent.id)
                    .where(Agent.id == agent_id)
                    .with_for_update(read=True, key_share=True)
                )
                await factory_scheduled_intake.ScheduledItems.lock(session, [newer_admission])
                observer_has_item_lock.set()
                await wait_for_blocked_locker(holder_pid)
                current = await PostgresPolicySettings(sessions).resolve_in(
                    session, agent_id, PILOT
                )
                admit = factory_scheduled_intake.ScheduledItems(
                    sessions,
                    agent_id=agent_id,
                    binding_id=binding_id,
                    policy=current,
                    wrapper_created_at=newer_failed_at,
                )
                await admit.write(session, newer_admission)
                await session.commit()

        async def run_apply() -> factory_decisions.ApplyOutcome:
            await observer_has_item_lock.wait()
            return await factory_decisions.apply_decision(
                sessions,
                Decision(
                    work_item_id=work_item.id,
                    question_id=decision_view.id,
                    question_version=decision_view.question_version,
                    choice="always",
                    displayed_level=AutonomyLevel.AUTONOMOUS,
                    actor=GRACE,
                    receipt=DecisionReceipt(surface="console", source_id="race-always-vs-ci"),
                ),
                governed=factory_decisions.ScheduledGovernedWorkItems(),
            )

        _obs_result, applied = await asyncio.gather(run_observer(), run_apply())
        assert isinstance(applied.result, AlwaysAllowed), applied.result
        assert applied.result.policy_version == 2

        async with sessions.begin() as session:
            sched_row = await session.scalar(
                select(FactoryScheduledItem).where(
                    FactoryScheduledItem.work_item_id == work_item.id
                )
            )
            assert sched_row is not None
            assert sched_row.failed_head_sha == newer_head
            signal_run = await session.scalar(
                select(FactoryScheduledSignal.wrapper_run_id).where(
                    FactoryScheduledSignal.item_id == sched_row.id,
                    FactoryScheduledSignal.wrapper_run_id == 9200,
                )
            )
            assert signal_run == 9200
            after_team = await coworker_team_store.read_team_for_agent_in(session, agent_id)
            assert after_team is not None
            ci_wt = next(wt for wt in after_team.work_types if wt.id == team.seeded_ci_work_type_id)
            assert ci_wt.autonomy_override == AutonomyLevel.AUTONOMOUS

    _run_async(body)
    _assert_zero_legacy_rows()


def test_equal_version_team_reassignment_invalidates_recovery_verdict_and_always_offer(
    cutover_env: None,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Reassigning a pre-cutover agent to another team at the same version invalidates both."""

    contract_patch = modify("apps/api/src/curie_api/approval_principal.py").encode()
    opener = Opener(DictFiles(SCOPE_CATALOG))
    monkeypatch.setattr(hosts, "governed_base_files", lambda *_a, **_kw: opener)

    async def body(sessions: async_sessionmaker[AsyncSession]) -> None:
        # Part A: recovered publication producer + verifier across same-version reassignment.
        agent_rec = await seed_agent(sessions)
        async with sessions.begin() as session:
            await enroll_workflow_in(session, agent_rec, PILOT, ADA, FORGES)
            team_a = await coworker_team_store.read_team_for_agent_in(session, agent_rec)
            assert team_a is not None and team_a.seeded_ci_work_type_id is not None
            # Bump Team A to policy_version=2 with Autonomous override so recovery proceeds.
            bumped = await coworker_team_store.set_work_type_autonomy_in(
                session,
                team_a.id,
                team_a.seeded_ci_work_type_id,
                AutonomyLevel.AUTONOMOUS,
                1,
                ADA,
            )
            assert bumped.version == 2
            rec_item, _failed_req, recovery_req, _rec_gov = await _seed_scheduled_work_item(
                session,
                agent_id=agent_rec,
                team_id=None,
                work_type_id=None,
                policy_version=2,
                seed_verdict=False,
                with_recovery=True,
                issue_number=ISSUE_NUMBER + 30,
                patch=contract_patch,
            )
            assert recovery_req is not None

        pub_create = PublicationCreate(
            deployment_id=uuid.uuid4(),
            conversation_id=rec_item.conversation_id,
            repo_full_name=REPO,
            author="fixture-runner",
            summary="Recovered contract repair",
            reply_kind="github",
            reply_channel=REPO,
            dedupe_key=f"rec-verdict-{recovery_req.id}",
            base_sha=BASE_SHA,
            work_item_request_id=recovery_req.id,
            work_item_runtime_epoch=7,
            patch_b64=base64.b64encode(contract_patch).decode("ascii"),
            changed_paths=["apps/api/src/curie_api/approval_principal.py"],
            validated_changes=[
                ValidatedPublicationChange(
                    path="apps/api/src/curie_api/approval_principal.py", status="modified"
                )
            ],
        )
        async with httpx.AsyncClient() as http_client:
            await factory_publication_scope.record_scope_verdict(
                sessions,
                get_settings(),
                http_client,
                pub_create,
                contract_patch,
                agent_id=agent_rec,
                conversation_id=rec_item.conversation_id,
            )

        # Producer recorded team_id and work_type_id, and verifier accepts on Team A (version 2).
        async with sessions.begin() as session:
            req_row = await session.get(ExecutionRequest, recovery_req.id)
            assert req_row is not None and isinstance(req_row.publication_scope_verdict, dict)
            assert req_row.publication_scope_verdict["reason"] == "policy"
            assert req_row.publication_scope_verdict["policy_version"] == 2
            assert req_row.publication_scope_verdict["team_id"] == str(team_a.id)
            assert req_row.publication_scope_verdict["work_type_id"] == str(
                team_a.seeded_ci_work_type_id
            )
            await factory_publication_scope.require_scope_verdict(
                session,
                request=req_row,
                agent_id=agent_rec,
                conversations=(rec_item.conversation_id,),
                base_sha=BASE_SHA,
                patch=contract_patch,
            )

            # Reassign agent to Team B with the SAME workflow, policy_version=2, and Off override.
            team_a_cur = await coworker_team_store.read_team_in(session, team_a.id)
            await coworker_team_store.patch_team_in(
                session,
                team_a.id,
                coworker_team_store.TeamPatch(member_agent_ids=()),
                expected_version=team_a_cur.version,
                actor=ADA,
            )
            team_b = await coworker_team_store.create_team_in(
                session,
                coworker_team_store.TeamCreate(
                    tenant_id=DEFAULT_TENANT_ID,
                    slug=f"reassigned-b-{agent_rec.hex[:8]}",
                    name="Reassigned Team B",
                    member_agent_ids=(agent_rec,),
                    default_autonomy_level=AutonomyLevel.OFF,
                ),
                ADA,
            )
            enrolled_b = await coworker_team_store.enroll_ci_workflow_in(
                session, team_b.id, PILOT, AutonomyLevel.OFF, ADA, FORGES
            )
            assert enrolled_b.team.policy_version == 2

        # Equal policy_version=2 on Team B must NOT accept Team A's recovered verdict.
        async with sessions.begin() as session:
            req_row = await session.get(ExecutionRequest, recovery_req.id)
            assert req_row is not None
            with pytest.raises(PublicationLineageConflict) as exc_info:
                await factory_publication_scope.require_scope_verdict(
                    session,
                    request=req_row,
                    agent_id=agent_rec,
                    conversations=(rec_item.conversation_id,),
                    base_sha=BASE_SHA,
                    patch=contract_patch,
                )
            assert exc_info.value.code == factory_publication_scope.VERDICT_REQUIRED

    _run_async(body)
    _assert_zero_legacy_rows()


def test_equal_version_team_reassignment_refreshes_always_offer(cutover_env: None) -> None:
    """Reassigning a pre-cutover agent to another team at equal version refreshes always offers."""

    async def body(sessions: async_sessionmaker[AsyncSession]) -> None:
        agent_offer = await seed_agent(sessions)
        async with sessions.begin() as session:
            await enroll_workflow_in(session, agent_offer, PILOT, ADA, FORGES)
            offer_team_a = await coworker_team_store.read_team_for_agent_in(session, agent_offer)
            assert offer_team_a is not None and offer_team_a.seeded_ci_work_type_id is not None
            bumped_default = await coworker_team_store.set_default_autonomy_in(
                session, offer_team_a.id, AutonomyLevel.TRUSTED, 1, ADA
            )
            assert bumped_default.version == 2
            offer_wi, offer_req, _rec2, offer_gov = await _seed_scheduled_work_item(
                session,
                agent_id=agent_offer,
                team_id=None,
                work_type_id=None,
                policy_version=2,
                seed_verdict=False,
                issue_number=ISSUE_NUMBER + 31,
            )
            effective_a = await PostgresPolicySettings(sessions).resolve_in(
                session, agent_offer, PILOT
            )
            assert (effective_a.level, effective_a.version) == (PILOT_CI_OVERRIDE, 2)
            proposed = await factory_decisions.propose_scope(
                session,
                request_id=offer_req.id,
                item=offer_gov,
                classification=SHARED,
                effective=effective_a,
                patch=PATCH,
                base_sha=BASE_SHA,
            )
            assert isinstance(proposed, factory_decisions.DecisionPending)
            offer_view = proposed.view
            assert offer_view.offered == ("once", "always")

            # Reassign agent to Team B with same workflow at policy_version=2 and Off override.
            offer_a_cur = await coworker_team_store.read_team_in(session, offer_team_a.id)
            await coworker_team_store.patch_team_in(
                session,
                offer_team_a.id,
                coworker_team_store.TeamPatch(member_agent_ids=()),
                expected_version=offer_a_cur.version,
                actor=ADA,
            )
            offer_team_b = await coworker_team_store.create_team_in(
                session,
                coworker_team_store.TeamCreate(
                    tenant_id=DEFAULT_TENANT_ID,
                    slug=f"offer-b-{agent_offer.hex[:8]}",
                    name="Offer Team B",
                    member_agent_ids=(agent_offer,),
                    default_autonomy_level=AutonomyLevel.OFF,
                ),
                ADA,
            )
            enrolled_offer_b = await coworker_team_store.enroll_ci_workflow_in(
                session, offer_team_b.id, PILOT, AutonomyLevel.OFF, ADA, FORGES
            )
            assert enrolled_offer_b.team.policy_version == 2

        stale_outcome = await factory_decisions.apply_decision(
            sessions,
            Decision(
                work_item_id=offer_wi.id,
                question_id=offer_view.id,
                question_version=offer_view.question_version,
                choice="always",
                displayed_level=AutonomyLevel.AUTONOMOUS,
                actor=GRACE,
                receipt=DecisionReceipt(surface="console", source_id="same-version-team-move"),
            ),
            governed=factory_decisions.InMemoryGovernedWorkItems(offer_gov),
        )
        assert isinstance(stale_outcome.result, DecisionStale), stale_outcome.result
        assert stale_outcome.result.question_version == 2
        assert stale_outcome.view is not None
        assert stale_outcome.view.effective.level == AutonomyLevel.OFF

        async with sessions.begin() as session:
            offer_b_after = await coworker_team_store.read_team_in(session, offer_team_b.id)
            assert offer_b_after.policy_version == 2
            (wt_b,) = [
                wt
                for wt in offer_b_after.work_types
                if any(t.trigger_kind == "ci_workflow" and t.enabled for t in wt.triggers)
            ]
            assert wt_b.autonomy_override == AutonomyLevel.OFF

    _run_async(body)
    _assert_zero_legacy_rows()
