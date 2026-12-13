"""Real-Postgres tests for co-worker teams backfill, reconciliation, and route (ADR 0307)."""

from __future__ import annotations

import asyncio
import os
import uuid
from collections.abc import AsyncIterator, Iterator, Sequence
from contextlib import asynccontextmanager, contextmanager
from datetime import UTC, datetime
from typing import Any

import pytest
from coworker_team_support import seed_agent
from curie_api import coworker_backfill, coworker_team_store
from curie_api.auth import CONSOLE_SESSION_COOKIE
from curie_api.config import get_settings
from curie_api.coworker_backfill import Phase1Result
from curie_api.coworker_team_store import SCHEDULED_CI_REPAIR_SLUG
from curie_api.crud import console as crud_console
from curie_api.factory_autonomy import AutonomyLevel, PolicyUpdated
from curie_api.forges.types import Actor
from curie_api.models import (
    DEFAULT_TENANT_ID,
    Agent,
    AgentChannel,
    ConsoleSession,
    CoworkerTeam,
    CoworkerTeamBackfillState,
    CoworkerTeamMember,
    CoworkerWorkType,
    CoworkerWorkTypeTrigger,
    FactoryAutonomyPolicy,
    FactoryAutonomyWorkflow,
    FactoryScheduledItem,
    FactorySlackThread,
    Principal,
    Tenant,
    WorkItem,
)
from curie_api.routers import coworker_team_backfill
from curie_internal.sandbox_token import mint
from fastapi import FastAPI
from fastapi.testclient import TestClient
from sqlalchemy import delete, event, func, insert, select, text, update
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.pool import NullPool

TEST_ORIGIN = "https://testserver"
TEST_ISSUER = "https://idp.example.com"


@asynccontextmanager
async def _sessions() -> AsyncIterator[async_sessionmaker[AsyncSession]]:
    engine = create_async_engine(get_settings().database_url, poolclass=NullPool)
    try:
        yield async_sessionmaker(engine, expire_on_commit=False)
    finally:
        await engine.dispose()


async def _reset_backfill_tables(
    sessions: async_sessionmaker[AsyncSession],
    *,
    tenant_ids: Sequence[uuid.UUID] = (),
) -> None:
    async with sessions.begin() as session:
        await session.execute(
            text(
                "TRUNCATE curie.coworker_team_backfill_state, curie.coworker_teams, "
                "curie.factory_autonomy_policies, curie.factory_autonomy_workflows, "
                "curie.factory_scheduled_items, curie.factory_slack_threads, "
                "curie.work_items, curie.agents CASCADE"
            )
        )
        owned = tuple(tenant_ids)
        if owned:
            principal_ids = select(Principal.id).where(Principal.tenant_id.in_(owned))
            await session.execute(
                delete(ConsoleSession).where(ConsoleSession.principal_id.in_(principal_ids))
            )
            await session.execute(delete(Principal).where(Principal.tenant_id.in_(owned)))
            await session.execute(delete(Tenant).where(Tenant.id.in_(owned)))


@contextmanager
def _oidc_env(issuer: str = TEST_ISSUER) -> Iterator[None]:
    overrides = {
        "CURIE_OIDC_ISSUER": issuer,
        "CURIE_OIDC_AUDIENCE": "curie-example-console",
        "CURIE_OIDC_JWKS_URL": f"{issuer}/.well-known/jwks.json",
        "CURIE_OIDC_REDIRECT_URI": f"{TEST_ORIGIN}/console/auth/callback",
    }
    previous = {key: os.environ.get(key) for key in overrides}
    os.environ.update(overrides)
    get_settings.cache_clear()
    try:
        yield
    finally:
        for key, value in previous.items():
            if value is None:
                os.environ.pop(key, None)
            else:
                os.environ[key] = value
        get_settings.cache_clear()


def _real_backfill_app(sessions: async_sessionmaker[AsyncSession]) -> FastAPI:
    app = FastAPI()
    app.state.sessionmaker = sessions
    app.include_router(coworker_team_backfill.router)
    return app


async def _seed_tenant_with_principal_session(
    sessions: async_sessionmaker[AsyncSession],
    *,
    owned_tenants: list[uuid.UUID],
    issuer: str = TEST_ISSUER,
) -> tuple[uuid.UUID, str]:
    tenant_id = uuid.uuid4()
    owned_tenants.append(tenant_id)
    principal_id = uuid.uuid4()
    async with sessions.begin() as session:
        session.add(Tenant(id=tenant_id, deployment_id=f"acme-{tenant_id.hex[:8]}"))
        await session.flush()
        principal = Principal(
            id=principal_id,
            tenant_id=tenant_id,
            idp_issuer=issuer,
            idp_subject=f"sub-{principal_id.hex[:8]}",
            type="human",
            status="active",
            email=f"admin-{principal_id.hex[:6]}@example.com",
            display_name="Acme Admin",
        )
        session.add(principal)
        await session.flush()
    async with sessions() as session:
        loaded = await session.get(Principal, principal_id)
        assert loaded is not None
        token, _ = await crud_console.create_principal_console_session(session, loaded)
    return tenant_id, token


def _work_item_row(
    *,
    agent_id: uuid.UUID,
    tenant_id: uuid.UUID | None,
    issue_num: int,
    trigger_label: str | None = None,
    team_id: uuid.UUID | None = None,
    work_type_id: uuid.UUID | None = None,
    work_type_source: str | None = None,
    autonomy_level_at_intake: int | None = None,
) -> dict[str, Any]:
    item_id = uuid.uuid4()
    return {
        "id": item_id,
        "tenant_id": tenant_id,
        "tracker_kind": "github",
        "tracker_host": "github.com",
        "tracker_scope_id": "101",
        "tracker_issue_id": str(issue_num),
        "code_host_kind": "github",
        "code_host_host": "github.com",
        "repository_project_id": "101",
        "code_host_installation_id": 202,
        "agent_id": agent_id,
        "repository_path": "acme-corp/acme-bot",
        "conversation_id": f"acme-conv-{item_id.hex[:12]}",
        "trigger_label": trigger_label,
        "team_id": team_id,
        "work_type_id": work_type_id,
        "work_type_source": work_type_source,
        "autonomy_level_at_intake": autonomy_level_at_intake,
    }


def _scheduled_item_row(
    *,
    agent_id: uuid.UUID,
    work_item_id: uuid.UUID,
    issue_num: int,
    workflow_id: int = 42,
) -> dict[str, Any]:
    now = datetime.now(UTC)
    return {
        "id": uuid.uuid4(),
        "code_host_kind": "github",
        "code_host_host": "github.com",
        "repository_project_id": "101",
        "repository_path": "acme-corp/acme-bot",
        "work_item_key": f"acme-test-{issue_num}",
        "generation": 1,
        "agent_id": agent_id,
        "binding_id": uuid.uuid4(),
        "request_id": uuid.uuid4(),
        "policy_level": 2,
        "policy_version": 1,
        "policy_source": "default",
        "wrapper_workflow_id": workflow_id,
        "wrapper_run_id": 10_000 + issue_num,
        "wrapper_attempt": 1,
        "cron": "0 3 * * *",
        "target_ref": "main",
        "child_workflow_id": workflow_id + 1,
        "child_run_id": 20_000 + issue_num,
        "child_attempt": 1,
        "job": "ci-test",
        "assertion": "test_example passes",
        "head_sha": "a" * 40,
        "failed_at": now,
        "failed_head_sha": "a" * 40,
        "issue_number": issue_num,
        "work_item_id": work_item_id,
    }


def _slack_thread_row(
    *,
    agent_id: uuid.UUID,
    work_item_id: uuid.UUID,
    issue_num: int,
    origin: str,
) -> dict[str, Any]:
    return {
        "work_item_id": work_item_id,
        "agent_id": agent_id,
        "channel_identity": "T0EXAMPLE1",
        "channel": "C0EXAMPLE1",
        "root_ts": f"1700000{issue_num:05d}.000100",
        "first_sequence": 1,
        "origin": origin,
    }


def test_backfill_end_to_end_real_postgres(clean_db: None) -> None:
    """Full ADR 0307 black-box proof across Phase 1, reconciliation, tenant scoping, and Phase 2."""
    with _oidc_env():
        engine = create_async_engine(get_settings().database_url, poolclass=NullPool)
        sessions = async_sessionmaker(engine, expire_on_commit=False)
        owned_tenants: list[uuid.UUID] = []
        try:

            async def setup() -> dict[str, Any]:
                await _reset_backfill_tables(sessions)
                tenant_a, principal_a_token = await _seed_tenant_with_principal_session(
                    sessions, owned_tenants=owned_tenants
                )
                tenant_b, _ = await _seed_tenant_with_principal_session(
                    sessions, owned_tenants=owned_tenants
                )

                agent_a1 = await seed_agent(
                    sessions,
                    tenant_id=tenant_a,
                    name="acme-factory-a1",
                    channels=(("github", "acme-corp/acme-bot"),),
                )
                agent_a2 = await seed_agent(
                    sessions,
                    tenant_id=tenant_a,
                    name="acme-factory-a2",
                    channels=(
                        ("github", "acme-corp/acme-service"),
                        ("slack", "C0EXAMPLE1"),
                    ),
                )
                agent_b1 = await seed_agent(
                    sessions,
                    tenant_id=tenant_b,
                    name="acme-factory-b1",
                    channels=(("github", "acme-corp/acme-other"),),
                )
                agent_chat = await seed_agent(
                    sessions,
                    tenant_id=tenant_a,
                    name="acme-chat-only",
                    channels=(("slack", "C0EXAMPLE2"),),
                )

                now = datetime.now(UTC)
                async with sessions.begin() as session:
                    session.add(
                        FactoryAutonomyPolicy(
                            agent_id=agent_a1,
                            default_level=int(AutonomyLevel.TRUSTED),
                            version=5,
                            updated_by_id="U0ADMIN1",
                            updated_by_login="alice",
                            updated_at=now,
                        )
                    )
                    await session.flush()
                    session.add(
                        FactoryAutonomyWorkflow(
                            agent_id=agent_a1,
                            repo_kind="github",
                            repo_host="github.com",
                            repo_project_id="101",
                            workflow_id=42,
                            repo_path="acme-corp/acme-bot",
                            override_level=int(AutonomyLevel.AUTONOMOUS),
                            updated_by_id="U0ADMIN1",
                            updated_by_login="alice",
                            updated_at=now,
                        )
                    )

                    work_items: list[dict[str, Any]] = []
                    scheduled_items: list[dict[str, Any]] = []
                    slack_threads: list[dict[str, Any]] = []
                    issue_num = 1

                    a1_scheduled_ids: list[uuid.UUID] = []
                    a1_label_ids: list[uuid.UUID] = []
                    a1_kickoff_ids: list[uuid.UUID] = []
                    a1_unknown_ids: list[uuid.UUID] = []

                    # 200 scheduled CI items for agent_a1
                    for _ in range(200):
                        item = _work_item_row(
                            agent_id=agent_a1, tenant_id=tenant_a, issue_num=issue_num
                        )
                        work_items.append(item)
                        scheduled_items.append(
                            _scheduled_item_row(
                                agent_id=agent_a1, work_item_id=item["id"], issue_num=issue_num
                            )
                        )
                        a1_scheduled_ids.append(item["id"])
                        issue_num += 1

                    # 200 trigger-label items for agent_a1
                    for _ in range(200):
                        item = _work_item_row(
                            agent_id=agent_a1,
                            tenant_id=tenant_a,
                            issue_num=issue_num,
                            trigger_label="curie:go",
                        )
                        work_items.append(item)
                        a1_label_ids.append(item["id"])
                        issue_num += 1

                    # 100 Slack kickoff items for agent_a1 (trigger_label = NULL)
                    for _ in range(100):
                        item = _work_item_row(
                            agent_id=agent_a1, tenant_id=tenant_a, issue_num=issue_num
                        )
                        work_items.append(item)
                        slack_threads.append(
                            _slack_thread_row(
                                agent_id=agent_a1,
                                work_item_id=item["id"],
                                issue_num=issue_num,
                                origin="kickoff",
                            )
                        )
                        a1_kickoff_ids.append(item["id"])
                        issue_num += 1

                    # 99 unknown-origin items for agent_a1
                    for _ in range(99):
                        item = _work_item_row(
                            agent_id=agent_a1, tenant_id=tenant_a, issue_num=issue_num
                        )
                        work_items.append(item)
                        a1_unknown_ids.append(item["id"])
                        issue_num += 1

                    # 1 null-tenant legacy row belonging to agent_a1
                    null_tenant_item = _work_item_row(
                        agent_id=agent_a1,
                        tenant_id=None,
                        issue_num=issue_num,
                        trigger_label="curie:legacy",
                    )
                    work_items.append(null_tenant_item)
                    issue_num += 1

                    # 300 items for agent_a2 (will be unassigned before Phase 2)
                    a2_item_ids: list[uuid.UUID] = []
                    for i in range(300):
                        item = _work_item_row(
                            agent_id=agent_a2,
                            tenant_id=tenant_a,
                            issue_num=issue_num,
                            trigger_label="curie:go" if i < 150 else None,
                        )
                        work_items.append(item)
                        if 150 <= i < 250:
                            slack_threads.append(
                                _slack_thread_row(
                                    agent_id=agent_a2,
                                    work_item_id=item["id"],
                                    issue_num=issue_num,
                                    origin="kickoff",
                                )
                            )
                        a2_item_ids.append(item["id"])
                        issue_num += 1

                    # 300 items for tenant B agent_b1 (150 scheduled CI + 150 label)
                    b1_scheduled_ids: list[uuid.UUID] = []
                    b1_label_ids: list[uuid.UUID] = []
                    for _ in range(150):
                        item = _work_item_row(
                            agent_id=agent_b1, tenant_id=tenant_b, issue_num=issue_num
                        )
                        work_items.append(item)
                        scheduled_items.append(
                            _scheduled_item_row(
                                agent_id=agent_b1, work_item_id=item["id"], issue_num=issue_num
                            )
                        )
                        b1_scheduled_ids.append(item["id"])
                        issue_num += 1
                    for _ in range(150):
                        item = _work_item_row(
                            agent_id=agent_b1,
                            tenant_id=tenant_b,
                            issue_num=issue_num,
                            trigger_label="curie:go",
                        )
                        work_items.append(item)
                        b1_label_ids.append(item["id"])
                        issue_num += 1

                    assert len(work_items) == 1200
                    await session.execute(insert(WorkItem).values(work_items))
                    await session.execute(insert(FactoryScheduledItem).values(scheduled_items))
                    await session.execute(insert(FactorySlackThread).values(slack_threads))

                # 1. Run Phase 1 via real coworker_team_store.ensure_default_team_in.
                phase1 = await coworker_backfill.backfill_agents_phase1(sessions)
                assert phase1 == Phase1Result(ran=True, teams_created=3, work_types_created=6)

                async with sessions() as session:
                    team_a1 = await coworker_team_store.read_team_for_agent_in(session, agent_a1)
                    team_a2 = await coworker_team_store.read_team_for_agent_in(session, agent_a2)
                    team_b1 = await coworker_team_store.read_team_for_agent_in(session, agent_b1)
                    team_chat = await coworker_team_store.read_team_for_agent_in(
                        session, agent_chat
                    )
                    assert team_a1 is not None
                    assert team_a2 is not None
                    assert team_b1 is not None
                    assert team_chat is None

                    assert team_a1.default_autonomy_level == AutonomyLevel.TRUSTED
                    assert team_a1.policy_version == 5
                    assert team_a1.seeded_selected_work_type_id is not None
                    assert team_a1.seeded_ci_work_type_id is not None
                    ci_wt = next(
                        wt for wt in team_a1.work_types if wt.slug == SCHEDULED_CI_REPAIR_SLUG
                    )
                    assert ci_wt.autonomy_override == AutonomyLevel.AUTONOMOUS
                    assert len(ci_wt.triggers) == 1
                    assert ci_wt.triggers[0].trigger_kind == "ci_workflow"
                    assert ci_wt.triggers[0].workflow is not None
                    assert ci_wt.triggers[0].workflow.workflow_id == 42

                    assert team_a2.default_autonomy_level == AutonomyLevel.GUIDED
                    assert team_a2.policy_version == 1
                    assert team_a2.seeded_selected_work_type_id is not None
                    assert team_a2.seeded_ci_work_type_id is not None

                # Unassign agent_a2 and re-run Phase 1: must NOT re-create a team.
                async with sessions.begin() as session:
                    await session.execute(
                        delete(CoworkerTeamMember).where(CoworkerTeamMember.agent_id == agent_a2)
                    )
                phase1_repeat = await coworker_backfill.backfill_agents_phase1(sessions)
                assert phase1_repeat == Phase1Result(
                    ran=False, teams_created=0, work_types_created=0
                )
                async with sessions() as session:
                    assert (
                        await coworker_team_store.team_id_for_agent_in(session, agent_a2) is None
                    )

                # 2. Simulate an N-1 legacy write on agent_a1 (version=6, level=4, override=3),
                #    AND a conflicting new-pod write + N-1 legacy write on agent_b1.
                later = datetime.now(UTC)
                async with sessions.begin() as session:
                    legacy_a1 = await session.get(FactoryAutonomyPolicy, agent_a1)
                    assert legacy_a1 is not None
                    legacy_a1.default_level = int(AutonomyLevel.AUTONOMOUS)
                    legacy_a1.version = 6
                    legacy_a1.updated_by_id = "U0OLD1"
                    legacy_a1.updated_by_login = "bob"
                    legacy_a1.updated_at = later
                    wf_a1 = (
                        await session.execute(
                            select(FactoryAutonomyWorkflow).where(
                                FactoryAutonomyWorkflow.agent_id == agent_a1
                            )
                        )
                    ).scalar_one()
                    wf_a1.override_level = int(AutonomyLevel.TRUSTED)
                    wf_a1.updated_by_id = "U0OLD1"
                    wf_a1.updated_by_login = "bob"
                    wf_a1.updated_at = later

                    # New-pod write on team_b1 bumps policy_version 1 -> 2, level -> TRUSTED.
                    updated = await coworker_team_store.set_default_autonomy_in(
                        session,
                        team_b1.id,
                        AutonomyLevel.TRUSTED,
                        1,
                        Actor(id="U0NEW1", login="carol"),
                    )
                    assert isinstance(updated, PolicyUpdated)
                    assert updated.version == 2
                    # Concurrent N-1 old-pod write on agent_b1 writes version=2, level=SUPERVISED.
                    session.add(
                        FactoryAutonomyPolicy(
                            agent_id=agent_b1,
                            default_level=int(AutonomyLevel.SUPERVISED),
                            version=2,
                            updated_by_id="U0OLD2",
                            updated_by_login="dave",
                            updated_at=later,
                        )
                    )

                # 3. Delete agent_a1's seeded_ci_work_type_id before Phase 2 so its 200
                #    scheduled CI items are reported in skipped_deleted_work_type.
                async with sessions.begin() as session:
                    await session.execute(
                        delete(CoworkerWorkType).where(
                            CoworkerWorkType.id == team_a1.seeded_ci_work_type_id
                        )
                    )

                return {
                    "principal_a_token": principal_a_token,
                    "agent_a1": agent_a1,
                    "agent_a2": agent_a2,
                    "agent_b1": agent_b1,
                    "team_a1_id": team_a1.id,
                    "team_a1_selected_wt_id": team_a1.seeded_selected_work_type_id,
                    "team_b1_id": team_b1.id,
                    "team_b1_selected_wt_id": team_b1.seeded_selected_work_type_id,
                    "team_b1_ci_wt_id": team_b1.seeded_ci_work_type_id,
                    "a1_scheduled_ids": a1_scheduled_ids,
                    "a1_label_ids": a1_label_ids,
                    "a1_kickoff_ids": a1_kickoff_ids,
                    "a1_unknown_ids": a1_unknown_ids,
                    "null_tenant_item_id": null_tenant_item["id"],
                    "a2_item_ids": a2_item_ids,
                    "b1_scheduled_ids": b1_scheduled_ids,
                    "b1_label_ids": b1_label_ids,
                }

            ctx = asyncio.run(setup())
            app = _real_backfill_app(sessions)
            client = TestClient(app, base_url=TEST_ORIGIN)
            principal_a_headers = {
                "Cookie": f"{CONSOLE_SESSION_COOKIE}={ctx['principal_a_token']}",
                "Origin": TEST_ORIGIN,
            }

            # Loop POST /coworker-teams/backfill as Tenant A's principal with batch_size=250.
            tenant_a_batches: list[dict[str, Any]] = []
            while True:
                resp = client.post(
                    "/coworker-teams/backfill",
                    json={"batch_size": 250},
                    headers=principal_a_headers,
                )
                assert resp.status_code == 200, resp.text
                assert resp.headers.get("cache-control") == "no-store"
                body = resp.json()
                tenant_a_batches.append(body)
                if body["remaining"] == 0:
                    break
                assert len(tenant_a_batches) < 10

            # 600 eligible items for agent_a1 -> 3 batches (250 + 250 + 100).
            # Tenant-scoped principal call must NOT run installation-wide reconciliation.
            assert [b["remaining"] for b in tenant_a_batches] == [350, 100, 0]
            assert [b["legacy_policies_reconciled"] for b in tenant_a_batches] == [0, 0, 0]
            assert [b["teams_created"] for b in tenant_a_batches] == [0, 0, 0]
            assert sum(b["work_items_updated"] for b in tenant_a_batches) == 301
            assert sum(b["work_items_untyped"] for b in tenant_a_batches) == 299
            assert tenant_a_batches[-1]["skipped_no_team"] == 300
            assert tenant_a_batches[-1]["skipped_deleted_work_type"] == 200

            # Idempotent re-run as Tenant A returns remaining=0 and mutates nothing.
            repeat_resp = client.post(
                "/coworker-teams/backfill",
                json={"batch_size": 250},
                headers=principal_a_headers,
            )
            assert repeat_resp.status_code == 200, repeat_resp.text
            assert repeat_resp.json() == {
                "teams_created": 0,
                "work_types_created": 0,
                "legacy_policies_reconciled": 0,
                "work_items_updated": 0,
                "work_items_untyped": 0,
                "skipped_no_team": 300,
                "skipped_deleted_work_type": 200,
                "remaining": 0,
            }

            async def verify_after_tenant_a() -> None:
                async with sessions() as session:
                    state = await session.get(CoworkerTeamBackfillState, 1)
                    assert state is not None
                    assert state.phase1_completed_at is not None
                    # Tenant A's principal call left global reconciliation untouched for Tenant B.
                    assert state.legacy_reconciled_at is None

                    row_a1 = await session.get(CoworkerTeam, ctx["team_a1_id"])
                    assert row_a1 is not None
                    assert row_a1.default_autonomy_level == int(AutonomyLevel.TRUSTED)
                    assert row_a1.version == 1
                    assert row_a1.policy_version == 5

                    row_b1 = await session.get(CoworkerTeam, ctx["team_b1_id"])
                    assert row_b1 is not None
                    assert row_b1.default_autonomy_level == int(AutonomyLevel.TRUSTED)
                    assert row_b1.version == 2
                    assert row_b1.policy_version == 2
                    assert row_b1.legacy_policy_version == 0
                    assert row_b1.updated_by_login == "carol"

                    # Null-tenant legacy row of agent_a1 was backfilled under Tenant A principal.
                    legacy_item = await session.get(WorkItem, ctx["null_tenant_item_id"])
                    assert legacy_item is not None
                    assert legacy_item.tenant_id is None
                    assert legacy_item.team_id == ctx["team_a1_id"]
                    assert legacy_item.work_type_id == ctx["team_a1_selected_wt_id"]
                    assert legacy_item.work_type_source == "derived_backfill"
                    assert legacy_item.autonomy_level_at_intake is None

                    # Slack kickoff rows typed as selected-issue (derived_backfill).
                    kickoff_rows = (
                        await session.execute(
                            select(
                                WorkItem.team_id,
                                WorkItem.work_type_id,
                                WorkItem.work_type_source,
                                WorkItem.autonomy_level_at_intake,
                            ).where(WorkItem.id.in_(ctx["a1_kickoff_ids"]))
                        )
                    ).all()
                    assert len(kickoff_rows) == 100
                    assert all(
                        row
                        == (
                            ctx["team_a1_id"],
                            ctx["team_a1_selected_wt_id"],
                            "derived_backfill",
                            None,
                        )
                        for row in kickoff_rows
                    )

                    # Unknown-origin rows got team_id only, untyped.
                    unknown_rows = (
                        await session.execute(
                            select(
                                WorkItem.team_id,
                                WorkItem.work_type_id,
                                WorkItem.work_type_source,
                                WorkItem.autonomy_level_at_intake,
                            ).where(WorkItem.id.in_(ctx["a1_unknown_ids"]))
                        )
                    ).all()
                    assert len(unknown_rows) == 99
                    assert all(row == (ctx["team_a1_id"], None, None, None) for row in unknown_rows)

                    # Deleted-work-type scheduled rows got team_id stamped, work_type_id NULL.
                    deleted_rows = (
                        await session.execute(
                            select(
                                WorkItem.team_id,
                                WorkItem.work_type_id,
                                WorkItem.work_type_source,
                            ).where(WorkItem.id.in_(ctx["a1_scheduled_ids"]))
                        )
                    ).all()
                    assert len(deleted_rows) == 200
                    assert all(row == (ctx["team_a1_id"], None, None) for row in deleted_rows)

                    # Unassigned agent_a2 items untouched.
                    a2_rows = (
                        await session.execute(
                            select(WorkItem.team_id, WorkItem.work_type_id).where(
                                WorkItem.id.in_(ctx["a2_item_ids"])
                            )
                        )
                    ).all()
                    assert len(a2_rows) == 300
                    assert all(row == (None, None) for row in a2_rows)

                    # Tenant B items completely untouched by Tenant A principal call.
                    b1_rows = (
                        await session.execute(
                            select(WorkItem.team_id, WorkItem.work_type_id).where(
                                WorkItem.id.in_(ctx["b1_scheduled_ids"] + ctx["b1_label_ids"])
                            )
                        )
                    ).all()
                    assert len(b1_rows) == 300
                    assert all(row == (None, None) for row in b1_rows)

            asyncio.run(verify_after_tenant_a())

            # Operator platform-key backfill reconciles both tenants once and backfills Tenant B.
            platform_headers = {"X-API-Key": get_settings().api_key}
            platform_batches: list[dict[str, Any]] = []
            while True:
                resp = client.post(
                    "/coworker-teams/backfill",
                    json={"batch_size": 250},
                    headers=platform_headers,
                )
                assert resp.status_code == 200, resp.text
                assert resp.headers.get("cache-control") == "no-store"
                body = resp.json()
                platform_batches.append(body)
                if body["remaining"] == 0:
                    break
                assert len(platform_batches) < 10

            assert [b["remaining"] for b in platform_batches] == [50, 0]
            assert [b["legacy_policies_reconciled"] for b in platform_batches] == [2, 0]
            assert sum(b["work_items_updated"] for b in platform_batches) == 300
            assert sum(b["work_items_untyped"] for b in platform_batches) == 0
            assert platform_batches[-1]["skipped_no_team"] == 300
            assert platform_batches[-1]["skipped_deleted_work_type"] == 200

            async def verify_after_operator() -> None:
                async with sessions() as session:
                    state = await session.get(CoworkerTeamBackfillState, 1)
                    assert state is not None
                    assert state.legacy_reconciled_at is not None

                    # Second reconciliation call is a no-op returning None.
                    assert (
                        await coworker_backfill.reconcile_legacy_policy_writes_in(session)
                        is None
                    )

                    # agent_a1 received the N-1 legacy write with a single version bump (1 -> 2).
                    row_a1 = await session.get(CoworkerTeam, ctx["team_a1_id"])
                    assert row_a1 is not None
                    assert row_a1.default_autonomy_level == int(AutonomyLevel.AUTONOMOUS)
                    assert row_a1.version == 2
                    assert row_a1.policy_version == 6
                    assert row_a1.legacy_policy_version == 6
                    assert row_a1.updated_by_login == "bob"

                    # agent_b1 preserved its new-pod write and bumped version once (2 -> 3).
                    row_b1 = await session.get(CoworkerTeam, ctx["team_b1_id"])
                    assert row_b1 is not None
                    assert row_b1.default_autonomy_level == int(AutonomyLevel.TRUSTED)
                    assert row_b1.version == 3
                    assert row_b1.policy_version == 3
                    assert row_b1.legacy_policy_version == 2
                    assert row_b1.updated_by_login == "carol"

                    b1_sched = (
                        await session.execute(
                            select(
                                WorkItem.team_id,
                                WorkItem.work_type_id,
                                WorkItem.work_type_source,
                                WorkItem.autonomy_level_at_intake,
                            ).where(WorkItem.id.in_(ctx["b1_scheduled_ids"]))
                        )
                    ).all()
                    assert len(b1_sched) == 150
                    assert all(
                        row
                        == (
                            ctx["team_b1_id"],
                            ctx["team_b1_ci_wt_id"],
                            "derived_backfill",
                            None,
                        )
                        for row in b1_sched
                    )
                    b1_lbl = (
                        await session.execute(
                            select(
                                WorkItem.team_id,
                                WorkItem.work_type_id,
                                WorkItem.work_type_source,
                                WorkItem.autonomy_level_at_intake,
                            ).where(WorkItem.id.in_(ctx["b1_label_ids"]))
                        )
                    ).all()
                    assert len(b1_lbl) == 150
                    assert all(
                        row
                        == (
                            ctx["team_b1_id"],
                            ctx["team_b1_selected_wt_id"],
                            "derived_backfill",
                            None,
                        )
                        for row in b1_lbl
                    )

            asyncio.run(verify_after_operator())
        finally:
            try:
                asyncio.run(_reset_backfill_tables(sessions, tenant_ids=owned_tenants))
            finally:
                asyncio.run(engine.dispose())


def test_backfill_precedence_reconciliation_edges_and_route_guards(clean_db: None) -> None:
    """Verify trigger precedence, workflow reconciliation, immutability, and route guards."""
    with _oidc_env():
        engine = create_async_engine(get_settings().database_url, poolclass=NullPool)
        sessions = async_sessionmaker(engine, expire_on_commit=False)
        owned_tenants: list[uuid.UUID] = []
        try:

            async def setup() -> dict[str, Any]:
                await _reset_backfill_tables(sessions)
                tenant_id, token = await _seed_tenant_with_principal_session(
                    sessions, owned_tenants=owned_tenants
                )
                agent_id = await seed_agent(
                    sessions,
                    tenant_id=tenant_id,
                    name="acme-edge-agent",
                    channels=(("github", "acme-corp/acme-bot"),),
                )
                other_agent = await seed_agent(
                    sessions,
                    tenant_id=tenant_id,
                    name="acme-other-team-agent",
                    channels=(("github", "acme-corp/acme-other"),),
                )

                # Phase 1 creates teams with legacy_policy_version=0, policy_version=1.
                p1 = await coworker_backfill.backfill_agents_phase1(sessions)
                assert p1 == Phase1Result(ran=True, teams_created=2, work_types_created=4)

                async with sessions() as session:
                    team = await coworker_team_store.read_team_for_agent_in(session, agent_id)
                    other_team = await coworker_team_store.read_team_for_agent_in(
                        session, other_agent
                    )
                    assert team is not None and other_team is not None
                    assert team.seeded_ci_work_type_id is not None
                    assert team.seeded_selected_work_type_id is not None

                # Simulate an old-pod first legacy policy write (version=1, level=4) + workflow
                # after Phase 1 seeded legacy_policy_version=0, policy_version=1.
                now = datetime.now(UTC)
                async with sessions.begin() as session:
                    session.add(
                        FactoryAutonomyPolicy(
                            agent_id=agent_id,
                            default_level=int(AutonomyLevel.AUTONOMOUS),
                            version=1,
                            updated_by_id="U0OLD3",
                            updated_by_login="erin",
                            updated_at=now,
                        )
                    )
                    await session.flush()
                    session.add(
                        FactoryAutonomyWorkflow(
                            agent_id=agent_id,
                            repo_kind="github",
                            repo_host="github.com",
                            repo_project_id="101",
                            workflow_id=77,
                            repo_path="acme-corp/acme-bot",
                            override_level=int(AutonomyLevel.SUPERVISED),
                            updated_by_id="U0OLD3",
                            updated_by_login="erin",
                            updated_at=now,
                        )
                    )

                    # 1. Both scheduled item AND trigger_label: scheduled CI must win.
                    both_item = _work_item_row(
                        agent_id=agent_id,
                        tenant_id=tenant_id,
                        issue_num=1,
                        trigger_label="curie:go",
                    )
                    # 2. Slack thread with origin='configured' (not kickoff) + no label: untyped.
                    configured_slack_item = _work_item_row(
                        agent_id=agent_id, tenant_id=tenant_id, issue_num=2
                    )
                    # 3. Already admitted row must remain untouched with autonomy_level_at_intake.
                    admitted_item = _work_item_row(
                        agent_id=agent_id,
                        tenant_id=tenant_id,
                        issue_num=3,
                        trigger_label="curie:go",
                        team_id=team.id,
                        work_type_id=team.seeded_selected_work_type_id,
                        work_type_source="admitted",
                        autonomy_level_at_intake=3,
                    )
                    # 4. Pre-stamped team_id matching agent's team, work_type_id NULL: gets typed.
                    prestamped_same_team = _work_item_row(
                        agent_id=agent_id,
                        tenant_id=tenant_id,
                        issue_num=4,
                        trigger_label="curie:go",
                        team_id=team.id,
                    )
                    # 5. Pre-stamped team_id of another team: never mutated or left in remaining.
                    prestamped_other_team = _work_item_row(
                        agent_id=agent_id,
                        tenant_id=tenant_id,
                        issue_num=5,
                        trigger_label="curie:go",
                        team_id=other_team.id,
                    )
                    await session.execute(
                        insert(WorkItem).values(
                            [
                                both_item,
                                configured_slack_item,
                                admitted_item,
                                prestamped_same_team,
                                prestamped_other_team,
                            ]
                        )
                    )
                    await session.execute(
                        insert(FactoryScheduledItem).values(
                            [
                                _scheduled_item_row(
                                    agent_id=agent_id,
                                    work_item_id=both_item["id"],
                                    issue_num=1,
                                    workflow_id=77,
                                )
                            ]
                        )
                    )
                    await session.execute(
                        insert(FactorySlackThread).values(
                            [
                                _slack_thread_row(
                                    agent_id=agent_id,
                                    work_item_id=configured_slack_item["id"],
                                    issue_num=2,
                                    origin="configured",
                                )
                            ]
                        )
                    )

                return {
                    "token": token,
                    "team_id": team.id,
                    "other_team_id": other_team.id,
                    "ci_wt_id": team.seeded_ci_work_type_id,
                    "selected_wt_id": team.seeded_selected_work_type_id,
                    "both_id": both_item["id"],
                    "configured_slack_id": configured_slack_item["id"],
                    "admitted_id": admitted_item["id"],
                    "prestamped_same_id": prestamped_same_team["id"],
                    "prestamped_other_id": prestamped_other_team["id"],
                }

            ctx = asyncio.run(setup())
            app = _real_backfill_app(sessions)
            client = TestClient(app, base_url=TEST_ORIGIN)
            platform_headers = {"X-API-Key": get_settings().api_key}

            # Auth guards reject unauthenticated, wrong key, scoped token, and bad origin.
            assert client.post("/coworker-teams/backfill", json={}).status_code == 401
            assert (
                client.post(
                    "/coworker-teams/backfill",
                    json={},
                    headers={"X-API-Key": "wrong-key"},
                ).status_code
                == 401
            )
            scoped_token = mint(
                get_settings().api_key,
                agent=str(uuid.uuid4()),
                scope="state",
                exp=4102444800,
            )
            assert (
                client.post(
                    "/coworker-teams/backfill",
                    json={},
                    headers={"X-API-Key": scoped_token},
                ).status_code
                == 401
            )
            assert (
                client.post(
                    "/coworker-teams/backfill",
                    json={},
                    headers={
                        "Cookie": f"{CONSOLE_SESSION_COOKIE}={ctx['token']}",
                        "Origin": "https://evil.example.com",
                    },
                ).status_code
                == 403
            )

            # Invalid payloads rejected with 422 before running backfill.
            for bad_payload in (
                {"batch_size": 0},
                {"batch_size": -1},
                {"batch_size": 2001},
                {"batch_size": "250"},
                {"batch_size": 100, "extra_key": True},
            ):
                bad_resp = client.post(
                    "/coworker-teams/backfill", json=bad_payload, headers=platform_headers
                )
                assert bad_resp.status_code == 422, bad_resp.text

            # Single valid call reconciles baseline=0 -> version=1 legacy write and backfills rows.
            resp = client.post("/coworker-teams/backfill", json={}, headers=platform_headers)
            assert resp.status_code == 200, resp.text
            assert resp.headers.get("cache-control") == "no-store"
            assert resp.json() == {
                "teams_created": 0,
                "work_types_created": 0,
                "legacy_policies_reconciled": 1,
                "work_items_updated": 2,
                "work_items_untyped": 1,
                "skipped_no_team": 0,
                "skipped_deleted_work_type": 0,
                "remaining": 0,
            }

            async def verify() -> None:
                async with sessions() as session:
                    team = await session.get(CoworkerTeam, ctx["team_id"])
                    assert team is not None
                    assert team.default_autonomy_level == int(AutonomyLevel.AUTONOMOUS)
                    assert team.version == 2
                    assert team.policy_version == 2
                    assert team.legacy_policy_version == 1

                    ci_wt = await session.get(CoworkerWorkType, ctx["ci_wt_id"])
                    assert ci_wt is not None
                    assert ci_wt.autonomy_override == int(AutonomyLevel.SUPERVISED)
                    triggers = (
                        await session.execute(
                            select(CoworkerWorkTypeTrigger).where(
                                CoworkerWorkTypeTrigger.work_type_id == ctx["ci_wt_id"],
                                CoworkerWorkTypeTrigger.trigger_kind == "ci_workflow",
                                CoworkerWorkTypeTrigger.enabled.is_(True),
                            )
                        )
                    ).scalars().all()
                    assert len(triggers) == 1
                    assert triggers[0].workflow_id == 77

                    both = await session.get(WorkItem, ctx["both_id"])
                    assert both is not None
                    assert both.team_id == ctx["team_id"]
                    assert both.work_type_id == ctx["ci_wt_id"]
                    assert both.work_type_source == "derived_backfill"

                    configured = await session.get(WorkItem, ctx["configured_slack_id"])
                    assert configured is not None
                    assert configured.team_id == ctx["team_id"]
                    assert configured.work_type_id is None
                    assert configured.work_type_source is None

                    admitted = await session.get(WorkItem, ctx["admitted_id"])
                    assert admitted is not None
                    assert admitted.work_type_source == "admitted"
                    assert admitted.autonomy_level_at_intake == 3

                    same = await session.get(WorkItem, ctx["prestamped_same_id"])
                    assert same is not None
                    assert same.work_type_id == ctx["selected_wt_id"]
                    assert same.work_type_source == "derived_backfill"

                    other = await session.get(WorkItem, ctx["prestamped_other_id"])
                    assert other is not None
                    assert other.team_id == ctx["other_team_id"]
                    assert other.work_type_id is None

                    # Invalid batch_size rejected at the library boundary too.
                    with pytest.raises(ValueError, match="batch_size"):
                        await coworker_backfill.backfill_work_items_batch(
                            sessions, tenant_id=None, batch_size=0
                        )
                    with pytest.raises(ValueError, match="batch_size"):
                        await coworker_backfill.backfill_work_items_batch(
                            sessions, tenant_id=None, batch_size=True
                        )

            asyncio.run(verify())
        finally:
            try:
                asyncio.run(_reset_backfill_tables(sessions, tenant_ids=owned_tenants))
            finally:
                asyncio.run(engine.dispose())


def test_reconciliation_skips_moved_agent_higher_legacy_version(clean_db: None) -> None:
    """Moving an agent with a higher legacy version into another team never raises its autonomy."""

    async def run() -> None:
        async with _sessions() as sessions:
            await _reset_backfill_tables(sessions)
            try:
                agent_a = await seed_agent(
                    sessions, name="acme-team-a", channels=(("github", "acme-corp/acme-a"),)
                )
                agent_b = await seed_agent(
                    sessions, name="acme-team-b", channels=(("github", "acme-corp/acme-b"),)
                )
                now = datetime.now(UTC)
                async with sessions.begin() as session:
                    session.add_all(
                        [
                            FactoryAutonomyPolicy(
                                agent_id=agent_a,
                                default_level=int(AutonomyLevel.SUPERVISED),
                                version=5,
                                updated_by_id="U0ADMIN1",
                                updated_by_login="alice",
                                updated_at=now,
                            ),
                            FactoryAutonomyPolicy(
                                agent_id=agent_b,
                                default_level=int(AutonomyLevel.AUTONOMOUS),
                                version=7,
                                updated_by_id="U0ADMIN1",
                                updated_by_login="alice",
                                updated_at=now,
                            ),
                        ]
                    )

                p1 = await coworker_backfill.backfill_agents_phase1(sessions)
                assert p1 == Phase1Result(ran=True, teams_created=2, work_types_created=4)

                async with sessions() as session:
                    team_a = await coworker_team_store.read_team_for_agent_in(session, agent_a)
                    assert team_a is not None
                    assert team_a.default_autonomy_level == AutonomyLevel.SUPERVISED
                    assert team_a.policy_version == 5

                # Operator moves agent_b into team_a later (assigned_at > created_at).
                async with sessions.begin() as session:
                    await session.execute(
                        delete(CoworkerTeamMember).where(CoworkerTeamMember.agent_id == agent_b)
                    )
                    session.add(
                        CoworkerTeamMember(
                            team_id=team_a.id,
                            tenant_id=team_a.tenant_id,
                            agent_id=agent_b,
                        )
                    )
                    await session.execute(
                        update(CoworkerTeam)
                        .where(CoworkerTeam.id == team_a.id)
                        .values(version=CoworkerTeam.version + 1)
                    )

                batch = await coworker_backfill.backfill_work_items_batch(
                    sessions, tenant_id=None, batch_size=10
                )
                assert batch.legacy_policies_reconciled == 0

                async with sessions() as session:
                    refreshed = await session.get(CoworkerTeam, team_a.id)
                    assert refreshed is not None
                    assert refreshed.default_autonomy_level == int(AutonomyLevel.SUPERVISED)
                    assert refreshed.version == 2
                    assert refreshed.policy_version == 5
                    assert refreshed.legacy_policy_version == 5
            finally:
                await _reset_backfill_tables(sessions)

    asyncio.run(run())


def test_reconciliation_carries_first_rollout_write_without_reteaming_removed_agent(
    clean_db: None,
) -> None:
    """First old-pod write on a Phase-1-skipped agent is carried; removed agents stay unteamed."""

    async def run() -> None:
        async with _sessions() as sessions:
            await _reset_backfill_tables(sessions)
            try:
                agent_chat = await seed_agent(
                    sessions, name="acme-chat-agent", channels=(("slack", "C0EXAMPLE9"),)
                )
                agent_removed = await seed_agent(
                    sessions,
                    name="acme-removed-agent",
                    channels=(("github", "acme-corp/acme-rem"),),
                )
                async with sessions.begin() as session:
                    session.add(
                        FactoryAutonomyPolicy(
                            agent_id=agent_removed,
                            default_level=int(AutonomyLevel.TRUSTED),
                            version=5,
                            updated_by_id="U0ADMIN1",
                            updated_by_login="alice",
                            updated_at=func.now(),
                        )
                    )

                p1 = await coworker_backfill.backfill_agents_phase1(sessions)
                assert p1 == Phase1Result(ran=True, teams_created=1, work_types_created=2)

                # Operator deliberately removes agent_removed from its Phase-1 team.
                async with sessions.begin() as session:
                    await session.execute(
                        delete(CoworkerTeamMember).where(
                            CoworkerTeamMember.agent_id == agent_removed
                        )
                    )

                # An N-1 old pod saves Off (level 0) as version 1 on the chat-only agent.
                async with sessions.begin() as session:
                    session.add(
                        FactoryAutonomyPolicy(
                            agent_id=agent_chat,
                            default_level=int(AutonomyLevel.OFF),
                            version=1,
                            updated_by_id="U0OLD9",
                            updated_by_login="frank",
                            updated_at=func.now(),
                        )
                    )

                batch = await coworker_backfill.backfill_work_items_batch(
                    sessions, tenant_id=None, batch_size=10
                )
                assert batch.legacy_policies_reconciled == 1

                async with sessions() as session:
                    chat_team = await coworker_team_store.read_team_for_agent_in(
                        session, agent_chat
                    )
                    assert chat_team is not None
                    assert chat_team.default_autonomy_level == AutonomyLevel.OFF
                    assert chat_team.policy_version == 1
                    assert chat_team.version == 1

                    assert (
                        await coworker_team_store.team_id_for_agent_in(session, agent_removed)
                        is None
                    )
            finally:
                await _reset_backfill_tables(sessions)

    asyncio.run(run())


async def _wait_for_team_lock_waiter(
    observer: async_sessionmaker[AsyncSession],
    *,
    holder_pid: int,
) -> None:
    """Wait until another session blocks on a lock held by ``holder_pid`` on coworker_teams."""
    for _ in range(500):
        async with observer() as session:
            blocked = await session.scalar(
                text(
                    "SELECT count(*) FROM pg_stat_activity "
                    "WHERE datname = current_database() "
                    "AND wait_event_type = 'Lock' "
                    "AND :holder_pid = ANY(pg_blocking_pids(pid))"
                ),
                {"holder_pid": holder_pid},
            )
            if blocked and int(blocked) > 0:
                return
    raise AssertionError("timed out waiting for backfill task to block on coworker_teams lock")


def test_phase2_and_reconciliation_defer_on_concurrent_membership_removal(clean_db: None) -> None:
    """Concurrent removal between membership read and team lock never stamps or mutates old team."""

    async def run() -> None:
        async with _sessions() as sessions:
            await _reset_backfill_tables(sessions)
            try:
                # Part A: Phase 2 defers work item when agent is removed before team FOR SHARE lock.
                agent_p2 = await seed_agent(
                    sessions, name="acme-race-p2", channels=(("github", "acme-corp/acme-r1"),)
                )
                p1 = await coworker_backfill.backfill_agents_phase1(sessions)
                assert p1 == Phase1Result(ran=True, teams_created=1, work_types_created=2)

                async with sessions.begin() as session:
                    await session.execute(
                        update(CoworkerTeamBackfillState)
                        .where(CoworkerTeamBackfillState.id == 1)
                        .values(legacy_reconciled_at=func.now())
                    )
                    team_p2_id = await coworker_team_store.team_id_for_agent_in(session, agent_p2)
                    assert team_p2_id is not None
                    item_row = _work_item_row(
                        agent_id=agent_p2,
                        tenant_id=DEFAULT_TENANT_ID,
                        issue_num=901,
                        trigger_label="curie:go",
                    )
                    await session.execute(insert(WorkItem).values([item_row]))

                async with sessions.begin() as holder:
                    holder_pid = int((await holder.scalar(text("SELECT pg_backend_pid()"))) or 0)
                    await holder.execute(
                        select(CoworkerTeam.id)
                        .where(CoworkerTeam.id == team_p2_id)
                        .with_for_update()
                    )
                    backfill_task = asyncio.create_task(
                        coworker_backfill.backfill_work_items_batch(
                            sessions, tenant_id=None, batch_size=10
                        )
                    )
                    await _wait_for_team_lock_waiter(sessions, holder_pid=holder_pid)
                    await holder.execute(
                        delete(CoworkerTeamMember).where(CoworkerTeamMember.agent_id == agent_p2)
                    )
                p2_batch = await backfill_task
                assert p2_batch.work_items_updated == 0
                assert p2_batch.work_items_untyped == 0
                assert p2_batch.skipped_no_team == 1
                assert p2_batch.remaining == 0

                async with sessions() as session:
                    item = await session.get(WorkItem, item_row["id"])
                    assert item is not None
                    assert item.team_id is None
                    assert item.work_type_id is None

                # Part B: Reconciliation defers when agent is removed before team FOR UPDATE lock.
                await _reset_backfill_tables(sessions)
                agent_rec = await seed_agent(
                    sessions, name="acme-race-rec", channels=(("github", "acme-corp/acme-r2"),)
                )
                async with sessions.begin() as session:
                    session.add(
                        FactoryAutonomyPolicy(
                            agent_id=agent_rec,
                            default_level=int(AutonomyLevel.SUPERVISED),
                            version=1,
                            updated_by_id="U0ADMIN1",
                            updated_by_login="alice",
                            updated_at=func.now(),
                        )
                    )
                p1_b = await coworker_backfill.backfill_agents_phase1(sessions)
                assert p1_b == Phase1Result(ran=True, teams_created=1, work_types_created=2)

                async with sessions.begin() as session:
                    team_rec_id = await coworker_team_store.team_id_for_agent_in(session, agent_rec)
                    assert team_rec_id is not None
                    await session.execute(
                        update(FactoryAutonomyPolicy)
                        .where(FactoryAutonomyPolicy.agent_id == agent_rec)
                        .values(
                            default_level=int(AutonomyLevel.AUTONOMOUS),
                            version=2,
                            updated_by_id="U0OLD1",
                            updated_by_login="bob",
                            updated_at=func.now(),
                        )
                    )

                async def _run_reconcile() -> int | None:
                    async with sessions.begin() as session:
                        return await coworker_backfill.reconcile_legacy_policy_writes_in(session)

                async with sessions.begin() as holder:
                    holder_pid = int((await holder.scalar(text("SELECT pg_backend_pid()"))) or 0)
                    await holder.execute(
                        select(CoworkerTeam.id)
                        .where(CoworkerTeam.id == team_rec_id)
                        .with_for_update()
                    )
                    rec_task = asyncio.create_task(_run_reconcile())
                    await _wait_for_team_lock_waiter(sessions, holder_pid=holder_pid)
                    await holder.execute(
                        delete(CoworkerTeamMember).where(CoworkerTeamMember.agent_id == agent_rec)
                    )
                reconciled = await rec_task
                assert reconciled == 0

                async with sessions() as session:
                    team_rec = await session.get(CoworkerTeam, team_rec_id)
                    assert team_rec is not None
                    assert team_rec.default_autonomy_level == int(AutonomyLevel.SUPERVISED)
                    assert team_rec.version == 1
                    assert team_rec.policy_version == 1
                    assert team_rec.legacy_policy_version == 1
            finally:
                await _reset_backfill_tables(sessions)

    asyncio.run(run())


def test_reconciliation_is_bounded_in_chunks_and_resumable(clean_db: None) -> None:
    """Reconciliation bounds binds and transactions independently of batch_size and resumes."""

    async def run() -> None:
        engine = create_async_engine(get_settings().database_url, poolclass=NullPool)
        bounded_engine = create_async_engine(
            get_settings().database_url,
            poolclass=NullPool,
            connect_args={"server_settings": {"lock_timeout": "200ms"}},
        )
        sessions = async_sessionmaker(engine, expire_on_commit=False)
        bounded_sessions = async_sessionmaker(bounded_engine, expire_on_commit=False)

        max_binds = 0

        def _observe_binds(
            _conn: Any,
            _cursor: Any,
            _statement: str,
            parameters: Any,
            _context: Any,
            _executemany: bool,
        ) -> None:
            nonlocal max_binds
            if isinstance(parameters, (tuple, list, dict)):
                max_binds = max(max_binds, len(parameters))

        event.listen(bounded_engine.sync_engine, "before_cursor_execute", _observe_binds)
        try:
            await _reset_backfill_tables(sessions)
            total_agents = 505
            agent_ids = sorted(uuid.uuid4() for _ in range(total_agents))
            team_by_agent = {aid: uuid.uuid4() for aid in agent_ids}
            now = datetime.now(UTC)
            async with sessions.begin() as session:
                await session.execute(
                    insert(Agent).values(
                        [
                            {
                                "id": aid,
                                "tenant_id": DEFAULT_TENANT_ID,
                                "name": f"acme-bulk-{idx}",
                            }
                            for idx, aid in enumerate(agent_ids)
                        ]
                    )
                )
                await session.execute(
                    insert(AgentChannel).values(
                        [
                            {
                                "agent_id": aid,
                                "tenant_id": DEFAULT_TENANT_ID,
                                "kind": "github",
                                "address": f"acme-corp/acme-bulk-{idx}",
                            }
                            for idx, aid in enumerate(agent_ids)
                        ]
                    )
                )
                await session.execute(
                    insert(CoworkerTeam).values(
                        [
                            {
                                "id": team_by_agent[aid],
                                "tenant_id": DEFAULT_TENANT_ID,
                                "slug": f"acme-bulk-{idx}-{team_by_agent[aid].hex[:8]}",
                                "name": f"acme-bulk-{idx}",
                                "description": "",
                                "memory_scope_key": f"team:{team_by_agent[aid]}",
                                "default_autonomy_level": int(AutonomyLevel.GUIDED),
                                "default_question_policy": "",
                                "legacy_policy_version": 1,
                                "version": 1,
                                "policy_version": 1,
                                "created_at": now,
                            }
                            for idx, aid in enumerate(agent_ids)
                        ]
                    )
                )
                await session.execute(
                    insert(CoworkerTeamMember).values(
                        [
                            {
                                "team_id": team_by_agent[aid],
                                "tenant_id": DEFAULT_TENANT_ID,
                                "agent_id": aid,
                                "assigned_at": now,
                            }
                            for aid in agent_ids
                        ]
                    )
                )
                await session.execute(
                    insert(CoworkerTeamBackfillState).values(id=1, phase1_completed_at=now)
                )
                await session.execute(
                    insert(FactoryAutonomyPolicy).values(
                        [
                            {
                                "agent_id": aid,
                                "default_level": int(AutonomyLevel.AUTONOMOUS),
                                "version": 2,
                                "updated_by_id": "U0OLD1",
                                "updated_by_login": "bob",
                                "updated_at": now,
                            }
                            for aid in agent_ids
                        ]
                    )
                )

            # Lock agent #501's team (chunk 2) so chunk 1 commits and chunk 2 aborts on timeout.
            chunk2_team_id = team_by_agent[agent_ids[500]]
            async with sessions.begin() as holder:
                await holder.execute(
                    select(CoworkerTeam.id)
                    .where(CoworkerTeam.id == chunk2_team_id)
                    .with_for_update()
                )
                with pytest.raises(DBAPIError, match="lock timeout"):
                    await coworker_backfill.backfill_work_items_batch(
                        bounded_sessions, tenant_id=None, batch_size=1
                    )

            assert max_binds <= 500

            # Chunk 1 (first 500 agents) is durably committed; chunk 2 (last 5) is still pending;
            # legacy_reconciled_at is still NULL so retry resumes cleanly.
            async with sessions() as session:
                state = await session.get(CoworkerTeamBackfillState, 1)
                assert state is not None
                assert state.legacy_reconciled_at is None
                first_500_ids = [team_by_agent[aid] for aid in agent_ids[:500]]
                last_5_ids = [team_by_agent[aid] for aid in agent_ids[500:]]
                first_500 = (
                    await session.execute(
                        select(
                            CoworkerTeam.default_autonomy_level,
                            CoworkerTeam.version,
                            CoworkerTeam.policy_version,
                            CoworkerTeam.legacy_policy_version,
                        ).where(CoworkerTeam.id.in_(first_500_ids))
                    )
                ).all()
                assert len(first_500) == 500
                assert all(
                    row == (int(AutonomyLevel.AUTONOMOUS), 2, 2, 2) for row in first_500
                )
                last_5 = (
                    await session.execute(
                        select(
                            CoworkerTeam.default_autonomy_level,
                            CoworkerTeam.version,
                            CoworkerTeam.policy_version,
                            CoworkerTeam.legacy_policy_version,
                        ).where(CoworkerTeam.id.in_(last_5_ids))
                    )
                ).all()
                assert len(last_5) == 5
                assert all(row == (int(AutonomyLevel.GUIDED), 1, 1, 1) for row in last_5)

            # Retry with batch_size=1 reconciles only the remaining 5 without double-bumping.
            resumed = await coworker_backfill.backfill_work_items_batch(
                bounded_sessions, tenant_id=None, batch_size=1
            )
            assert resumed.legacy_policies_reconciled == 5
            assert resumed.remaining == 0
            assert max_binds <= 500

            async with sessions() as session:
                state = await session.get(CoworkerTeamBackfillState, 1)
                assert state is not None
                assert state.legacy_reconciled_at is not None
                all_teams = (
                    await session.execute(
                        select(
                            CoworkerTeam.default_autonomy_level,
                            CoworkerTeam.version,
                            CoworkerTeam.policy_version,
                            CoworkerTeam.legacy_policy_version,
                        )
                    )
                ).all()
                assert len(all_teams) == total_agents
                assert all(
                    row == (int(AutonomyLevel.AUTONOMOUS), 2, 2, 2) for row in all_teams
                )
        finally:
            try:
                await _reset_backfill_tables(sessions)
            finally:
                event.remove(bounded_engine.sync_engine, "before_cursor_execute", _observe_binds)
                await bounded_engine.dispose()
                await engine.dispose()

    asyncio.run(run())
