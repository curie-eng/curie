"""One-shot Phase 1 co-worker team backfill tests against real Postgres (ADR 0307)."""

from __future__ import annotations

import asyncio
import uuid
from collections.abc import AsyncIterator, Iterator
from contextlib import asynccontextmanager
from datetime import UTC, datetime

import pytest
from coworker_team_support import seed_agent, seed_team
from curie_api import coworker_team_store
from curie_api.config import get_settings
from curie_api.coworker_backfill import Phase1Result, backfill_agents_phase1
from curie_api.coworker_team_store import (
    SCHEDULED_CI_REPAIR_SLUG,
    SELECTED_ISSUE_SLUG,
    DefaultTeamSeed,
    EnsuredTeam,
)
from curie_api.factory_autonomy import AutonomyLevel, BoundWorkflow
from curie_api.forges.types import Actor, RepositoryRef
from curie_api.models import (
    DEFAULT_TENANT_ID,
    Agent,
    CoworkerTeam,
    CoworkerTeamBackfillState,
    CoworkerTeamMember,
    FactoryAutonomyPolicy,
    FactoryAutonomyWorkflow,
    Tenant,
    WorkItem,
)
from sqlalchemy import delete, select, text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.pool import NullPool

_DEFAULT_SEED = DefaultTeamSeed()


@asynccontextmanager
async def _sessions() -> AsyncIterator[async_sessionmaker[AsyncSession]]:
    engine = create_async_engine(get_settings().database_url, poolclass=NullPool)
    try:
        yield async_sessionmaker(engine, expire_on_commit=False)
    finally:
        await engine.dispose()


async def _reset_backfill_state(sessions: async_sessionmaker[AsyncSession]) -> None:
    async with sessions.begin() as session:
        await session.execute(
            text("TRUNCATE curie.coworker_teams, curie.coworker_team_backfill_state CASCADE")
        )


@pytest.fixture
def phase1_db(clean_db: None) -> Iterator[None]:
    async def truncate() -> None:
        async with _sessions() as sessions:
            await _reset_backfill_state(sessions)

    asyncio.run(truncate())
    try:
        yield
    finally:
        asyncio.run(truncate())


async def _seed_tenant(sessions: async_sessionmaker[AsyncSession]) -> uuid.UUID:
    tenant_id = uuid.uuid4()
    async with sessions.begin() as session:
        session.add(Tenant(id=tenant_id, deployment_id=f"acme-{tenant_id.hex[:8]}"))
    return tenant_id


async def _seed_work_item(
    sessions: async_sessionmaker[AsyncSession], agent_id: uuid.UUID, tenant_id: uuid.UUID
) -> uuid.UUID:
    item_id = uuid.uuid4()
    async with sessions.begin() as session:
        session.add(
            WorkItem(
                id=item_id,
                tenant_id=tenant_id,
                tracker_kind="github",
                tracker_host="github.com",
                tracker_scope_id="101",
                tracker_issue_id=str(int(item_id.hex[:6], 16) + 1),
                code_host_kind="github",
                code_host_host="github.com",
                repository_project_id="101",
                code_host_installation_id=202,
                agent_id=agent_id,
                repository_path="acme-corp/acme-bot",
                conversation_id=f"acme-item-{item_id.hex[:8]}",
            )
        )
    return item_id


def test_phase1_selects_factory_agents_carries_legacy_policy_and_is_one_shot(
    phase1_db: None,
) -> None:
    async def run() -> None:
        async with _sessions() as sessions:
            await _reset_backfill_state(sessions)
            tenant_b = await _seed_tenant(sessions)

            legacy_agent = await seed_agent(
                sessions,
                name="acme-legacy",
                channels=(("github", "acme-corp/acme-bot"), ("slack", "C0EXAMPLE1")),
            )
            wf_only_actor_agent = await seed_agent(sessions, name="acme-wf-only")
            github_agent = await seed_agent(
                sessions,
                name="acme-github",
                channels=(("github", "acme-corp/acme-web"), ("slack", "C0EXAMPLE2")),
            )
            jira_agent = await seed_agent(
                sessions,
                name="acme-jira",
                channels=(("jira", "ACME"),),
            )
            gitlab_agent = await seed_agent(
                sessions,
                name="acme-gitlab",
                channels=(("gitlab", "acme-corp/acme-gl"),),
            )
            work_item_only_agent = await seed_agent(sessions, name="acme-work-item")
            await _seed_work_item(sessions, work_item_only_agent, DEFAULT_TENANT_ID)
            tenant_b_agent = await seed_agent(
                sessions,
                tenant_id=tenant_b,
                name="acme-tenant-b",
                channels=(("github", "acme-corp/acme-b"),),
            )
            chat_only_agent = await seed_agent(
                sessions,
                name="acme-chat-only",
                channels=(("slack", "C0EXAMPLE3"),),
            )
            already_assigned_agent = await seed_agent(
                sessions,
                name="acme-already-assigned",
                channels=(("github", "acme-corp/acme-existing"),),
            )
            existing_team = await seed_team(sessions, agent_ids=(already_assigned_agent,))

            now = datetime.now(UTC)
            async with sessions.begin() as session:
                session.add(
                    FactoryAutonomyPolicy(
                        agent_id=legacy_agent,
                        default_level=int(AutonomyLevel.TRUSTED),
                        version=5,
                        updated_by_id="principal:alice",
                        updated_by_login="alice",
                        updated_at=now,
                    )
                )
                session.add(
                    FactoryAutonomyWorkflow(
                        agent_id=legacy_agent,
                        repo_kind="github",
                        repo_host="github.com",
                        repo_project_id="101",
                        workflow_id=42,
                        repo_path="acme-corp/acme-bot",
                        override_level=int(AutonomyLevel.AUTONOMOUS),
                        updated_by_id="principal:alice",
                        updated_by_login="alice",
                    )
                )
                session.add(
                    FactoryAutonomyPolicy(
                        agent_id=wf_only_actor_agent,
                        default_level=int(AutonomyLevel.GUIDED),
                        version=2,
                        updated_by_id=None,
                        updated_by_login=None,
                        updated_at=None,
                    )
                )
                session.add(
                    FactoryAutonomyWorkflow(
                        agent_id=wf_only_actor_agent,
                        repo_kind="github",
                        repo_host="github.com",
                        repo_project_id="202",
                        workflow_id=77,
                        repo_path="acme-corp/acme-ci",
                        override_level=None,
                        updated_by_id="principal:bob",
                        updated_by_login="bob",
                    )
                )

            result = await backfill_agents_phase1(sessions)
            assert result == Phase1Result(ran=True, teams_created=7, work_types_created=14)

            async with sessions() as session:
                state = await session.get(CoworkerTeamBackfillState, 1)
                assert state is not None and state.phase1_completed_at is not None

                assert (
                    await coworker_team_store.read_team_for_agent_in(session, chat_only_agent)
                    is None
                )
                assigned_readback = await coworker_team_store.read_team_for_agent_in(
                    session, already_assigned_agent
                )
                assert assigned_readback is not None and assigned_readback.id == existing_team.id

                legacy_rb = await coworker_team_store.read_team_for_agent_in(session, legacy_agent)
                assert legacy_rb is not None
                assert legacy_rb.policy_version == 5
                assert legacy_rb.version == 1
                assert legacy_rb.default_autonomy_level == AutonomyLevel.TRUSTED
                assert legacy_rb.updated_by == Actor(id="principal:alice", login="alice")
                assert legacy_rb.seeded_selected_work_type_id is not None
                assert legacy_rb.seeded_ci_work_type_id is not None
                assert [
                    (s.resource_kind, s.provider_kind, s.host, s.external_id)
                    for s in legacy_rb.scopes
                ] == [("repository", "github", "", "acme-corp/acme-bot")]
                legacy_row = await session.get(CoworkerTeam, legacy_rb.id)
                assert legacy_row is not None and legacy_row.legacy_policy_version == 5

                wt_by_slug = {wt.slug: wt for wt in legacy_rb.work_types}
                assert set(wt_by_slug) == {SELECTED_ISSUE_SLUG, SCHEDULED_CI_REPAIR_SLUG}
                selected_triggers = {
                    t.trigger_kind for t in wt_by_slug[SELECTED_ISSUE_SLUG].triggers if t.enabled
                }
                assert selected_triggers == {
                    "label",
                    "slack_kickoff",
                    "manual_api",
                }
                ci_wt = wt_by_slug[SCHEDULED_CI_REPAIR_SLUG]
                assert ci_wt.autonomy_override == AutonomyLevel.AUTONOMOUS
                assert ci_wt.updated_by == Actor(id="principal:alice", login="alice")
                assert len(ci_wt.triggers) == 1
                assert ci_wt.triggers[0].trigger_kind == "ci_workflow"
                assert ci_wt.triggers[0].enabled is True
                assert ci_wt.triggers[0].workflow == BoundWorkflow(
                    repository=RepositoryRef(
                        kind="github",
                        host="github.com",
                        project_id="101",
                        path="acme-corp/acme-bot",
                    ),
                    workflow_id=42,
                )

                wf_only_rb = await coworker_team_store.read_team_for_agent_in(
                    session, wf_only_actor_agent
                )
                assert wf_only_rb is not None
                assert wf_only_rb.policy_version == 2
                assert wf_only_rb.default_autonomy_level == AutonomyLevel.GUIDED
                wf_only_row = await session.get(CoworkerTeam, wf_only_rb.id)
                assert wf_only_row is not None and wf_only_row.legacy_policy_version == 2
                wf_only_ci = {wt.slug: wt for wt in wf_only_rb.work_types}[SCHEDULED_CI_REPAIR_SLUG]
                assert wf_only_ci.autonomy_override is None
                assert wf_only_ci.updated_by == Actor(id="principal:bob", login="bob")
                assert len(wf_only_ci.triggers) == 1
                assert wf_only_ci.triggers[0].workflow == BoundWorkflow(
                    repository=RepositoryRef(
                        kind="github",
                        host="github.com",
                        project_id="202",
                        path="acme-corp/acme-ci",
                    ),
                    workflow_id=77,
                )

                for plain_agent, expected_scopes in (
                    (github_agent, [("repository", "github", "", "acme-corp/acme-web")]),
                    (jira_agent, [("tracker", "jira", "", "ACME")]),
                    (gitlab_agent, [("repository", "gitlab", "", "acme-corp/acme-gl")]),
                    (work_item_only_agent, []),
                    (tenant_b_agent, [("repository", "github", "", "acme-corp/acme-b")]),
                ):
                    rb = await coworker_team_store.read_team_for_agent_in(session, plain_agent)
                    assert rb is not None
                    assert rb.policy_version == 1
                    assert rb.default_autonomy_level == AutonomyLevel.GUIDED
                    assert rb.updated_by is None
                    assert rb.seeded_selected_work_type_id is not None
                    assert rb.seeded_ci_work_type_id is not None
                    assert [
                        (s.resource_kind, s.provider_kind, s.host, s.external_id) for s in rb.scopes
                    ] == expected_scopes
                    row = await session.get(CoworkerTeam, rb.id)
                    assert row is not None and row.legacy_policy_version == 0

            # Operator removes an agent from its team and a new factory agent appears.
            async with sessions.begin() as session:
                await session.execute(
                    delete(CoworkerTeamMember).where(CoworkerTeamMember.agent_id == github_agent)
                )
            late_agent = await seed_agent(
                sessions,
                name="acme-late",
                channels=(("github", "acme-corp/acme-late"),),
            )

            again = await backfill_agents_phase1(sessions)
            assert again == Phase1Result(ran=False, teams_created=0, work_types_created=0)

            async with sessions() as session:
                for unassigned in (github_agent, late_agent, chat_only_agent):
                    assert (
                        await coworker_team_store.read_team_for_agent_in(session, unassigned)
                        is None
                    )

    asyncio.run(run())


def test_phase1_processes_agents_in_ascending_id_order(
    phase1_db: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    real_ensure = coworker_team_store.ensure_default_team_in
    observed: list[uuid.UUID] = []

    async def spy_ensure(
        session: AsyncSession,
        agent_id: uuid.UUID,
        seed: DefaultTeamSeed = _DEFAULT_SEED,
    ) -> EnsuredTeam:
        observed.append(agent_id)
        return await real_ensure(session, agent_id, seed)

    monkeypatch.setattr(coworker_team_store, "ensure_default_team_in", spy_ensure)

    async def run() -> None:
        async with _sessions() as sessions:
            await _reset_backfill_state(sessions)
            agents = [
                await seed_agent(sessions, channels=(("github", f"acme-corp/acme-ord-{idx}"),))
                for idx in range(4)
            ]
            result = await backfill_agents_phase1(sessions)
            assert result == Phase1Result(ran=True, teams_created=4, work_types_created=8)
            assert observed == sorted(agents)

    asyncio.run(run())


def test_phase1_rolls_back_atomically_on_failure_and_recovers_on_retry(
    phase1_db: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    real_ensure = coworker_team_store.ensure_default_team_in
    calls = 0

    async def fail_on_second(
        session: AsyncSession,
        agent_id: uuid.UUID,
        seed: DefaultTeamSeed = _DEFAULT_SEED,
    ) -> EnsuredTeam:
        nonlocal calls
        calls += 1
        if calls == 2:
            raise RuntimeError("injected store failure")
        return await real_ensure(session, agent_id, seed)

    monkeypatch.setattr(coworker_team_store, "ensure_default_team_in", fail_on_second)

    async def run() -> None:
        async with _sessions() as sessions:
            await _reset_backfill_state(sessions)
            first = await seed_agent(sessions, channels=(("github", "acme-corp/acme-one"),))
            second = await seed_agent(sessions, channels=(("github", "acme-corp/acme-two"),))

            with pytest.raises(RuntimeError, match="injected store failure"):
                await backfill_agents_phase1(sessions)

            async with sessions() as session:
                state = await session.get(CoworkerTeamBackfillState, 1)
                assert state is None
                members = (
                    await session.scalars(
                        select(CoworkerTeamMember.agent_id).where(
                            CoworkerTeamMember.agent_id.in_((first, second))
                        )
                    )
                ).all()
                assert members == []

            monkeypatch.setattr(coworker_team_store, "ensure_default_team_in", real_ensure)
            recovered = await backfill_agents_phase1(sessions)
            assert recovered == Phase1Result(ran=True, teams_created=2, work_types_created=4)

            async with sessions() as session:
                state = await session.get(CoworkerTeamBackfillState, 1)
                assert state is not None and state.phase1_completed_at is not None

    asyncio.run(run())


def test_phase1_handles_concurrent_run_and_real_membership_race(
    phase1_db: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    real_ensure = coworker_team_store.ensure_default_team_in
    entered = asyncio.Event()
    release = asyncio.Event()
    first_agent_holder: list[uuid.UUID] = []

    async def pause_before_first(
        session: AsyncSession,
        agent_id: uuid.UUID,
        seed: DefaultTeamSeed = _DEFAULT_SEED,
    ) -> EnsuredTeam:
        if not first_agent_holder:
            first_agent_holder.append(agent_id)
            entered.set()
            await release.wait()
        return await real_ensure(session, agent_id, seed)

    monkeypatch.setattr(coworker_team_store, "ensure_default_team_in", pause_before_first)

    async def run() -> None:
        async with _sessions() as sessions:
            await _reset_backfill_state(sessions)
            await seed_agent(sessions, channels=(("github", "acme-corp/acme-race-1"),))
            await seed_agent(sessions, channels=(("github", "acme-corp/acme-race-2"),))

            first_task = asyncio.create_task(backfill_agents_phase1(sessions))
            entered_task = asyncio.create_task(entered.wait())
            try:
                await asyncio.wait(
                    (first_task, entered_task), return_when=asyncio.FIRST_COMPLETED
                )
            finally:
                entered_task.cancel()
            if first_task.done():
                first_task.result()
                pytest.fail("backfill_agents_phase1 finished before calling ensure_default_team_in")

            # A concurrent writer commits a team for the first agent while Phase 1 is open,
            # and a second Phase 1 invocation blocks on coworker_team_backfill_state FOR UPDATE.
            raced_agent = first_agent_holder[0]
            async with sessions.begin() as concurrent_session:
                await concurrent_session.scalar(
                    select(Agent.id)
                    .where(Agent.id == raced_agent)
                    .with_for_update(read=True, key_share=True)
                )
                winner = await real_ensure(concurrent_session, raced_agent)
                assert winner.created is True

            second_task = asyncio.create_task(backfill_agents_phase1(sessions))
            release.set()

            first_result, second_result = await asyncio.gather(first_task, second_task)
            assert first_result == Phase1Result(ran=True, teams_created=1, work_types_created=2)
            assert second_result == Phase1Result(ran=False, teams_created=0, work_types_created=0)

    asyncio.run(run())


def test_phase1_empty_database_marks_completed(phase1_db: None) -> None:
    async def run() -> None:
        async with _sessions() as sessions:
            await _reset_backfill_state(sessions)
            first = await backfill_agents_phase1(sessions)
            assert first == Phase1Result(ran=True, teams_created=0, work_types_created=0)
            second = await backfill_agents_phase1(sessions)
            assert second == Phase1Result(ran=False, teams_created=0, work_types_created=0)
            async with sessions() as session:
                state = await session.get(CoworkerTeamBackfillState, 1)
                assert state is not None and state.phase1_completed_at is not None

    asyncio.run(run())
