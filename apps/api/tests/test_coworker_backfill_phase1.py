"""One-shot Phase 1 co-worker team backfill tests (ADR 0307)."""

from __future__ import annotations

import asyncio
import re
import uuid
from collections.abc import AsyncIterator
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
    scope_for_binding,
)
from curie_api.factory_autonomy import INITIAL_FACTORY_LEVEL, AutonomyLevel, BoundWorkflow
from curie_api.forges.types import Actor, RepositoryRef
from curie_api.models import (
    DEFAULT_TENANT_ID,
    Agent,
    AgentChannel,
    CoworkerTeam,
    CoworkerTeamBackfillState,
    CoworkerTeamMember,
    CoworkerTeamScope,
    CoworkerWorkType,
    CoworkerWorkTypeTrigger,
    FactoryAutonomyPolicy,
    FactoryAutonomyWorkflow,
    Tenant,
    WorkItem,
)
from sqlalchemy import delete, func, select, update
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.pool import NullPool


@asynccontextmanager
async def _sessions() -> AsyncIterator[async_sessionmaker[AsyncSession]]:
    engine = create_async_engine(get_settings().database_url, poolclass=NullPool)
    try:
        yield async_sessionmaker(engine, expire_on_commit=False)
    finally:
        await engine.dispose()


async def _reset_backfill_state(sessions: async_sessionmaker[AsyncSession]) -> None:
    async with sessions.begin() as session:
        await session.execute(delete(CoworkerTeamBackfillState))


def _seeded_slug(agent_name: str, team_id: uuid.UUID) -> str:
    slugified = re.sub(r"[^a-z0-9]+", "-", agent_name.lower()).strip("-")
    slugified = slugified[:48].rstrip("-")
    if slugified:
        return f"{slugified}-{team_id.hex[:8]}"
    return f"team-{team_id.hex[:8]}"


_DEFAULT_SEED = DefaultTeamSeed()


async def _fake_ensure_default_team_in(
    session: AsyncSession,
    agent_id: uuid.UUID,
    seed: DefaultTeamSeed = _DEFAULT_SEED,
) -> EnsuredTeam:
    """Contract-faithful store fake matching coworker_team_store.ensure_default_team_in."""
    agent = await session.get(Agent, agent_id)
    if agent is None:
        raise coworker_team_store.AgentNotFound(str(agent_id))
    existing = await session.scalar(
        select(CoworkerTeamMember.team_id).where(CoworkerTeamMember.agent_id == agent_id)
    )
    if existing is not None:
        return EnsuredTeam(team_id=existing, created=False)

    team_id = uuid.uuid4()
    updated_at = func.now() if seed.actor is not None else None
    async with session.begin_nested() as savepoint:
        session.add(
            CoworkerTeam(
                id=team_id,
                tenant_id=agent.tenant_id,
                slug=_seeded_slug(agent.name, team_id),
                name=agent.name,
                description="",
                memory_scope_key=f"team:{team_id}",
                default_autonomy_level=int(seed.default_level),
                default_question_policy="",
                legacy_policy_version=seed.legacy_policy_version,
                version=1,
                policy_version=seed.policy_version,
                updated_by_id=seed.actor.id if seed.actor is not None else None,
                updated_by_login=seed.actor.login if seed.actor is not None else None,
                updated_at=updated_at,
            )
        )
        await session.flush()
        inserted = await session.scalar(
            insert(CoworkerTeamMember)
            .values(team_id=team_id, tenant_id=agent.tenant_id, agent_id=agent_id)
            .on_conflict_do_nothing(index_elements=[CoworkerTeamMember.agent_id])
            .returning(CoworkerTeamMember.team_id)
        )
        if inserted is None:
            await savepoint.rollback()
            winner = await session.scalar(
                select(CoworkerTeamMember.team_id).where(CoworkerTeamMember.agent_id == agent_id)
            )
            assert winner is not None
            return EnsuredTeam(team_id=winner, created=False)

    selected_id = uuid.uuid4()
    ci_id = uuid.uuid4()
    session.add(
        CoworkerWorkType(
            id=selected_id,
            team_id=team_id,
            tenant_id=agent.tenant_id,
            slug=SELECTED_ISSUE_SLUG,
            name="Selected issue",
            objective="Handle selected issues",
            acceptable_result="Verified change ready for review",
            admission_mode="allow",
            admission_rule="Admit matching signals",
            autonomy_override=None,
            question_policy=None,
            updated_by_id=seed.actor.id if seed.actor is not None else None,
            updated_by_login=seed.actor.login if seed.actor is not None else None,
            updated_at=updated_at,
        )
    )
    session.add(
        CoworkerWorkType(
            id=ci_id,
            team_id=team_id,
            tenant_id=agent.tenant_id,
            slug=SCHEDULED_CI_REPAIR_SLUG,
            name="Scheduled CI repair",
            objective="Repair failing scheduled CI",
            acceptable_result="Green CI run on a verified branch",
            admission_mode="allow",
            admission_rule="Admit enrolled CI workflow signals",
            autonomy_override=(None if seed.ci_override is None else int(seed.ci_override)),
            question_policy=None,
            updated_by_id=seed.actor.id if seed.actor is not None else None,
            updated_by_login=seed.actor.login if seed.actor is not None else None,
            updated_at=updated_at,
        )
    )
    await session.flush()

    for kind in ("label", "slack_kickoff", "manual_api"):
        session.add(
            CoworkerWorkTypeTrigger(
                id=uuid.uuid4(),
                tenant_id=agent.tenant_id,
                team_id=team_id,
                work_type_id=selected_id,
                trigger_kind=kind,
                enabled=True,
            )
        )
    if seed.ci_workflow is not None:
        wf = seed.ci_workflow
        session.add(
            CoworkerWorkTypeTrigger(
                id=uuid.uuid4(),
                tenant_id=agent.tenant_id,
                team_id=team_id,
                work_type_id=ci_id,
                trigger_kind="ci_workflow",
                repo_kind=wf.repository.kind,
                repo_host=wf.repository.host,
                repo_project_id=wf.repository.project_id,
                repo_path=wf.repository.path,
                workflow_id=wf.workflow_id,
                enabled=True,
            )
        )
    await session.execute(
        update(CoworkerTeam)
        .where(CoworkerTeam.id == team_id)
        .values(seeded_selected_work_type_id=selected_id, seeded_ci_work_type_id=ci_id)
    )
    channels = (
        await session.execute(
            select(AgentChannel.kind, AgentChannel.address).where(AgentChannel.agent_id == agent_id)
        )
    ).all()
    for kind, address in channels:
        scope = scope_for_binding(kind, address)
        if scope is not None:
            session.add(
                CoworkerTeamScope(
                    id=uuid.uuid4(),
                    tenant_id=agent.tenant_id,
                    team_id=team_id,
                    resource_kind=scope.resource_kind,
                    provider_kind=scope.provider_kind,
                    host=scope.host,
                    external_id=scope.external_id,
                    display_name=scope.display_name,
                )
            )
    await session.flush()
    return EnsuredTeam(team_id=team_id, created=True)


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
    clean_db: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    observed_calls: list[tuple[uuid.UUID, DefaultTeamSeed]] = []

    async def recording_ensure(
        session: AsyncSession,
        agent_id: uuid.UUID,
        seed: DefaultTeamSeed = _DEFAULT_SEED,
    ) -> EnsuredTeam:
        observed_calls.append((agent_id, seed))
        return await _fake_ensure_default_team_in(session, agent_id, seed)

    monkeypatch.setattr(coworker_team_store, "ensure_default_team_in", recording_ensure)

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
            await seed_team(sessions, agent_ids=(already_assigned_agent,))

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
            expected_selected = sorted(
                [
                    legacy_agent,
                    wf_only_actor_agent,
                    github_agent,
                    jira_agent,
                    gitlab_agent,
                    work_item_only_agent,
                    tenant_b_agent,
                ]
            )
            assert result == Phase1Result(ran=True, teams_created=7, work_types_created=14)
            assert [agent_id for agent_id, _ in observed_calls] == expected_selected

            seeds_by_agent = dict(observed_calls)
            assert seeds_by_agent[legacy_agent] == DefaultTeamSeed(
                default_level=AutonomyLevel.TRUSTED,
                policy_version=5,
                legacy_policy_version=5,
                ci_workflow=BoundWorkflow(
                    repository=RepositoryRef(
                        kind="github",
                        host="github.com",
                        project_id="101",
                        path="acme-corp/acme-bot",
                    ),
                    workflow_id=42,
                ),
                ci_override=AutonomyLevel.AUTONOMOUS,
                actor=Actor(id="principal:alice", login="alice"),
            )
            assert seeds_by_agent[wf_only_actor_agent] == DefaultTeamSeed(
                default_level=AutonomyLevel.GUIDED,
                policy_version=2,
                legacy_policy_version=2,
                ci_workflow=BoundWorkflow(
                    repository=RepositoryRef(
                        kind="github",
                        host="github.com",
                        project_id="202",
                        path="acme-corp/acme-ci",
                    ),
                    workflow_id=77,
                ),
                ci_override=None,
                actor=Actor(id="principal:bob", login="bob"),
            )
            for plain_agent in (
                github_agent,
                jira_agent,
                gitlab_agent,
                work_item_only_agent,
                tenant_b_agent,
            ):
                assert seeds_by_agent[plain_agent] == DefaultTeamSeed(
                    default_level=INITIAL_FACTORY_LEVEL,
                    policy_version=1,
                    legacy_policy_version=0,
                    ci_workflow=None,
                    ci_override=None,
                    actor=None,
                )

            async with sessions() as session:
                state = await session.get(CoworkerTeamBackfillState, 1)
                assert state is not None and state.phase1_completed_at is not None

                chat_member = await session.scalar(
                    select(CoworkerTeamMember.team_id).where(
                        CoworkerTeamMember.agent_id == chat_only_agent
                    )
                )
                assert chat_member is None

                legacy_team_id = await session.scalar(
                    select(CoworkerTeamMember.team_id).where(
                        CoworkerTeamMember.agent_id == legacy_agent
                    )
                )
                assert legacy_team_id is not None
                legacy_team = await session.get(CoworkerTeam, legacy_team_id)
                assert legacy_team is not None
                assert legacy_team.policy_version == 5
                assert legacy_team.legacy_policy_version == 5
                assert legacy_team.default_autonomy_level == int(AutonomyLevel.TRUSTED)
                assert legacy_team.seeded_selected_work_type_id is not None
                assert legacy_team.seeded_ci_work_type_id is not None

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

            observed_calls.clear()
            again = await backfill_agents_phase1(sessions)
            assert again == Phase1Result(ran=False, teams_created=0, work_types_created=0)
            assert observed_calls == []

            async with sessions() as session:
                for unassigned in (github_agent, late_agent, chat_only_agent):
                    member = await session.scalar(
                        select(CoworkerTeamMember.team_id).where(
                            CoworkerTeamMember.agent_id == unassigned
                        )
                    )
                    assert member is None

    asyncio.run(run())


def test_phase1_rolls_back_atomically_on_failure_and_recovers_on_retry(
    clean_db: None, monkeypatch: pytest.MonkeyPatch
) -> None:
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
        return await _fake_ensure_default_team_in(session, agent_id, seed)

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

            monkeypatch.setattr(
                coworker_team_store, "ensure_default_team_in", _fake_ensure_default_team_in
            )
            recovered = await backfill_agents_phase1(sessions)
            assert recovered == Phase1Result(ran=True, teams_created=2, work_types_created=4)

            async with sessions() as session:
                state = await session.get(CoworkerTeamBackfillState, 1)
                assert state is not None and state.phase1_completed_at is not None

    asyncio.run(run())


def test_phase1_handles_concurrent_run_and_existing_winner_without_double_counting(
    clean_db: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    entered = asyncio.Event()
    release = asyncio.Event()
    first_call = True

    async def racing_ensure(
        session: AsyncSession,
        agent_id: uuid.UUID,
        seed: DefaultTeamSeed = _DEFAULT_SEED,
    ) -> EnsuredTeam:
        nonlocal first_call
        if first_call:
            first_call = False
            entered.set()
            await release.wait()
            # Simulate a concurrent writer having won membership before this call.
            team_id = await _fake_ensure_default_team_in(session, agent_id, seed)
            return EnsuredTeam(team_id=team_id.team_id, created=False)
        return await _fake_ensure_default_team_in(session, agent_id, seed)

    monkeypatch.setattr(coworker_team_store, "ensure_default_team_in", racing_ensure)

    async def run() -> None:
        async with _sessions() as sessions:
            await _reset_backfill_state(sessions)
            await seed_agent(sessions, channels=(("github", "acme-corp/acme-race-1"),))
            await seed_agent(sessions, channels=(("github", "acme-corp/acme-race-2"),))

            first_task = asyncio.create_task(backfill_agents_phase1(sessions))
            await entered.wait()
            second_task = asyncio.create_task(backfill_agents_phase1(sessions))
            release.set()

            first_result, second_result = await asyncio.gather(first_task, second_task)
            assert first_result == Phase1Result(ran=True, teams_created=1, work_types_created=2)
            assert second_result == Phase1Result(ran=False, teams_created=0, work_types_created=0)

    asyncio.run(run())


def test_phase1_empty_database_marks_completed(clean_db: None) -> None:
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
