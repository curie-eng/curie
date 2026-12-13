"""Co-worker team store tests on real Postgres (ADR 0307)."""

from __future__ import annotations

import asyncio
import time
import uuid
from collections.abc import Awaitable, Callable
from typing import Any

import pytest
from coworker_team_support import seed_agent, seed_principal, seed_team, seed_work_type
from curie_api.config import get_settings
from curie_api.coworker_team_store import (
    SCHEDULED_CI_REPAIR_SLUG,
    SELECTED_ISSUE_SLUG,
    AgentNotFound,
    DefaultTeamSeed,
    EnsuredTeam,
    RepositoryNotBound,
    ScopeSpec,
    TeamNotFound,
    TriggerConflict,
    TriggerSpec,
    WorkTypeNotFound,
    add_binding_scope_in,
    enroll_ci_workflow_in,
    ensure_default_team_in,
    list_teams_in,
    lock_team_for_agent_in,
    lock_team_in,
    read_team_for_agent_in,
    read_team_in,
    scope_for_binding,
    set_default_autonomy_in,
    set_work_type_autonomy_in,
    team_id_for_agent_in,
)
from curie_api.factory_autonomy import (
    INITIAL_FACTORY_LEVEL,
    PILOT_CI_OVERRIDE,
    AutonomyLevel,
    BoundWorkflow,
    EffectivePolicy,
    PolicyConflict,
    PolicyUpdated,
)
from curie_api.forges.config import ForgesConfig
from curie_api.forges.types import Actor, RepositoryRef
from curie_api.models import (
    DEFAULT_TENANT_ID,
    Agent,
    CoworkerTeamMember,
    CoworkerTeamOwner,
    CoworkerTeamScope,
    CoworkerWorkTypeTrigger,
    Tenant,
)
from forge_fakes.github import REPO, REPO_ID, forges_document, github_repository_binding
from sqlalchemy import delete, select, text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

ADA = Actor(id="principal:00000000-0000-0000-0000-00000000a0da", login="Ada")
GRACE = Actor(id="principal:00000000-0000-0000-0000-00000000c0de", login="Grace")
REPOSITORY = RepositoryRef(kind="github", host="github.com", project_id=str(REPO_ID), path=REPO)
PILOT = BoundWorkflow(repository=REPOSITORY, workflow_id=7)
OTHER_WORKFLOW = BoundWorkflow(repository=REPOSITORY, workflow_id=8)
UNBOUND = BoundWorkflow(
    repository=RepositoryRef(kind="github", host="github.com", project_id="9999", path=REPO),
    workflow_id=7,
)
FORGES = ForgesConfig.model_validate(
    forges_document(bindings=[github_repository_binding(repo=REPO, repo_id=REPO_ID)])
)

Body = Callable[[async_sessionmaker[AsyncSession]], Awaitable[None]]


def _run(body: Body) -> None:
    async def go() -> None:
        engine = create_async_engine(get_settings().database_url)
        try:
            sessions = async_sessionmaker(engine, expire_on_commit=False)
            async with sessions.begin() as session:
                await session.execute(
                    text("TRUNCATE curie.coworker_teams, curie.principals CASCADE")
                )
            await body(sessions)
        finally:
            await engine.dispose()

    asyncio.run(go())


async def _seed_tenant(sessions: async_sessionmaker[AsyncSession]) -> uuid.UUID:
    tenant_id = uuid.uuid4()
    async with sessions.begin() as session:
        session.add(Tenant(id=tenant_id, deployment_id=f"dep-{tenant_id.hex[:8]}"))
    return tenant_id


async def _lock_agent_key_share(session: AsyncSession, agent_id: uuid.UUID) -> None:
    found = await session.scalar(
        select(Agent.id).where(Agent.id == agent_id).with_for_update(read=True, key_share=True)
    )
    assert found == agent_id


async def _wait_for_lock_waiters(
    sessions: async_sessionmaker[AsyncSession],
    tasks: list[asyncio.Task[Any]],
    expected_waiters: int,
    *,
    timeout_s: float = 15.0,
) -> None:
    deadline = time.monotonic() + timeout_s
    while True:
        async with sessions() as probe:
            waiting = await probe.scalar(
                text(
                    "SELECT count(*) FROM pg_stat_activity "
                    "WHERE datname = current_database() AND wait_event_type = 'Lock'"
                )
            )
        if waiting is not None and waiting >= expected_waiters:
            return
        assert time.monotonic() < deadline, "writers never queued on the held lock"
        assert not any(task.done() for task in tasks), [t.result() for t in tasks if t.done()]


def test_scope_for_binding_maps_repository_and_tracker_kinds_only() -> None:
    assert scope_for_binding("github", "acme-corp/acme-bot") == ScopeSpec(
        resource_kind="repository",
        provider_kind="github",
        host="",
        external_id="acme-corp/acme-bot",
        display_name="acme-corp/acme-bot",
    )
    assert scope_for_binding("gitlab", "acme-corp/acme-bot") == ScopeSpec(
        resource_kind="repository",
        provider_kind="gitlab",
        host="",
        external_id="acme-corp/acme-bot",
        display_name="acme-corp/acme-bot",
    )
    assert scope_for_binding("jira", "ACME") == ScopeSpec(
        resource_kind="tracker",
        provider_kind="jira",
        host="",
        external_id="ACME",
        display_name="ACME",
    )
    assert scope_for_binding("slack", "C0EXAMPLE1") is None
    assert scope_for_binding("email", "ops@example.com") is None


def test_read_and_list_teams_respect_tenant_filter_order_and_uncommitted_writes(
    clean_db: None,
) -> None:
    async def body(sessions: async_sessionmaker[AsyncSession]) -> None:
        tenant_b = await _seed_tenant(sessions)
        agent_a = await seed_agent(sessions, name="acme-alpha")
        agent_unassigned = await seed_agent(sessions, name="acme-solo")
        agent_b = await seed_agent(sessions, tenant_id=tenant_b, name="acme-beta")
        owner_a = await seed_principal(sessions)

        team_z = await seed_team(sessions, slug="zeta-team", agent_ids=[agent_a], default_level=3)
        team_a = await seed_team(sessions, slug="alpha-team", default_level=2)
        await seed_team(sessions, tenant_id=tenant_b, slug="beta-team", agent_ids=[agent_b])

        wt_z = await seed_work_type(
            sessions,
            team_z,
            slug="z-work",
            triggers=[TriggerSpec(trigger_kind="label")],
            autonomy_override=None,
        )
        wt_a = await seed_work_type(
            sessions,
            team_z,
            slug="a-work",
            triggers=[TriggerSpec(trigger_kind="ci_workflow", workflow=PILOT)],
            autonomy_override=4,
        )
        async with sessions.begin() as session:
            session.add(
                CoworkerTeamOwner(
                    team_id=team_z.id, tenant_id=DEFAULT_TENANT_ID, principal_id=owner_a
                )
            )
            session.add(
                CoworkerTeamScope(
                    id=uuid.uuid4(),
                    tenant_id=DEFAULT_TENANT_ID,
                    team_id=team_z.id,
                    resource_kind="repository",
                    provider_kind="github",
                    host="",
                    external_id=REPO,
                    display_name=REPO,
                )
            )

        async with sessions.begin() as session:
            readback = await read_team_in(session, team_z.id, tenant_id=DEFAULT_TENANT_ID)
            assert readback.slug == "zeta-team"
            assert [wt.slug for wt in readback.work_types] == ["a-work", "z-work"]
            assert readback.work_types[0].id == wt_a
            assert readback.work_types[0].effective == EffectivePolicy(
                level=AutonomyLevel.AUTONOMOUS, version=1, source="override"
            )
            assert readback.work_types[1].id == wt_z
            assert readback.work_types[1].effective == EffectivePolicy(
                level=AutonomyLevel.TRUSTED, version=1, source="default"
            )
            assert [o.principal_id for o in readback.owners] == [owner_a]
            assert [m.agent_id for m in readback.members] == [agent_a]
            assert len(readback.scopes) == 1

            with pytest.raises(TeamNotFound):
                await read_team_in(session, team_z.id, tenant_id=tenant_b)
            with pytest.raises(TeamNotFound):
                await read_team_in(session, uuid.uuid4())

            assert (
                await read_team_for_agent_in(session, agent_unassigned, tenant_id=DEFAULT_TENANT_ID)
            ) is None
            with pytest.raises(AgentNotFound):
                await read_team_for_agent_in(session, agent_a, tenant_id=tenant_b)
            with pytest.raises(AgentNotFound):
                await read_team_for_agent_in(session, uuid.uuid4())

            default_teams = await list_teams_in(session, tenant_id=DEFAULT_TENANT_ID)
            assert [t.slug for t in default_teams] == ["alpha-team", "zeta-team"]
            all_teams = await list_teams_in(session, tenant_id=None)
            assert [t.slug for t in all_teams] == ["alpha-team", "beta-team", "zeta-team"]
            by_agent = await list_teams_in(session, tenant_id=None, agent_id=agent_a)
            assert [t.id for t in by_agent] == [team_z.id]
            assert await list_teams_in(session, tenant_id=None, agent_id=agent_unassigned) == ()
            with pytest.raises(AgentNotFound):
                await list_teams_in(session, tenant_id=DEFAULT_TENANT_ID, agent_id=agent_b)

            # Uncommitted write inside the same transaction is visible to read_team_in.
            outcome = await set_default_autonomy_in(
                session, team_a.id, AutonomyLevel.TRUSTED, 1, ADA
            )
            assert outcome == PolicyUpdated(version=2)
            fresh = await read_team_in(session, team_a.id)
            assert (fresh.default_autonomy_level, fresh.version, fresh.policy_version) == (
                AutonomyLevel.TRUSTED,
                2,
                2,
            )
            assert fresh.updated_by == ADA

    _run(body)


def test_lock_team_and_lock_team_for_agent_recheck_membership_under_lock(clean_db: None) -> None:
    async def body(sessions: async_sessionmaker[AsyncSession]) -> None:
        agent_id = await seed_agent(sessions)
        team_1 = await seed_team(sessions, slug="team-one", agent_ids=[agent_id])
        team_2 = await seed_team(sessions, slug="team-two")

        async with sessions.begin() as session:
            assert await lock_team_in(session, uuid.uuid4()) is False
            assert await lock_team_in(session, team_1.id, share=True) is True
            assert await lock_team_in(session, team_1.id, share=False) is True
            # Composing locks on the same team in one transaction is a no-op.
            assert await lock_team_in(session, team_1.id, share=True) is True

        # Hold team_1 FOR UPDATE while reassigning agent_id to team_2; a waiting
        # lock_team_for_agent_in must re-check under the lock and land on team_2.
        async def lock_waiter() -> uuid.UUID | None:
            async with sessions.begin() as s:
                return await lock_team_for_agent_in(s, agent_id, share=True)

        async with sessions.begin() as mover:
            assert await lock_team_in(mover, team_1.id, share=False) is True
            waiter_task = asyncio.create_task(lock_waiter())
            await _wait_for_lock_waiters(sessions, [waiter_task], 1)
            await mover.execute(
                delete(CoworkerTeamMember).where(CoworkerTeamMember.agent_id == agent_id)
            )
            mover.add(
                CoworkerTeamMember(
                    team_id=team_2.id, tenant_id=DEFAULT_TENANT_ID, agent_id=agent_id
                )
            )
        assert await waiter_task == team_2.id

        # Now unassign agent_id completely while lock_team_for_agent_in waits -> returns None.
        async with sessions.begin() as remover:
            assert await lock_team_in(remover, team_2.id, share=False) is True
            waiter_task = asyncio.create_task(lock_waiter())
            await _wait_for_lock_waiters(sessions, [waiter_task], 1)
            await remover.execute(
                delete(CoworkerTeamMember).where(CoworkerTeamMember.agent_id == agent_id)
            )
        assert await waiter_task is None

    _run(body)


def test_ensure_default_team_seeds_work_types_scopes_and_is_idempotent(clean_db: None) -> None:
    async def body(sessions: async_sessionmaker[AsyncSession]) -> None:
        agent_id = await seed_agent(
            sessions,
            name="Acme Bot / Staging!",
            channels=[
                ("github", REPO),
                ("jira", "ACME"),
                ("slack", "C0EXAMPLE1"),
            ],
        )
        # Add a second github binding on the same address with a distinct trigger_label
        # to confirm duplicate scope identities are deduplicated cleanly.
        async with sessions.begin() as session:
            await session.execute(
                text(
                    "INSERT INTO curie.agent_channels "
                    "(id, agent_id, tenant_id, kind, address, trigger_label) "
                    "VALUES (:id, :agent_id, :tenant_id, 'github', :address, 'curie-fix')"
                ),
                {
                    "id": uuid.uuid4(),
                    "agent_id": agent_id,
                    "tenant_id": DEFAULT_TENANT_ID,
                    "address": REPO,
                },
            )

        seed = DefaultTeamSeed(
            default_level=AutonomyLevel.TRUSTED,
            policy_version=5,
            legacy_policy_version=5,
            ci_workflow=PILOT,
            ci_override=AutonomyLevel.AUTONOMOUS,
            actor=ADA,
        )
        async with sessions.begin() as session:
            await _lock_agent_key_share(session, agent_id)
            first = await ensure_default_team_in(session, agent_id, seed)
            assert first.created is True
            second = await ensure_default_team_in(session, agent_id, seed)
            assert second == EnsuredTeam(team_id=first.team_id, created=False)

            readback = await read_team_in(session, first.team_id)
            assert readback.slug == f"acme-bot-staging-{first.team_id.hex[:8]}"
            assert readback.memory_scope_key == f"team:{first.team_id}"
            assert (readback.version, readback.policy_version) == (1, 5)
            assert readback.default_autonomy_level == AutonomyLevel.TRUSTED
            assert readback.updated_by == ADA
            assert readback.seeded_selected_work_type_id is not None
            assert readback.seeded_ci_work_type_id is not None

            by_slug = {wt.slug: wt for wt in readback.work_types}
            assert set(by_slug) == {SELECTED_ISSUE_SLUG, SCHEDULED_CI_REPAIR_SLUG}
            selected = by_slug[SELECTED_ISSUE_SLUG]
            assert selected.id == readback.seeded_selected_work_type_id
            assert {t.trigger_kind for t in selected.triggers if t.enabled} == {
                "label",
                "slack_kickoff",
                "manual_api",
            }
            assert selected.autonomy_override is None
            assert selected.effective == EffectivePolicy(
                level=AutonomyLevel.TRUSTED, version=5, source="default"
            )

            ci_wt = by_slug[SCHEDULED_CI_REPAIR_SLUG]
            assert ci_wt.id == readback.seeded_ci_work_type_id
            assert ci_wt.autonomy_override == AutonomyLevel.AUTONOMOUS
            assert ci_wt.updated_by == ADA
            assert len(ci_wt.triggers) == 1
            assert ci_wt.triggers[0].trigger_kind == "ci_workflow"
            assert ci_wt.triggers[0].workflow == PILOT
            assert ci_wt.triggers[0].enabled is True

            scope_keys = {
                (s.resource_kind, s.provider_kind, s.host, s.external_id) for s in readback.scopes
            }
            assert scope_keys == {
                ("repository", "github", "", REPO),
                ("tracker", "jira", "", "ACME"),
            }

        # Fallback slug when agent name has no ASCII alphanumerics.
        symbol_agent = await seed_agent(sessions, name="---")
        async with sessions.begin() as session:
            await _lock_agent_key_share(session, symbol_agent)
            ensured = await ensure_default_team_in(session, symbol_agent)
            readback = await read_team_in(session, ensured.team_id)
            assert readback.slug == f"team-{ensured.team_id.hex[:8]}"
            assert readback.default_autonomy_level == INITIAL_FACTORY_LEVEL
            assert readback.updated_by is None

        # Unknown agent raises AgentNotFound.
        async with sessions.begin() as session:
            with pytest.raises(AgentNotFound):
                await ensure_default_team_in(session, uuid.uuid4())

    _run(body)


def test_concurrent_ensure_default_team_has_one_winner_and_no_orphan_team(clean_db: None) -> None:
    async def body(sessions: async_sessionmaker[AsyncSession]) -> None:
        agent_id = await seed_agent(sessions, name="acme-racer")

        async def racer() -> EnsuredTeam:
            async with sessions.begin() as session:
                await _lock_agent_key_share(session, agent_id)
                return await ensure_default_team_in(session, agent_id)

        # Hold Agent FOR UPDATE so both racers block before entering ensure_default_team_in,
        # then release both simultaneously.
        async with sessions() as blocker:
            await blocker.execute(
                text("SELECT 1 FROM curie.agents WHERE id = :id FOR UPDATE"),
                {"id": agent_id},
            )
            tasks = [asyncio.create_task(racer()), asyncio.create_task(racer())]
            await _wait_for_lock_waiters(sessions, tasks, 2)
            await blocker.rollback()

        results = list(await asyncio.gather(*tasks))
        assert sorted(r.created for r in results) == [False, True]
        assert results[0].team_id == results[1].team_id

        # Loser's savepoint rolled back its orphan team row: exactly one team exists.
        async with sessions() as session:
            count = await session.scalar(text("SELECT count(*) FROM curie.coworker_teams"))
            assert count == 1
            assert await team_id_for_agent_in(session, agent_id) == results[0].team_id

    _run(body)


def test_add_binding_scope_bumps_version_only_on_insert(clean_db: None) -> None:
    async def body(sessions: async_sessionmaker[AsyncSession]) -> None:
        agent_id = await seed_agent(sessions)
        unassigned = await seed_agent(sessions)
        team = await seed_team(sessions, agent_ids=[agent_id])

        async with sessions.begin() as session:
            assert await add_binding_scope_in(session, unassigned, "github", REPO) is False
            assert await add_binding_scope_in(session, agent_id, "slack", "C0EXAMPLE1") is False
            assert await add_binding_scope_in(session, agent_id, "github", REPO) is True
            # Duplicate binding scope is a no-op.
            assert await add_binding_scope_in(session, agent_id, "github", REPO) is False
            readback = await read_team_in(session, team.id)
            assert (readback.version, readback.policy_version) == (2, 1)
            assert readback.updated_by is None
            assert len(readback.scopes) == 1
            assert readback.scopes[0].external_id == REPO

    _run(body)


def test_set_autonomy_cas_noop_and_concurrent_race(clean_db: None) -> None:
    async def body(sessions: async_sessionmaker[AsyncSession]) -> None:
        team = await seed_team(sessions, default_level=2)
        wt_id = await seed_work_type(sessions, team, slug="selected-issue", autonomy_override=None)

        async with sessions.begin() as session:
            # Stale version conflicts and writes nothing.
            assert await set_default_autonomy_in(
                session, team.id, AutonomyLevel.TRUSTED, 99, ADA
            ) == PolicyConflict(current_version=1)
            # Equal value no-op keeps version, policy_version and updated_by.
            assert await set_default_autonomy_in(
                session, team.id, AutonomyLevel.GUIDED, 1, ADA
            ) == PolicyUpdated(version=1)
            readback = await read_team_in(session, team.id)
            assert (readback.version, readback.policy_version, readback.updated_by) == (1, 1, None)

            # Effective default change bumps both counters.
            assert await set_default_autonomy_in(
                session, team.id, AutonomyLevel.TRUSTED, 1, ADA
            ) == PolicyUpdated(version=2)
            readback = await read_team_in(session, team.id)
            assert (readback.version, readback.policy_version, readback.updated_by) == (2, 2, ADA)

            # Work type override: stale conflict, equal no-op, effective change, unknown errors.
            assert await set_work_type_autonomy_in(
                session, team.id, wt_id, AutonomyLevel.OFF, 1, GRACE
            ) == PolicyConflict(current_version=2)
            assert await set_work_type_autonomy_in(
                session, team.id, wt_id, None, 2, GRACE
            ) == PolicyUpdated(version=2)
            assert await set_work_type_autonomy_in(
                session, team.id, wt_id, AutonomyLevel.OFF, 2, GRACE
            ) == PolicyUpdated(version=3)
            readback = await read_team_in(session, team.id)
            assert (readback.version, readback.policy_version, readback.updated_by) == (3, 3, GRACE)
            assert readback.work_types[0].autonomy_override == AutonomyLevel.OFF
            assert readback.work_types[0].updated_by == GRACE

            with pytest.raises(TeamNotFound):
                await set_default_autonomy_in(session, uuid.uuid4(), AutonomyLevel.OFF, 1, ADA)
            with pytest.raises(TeamNotFound):
                await set_work_type_autonomy_in(
                    session, uuid.uuid4(), wt_id, AutonomyLevel.OFF, 1, ADA
                )
            with pytest.raises(WorkTypeNotFound):
                await set_work_type_autonomy_in(
                    session, team.id, uuid.uuid4(), AutonomyLevel.OFF, 3, ADA
                )
            with pytest.raises(ValueError):
                await set_default_autonomy_in(
                    session, team.id, True, 3, ADA  # type: ignore[arg-type]
                )

        # Real concurrent CAS race: two writers at expected_policy_version = 3.
        async def writer(level: AutonomyLevel, actor: Actor) -> PolicyUpdated | PolicyConflict:
            async with sessions.begin() as s:
                return await set_default_autonomy_in(s, team.id, level, 3, actor)

        async with sessions() as blocker:
            await blocker.execute(
                text("SELECT 1 FROM curie.coworker_teams WHERE id = :id FOR SHARE"),
                {"id": team.id},
            )
            tasks = [
                asyncio.create_task(writer(AutonomyLevel.OFF, ADA)),
                asyncio.create_task(writer(AutonomyLevel.AUTONOMOUS, GRACE)),
            ]
            await _wait_for_lock_waiters(sessions, tasks, 2)
            await blocker.rollback()

        outcomes = list(await asyncio.gather(*tasks))
        assert sorted(outcomes, key=repr) == sorted(
            [PolicyUpdated(version=4), PolicyConflict(current_version=4)], key=repr
        )

    _run(body)


def test_enroll_ci_workflow_targets_seeded_then_slug_then_creates_and_handles_conflicts(
    clean_db: None,
) -> None:
    async def body(sessions: async_sessionmaker[AsyncSession]) -> None:
        team = await seed_team(sessions, slug="ci-team")

        async with sessions.begin() as session:
            with pytest.raises(RepositoryNotBound):
                await enroll_ci_workflow_in(
                    session, team.id, UNBOUND, PILOT_CI_OVERRIDE, ADA, FORGES
                )
            with pytest.raises(ValueError):
                await enroll_ci_workflow_in(
                    session,
                    team.id,
                    BoundWorkflow(repository=REPOSITORY, workflow_id=0),
                    PILOT_CI_OVERRIDE,
                    ADA,
                    FORGES,
                )

            # No scheduled-ci-repair yet: creates and pins it.
            written = await enroll_ci_workflow_in(
                session, team.id, PILOT, PILOT_CI_OVERRIDE, ADA, FORGES
            )
            assert written.changed is True
            assert (written.team.version, written.team.policy_version) == (2, 2)
            assert written.team.seeded_ci_work_type_id is not None
            (ci_wt,) = written.team.work_types
            assert ci_wt.slug == SCHEDULED_CI_REPAIR_SLUG
            assert ci_wt.id == written.team.seeded_ci_work_type_id
            assert ci_wt.autonomy_override == PILOT_CI_OVERRIDE
            assert ci_wt.updated_by == ADA

            # Same workflow already enabled is an idempotent no-op.
            again = await enroll_ci_workflow_in(
                session, team.id, PILOT, AutonomyLevel.AUTONOMOUS, GRACE, FORGES
            )
            assert again.changed is False
            assert (again.team.version, again.team.policy_version) == (2, 2)
            assert again.team.work_types[0].autonomy_override == PILOT_CI_OVERRIDE
            assert again.team.work_types[0].updated_by == ADA

            # A second distinct CI workflow on the same work type raises TriggerConflict
            # inside its savepoint, leaving the outer transaction healthy and locked.
            with pytest.raises(TriggerConflict):
                await enroll_ci_workflow_in(
                    session, team.id, OTHER_WORKFLOW, PILOT_CI_OVERRIDE, GRACE, FORGES
                )
            still = await read_team_in(session, team.id)
            assert (still.version, still.policy_version) == (2, 2)

            # Disable the trigger and re-enroll it: re-enables in place and bumps both counters.
            await session.execute(
                text(
                    "UPDATE curie.coworker_work_type_triggers SET enabled = false "
                    "WHERE team_id = :team_id"
                ),
                {"team_id": team.id},
            )
            reenrolled = await enroll_ci_workflow_in(
                session, team.id, PILOT, AutonomyLevel.AUTONOMOUS, GRACE, FORGES
            )
            assert reenrolled.changed is True
            assert (reenrolled.team.version, reenrolled.team.policy_version) == (3, 3)
            assert len(reenrolled.team.work_types[0].triggers) == 1
            assert reenrolled.team.work_types[0].triggers[0].enabled is True
            assert reenrolled.team.work_types[0].autonomy_override == AutonomyLevel.AUTONOMOUS

        # Confirm FOR SHARE lock held by read_team_in blocks NOWAIT FOR UPDATE from another session.
        async with sessions.begin() as reader:
            await read_team_in(reader, team.id)
            async with sessions.begin() as contester:
                with pytest.raises(DBAPIError):
                    await contester.execute(
                        text("SELECT 1 FROM curie.coworker_teams WHERE id = :id FOR UPDATE NOWAIT"),
                        {"id": team.id},
                    )

        # Ensure CoworkerWorkTypeTrigger count stayed 1 (re-enabled in place, no duplicate).
        async with sessions() as session:
            rows = (
                await session.execute(
                    select(CoworkerWorkTypeTrigger).where(
                        CoworkerWorkTypeTrigger.team_id == team.id
                    )
                )
            ).scalars().all()
            assert len(rows) == 1

        # When seeded_ci_work_type_id is NULL, falls back to an existing scheduled-ci-repair slug.
        team_by_slug = await seed_team(sessions, slug="ci-by-slug")
        existing_wt = await seed_work_type(sessions, team_by_slug, slug=SCHEDULED_CI_REPAIR_SLUG)
        async with sessions.begin() as session:
            await session.execute(
                text(
                    "UPDATE curie.coworker_teams SET seeded_ci_work_type_id = NULL "
                    "WHERE id = :team_id"
                ),
                {"team_id": team_by_slug.id},
            )
            enrolled_slug = await enroll_ci_workflow_in(
                session, team_by_slug.id, PILOT, AutonomyLevel.TRUSTED, ADA, FORGES
            )
            assert enrolled_slug.changed is True
            assert len(enrolled_slug.team.work_types) == 1
            assert enrolled_slug.team.work_types[0].id == existing_wt
            assert enrolled_slug.team.work_types[0].triggers[0].workflow == PILOT

    _run(body)
