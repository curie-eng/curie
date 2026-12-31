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
from curie_api.coworker_policy import AdmissionGranted, AdmissionSignal, resolve_admission_in
from curie_api.coworker_team_store import (
    SCHEDULED_CI_REPAIR_SLUG,
    SELECTED_ISSUE_SLUG,
    AgentAlreadyAssigned,
    AgentNotFound,
    DefaultTeamSeed,
    EnsuredTeam,
    PrincipalNotFound,
    RepositoryNotBound,
    ScopeSpec,
    TeamConflict,
    TeamCreate,
    TeamHasMembers,
    TeamInUse,
    TeamNotFound,
    TeamPatch,
    TeamSlugExists,
    TeamWritten,
    TriggerConflict,
    TriggerSpec,
    WorkTypeInUse,
    WorkTypeNotFound,
    WorkTypeSlugExists,
    WorkTypeSpec,
    add_binding_scope_in,
    create_team_in,
    delete_team_in,
    delete_work_type_in,
    enroll_ci_workflow_in,
    ensure_default_team_in,
    list_teams_in,
    lock_team_for_agent_in,
    lock_team_in,
    patch_team_in,
    read_team_for_agent_in,
    read_team_in,
    scope_for_binding,
    set_default_autonomy_in,
    set_work_type_autonomy_in,
    team_id_for_agent_in,
    upsert_work_type_in,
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
    WorkItem,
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

        # ci_workflow with actor=None raises ValueError and leaves the transaction usable.
        ci_agent = await seed_agent(sessions, name="acme-ci-actor-check")
        async with sessions.begin() as session:
            await _lock_agent_key_share(session, ci_agent)
            with pytest.raises(ValueError, match="actor"):
                await ensure_default_team_in(
                    session, ci_agent, DefaultTeamSeed(ci_workflow=PILOT, actor=None)
                )
            assert await team_id_for_agent_in(session, ci_agent) is None
            created_after = await ensure_default_team_in(
                session, ci_agent, DefaultTeamSeed(ci_workflow=PILOT, actor=ADA)
            )
            assert created_after.created is True
            rb = await read_team_in(session, created_after.team_id)
            ci_wt = next(wt for wt in rb.work_types if wt.slug == SCHEDULED_CI_REPAIR_SLUG)
            assert ci_wt.updated_by == ADA

        # Agent names exceeding the 120-char team-name cap are truncated deterministically.
        long_name = "acme-" + ("a" * 116)
        assert len(long_name) == 121
        long_agent = await seed_agent(sessions, name=long_name)
        padded_agent = await seed_agent(sessions, name=(" " * 120) + "acme-padded")
        async with sessions.begin() as session:
            await _lock_agent_key_share(session, long_agent)
            ensured_long = await ensure_default_team_in(session, long_agent)
            assert ensured_long.created is True
            rb_long = await read_team_in(session, ensured_long.team_id)
            assert rb_long.name == long_name[:120]
            assert len(rb_long.name) == 120
            assert rb_long.slug == f"{long_name[:48]}-{ensured_long.team_id.hex[:8]}"

            await _lock_agent_key_share(session, padded_agent)
            ensured_padded = await ensure_default_team_in(session, padded_agent)
            assert ensured_padded.created is True
            rb_padded = await read_team_in(session, ensured_padded.team_id)
            assert rb_padded.name == "acme-padded"

    _run(body)


def test_lock_team_for_agent_retry_drops_stale_lock_without_deadlocking_list_teams(
    clean_db: None,
) -> None:
    async def body(sessions: async_sessionmaker[AsyncSession]) -> None:
        agent_id = await seed_agent(sessions, name="acme-move-deadlock")
        t1 = await seed_team(sessions, slug="dl-team-1")
        t2 = await seed_team(sessions, slug="dl-team-2")
        team_a, team_b = (t1, t2) if t1.id < t2.id else (t2, t1)
        async with sessions.begin() as session:
            session.add(
                CoworkerTeamMember(
                    team_id=team_b.id, tenant_id=DEFAULT_TENANT_ID, agent_id=agent_id
                )
            )

        async def writer_lock() -> uuid.UUID | None:
            async with sessions.begin() as s:
                return await lock_team_for_agent_in(s, agent_id, share=False)

        async def list_reader() -> tuple[uuid.UUID, ...]:
            async with sessions.begin() as s:
                teams = await list_teams_in(s, tenant_id=DEFAULT_TENANT_ID)
                return tuple(t.id for t in teams)

        # Mover holds team_b FOR UPDATE. Writer reads team_b and queues FIRST on team_b.
        # List reader locks team_a FOR SHARE first (ascending id order) and queues behind
        # mover + writer on team_b. When mover moves agent to team_a and commits, writer
        # must roll back its stale team_b lock before requesting team_a, or it deadlocks
        # with list_reader holding team_a and waiting on team_b.
        async with sessions.begin() as mover:
            assert await lock_team_in(mover, team_b.id, share=False) is True
            writer_task = asyncio.create_task(writer_lock())
            await _wait_for_lock_waiters(sessions, [writer_task], 1)
            list_task = asyncio.create_task(list_reader())
            await _wait_for_lock_waiters(sessions, [writer_task, list_task], 2)
            await mover.execute(
                delete(CoworkerTeamMember).where(CoworkerTeamMember.agent_id == agent_id)
            )
            mover.add(
                CoworkerTeamMember(
                    team_id=team_a.id, tenant_id=DEFAULT_TENANT_ID, agent_id=agent_id
                )
            )

        locked_team, listed_ids = await asyncio.gather(writer_task, list_task)
        assert locked_team == team_a.id
        assert set(listed_ids) == {team_a.id, team_b.id}

    _run(body)


def test_concurrent_ensure_default_team_has_one_winner_and_no_orphan_team(clean_db: None) -> None:
    async def body(sessions: async_sessionmaker[AsyncSession]) -> None:
        agent_id = await seed_agent(sessions, name="acme-racer")

        async def loser_racer() -> EnsuredTeam:
            async with sessions.begin() as session:
                await _lock_agent_key_share(session, agent_id)
                return await ensure_default_team_in(session, agent_id)

        # Hold winner uncommitted after inserting the member row so loser observes no
        # membership, inserts its speculative team row inside its savepoint, and blocks
        # as a lock waiter on uq_coworker_team_members_agent_id.
        async with sessions.begin() as winner_session:
            await _lock_agent_key_share(winner_session, agent_id)
            first = await ensure_default_team_in(winner_session, agent_id)
            assert first.created is True
            loser_task = asyncio.create_task(loser_racer())
            await _wait_for_lock_waiters(sessions, [loser_task], 1)

        second = await loser_task
        assert second == EnsuredTeam(team_id=first.team_id, created=False)

        # Loser's savepoint rolled back its orphan team row: exactly one team exists.
        async with sessions() as session:
            count = await session.scalar(text("SELECT count(*) FROM curie.coworker_teams"))
            assert count == 1
            assert await team_id_for_agent_in(session, agent_id) == first.team_id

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


def _work_item_row(
    *,
    tenant_id: uuid.UUID,
    agent_id: uuid.UUID,
    team_id: uuid.UUID,
    work_type_id: uuid.UUID | None,
    issue_num: int,
) -> WorkItem:
    return WorkItem(
        tenant_id=tenant_id,
        tracker_kind="github",
        tracker_host="github.com",
        tracker_scope_id=str(REPO_ID),
        tracker_issue_id=str(issue_num),
        code_host_kind="github",
        code_host_host="github.com",
        repository_project_id=str(REPO_ID),
        code_host_installation_id=202,
        agent_id=agent_id,
        repository_path=REPO,
        conversation_id=f"conv-store-{issue_num}",
        team_id=team_id,
        work_type_id=work_type_id,
        work_type_source="admitted" if work_type_id is not None else None,
        autonomy_level_at_intake=2 if work_type_id is not None else None,
    )


def test_create_team_in_validates_tenant_slug_uniqueness_and_agent_assignment(
    clean_db: None,
) -> None:
    async def body(sessions: async_sessionmaker[AsyncSession]) -> None:
        tenant_b = await _seed_tenant(sessions)
        owner_a = await seed_principal(sessions)
        owner_b = await seed_principal(sessions, tenant_id=tenant_b)
        agent_a1 = await seed_agent(sessions, name="acme-a1")
        agent_a2 = await seed_agent(sessions, name="acme-a2")
        agent_b = await seed_agent(sessions, tenant_id=tenant_b, name="acme-b1")
        scope = ScopeSpec(
            resource_kind="repository",
            provider_kind="github",
            host="github.com",
            external_id=str(REPO_ID),
            display_name=REPO,
        )

        async with sessions.begin() as session:
            created = await create_team_in(
                session,
                TeamCreate(
                    tenant_id=DEFAULT_TENANT_ID,
                    slug="delivery-team",
                    name="Delivery Team",
                    description="Owns core delivery",
                    owner_principal_ids=(owner_a,),
                    scopes=(scope,),
                    member_agent_ids=(agent_a1,),
                    default_autonomy_level=AutonomyLevel.TRUSTED,
                    default_question_policy="Ask on schema changes.",
                ),
                ADA,
            )
            assert created.slug == "delivery-team"
            assert created.memory_scope_key == f"team:{created.id}"
            assert (created.version, created.policy_version) == (1, 1)
            assert created.default_autonomy_level == AutonomyLevel.TRUSTED
            assert created.updated_by == ADA
            assert [o.principal_id for o in created.owners] == [owner_a]
            assert [m.agent_id for m in created.members] == [agent_a1]
            assert len(created.scopes) == 1

            # Refusals roll back their savepoint without corrupting the outer transaction.
            with pytest.raises(TeamSlugExists):
                await create_team_in(
                    session,
                    TeamCreate(tenant_id=DEFAULT_TENANT_ID, slug="delivery-team", name="Dup"),
                    ADA,
                )
            with pytest.raises(AgentAlreadyAssigned) as exc_info:
                await create_team_in(
                    session,
                    TeamCreate(
                        tenant_id=DEFAULT_TENANT_ID,
                        slug="second-team",
                        name="Second Team",
                        member_agent_ids=(agent_a2, agent_a1),
                    ),
                    ADA,
                )
            assert exc_info.value.agent_id == agent_a1
            with pytest.raises(AgentNotFound):
                await create_team_in(
                    session,
                    TeamCreate(
                        tenant_id=DEFAULT_TENANT_ID,
                        slug="cross-agent",
                        name="Cross Agent",
                        member_agent_ids=(agent_b,),
                    ),
                    ADA,
                )
            with pytest.raises(PrincipalNotFound):
                await create_team_in(
                    session,
                    TeamCreate(
                        tenant_id=DEFAULT_TENANT_ID,
                        slug="cross-owner",
                        name="Cross Owner",
                        owner_principal_ids=(owner_b,),
                    ),
                    ADA,
                )
            with pytest.raises(ValueError):
                await create_team_in(
                    session,
                    TeamCreate(tenant_id=DEFAULT_TENANT_ID, slug="-bad", name="Bad"),
                    ADA,
                )

            # Outer transaction is still healthy after every refusal.
            still = await read_team_in(session, created.id)
            assert still.slug == "delivery-team"

    _run(body)


def test_patch_team_version_bumps_noop_concurrent_cas_and_deadlock_free_member_claims(
    clean_db: None,
) -> None:
    async def body(sessions: async_sessionmaker[AsyncSession]) -> None:
        tenant_b = await _seed_tenant(sessions)
        owner_1 = await seed_principal(sessions)
        owner_2 = await seed_principal(sessions)
        agent_1 = await seed_agent(sessions, name="acme-m1")
        agent_2 = await seed_agent(sessions, name="acme-m2")
        agent_other = await seed_agent(sessions, name="acme-other")
        await seed_team(sessions, slug="blocker-team", agent_ids=[agent_other])
        scope_1 = ScopeSpec("repository", "github", "", REPO, REPO)
        scope_1_renamed = ScopeSpec("repository", "github", "", REPO, "Acme Core")

        async with sessions.begin() as session:
            created = await create_team_in(
                session,
                TeamCreate(
                    tenant_id=DEFAULT_TENANT_ID,
                    slug="patch-team",
                    name="Patch Team",
                    owner_principal_ids=(owner_1,),
                    scopes=(scope_1,),
                    member_agent_ids=(agent_1,),
                ),
                ADA,
            )
            team_id = created.id
            orig_scope_id = created.scopes[0].id
            orig_assigned_at = created.members[0].assigned_at

            # Equal-value patch is a no-op: bumps neither version nor policy_version.
            noop = await patch_team_in(
                session,
                team_id,
                TeamPatch(
                    name="Patch Team",
                    description="",
                    owner_principal_ids=(owner_1,),
                    scopes=(scope_1,),
                    member_agent_ids=(agent_1,),
                    default_autonomy_level=INITIAL_FACTORY_LEVEL,
                    default_question_policy="",
                ),
                1,
                GRACE,
            )
            assert isinstance(noop, TeamWritten) and noop.changed is False
            assert (noop.team.version, noop.team.policy_version, noop.team.updated_by) == (
                1,
                1,
                ADA,
            )

            # Non-policy patch (name, scope display_name, question policy, owners) bumps version
            # only and keeps scope id and policy_version unchanged.
            non_policy = await patch_team_in(
                session,
                team_id,
                TeamPatch(
                    name="Renamed Team",
                    owner_principal_ids=(owner_1, owner_2),
                    scopes=(scope_1_renamed,),
                    default_question_policy="Ask on public API changes.",
                ),
                1,
                GRACE,
                tenant_id=DEFAULT_TENANT_ID,
            )
            assert isinstance(non_policy, TeamWritten) and non_policy.changed is True
            assert (non_policy.team.version, non_policy.team.policy_version) == (2, 1)
            assert non_policy.team.scopes[0].id == orig_scope_id
            assert non_policy.team.scopes[0].display_name == "Acme Core"
            assert non_policy.team.members[0].assigned_at == orig_assigned_at
            assert non_policy.team.updated_by == GRACE

            # Autonomy change bumps both version and policy_version.
            policy_edit = await patch_team_in(
                session,
                team_id,
                TeamPatch(default_autonomy_level=AutonomyLevel.AUTONOMOUS),
                2,
                ADA,
            )
            assert isinstance(policy_edit, TeamWritten) and policy_edit.changed is True
            assert (policy_edit.team.version, policy_edit.team.policy_version) == (3, 2)

            # Stale expected_version returns TeamConflict carrying the fresh readback.
            stale = await patch_team_in(session, team_id, TeamPatch(name="Stale"), 2, GRACE)
            assert isinstance(stale, TeamConflict)
            assert (stale.current.version, stale.current.name) == (3, "Renamed Team")

            # Tenant mismatch raises TeamNotFound; already-assigned member raises cleanly.
            with pytest.raises(TeamNotFound):
                await patch_team_in(
                    session, team_id, TeamPatch(name="Wrong Tenant"), 3, ADA, tenant_id=tenant_b
                )
            with pytest.raises(AgentAlreadyAssigned) as assigned_exc:
                await patch_team_in(
                    session, team_id, TeamPatch(member_agent_ids=(agent_1, agent_other)), 3, ADA
                )
            assert assigned_exc.value.agent_id == agent_other
            assert (await read_team_in(session, team_id)).version == 3

        # Foreign-tenant member ids are refused as AgentNotFound without locking or waiting on
        # foreign agent rows, and wrong-tenant team patches refuse without locking any agent.
        foreign_agent = await seed_agent(sessions, tenant_id=tenant_b, name="acme-foreign-member")
        async with sessions.begin() as holder:
            locked = await holder.scalar(
                select(Agent.id).where(Agent.id == foreign_agent).with_for_update()
            )
            assert locked == foreign_agent
            async with sessions.begin() as caller:
                with pytest.raises(AgentNotFound):
                    await asyncio.wait_for(
                        patch_team_in(
                            caller,
                            team_id,
                            TeamPatch(member_agent_ids=(foreign_agent,)),
                            3,
                            ADA,
                            tenant_id=DEFAULT_TENANT_ID,
                        ),
                        timeout=5.0,
                    )
                with pytest.raises(TeamNotFound):
                    await asyncio.wait_for(
                        patch_team_in(
                            caller,
                            team_id,
                            TeamPatch(member_agent_ids=(foreign_agent,)),
                            3,
                            ADA,
                            tenant_id=tenant_b,
                        ),
                        timeout=5.0,
                    )
                with pytest.raises(AgentNotFound):
                    await asyncio.wait_for(
                        create_team_in(
                            caller,
                            TeamCreate(
                                tenant_id=DEFAULT_TENANT_ID,
                                slug="foreign-member-create",
                                name="Foreign Member Create",
                                member_agent_ids=(foreign_agent,),
                            ),
                            ADA,
                        ),
                        timeout=5.0,
                    )
        async with sessions.begin() as caller:
            with pytest.raises(AgentNotFound):
                await patch_team_in(
                    caller,
                    team_id,
                    TeamPatch(member_agent_ids=(foreign_agent,)),
                    3,
                    ADA,
                    tenant_id=DEFAULT_TENANT_ID,
                )
            async with sessions.begin() as probe:
                nowait_id = await probe.scalar(
                    select(Agent.id)
                    .where(Agent.id == foreign_agent)
                    .with_for_update(nowait=True)
                )
                assert nowait_id == foreign_agent

        # Concurrent CAS race at expected_version = 3: one writes version 4, one conflicts with 4.
        async def cas_writer(name: str, actor: Actor) -> TeamWritten | TeamConflict:
            async with sessions.begin() as s:
                return await patch_team_in(s, team_id, TeamPatch(name=name), 3, actor)

        async with sessions() as blocker:
            await blocker.execute(
                text("SELECT 1 FROM curie.coworker_teams WHERE id = :id FOR SHARE"),
                {"id": team_id},
            )
            tasks = [
                asyncio.create_task(cas_writer("Winner A", ADA)),
                asyncio.create_task(cas_writer("Winner B", GRACE)),
            ]
            await _wait_for_lock_waiters(sessions, tasks, 2)
            await blocker.rollback()

        outcomes = list(await asyncio.gather(*tasks))
        written_results = [o for o in outcomes if isinstance(o, TeamWritten)]
        conflict_results = [o for o in outcomes if isinstance(o, TeamConflict)]
        assert len(written_results) == 1 and len(conflict_results) == 1
        assert written_results[0].team.version == 4
        assert conflict_results[0].current.version == 4
        assert conflict_results[0].current.name == written_results[0].team.name

        # Two teams racing to claim the same pair of unassigned agents in opposite input order
        # must serialize without deadlocking (members inserted in ascending agent_id order).
        team_left = await seed_team(sessions, slug="left-claim")
        team_right = await seed_team(sessions, slug="right-claim")
        claim_a = await seed_agent(sessions, name="acme-claim-a")
        claim_b = await seed_agent(sessions, name="acme-claim-b")

        async def claim(
            target_team: uuid.UUID, ids: tuple[uuid.UUID, ...]
        ) -> TeamWritten | TeamConflict | uuid.UUID:
            try:
                async with sessions.begin() as s:
                    return await patch_team_in(
                        s, target_team, TeamPatch(member_agent_ids=ids), 1, ADA
                    )
            except AgentAlreadyAssigned as exc:
                return exc.agent_id

        async with sessions() as blocker:
            await blocker.execute(
                text("SELECT 1 FROM curie.agents WHERE id = :id FOR UPDATE"),
                {"id": min(claim_a, claim_b)},
            )
            claim_tasks = [
                asyncio.create_task(claim(team_left.id, (claim_a, claim_b))),
                asyncio.create_task(claim(team_right.id, (claim_b, claim_a))),
            ]
            await _wait_for_lock_waiters(sessions, claim_tasks, 2)
            await blocker.rollback()

        claim_outcomes = list(await asyncio.gather(*claim_tasks))
        winners = [o for o in claim_outcomes if isinstance(o, TeamWritten)]
        losers = [o for o in claim_outcomes if isinstance(o, uuid.UUID)]
        assert len(winners) == 1 and len(losers) == 1
        assert losers[0] == min(claim_a, claim_b)
        assert {m.agent_id for m in winners[0].team.members} == {claim_a, claim_b}
        assert agent_2 is not None

    _run(body)


def test_upsert_and_delete_work_type_preserve_trigger_ids_and_policy_versions(
    clean_db: None,
) -> None:
    async def body(sessions: async_sessionmaker[AsyncSession]) -> None:
        team = await seed_team(sessions, slug="wt-team")
        label_spec = WorkTypeSpec(
            slug="bug-triage",
            name="Bug triage",
            objective="Triage incoming bugs.",
            acceptable_result="Confirmed reproduction and PR.",
            admission_rule="Admit labelled issues.",
            triggers=(TriggerSpec(trigger_kind="label", enabled=True),),
            admission_mode="allow",
            autonomy_override=None,
            question_policy=None,
        )

        async with sessions.begin() as session:
            # Create without override or ci_workflow bumps version only.
            created = await upsert_work_type_in(
                session, team.id, None, label_spec, 1, ADA, FORGES
            )
            assert isinstance(created, TeamWritten) and created.changed is True
            assert (created.team.version, created.team.policy_version) == (2, 1)
            wt_id = created.team.work_types[0].id
            label_trigger_id = created.team.work_types[0].triggers[0].id

            # Duplicate slug and conflicting unfiltered trigger on a second work type are refused.
            with pytest.raises(WorkTypeSlugExists):
                await upsert_work_type_in(session, team.id, None, label_spec, 2, ADA, FORGES)
            with pytest.raises(TriggerConflict):
                await upsert_work_type_in(
                    session,
                    team.id,
                    None,
                    WorkTypeSpec(
                        slug="other-bugs",
                        name="Other bugs",
                        objective="Dup label.",
                        acceptable_result="None.",
                        admission_rule="Label.",
                        triggers=(TriggerSpec(trigger_kind="label", enabled=True),),
                    ),
                    2,
                    ADA,
                    FORGES,
                )
            with pytest.raises(RepositoryNotBound):
                await upsert_work_type_in(
                    session,
                    team.id,
                    None,
                    WorkTypeSpec(
                        slug="unbound-ci",
                        name="Unbound",
                        objective="Fix.",
                        acceptable_result="PR.",
                        admission_rule="CI.",
                        triggers=(TriggerSpec(trigger_kind="ci_workflow", workflow=UNBOUND),),
                    ),
                    2,
                    ADA,
                    FORGES,
                )
            with pytest.raises(ValueError):
                await upsert_work_type_in(
                    session,
                    team.id,
                    None,
                    WorkTypeSpec(
                        slug="two-ci",
                        name="Two CI",
                        objective="Fix.",
                        acceptable_result="PR.",
                        admission_rule="CI.",
                        triggers=(
                            TriggerSpec(trigger_kind="ci_workflow", workflow=PILOT, enabled=True),
                            TriggerSpec(
                                trigger_kind="ci_workflow", workflow=OTHER_WORKFLOW, enabled=True
                            ),
                        ),
                    ),
                    2,
                    ADA,
                    FORGES,
                )

            # Equal-value update is a no-op keeping version, policy_version and updated_by.
            noop = await upsert_work_type_in(
                session, team.id, wt_id, label_spec, 2, GRACE, FORGES
            )
            assert isinstance(noop, TeamWritten) and noop.changed is False
            assert (noop.team.version, noop.team.policy_version) == (2, 1)
            assert noop.team.work_types[0].updated_by == ADA

            # Slug rename on update raises ValueError; unknown work_type_id raises WorkTypeNotFound.
            with pytest.raises(ValueError):
                await upsert_work_type_in(
                    session,
                    team.id,
                    wt_id,
                    WorkTypeSpec(
                        slug="renamed-slug",
                        name=label_spec.name,
                        objective=label_spec.objective,
                        acceptable_result=label_spec.acceptable_result,
                        admission_rule=label_spec.admission_rule,
                    ),
                    2,
                    GRACE,
                    FORGES,
                )
            with pytest.raises(WorkTypeNotFound):
                await upsert_work_type_in(
                    session, team.id, uuid.uuid4(), label_spec, 2, GRACE, FORGES
                )

            # Toggling label enabled preserves trigger row id and bumps version only.
            toggled = await upsert_work_type_in(
                session,
                team.id,
                wt_id,
                WorkTypeSpec(
                    slug="bug-triage",
                    name="Bug triage",
                    objective="Triage incoming bugs.",
                    acceptable_result="Confirmed reproduction and PR.",
                    admission_rule="Admit labelled issues.",
                    triggers=(TriggerSpec(trigger_kind="label", enabled=False),),
                ),
                2,
                GRACE,
                FORGES,
            )
            assert isinstance(toggled, TeamWritten) and toggled.changed is True
            assert (toggled.team.version, toggled.team.policy_version) == (3, 1)
            assert toggled.team.work_types[0].triggers[0].id == label_trigger_id
            assert toggled.team.work_types[0].triggers[0].enabled is False

            # Adding ci_workflow triggers (one enabled, one disabled) bumps both counters.
            with_ci = await upsert_work_type_in(
                session,
                team.id,
                wt_id,
                WorkTypeSpec(
                    slug="bug-triage",
                    name="Bug triage",
                    objective="Triage incoming bugs.",
                    acceptable_result="Confirmed reproduction and PR.",
                    admission_rule="Admit labelled issues.",
                    triggers=(
                        TriggerSpec(trigger_kind="ci_workflow", workflow=PILOT, enabled=True),
                        TriggerSpec(
                            trigger_kind="ci_workflow", workflow=OTHER_WORKFLOW, enabled=False
                        ),
                    ),
                ),
                3,
                ADA,
                FORGES,
            )
            assert isinstance(with_ci, TeamWritten) and with_ci.changed is True
            assert (with_ci.team.version, with_ci.team.policy_version) == (4, 2)
            ids_by_wf = {
                t.workflow.workflow_id: t.id
                for t in with_ci.team.work_types[0].triggers
                if t.workflow is not None
            }

            # Swapping which ci_workflow is enabled in one PUT succeeds and keeps both trigger ids.
            swapped = await upsert_work_type_in(
                session,
                team.id,
                wt_id,
                WorkTypeSpec(
                    slug="bug-triage",
                    name="Bug triage",
                    objective="Triage incoming bugs.",
                    acceptable_result="Confirmed reproduction and PR.",
                    admission_rule="Admit labelled issues.",
                    triggers=(
                        TriggerSpec(trigger_kind="ci_workflow", workflow=PILOT, enabled=False),
                        TriggerSpec(
                            trigger_kind="ci_workflow", workflow=OTHER_WORKFLOW, enabled=True
                        ),
                    ),
                ),
                4,
                GRACE,
                FORGES,
            )
            assert isinstance(swapped, TeamWritten) and swapped.changed is True
            assert (swapped.team.version, swapped.team.policy_version) == (5, 3)
            after_ids = {
                t.workflow.workflow_id: t.id
                for t in swapped.team.work_types[0].triggers
                if t.workflow is not None
            }
            assert after_ids == ids_by_wf

            # Stale expected_version returns TeamConflict with current readback.
            stale = await delete_work_type_in(session, team.id, wt_id, 4, ADA)
            assert isinstance(stale, TeamConflict) and stale.current.version == 5

            # Deleting a work type carrying a ci_workflow trigger bumps both counters.
            deleted = await delete_work_type_in(session, team.id, wt_id, 5, ADA)
            assert isinstance(deleted, TeamWritten) and deleted.changed is True
            assert (deleted.team.version, deleted.team.policy_version) == (6, 4)
            assert deleted.team.work_types == ()

            # Create and delete a plain work type (no override, no ci_workflow): version only.
            plain_created = await upsert_work_type_in(
                session, team.id, None, label_spec, 6, ADA, FORGES
            )
            assert isinstance(plain_created, TeamWritten)
            assert (plain_created.team.version, plain_created.team.policy_version) == (7, 4)
            plain_deleted = await delete_work_type_in(
                session, team.id, plain_created.team.work_types[0].id, 7, GRACE
            )
            assert isinstance(plain_deleted, TeamWritten)
            assert (plain_deleted.team.version, plain_deleted.team.policy_version) == (8, 4)

    _run(body)


def test_delete_team_and_work_type_serialize_against_admission_and_refuse_in_use(
    clean_db: None,
) -> None:
    async def body(sessions: async_sessionmaker[AsyncSession]) -> None:
        agent_id = await seed_agent(sessions, name="acme-delete-race")
        async with sessions.begin() as session:
            await _lock_agent_key_share(session, agent_id)
            ensured = await ensure_default_team_in(session, agent_id)
            team_readback = await read_team_in(session, ensured.team_id)
            assert team_readback.seeded_selected_work_type_id is not None
            selected_wt_id = team_readback.seeded_selected_work_type_id
            ci_wt_id = team_readback.seeded_ci_work_type_id
            assert ci_wt_id is not None

        # Concurrency proof (ADR 0307 section 5.3): admission holds coworker_teams FOR SHARE
        # through WorkItem insert, so a concurrent delete_work_type_in blocks on FOR UPDATE
        # until admission commits and then refuses WorkTypeInUse rather than racing the stamp.
        async def try_delete_wt() -> str:
            try:
                async with sessions.begin() as s:
                    await delete_work_type_in(s, ensured.team_id, selected_wt_id, 1, ADA)
                    return "deleted"
            except WorkTypeInUse:
                return "in_use"

        async with sessions.begin() as admitting:
            await _lock_agent_key_share(admitting, agent_id)
            granted = await resolve_admission_in(admitting, agent_id, AdmissionSignal("label"))
            assert isinstance(granted, AdmissionGranted) and granted.work_type_id == selected_wt_id
            deleter = asyncio.create_task(try_delete_wt())
            await _wait_for_lock_waiters(sessions, [deleter], 1)
            admitting.add(
                _work_item_row(
                    tenant_id=DEFAULT_TENANT_ID,
                    agent_id=agent_id,
                    team_id=ensured.team_id,
                    work_type_id=selected_wt_id,
                    issue_num=101,
                )
            )
        assert await deleter == "in_use"

        # delete_team_in refuses TeamHasMembers while agent_id is assigned, and TeamInUse once
        # unassigned because a WorkItem still references the team.
        async with sessions.begin() as session:
            with pytest.raises(TeamHasMembers):
                await delete_team_in(session, ensured.team_id, 1)
            unassigned = await patch_team_in(
                session, ensured.team_id, TeamPatch(member_agent_ids=()), 1, ADA
            )
            assert isinstance(unassigned, TeamWritten) and unassigned.team.version == 2
            stale_del = await delete_team_in(session, ensured.team_id, 1)
            assert isinstance(stale_del, TeamConflict) and stale_del.current.version == 2
            with pytest.raises(TeamInUse):
                await delete_team_in(session, ensured.team_id, 2)

            # Deleting the unreferenced seeded CI work type clears seeded_ci_work_type_id.
            cleared_ci = await delete_work_type_in(session, ensured.team_id, ci_wt_id, 2, ADA)
            assert isinstance(cleared_ci, TeamWritten)
            assert cleared_ci.team.seeded_ci_work_type_id is None

        # An empty unreferenced team with pinned seeded work types deletes cleanly.
        disposable_agent = await seed_agent(sessions, name="acme-disposable")
        async with sessions.begin() as session:
            await _lock_agent_key_share(session, disposable_agent)
            disposable = await ensure_default_team_in(session, disposable_agent)
            removed = await patch_team_in(
                session, disposable.team_id, TeamPatch(member_agent_ids=()), 1, ADA
            )
            assert isinstance(removed, TeamWritten) and removed.team.version == 2
            assert await delete_team_in(session, disposable.team_id, 2) is None
            with pytest.raises(TeamNotFound):
                await read_team_in(session, disposable.team_id)

    _run(body)


def test_upsert_work_type_refuses_foreign_tenant(clean_db: None) -> None:
    async def body(sessions: async_sessionmaker[AsyncSession]) -> None:
        tenant_b = await _seed_tenant(sessions)
        team = await seed_team(sessions, slug="wt-upsert-tenant")
        wt_id = await seed_work_type(
            sessions,
            team,
            slug="existing-wt",
            triggers=[TriggerSpec(trigger_kind="label")],
        )
        new_spec = WorkTypeSpec(
            slug="foreign-wt",
            name="Foreign WT",
            objective="Foreign objective.",
            acceptable_result="Foreign result.",
            admission_rule="Admit manual requests.",
            triggers=(TriggerSpec(trigger_kind="manual_api"),),
        )
        update_spec = WorkTypeSpec(
            slug="existing-wt",
            name="Mutated Name",
            objective="Mutated objective.",
            acceptable_result="Mutated result.",
            admission_rule="Admit labelled issues.",
            triggers=(TriggerSpec(trigger_kind="label"),),
        )

        async with sessions.begin() as session:
            before = await read_team_in(session, team.id, tenant_id=DEFAULT_TENANT_ID)
            with pytest.raises(TeamNotFound):
                await upsert_work_type_in(
                    session,
                    team.id,
                    None,
                    new_spec,
                    before.version,
                    ADA,
                    FORGES,
                    tenant_id=tenant_b,
                )
            with pytest.raises(TeamNotFound):
                await upsert_work_type_in(
                    session,
                    team.id,
                    wt_id,
                    update_spec,
                    before.version,
                    ADA,
                    FORGES,
                    tenant_id=tenant_b,
                )
            after = await read_team_in(session, team.id, tenant_id=DEFAULT_TENANT_ID)
            assert (after.version, after.policy_version) == (before.version, before.policy_version)
            assert [(wt.id, wt.name) for wt in after.work_types] == [
                (wt.id, wt.name) for wt in before.work_types
            ]

            written = await upsert_work_type_in(
                session,
                team.id,
                wt_id,
                update_spec,
                before.version,
                ADA,
                FORGES,
                tenant_id=DEFAULT_TENANT_ID,
            )
            assert isinstance(written, TeamWritten) and written.changed is True
            assert written.team.version == before.version + 1

    _run(body)


def test_delete_work_type_refuses_foreign_tenant(clean_db: None) -> None:
    async def body(sessions: async_sessionmaker[AsyncSession]) -> None:
        tenant_b = await _seed_tenant(sessions)
        team = await seed_team(sessions, slug="wt-delete-tenant")
        wt_id = await seed_work_type(
            sessions,
            team,
            slug="protected-wt",
            triggers=[TriggerSpec(trigger_kind="label")],
        )

        async with sessions.begin() as session:
            before = await read_team_in(session, team.id, tenant_id=DEFAULT_TENANT_ID)
            with pytest.raises(TeamNotFound):
                await delete_work_type_in(
                    session, team.id, wt_id, before.version, ADA, tenant_id=tenant_b
                )
            after = await read_team_in(session, team.id, tenant_id=DEFAULT_TENANT_ID)
            assert (after.version, after.policy_version) == (before.version, before.policy_version)
            assert [wt.id for wt in after.work_types] == [wt_id]

            deleted = await delete_work_type_in(
                session, team.id, wt_id, before.version, ADA, tenant_id=DEFAULT_TENANT_ID
            )
            assert isinstance(deleted, TeamWritten) and deleted.changed is True
            assert deleted.team.work_types == ()

    _run(body)


def test_delete_team_refuses_foreign_tenant(clean_db: None) -> None:
    async def body(sessions: async_sessionmaker[AsyncSession]) -> None:
        tenant_b = await _seed_tenant(sessions)
        team = await seed_team(sessions, slug="team-delete-tenant")
        wt_id = await seed_work_type(
            sessions,
            team,
            slug="kept-wt",
            triggers=[TriggerSpec(trigger_kind="label")],
        )

        async with sessions.begin() as session:
            before = await read_team_in(session, team.id, tenant_id=DEFAULT_TENANT_ID)
            with pytest.raises(TeamNotFound):
                await delete_team_in(session, team.id, before.version, tenant_id=tenant_b)
            after = await read_team_in(session, team.id, tenant_id=DEFAULT_TENANT_ID)
            assert (after.version, after.policy_version) == (before.version, before.policy_version)
            assert [wt.id for wt in after.work_types] == [wt_id]

            assert (
                await delete_team_in(
                    session, team.id, before.version, tenant_id=DEFAULT_TENANT_ID
                )
                is None
            )
            with pytest.raises(TeamNotFound):
                await read_team_in(session, team.id, tenant_id=DEFAULT_TENANT_ID)

    _run(body)


def test_intake_rule_crud_cas_validation_and_legacy_replacement(clean_db: None) -> None:
    from curie_api import coworker_intake, coworker_team_store
    from curie_api.coworker_team_store import IntakeRuleNotFound

    upsert_intake_rule_in = coworker_team_store.upsert_intake_rule_in
    delete_intake_rule_in = coworker_team_store.delete_intake_rule_in

    async def body(sessions: async_sessionmaker[AsyncSession]) -> None:
        agent_id = await seed_agent(sessions, name="acme-rule-bot")
        team = await seed_team(sessions, slug="rule-team", agent_ids=[agent_id])
        work_type_id = await seed_work_type(
            sessions,
            team,
            slug="selected-issue",
            triggers=[TriggerSpec(trigger_kind="label")],
        )
        async with sessions.begin() as session:
            session.add(
                CoworkerTeamScope(
                    id=uuid.uuid4(),
                    tenant_id=DEFAULT_TENANT_ID,
                    team_id=team.id,
                    resource_kind="tracker",
                    provider_kind="github",
                    host="github.com",
                    external_id=str(REPO_ID),
                    display_name=REPO,
                )
            )

        spec = coworker_intake.IntakeRuleSpec(
            work_type_id=work_type_id,
            agent_id=agent_id,
            signal_key=coworker_intake.TRACKER_SIGNAL_KEY,
            provider_kind="github",
            source_host="github.com",
            connection_name="github",
            resource_kind="tracker",
            resource_native_id=str(REPO_ID),
            resource_display_name=REPO,
            pickup_labels=("curie-factory", "bug"),
            conditions=(
                coworker_intake.IntakeCondition(field="label", operator="exists", value=None),
            ),
            notes="Descriptive only",
        )
        async with sessions.begin() as session:
            created = await upsert_intake_rule_in(
                session, team.id, None, spec, 1, ADA, FORGES
            )
        assert isinstance(created, TeamWritten)
        assert created.changed is True
        assert created.team.version == 2
        assert len(created.team.intake_rules) == 1
        rule = created.team.intake_rules[0]
        assert rule.provider_kind == "github"
        assert rule.connection_name == "github"
        assert rule.binding_name == f"repo-{REPO_ID}"
        assert rule.pickup_labels == ("curie-factory", "bug")
        assert "any of curie-factory, bug" in rule.match_summary
        assert "Descriptive only" not in rule.match_summary
        assert rule.agent_id == agent_id

        # A persisted rule explicitly replaces the legacy label trigger, and
        # stale writes return the current readback.
        async with sessions() as session:
            trigger = await session.scalar(
                select(CoworkerWorkTypeTrigger).where(
                    CoworkerWorkTypeTrigger.work_type_id == work_type_id,
                    CoworkerWorkTypeTrigger.trigger_kind == "label",
                )
            )
            assert trigger is not None and trigger.enabled is True
            stale = await upsert_intake_rule_in(
                session, team.id, rule.id, spec, 1, GRACE, FORGES
            )
        assert isinstance(stale, TeamConflict)
        assert stale.current.version == 2

        # Invalid field, operator and out-of-scope resource are refused.
        bad_field = coworker_intake.IntakeRuleSpec(
            **{
                **spec.__dict__,
                "conditions": (
                    coworker_intake.IntakeCondition(field="not_a_field", operator="eq", value="x"),
                ),
            }
        )
        bad_operator = coworker_intake.IntakeRuleSpec(
            **{
                **spec.__dict__,
                "conditions": (
                    coworker_intake.IntakeCondition(
                        field="label", operator="starts_with", value="x"
                    ),
                ),
            }
        )
        bad_resource = coworker_intake.IntakeRuleSpec(
            **{**spec.__dict__, "resource_native_id": "999999"}
        )
        for invalid in (bad_field, bad_operator, bad_resource):
            async with sessions.begin() as session:
                with pytest.raises(coworker_intake.IntakeRuleError):
                    await upsert_intake_rule_in(
                        session, team.id, None, invalid, 2, ADA, FORGES
                    )

        # Updating and deleting an enabled rule preserves the team CAS and
        # never re-enables the replaced legacy trigger.
        changed_spec = coworker_intake.IntakeRuleSpec(
            **{**spec.__dict__, "pickup_labels": ("bug",), "enabled": False}
        )
        async with sessions.begin() as session:
            updated = await upsert_intake_rule_in(
                session, team.id, rule.id, changed_spec, 2, GRACE, FORGES
            )
        assert isinstance(updated, TeamWritten)
        assert updated.team.version == 3
        assert updated.team.intake_rules[0].pickup_labels == ("bug",)
        assert updated.team.intake_rules[0].enabled is False
        async with sessions.begin() as session:
            deleted = await delete_intake_rule_in(
                session, team.id, rule.id, 3, ADA
            )
        assert isinstance(deleted, TeamWritten)
        assert deleted.team.version == 4
        assert deleted.team.intake_rules == ()
        async with sessions() as session:
            trigger = await session.scalar(
                select(CoworkerWorkTypeTrigger).where(
                    CoworkerWorkTypeTrigger.work_type_id == work_type_id,
                    CoworkerWorkTypeTrigger.trigger_kind == "label",
                )
            )
            assert trigger is not None and trigger.enabled is True
            with pytest.raises(IntakeRuleNotFound):
                await delete_intake_rule_in(session, team.id, rule.id, 4, ADA)

    _run(body)
