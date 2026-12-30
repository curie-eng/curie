"""Co-worker team admission and policy resolution tests on real Postgres (ADR 0307)."""

from __future__ import annotations

import asyncio
import uuid
from collections.abc import Awaitable, Callable

import pytest
from coworker_team_support import seed_agent, seed_team, seed_work_type
from curie_api.config import get_settings
from curie_api.coworker_policy import (
    AdmissionGranted,
    AdmissionRefused,
    AdmissionSignal,
    WorkTypePolicy,
    resolve_admission,
    resolve_admission_in,
    resolve_work_type_policy_in,
    spans_other_repositories_in,
)
from curie_api.coworker_team_store import TriggerSpec
from curie_api.factory_autonomy import AutonomyLevel, BoundWorkflow, EffectivePolicy
from curie_api.forges.types import RepositoryRef
from curie_api.models import DEFAULT_TENANT_ID, Agent, CoworkerTeamScope, Tenant
from sqlalchemy import select, text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

REPO_A = RepositoryRef(
    kind="github", host="github.com", project_id="1001", path="acme-corp/acme-bot"
)
REPO_A_RENAMED = RepositoryRef(
    kind="github", host="github.com", project_id="1001", path="acme-corp/renamed-bot"
)
REPO_B = RepositoryRef(
    kind="github", host="github.com", project_id="1002", path="acme-corp/other-repo"
)
WF_A = BoundWorkflow(repository=REPO_A, workflow_id=42)
WF_A_RENAMED = BoundWorkflow(repository=REPO_A_RENAMED, workflow_id=42)
WF_OTHER = BoundWorkflow(repository=REPO_A, workflow_id=99)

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


async def _lock_agent_key_share(session: AsyncSession, agent_id: uuid.UUID) -> None:
    found = await session.scalar(
        select(Agent.id).where(Agent.id == agent_id).with_for_update(read=True, key_share=True)
    )
    assert found == agent_id


def test_admission_signal_validates_workflow_presence() -> None:
    assert AdmissionSignal("label").workflow is None
    assert AdmissionSignal("ci_workflow", WF_A).workflow == WF_A
    with pytest.raises(ValueError):
        AdmissionSignal("ci_workflow")
    with pytest.raises(ValueError):
        AdmissionSignal("label", WF_A)


@pytest.mark.parametrize(
    "level",
    [
        AutonomyLevel.SUPERVISED,
        AutonomyLevel.GUIDED,
        AutonomyLevel.TRUSTED,
        AutonomyLevel.AUTONOMOUS,
    ],
    ids=["supervised", "guided", "trusted", "autonomous"],
)
def test_resolve_admission_grants_supervised_through_autonomous(
    clean_db: None, level: AutonomyLevel
) -> None:
    async def body(sessions: async_sessionmaker[AsyncSession]) -> None:
        agent_id = await seed_agent(sessions)
        team = await seed_team(
            sessions, agent_ids=[agent_id], default_level=int(level), policy_version=3
        )
        wt_id = await seed_work_type(
            sessions,
            team,
            slug="selected-issue",
            triggers=[TriggerSpec(trigger_kind="label")],
        )

        async with sessions.begin() as session:
            await _lock_agent_key_share(session, agent_id)
            result = await resolve_admission_in(session, agent_id, AdmissionSignal("label"))
            assert result == AdmissionGranted(
                team_id=team.id,
                work_type_id=wt_id,
                work_type_slug="selected-issue",
                level=level,
                source="default",
                policy_version=3,
            )

    _run(body)


def test_resolve_admission_refusal_order_and_ci_path_independence(clean_db: None) -> None:
    async def body(sessions: async_sessionmaker[AsyncSession]) -> None:
        unassigned = await seed_agent(sessions)
        agent_id = await seed_agent(sessions)
        team = await seed_team(sessions, agent_ids=[agent_id], default_level=2, policy_version=4)

        deny_and_off_wt = await seed_work_type(
            sessions,
            team,
            slug="denied-and-off",
            triggers=[TriggerSpec(trigger_kind="label")],
            admission_mode="deny",
            autonomy_override=0,
        )
        off_wt = await seed_work_type(
            sessions,
            team,
            slug="off-only",
            triggers=[TriggerSpec(trigger_kind="slack_kickoff")],
            admission_mode="allow",
            autonomy_override=0,
        )
        ci_wt = await seed_work_type(
            sessions,
            team,
            slug="ci-repair",
            triggers=[TriggerSpec(trigger_kind="ci_workflow", workflow=WF_A)],
            autonomy_override=3,
        )
        await seed_work_type(
            sessions,
            team,
            slug="disabled-manual",
            triggers=[TriggerSpec(trigger_kind="manual_api", enabled=False)],
        )

        async with sessions.begin() as session:
            assert await resolve_admission_in(
                session, unassigned, AdmissionSignal("label")
            ) == AdmissionRefused(reason="no_team")

            # deny takes precedence over policy_off.
            assert await resolve_admission_in(
                session, agent_id, AdmissionSignal("label")
            ) == AdmissionRefused(
                reason="admission_denied", team_id=team.id, work_type_id=deny_and_off_wt
            )

            # allow + effective OFF -> policy_off.
            assert await resolve_admission_in(
                session, agent_id, AdmissionSignal("slack_kickoff")
            ) == AdmissionRefused(reason="policy_off", team_id=team.id, work_type_id=off_wt)

            # Disabled trigger or unmatched CI workflow -> trigger_unmatched.
            assert await resolve_admission_in(
                session, agent_id, AdmissionSignal("manual_api")
            ) == AdmissionRefused(reason="trigger_unmatched", team_id=team.id)
            assert await resolve_admission_in(
                session, agent_id, AdmissionSignal("ci_workflow", WF_OTHER)
            ) == AdmissionRefused(reason="trigger_unmatched", team_id=team.id)

            # CI workflow matches immutable identity even when repository path changed.
            assert await resolve_admission_in(
                session, agent_id, AdmissionSignal("ci_workflow", WF_A_RENAMED)
            ) == AdmissionGranted(
                team_id=team.id,
                work_type_id=ci_wt,
                work_type_slug="ci-repair",
                level=AutonomyLevel.TRUSTED,
                source="override",
                policy_version=4,
            )

    _run(body)


def test_resolve_admission_in_holds_for_share_and_advisory_releases_locks(clean_db: None) -> None:
    async def body(sessions: async_sessionmaker[AsyncSession]) -> None:
        agent_id = await seed_agent(sessions)
        team = await seed_team(sessions, agent_ids=[agent_id], default_level=2)
        wt_id = await seed_work_type(
            sessions,
            team,
            slug="selected-issue",
            triggers=[TriggerSpec(trigger_kind="label")],
        )

        # resolve_admission_in holds coworker_teams FOR SHARE until commit.
        async with sessions.begin() as admitting:
            await _lock_agent_key_share(admitting, agent_id)
            granted = await resolve_admission_in(admitting, agent_id, AdmissionSignal("label"))
            assert isinstance(granted, AdmissionGranted) and granted.work_type_id == wt_id
            async with sessions.begin() as writer:
                with pytest.raises(DBAPIError):
                    await writer.execute(
                        text("SELECT 1 FROM curie.coworker_teams WHERE id = :id FOR UPDATE NOWAIT"),
                        {"id": team.id},
                    )

        # Advisory resolve_admission returns the same result and releases locks on return.
        advisory = await resolve_admission(sessions, agent_id, AdmissionSignal("label"))
        assert isinstance(advisory, AdmissionGranted) and advisory.work_type_id == wt_id
        assert await resolve_admission(sessions, uuid.uuid4(), AdmissionSignal("label")) == (
            AdmissionRefused(reason="no_team")
        )
        async with sessions.begin() as writer:
            locked = await writer.scalar(
                text("SELECT id FROM curie.coworker_teams WHERE id = :id FOR UPDATE NOWAIT"),
                {"id": team.id},
            )
            assert locked == team.id

    _run(body)


def test_resolve_work_type_policy_covers_stamped_id_fallback_other_trigger_and_locks(
    clean_db: None,
) -> None:
    async def body(sessions: async_sessionmaker[AsyncSession]) -> None:
        agent_id = await seed_agent(sessions)
        old_team = await seed_team(sessions, slug="old-team", default_level=3, policy_version=6)
        new_team = await seed_team(
            sessions, slug="new-team", agent_ids=[agent_id], default_level=2, policy_version=2
        )

        stamped_wt = await seed_work_type(
            sessions,
            old_team,
            slug="stamped-ci",
            triggers=[
                TriggerSpec(trigger_kind="ci_workflow", workflow=WF_A),
                TriggerSpec(trigger_kind="label", enabled=False),
            ],
            autonomy_override=None,
        )
        mixed_wt = await seed_work_type(
            sessions,
            new_team,
            slug="mixed-ci",
            triggers=[
                TriggerSpec(trigger_kind="ci_workflow", workflow=WF_A),
                TriggerSpec(trigger_kind="slack_kickoff", enabled=True),
            ],
            autonomy_override=4,
        )

        async with sessions.begin() as session:
            # Explicit work_type_id reads old_team even though agent_id now belongs to new_team.
            policy = await resolve_work_type_policy_in(
                session,
                agent_id=agent_id,
                work_type_id=stamped_wt,
                workflow=WF_A,
                lock="none",
            )
            assert policy == WorkTypePolicy(
                team_id=old_team.id,
                work_type_id=stamped_wt,
                effective=EffectivePolicy(level=AutonomyLevel.TRUSTED, version=6, source="default"),
                has_other_enabled_trigger=False,
            )

            # Missing explicit work_type_id returns None (no fallback when work_type_id is set).
            assert (
                await resolve_work_type_policy_in(
                    session,
                    agent_id=agent_id,
                    work_type_id=uuid.uuid4(),
                    workflow=WF_A,
                    lock="none",
                )
                is None
            )

            # work_type_id=None falls back to agent's current team's enabled ci_workflow trigger.
            fallback = await resolve_work_type_policy_in(
                session,
                agent_id=agent_id,
                work_type_id=None,
                workflow=WF_A_RENAMED,
                lock="none",
            )
            assert fallback == WorkTypePolicy(
                team_id=new_team.id,
                work_type_id=mixed_wt,
                effective=EffectivePolicy(
                    level=AutonomyLevel.AUTONOMOUS, version=2, source="override"
                ),
                has_other_enabled_trigger=True,
            )
            assert (
                await resolve_work_type_policy_in(
                    session,
                    agent_id=agent_id,
                    work_type_id=None,
                    workflow=None,
                    lock="none",
                )
                is None
            )

        # Verify lock="share" blocks FOR UPDATE NOWAIT while allowing FOR SHARE NOWAIT.
        async with sessions.begin() as session:
            await resolve_work_type_policy_in(
                session, agent_id=agent_id, work_type_id=stamped_wt, workflow=None, lock="share"
            )
            async with sessions.begin() as other:
                assert (
                    await other.scalar(
                        text("SELECT id FROM curie.coworker_teams WHERE id = :id FOR SHARE NOWAIT"),
                        {"id": old_team.id},
                    )
                    == old_team.id
                )
                with pytest.raises(DBAPIError):
                    await other.execute(
                        text(
                            "SELECT 1 FROM curie.coworker_teams WHERE id = :id FOR UPDATE NOWAIT"
                        ),
                        {"id": old_team.id},
                    )

        # Verify lock="update" blocks FOR SHARE NOWAIT.
        async with sessions.begin() as session:
            await resolve_work_type_policy_in(
                session, agent_id=agent_id, work_type_id=None, workflow=WF_A, lock="update"
            )
            async with sessions.begin() as other:
                with pytest.raises(DBAPIError):
                    await other.execute(
                        text("SELECT 1 FROM curie.coworker_teams WHERE id = :id FOR SHARE NOWAIT"),
                        {"id": new_team.id},
                    )

        # Foreign-tenant work_type_id is refused (None) and never locks the foreign team,
        # while a historical work_type_id on another team in the SAME tenant still resolves.
        tenant_b = uuid.uuid4()
        async with sessions.begin() as session:
            session.add(Tenant(id=tenant_b, deployment_id=f"dep-{tenant_b.hex[:8]}"))
        foreign_team = await seed_team(
            sessions, tenant_id=tenant_b, slug="foreign-team", default_level=4, policy_version=9
        )
        foreign_wt = await seed_work_type(sessions, foreign_team, slug="foreign-wt")

        async with sessions.begin() as session:
            denied = await resolve_work_type_policy_in(
                session, agent_id=agent_id, work_type_id=foreign_wt, workflow=WF_A, lock="update"
            )
            assert denied is None
            # Confirm foreign_team was NOT locked by the rejected cross-tenant lookup.
            async with sessions.begin() as other:
                unlocked = await other.scalar(
                    text("SELECT id FROM curie.coworker_teams WHERE id = :id FOR UPDATE NOWAIT"),
                    {"id": foreign_team.id},
                )
                assert unlocked == foreign_team.id

            # Same-tenant historical team (old_team) still resolves cleanly.
            same_tenant = await resolve_work_type_policy_in(
                session, agent_id=agent_id, work_type_id=stamped_wt, workflow=None, lock="share"
            )
            assert same_tenant is not None and same_tenant.team_id == old_team.id

    _run(body)


def test_spans_other_repositories_checks_repo_scopes_and_member_bindings(clean_db: None) -> None:
    async def body(sessions: async_sessionmaker[AsyncSession]) -> None:
        agent_same = await seed_agent(
            sessions,
            channels=[
                ("github", "ACME-CORP/ACME-BOT"),
                ("jira", "OTHER-PROJECT"),
                ("slack", "C0EXAMPLE1"),
            ],
        )
        team = await seed_team(sessions, slug="single-repo", agent_ids=[agent_same])
        async with sessions.begin() as session:
            session.add(
                CoworkerTeamScope(
                    id=uuid.uuid4(),
                    tenant_id=DEFAULT_TENANT_ID,
                    team_id=team.id,
                    resource_kind="repository",
                    provider_kind="github",
                    host="",
                    external_id="acme-corp/acme-bot",
                    display_name="acme-corp/acme-bot",
                )
            )
            session.add(
                CoworkerTeamScope(
                    id=uuid.uuid4(),
                    tenant_id=DEFAULT_TENANT_ID,
                    team_id=team.id,
                    resource_kind="tracker",
                    provider_kind="jira",
                    host="",
                    external_id="DIFFERENT",
                    display_name="DIFFERENT",
                )
            )

        async with sessions() as session:
            assert await spans_other_repositories_in(session, team.id, REPO_A) is False
            assert await spans_other_repositories_in(session, team.id, REPO_B) is True

        # Adding a second member agent bound to another repository flips it to True.
        agent_other = await seed_agent(sessions, channels=[("github", REPO_B.path)])
        team_with_member = await seed_team(
            sessions, slug="multi-member", agent_ids=[agent_other]
        )
        async with sessions() as session:
            assert await spans_other_repositories_in(session, team_with_member.id, REPO_A) is True
            assert await spans_other_repositories_in(session, team_with_member.id, REPO_B) is False

        # A repository scope naming another repo flips it to True even with no members.
        team_with_scope = await seed_team(sessions, slug="multi-scope")
        async with sessions.begin() as session:
            session.add(
                CoworkerTeamScope(
                    id=uuid.uuid4(),
                    tenant_id=DEFAULT_TENANT_ID,
                    team_id=team_with_scope.id,
                    resource_kind="repository",
                    provider_kind="github",
                    host="",
                    external_id=REPO_B.path,
                    display_name=REPO_B.path,
                )
            )
        async with sessions() as session:
            assert await spans_other_repositories_in(session, team_with_scope.id, REPO_A) is True

        # Hostless numeric external_id matching project_id (not path) must still span other repos.
        gitlab_repo = RepositoryRef(
            kind="gitlab", host="gitlab.example.com", project_id="42", path="acme-corp/acme-bot"
        )
        team_numeric_scope = await seed_team(sessions, slug="numeric-gitlab-scope")
        async with sessions.begin() as session:
            session.add(
                CoworkerTeamScope(
                    id=uuid.uuid4(),
                    tenant_id=DEFAULT_TENANT_ID,
                    team_id=team_numeric_scope.id,
                    resource_kind="repository",
                    provider_kind="gitlab",
                    host="",
                    external_id="42",
                    display_name="other-org/other-repo",
                )
            )
        async with sessions() as session:
            assert (
                await spans_other_repositories_in(session, team_numeric_scope.id, gitlab_repo)
                is True
            )

    _run(body)
