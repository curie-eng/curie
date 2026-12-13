"""One-shot co-worker team backfill and legacy reconciliation (ADR 0307)."""

from __future__ import annotations

import uuid
from dataclasses import dataclass
from typing import Final

from sqlalchemy import exists, func, or_, select, update
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from . import coworker_team_store
from .factory_autonomy import INITIAL_FACTORY_LEVEL, AutonomyLevel, BoundWorkflow
from .forges.types import Actor, RepositoryRef
from .models import (
    Agent,
    AgentChannel,
    CoworkerTeamBackfillState,
    CoworkerTeamMember,
    FactoryAutonomyPolicy,
    FactoryAutonomyWorkflow,
    WorkItem,
)

_FACTORY_CHANNEL_KINDS: Final = ("github", "jira", "gitlab")
_SEEDED_WORK_TYPES_PER_TEAM: Final = 2


@dataclass(frozen=True)
class Phase1Result:
    ran: bool
    teams_created: int
    work_types_created: int


@dataclass(frozen=True)
class BackfillBatch:
    teams_created: int
    work_types_created: int
    legacy_policies_reconciled: int
    work_items_updated: int
    work_items_untyped: int
    skipped_no_team: int
    skipped_deleted_work_type: int
    remaining: int


async def _seed_for_agent(
    session: AsyncSession, agent_id: uuid.UUID
) -> coworker_team_store.DefaultTeamSeed:
    policy = (
        await session.execute(
            select(FactoryAutonomyPolicy)
            .where(FactoryAutonomyPolicy.agent_id == agent_id)
            .with_for_update(read=True)
        )
    ).scalar_one_or_none()
    if policy is None:
        return coworker_team_store.DefaultTeamSeed(
            default_level=INITIAL_FACTORY_LEVEL,
            policy_version=1,
            legacy_policy_version=0,
        )
    workflow_row = (
        await session.execute(
            select(FactoryAutonomyWorkflow)
            .where(FactoryAutonomyWorkflow.agent_id == agent_id)
            .order_by(
                FactoryAutonomyWorkflow.enrolled_at.asc(),
                FactoryAutonomyWorkflow.repo_kind.asc(),
                FactoryAutonomyWorkflow.repo_host.asc(),
                FactoryAutonomyWorkflow.repo_project_id.asc(),
                FactoryAutonomyWorkflow.workflow_id.asc(),
            )
        )
    ).scalars().first()
    ci_workflow: BoundWorkflow | None = None
    ci_override: AutonomyLevel | None = None
    if workflow_row is not None:
        ci_workflow = BoundWorkflow(
            repository=RepositoryRef(
                kind=workflow_row.repo_kind,
                host=workflow_row.repo_host,
                project_id=workflow_row.repo_project_id,
                path=workflow_row.repo_path,
            ),
            workflow_id=workflow_row.workflow_id,
        )
        ci_override = (
            None
            if workflow_row.override_level is None
            else AutonomyLevel(workflow_row.override_level)
        )
    actor: Actor | None = None
    if policy.updated_by_id is not None and policy.updated_by_login is not None:
        actor = Actor(id=policy.updated_by_id, login=policy.updated_by_login)
    elif workflow_row is not None:
        actor = Actor(id=workflow_row.updated_by_id, login=workflow_row.updated_by_login)
    return coworker_team_store.DefaultTeamSeed(
        default_level=AutonomyLevel(policy.default_level),
        policy_version=max(1, policy.version),
        legacy_policy_version=policy.version,
        ci_workflow=ci_workflow,
        ci_override=ci_override,
        actor=actor,
    )


async def backfill_agents_phase1(sessions: async_sessionmaker[AsyncSession]) -> Phase1Result:
    """Create default co-worker teams for existing factory agents, once."""
    async with sessions.begin() as session:
        await session.execute(
            insert(CoworkerTeamBackfillState)
            .values(id=1)
            .on_conflict_do_nothing(index_elements=[CoworkerTeamBackfillState.id])
        )
        state = (
            await session.execute(
                select(CoworkerTeamBackfillState)
                .where(CoworkerTeamBackfillState.id == 1)
                .with_for_update()
            )
        ).scalar_one()
        if state.phase1_completed_at is not None:
            return Phase1Result(ran=False, teams_created=0, work_types_created=0)

        candidate_ids = list(
            (
                await session.scalars(
                    select(Agent.id)
                    .where(
                        ~exists(select(1).where(CoworkerTeamMember.agent_id == Agent.id)),
                        or_(
                            exists(
                                select(1).where(
                                    AgentChannel.agent_id == Agent.id,
                                    AgentChannel.kind.in_(_FACTORY_CHANNEL_KINDS),
                                )
                            ),
                            exists(select(1).where(WorkItem.agent_id == Agent.id)),
                            exists(select(1).where(FactoryAutonomyPolicy.agent_id == Agent.id)),
                        ),
                    )
                    .order_by(Agent.id.asc())
                    .with_for_update(read=True, key_share=True)
                )
            ).all()
        )

        teams_created = 0
        work_types_created = 0
        for agent_id in candidate_ids:
            seed = await _seed_for_agent(session, agent_id)
            ensured = await coworker_team_store.ensure_default_team_in(session, agent_id, seed)
            if ensured.created:
                teams_created += 1
                work_types_created += _SEEDED_WORK_TYPES_PER_TEAM

        await session.execute(
            update(CoworkerTeamBackfillState)
            .where(CoworkerTeamBackfillState.id == 1)
            .values(phase1_completed_at=func.now())
        )
        return Phase1Result(
            ran=True,
            teams_created=teams_created,
            work_types_created=work_types_created,
        )


async def reconcile_legacy_policy_writes_in(session: AsyncSession) -> int | None:
    raise NotImplementedError


async def backfill_work_items_batch(
    sessions: async_sessionmaker[AsyncSession],
    *,
    tenant_id: uuid.UUID | None,
    batch_size: int,
) -> BackfillBatch:
    raise NotImplementedError
