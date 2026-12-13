"""One-shot co-worker team backfill and legacy reconciliation (ADR 0307)."""

from __future__ import annotations

import uuid
from collections import defaultdict
from dataclasses import dataclass
from typing import Any, Final

from sqlalchemy import ColumnElement, and_, exists, func, or_, select, update
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from . import coworker_team_store
from .coworker_team_store import SCHEDULED_CI_REPAIR_SLUG
from .factory_autonomy import INITIAL_FACTORY_LEVEL, AutonomyLevel, BoundWorkflow
from .forges.types import Actor, RepositoryRef
from .models import (
    Agent,
    AgentChannel,
    CoworkerTeam,
    CoworkerTeamBackfillState,
    CoworkerTeamMember,
    CoworkerWorkType,
    CoworkerWorkTypeTrigger,
    FactoryAutonomyPolicy,
    FactoryAutonomyWorkflow,
    FactoryScheduledItem,
    FactorySlackThread,
    WorkItem,
)

_FACTORY_CHANNEL_KINDS: Final = ("github", "jira", "gitlab")
_SEEDED_WORK_TYPES_PER_TEAM: Final = 2
_MAX_BATCH_SIZE: Final = 2000
_DERIVED_BACKFILL_SOURCE: Final = "derived_backfill"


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


async def _first_legacy_workflow(
    session: AsyncSession, agent_id: uuid.UUID
) -> FactoryAutonomyWorkflow | None:
    return (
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


async def _sync_legacy_workflow_in(
    session: AsyncSession,
    team: CoworkerTeam,
    workflow: FactoryAutonomyWorkflow,
) -> None:
    target_wt_id: uuid.UUID | None = None
    if team.seeded_ci_work_type_id is not None:
        target_wt_id = await session.scalar(
            select(CoworkerWorkType.id).where(
                CoworkerWorkType.team_id == team.id,
                CoworkerWorkType.id == team.seeded_ci_work_type_id,
            )
        )
    if target_wt_id is None:
        target_wt_id = await session.scalar(
            select(CoworkerWorkType.id).where(
                CoworkerWorkType.team_id == team.id,
                CoworkerWorkType.slug == SCHEDULED_CI_REPAIR_SLUG,
            )
        )
    if target_wt_id is None:
        return

    override_int = (
        None if workflow.override_level is None else int(AutonomyLevel(workflow.override_level))
    )
    async with session.begin_nested():
        await session.execute(
            update(CoworkerWorkType)
            .where(
                CoworkerWorkType.team_id == team.id,
                CoworkerWorkType.id == target_wt_id,
            )
            .values(
                autonomy_override=override_int,
                updated_by_id=workflow.updated_by_id,
                updated_by_login=workflow.updated_by_login,
                updated_at=workflow.updated_at,
            )
        )

        enabled_same_id = await session.scalar(
            select(CoworkerWorkTypeTrigger.id).where(
                CoworkerWorkTypeTrigger.team_id == team.id,
                CoworkerWorkTypeTrigger.trigger_kind == "ci_workflow",
                CoworkerWorkTypeTrigger.enabled.is_(True),
                CoworkerWorkTypeTrigger.repo_kind == workflow.repo_kind,
                CoworkerWorkTypeTrigger.repo_host == workflow.repo_host,
                CoworkerWorkTypeTrigger.repo_project_id == workflow.repo_project_id,
                CoworkerWorkTypeTrigger.workflow_id == workflow.workflow_id,
            )
        )
        if enabled_same_id is not None:
            await session.execute(
                update(CoworkerWorkTypeTrigger)
                .where(CoworkerWorkTypeTrigger.id == enabled_same_id)
                .values(repo_path=workflow.repo_path)
            )
            return

        await session.execute(
            update(CoworkerWorkTypeTrigger)
            .where(
                CoworkerWorkTypeTrigger.work_type_id == target_wt_id,
                CoworkerWorkTypeTrigger.trigger_kind == "ci_workflow",
                CoworkerWorkTypeTrigger.enabled.is_(True),
            )
            .values(enabled=False)
        )

        disabled_same_id = await session.scalar(
            select(CoworkerWorkTypeTrigger.id).where(
                CoworkerWorkTypeTrigger.team_id == team.id,
                CoworkerWorkTypeTrigger.work_type_id == target_wt_id,
                CoworkerWorkTypeTrigger.trigger_kind == "ci_workflow",
                CoworkerWorkTypeTrigger.repo_kind == workflow.repo_kind,
                CoworkerWorkTypeTrigger.repo_host == workflow.repo_host,
                CoworkerWorkTypeTrigger.repo_project_id == workflow.repo_project_id,
                CoworkerWorkTypeTrigger.workflow_id == workflow.workflow_id,
            )
        )
        if disabled_same_id is not None:
            await session.execute(
                update(CoworkerWorkTypeTrigger)
                .where(CoworkerWorkTypeTrigger.id == disabled_same_id)
                .values(enabled=True, repo_path=workflow.repo_path)
            )
        else:
            await session.execute(
                insert(CoworkerWorkTypeTrigger).values(
                    id=uuid.uuid4(),
                    tenant_id=team.tenant_id,
                    team_id=team.id,
                    work_type_id=target_wt_id,
                    trigger_kind="ci_workflow",
                    repo_kind=workflow.repo_kind,
                    repo_host=workflow.repo_host,
                    repo_project_id=workflow.repo_project_id,
                    repo_path=workflow.repo_path,
                    workflow_id=workflow.workflow_id,
                    enabled=True,
                )
            )


async def reconcile_legacy_policy_writes_in(session: AsyncSession) -> int | None:
    """Reconcile any N-1 legacy policy writes once, guarded by legacy_reconciled_at."""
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
    if state.legacy_reconciled_at is not None:
        return None

    # Global lock order: agents FOR KEY SHARE in ascending id order before teams FOR UPDATE.
    legacy_agent_ids = list(
        (
            await session.scalars(
                select(Agent.id)
                .join(FactoryAutonomyPolicy, FactoryAutonomyPolicy.agent_id == Agent.id)
                .order_by(Agent.id.asc())
                .with_for_update(read=True, key_share=True)
            )
        ).all()
    )

    reconciled = 0
    if legacy_agent_ids:
        policies = {
            row.agent_id: row
            for row in (
                await session.execute(
                    select(FactoryAutonomyPolicy)
                    .where(FactoryAutonomyPolicy.agent_id.in_(legacy_agent_ids))
                    .with_for_update(read=True)
                )
            )
            .scalars()
            .all()
        }
        member_rows = (
            await session.execute(
                select(CoworkerTeamMember.agent_id, CoworkerTeamMember.team_id).where(
                    CoworkerTeamMember.agent_id.in_(legacy_agent_ids)
                )
            )
        ).all()
        policies_by_team: dict[uuid.UUID, list[FactoryAutonomyPolicy]] = defaultdict(list)
        for agent_id, team_id in sorted(member_rows, key=lambda pair: (pair[1], pair[0])):
            policy = policies.get(agent_id)
            if policy is not None:
                policies_by_team[team_id].append(policy)

        team_ids = sorted(policies_by_team)
        if team_ids:
            teams = {
                team.id: team
                for team in (
                    await session.execute(
                        select(CoworkerTeam)
                        .where(CoworkerTeam.id.in_(team_ids))
                        .order_by(CoworkerTeam.id.asc())
                        .with_for_update()
                        .execution_options(populate_existing=True)
                    )
                )
                .scalars()
                .all()
            }
            for team_id in team_ids:
                team = teams.get(team_id)
                if team is None:
                    continue
                for legacy in policies_by_team[team_id]:
                    baseline = (
                        0 if team.legacy_policy_version is None else team.legacy_policy_version
                    )
                    if legacy.version <= baseline:
                        continue

                    if team.legacy_policy_version is not None:
                        new_pod_write = team.policy_version != max(1, team.legacy_policy_version)
                    else:
                        new_pod_write = team.policy_version > 1 or team.updated_at is not None

                    if not new_pod_write:
                        workflow = await _first_legacy_workflow(session, legacy.agent_id)
                        next_policy_version = max(team.policy_version + 1, legacy.version)
                        team_values: dict[str, Any] = {
                            "default_autonomy_level": int(AutonomyLevel(legacy.default_level)),
                            "version": team.version + 1,
                            "policy_version": next_policy_version,
                            "legacy_policy_version": legacy.version,
                        }
                        if (
                            legacy.updated_by_id is not None
                            and legacy.updated_by_login is not None
                            and legacy.updated_at is not None
                        ):
                            team_values |= {
                                "updated_by_id": legacy.updated_by_id,
                                "updated_by_login": legacy.updated_by_login,
                                "updated_at": legacy.updated_at,
                            }
                        elif workflow is not None and team.updated_by_id is None:
                            team_values |= {
                                "updated_by_id": workflow.updated_by_id,
                                "updated_by_login": workflow.updated_by_login,
                                "updated_at": workflow.updated_at,
                            }
                        if workflow is not None:
                            await _sync_legacy_workflow_in(session, team, workflow)
                        await session.execute(
                            update(CoworkerTeam)
                            .where(CoworkerTeam.id == team.id)
                            .values(**team_values)
                        )
                        team.default_autonomy_level = int(AutonomyLevel(legacy.default_level))
                        team.version += 1
                        team.policy_version = next_policy_version
                        team.legacy_policy_version = legacy.version
                        if "updated_by_id" in team_values:
                            team.updated_by_id = team_values["updated_by_id"]
                            team.updated_by_login = team_values["updated_by_login"]
                            team.updated_at = team_values["updated_at"]
                    else:
                        next_policy_version = max(team.policy_version, legacy.version) + 1
                        await session.execute(
                            update(CoworkerTeam)
                            .where(CoworkerTeam.id == team.id)
                            .values(
                                version=team.version + 1,
                                policy_version=next_policy_version,
                                legacy_policy_version=legacy.version,
                            )
                        )
                        team.version += 1
                        team.policy_version = next_policy_version
                        team.legacy_policy_version = legacy.version
                    reconciled += 1

    await session.execute(
        update(CoworkerTeamBackfillState)
        .where(CoworkerTeamBackfillState.id == 1)
        .values(legacy_reconciled_at=func.now())
    )
    return reconciled


def _has_scheduled_trigger() -> ColumnElement[bool]:
    return exists(select(1).where(FactoryScheduledItem.work_item_id == WorkItem.id))


def _has_selected_trigger() -> ColumnElement[bool]:
    return or_(
        WorkItem.trigger_label.is_not(None),
        exists(
            select(1).where(
                FactorySlackThread.work_item_id == WorkItem.id,
                FactorySlackThread.origin == "kickoff",
            )
        ),
    )


def _eligible_work_item_predicate() -> ColumnElement[bool]:
    has_scheduled = _has_scheduled_trigger()
    has_selected = _has_selected_trigger()
    return or_(
        WorkItem.team_id.is_(None),
        and_(
            WorkItem.team_id == CoworkerTeam.id,
            WorkItem.work_type_id.is_(None),
            or_(
                and_(has_scheduled, CoworkerTeam.seeded_ci_work_type_id.is_not(None)),
                and_(
                    ~has_scheduled,
                    has_selected,
                    CoworkerTeam.seeded_selected_work_type_id.is_not(None),
                ),
            ),
        ),
    )


def _deleted_work_type_predicate() -> ColumnElement[bool]:
    has_scheduled = _has_scheduled_trigger()
    has_selected = _has_selected_trigger()
    return and_(
        WorkItem.work_type_id.is_(None),
        or_(WorkItem.team_id.is_(None), WorkItem.team_id == CoworkerTeam.id),
        or_(
            and_(has_scheduled, CoworkerTeam.seeded_ci_work_type_id.is_(None)),
            and_(
                ~has_scheduled,
                has_selected,
                CoworkerTeam.seeded_selected_work_type_id.is_(None),
            ),
        ),
    )


async def backfill_work_items_batch(
    sessions: async_sessionmaker[AsyncSession],
    *,
    tenant_id: uuid.UUID | None,
    batch_size: int,
) -> BackfillBatch:
    """Run one-shot Phase 1 and legacy reconciliation, then one Phase 2 keyset batch."""
    if isinstance(batch_size, bool) or not 1 <= batch_size <= _MAX_BATCH_SIZE:
        raise ValueError(f"batch_size must be an integer from 1 to {_MAX_BATCH_SIZE}")

    phase1 = await backfill_agents_phase1(sessions)

    async with sessions.begin() as session:
        reconciled = await reconcile_legacy_policy_writes_in(session)
    legacy_policies_reconciled = 0 if reconciled is None else reconciled

    work_items_updated = 0
    work_items_untyped = 0

    async with sessions.begin() as session:
        eligible_predicate = _eligible_work_item_predicate()
        candidate_stmt = (
            select(WorkItem.id)
            .join(Agent, Agent.id == WorkItem.agent_id)
            .join(CoworkerTeamMember, CoworkerTeamMember.agent_id == WorkItem.agent_id)
            .join(CoworkerTeam, CoworkerTeam.id == CoworkerTeamMember.team_id)
            .where(eligible_predicate)
            .order_by(WorkItem.id.asc())
            .limit(batch_size)
        )
        if tenant_id is not None:
            candidate_stmt = candidate_stmt.where(Agent.tenant_id == tenant_id)
        candidate_ids = list((await session.scalars(candidate_stmt)).all())

        if candidate_ids:
            # Global lock order: work_items FOR UPDATE in ascending id order,
            # then coworker_teams FOR SHARE in ascending id order.
            locked_items = list(
                (
                    await session.execute(
                        select(WorkItem)
                        .where(WorkItem.id.in_(candidate_ids))
                        .order_by(WorkItem.id.asc())
                        .with_for_update()
                        .execution_options(populate_existing=True)
                    )
                )
                .scalars()
                .all()
            )
            locked_ids = [item.id for item in locked_items]
            agent_ids = sorted({item.agent_id for item in locked_items})
            team_id_by_agent = {
                row.agent_id: row.team_id
                for row in (
                    await session.execute(
                        select(CoworkerTeamMember.agent_id, CoworkerTeamMember.team_id).where(
                            CoworkerTeamMember.agent_id.in_(agent_ids)
                        )
                    )
                ).all()
            }
            distinct_team_ids = sorted(set(team_id_by_agent.values()))
            teams_by_id: dict[uuid.UUID, CoworkerTeam] = {}
            if distinct_team_ids:
                teams_by_id = {
                    team.id: team
                    for team in (
                        await session.execute(
                            select(CoworkerTeam)
                            .where(CoworkerTeam.id.in_(distinct_team_ids))
                            .order_by(CoworkerTeam.id.asc())
                            .with_for_update(read=True)
                            .execution_options(populate_existing=True)
                        )
                    )
                    .scalars()
                    .all()
                }
            scheduled_ids = {
                row
                for row in (
                    await session.scalars(
                        select(FactoryScheduledItem.work_item_id).where(
                            FactoryScheduledItem.work_item_id.in_(locked_ids)
                        )
                    )
                ).all()
                if row is not None
            }
            kickoff_ids = set(
                (
                    await session.scalars(
                        select(FactorySlackThread.work_item_id).where(
                            FactorySlackThread.work_item_id.in_(locked_ids),
                            FactorySlackThread.origin == "kickoff",
                        )
                    )
                ).all()
            )

            typed_groups: dict[tuple[uuid.UUID, uuid.UUID], list[uuid.UUID]] = defaultdict(list)
            team_only_groups: dict[uuid.UUID, list[uuid.UUID]] = defaultdict(list)

            for item in locked_items:
                team_id = team_id_by_agent.get(item.agent_id)
                if team_id is None:
                    continue
                team = teams_by_id.get(team_id)
                if team is None:
                    continue
                if item.team_id is not None and item.team_id != team.id:
                    continue
                if item.work_type_id is not None:
                    continue

                if item.id in scheduled_ids:
                    known_trigger = True
                    target_wt_id = team.seeded_ci_work_type_id
                elif item.trigger_label is not None or item.id in kickoff_ids:
                    known_trigger = True
                    target_wt_id = team.seeded_selected_work_type_id
                else:
                    known_trigger = False
                    target_wt_id = None

                if known_trigger and target_wt_id is not None:
                    typed_groups[(team.id, target_wt_id)].append(item.id)
                    work_items_updated += 1
                elif known_trigger:
                    if item.team_id is None:
                        team_only_groups[team.id].append(item.id)
                elif item.team_id is None:
                    team_only_groups[team.id].append(item.id)
                    work_items_untyped += 1

            for (group_team_id, group_wt_id), item_ids in typed_groups.items():
                await session.execute(
                    update(WorkItem)
                    .where(WorkItem.id.in_(item_ids))
                    .values(
                        team_id=group_team_id,
                        work_type_id=group_wt_id,
                        work_type_source=_DERIVED_BACKFILL_SOURCE,
                    )
                )
            for group_team_id, item_ids in team_only_groups.items():
                await session.execute(
                    update(WorkItem)
                    .where(WorkItem.id.in_(item_ids))
                    .values(team_id=group_team_id)
                )

            await session.flush()

        remaining_stmt = (
            select(func.count(WorkItem.id))
            .join(Agent, Agent.id == WorkItem.agent_id)
            .join(CoworkerTeamMember, CoworkerTeamMember.agent_id == WorkItem.agent_id)
            .join(CoworkerTeam, CoworkerTeam.id == CoworkerTeamMember.team_id)
            .where(eligible_predicate)
        )
        skipped_no_team_stmt = (
            select(func.count(WorkItem.id))
            .join(Agent, Agent.id == WorkItem.agent_id)
            .where(
                WorkItem.team_id.is_(None),
                ~exists(select(1).where(CoworkerTeamMember.agent_id == WorkItem.agent_id)),
            )
        )
        skipped_deleted_stmt = (
            select(func.count(WorkItem.id))
            .join(Agent, Agent.id == WorkItem.agent_id)
            .join(CoworkerTeamMember, CoworkerTeamMember.agent_id == WorkItem.agent_id)
            .join(CoworkerTeam, CoworkerTeam.id == CoworkerTeamMember.team_id)
            .where(_deleted_work_type_predicate())
        )
        if tenant_id is not None:
            remaining_stmt = remaining_stmt.where(Agent.tenant_id == tenant_id)
            skipped_no_team_stmt = skipped_no_team_stmt.where(Agent.tenant_id == tenant_id)
            skipped_deleted_stmt = skipped_deleted_stmt.where(Agent.tenant_id == tenant_id)

        remaining = int((await session.scalar(remaining_stmt)) or 0)
        skipped_no_team = int((await session.scalar(skipped_no_team_stmt)) or 0)
        skipped_deleted_work_type = int((await session.scalar(skipped_deleted_stmt)) or 0)

    return BackfillBatch(
        teams_created=phase1.teams_created,
        work_types_created=phase1.work_types_created,
        legacy_policies_reconciled=legacy_policies_reconciled,
        work_items_updated=work_items_updated,
        work_items_untyped=work_items_untyped,
        skipped_no_team=skipped_no_team,
        skipped_deleted_work_type=skipped_deleted_work_type,
        remaining=remaining,
    )
