"""Co-worker team admission and policy resolution (ADR 0307)."""

from __future__ import annotations

import uuid
from dataclasses import dataclass
from typing import Literal

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from . import coworker_team_store
from .coworker_team_store import TriggerKind
from .factory_autonomy import AutonomyLevel, BoundWorkflow, EffectivePolicy, PolicySource
from .forges.types import RepositoryRef
from .models import (
    Agent,
    AgentChannel,
    CoworkerTeam,
    CoworkerTeamMember,
    CoworkerTeamScope,
    CoworkerWorkType,
    CoworkerWorkTypeTrigger,
)

_NON_CI_TRIGGER_KINDS = ("label", "slack_kickoff", "manual_api")


@dataclass(frozen=True)
class AdmissionSignal:
    kind: TriggerKind
    workflow: BoundWorkflow | None = None

    def __post_init__(self) -> None:
        if self.kind == "ci_workflow" and self.workflow is None:
            raise ValueError("AdmissionSignal: ci_workflow requires a workflow")
        if self.kind != "ci_workflow" and self.workflow is not None:
            raise ValueError("AdmissionSignal: only ci_workflow carries a workflow")


type AdmissionRefusalReason = Literal[
    "policy_off", "admission_denied", "trigger_unmatched", "no_team"
]


@dataclass(frozen=True)
class AdmissionGranted:
    team_id: uuid.UUID
    work_type_id: uuid.UUID
    work_type_slug: str
    level: AutonomyLevel
    source: PolicySource
    policy_version: int


@dataclass(frozen=True)
class AdmissionRefused:
    reason: AdmissionRefusalReason
    team_id: uuid.UUID | None = None
    work_type_id: uuid.UUID | None = None


@dataclass(frozen=True)
class WorkTypePolicy:
    team_id: uuid.UUID
    work_type_id: uuid.UUID
    effective: EffectivePolicy
    has_other_enabled_trigger: bool


def _effective_policy(
    default_level: int, override_level: int | None, policy_version: int
) -> EffectivePolicy:
    source: PolicySource = "default" if override_level is None else "override"
    level = default_level if override_level is None else override_level
    return EffectivePolicy(level=AutonomyLevel(level), version=policy_version, source=source)


async def resolve_admission_in(
    session: AsyncSession, agent_id: uuid.UUID, signal: AdmissionSignal
) -> AdmissionGranted | AdmissionRefused:
    team_id = await coworker_team_store.lock_team_for_agent_in(session, agent_id, share=True)
    if team_id is None:
        return AdmissionRefused(reason="no_team")

    team_row = (
        await session.execute(
            select(CoworkerTeam.default_autonomy_level, CoworkerTeam.policy_version).where(
                CoworkerTeam.id == team_id
            )
        )
    ).one_or_none()
    if team_row is None:
        return AdmissionRefused(reason="no_team")

    stmt = (
        select(
            CoworkerWorkType.id,
            CoworkerWorkType.slug,
            CoworkerWorkType.admission_mode,
            CoworkerWorkType.autonomy_override,
        )
        .join(
            CoworkerWorkTypeTrigger,
            CoworkerWorkTypeTrigger.work_type_id == CoworkerWorkType.id,
        )
        .where(
            CoworkerWorkTypeTrigger.team_id == team_id,
            CoworkerWorkTypeTrigger.trigger_kind == signal.kind,
            CoworkerWorkTypeTrigger.enabled.is_(True),
        )
    )
    if signal.kind == "ci_workflow":
        assert signal.workflow is not None
        repo = signal.workflow.repository
        stmt = stmt.where(
            CoworkerWorkTypeTrigger.repo_kind == repo.kind,
            CoworkerWorkTypeTrigger.repo_host == repo.host,
            CoworkerWorkTypeTrigger.repo_project_id == repo.project_id,
            CoworkerWorkTypeTrigger.workflow_id == signal.workflow.workflow_id,
        )
    wt_row = (await session.execute(stmt)).one_or_none()
    if wt_row is None:
        return AdmissionRefused(reason="trigger_unmatched", team_id=team_id)

    if wt_row.admission_mode == "deny":
        return AdmissionRefused(
            reason="admission_denied", team_id=team_id, work_type_id=wt_row.id
        )

    effective = _effective_policy(
        team_row.default_autonomy_level, wt_row.autonomy_override, team_row.policy_version
    )
    if effective.level == AutonomyLevel.OFF:
        return AdmissionRefused(reason="policy_off", team_id=team_id, work_type_id=wt_row.id)

    return AdmissionGranted(
        team_id=team_id,
        work_type_id=wt_row.id,
        work_type_slug=wt_row.slug,
        level=effective.level,
        source=effective.source,
        policy_version=effective.version,
    )


async def resolve_admission(
    sessions: async_sessionmaker[AsyncSession], agent_id: uuid.UUID, signal: AdmissionSignal
) -> AdmissionGranted | AdmissionRefused:
    async with sessions.begin() as session:
        agent_found = await session.scalar(
            select(Agent.id).where(Agent.id == agent_id).with_for_update(read=True, key_share=True)
        )
        if agent_found is None:
            return AdmissionRefused(reason="no_team")
        return await resolve_admission_in(session, agent_id, signal)


async def resolve_work_type_policy_in(
    session: AsyncSession,
    *,
    agent_id: uuid.UUID,
    work_type_id: uuid.UUID | None,
    workflow: BoundWorkflow | None,
    lock: Literal["none", "share", "update"],
) -> WorkTypePolicy | None:
    if lock not in ("none", "share", "update"):
        raise ValueError(f"unsupported lock mode {lock!r}")

    resolved_team_id: uuid.UUID
    resolved_wt_id: uuid.UUID
    default_level: int
    policy_version: int
    autonomy_override: int | None

    if work_type_id is not None:
        agent_tenant_id = await session.scalar(
            select(Agent.tenant_id).where(Agent.id == agent_id)
        )
        if agent_tenant_id is None:
            return None
        wt_team_id = await session.scalar(
            select(CoworkerWorkType.team_id).where(
                CoworkerWorkType.id == work_type_id,
                CoworkerWorkType.tenant_id == agent_tenant_id,
            )
        )
        if wt_team_id is None:
            return None
        if lock == "share":
            if not await coworker_team_store.lock_team_in(session, wt_team_id, share=True):
                return None
        elif lock == "update":
            if not await coworker_team_store.lock_team_in(session, wt_team_id, share=False):
                return None
        row = (
            await session.execute(
                select(
                    CoworkerTeam.id,
                    CoworkerTeam.default_autonomy_level,
                    CoworkerTeam.policy_version,
                    CoworkerWorkType.id,
                    CoworkerWorkType.autonomy_override,
                )
                .join(CoworkerWorkType, CoworkerWorkType.team_id == CoworkerTeam.id)
                .where(
                    CoworkerTeam.id == wt_team_id,
                    CoworkerTeam.tenant_id == agent_tenant_id,
                    CoworkerWorkType.id == work_type_id,
                )
            )
        ).one_or_none()
        if row is None:
            return None
        resolved_team_id, default_level, policy_version, resolved_wt_id, autonomy_override = row
    else:
        if workflow is None:
            return None
        if lock == "none":
            team_id = await coworker_team_store.team_id_for_agent_in(session, agent_id)
        elif lock == "share":
            team_id = await coworker_team_store.lock_team_for_agent_in(
                session, agent_id, share=True
            )
        else:
            team_id = await coworker_team_store.lock_team_for_agent_in(
                session, agent_id, share=False
            )
        if team_id is None:
            return None
        repo = workflow.repository
        row = (
            await session.execute(
                select(
                    CoworkerTeam.id,
                    CoworkerTeam.default_autonomy_level,
                    CoworkerTeam.policy_version,
                    CoworkerWorkType.id,
                    CoworkerWorkType.autonomy_override,
                )
                .join(CoworkerWorkType, CoworkerWorkType.team_id == CoworkerTeam.id)
                .join(
                    CoworkerWorkTypeTrigger,
                    CoworkerWorkTypeTrigger.work_type_id == CoworkerWorkType.id,
                )
                .where(
                    CoworkerTeam.id == team_id,
                    CoworkerWorkTypeTrigger.team_id == team_id,
                    CoworkerWorkTypeTrigger.trigger_kind == "ci_workflow",
                    CoworkerWorkTypeTrigger.enabled.is_(True),
                    CoworkerWorkTypeTrigger.repo_kind == repo.kind,
                    CoworkerWorkTypeTrigger.repo_host == repo.host,
                    CoworkerWorkTypeTrigger.repo_project_id == repo.project_id,
                    CoworkerWorkTypeTrigger.workflow_id == workflow.workflow_id,
                )
            )
        ).one_or_none()
        if row is None:
            return None
        resolved_team_id, default_level, policy_version, resolved_wt_id, autonomy_override = row

    other_trigger = await session.scalar(
        select(CoworkerWorkTypeTrigger.id)
        .where(
            CoworkerWorkTypeTrigger.work_type_id == resolved_wt_id,
            CoworkerWorkTypeTrigger.enabled.is_(True),
            CoworkerWorkTypeTrigger.trigger_kind.in_(_NON_CI_TRIGGER_KINDS),
        )
        .limit(1)
    )
    return WorkTypePolicy(
        team_id=resolved_team_id,
        work_type_id=resolved_wt_id,
        effective=_effective_policy(default_level, autonomy_override, policy_version),
        has_other_enabled_trigger=other_trigger is not None,
    )


async def spans_other_repositories_in(
    session: AsyncSession, team_id: uuid.UUID, repository: RepositoryRef
) -> bool:
    target_path = repository.path.strip().lower()
    target_kind = repository.kind.strip().lower()
    target_host = repository.host.strip().lower()

    scope_rows = (
        await session.execute(
            select(
                CoworkerTeamScope.provider_kind,
                CoworkerTeamScope.host,
                CoworkerTeamScope.external_id,
            ).where(
                CoworkerTeamScope.team_id == team_id,
                CoworkerTeamScope.resource_kind == "repository",
            )
        )
    ).all()
    for provider_kind, host, external_id in scope_rows:
        if provider_kind.strip().lower() != target_kind:
            return True
        if host.strip() and host.strip().lower() != target_host:
            return True
        if external_id.strip().lower() != target_path:
            return True

    channel_rows = (
        await session.execute(
            select(AgentChannel.kind, AgentChannel.address)
            .join(CoworkerTeamMember, CoworkerTeamMember.agent_id == AgentChannel.agent_id)
            .where(
                CoworkerTeamMember.team_id == team_id,
                AgentChannel.kind.in_(("github", "gitlab")),
            )
        )
    ).all()
    for kind, address in channel_rows:
        if kind.strip().lower() != target_kind:
            return True
        if address.strip().lower() != target_path:
            return True

    return False
