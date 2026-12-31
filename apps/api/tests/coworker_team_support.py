"""Direct ORM seeding for co-worker team tests (ADR 0307).

Inserts rows directly, with no store call, so every package can seed before
the team store exists. Each helper commits its own transaction.
"""

from __future__ import annotations

import re
import uuid
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

from curie_api.coworker_team_store import (
    SCHEDULED_CI_REPAIR_SLUG,
    SELECTED_ISSUE_SLUG,
    ScopeSpec,
    TeamReadback,
    TriggerSpec,
    scope_for_binding,
)
from curie_api.factory_autonomy import AutonomyLevel, BoundWorkflow
from curie_api.models import (
    DEFAULT_TENANT_ID,
    Agent,
    AgentChannel,
    CoworkerTeam,
    CoworkerTeamMember,
    CoworkerTeamScope,
    CoworkerWorkType,
    CoworkerWorkTypeTrigger,
    Principal,
)
from sqlalchemy import select, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker


@dataclass(frozen=True)
class SeededTeam:
    id: uuid.UUID
    tenant_id: uuid.UUID
    selected_work_type_id: uuid.UUID | None
    ci_work_type_id: uuid.UUID | None


async def seed_agent(
    sessions: async_sessionmaker[AsyncSession],
    *,
    tenant_id: uuid.UUID = DEFAULT_TENANT_ID,
    name: str | None = None,
    channels: Sequence[tuple[str, str]] = (),
) -> uuid.UUID:
    agent_id = uuid.uuid4()
    async with sessions.begin() as session:
        session.add(
            Agent(
                id=agent_id,
                tenant_id=tenant_id,
                name=name or f"agent-{agent_id.hex[:8]}",
            )
        )
        await session.flush()
        for kind, address in channels:
            session.add(
                AgentChannel(
                    agent_id=agent_id,
                    tenant_id=tenant_id,
                    kind=kind,
                    address=address,
                    adapter="default" if kind == "slack" else None,
                )
            )
    return agent_id


async def seed_principal(
    sessions: async_sessionmaker[AsyncSession],
    *,
    tenant_id: uuid.UUID = DEFAULT_TENANT_ID,
) -> uuid.UUID:
    principal_id = uuid.uuid4()
    async with sessions.begin() as session:
        session.add(
            Principal(
                id=principal_id,
                tenant_id=tenant_id,
                idp_issuer="",
                idp_subject=f"seed-{principal_id.hex}",
                type="human",
                status="active",
            )
        )
    return principal_id


async def seed_team(
    sessions: async_sessionmaker[AsyncSession],
    *,
    tenant_id: uuid.UUID = DEFAULT_TENANT_ID,
    agent_ids: Sequence[uuid.UUID] = (),
    slug: str | None = None,
    default_level: int = 2,
    version: int = 1,
    policy_version: int = 1,
) -> SeededTeam:
    team_id = uuid.uuid4()
    team_slug = slug or f"team-{team_id.hex[:8]}"
    async with sessions.begin() as session:
        session.add(
            CoworkerTeam(
                id=team_id,
                tenant_id=tenant_id,
                slug=team_slug,
                name=team_slug,
                description="",
                memory_scope_key=f"team:{team_id}",
                default_autonomy_level=_level(default_level),
                default_question_policy="",
                version=version,
                policy_version=policy_version,
            )
        )
        await session.flush()
        for agent_id in agent_ids:
            session.add(CoworkerTeamMember(team_id=team_id, tenant_id=tenant_id, agent_id=agent_id))
    return SeededTeam(
        id=team_id, tenant_id=tenant_id, selected_work_type_id=None, ci_work_type_id=None
    )


async def seed_work_type(
    sessions: async_sessionmaker[AsyncSession],
    team: SeededTeam,
    *,
    slug: str,
    triggers: Sequence[TriggerSpec] = (),
    autonomy_override: int | None = None,
    admission_mode: str = "allow",
) -> uuid.UUID:
    work_type_id = uuid.uuid4()
    async with sessions.begin() as session:
        session.add(
            CoworkerWorkType(
                id=work_type_id,
                team_id=team.id,
                tenant_id=team.tenant_id,
                slug=slug,
                name=slug,
                objective=f"Objective for {slug}",
                acceptable_result=f"Acceptable result for {slug}",
                admission_mode=admission_mode,
                admission_rule=f"Admission rule for {slug}",
                autonomy_override=(
                    None if autonomy_override is None else _level(autonomy_override)
                ),
                question_policy=None,
            )
        )
        await session.flush()
        for trigger in triggers:
            session.add(_trigger_row(team, work_type_id, trigger))
        if slug == SELECTED_ISSUE_SLUG:
            await session.execute(
                update(CoworkerTeam)
                .where(CoworkerTeam.id == team.id)
                .values(seeded_selected_work_type_id=work_type_id)
            )
        elif slug == SCHEDULED_CI_REPAIR_SLUG:
            await session.execute(
                update(CoworkerTeam)
                .where(CoworkerTeam.id == team.id)
                .values(seeded_ci_work_type_id=work_type_id)
            )
    return work_type_id


async def seed_default_team(
    sessions: async_sessionmaker[AsyncSession],
    agent_id: uuid.UUID,
    *,
    default_level: int = 2,
    ci_workflow: BoundWorkflow | None = None,
    ci_override: int | None = None,
) -> SeededTeam:
    """The rows ``ensure_default_team_in`` would write for this agent."""
    team_id = uuid.uuid4()
    async with sessions.begin() as session:
        agent = await session.get(Agent, agent_id)
        if agent is None:
            raise LookupError(f"no agent {agent_id}")
        tenant_id = agent.tenant_id
        agent_name = agent.name
        session.add(
            CoworkerTeam(
                id=team_id,
                tenant_id=tenant_id,
                slug=_seeded_slug(agent_name, team_id),
                name=agent_name,
                description="",
                memory_scope_key=f"team:{team_id}",
                default_autonomy_level=_level(default_level),
                default_question_policy="",
                version=1,
                policy_version=1,
            )
        )
        await session.flush()
        session.add(CoworkerTeamMember(team_id=team_id, tenant_id=tenant_id, agent_id=agent_id))
        await session.flush()
        seeded = SeededTeam(
            id=team_id, tenant_id=tenant_id, selected_work_type_id=None, ci_work_type_id=None
        )
        selected_id = await _seed_work_type_in(
            session,
            seeded,
            slug=SELECTED_ISSUE_SLUG,
            triggers=(
                TriggerSpec(trigger_kind="label"),
                TriggerSpec(trigger_kind="slack_kickoff"),
                TriggerSpec(trigger_kind="manual_api"),
            ),
        )
        ci_triggers: tuple[TriggerSpec, ...] = ()
        if ci_workflow is not None:
            ci_triggers = (TriggerSpec(trigger_kind="ci_workflow", workflow=ci_workflow),)
        ci_id = await _seed_work_type_in(
            session,
            seeded,
            slug=SCHEDULED_CI_REPAIR_SLUG,
            triggers=ci_triggers,
            autonomy_override=ci_override,
        )
        channel_rows = (
            await session.execute(
                select(AgentChannel.kind, AgentChannel.address).where(
                    AgentChannel.agent_id == agent_id
                )
            )
        ).all()
        for kind, address in channel_rows:
            scope = scope_for_binding(kind, address)
            if scope is not None:
                session.add(_scope_row(tenant_id, team_id, scope))
    return SeededTeam(
        id=team_id,
        tenant_id=tenant_id,
        selected_work_type_id=selected_id,
        ci_work_type_id=ci_id,
    )


def make_team_readback(**overrides: Any) -> TeamReadback:
    """A pure readback for router and unit fakes; no database."""
    team_id = overrides.get("id", uuid.uuid4())
    values: dict[str, Any] = {
        "id": team_id,
        "tenant_id": DEFAULT_TENANT_ID,
        "slug": "team-example",
        "name": "Example team",
        "description": "",
        "owners": (),
        "scopes": (),
        "members": (),
        "memory_scope_key": f"team:{team_id}",
        "default_autonomy_level": AutonomyLevel.GUIDED,
        "default_question_policy": "",
        "work_types": (),
        "intake_rules": (),
        "seeded_selected_work_type_id": None,
        "seeded_ci_work_type_id": None,
        "version": 1,
        "policy_version": 1,
        "created_at": datetime.now(UTC),
        "updated_by": None,
        "updated_at": None,
    }
    values.update(overrides)
    return TeamReadback(**values)


def _level(level: int) -> int:
    return int(AutonomyLevel(level))


def _seeded_slug(agent_name: str, team_id: uuid.UUID) -> str:
    slugified = re.sub(r"[^a-z0-9]+", "-", agent_name.lower()).strip("-")
    slugified = slugified[:48].rstrip("-")
    if slugified:
        return f"{slugified}-{team_id.hex[:8]}"
    return f"team-{team_id.hex[:8]}"


def _trigger_row(
    team: SeededTeam, work_type_id: uuid.UUID, trigger: TriggerSpec
) -> CoworkerWorkTypeTrigger:
    if trigger.trigger_kind == "ci_workflow":
        if trigger.workflow is None:
            raise ValueError("ci_workflow trigger requires a workflow")
        workflow = trigger.workflow
        return CoworkerWorkTypeTrigger(
            id=uuid.uuid4(),
            tenant_id=team.tenant_id,
            team_id=team.id,
            work_type_id=work_type_id,
            trigger_kind=trigger.trigger_kind,
            repo_kind=workflow.repository.kind,
            repo_host=workflow.repository.host,
            repo_project_id=workflow.repository.project_id,
            repo_path=workflow.repository.path,
            workflow_id=workflow.workflow_id,
            enabled=trigger.enabled,
        )
    if trigger.workflow is not None:
        raise ValueError("only ci_workflow triggers carry a workflow")
    return CoworkerWorkTypeTrigger(
        id=uuid.uuid4(),
        tenant_id=team.tenant_id,
        team_id=team.id,
        work_type_id=work_type_id,
        trigger_kind=trigger.trigger_kind,
        enabled=trigger.enabled,
    )


def _scope_row(tenant_id: uuid.UUID, team_id: uuid.UUID, scope: ScopeSpec) -> CoworkerTeamScope:
    return CoworkerTeamScope(
        id=uuid.uuid4(),
        tenant_id=tenant_id,
        team_id=team_id,
        resource_kind=scope.resource_kind,
        provider_kind=scope.provider_kind,
        host=scope.host,
        external_id=scope.external_id,
        display_name=scope.display_name,
    )


async def _seed_work_type_in(
    session: AsyncSession,
    team: SeededTeam,
    *,
    slug: str,
    triggers: Sequence[TriggerSpec] = (),
    autonomy_override: int | None = None,
) -> uuid.UUID:
    work_type_id = uuid.uuid4()
    session.add(
        CoworkerWorkType(
            id=work_type_id,
            team_id=team.id,
            tenant_id=team.tenant_id,
            slug=slug,
            name=slug,
            objective=f"Objective for {slug}",
            acceptable_result=f"Acceptable result for {slug}",
            admission_mode="allow",
            admission_rule=f"Admission rule for {slug}",
            autonomy_override=(None if autonomy_override is None else _level(autonomy_override)),
            question_policy=None,
        )
    )
    await session.flush()
    for trigger in triggers:
        session.add(_trigger_row(team, work_type_id, trigger))
    await session.flush()
    if slug == SELECTED_ISSUE_SLUG:
        await session.execute(
            update(CoworkerTeam)
            .where(CoworkerTeam.id == team.id)
            .values(seeded_selected_work_type_id=work_type_id)
        )
    elif slug == SCHEDULED_CI_REPAIR_SLUG:
        await session.execute(
            update(CoworkerTeam)
            .where(CoworkerTeam.id == team.id)
            .values(seeded_ci_work_type_id=work_type_id)
        )
    return work_type_id
