"""The factory autonomy settings projection over co-worker teams (ADR 0307).

``compare_and_set_in`` is the settings change itself and runs inside the
caller's transaction, as do ``enroll_workflow_in`` and the readback
``read_policy_in``. ``readback_at_in`` reads, in the change's own
transaction and under the lock it holds, the version that change answered,
so a response never reports a later write. ``PostgresPolicySettings``
implements the frozen ``PolicySettings`` protocol on top of them, plus
enrollment and the readback, each in a transaction of its own.

Every co-worker team carries a single ``policy_version``. A change to the
default autonomy level, to a work type's override, or to an enrolled CI
workflow trigger bumps it by one. A factory agent with no team reads the
initial default at version 0, and its first write creates its default team
via ``ensure_default_team_in``; a concurrent first writer that loses the
membership race reads the winner's team under ``FOR UPDATE`` and answers
``PolicyConflict``. A write equal to the stored value at the expected
version changes nothing and keeps the version.

Enrollment through this legacy surface enforces the single-pilot rule: an
agent's team may enroll at most one enabled CI workflow here (raising
``PilotWorkflowAlreadyEnrolled`` if a different CI workflow trigger is
already enabled), and its repository must be listed by a binding of the
deployment's forges config. ``resolve`` and a workflow change on a workflow
that is not enrolled raise ``WorkflowNotEnrolled``.
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass
from datetime import datetime
from typing import Final, Literal

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from . import coworker_policy, coworker_team_store
from .factory_autonomy import (
    INITIAL_FACTORY_LEVEL,
    PILOT_CI_OVERRIDE,
    AutonomyLevel,
    BoundWorkflow,
    EffectivePolicy,
    FactoryDefault,
    PolicyConflict,
    PolicyUpdated,
    WorkflowOverride,
    WorkflowSetting,
)
from .factory_autonomy_levels import MAX_WORKFLOW_ID
from .forges.config import ForgesConfig
from .forges.types import Actor
from .models import Agent

INHERIT: Final[Literal["inherit"]] = "inherit"


class FactoryNotFound(LookupError):
    """The factory names no agent."""


class WorkflowNotEnrolled(LookupError):
    """The workflow was never enrolled in this factory's policy."""


class PilotWorkflowAlreadyEnrolled(ValueError):
    """The factory already has its one pilot workflow, and this is another."""


@dataclass(frozen=True)
class DefaultReadback:
    level: AutonomyLevel
    # Null until a person sets the default itself.
    updated_by: Actor | None
    updated_at: datetime | None


@dataclass(frozen=True)
class WorkflowReadback:
    workflow: BoundWorkflow
    override: WorkflowOverride
    effective: EffectivePolicy
    enrolled_at: datetime
    updated_by: Actor
    updated_at: datetime


@dataclass(frozen=True)
class PolicyReadback:
    factory: uuid.UUID
    version: int
    default: DefaultReadback
    workflows: tuple[WorkflowReadback, ...]


@dataclass(frozen=True)
class Enrollment:
    """``enrolled`` is true only when this call added the workflow."""

    enrolled: bool
    version: int


def _level(value: object) -> AutonomyLevel:
    """An explicit level, refusing anything outside 0..4 and refusing inherit."""

    if isinstance(value, bool) or not isinstance(value, int):
        raise ValueError(f"an autonomy level is an integer 0..4, not {value!r}")
    return AutonomyLevel(value)


def _override_level(override: object) -> AutonomyLevel | None:
    return None if override == INHERIT else _level(override)


def _require_identity(workflow: BoundWorkflow) -> None:
    repository = workflow.repository
    for name, value in (
        ("kind", repository.kind),
        ("host", repository.host),
        ("project_id", repository.project_id),
    ):
        if not value.strip():
            raise ValueError(f"repository {name} must not be blank")
    workflow_id = workflow.workflow_id
    if isinstance(workflow_id, bool) or not 1 <= workflow_id <= MAX_WORKFLOW_ID:
        raise ValueError(f"workflow_id must be an integer from 1 to {MAX_WORKFLOW_ID}")


def _same_workflow(left: BoundWorkflow, right: BoundWorkflow) -> bool:
    return (
        left.repository.kind,
        left.repository.host,
        left.repository.project_id,
        left.workflow_id,
    ) == (
        right.repository.kind,
        right.repository.host,
        right.repository.project_id,
        right.workflow_id,
    )


def _enabled_ci_triggers(
    team: coworker_team_store.TeamReadback,
) -> list[
    tuple[
        coworker_team_store.WorkTypeReadback,
        coworker_team_store.TriggerReadback,
        BoundWorkflow,
    ]
]:
    entries: list[
        tuple[
            coworker_team_store.WorkTypeReadback,
            coworker_team_store.TriggerReadback,
            BoundWorkflow,
        ]
    ] = []
    for work_type in team.work_types:
        for trigger in work_type.triggers:
            workflow = trigger.workflow
            if trigger.trigger_kind == "ci_workflow" and trigger.enabled and workflow is not None:
                entries.append((work_type, trigger, workflow))
    entries.sort(
        key=lambda item: (
            item[2].repository.kind,
            item[2].repository.host,
            item[2].repository.project_id,
            item[2].workflow_id,
        )
    )
    return entries


def _matching_ci_work_type(
    team: coworker_team_store.TeamReadback, workflow: BoundWorkflow
) -> coworker_team_store.WorkTypeReadback | None:
    for work_type, _trigger, stored in _enabled_ci_triggers(team):
        if _same_workflow(stored, workflow):
            return work_type
    return None


def _workflow_actor(
    work_type: coworker_team_store.WorkTypeReadback,
    team: coworker_team_store.TeamReadback,
) -> Actor:
    actor = work_type.updated_by or team.updated_by
    if actor is not None:
        return actor
    return Actor(id="system", login="system")


def _project_team(factory: uuid.UUID, team: coworker_team_store.TeamReadback) -> PolicyReadback:
    return PolicyReadback(
        factory=factory,
        version=team.policy_version,
        default=DefaultReadback(
            level=team.default_autonomy_level,
            updated_by=team.updated_by,
            updated_at=team.updated_at,
        ),
        workflows=tuple(
            WorkflowReadback(
                workflow=workflow,
                override=(
                    INHERIT
                    if work_type.autonomy_override is None
                    else work_type.autonomy_override
                ),
                effective=work_type.effective,
                enrolled_at=trigger.created_at,
                updated_by=_workflow_actor(work_type, team),
                updated_at=work_type.updated_at or team.updated_at or trigger.created_at,
            )
            for work_type, trigger, workflow in _enabled_ci_triggers(team)
        ),
    )


async def _lock_factory(session: AsyncSession, factory: uuid.UUID) -> None:
    found = await session.scalar(
        select(Agent.id).where(Agent.id == factory).with_for_update(read=True, key_share=True)
    )
    if found is None:
        raise FactoryNotFound(str(factory))


async def compare_and_set_in(
    session: AsyncSession,
    factory: uuid.UUID,
    change: FactoryDefault | WorkflowSetting,
    expected_version: int,
    actor: Actor,
) -> PolicyUpdated | PolicyConflict:
    """The one settings change, inside the caller's open transaction.

    It never commits or rolls back: the caller's transaction decides, so a
    decision surface can commit a policy change together with its own record.
    The team row stays locked until then. A conflict or an unchanged value
    writes nothing.

    Replaying a change that already committed, with the version it was sent
    with, answers ``PolicyConflict``, since that change bumped the version. A
    caller that must tell a replay from a real conflict commits the change in
    the same transaction as its own idempotency record and checks that first.
    """

    if isinstance(change, FactoryDefault):
        level = _level(change.level)
        return await _set_default(session, factory, level, expected_version, actor)
    if isinstance(change, WorkflowSetting):
        _require_identity(change.workflow)
        override = _override_level(change.override)
        return await _set_override(
            session, factory, change.workflow, override, expected_version, actor
        )
    raise TypeError(f"unknown policy change {change!r}")


async def _set_default(
    session: AsyncSession,
    factory: uuid.UUID,
    level: AutonomyLevel,
    expected_version: int,
    actor: Actor,
) -> PolicyUpdated | PolicyConflict:
    await _lock_factory(session, factory)
    team_id = await coworker_team_store.lock_team_for_agent_in(session, factory, share=False)
    if team_id is None:
        if expected_version != 0:
            return PolicyConflict(current_version=0)
        if level == INITIAL_FACTORY_LEVEL:
            return PolicyUpdated(version=0)
        ensured = await coworker_team_store.ensure_default_team_in(
            session,
            factory,
            coworker_team_store.DefaultTeamSeed(default_level=level, actor=actor),
        )
        if ensured.created:
            return PolicyUpdated(version=1)
        await coworker_team_store.lock_team_in(session, ensured.team_id, share=False)
        winner = await coworker_team_store.read_team_in(session, ensured.team_id)
        return PolicyConflict(current_version=winner.policy_version)
    return await coworker_team_store.set_default_autonomy_in(
        session, team_id, level, expected_version, actor
    )


async def _set_override(
    session: AsyncSession,
    factory: uuid.UUID,
    workflow: BoundWorkflow,
    override: AutonomyLevel | None,
    expected_version: int,
    actor: Actor,
) -> PolicyUpdated | PolicyConflict:
    await _lock_factory(session, factory)
    team_id = await coworker_team_store.lock_team_for_agent_in(session, factory, share=False)
    if team_id is None:
        raise WorkflowNotEnrolled(f"{workflow!r} is not enrolled in factory {factory}")
    team = await coworker_team_store.read_team_in(session, team_id)
    work_type = _matching_ci_work_type(team, workflow)
    if work_type is None:
        raise WorkflowNotEnrolled(f"{workflow!r} is not enrolled in factory {factory}")
    return await coworker_team_store.set_work_type_autonomy_in(
        session, team_id, work_type.id, override, expected_version, actor
    )


class PostgresPolicySettings:
    """``PolicySettings`` projected over co-worker teams, plus enrollment and readback."""

    def __init__(self, sessions: async_sessionmaker[AsyncSession]) -> None:
        self._sessions = sessions

    async def resolve_in(
        self, session: AsyncSession, factory: uuid.UUID, workflow: BoundWorkflow
    ) -> EffectivePolicy:
        policy = await coworker_policy.resolve_work_type_policy_in(
            session,
            agent_id=factory,
            work_type_id=None,
            workflow=workflow,
            lock="share",
        )
        if policy is None:
            raise WorkflowNotEnrolled(f"{workflow!r} is not enrolled in factory {factory}")
        return policy.effective

    async def resolve(self, factory: uuid.UUID, workflow: BoundWorkflow) -> EffectivePolicy:
        async with self._sessions() as session:
            policy = await coworker_policy.resolve_work_type_policy_in(
                session,
                agent_id=factory,
                work_type_id=None,
                workflow=workflow,
                lock="none",
            )
        if policy is None:
            raise WorkflowNotEnrolled(f"{workflow!r} is not enrolled in factory {factory}")
        return policy.effective

    async def compare_and_set(
        self,
        factory: uuid.UUID,
        change: FactoryDefault | WorkflowSetting,
        expected_version: int,
        actor: Actor,
    ) -> PolicyUpdated | PolicyConflict:
        """``compare_and_set_in`` in a transaction of its own, committed on return."""

        async with self._sessions.begin() as session:
            return await compare_and_set_in(session, factory, change, expected_version, actor)

    async def enroll_workflow(
        self,
        factory: uuid.UUID,
        workflow: BoundWorkflow,
        actor: Actor,
        forges: ForgesConfig,
    ) -> Enrollment:
        """``enroll_workflow_in`` in a transaction of its own, committed on return."""

        async with self._sessions.begin() as session:
            return await enroll_workflow_in(session, factory, workflow, actor, forges)

    async def read_policy(self, factory: uuid.UUID) -> PolicyReadback:
        """``read_policy_in`` in a transaction of its own."""

        async with self._sessions.begin() as session:
            return await read_policy_in(session, factory)


async def enroll_workflow_in(
    session: AsyncSession,
    factory: uuid.UUID,
    workflow: BoundWorkflow,
    actor: Actor,
    forges: ForgesConfig,
) -> Enrollment:
    """Enroll the factory's one pilot CI workflow at the pilot override, once.

    Runs inside the caller's open transaction and never commits; the team
    row stays locked ``FOR UPDATE`` until the caller's transaction ends.
    Refuses a repository no binding of ``forges`` lists
    (``RepositoryNotBound``) and a second, different workflow while one is
    enrolled (``PilotWorkflowAlreadyEnrolled``); either refusal writes
    nothing. The workflow already enrolled keeps its override and the
    version stays; enrollment never reseeds.
    """

    _require_identity(workflow)
    if not workflow.repository.path.strip():
        raise ValueError("repository path must not be blank")
    if not coworker_team_store.repository_bound(forges, workflow.repository):
        raise coworker_team_store.RepositoryNotBound(repr(workflow.repository))
    await _lock_factory(session, factory)
    team_id = await coworker_team_store.lock_team_for_agent_in(session, factory, share=False)
    if team_id is None:
        ensured = await coworker_team_store.ensure_default_team_in(
            session,
            factory,
            coworker_team_store.DefaultTeamSeed(
                default_level=INITIAL_FACTORY_LEVEL,
                policy_version=1,
                ci_workflow=workflow,
                ci_override=PILOT_CI_OVERRIDE,
                actor=actor,
            ),
        )
        if ensured.created:
            return Enrollment(enrolled=True, version=1)
        team_id = ensured.team_id
        await coworker_team_store.lock_team_in(session, team_id, share=False)
    team = await coworker_team_store.read_team_in(session, team_id)
    enabled = _enabled_ci_triggers(team)
    if any(_same_workflow(stored, workflow) for _wt, _trigger, stored in enabled):
        return Enrollment(enrolled=False, version=team.policy_version)
    if enabled:
        raise PilotWorkflowAlreadyEnrolled(str(factory))
    written = await coworker_team_store.enroll_ci_workflow_in(
        session, team_id, workflow, PILOT_CI_OVERRIDE, actor, forges
    )
    return Enrollment(enrolled=written.changed, version=written.team.policy_version)


def _initial_readback(factory: uuid.UUID) -> PolicyReadback:
    """What a factory with no team reads: the initial default at version 0."""

    return PolicyReadback(
        factory=factory,
        version=0,
        default=DefaultReadback(level=INITIAL_FACTORY_LEVEL, updated_by=None, updated_at=None),
        workflows=(),
    )


async def read_policy_in(session: AsyncSession, factory: uuid.UUID) -> PolicyReadback:
    """The factory's version, default and every enrolled workflow, as one snapshot.

    Runs inside the caller's open transaction. The team row is read ``FOR
    SHARE``, so no write lands between it and its work types; a caller
    that already holds it ``FOR UPDATE`` reads its own uncommitted change.
    """

    try:
        team = await coworker_team_store.read_team_for_agent_in(session, factory)
    except coworker_team_store.AgentNotFound:
        raise FactoryNotFound(str(factory)) from None
    if team is None:
        return _initial_readback(factory)
    return _project_team(factory, team)


async def readback_at_in(session: AsyncSession, factory: uuid.UUID, version: int) -> PolicyReadback:
    """The readback of the version a change in this transaction just answered.

    Call it in the same transaction as ``compare_and_set_in`` or
    ``enroll_workflow_in``, with the version its outcome named (the version
    written, kept, or found current on a conflict), before the transaction
    ends. Every outcome at version 1 or later holds the policy row ``FOR
    UPDATE``, so no other write can land between the change and this read,
    and the readback is exactly that version. Version 0 means the change found
    no policy row and wrote none, so the readback is the initial default
    whatever a concurrent first write has done since.
    """

    if version == 0:
        return _initial_readback(factory)
    policy = await read_policy_in(session, factory)
    if policy.version != version:
        raise RuntimeError(
            f"factory {factory} read version {policy.version} under the lock "
            f"its change took at version {version}"
        )
    return policy
