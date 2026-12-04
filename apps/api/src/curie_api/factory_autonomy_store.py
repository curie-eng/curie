"""The one factory autonomy settings operation, on Postgres (ADR 0299).

``compare_and_set_in`` is the settings change itself and runs inside the
caller's transaction, as do ``enroll_workflow_in`` and the readback
``read_policy_in``. ``readback_at_in`` reads, in the change's own
transaction and under the lock it holds, the version that change answered,
so a response never reports a later write. ``PostgresPolicySettings``
implements the frozen ``PolicySettings`` protocol on top of them, plus
enrollment and the readback, each in a transaction of its own.
The settings routes call these, and so will the decision surfaces that write
"always allow", committing the change with their own decision record.

Every factory has one policy version. A change to the default, to a workflow
override, or an enrollment bumps it by one. A factory with no row reads the
initial default at version 0, and its first write inserts the row.

Every write holds the agent row ``FOR KEY SHARE`` (the order agent deletion
takes), then the policy row ``FOR UPDATE``, checks the expected version,
writes and bumps, all in one transaction. When there is no row yet, the first
writer inserts it with ``INSERT ... ON CONFLICT DO NOTHING``; a writer that
loses that insert waits for the winner, then reads it ``FOR UPDATE`` and sees
the bumped version. Two writers holding the same version therefore produce
exactly one change; the other gets ``PolicyConflict`` with nothing written.
A write equal to the stored value at the expected version changes nothing and
keeps the version.

Replaying a change that already committed, with the version it was sent with,
answers ``PolicyConflict``: the change itself bumped the version. A caller
that needs replay safety commits the change in the same transaction as its
own idempotency record and checks that record first.

Enrollment is the only way a workflow enters the policy, and only an explicit
administrative call makes it: a factory has at most one enrolled CI workflow
(the pilot), and its repository must be listed by a binding of the
deployment's forges config. Bindings do not name the agent that serves them,
so only the deployment binding is checked. ``resolve`` and a workflow change
on a workflow that was never enrolled raise ``WorkflowNotEnrolled``, so work
admitted any other way never consults this policy.
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Final, Literal

from sqlalchemy import Row, func, select, update
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from .factory_autonomy import (
    INITIAL_FACTORY_LEVEL,
    PILOT_CI_OVERRIDE,
    AutonomyLevel,
    BoundWorkflow,
    EffectivePolicy,
    FactoryDefault,
    PolicyConflict,
    PolicySource,
    PolicyUpdated,
    WorkflowOverride,
    WorkflowSetting,
)
from .factory_autonomy_levels import MAX_WORKFLOW_ID
from .forges.config import ForgesConfig
from .forges.types import Actor, RepositoryRef
from .models import Agent, FactoryAutonomyPolicy, FactoryAutonomyWorkflow

INHERIT: Final[Literal["inherit"]] = "inherit"


class FactoryNotFound(LookupError):
    """The factory names no agent."""


class WorkflowNotEnrolled(LookupError):
    """The workflow was never enrolled in this factory's policy."""


class RepositoryNotBound(ValueError):
    """No binding of this deployment's forges config lists the repository."""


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


def _workflow_key(factory: uuid.UUID, workflow: BoundWorkflow) -> tuple[Any, ...]:
    repository = workflow.repository
    return (
        FactoryAutonomyWorkflow.agent_id == factory,
        FactoryAutonomyWorkflow.repo_kind == repository.kind,
        FactoryAutonomyWorkflow.repo_host == repository.host,
        FactoryAutonomyWorkflow.repo_project_id == repository.project_id,
        FactoryAutonomyWorkflow.workflow_id == workflow.workflow_id,
    )


def _same_workflow(row: FactoryAutonomyWorkflow, workflow: BoundWorkflow) -> bool:
    repository = workflow.repository
    return (row.repo_kind, row.repo_host, row.repo_project_id, row.workflow_id) == (
        repository.kind,
        repository.host,
        repository.project_id,
        workflow.workflow_id,
    )


def _effective(default_level: int, override_level: int | None, version: int) -> EffectivePolicy:
    source: PolicySource = "default" if override_level is None else "override"
    level = default_level if override_level is None else override_level
    return EffectivePolicy(level=AutonomyLevel(level), version=version, source=source)


async def _lock_factory(session: AsyncSession, factory: uuid.UUID) -> None:
    found = await session.scalar(
        select(Agent.id).where(Agent.id == factory).with_for_update(read=True, key_share=True)
    )
    if found is None:
        raise FactoryNotFound(str(factory))


async def _policy_for_update(
    session: AsyncSession, factory: uuid.UUID
) -> Row[tuple[int, int]] | None:
    result = await session.execute(
        select(FactoryAutonomyPolicy.version, FactoryAutonomyPolicy.default_level)
        .where(FactoryAutonomyPolicy.agent_id == factory)
        .with_for_update()
    )
    return result.one_or_none()


async def _insert_policy(
    session: AsyncSession,
    factory: uuid.UUID,
    default_level: AutonomyLevel,
    actor: Actor | None,
) -> bool:
    """Insert the factory's first policy row at version 1; False when one exists."""

    values: dict[str, Any] = {
        "agent_id": factory,
        "default_level": int(default_level),
        "version": 1,
    }
    if actor is not None:
        values |= {
            "updated_by_id": actor.id,
            "updated_by_login": actor.login,
            "updated_at": func.now(),
        }
    inserted = await session.scalar(
        insert(FactoryAutonomyPolicy)
        .values(**values)
        .on_conflict_do_nothing(index_elements=[FactoryAutonomyPolicy.agent_id])
        .returning(FactoryAutonomyPolicy.version)
    )
    return inserted is not None


async def _bump(session: AsyncSession, factory: uuid.UUID, **values: Any) -> int:
    version = await session.scalar(
        update(FactoryAutonomyPolicy)
        .where(FactoryAutonomyPolicy.agent_id == factory)
        .values(version=FactoryAutonomyPolicy.version + 1, **values)
        .returning(FactoryAutonomyPolicy.version)
    )
    assert version is not None  # the caller holds the row FOR UPDATE
    return int(version)


def repository_bound(forges: ForgesConfig, repository: RepositoryRef) -> bool:
    """Whether a binding of this deployment's forges config lists ``repository``.

    Matched by immutable identity only: the code host's kind and host, and the
    project id. The path never decides.
    """

    for binding in forges.bindings:
        for repo in binding.repos:
            host = forges.code_host(repo.code_host)
            if (host.kind, host.host, repo.project_id) == (
                repository.kind,
                repository.host,
                repository.project_id,
            ):
                return True
    return False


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
    The policy row stays locked until then. A conflict or an unchanged value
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
    policy = await _policy_for_update(session, factory)
    current_version = 0 if policy is None else policy.version
    if current_version != expected_version:
        return PolicyConflict(current_version=current_version)
    current_level = INITIAL_FACTORY_LEVEL if policy is None else policy.default_level
    if current_level == level:
        return PolicyUpdated(version=current_version)
    if policy is None:
        if await _insert_policy(session, factory, level, actor):
            return PolicyUpdated(version=1)
        # Another first write committed after our read, so ours is stale.
        raced = await _policy_for_update(session, factory)
        assert raced is not None
        return PolicyConflict(current_version=raced.version)
    version = await _bump(
        session,
        factory,
        default_level=int(level),
        updated_by_id=actor.id,
        updated_by_login=actor.login,
        updated_at=func.now(),
    )
    return PolicyUpdated(version=version)


async def _set_override(
    session: AsyncSession,
    factory: uuid.UUID,
    workflow: BoundWorkflow,
    override: AutonomyLevel | None,
    expected_version: int,
    actor: Actor,
) -> PolicyUpdated | PolicyConflict:
    await _lock_factory(session, factory)
    policy = await _policy_for_update(session, factory)
    stored = (
        None
        if policy is None
        else (
            await session.execute(
                select(FactoryAutonomyWorkflow.override_level).where(
                    *_workflow_key(factory, workflow)
                )
            )
        ).one_or_none()
    )
    if policy is None or stored is None:
        raise WorkflowNotEnrolled(f"{workflow!r} is not enrolled in factory {factory}")
    if policy.version != expected_version:
        return PolicyConflict(current_version=policy.version)
    if stored.override_level == override:
        return PolicyUpdated(version=policy.version)
    await session.execute(
        update(FactoryAutonomyWorkflow)
        .where(*_workflow_key(factory, workflow))
        .values(
            override_level=None if override is None else int(override),
            updated_by_id=actor.id,
            updated_by_login=actor.login,
            updated_at=func.now(),
        )
    )
    return PolicyUpdated(version=await _bump(session, factory))


class PostgresPolicySettings:
    """``PolicySettings`` on the two policy tables, plus enrollment and readback."""

    def __init__(self, sessions: async_sessionmaker[AsyncSession]) -> None:
        self._sessions = sessions

    async def resolve_in(
        self, session: AsyncSession, factory: uuid.UUID, workflow: BoundWorkflow
    ) -> EffectivePolicy:
        readback = await read_policy_in(session, factory)
        for entry in readback.workflows:
            stored, requested = entry.workflow, workflow
            if (
                stored.workflow_id == requested.workflow_id
                and stored.repository.kind == requested.repository.kind
                and stored.repository.host == requested.repository.host
                and stored.repository.project_id == requested.repository.project_id
            ):
                return entry.effective
        raise WorkflowNotEnrolled(f"{workflow!r} is not enrolled in factory {factory}")

    async def resolve(self, factory: uuid.UUID, workflow: BoundWorkflow) -> EffectivePolicy:
        async with self._sessions() as session:
            row = (
                await session.execute(
                    select(
                        FactoryAutonomyPolicy.default_level,
                        FactoryAutonomyPolicy.version,
                        FactoryAutonomyWorkflow.override_level,
                    )
                    .join(
                        FactoryAutonomyWorkflow,
                        FactoryAutonomyWorkflow.agent_id == FactoryAutonomyPolicy.agent_id,
                    )
                    .where(*_workflow_key(factory, workflow))
                )
            ).one_or_none()
        if row is None:
            raise WorkflowNotEnrolled(f"{workflow!r} is not enrolled in factory {factory}")
        default_level, version, override_level = row
        return _effective(default_level, override_level, version)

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

    Runs inside the caller's open transaction and never commits; the policy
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
    if not repository_bound(forges, workflow.repository):
        raise RepositoryNotBound(repr(workflow.repository))
    await _lock_factory(session, factory)
    policy = await _policy_for_update(session, factory)
    created_policy = policy is None and await _insert_policy(
        session, factory, INITIAL_FACTORY_LEVEL, None
    )
    if created_policy:
        version = 1
    else:
        # Either it existed, or a concurrent first write committed it.
        policy = policy or await _policy_for_update(session, factory)
        assert policy is not None
        version = policy.version
    enrolled = (
        (
            await session.execute(
                select(FactoryAutonomyWorkflow).where(FactoryAutonomyWorkflow.agent_id == factory)
            )
        )
        .scalars()
        .all()
    )
    if any(_same_workflow(row, workflow) for row in enrolled):
        return Enrollment(enrolled=False, version=version)
    if enrolled:
        raise PilotWorkflowAlreadyEnrolled(str(factory))
    repository = workflow.repository
    await session.execute(
        insert(FactoryAutonomyWorkflow).values(
            agent_id=factory,
            repo_kind=repository.kind,
            repo_host=repository.host,
            repo_project_id=repository.project_id,
            repo_path=repository.path,
            workflow_id=workflow.workflow_id,
            override_level=int(PILOT_CI_OVERRIDE),
            updated_by_id=actor.id,
            updated_by_login=actor.login,
        )
    )
    if not created_policy:
        version = await _bump(session, factory)
    return Enrollment(enrolled=True, version=version)


def _initial_readback(factory: uuid.UUID) -> PolicyReadback:
    """What a factory with no policy row reads: the initial default at version 0."""

    return PolicyReadback(
        factory=factory,
        version=0,
        default=DefaultReadback(level=INITIAL_FACTORY_LEVEL, updated_by=None, updated_at=None),
        workflows=(),
    )


async def read_policy_in(session: AsyncSession, factory: uuid.UUID) -> PolicyReadback:
    """The factory's version, default and every enrolled workflow, as one snapshot.

    Runs inside the caller's open transaction. The policy row is read ``FOR
    SHARE``, so no write lands between it and the workflow rows; a caller
    that already holds it ``FOR UPDATE`` reads its own uncommitted change.
    """

    exists = await session.scalar(select(Agent.id).where(Agent.id == factory))
    if exists is None:
        raise FactoryNotFound(str(factory))
    policy = (
        await session.execute(
            select(FactoryAutonomyPolicy)
            .where(FactoryAutonomyPolicy.agent_id == factory)
            .with_for_update(read=True)
            .execution_options(populate_existing=True)
        )
    ).scalar_one_or_none()
    if policy is None:
        return _initial_readback(factory)
    rows = (
        (
            await session.execute(
                select(FactoryAutonomyWorkflow)
                .where(FactoryAutonomyWorkflow.agent_id == factory)
                .order_by(
                    FactoryAutonomyWorkflow.repo_kind,
                    FactoryAutonomyWorkflow.repo_host,
                    FactoryAutonomyWorkflow.repo_project_id,
                    FactoryAutonomyWorkflow.workflow_id,
                )
                .execution_options(populate_existing=True)
            )
        )
        .scalars()
        .all()
    )
    default_by = (
        None
        if policy.updated_by_id is None or policy.updated_by_login is None
        else Actor(id=policy.updated_by_id, login=policy.updated_by_login)
    )
    return PolicyReadback(
        factory=factory,
        version=policy.version,
        default=DefaultReadback(
            level=AutonomyLevel(policy.default_level),
            updated_by=default_by,
            updated_at=policy.updated_at,
        ),
        workflows=tuple(
            WorkflowReadback(
                workflow=BoundWorkflow(
                    repository=RepositoryRef(
                        kind=row.repo_kind,
                        host=row.repo_host,
                        project_id=row.repo_project_id,
                        path=row.repo_path,
                    ),
                    workflow_id=row.workflow_id,
                ),
                override=(
                    INHERIT if row.override_level is None else AutonomyLevel(row.override_level)
                ),
                effective=_effective(policy.default_level, row.override_level, policy.version),
                enrolled_at=row.enrolled_at,
                updated_by=Actor(id=row.updated_by_id, login=row.updated_by_login),
                updated_at=row.updated_at,
            )
            for row in rows
        ),
    )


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
