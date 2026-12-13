"""The factory autonomy settings operation on real Postgres (ADR 0299).

``PostgresPolicySettings`` and ``compare_and_set_in`` against the migrated
schema. Concurrency cases hold the agent row from a third session until both
writers are waiting on a lock, then release it, so the writers really race.
"""

from __future__ import annotations

import asyncio
import time
import uuid
from collections.abc import Awaitable, Callable
from typing import Any

import pytest
from curie_api.config import get_settings
from curie_api.coworker_team_store import RepositoryNotBound
from curie_api.factory_autonomy import (
    INITIAL_FACTORY_LEVEL,
    PILOT_CI_OVERRIDE,
    AutonomyLevel,
    BoundWorkflow,
    EffectivePolicy,
    FactoryDefault,
    PolicyConflict,
    PolicyUpdated,
    WorkflowSetting,
)
from curie_api.factory_autonomy_store import (
    Enrollment,
    FactoryNotFound,
    PilotWorkflowAlreadyEnrolled,
    PostgresPolicySettings,
    WorkflowNotEnrolled,
    compare_and_set_in,
    enroll_workflow_in,
    readback_at_in,
)
from curie_api.forges.config import ForgesConfig
from curie_api.forges.types import Actor, RepositoryRef
from forge_fakes.github import REPO, REPO_ID, forges_document, github_repository_binding
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

ADA = Actor(id="principal:00000000-0000-0000-0000-00000000a0da", login="Ada")
GRACE = Actor(id="session:00000000-0000-0000-0000-00000000c0de", login="U0EXAMPLE1")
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
LEVELS = list(AutonomyLevel)


AGENT_ROW = "SELECT 1 FROM curie.agents WHERE id = :id FOR UPDATE"
POLICY_ROW = (
    "SELECT 1 FROM curie.coworker_teams t "
    "JOIN curie.coworker_team_members m ON m.team_id = t.id "
    "WHERE m.agent_id = :id FOR SHARE OF t"
)


class _CallerFailed(Exception):
    pass


Body = Callable[[async_sessionmaker[AsyncSession], PostgresPolicySettings], Awaitable[None]]


def _run(body: Body) -> None:
    async def go() -> None:
        engine = create_async_engine(get_settings().database_url)
        try:
            sessions = async_sessionmaker(engine, expire_on_commit=False)
            async with sessions.begin() as session:
                await session.execute(
                    text("TRUNCATE curie.coworker_teams, curie.principals CASCADE")
                )
            await body(sessions, PostgresPolicySettings(sessions))
        finally:
            await engine.dispose()

    asyncio.run(go())


async def _agent(sessions: async_sessionmaker[AsyncSession]) -> uuid.UUID:
    agent_id = uuid.uuid4()
    async with sessions.begin() as session:
        await session.execute(
            text("INSERT INTO curie.agents (id, name) VALUES (:id, :name)"),
            {"id": agent_id, "name": f"factory-{agent_id.hex[:8]}"},
        )
    return agent_id


async def _rows(sessions: async_sessionmaker[AsyncSession], agent_id: uuid.UUID) -> Any:
    """Every stored column of the factory's team and work-type policy rows."""

    async with sessions() as session:
        legacy_policies = await session.scalar(
            text("SELECT count(*) FROM curie.factory_autonomy_policies WHERE agent_id = :id"),
            {"id": agent_id},
        )
        legacy_workflows = await session.scalar(
            text("SELECT count(*) FROM curie.factory_autonomy_workflows WHERE agent_id = :id"),
            {"id": agent_id},
        )
        assert (legacy_policies, legacy_workflows) == (0, 0)
        teams = (
            await session.execute(
                text(
                    "SELECT t.* FROM curie.coworker_teams t "
                    "JOIN curie.coworker_team_members m ON m.team_id = t.id "
                    "WHERE m.agent_id = :id ORDER BY t.id"
                ),
                {"id": agent_id},
            )
        ).all()
        work_types = (
            await session.execute(
                text(
                    "SELECT wt.id, wt.slug, wt.autonomy_override, wt.updated_by_id, "
                    "wt.updated_by_login, wt.updated_at, tr.trigger_kind, tr.repo_kind, "
                    "tr.repo_host, tr.repo_project_id, tr.repo_path, tr.workflow_id, tr.enabled "
                    "FROM curie.coworker_work_types wt "
                    "JOIN curie.coworker_team_members m ON m.team_id = wt.team_id "
                    "LEFT JOIN curie.coworker_work_type_triggers tr ON tr.work_type_id = wt.id "
                    "WHERE m.agent_id = :id "
                    "ORDER BY wt.slug, tr.trigger_kind, tr.workflow_id"
                ),
                {"id": agent_id},
            )
        ).all()
    return [tuple(row) for row in teams], [tuple(row) for row in work_types]


async def _contend[T](
    sessions: async_sessionmaker[AsyncSession],
    agent_id: uuid.UUID,
    *writers: Callable[[], Awaitable[T]],
    hold: str = AGENT_ROW,
) -> list[T]:
    """Run the writers together, released at once from behind a held row lock.

    ``POLICY_ROW`` is held ``FOR SHARE``: a plain read passes it and only a
    write waits, so a writer that read its version without locking would
    already hold a stale version when released.
    """

    async with sessions() as blocker:
        await blocker.execute(text(hold), {"id": agent_id})
        tasks = [asyncio.create_task(writer()) for writer in writers]
        deadline = time.monotonic() + 30
        while True:
            async with sessions() as probe:
                waiting = await probe.scalar(
                    text(
                        "SELECT count(*) FROM pg_stat_activity "
                        "WHERE datname = current_database() AND wait_event_type = 'Lock'"
                    )
                )
            if waiting is not None and waiting >= len(writers):
                break
            assert time.monotonic() < deadline, "the writers never queued on the held row"
            assert not any(task.done() for task in tasks), [t.result() for t in tasks]
            await asyncio.sleep(0)
        await blocker.rollback()
    return list(await asyncio.gather(*tasks))


def test_an_unwritten_factory_reads_the_initial_default_at_version_zero(clean_db: None) -> None:
    async def body(
        sessions: async_sessionmaker[AsyncSession], store: PostgresPolicySettings
    ) -> None:
        agent_id = await _agent(sessions)
        policy = await store.read_policy(agent_id)
        assert (policy.version, policy.default.level, policy.workflows) == (
            0,
            INITIAL_FACTORY_LEVEL,
            (),
        )
        assert policy.default.updated_by is None and policy.default.updated_at is None
        with pytest.raises(WorkflowNotEnrolled):
            await store.resolve(agent_id, PILOT)
        assert await _rows(sessions, agent_id) == ([], [])

    _run(body)


def test_enrollment_seeds_the_pilot_override_once_and_never_reseeds(clean_db: None) -> None:
    async def body(
        sessions: async_sessionmaker[AsyncSession], store: PostgresPolicySettings
    ) -> None:
        agent_id = await _agent(sessions)
        assert await store.enroll_workflow(agent_id, PILOT, ADA, FORGES) == Enrollment(
            enrolled=True, version=1
        )
        assert await store.resolve(agent_id, PILOT) == EffectivePolicy(
            level=PILOT_CI_OVERRIDE, version=1, source="override"
        )
        policy = await store.read_policy(agent_id)
        # Enrolling keeps the initial default level while stamping team attribution.
        assert policy.default.level == INITIAL_FACTORY_LEVEL
        assert policy.default.updated_by == ADA
        (workflow,) = policy.workflows
        assert (workflow.override, workflow.updated_by, workflow.workflow) == (
            PILOT_CI_OVERRIDE,
            ADA,
            PILOT,
        )
        assert workflow.workflow.repository.path == REPO
        changed = WorkflowSetting(workflow=PILOT, override=AutonomyLevel.AUTONOMOUS)
        assert await store.compare_and_set(
            agent_id, change=changed, expected_version=1, actor=ADA
        ) == (PolicyUpdated(version=2))
        assert await store.enroll_workflow(agent_id, PILOT, GRACE, FORGES) == Enrollment(
            enrolled=False, version=2
        )
        assert await store.resolve(agent_id, PILOT) == EffectivePolicy(
            level=AutonomyLevel.AUTONOMOUS, version=2, source="override"
        )
        (workflow,) = (await store.read_policy(agent_id)).workflows
        assert workflow.updated_by == ADA

    _run(body)


def test_enrollment_refuses_an_unbound_repository_and_a_second_pilot(clean_db: None) -> None:
    async def body(
        sessions: async_sessionmaker[AsyncSession], store: PostgresPolicySettings
    ) -> None:
        agent_id = await _agent(sessions)
        with pytest.raises(RepositoryNotBound):
            await store.enroll_workflow(agent_id, UNBOUND, ADA, FORGES)
        assert await _rows(sessions, agent_id) == ([], [])
        empty = ForgesConfig.model_validate(forges_document())
        with pytest.raises(RepositoryNotBound):
            await store.enroll_workflow(agent_id, PILOT, ADA, empty)
        assert await _rows(sessions, agent_id) == ([], [])

        await store.enroll_workflow(agent_id, PILOT, ADA, FORGES)
        before = await _rows(sessions, agent_id)
        with pytest.raises(PilotWorkflowAlreadyEnrolled):
            await store.enroll_workflow(agent_id, OTHER_WORKFLOW, ADA, FORGES)
        assert await _rows(sessions, agent_id) == before
        with pytest.raises(WorkflowNotEnrolled):
            await store.resolve(agent_id, OTHER_WORKFLOW)

    _run(body)


def test_inherit_follows_the_default_and_an_explicit_override_does_not(clean_db: None) -> None:
    async def body(
        sessions: async_sessionmaker[AsyncSession], store: PostgresPolicySettings
    ) -> None:
        agent_id = await _agent(sessions)
        await store.enroll_workflow(agent_id, PILOT, ADA, FORGES)
        inherit = WorkflowSetting(workflow=PILOT, override="inherit")
        assert await store.compare_and_set(agent_id, inherit, 1, ADA) == PolicyUpdated(2)
        assert await store.resolve(agent_id, PILOT) == EffectivePolicy(
            level=INITIAL_FACTORY_LEVEL, version=2, source="default"
        )
        supervised = FactoryDefault(level=AutonomyLevel.SUPERVISED)
        assert await store.compare_and_set(agent_id, supervised, 2, GRACE) == PolicyUpdated(3)
        assert await store.resolve(agent_id, PILOT) == EffectivePolicy(
            level=AutonomyLevel.SUPERVISED, version=3, source="default"
        )
        (workflow,) = (await store.read_policy(agent_id)).workflows
        assert workflow.override == "inherit"

        # An override equal to the default stays explicit and stays put.
        explicit = WorkflowSetting(workflow=PILOT, override=AutonomyLevel.SUPERVISED)
        assert await store.compare_and_set(agent_id, explicit, 3, ADA) == PolicyUpdated(4)
        trusted = FactoryDefault(level=AutonomyLevel.TRUSTED)
        assert await store.compare_and_set(agent_id, trusted, 4, ADA) == PolicyUpdated(5)
        assert await store.resolve(agent_id, PILOT) == EffectivePolicy(
            level=AutonomyLevel.SUPERVISED, version=5, source="override"
        )
        policy = await store.read_policy(agent_id)
        assert (policy.default.level, policy.default.updated_by) == (AutonomyLevel.TRUSTED, ADA)

    _run(body)


@pytest.mark.parametrize("level", LEVELS, ids=[level.name for level in LEVELS])
def test_each_level_round_trips_as_default_and_as_override(
    clean_db: None, level: AutonomyLevel
) -> None:
    async def body(
        sessions: async_sessionmaker[AsyncSession], store: PostgresPolicySettings
    ) -> None:
        agent_id = await _agent(sessions)
        await store.enroll_workflow(agent_id, PILOT, ADA, FORGES)
        version = (
            await store.compare_and_set(
                agent_id, WorkflowSetting(workflow=PILOT, override="inherit"), 1, ADA
            )
        ).version  # type: ignore[union-attr]
        outcome = await store.compare_and_set(agent_id, FactoryDefault(level=level), version, ADA)
        assert isinstance(outcome, PolicyUpdated)
        version = outcome.version
        assert (await store.read_policy(agent_id)).default.level == level
        assert await store.resolve(agent_id, PILOT) == EffectivePolicy(
            level=level, version=version, source="default"
        )
        # Move the default off the level so the override is the only source of it.
        other = AutonomyLevel((level + 1) % len(LEVELS))
        version = (
            await store.compare_and_set(agent_id, FactoryDefault(level=other), version, ADA)
        ).version  # type: ignore[union-attr]
        outcome = await store.compare_and_set(
            agent_id, WorkflowSetting(workflow=PILOT, override=level), version, ADA
        )
        assert outcome == PolicyUpdated(version + 1)
        assert await store.resolve(agent_id, PILOT) == EffectivePolicy(
            level=level, version=version + 1, source="override"
        )
        (workflow,) = (await store.read_policy(agent_id)).workflows
        assert workflow.override == level

    _run(body)


@pytest.mark.parametrize(
    "change",
    [
        FactoryDefault(level=5),  # type: ignore[arg-type]
        FactoryDefault(level="inherit"),  # type: ignore[arg-type]
        FactoryDefault(level=True),  # type: ignore[arg-type]
        WorkflowSetting(workflow=PILOT, override=5),  # type: ignore[arg-type]
        WorkflowSetting(workflow=PILOT, override=-1),  # type: ignore[arg-type]
    ],
    ids=["default-5", "default-inherit", "default-bool", "override-5", "override-negative"],
)
def test_a_level_outside_zero_to_four_is_refused_and_writes_nothing(
    clean_db: None, change: FactoryDefault | WorkflowSetting
) -> None:
    async def body(
        sessions: async_sessionmaker[AsyncSession], store: PostgresPolicySettings
    ) -> None:
        agent_id = await _agent(sessions)
        await store.enroll_workflow(agent_id, PILOT, ADA, FORGES)
        before = await _rows(sessions, agent_id)
        with pytest.raises(ValueError):
            await store.compare_and_set(agent_id, change, 1, ADA)
        assert await _rows(sessions, agent_id) == before

    _run(body)


@pytest.mark.parametrize("workflow_id", [0, 2**53, 2**63 - 1], ids=["zero", "2^53", "bigint"])
def test_the_store_refuses_a_workflow_id_the_console_cannot_carry(
    clean_db: None, workflow_id: int
) -> None:
    # The API bounds the wire; a direct caller of the store (the decision path
    # in a later package) must meet the same bound, or a row could exist that
    # no console can name.
    async def body(
        sessions: async_sessionmaker[AsyncSession], store: PostgresPolicySettings
    ) -> None:
        agent_id = await _agent(sessions)
        workflow = BoundWorkflow(repository=REPOSITORY, workflow_id=workflow_id)
        before = await _rows(sessions, agent_id)
        with pytest.raises(ValueError):
            await store.enroll_workflow(agent_id, workflow, ADA, FORGES)
        assert await _rows(sessions, agent_id) == before

    _run(body)


def test_the_store_enrolls_the_largest_workflow_id_the_console_carries(clean_db: None) -> None:
    async def body(
        sessions: async_sessionmaker[AsyncSession], store: PostgresPolicySettings
    ) -> None:
        agent_id = await _agent(sessions)
        workflow = BoundWorkflow(repository=REPOSITORY, workflow_id=2**53 - 1)
        before = await _rows(sessions, agent_id)
        await store.enroll_workflow(agent_id, workflow, ADA, FORGES)
        assert await _rows(sessions, agent_id) != before

    _run(body)


def test_a_stale_version_conflicts_with_the_current_one_and_writes_nothing(
    clean_db: None,
) -> None:
    async def body(
        sessions: async_sessionmaker[AsyncSession], store: PostgresPolicySettings
    ) -> None:
        agent_id = await _agent(sessions)
        # A first write must say version 0.
        trusted = FactoryDefault(level=AutonomyLevel.TRUSTED)
        assert await store.compare_and_set(agent_id, trusted, 1, ADA) == PolicyConflict(0)
        assert await _rows(sessions, agent_id) == ([], [])
        assert await store.compare_and_set(agent_id, trusted, 0, ADA) == PolicyUpdated(1)
        await store.enroll_workflow(agent_id, PILOT, ADA, FORGES)
        before = await _rows(sessions, agent_id)
        for change in (
            FactoryDefault(level=AutonomyLevel.OFF),
            WorkflowSetting(workflow=PILOT, override="inherit"),
        ):
            for stale in (0, 1, 3):
                outcome = await store.compare_and_set(agent_id, change, stale, GRACE)
                assert outcome == PolicyConflict(current_version=2)
        assert await _rows(sessions, agent_id) == before
        # Replaying the committed first write with its original version conflicts.
        assert await store.compare_and_set(agent_id, trusted, 0, ADA) == PolicyConflict(2)

    _run(body)


def test_an_unchanged_value_keeps_the_version_and_the_recorded_actor(clean_db: None) -> None:
    async def body(
        sessions: async_sessionmaker[AsyncSession], store: PostgresPolicySettings
    ) -> None:
        agent_id = await _agent(sessions)
        initial = FactoryDefault(level=INITIAL_FACTORY_LEVEL)
        assert await store.compare_and_set(agent_id, initial, 0, ADA) == PolicyUpdated(1)
        provisioned = await _rows(sessions, agent_id)
        assert await store.compare_and_set(agent_id, initial, 1, GRACE) == PolicyUpdated(1)
        assert await _rows(sessions, agent_id) == provisioned
        await store.enroll_workflow(agent_id, PILOT, ADA, FORGES)
        trusted = FactoryDefault(level=AutonomyLevel.TRUSTED)
        assert await store.compare_and_set(agent_id, trusted, 2, ADA) == PolicyUpdated(3)
        before = await _rows(sessions, agent_id)
        assert await store.compare_and_set(agent_id, trusted, 3, GRACE) == PolicyUpdated(3)
        same = WorkflowSetting(workflow=PILOT, override=PILOT_CI_OVERRIDE)
        assert await store.compare_and_set(agent_id, same, 3, GRACE) == PolicyUpdated(3)
        assert await _rows(sessions, agent_id) == before
        policy = await store.read_policy(agent_id)
        assert policy.default.updated_by == ADA
        assert policy.workflows[0].updated_by == ADA

    _run(body)


def test_a_workflow_that_was_never_enrolled_is_refused_and_writes_nothing(
    clean_db: None,
) -> None:
    async def body(
        sessions: async_sessionmaker[AsyncSession], store: PostgresPolicySettings
    ) -> None:
        agent_id = await _agent(sessions)
        change = WorkflowSetting(workflow=PILOT, override=AutonomyLevel.TRUSTED)
        with pytest.raises(WorkflowNotEnrolled):
            await store.compare_and_set(agent_id, change, 0, ADA)
        assert await _rows(sessions, agent_id) == ([], [])
        await store.enroll_workflow(agent_id, PILOT, ADA, FORGES)
        before = await _rows(sessions, agent_id)
        other = WorkflowSetting(workflow=OTHER_WORKFLOW, override=AutonomyLevel.TRUSTED)
        with pytest.raises(WorkflowNotEnrolled):
            await store.compare_and_set(agent_id, other, 1, ADA)
        assert await _rows(sessions, agent_id) == before

    _run(body)


def test_an_unknown_factory_is_refused_everywhere(clean_db: None) -> None:
    async def body(
        sessions: async_sessionmaker[AsyncSession], store: PostgresPolicySettings
    ) -> None:
        unknown = uuid.uuid4()
        with pytest.raises(FactoryNotFound):
            await store.read_policy(unknown)
        with pytest.raises(FactoryNotFound):
            await store.compare_and_set(unknown, FactoryDefault(AutonomyLevel.OFF), 0, ADA)
        with pytest.raises(FactoryNotFound):
            await store.enroll_workflow(unknown, PILOT, ADA, FORGES)
        async with sessions() as session:
            assert await session.scalar(text("SELECT count(*) FROM curie.coworker_teams")) == 0
            assert (
                await session.scalar(text("SELECT count(*) FROM curie.factory_autonomy_policies"))
                == 0
            )

    _run(body)


@pytest.mark.parametrize("existing", [False, True], ids=["first-write", "existing-row"])
def test_two_writers_with_the_same_version_have_exactly_one_winner(
    clean_db: None, existing: bool
) -> None:
    async def body(
        sessions: async_sessionmaker[AsyncSession], store: PostgresPolicySettings
    ) -> None:
        agent_id = await _agent(sessions)
        version = 0
        if existing:
            await store.enroll_workflow(agent_id, PILOT, ADA, FORGES)
            version = 1
        writes = {
            ADA: FactoryDefault(level=AutonomyLevel.OFF),
            GRACE: FactoryDefault(level=AutonomyLevel.AUTONOMOUS),
        }
        outcomes = await _contend(
            sessions,
            agent_id,
            *(
                (
                    lambda actor=actor, change=change: store.compare_and_set(
                        agent_id, change, version, actor
                    )
                )
                for actor, change in writes.items()
            ),
            hold=POLICY_ROW if existing else AGENT_ROW,
        )
        assert sorted(outcomes, key=repr) == sorted(
            [PolicyUpdated(version + 1), PolicyConflict(version + 1)], key=repr
        )
        winner = next(
            actor
            for actor, outcome in zip(writes, outcomes, strict=True)
            if isinstance(outcome, PolicyUpdated)
        )
        policy = await store.read_policy(agent_id)
        assert policy.version == version + 1
        assert (policy.default.level, policy.default.updated_by) == (
            writes[winner].level,
            winner,
        )

    _run(body)


def test_enrollment_racing_a_first_save_serializes_on_one_version(clean_db: None) -> None:
    async def body(
        sessions: async_sessionmaker[AsyncSession], store: PostgresPolicySettings
    ) -> None:
        agent_id = await _agent(sessions)
        save = FactoryDefault(level=AutonomyLevel.AUTONOMOUS)
        enrolled, saved = await _contend(
            sessions,
            agent_id,
            lambda: store.enroll_workflow(agent_id, PILOT, GRACE, FORGES),
            lambda: store.compare_and_set(agent_id, save, 0, ADA),
        )
        assert isinstance(enrolled, Enrollment) and enrolled.enrolled
        policy = await store.read_policy(agent_id)
        if saved == PolicyUpdated(1):
            # The save went first and the enrollment bumped it.
            assert enrolled.version == 2
            assert (policy.version, policy.default.level) == (2, AutonomyLevel.AUTONOMOUS)
        else:
            # The enrollment went first, so the save's version 0 was stale.
            assert saved == PolicyConflict(current_version=1)
            assert enrolled.version == 1
            assert (policy.version, policy.default.level) == (1, INITIAL_FACTORY_LEVEL)
        assert await store.resolve(agent_id, PILOT) == EffectivePolicy(
            level=PILOT_CI_OVERRIDE, version=policy.version, source="override"
        )

    _run(body)


def test_the_in_transaction_change_rolls_back_with_its_callers_transaction(
    clean_db: None,
) -> None:
    async def body(
        sessions: async_sessionmaker[AsyncSession], store: PostgresPolicySettings
    ) -> None:
        agent_id = await _agent(sessions)
        await store.enroll_workflow(agent_id, PILOT, ADA, FORGES)
        before = await _rows(sessions, agent_id)
        change = WorkflowSetting(workflow=PILOT, override=AutonomyLevel.AUTONOMOUS)
        with pytest.raises(_CallerFailed):
            async with sessions.begin() as session:
                assert await compare_and_set_in(session, agent_id, change, 1, ADA) == (
                    PolicyUpdated(2)
                )
                # Visible inside the caller's transaction, not yet committed.
                assert (
                    await session.scalar(
                        text(
                            "SELECT t.policy_version FROM curie.coworker_teams t "
                            "JOIN curie.coworker_team_members m ON m.team_id = t.id "
                            "WHERE m.agent_id = :id"
                        ),
                        {"id": agent_id},
                    )
                    == 2
                )
                # The caller's own record fails, so its transaction rolls back.
                raise _CallerFailed
        assert await _rows(sessions, agent_id) == before
        assert await store.resolve(agent_id, PILOT) == EffectivePolicy(
            level=PILOT_CI_OVERRIDE, version=1, source="override"
        )
        # Committed by the caller, the same change lands.
        async with sessions.begin() as session:
            assert await compare_and_set_in(session, agent_id, change, 1, ADA) == PolicyUpdated(2)
        assert await store.resolve(agent_id, PILOT) == EffectivePolicy(
            level=AutonomyLevel.AUTONOMOUS, version=2, source="override"
        )

    _run(body)


def test_the_in_transaction_readback_is_the_version_its_change_answered(
    clean_db: None,
) -> None:
    async def body(
        sessions: async_sessionmaker[AsyncSession], store: PostgresPolicySettings
    ) -> None:
        agent_id = await _agent(sessions)
        async with sessions.begin() as session:
            enrollment = await enroll_workflow_in(session, agent_id, PILOT, ADA, FORGES)
            assert enrollment == Enrollment(enrolled=True, version=1)
            enrolled = await readback_at_in(session, agent_id, enrollment.version)
            assert enrolled.version == 1
            assert enrolled.workflows[0].override == PILOT_CI_OVERRIDE
        async with sessions.begin() as session:
            trusted = FactoryDefault(level=AutonomyLevel.TRUSTED)
            assert await compare_and_set_in(session, agent_id, trusted, 1, ADA) == (
                PolicyUpdated(2)
            )
            # Uncommitted, and read under the lock the change holds.
            policy = await readback_at_in(session, agent_id, 2)
            assert (policy.version, policy.default.level, policy.default.updated_by) == (
                2,
                AutonomyLevel.TRUSTED,
                ADA,
            )
            with pytest.raises(RuntimeError):
                await readback_at_in(session, agent_id, 1)
        assert await store.read_policy(agent_id) == policy

        # A change that found no policy row reads the initial default, even
        # after a concurrent first write commits before its readback.
        unwritten = await _agent(sessions)
        async with sessions.begin() as session:
            off = FactoryDefault(level=AutonomyLevel.OFF)
            assert await compare_and_set_in(session, unwritten, off, 5, ADA) == PolicyConflict(0)
            assert await store.compare_and_set(unwritten, off, 0, GRACE) == PolicyUpdated(1)
            initial = await readback_at_in(session, unwritten, 0)
            assert (initial.version, initial.default.level, initial.workflows) == (
                0,
                INITIAL_FACTORY_LEVEL,
                (),
            )
            assert initial.default.updated_by is None
        assert (await store.read_policy(unwritten)).version == 1

    _run(body)
