"""Co-worker team admission checks, lock order, and settlement on scheduled CI intake (ADR 0307).

Drives real ``poll_once`` against a migrated disposable Postgres and the
in-process ``ScheduledHub`` GitHub stand-in, calling the real
``coworker_policy.resolve_admission`` against seeded ``coworker_teams`` rows.
Only ``poll_scheduled``'s legacy ``policy_settings`` (awaiting autonomy cutover)
and refusing ``workitem_dispatch.admit`` results (awaiting dispatch admission
enforcement) remain faked here.
"""

from __future__ import annotations

import asyncio
import sys
import time
import uuid
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import httpx
import pytest
from curie_api import (
    coworker_policy,
    coworker_team_store,
    factory_scheduled_intake,
    workitem_dispatch,
)
from curie_api.config import get_settings
from curie_api.coworker_policy import AdmissionSignal
from curie_api.coworker_team_store import TriggerSpec
from curie_api.crud.channels import lock_agent_bindings
from curie_api.factory_autonomy import AutonomyLevel, BoundWorkflow
from curie_api.factory_poll_intake import poll_once
from curie_api.forges.types import Actor
from curie_api.workitem_dispatch import AdmissionRefusalCode, DispatchConflict
from sqlalchemy import text
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

sys.path.insert(0, str(Path(__file__).resolve().parent))

from coworker_team_support import SeededTeam, seed_default_team, seed_team, seed_work_type  # noqa: E402
from forge_fakes.github import REPO  # noqa: E402
from test_scheduled_nightly_admission import (  # noqa: E402
    _RUNS,
    WRAPPER,
    Scheduled,
    _backdate_post,
    _items,
    _pass,
    _repository,
    _sql,
    _stop_admission,
    _work_items,
    admission,
    poll_factory,
    scheduled,
)

__all__ = ["poll_factory", "scheduled"]

_REAL_RESOLVE_ADMISSION = coworker_policy.resolve_admission
_ACTOR = Actor(id="principal:00000000-0000-0000-0000-00000000a0da", login="Ada")


def _workflow() -> BoundWorkflow:
    return BoundWorkflow(_repository(), WRAPPER)


def _expected_signal() -> AdmissionSignal:
    return AdmissionSignal("ci_workflow", _workflow())


def _agent_id() -> uuid.UUID:
    [row] = _sql(
        "SELECT agent_id FROM curie.agent_channels WHERE kind = 'github' AND address = :r",
        {"r": REPO},
    )
    agent_id: uuid.UUID = row["agent_id"]
    return agent_id


def _seed_enrolled_team(
    agent_id: uuid.UUID,
    *,
    default_level: int = int(AutonomyLevel.GUIDED),
    ci_override: int | None = None,
) -> SeededTeam:
    async def go() -> SeededTeam:
        engine = create_async_engine(get_settings().database_url)
        try:
            sessions = async_sessionmaker(engine, expire_on_commit=False)
            return await seed_default_team(
                sessions,
                agent_id,
                default_level=default_level,
                ci_workflow=_workflow(),
                ci_override=ci_override,
            )
        finally:
            await engine.dispose()

    return asyncio.run(go())


@pytest.fixture
def scheduled_real_policy(
    scheduled: Scheduled, monkeypatch: pytest.MonkeyPatch
) -> Iterator[Scheduled]:
    """Use the real ``coworker_policy.resolve_admission`` with a clean team table."""
    _sql("TRUNCATE curie.coworker_teams CASCADE")
    monkeypatch.setattr(coworker_policy, "resolve_admission", _REAL_RESOLVE_ADMISSION)
    try:
        yield scheduled
    finally:
        _sql("TRUNCATE curie.work_items, curie.coworker_teams CASCADE")


@pytest.mark.parametrize(
    ("scenario", "expected_terminal"),
    [
        ("override_off", "policy_off"),
        ("default_off", "policy_off"),
        ("admission_denied", "admission_denied"),
        ("trigger_disabled", "admission_denied"),
        ("no_team", "admission_denied"),
    ],
)
def test_drive_refusal_before_issue_allocation_settles_without_posting_issue(
    scheduled_real_policy: Scheduled,
    scenario: str,
    expected_terminal: str,
) -> None:
    agent_id = _agent_id()

    async def setup_team() -> None:
        engine = create_async_engine(get_settings().database_url)
        try:
            sessions = async_sessionmaker(engine, expire_on_commit=False)
            if scenario == "override_off":
                await seed_default_team(
                    sessions,
                    agent_id,
                    default_level=int(AutonomyLevel.GUIDED),
                    ci_workflow=_workflow(),
                    ci_override=int(AutonomyLevel.OFF),
                )
            elif scenario == "default_off":
                await seed_default_team(
                    sessions,
                    agent_id,
                    default_level=int(AutonomyLevel.OFF),
                    ci_workflow=_workflow(),
                    ci_override=None,
                )
            elif scenario == "admission_denied":
                team = await seed_team(
                    sessions, agent_ids=[agent_id], default_level=int(AutonomyLevel.GUIDED)
                )
                await seed_work_type(
                    sessions,
                    team,
                    slug="scheduled-ci-repair",
                    triggers=(TriggerSpec("ci_workflow", _workflow(), enabled=True),),
                    admission_mode="deny",
                )
            elif scenario == "trigger_disabled":
                team = await seed_team(
                    sessions, agent_ids=[agent_id], default_level=int(AutonomyLevel.GUIDED)
                )
                await seed_work_type(
                    sessions,
                    team,
                    slug="scheduled-ci-repair",
                    triggers=(TriggerSpec("ci_workflow", _workflow(), enabled=False),),
                )
        finally:
            await engine.dispose()

    asyncio.run(setup_team())

    run_id = next(_RUNS)
    scheduled_real_policy.runs.answer(run_id, (admission(run_id),))
    _pass()

    [item] = _items()
    assert item["issue_number"] is None
    assert item["work_item_id"] is None
    assert item["terminal_reason"] == expected_terminal
    assert item["terminal_at"] is not None and item["settled_at"] is not None
    assert scheduled_real_policy.hub.posts == 0
    assert _work_items() == []

    # Liveness: settled item stays terminal on subsequent passes.
    _pass()
    assert scheduled_real_policy.hub.posts == 0
    assert _work_items() == []


@pytest.mark.parametrize("unknown", ["timeout", "crash"])
@pytest.mark.parametrize(
    ("transition", "expected_terminal"),
    [
        ("policy_off", "policy_off"),
        ("admission_denied", "admission_denied"),
        ("trigger_unmatched", "admission_denied"),
        ("no_team", "admission_denied"),
    ],
)
def test_resumed_item_after_ambiguous_post_refused_closes_marker_and_sweeps_late_issue(
    scheduled_real_policy: Scheduled,
    monkeypatch: pytest.MonkeyPatch,
    unknown: str,
    transition: str,
    expected_terminal: str,
) -> None:
    agent_id = _agent_id()
    team = _seed_enrolled_team(agent_id, ci_override=int(AutonomyLevel.GUIDED))
    assert team.ci_work_type_id is not None

    original_record = factory_scheduled_intake._record_posted
    if unknown == "timeout":
        scheduled_real_policy.hub.post_modes = ["lands"]
    else:

        async def crash(*_args: Any) -> None:
            raise RuntimeError("process stopped after issue POST")

        monkeypatch.setattr(factory_scheduled_intake, "_record_posted", crash)

    run_id = next(_RUNS)
    scheduled_real_policy.runs.answer(run_id, (admission(run_id),))
    _pass()

    [landed] = scheduled_real_policy.hub.created
    assert scheduled_real_policy.github.issues[landed].state == "open"
    [pending] = _items()
    assert pending["issue_number"] is None and pending["terminal_reason"] is None
    if unknown == "crash":
        monkeypatch.setattr(factory_scheduled_intake, "_record_posted", original_record)
        assert pending["issue_post_started_at"] is not None
        assert pending["issue_post_ambiguous_at"] is None

    if transition == "policy_off":

        async def switch_off() -> None:
            engine = create_async_engine(get_settings().database_url)
            try:
                sessions = async_sessionmaker(engine, expire_on_commit=False)
                async with sessions.begin() as session:
                    assert team.ci_work_type_id is not None
                    await coworker_team_store.set_work_type_autonomy_in(
                        session, team.id, team.ci_work_type_id, AutonomyLevel.OFF, 1, _ACTOR
                    )
            finally:
                await engine.dispose()

        asyncio.run(switch_off())
    elif transition == "admission_denied":
        _sql(
            "UPDATE curie.coworker_work_types SET admission_mode = 'deny' WHERE id = :id",
            {"id": team.ci_work_type_id},
        )
    elif transition == "trigger_unmatched":
        _sql(
            "UPDATE curie.coworker_work_type_triggers SET enabled = false WHERE work_type_id = :id",
            {"id": team.ci_work_type_id},
        )
    else:
        _sql(
            "DELETE FROM curie.coworker_team_members WHERE agent_id = :agent",
            {"agent": agent_id},
        )

    # Refusal runs immediately on resume before the 10-minute deferral window.
    _pass()

    [ended] = _items()
    assert scheduled_real_policy.hub.posts == 1
    assert ended["issue_number"] is None
    assert ended["work_item_id"] is None
    assert ended["terminal_reason"] == expected_terminal
    assert ended["terminal_at"] is not None and ended["settled_at"] is not None
    assert ended["issue_post_ambiguous_at"] is not None
    assert ended["issue_post_started_at"] is None
    assert scheduled_real_policy.github.issues[landed].state == "closed"
    assert _work_items() == []
    closing_comments = [
        c["body"]
        for c in scheduled_real_policy.github.comments.values()
        if c["issue_url"].endswith(f"/{landed}")
    ]
    assert any(expected_terminal in body for body in closing_comments)

    # Late duplicate landing within 24 hours is still swept and closed.
    late = scheduled_real_policy.hub.land(
        "late", f"body\n<!-- curie-scheduled-item:{ended['id']} -->"
    )
    _pass()
    assert scheduled_real_policy.github.issues[late].state == "closed"
    _backdate_post(minutes=25 * 60)
    expired_late = scheduled_real_policy.hub.land(
        "after-window", f"body\n<!-- curie-scheduled-item:{ended['id']} -->"
    )
    _pass()
    assert scheduled_real_policy.github.issues[expired_late].state == "open"


def test_admit_work_item_passes_ci_workflow_admission_signal(
    scheduled_real_policy: Scheduled, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Supervised (level 1) admits under ADR 0307.
    _seed_enrolled_team(_agent_id(), default_level=int(AutonomyLevel.SUPERVISED))
    captured: list[AdmissionSignal | None] = []
    original_admit = workitem_dispatch.admit

    async def spy_admit(session: Any, facts: Any) -> Any:
        captured.append(facts.admission_signal)
        return await original_admit(session, facts)

    monkeypatch.setattr(workitem_dispatch, "admit", spy_admit)
    run_id = next(_RUNS)
    scheduled_real_policy.runs.answer(run_id, (admission(run_id),))
    _pass()

    assert captured == [_expected_signal()]
    [item] = _items()
    assert item["work_item_id"] is not None
    assert item["terminal_reason"] is None


@pytest.mark.parametrize(
    ("code", "expected_terminal", "expected_marker"),
    [
        ("policy_off", "policy_off", "curie-scheduled-policy-off"),
        ("admission_denied", "admission_denied", "curie-scheduled-admission-denied"),
        ("trigger_unmatched", "admission_denied", "curie-scheduled-admission-denied"),
    ],
)
def test_admit_work_item_refusal_comments_closes_issue_and_settles(
    scheduled_real_policy: Scheduled,
    monkeypatch: pytest.MonkeyPatch,
    code: AdmissionRefusalCode,
    expected_terminal: str,
    expected_marker: str,
) -> None:
    _seed_enrolled_team(_agent_id())
    resume = _stop_admission(monkeypatch)
    run_id = next(_RUNS)
    scheduled_real_policy.runs.answer(run_id, (admission(run_id),))
    _pass()

    [linked] = _items()
    number = linked["issue_number"]
    assert number is not None and linked["work_item_id"] is None
    assert scheduled_real_policy.github.issues[number].state == "open"
    resume()

    seen_signals: list[AdmissionSignal | None] = []

    async def refuse_admit(_session: Any, facts: Any) -> DispatchConflict:
        seen_signals.append(facts.admission_signal)
        return DispatchConflict(code=code)

    monkeypatch.setattr(workitem_dispatch, "admit", refuse_admit)

    # First attempt hits a transient close failure: item must stay open and retry.
    scheduled_real_policy.hub.patch_failures = 1
    _pass()
    [retrying] = _items()
    assert retrying["terminal_reason"] is None
    assert retrying["work_item_id"] is None
    assert scheduled_real_policy.github.issues[number].state == "open"

    # Second attempt closes cleanly and updates the marked comment in place.
    _pass()
    [ended] = _items()
    assert seen_signals == [_expected_signal(), _expected_signal()]
    assert ended["terminal_reason"] == expected_terminal
    assert ended["terminal_at"] is not None and ended["settled_at"] is not None
    assert ended["work_item_id"] is None
    assert _work_items() == []
    assert scheduled_real_policy.github.issues[number].state == "closed"
    issue_comments = [
        c["body"]
        for c in scheduled_real_policy.github.comments.values()
        if c["issue_url"].endswith(f"/{number}")
    ]
    assert len(issue_comments) == 1
    assert f"<!-- {expected_marker} -->" in issue_comments[0]


def test_admit_work_item_non_admission_conflict_does_not_end_item(
    scheduled_real_policy: Scheduled, monkeypatch: pytest.MonkeyPatch
) -> None:
    _seed_enrolled_team(_agent_id())
    resume = _stop_admission(monkeypatch)
    run_id = next(_RUNS)
    scheduled_real_policy.runs.answer(run_id, (admission(run_id),))
    _pass()

    [linked] = _items()
    number = linked["issue_number"]
    assert number is not None
    resume()

    async def non_admission_conflict(_session: Any, _facts: Any) -> DispatchConflict:
        return DispatchConflict(code="binding_missing")

    monkeypatch.setattr(workitem_dispatch, "admit", non_admission_conflict)
    _pass()

    [still_open] = _items()
    assert still_open["terminal_reason"] is None
    assert still_open["work_item_id"] is None
    assert scheduled_real_policy.github.issues[number].state == "open"
    assert _work_items() == []


def test_admit_work_item_locks_agent_for_key_share_before_item_and_bindings(
    scheduled_real_policy: Scheduled, monkeypatch: pytest.MonkeyPatch
) -> None:
    _seed_enrolled_team(_agent_id())
    resume = _stop_admission(monkeypatch)
    run_id = next(_RUNS)
    scheduled_real_policy.runs.answer(run_id, (admission(run_id),))
    _pass()

    [item] = _items()
    assert item["issue_number"] is not None and item["work_item_id"] is None
    resume()

    async def go() -> int:
        engine = create_async_engine(get_settings().database_url)
        maker = async_sessionmaker(engine, expire_on_commit=False)
        try:
            async with httpx.AsyncClient() as http, maker() as deleter:
                await deleter.execute(
                    text("SELECT id FROM curie.agents WHERE id = :agent FOR UPDATE"),
                    {"agent": item["agent_id"]},
                )
                passing = asyncio.create_task(poll_once(maker, get_settings(), http))
                waiting = 0
                deadline = time.monotonic() + 20
                while time.monotonic() < deadline:
                    async with engine.connect() as probe:
                        waiting = int(
                            await probe.scalar(
                                text(
                                    "SELECT count(*) FROM pg_stat_activity"
                                    " WHERE wait_event_type = 'Lock'"
                                    " AND query ILIKE '%agents%FOR KEY SHARE%'"
                                )
                            )
                            or 0
                        )
                    if waiting or passing.done():
                        break
                # While admission waits on agents FOR KEY SHARE, the deleter can
                # still lock the scheduled item and bindings without deadlocking.
                await deleter.execute(text("SET LOCAL lock_timeout = '1000ms'"))
                await deleter.execute(
                    text(
                        "SELECT id FROM curie.factory_scheduled_items WHERE id = :item FOR UPDATE"
                    ),
                    {"item": item["id"]},
                )
                await lock_agent_bindings(deleter, item["agent_id"])
                await deleter.commit()
                await passing
                return waiting
        finally:
            await engine.dispose()

    assert asyncio.run(go()) == 1, "admission waited on agents FOR KEY SHARE first"
    [admitted] = _items()
    assert admitted["work_item_id"] is not None and admitted["terminal_reason"] is None
