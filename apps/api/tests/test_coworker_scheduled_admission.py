"""Co-worker team admission checks, lock order, and settlement on scheduled CI intake (ADR 0307).

Drives real ``poll_once`` and ``poll_scheduled`` against a migrated disposable
Postgres and the in-process ``ScheduledHub`` GitHub stand-in, running end to end
against the real co-worker team policy store (``PostgresPolicySettings``), real
``coworker_policy.resolve_admission`` / ``resolve_admission_in``, and real
``workitem_dispatch.admit``.
"""

from __future__ import annotations

import asyncio
import json
import sys
import time
import uuid
from collections.abc import Iterator
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import httpx
import pytest
from curie_api import (
    coworker_team_store,
    factory_scheduled_intake,
    workitem_dispatch,
)
from curie_api.config import get_settings
from curie_api.coworker_policy import AdmissionSignal
from curie_api.coworker_team_store import TriggerSpec
from curie_api.crud.channels import lock_agent_bindings
from curie_api.factory_autonomy import (
    AutonomyLevel,
    BoundWorkflow,
    ChildRun,
    FailingTest,
    ScheduledAdmission,
    ScheduledSource,
    WrapperRun,
)
from curie_api.factory_poll_intake import poll_once
from curie_api.forges.hosts import factory_tracker
from curie_api.forges.registry import forges_registry
from curie_api.forges.types import Actor, RepositoryRef
from curie_api.models import DEFAULT_TENANT_ID, Tenant
from sqlalchemy import text
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

sys.path.insert(0, str(Path(__file__).resolve().parent))

from coworker_team_support import (  # noqa: E402
    SeededTeam,
    seed_agent,
    seed_default_team,
    seed_team,
    seed_work_type,
)
from forge_fakes.github import (  # noqa: E402
    INSTALLATION_ID,
    REPO,
    REPO_ID,
    github_repository_binding,
)
from test_factory_poll_intake import _reconfigure  # noqa: E402
from test_scheduled_nightly_admission import (  # noqa: E402
    _RUNS,
    ASSERTION,
    CHILD,
    CRON,
    HEAD,
    JOB,
    STEP,
    WRAPPER,
    FakeRuns,
    Scheduled,
    _backdate_post,
    _items,
    _key,
    _observations,
    _occurrences,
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

_ACTOR = Actor(id="principal:00000000-0000-0000-0000-00000000a0da", login="Ada")
_REPO_B = "acme-corp/acme-beta"
_REPO_B_ID = REPO_ID + 1


def _workflow() -> BoundWorkflow:
    return BoundWorkflow(_repository(), WRAPPER)


def _repo_b() -> RepositoryRef:
    return RepositoryRef("github", "github.com", str(_REPO_B_ID), _REPO_B)


def _workflow_b() -> BoundWorkflow:
    return BoundWorkflow(_repo_b(), WRAPPER)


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


def _seed_refusing_team(agent_id: uuid.UUID, scenario: str) -> None:
    async def go() -> None:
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

    asyncio.run(go())


@pytest.fixture
def scheduled_real_policy(scheduled: Scheduled) -> Iterator[Scheduled]:
    """Start each test with an empty team table; policy and dispatch are real."""
    _sql("TRUNCATE curie.coworker_teams CASCADE")
    try:
        yield scheduled
    finally:
        _sql("TRUNCATE curie.work_items, curie.coworker_teams CASCADE")


@pytest.mark.parametrize(
    "scenario",
    ["override_off", "default_off", "admission_denied", "trigger_disabled", "no_team"],
)
def test_observe_runs_records_verified_occurrence_before_policy_refusal(
    scheduled_real_policy: Scheduled,
    monkeypatch: pytest.MonkeyPatch,
    scenario: str,
) -> None:
    # Breaks if `_observe_runs` refuses before verifying and recording the
    # observation, or admits repair work despite the policy/team refusal.
    _seed_refusing_team(_agent_id(), scenario)

    list_calls = 0
    original_list = scheduled_real_policy.runs.completed_schedule_runs

    async def spy_list(source: ScheduledSource, *, since: datetime) -> list[int]:
        nonlocal list_calls
        list_calls += 1
        return await original_list(source, since=since)

    monkeypatch.setattr(scheduled_real_policy.runs, "completed_schedule_runs", spy_list)

    run_id = next(_RUNS)
    scheduled_real_policy.runs.answer(run_id, (admission(run_id),))
    _pass()

    assert list_calls == 1
    assert scheduled_real_policy.runs.calls == [run_id]
    occurrences = _occurrences()
    assert len(occurrences) == 1
    [occurrence] = occurrences
    assert occurrence["provider_event_id"] == str(run_id)
    assert occurrence["logical_work_key"] == _key(ASSERTION)
    [observation] = _observations()
    assert observation["wrapper_run_id"] == run_id and observation["outcome"] is None
    assert _items() == []
    assert scheduled_real_policy.hub.posts == 0
    assert _work_items() == []


def test_admission_denied_mid_resolution_defers_without_creating_item(
    scheduled_real_policy: Scheduled, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Breaks if `_observe_runs` does not recheck `resolve_admission_in` inside
    # the commit transaction when `admission_mode` flips to `"deny"` mid-pass.
    team = _seed_enrolled_team(_agent_id(), ci_override=int(AutonomyLevel.GUIDED))
    assert team.ci_work_type_id is not None

    from curie_api import coworker_policy

    original_resolve = coworker_policy.resolve_admission
    flipped = False

    async def flip_to_deny(*args: Any, **kwargs: Any) -> Any:
        nonlocal flipped
        decision = await original_resolve(*args, **kwargs)
        if not flipped:
            flipped = True
            engine = create_async_engine(get_settings().database_url)
            try:
                async with engine.begin() as connection:
                    await connection.execute(
                        text(
                            "UPDATE curie.coworker_work_types"
                            " SET admission_mode = 'deny' WHERE id = :id"
                        ),
                        {"id": team.ci_work_type_id},
                    )
            finally:
                await engine.dispose()
        return decision

    monkeypatch.setattr(coworker_policy, "resolve_admission", flip_to_deny)

    run_id = next(_RUNS)
    scheduled_real_policy.runs.answer(run_id, (admission(run_id),))
    _pass()

    assert flipped
    [mode_row] = _sql(
        "SELECT admission_mode FROM curie.coworker_work_types WHERE id = :id",
        {"id": team.ci_work_type_id},
    )
    assert mode_row["admission_mode"] == "deny"
    assert _items() == []
    assert scheduled_real_policy.hub.posts == 0
    assert _work_items() == []
    occurrences = _occurrences()
    assert len(occurrences) == 1
    [occurrence] = occurrences
    assert occurrence["provider_event_id"] == str(run_id)
    [obs] = _observations()
    assert obs["wrapper_run_id"] == run_id and obs["outcome"] is None

    # Re-allowing resumes the unsettled observation on the next pass.
    _sql(
        "UPDATE curie.coworker_work_types SET admission_mode = 'allow' WHERE id = :id",
        {"id": team.ci_work_type_id},
    )
    _pass()
    [item] = _items()
    assert item["work_item_id"] is not None and item["terminal_reason"] is None
    assert [row["id"] for row in _occurrences()] == [occurrence["id"]]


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
    monkeypatch: pytest.MonkeyPatch,
    scenario: str,
    expected_terminal: str,
) -> None:
    agent_id = _agent_id()
    team = _seed_enrolled_team(agent_id, ci_override=int(AutonomyLevel.GUIDED))
    assert team.ci_work_type_id is not None

    # Pass 1 observes and writes the unadmitted item while allowed, pausing
    # before any tracker issue POST so `_drive` owns the refusal on pass 2.
    original_allocate = factory_scheduled_intake._allocate_issue

    async def pause_allocate(*_args: Any, **_kwargs: Any) -> int | None:
        return None

    monkeypatch.setattr(factory_scheduled_intake, "_allocate_issue", pause_allocate)
    run_id = next(_RUNS)
    scheduled_real_policy.runs.answer(run_id, (admission(run_id),))
    _pass()

    [pending] = _items()
    assert pending["issue_number"] is None
    assert pending["terminal_reason"] is None
    assert scheduled_real_policy.hub.posts == 0
    monkeypatch.setattr(factory_scheduled_intake, "_allocate_issue", original_allocate)

    if scenario == "override_off":
        _sql(
            "UPDATE curie.coworker_work_types SET autonomy_override = :lvl WHERE id = :id",
            {"lvl": int(AutonomyLevel.OFF), "id": team.ci_work_type_id},
        )
    elif scenario == "default_off":
        _sql(
            "UPDATE curie.coworker_work_types SET autonomy_override = NULL WHERE id = :id",
            {"id": team.ci_work_type_id},
        )
        _sql(
            "UPDATE curie.coworker_teams SET default_autonomy_level = :lvl WHERE id = :id",
            {"lvl": int(AutonomyLevel.OFF), "id": team.id},
        )
    elif scenario == "admission_denied":
        _sql(
            "UPDATE curie.coworker_work_types SET admission_mode = 'deny' WHERE id = :id",
            {"id": team.ci_work_type_id},
        )
    elif scenario == "trigger_disabled":
        _sql(
            "UPDATE curie.coworker_work_type_triggers SET enabled = false WHERE work_type_id = :id",
            {"id": team.ci_work_type_id},
        )
    else:
        _sql(
            "DELETE FROM curie.coworker_team_members WHERE agent_id = :agent",
            {"agent": agent_id},
        )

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


def _apply_admission_refusal_state(team: SeededTeam, reason: str) -> None:
    assert team.ci_work_type_id is not None
    if reason == "policy_off":
        _sql(
            "UPDATE curie.coworker_work_types SET autonomy_override = :lvl WHERE id = :id",
            {"lvl": int(AutonomyLevel.OFF), "id": team.ci_work_type_id},
        )
    elif reason == "admission_denied":
        _sql(
            "UPDATE curie.coworker_work_types SET admission_mode = 'deny' WHERE id = :id",
            {"id": team.ci_work_type_id},
        )
    elif reason == "trigger_unmatched":
        _sql(
            "UPDATE curie.coworker_work_type_triggers SET enabled = false WHERE work_type_id = :id",
            {"id": team.ci_work_type_id},
        )
    else:
        raise ValueError(f"unsupported refusal state {reason!r}")


def test_admit_work_item_passes_ci_workflow_admission_signal(
    scheduled_real_policy: Scheduled, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Supervised (level 1) admits under ADR 0307 and stamps team and work type.
    team = _seed_enrolled_team(_agent_id(), default_level=int(AutonomyLevel.SUPERVISED))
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
    [work_item] = _work_items()
    assert work_item["id"] == item["work_item_id"]
    assert work_item["team_id"] == team.id
    assert work_item["work_type_id"] == team.ci_work_type_id
    assert work_item["work_type_source"] == "admitted"
    assert work_item["autonomy_level_at_intake"] == int(AutonomyLevel.SUPERVISED)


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
    code: str,
    expected_terminal: str,
    expected_marker: str,
) -> None:
    team = _seed_enrolled_team(_agent_id())
    resume = _stop_admission(monkeypatch)
    run_id = next(_RUNS)
    scheduled_real_policy.runs.answer(run_id, (admission(run_id),))
    _pass()

    [linked] = _items()
    number = linked["issue_number"]
    assert number is not None and linked["work_item_id"] is None
    assert scheduled_real_policy.github.issues[number].state == "open"
    resume()

    _apply_admission_refusal_state(team, code)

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


@pytest.mark.parametrize(
    ("code", "expected_terminal"),
    [
        ("policy_off", "policy_off"),
        ("admission_denied", "admission_denied"),
        ("trigger_unmatched", "admission_denied"),
    ],
)
def test_admit_work_item_refusal_survives_crash_between_close_and_end(
    scheduled_real_policy: Scheduled,
    monkeypatch: pytest.MonkeyPatch,
    code: str,
    expected_terminal: str,
) -> None:
    # Breaks if `_admit_work_item` unconditionally settles a closed issue as
    # `tracker_cancelled` instead of recognizing our app's refusal marker.
    team = _seed_enrolled_team(_agent_id())
    resume = _stop_admission(monkeypatch)
    run_id = next(_RUNS)
    scheduled_real_policy.runs.answer(run_id, (admission(run_id),))
    _pass()

    [linked] = _items()
    number = linked["issue_number"]
    assert number is not None and linked["work_item_id"] is None
    resume()

    _apply_admission_refusal_state(team, code)
    original_end = factory_scheduled_intake._end

    async def crash_after_close(*_args: Any, **_kwargs: Any) -> bool:
        raise RuntimeError("database write failed after close_issue")

    monkeypatch.setattr(factory_scheduled_intake, "_end", crash_after_close)

    # Pass 2 closes the issue with our marked comment, then fails before `_end`.
    _pass()
    assert scheduled_real_policy.github.issues[number].state == "closed"
    [after_crash] = _items()
    assert after_crash["terminal_reason"] is None
    assert after_crash["work_item_id"] is None

    # Pass 3 recovers with DB healthy; even if policy is re-enabled, the closed
    # issue must settle with the refusal reason, never `tracker_cancelled`.
    monkeypatch.setattr(factory_scheduled_intake, "_end", original_end)
    assert team.ci_work_type_id is not None
    _sql(
        "UPDATE curie.coworker_work_types"
        " SET autonomy_override = :lvl, admission_mode = 'allow' WHERE id = :id",
        {"lvl": int(AutonomyLevel.GUIDED), "id": team.ci_work_type_id},
    )
    _sql(
        "UPDATE curie.coworker_work_type_triggers SET enabled = true WHERE work_type_id = :id",
        {"id": team.ci_work_type_id},
    )
    _pass()

    [ended] = _items()
    assert ended["terminal_reason"] == expected_terminal
    assert ended["terminal_at"] is not None and ended["settled_at"] is not None
    assert ended["work_item_id"] is None
    assert _work_items() == []


def test_closed_issue_with_human_spoofed_refusal_marker_settles_tracker_cancelled(
    scheduled_real_policy: Scheduled, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Negative control: a non-app comment carrying our refusal marker must not
    # disguise a human closure as `policy_off`.
    _seed_enrolled_team(_agent_id())
    resume = _stop_admission(monkeypatch)
    run_id = next(_RUNS)
    scheduled_real_policy.runs.answer(run_id, (admission(run_id),))
    _pass()

    [linked] = _items()
    number = linked["issue_number"]
    assert number is not None
    resume()

    scheduled_real_policy.github.add_issue_comment(
        number, 991234, "closing manually\n\n<!-- curie-scheduled-policy-off -->\n"
    )
    scheduled_real_policy.github.close_issue(number)

    _pass()
    [ended] = _items()
    assert ended["terminal_reason"] == "tracker_cancelled"
    assert ended["work_item_id"] is None
    assert _work_items() == []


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

    observed: list[Any] = []
    original_admit = workitem_dispatch.admit

    async def spy_admit(session: Any, facts: Any) -> Any:
        result = await original_admit(session, facts)
        observed.append(result)
        return result

    monkeypatch.setattr(workitem_dispatch, "admit", spy_admit)

    # Real `workitem_dispatch.admit` returns `repository_not_allowed` (a
    # non-admission conflict) when `poll_scheduled` runs directly; the spy
    # proves `admit` actually executed and returned that conflict.
    monkeypatch.setenv("GITHUB_REPO_ALLOWLIST", json.dumps(["acme-corp/other-repo"]))
    get_settings.cache_clear()

    async def drive_scheduled() -> None:
        settings = get_settings()
        api = factory_tracker(forges_registry(settings)).config.api_url.rstrip("/")
        engine = create_async_engine(settings.database_url)
        try:
            sessions = async_sessionmaker(engine, expire_on_commit=False)
            async with httpx.AsyncClient() as http:
                await factory_scheduled_intake.poll_scheduled(
                    sessions,
                    settings,
                    http,
                    repo=REPO,
                    api=api,
                    token="installation-token",
                    installation_id=INSTALLATION_ID,
                    repository={"id": REPO_ID, "full_name": REPO, "default_branch": "main"},
                )
        finally:
            await engine.dispose()

    asyncio.run(drive_scheduled())

    assert observed == [workitem_dispatch.DispatchConflict(code="repository_not_allowed")]
    [still_open] = _items()
    assert still_open["terminal_reason"] is None
    assert still_open["work_item_id"] is None
    assert scheduled_real_policy.github.issues[number].state == "open"
    assert _work_items() == []


def test_observe_runs_and_apply_decision_always_do_not_deadlock(
    scheduled_real_policy: Scheduled,
) -> None:
    # Breaks if `factory_decisions.apply_decision("always")` locks
    # `coworker_teams FOR UPDATE` before `governed.recheck` locks
    # `factory_scheduled_items FOR UPDATE`: while `_observe_runs` holds the
    # scheduled item lock and asks for `coworker_teams FOR SHARE`, the two
    # transactions deadlock (40P01) on the opposite order.
    from curie_api import coworker_policy, factory_decisions
    from curie_api.factory_autonomy_store import PostgresPolicySettings

    agent_id = _agent_id()
    _seed_enrolled_team(agent_id, ci_override=int(AutonomyLevel.GUIDED))
    first_run = next(_RUNS)
    scheduled_real_policy.runs.answer(first_run, (admission(first_run),))
    _pass()

    [item] = _items()
    work_item_id = item["work_item_id"]
    assert work_item_id is not None

    async def go() -> factory_decisions.ApplyOutcome:
        engine = create_async_engine(get_settings().database_url)
        maker = async_sessionmaker(engine, expire_on_commit=False)
        governed = factory_decisions.ScheduledGovernedWorkItems()
        try:
            async with maker.begin() as session:
                governed_item = await governed.lookup(session, work_item_id)
                assert governed_item is not None
                effective = await PostgresPolicySettings(maker).resolve_in(
                    session, agent_id, _workflow()
                )
                proposed = await factory_decisions.propose_scope(
                    session,
                    request_id=item["request_id"],
                    item=governed_item,
                    classification=factory_decisions.ScopeClassification(
                        category="shared_contract",
                        required_level=AutonomyLevel.AUTONOMOUS,
                        evidence=("services/api/contract.py: shared service contract",),
                    ),
                    effective=effective,
                    patch=(
                        b"diff --git a/services/api/contract.py b/services/api/contract.py\n"
                        b"index 1111111..2222222 100644\n"
                        b"--- a/services/api/contract.py\n"
                        b"+++ b/services/api/contract.py\n"
                        b"@@ -1 +1 @@\n"
                        b"-old\n"
                        b"+new\n"
                    ),
                    base_sha=HEAD,
                )
                assert isinstance(proposed, factory_decisions.DecisionPending)
                decision_view = proposed.view
                assert "always" in decision_view.offered

            observer_locked_item = asyncio.Event()
            second_run = next(_RUNS)
            newer = admission(second_run)

            async def run_observer() -> None:
                async with maker() as session:
                    holder_pid = await session.scalar(text("SELECT pg_backend_pid()"))
                    assert isinstance(holder_pid, int)
                    await session.scalar(
                        text("SELECT id FROM curie.agents WHERE id = :a FOR KEY SHARE"),
                        {"a": agent_id},
                    )
                    await factory_scheduled_intake.ScheduledItems.lock(session, [newer])
                    observer_locked_item.set()
                    deadline = time.monotonic() + 10.0
                    while time.monotonic() < deadline:
                        async with engine.connect() as probe:
                            waiting = int(
                                await probe.scalar(
                                    text(
                                        "SELECT count(*) FROM pg_stat_activity"
                                        " WHERE datname = current_database()"
                                        " AND pid <> :pid"
                                        " AND wait_event_type = 'Lock'"
                                        " AND state = 'active'"
                                    ),
                                    {"pid": holder_pid},
                                )
                                or 0
                            )
                        if waiting:
                            break
                    assert waiting >= 1, "apply_decision did not wait on scheduled item lock"
                    current = await PostgresPolicySettings(maker).resolve_in(
                        session, agent_id, _workflow()
                    )
                    in_decision = await coworker_policy.resolve_admission_in(
                        session, agent_id, _expected_signal()
                    )
                    assert isinstance(in_decision, coworker_policy.AdmissionGranted)
                    admit = factory_scheduled_intake.ScheduledItems(
                        maker,
                        agent_id=agent_id,
                        binding_id=item["binding_id"],
                        policy=current,
                        wrapper_created_at=datetime.now(UTC),
                    )
                    await admit.write(session, newer)
                    await session.commit()

            async def run_apply() -> factory_decisions.ApplyOutcome:
                await observer_locked_item.wait()
                return await factory_decisions.apply_decision(
                    maker,
                    factory_decisions.Decision(
                        work_item_id=work_item_id,
                        question_id=decision_view.id,
                        question_version=decision_view.question_version,
                        choice="always",
                        displayed_level=AutonomyLevel.AUTONOMOUS,
                        actor=_ACTOR,
                        receipt=factory_decisions.DecisionReceipt(
                            surface="console", source_id="race-observe-vs-always"
                        ),
                    ),
                    governed=governed,
                )

            _obs, applied = await asyncio.gather(run_observer(), run_apply())
            return applied
        finally:
            await engine.dispose()

    applied = asyncio.run(go())
    assert isinstance(applied.result, factory_decisions.AlwaysAllowed), applied.result
    assert applied.result.policy_version == 2


def test_observe_runs_locks_scheduled_item_before_team_for_share(
    scheduled_real_policy: Scheduled, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Breaks if `_observe_runs` locks `coworker_teams FOR SHARE` before locking
    # existing `factory_scheduled_items` rows: a transaction holding the item
    # `FOR UPDATE` (matching `_admit_work_item`'s ADR 0307 order) then blocks
    # when acquiring `coworker_teams FOR UPDATE` (or deadlocks with a writer).
    team = _seed_enrolled_team(_agent_id())
    resume = _stop_admission(monkeypatch)
    first_run = next(_RUNS)
    scheduled_real_policy.runs.answer(first_run, (admission(first_run),))
    _pass()

    [item] = _items()
    assert item["issue_number"] is not None and item["work_item_id"] is None

    second_run = next(_RUNS)
    scheduled_real_policy.runs.answer(second_run, (admission(second_run),))

    async def go() -> int:
        engine = create_async_engine(get_settings().database_url)
        maker = async_sessionmaker(engine, expire_on_commit=False)
        try:
            async with httpx.AsyncClient() as http, maker() as holder:
                await holder.execute(
                    text(
                        "SELECT id FROM curie.factory_scheduled_items WHERE id = :item FOR UPDATE"
                    ),
                    {"item": item["id"]},
                )
                observing = asyncio.create_task(poll_once(maker, get_settings(), http))
                waiting = 0
                deadline = time.monotonic() + 20
                while time.monotonic() < deadline:
                    async with engine.connect() as probe:
                        waiting = int(
                            await probe.scalar(
                                text(
                                    "SELECT count(*) FROM pg_stat_activity"
                                    " WHERE wait_event_type = 'Lock'"
                                    " AND query ILIKE '%factory_scheduled_items%FOR UPDATE%'"
                                )
                            )
                            or 0
                        )
                    if waiting or observing.done():
                        break
                # While `_observe_runs` waits on the scheduled item row, it
                # must NOT already hold `coworker_teams FOR SHARE`, so acquiring
                # `coworker_teams FOR UPDATE` here succeeds immediately.
                await holder.execute(text("SET LOCAL lock_timeout = '1000ms'"))
                locked_team = await holder.scalar(
                    text("SELECT id FROM curie.coworker_teams WHERE id = :team FOR UPDATE"),
                    {"team": team.id},
                )
                assert locked_team == team.id
                await holder.commit()
                await observing
                return waiting
        finally:
            await engine.dispose()

    assert asyncio.run(go()) == 1, "observe path waited on scheduled item before locking team"
    resume()
    signals = _sql(
        "SELECT wrapper_run_id FROM curie.factory_scheduled_signals ORDER BY observed_at"
    )
    assert [row["wrapper_run_id"] for row in signals] == [first_run, second_run]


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


@pytest.mark.parametrize("tenant_b_mode", ["denied_team", "no_team"])
def test_two_tenants_settle_by_own_team_policy(
    scheduled_real_policy: Scheduled,
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    tenant_b_mode: str,
) -> None:
    # Breaks if scheduled admission resolves a team by workflow or slug without
    # scoping to the item's agent and tenant: Tenant A's team holds an enabled
    # `allow` trigger for Tenant B's exact repository and workflow, plus the
    # same team slug.
    agent_a = _agent_id()
    tenant_b = uuid.uuid4()
    agent_b: uuid.UUID | None = None
    binding_b: uuid.UUID | None = None
    item_b_id = uuid.uuid4()

    async def seed_tenants() -> tuple[uuid.UUID, uuid.UUID]:
        engine = create_async_engine(get_settings().database_url)
        try:
            sessions = async_sessionmaker(engine, expire_on_commit=False)
            async with sessions.begin() as session:
                session.add(Tenant(id=tenant_b, deployment_id=f"acme-beta-{tenant_b.hex[:8]}"))
            created_agent_b = await seed_agent(
                sessions,
                tenant_id=tenant_b,
                name=f"acme-beta-{tenant_b.hex[:8]}",
                channels=[("github", _REPO_B)],
            )
            team_a = await seed_team(
                sessions,
                tenant_id=DEFAULT_TENANT_ID,
                agent_ids=[agent_a],
                slug="shared-ci-team",
                default_level=int(AutonomyLevel.GUIDED),
            )
            await seed_work_type(
                sessions,
                team_a,
                slug="scheduled-ci-repair",
                triggers=(TriggerSpec("ci_workflow", _workflow(), enabled=True),),
                admission_mode="allow",
            )
            # Cross-tenant lure: Tenant A allows Tenant B's exact workflow.
            await seed_work_type(
                sessions,
                team_a,
                slug="cross-tenant-lure",
                triggers=(TriggerSpec("ci_workflow", _workflow_b(), enabled=True),),
                admission_mode="allow",
            )
            if tenant_b_mode == "denied_team":
                team_b = await seed_team(
                    sessions,
                    tenant_id=tenant_b,
                    agent_ids=[created_agent_b],
                    slug="shared-ci-team",
                    default_level=int(AutonomyLevel.GUIDED),
                )
                await seed_work_type(
                    sessions,
                    team_b,
                    slug="scheduled-ci-repair",
                    triggers=(TriggerSpec("ci_workflow", _workflow_b(), enabled=True),),
                    admission_mode="deny",
                )
            async with sessions.begin() as session:
                found_binding_b = await session.scalar(
                    text(
                        "SELECT id FROM curie.agent_channels"
                        " WHERE agent_id = :a AND kind = 'github' AND address = :r"
                    ),
                    {"a": created_agent_b, "r": _REPO_B},
                )
                assert isinstance(found_binding_b, uuid.UUID)
                # Pre-existing unadmitted item for Tenant B to exercise `_drive`
                # alongside `_observe_runs`.
                run_b_existing = next(_RUNS)
                await session.execute(
                    text(
                        "INSERT INTO curie.factory_scheduled_items ("
                        "id, code_host_kind, code_host_host, repository_project_id,"
                        " repository_path, work_item_key, generation, agent_id, binding_id,"
                        " request_id, policy_level, policy_version, policy_source,"
                        " wrapper_workflow_id, wrapper_run_id, wrapper_attempt, cron,"
                        " target_ref, child_workflow_id, child_run_id, child_attempt,"
                        " job, assertion, head_sha, failed_at, failed_head_sha"
                        ") VALUES ("
                        ":id, 'github', 'github.com', :proj, :path, :wkey, 1, :agent, :binding,"
                        " :req, 2, 1, 'default', :wrapper, :wrun, 1, :cron, 'main', :child,"
                        " :crun, 1, :job, :assertion, :head, now(), :head)"
                    ),
                    {
                        "id": item_b_id,
                        "proj": str(_REPO_B_ID),
                        "path": _REPO_B,
                        "wkey": _key(ASSERTION),
                        "agent": created_agent_b,
                        "binding": found_binding_b,
                        "req": uuid.uuid4(),
                        "wrapper": WRAPPER,
                        "wrun": run_b_existing,
                        "cron": CRON,
                        "child": CHILD,
                        "crun": run_b_existing + 500000,
                        "job": JOB,
                        "assertion": ASSERTION,
                        "head": HEAD,
                    },
                )
            return created_agent_b, found_binding_b
        finally:
            await engine.dispose()

    try:
        agent_b, binding_b = asyncio.run(seed_tenants())
        assert binding_b is not None

        _reconfigure(
            monkeypatch,
            tmp_path,
            bindings=[
                github_repository_binding(
                    repo=REPO, repo_id=REPO_ID, bases=["main", "next"], default_base="main"
                ),
                github_repository_binding(
                    repo=_REPO_B, repo_id=_REPO_B_ID, bases=["main", "next"], default_base="main"
                ),
            ],
        )
        monkeypatch.setenv(
            "FACTORY_SCHEDULED_SOURCES",
            json.dumps(
                [
                    {
                        "repository": REPO,
                        "repository_id": REPO_ID,
                        "wrapper_workflow_id": WRAPPER,
                        "cron": CRON,
                        "target_ref": "main",
                        "child_workflow_id": CHILD,
                        "job": JOB,
                        "test_step": STEP,
                    },
                    {
                        "repository": _REPO_B,
                        "repository_id": _REPO_B_ID,
                        "wrapper_workflow_id": WRAPPER,
                        "cron": CRON,
                        "target_ref": "main",
                        "child_workflow_id": CHILD,
                        "job": JOB,
                        "test_step": STEP,
                    },
                ]
            ),
        )
        get_settings.cache_clear()

        runs_a = FakeRuns()
        runs_b = FakeRuns()
        list_calls: dict[str, int] = {str(REPO_ID): 0, str(_REPO_B_ID): 0}

        def _wrap_list(target: FakeRuns, project_id: str) -> None:
            orig = target.completed_schedule_runs

            async def counted(source: ScheduledSource, *, since: datetime) -> list[int]:
                list_calls[project_id] += 1
                return await orig(source, since=since)

            monkeypatch.setattr(target, "completed_schedule_runs", counted)

        _wrap_list(runs_a, str(REPO_ID))
        _wrap_list(runs_b, str(_REPO_B_ID))

        run_a = next(_RUNS)
        runs_a.answer(run_a, (admission(run_a),))
        run_b = next(_RUNS)
        runs_b.answer(
            run_b,
            (
                ScheduledAdmission(
                    repository=_repo_b(),
                    wrapper=WrapperRun(WRAPPER, run_b, 1, CRON),
                    target_ref="main",
                    child=ChildRun(CHILD, run_b + 500000, 1),
                    head_sha=HEAD,
                    failing_test=FailingTest(JOB, ASSERTION),
                    work_item_key=_key(ASSERTION),
                ),
            ),
        )

        monkeypatch.setattr(
            factory_scheduled_intake,
            "scheduled_runs",
            lambda *_a, repository, **_k: (
                runs_a if repository.project_id == str(REPO_ID) else runs_b
            ),
        )

        repo_b_posts = 0
        original_handle = scheduled_real_policy.github.handle

        def handle_both(request: httpx.Request) -> httpx.Response:
            nonlocal repo_b_posts
            if request.url.path == f"/repos/{_REPO_B}/issues" and request.method == "POST":
                repo_b_posts += 1
                return httpx.Response(
                    201,
                    json={
                        "number": 9000 + repo_b_posts,
                        "state": "open",
                        "title": "unexpected",
                        "body": "",
                        "labels": [],
                        "created_at": datetime.now(UTC).isoformat().replace("+00:00", "Z"),
                        "updated_at": datetime.now(UTC).isoformat().replace("+00:00", "Z"),
                    },
                )
            return original_handle(request)

        monkeypatch.setattr(scheduled_real_policy.github, "handle", handle_both)

        async def run_both_tenants() -> None:
            settings = get_settings()
            api = factory_tracker(forges_registry(settings)).config.api_url.rstrip("/")
            engine = create_async_engine(settings.database_url)
            try:
                sessions = async_sessionmaker(engine, expire_on_commit=False)
                async with httpx.AsyncClient() as http:
                    await factory_scheduled_intake.poll_scheduled(
                        sessions,
                        settings,
                        http,
                        repo=REPO,
                        api=api,
                        token="installation-token",
                        installation_id=INSTALLATION_ID,
                        repository={"id": REPO_ID, "full_name": REPO, "default_branch": "main"},
                    )
                    await factory_scheduled_intake.poll_scheduled(
                        sessions,
                        settings,
                        http,
                        repo=_REPO_B,
                        api=api,
                        token="installation-token",
                        installation_id=INSTALLATION_ID,
                        repository={
                            "id": _REPO_B_ID,
                            "full_name": _REPO_B,
                            "default_branch": "main",
                        },
                    )
            finally:
                await engine.dispose()

        asyncio.run(run_both_tenants())

        # Tenant A admitted via its own team.
        assert list_calls[str(REPO_ID)] == 1
        items_a = [row for row in _items() if row["agent_id"] == agent_a]
        assert len(items_a) == 1
        assert items_a[0]["issue_number"] is not None
        assert items_a[0]["work_item_id"] is not None
        assert items_a[0]["terminal_reason"] is None
        work_a = [row for row in _work_items() if row["agent_id"] == agent_a]
        assert len(work_a) == 1

        # Tenant B verifies its run and records the verified occurrence without
        # repair work, and never uses Tenant A's team.
        assert list_calls[str(_REPO_B_ID)] == 1
        assert runs_b.calls == [run_b]
        assert repo_b_posts == 0
        occurrences_b = [
            row for row in _occurrences() if row["resource_native_id"] == str(_REPO_B_ID)
        ]
        assert len(occurrences_b) == 1
        [occurrence_b] = occurrences_b
        assert occurrence_b["provider_event_id"] == str(run_b)
        assert occurrence_b["logical_work_key"] == _key(ASSERTION)
        obs_b = [row for row in _observations() if row["repository_project_id"] == str(_REPO_B_ID)]
        assert len(obs_b) == 1
        assert obs_b[0]["wrapper_run_id"] == run_b and obs_b[0]["outcome"] is None
        items_b = [row for row in _items() if row["agent_id"] == agent_b]
        assert len(items_b) == 1
        assert items_b[0]["id"] == item_b_id
        assert items_b[0]["issue_number"] is None
        assert items_b[0]["work_item_id"] is None
        assert items_b[0]["terminal_reason"] == "admission_denied"
        work_b = [row for row in _work_items() if row["agent_id"] == agent_b]
        assert work_b == []
    finally:
        _sql(
            "DELETE FROM curie.factory_scheduled_items WHERE repository_project_id = :proj",
            {"proj": str(_REPO_B_ID)},
        )
        _sql(
            "DELETE FROM curie.factory_scheduled_observations WHERE repository_project_id = :proj",
            {"proj": str(_REPO_B_ID)},
        )
        _sql(
            "DELETE FROM curie.signal_occurrences WHERE resource_native_id = :proj",
            {"proj": str(_REPO_B_ID)},
        )
        if agent_b is not None:
            _sql("DELETE FROM curie.work_items WHERE agent_id = :a", {"a": agent_b})
            _sql("DELETE FROM curie.coworker_teams WHERE tenant_id = :t", {"t": tenant_b})
            _sql("DELETE FROM curie.agent_channels WHERE agent_id = :a", {"a": agent_b})
            _sql("DELETE FROM curie.agents WHERE id = :a", {"a": agent_b})
        _sql("DELETE FROM curie.tenants WHERE id = :t", {"t": tenant_b})


def test_team_admission_records_one_scheduled_failure_occurrence(scheduled: Scheduled) -> None:
    from test_scheduled_nightly_admission import _admitted_once, _occurrences

    item, work_item = _admitted_once(scheduled)

    [occurrence] = _occurrences()
    assert occurrence["provider_event_id"] == str(item["wrapper_run_id"])
    assert occurrence["logical_work_key"] == item["work_item_key"]
    assert occurrence["subject_native_id"] == item["work_item_key"]
    assert occurrence["state"] == "failed"
    assert work_item["work_type_source"] == "admitted"
    assert task_requests(work_item) == 1


def task_requests(work_item: dict[str, Any]) -> int:
    from test_scheduled_nightly_admission import _sql

    [row] = _sql(
        "SELECT count(*) AS requests FROM curie.execution_requests WHERE work_item_id = :id",
        {"id": work_item["id"]},
    )
    return int(row["requests"])
