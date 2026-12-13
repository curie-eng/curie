"""Co-worker team admission checks, lock order, and settlement on scheduled CI intake (ADR 0307).

Drives real ``poll_once`` against a migrated disposable Postgres and the
in-process ``ScheduledHub`` GitHub stand-in. While ``coworker_policy`` and
``workitem_dispatch`` admission enforcement are implemented in parallel
packages, tests fake ``coworker_policy.resolve_admission``, the policy passed
to ``poll_scheduled``, and refusing ``workitem_dispatch.admit`` results.
"""

from __future__ import annotations

import asyncio
import sys
import time
import uuid
from pathlib import Path
from typing import Any

import httpx
import pytest
from curie_api import coworker_policy, factory_scheduled_intake, workitem_dispatch
from curie_api.config import get_settings
from curie_api.coworker_policy import (
    AdmissionGranted,
    AdmissionRefusalReason,
    AdmissionRefused,
    AdmissionSignal,
)
from curie_api.crud.channels import lock_agent_bindings
from curie_api.factory_autonomy import AutonomyLevel, BoundWorkflow
from curie_api.factory_poll_intake import poll_once
from curie_api.workitem_dispatch import AdmissionRefusalCode, DispatchConflict
from sqlalchemy import text
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

sys.path.insert(0, str(Path(__file__).resolve().parent))

from test_scheduled_nightly_admission import (  # noqa: E402
    _RUNS,
    WRAPPER,
    Scheduled,
    _backdate_post,
    _items,
    _pass,
    _repository,
    _stop_admission,
    _work_items,
    admission,
    poll_factory,
    scheduled,
)

__all__ = ["poll_factory", "scheduled"]


def _granted() -> AdmissionGranted:
    return AdmissionGranted(
        team_id=uuid.uuid4(),
        work_type_id=uuid.uuid4(),
        work_type_slug="scheduled-ci-repair",
        level=AutonomyLevel.GUIDED,
        source="default",
        policy_version=1,
    )


def _expected_signal() -> AdmissionSignal:
    return AdmissionSignal("ci_workflow", BoundWorkflow(_repository(), WRAPPER))


@pytest.mark.parametrize(
    ("reason", "expected_terminal"),
    [
        ("policy_off", "policy_off"),
        ("admission_denied", "admission_denied"),
        ("trigger_unmatched", "admission_denied"),
        ("no_team", "admission_denied"),
    ],
)
def test_drive_refusal_before_issue_allocation_settles_without_posting_issue(
    scheduled: Scheduled,
    monkeypatch: pytest.MonkeyPatch,
    reason: AdmissionRefusalReason,
    expected_terminal: str,
) -> None:
    seen: list[tuple[uuid.UUID, AdmissionSignal]] = []

    async def refuse(
        _sessions: Any, agent_id: uuid.UUID, signal: AdmissionSignal
    ) -> AdmissionRefused:
        seen.append((agent_id, signal))
        return AdmissionRefused(reason)

    monkeypatch.setattr(coworker_policy, "resolve_admission", refuse)
    run_id = next(_RUNS)
    scheduled.runs.answer(run_id, (admission(run_id),))
    _pass()

    [item] = _items()
    assert seen == [(item["agent_id"], _expected_signal())]
    assert item["issue_number"] is None
    assert item["work_item_id"] is None
    assert item["terminal_reason"] == expected_terminal
    assert item["terminal_at"] is not None and item["settled_at"] is not None
    assert scheduled.hub.posts == 0
    assert _work_items() == []

    # Liveness: settled item is never re-checked on subsequent passes.
    _pass()
    assert len(seen) == 1
    assert scheduled.hub.posts == 0


@pytest.mark.parametrize("unknown", ["timeout", "crash"])
@pytest.mark.parametrize(
    ("reason", "expected_terminal"),
    [
        ("policy_off", "policy_off"),
        ("admission_denied", "admission_denied"),
        ("trigger_unmatched", "admission_denied"),
        ("no_team", "admission_denied"),
    ],
)
def test_resumed_item_after_ambiguous_post_refused_closes_marker_and_sweeps_late_issue(
    scheduled: Scheduled,
    monkeypatch: pytest.MonkeyPatch,
    unknown: str,
    reason: AdmissionRefusalReason,
    expected_terminal: str,
) -> None:
    answer: AdmissionGranted | AdmissionRefused = _granted()

    async def resolve(
        _sessions: Any, _agent_id: uuid.UUID, _signal: AdmissionSignal
    ) -> AdmissionGranted | AdmissionRefused:
        return answer

    monkeypatch.setattr(coworker_policy, "resolve_admission", resolve)
    original_record = factory_scheduled_intake._record_posted
    if unknown == "timeout":
        scheduled.hub.post_modes = ["lands"]
    else:

        async def crash(*_args: Any) -> None:
            raise RuntimeError("process stopped after issue POST")

        monkeypatch.setattr(factory_scheduled_intake, "_record_posted", crash)

    run_id = next(_RUNS)
    scheduled.runs.answer(run_id, (admission(run_id),))
    _pass()

    [landed] = scheduled.hub.created
    assert scheduled.github.issues[landed].state == "open"
    [pending] = _items()
    assert pending["issue_number"] is None and pending["terminal_reason"] is None
    if unknown == "crash":
        monkeypatch.setattr(factory_scheduled_intake, "_record_posted", original_record)
        assert pending["issue_post_started_at"] is not None
        assert pending["issue_post_ambiguous_at"] is None

    # Refusal runs immediately on resume before the 10-minute deferral window.
    answer = AdmissionRefused(reason)
    _pass()

    [ended] = _items()
    assert scheduled.hub.posts == 1
    assert ended["issue_number"] is None
    assert ended["work_item_id"] is None
    assert ended["terminal_reason"] == expected_terminal
    assert ended["terminal_at"] is not None and ended["settled_at"] is not None
    assert ended["issue_post_ambiguous_at"] is not None
    assert ended["issue_post_started_at"] is None
    assert scheduled.github.issues[landed].state == "closed"
    assert _work_items() == []
    closing_comments = [
        c["body"]
        for c in scheduled.github.comments.values()
        if c["issue_url"].endswith(f"/{landed}")
    ]
    assert any(expected_terminal in body for body in closing_comments)

    # Late duplicate landing within 24 hours is still swept and closed.
    late = scheduled.hub.land("late", f"body\n<!-- curie-scheduled-item:{ended['id']} -->")
    _pass()
    assert scheduled.github.issues[late].state == "closed"
    _backdate_post(minutes=25 * 60)
    expired_late = scheduled.hub.land(
        "after-window", f"body\n<!-- curie-scheduled-item:{ended['id']} -->"
    )
    _pass()
    assert scheduled.github.issues[expired_late].state == "open"


def test_admit_work_item_passes_ci_workflow_admission_signal(
    scheduled: Scheduled, monkeypatch: pytest.MonkeyPatch
) -> None:
    captured: list[AdmissionSignal | None] = []
    original_admit = workitem_dispatch.admit

    async def spy_admit(session: Any, facts: Any) -> Any:
        captured.append(facts.admission_signal)
        return await original_admit(session, facts)

    monkeypatch.setattr(workitem_dispatch, "admit", spy_admit)
    run_id = next(_RUNS)
    scheduled.runs.answer(run_id, (admission(run_id),))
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
    scheduled: Scheduled,
    monkeypatch: pytest.MonkeyPatch,
    code: AdmissionRefusalCode,
    expected_terminal: str,
    expected_marker: str,
) -> None:
    resume = _stop_admission(monkeypatch)
    run_id = next(_RUNS)
    scheduled.runs.answer(run_id, (admission(run_id),))
    _pass()

    [linked] = _items()
    number = linked["issue_number"]
    assert number is not None and linked["work_item_id"] is None
    assert scheduled.github.issues[number].state == "open"
    resume()

    seen_signals: list[AdmissionSignal | None] = []

    async def refuse_admit(_session: Any, facts: Any) -> DispatchConflict:
        seen_signals.append(facts.admission_signal)
        return DispatchConflict(code=code)

    monkeypatch.setattr(workitem_dispatch, "admit", refuse_admit)

    # First attempt hits a transient close failure: item must stay open and retry.
    scheduled.hub.patch_failures = 1
    _pass()
    [retrying] = _items()
    assert retrying["terminal_reason"] is None
    assert retrying["work_item_id"] is None
    assert scheduled.github.issues[number].state == "open"

    # Second attempt closes cleanly and updates the marked comment in place.
    _pass()
    [ended] = _items()
    assert seen_signals == [_expected_signal(), _expected_signal()]
    assert ended["terminal_reason"] == expected_terminal
    assert ended["terminal_at"] is not None and ended["settled_at"] is not None
    assert ended["work_item_id"] is None
    assert _work_items() == []
    assert scheduled.github.issues[number].state == "closed"
    issue_comments = [
        c["body"]
        for c in scheduled.github.comments.values()
        if c["issue_url"].endswith(f"/{number}")
    ]
    assert len(issue_comments) == 1
    assert f"<!-- {expected_marker} -->" in issue_comments[0]


def test_admit_work_item_non_admission_conflict_does_not_end_item(
    scheduled: Scheduled, monkeypatch: pytest.MonkeyPatch
) -> None:
    resume = _stop_admission(monkeypatch)
    run_id = next(_RUNS)
    scheduled.runs.answer(run_id, (admission(run_id),))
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
    assert scheduled.github.issues[number].state == "open"
    assert _work_items() == []


def test_admit_work_item_locks_agent_for_key_share_before_item_and_bindings(
    scheduled: Scheduled, monkeypatch: pytest.MonkeyPatch
) -> None:
    resume = _stop_admission(monkeypatch)
    run_id = next(_RUNS)
    scheduled.runs.answer(run_id, (admission(run_id),))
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
