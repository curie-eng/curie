"""A ticket labelled while model credit is known to be low waits (#4451, ADR 0308).

The tests drive the real poll pass, the reconciler and ``POST /github/webhook``
against Postgres. Only GitHub is a fixture. The observation rows have the shape
the worker's ``factory_credit`` loop writes.
"""

from __future__ import annotations

import asyncio
import json
import logging
import sys
import uuid
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import httpx
import pytest
from curie_api import factory_admission_hold
from curie_api.config import get_settings
from curie_api.models import AgentChannel, CoworkerWorkType, FactoryFactObservation
from curie_worker.config import WorkerConfig
from curie_worker.factory_credit import FactoryCreditLoop
from fastapi.testclient import TestClient
from sqlalchemy import select, update
from sqlalchemy.ext.asyncio import create_async_engine

sys.path.insert(0, str(Path(__file__).resolve().parent))

from forge_fakes.github import LABEL, REPO, _issue_event, _post  # noqa: E402
from test_factory_poll_intake import (  # noqa: E402, F401
    PollGitHub,
    _requests,
    _run_once,
    poll_factory,
    webhook_factory,
)
from test_github_factory_ingress import _rows  # noqa: E402

HELD = (
    "This ticket is waiting because the model account is low on credit. "
    "Please add credits. The run will start by itself after that."
)
HELD_WEBHOOK_ONLY = (
    "This ticket is waiting because the model account is low on credit. Please add credits and "
    "wait about 5 minutes. Then please remove the factory label from this ticket and add it back "
    "to start the run."
)
CLEARED = "This ticket is no longer waiting for model credit. The factory has accepted it."
MARKER = "<!-- curie-factory-admission-hold -->"

# The fixture replaces httpx.AsyncClient with its GitHub stand-in.
_HttpClient = httpx.AsyncClient

Factory = tuple[TestClient, PollGitHub]


def _observe(
    client: TestClient,
    state: str,
    reason: str | None = None,
    *,
    age: timedelta = timedelta(0),
) -> None:
    """Write the agent's one ``model_credit`` row as the worker's loop does."""

    async def write() -> None:
        async with client.app.state.sessionmaker() as session:
            agent_id = await session.scalar(
                select(AgentChannel.agent_id).where(AgentChannel.kind == "github")
            )
            assert agent_id is not None
            observed_at = datetime.now(UTC) - age
            await session.merge(
                FactoryFactObservation(
                    kind="model_credit",
                    agent_id=agent_id,
                    scope="",
                    item="",
                    subject_digest="sha256:" + "0" * 64,
                    state=state,
                    reason=reason,
                    observed_at=observed_at,
                    expires_at=observed_at + timedelta(seconds=900),
                )
            )
            await session.commit()

    client.portal.call(write)


def _hold_comments(github: PollGitHub, number: int) -> list[str]:
    return [
        comment["body"].replace(MARKER, "").strip()
        for comment in github.comments.values()
        if comment["issue_url"].endswith(f"/issues/{number}") and MARKER in comment["body"]
    ]


def _comment_writes(github: PollGitHub) -> list[httpx.Request]:
    return [
        call
        for call in github.calls
        if call.method in {"POST", "PATCH"} and MARKER in json.loads(call.content).get("body", "")
    ]


def _hold_keys() -> set[str]:
    keys: set[str] = set()
    for row in _rows("SELECT etags FROM curie.factory_poll_cursors"):
        keys.update(key for key in (row["etags"] or {}) if key.startswith("admission-hold:"))
    return keys


def test_a_ticket_labelled_on_low_credit_waits_and_starts_by_itself(
    poll_factory: Factory,  # noqa: F811
) -> None:
    client, github = poll_factory
    _observe(client, "insufficient")
    number = github.plant_issue()

    _run_once(github)
    _run_once(github)

    # Nothing was created, the label stays, and one comment was written once.
    assert _requests(number) == []
    assert github.issues[number].labeled
    assert _hold_comments(github, number) == [HELD]
    assert len(_comment_writes(github)) == 1

    _observe(client, "sufficient")
    _run_once(github)
    _run_once(github)

    assert [row["status"] for row in _requests(number)] == ["waiting"]
    assert _hold_comments(github, number) == [CLEARED]
    assert len(_comment_writes(github)) == 2
    assert _hold_keys() == set()


@pytest.mark.parametrize(
    ("state", "reason", "age"),
    [
        (None, None, timedelta(0)),
        ("unknown", "provider_unsupported", timedelta(0)),
        ("unknown", "unreadable", timedelta(0)),
        ("unknown", "credential_rejected", timedelta(0)),
        ("insufficient", None, timedelta(seconds=901)),
        ("sufficient", None, timedelta(0)),
    ],
    ids=["missing", "unsupported", "unreadable", "rejected", "stale", "sufficient"],
)
def test_only_a_current_insufficient_reading_holds(
    poll_factory: Factory,  # noqa: F811
    state: str | None,
    reason: str | None,
    age: timedelta,
) -> None:
    client, github = poll_factory
    if state is not None:
        _observe(client, state, reason, age=age)
    number = github.plant_issue()

    _run_once(github)

    assert len(_requests(number)) == 1
    assert _hold_comments(github, number) == []


def test_a_cached_listing_cannot_hide_a_waiting_ticket(
    poll_factory: Factory,  # noqa: F811
) -> None:
    """An ETag kept from a pass before the hold is dropped, so no 304 follows."""

    client, github = poll_factory
    _run_once(github)
    cached = github._etags["issues"]
    _observe(client, "insufficient")
    number = github.plant_issue()
    github._etags["issues"] = '"factory-issues-changed"'
    _run_once(github)
    assert _hold_comments(github, number) == [HELD]

    # The listing's first page answers with its earlier ETag again.
    github._etags["issues"] = cached
    _observe(client, "sufficient")
    _run_once(github)

    assert len(_requests(number)) == 1


def test_a_label_removed_while_waiting_starts_nothing(
    poll_factory: Factory,  # noqa: F811
) -> None:
    client, github = poll_factory
    _observe(client, "insufficient")
    number = github.plant_issue()
    _run_once(github)
    github.unlabel_issue(number)

    _observe(client, "sufficient")
    _run_once(github)

    assert _requests(number) == []


def _worker_starts(balance: float) -> None:
    """One new worker process: its credit loop reads the provider once on start.

    Shapes: https://openrouter.ai/docs/api-reference/credits/get-credits and
    ``cli/tests/openrouter_credit.rs``.
    """

    def provider(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/key"):
            return httpx.Response(200, json={"data": {"limit": None, "limit_remaining": None}})
        return httpx.Response(200, json={"data": {"total_credits": balance, "total_usage": 0}})

    async def go() -> None:
        engine = create_async_engine(get_settings().database_url)
        client = _HttpClient(transport=httpx.MockTransport(provider))
        try:
            await FactoryCreditLoop(
                engine,
                WorkerConfig(
                    credentials="sk-or-" + "v1-PLACEHOLDER-test-key",
                    model_base_url="https://openrouter.ai/api",
                ),
                client=client,
                environ={},
            ).tick()
        finally:
            await client.aclose()
            await engine.dispose()

    asyncio.run(go())


def test_a_hold_survives_a_worker_restart_and_ends_on_the_new_reading(
    poll_factory: Factory,  # noqa: F811
) -> None:
    """Drives the worker's real loop: the hold lives in no process's memory."""

    _client, github = poll_factory
    number = github.plant_issue()
    _worker_starts(9.99)
    _run_once(github)
    assert _requests(number) == []

    _worker_starts(9.99)
    _run_once(github)
    assert _requests(number) == []
    assert _hold_comments(github, number) == [HELD]
    # The ticket never shows the amount.
    assert not any("9.99" in comment["body"] for comment in github.comments.values())

    _worker_starts(10)
    _run_once(github)
    assert len(_requests(number)) == 1
    assert _hold_comments(github, number) == [CLEARED]


def test_two_waiting_tickets_both_start(poll_factory: Factory) -> None:  # noqa: F811
    client, github = poll_factory
    _observe(client, "insufficient")
    numbers = [github.plant_issue(), github.plant_issue()]
    _run_once(github)
    assert [_requests(number) for number in numbers] == [[], []]
    assert [_hold_comments(github, number) for number in numbers] == [[HELD], [HELD]]

    _observe(client, "sufficient")
    _run_once(github)

    assert [len(_requests(number)) for number in numbers] == [1, 1]
    assert [_hold_comments(github, number) for number in numbers] == [[CLEARED], [CLEARED]]


def test_an_admitted_run_is_not_touched_by_low_credit(
    poll_factory: Factory,  # noqa: F811
) -> None:
    client, github = poll_factory
    number = github.plant_issue()
    _run_once(github)
    before = _requests(number)
    assert len(before) == 1

    _observe(client, "insufficient")
    github._etags["issues"] = '"factory-issues-changed"'
    _run_once(github)

    assert _requests(number) == before
    assert _hold_comments(github, number) == []


def test_a_failed_hold_comment_still_holds_and_is_written_later(
    poll_factory: Factory,  # noqa: F811
) -> None:
    client, github = poll_factory
    _observe(client, "insufficient")
    number = github.plant_issue()
    answer = github.handle
    refused: list[str] = []

    def refuse_post(request: httpx.Request) -> httpx.Response:
        if request.method == "POST" and request.url.path.endswith(f"/issues/{number}/comments"):
            refused.append(request.url.path)
            return httpx.Response(500, json={"message": "Unavailable fixture"})
        return answer(request)

    github.handle = refuse_post  # type: ignore[method-assign]
    _run_once(github)
    assert refused == [f"/repos/{REPO}/issues/{number}/comments"]
    assert _requests(number) == []
    assert _hold_comments(github, number) == []

    github.handle = answer  # type: ignore[method-assign]
    _run_once(github)

    assert _requests(number) == []
    assert _hold_comments(github, number) == [HELD]


@pytest.mark.parametrize("status", [500, 404])
def test_a_failed_clearing_edit_is_retried_and_does_not_block_the_run(
    poll_factory: Factory,  # noqa: F811
    status: int,
) -> None:
    client, github = poll_factory
    _observe(client, "insufficient")
    number = github.plant_issue()
    _run_once(github)
    (comment_id,) = [
        comment["id"] for comment in github.comments.values() if MARKER in comment["body"]
    ]
    edit = f"/repos/{REPO}/issues/comments/{comment_id}"
    github.failures[edit] = status

    _observe(client, "sufficient")
    _run_once(github)

    assert len(_requests(number)) == 1
    assert _hold_comments(github, number) == [HELD]
    assert _hold_keys() == {f"admission-hold:{number}"}

    del github.failures[edit]
    _run_once(github)

    assert _hold_comments(github, number) == [CLEARED]
    assert _hold_keys() == set()


def test_slow_clearing_edits_end_at_the_deadline_and_keep_their_keys(
    poll_factory: Factory,  # noqa: F811
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client, github = poll_factory
    _observe(client, "insufficient")
    # More tickets than edits that run at once, so some are cancelled in the queue.
    numbers = [github.plant_issue() for _ in range(factory_admission_hold.CLEAR_CONCURRENCY + 1)]
    _run_once(github)
    clear = factory_admission_hold._clear

    async def never(*_args: Any) -> None:
        await asyncio.Event().wait()

    monkeypatch.setattr(factory_admission_hold, "_clear", never)
    monkeypatch.setattr(factory_admission_hold, "CLEAR_DEADLINE_SECONDS", 0.05)
    _observe(client, "sufficient")
    _run_once(github)

    assert [len(_requests(number)) for number in numbers] == [1] * len(numbers)
    assert _hold_keys() == {f"admission-hold:{number}" for number in numbers}

    monkeypatch.setattr(factory_admission_hold, "_clear", clear)
    monkeypatch.setattr(factory_admission_hold, "CLEAR_DEADLINE_SECONDS", 15.0)
    _run_once(github)

    assert _hold_keys() == set()


def test_policy_refusal_comes_before_the_credit_hold(
    poll_factory: Factory,  # noqa: F811
    caplog: pytest.LogCaptureFixture,
) -> None:
    """ADR 0308 decision 6: a ticket policy refuses never reaches the check."""

    client, github = poll_factory
    # An admitted ticket creates the agent's default team, then policy denies it.
    _observe(client, "sufficient")
    github.plant_issue()
    _run_once(github)

    async def deny() -> None:
        async with client.app.state.sessionmaker() as session:
            await session.execute(update(CoworkerWorkType).values(admission_mode="deny"))
            await session.commit()

    client.portal.call(deny)
    _observe(client, "insufficient")
    number = github.plant_issue()
    github._etags["issues"] = '"factory-issues-changed"'
    caplog.set_level(logging.INFO, logger="curie_api.github_factory")

    _run_once(github)

    refusals = [r.getMessage() for r in caplog.records if f"issue={number}" in r.getMessage()]
    assert len(refusals) == 1
    assert "refused reason=admission_denied" in refusals[0]
    assert _requests(number) == []
    assert _hold_comments(github, number) == []


def test_a_held_webhook_delivery_is_recovered_by_the_label_reconciler(
    webhook_factory: Factory,  # noqa: F811
    caplog: pytest.LogCaptureFixture,
) -> None:
    client, github = webhook_factory
    _observe(client, "insufficient")
    number = github.plant_issue(age=timedelta(minutes=30))
    delivery = str(uuid.uuid4())
    caplog.set_level(logging.INFO, logger="curie_api.github_factory")

    response = _post(
        client,
        "issues",
        _issue_event("labeled", number, label={"name": LABEL}),
        delivery=delivery,
    )

    assert response.status_code == 503
    assert response.json()["detail"] == {"code": "admission_held"}
    receipts = _rows(
        "SELECT status, reason FROM curie.github_review_deliveries WHERE delivery_id = :id",
        {"id": uuid.UUID(delivery)},
    )
    assert [dict(row) for row in receipts] == [
        {"status": "retryable", "reason": "admission_held"}
    ]
    assert _requests(number) == []
    assert _hold_comments(github, number) == [HELD]
    held = [r.getMessage() for r in caplog.records if "admission held" in r.getMessage()]
    assert len(held) == 1
    assert "reason=env_model_credit" in held[0]
    assert f"issue={number}" in held[0]

    _run_once(github)
    assert _requests(number) == []
    assert len(_comment_writes(github)) == 1

    _observe(client, "sufficient")
    _run_once(github)

    assert len(_requests(number)) == 1
    assert _hold_comments(github, number) == [CLEARED]


def test_a_held_webhook_delivery_without_a_label_pass_says_how_to_start_it(
    webhook_factory: Factory,  # noqa: F811
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client, github = webhook_factory
    monkeypatch.setenv("FACTORY_RECONCILE_INTERVAL_S", "0")
    get_settings.cache_clear()
    _observe(client, "insufficient")
    number = github.plant_issue(age=timedelta(minutes=30))
    labeled = _issue_event("labeled", number, label={"name": LABEL})
    assert _post(client, "issues", labeled, delivery=str(uuid.uuid4())).status_code == 503
    assert _hold_comments(github, number) == [HELD_WEBHOOK_ONLY]

    # No pass looks at the ticket again, so credit alone starts nothing.
    _observe(client, "sufficient")
    _run_once(github)
    assert _requests(number) == []

    planted = github.issues[number]
    planted.event_id, planted.labeled_at = 840000 + number, datetime.now(UTC)
    response = _post(client, "issues", labeled, delivery=str(uuid.uuid4()))

    assert response.status_code == 200, response.text
    assert len(_requests(number)) == 1
    assert _hold_comments(github, number) == [CLEARED]
    assert _hold_keys() == set()


def test_a_personal_plan_run_is_not_held_by_the_shared_credential(
    poll_factory: Factory,  # noqa: F811
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The observed credential is not the one a personal run spends."""

    from curie_api import workitem_dispatch
    from curie_api.workitem_dispatch import Admission

    client, _github = poll_factory
    _observe(client, "insufficient")

    async def low(mode: str) -> bool:
        async with client.app.state.sessionmaker() as session:
            agent_id = await session.scalar(
                select(AgentChannel.agent_id).where(AgentChannel.kind == "github")
            )
            facts: Any = Admission(
                agent_id=agent_id,
                kind="github",
                address=REPO,
                reply_conversation_id="1",
                issue=None,  # type: ignore[arg-type]
                repository=None,  # type: ignore[arg-type]
                code_host_installation_id=None,
                objective="x",
                requester="x",
                request_id=uuid.uuid4(),
                model_auth_mode=mode,  # type: ignore[arg-type]
                hold_on_low_credit=True,
            )
            return await workitem_dispatch._low_model_credit(session, facts)

    assert get_settings().factory_model_auth_mode == "service"
    assert client.portal.call(low, "service") is True
    assert client.portal.call(low, "personal") is False
