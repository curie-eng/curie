"""The suspended turn behind a withdrawn approval ends once, with no grant (#6310).

The API publishes a platform-authored ``[approval withdrawn]`` resume on the
shared ``approval-<id>-resolved`` event once the withdrawal commits (or once
the resume reconciler retries a wake a restart lost). Here the worker side runs
against real Valkey and Postgres: the kernel finishes that resume once without
escalating, its done-marker absorbs a redelivery, the binding reads the
withdrawn decision but no grant, and the card reference retention settles.
No reply wire 1.6 status notification is configured.
"""

from __future__ import annotations

import asyncio
import os
import uuid
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any

import pytest
from aci_protocol import Final, QueuedTurn, SessionStatus
from curie_api.resumequeue import ResumeQueue, build_withdrawal_resume_turn, resume_event_id
from curie_api.resumereconciler import ResumeReconciler
from curie_test_support.postgres import pg_connect_or_skip
from curie_worker.approval_cards import DEFAULT_CARD_TTL_S, ApprovalCardStore
from curie_worker.approvals import SettledApproval
from curie_worker.binding import BindingResolver
from curie_worker.config import WorkerConfig
from redis.asyncio import Redis
from sqlalchemy import text
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

# ruff: noqa: F811 (the shared harness fixture is imported and then requested)
from apps.worker.tests.binding import test_approval_grant as grants
from apps.worker.tests.kernel.conftest import make_harness  # noqa: F401
from apps.worker.tests.kernel.test_approval_lifecycle import (
    RecordingApprovals,
    RecordingReader,
    _pause_awaiting_approval,
    _resume_turn,
)

_WITHDRAWN = SettledApproval(status="withdrawn", resolved_by=None, resolution_note=None)


def _withdrawal_text() -> str:
    """The exact text the API's builder writes, so the two cannot drift apart."""
    row: Any = SimpleNamespace(
        id=uuid.uuid4(), summary="Refund order 42", conversation_id="th",
        reply_kind="slack", reply_channel="C1", reply_placeholder="p-1",
        reply_endpoint=None, reply_adapter=None, reply_identity=None,
    )
    turn: QueuedTurn = build_withdrawal_resume_turn(row)
    assert turn.author == "system"
    return turn.text


def test_the_withdrawal_resume_ends_the_turn_once_without_escalation(make_harness: Any) -> None:
    async def go() -> None:
        reader = RecordingReader(_WITHDRAWN)
        thread = "th-withdrawn"
        async with make_harness(approvals=RecordingApprovals(), approval_reader=reader) as h:
            await _pause_awaiting_approval(h, thread)
            h.runner.default_script = [
                Final(text="Acknowledged the withdrawal.", status=SessionStatus.DONE),
            ]
            resume = _resume_turn(
                _withdrawal_text(), thread=thread, approval_id="appr-1", author="system",
            )
            # The API commits the withdrawn row before it publishes the wake.
            reader.resolve("appr-1")

            await h.kernel.process_event(resume)

            outcomes = [completion.outcome for completion in h.sink.completions]
            assert "escalated" not in outcomes
            assert outcomes == ["awaiting-approval", "delivered"], outcomes
            assert h.sink.last_text == "Acknowledged the withdrawal."
            assert h.runner.opened.count(resume.text) == 1
            assert await h.kernel._markers.is_terminal(resume.event_id)

            # The copy a restarted API re-appends (same event id) runs nothing.
            await h.kernel.process_event(resume.model_copy())
            assert [c.outcome for c in h.sink.completions] == outcomes
            assert h.runner.opened.count(resume.text) == 1
            # The posted card settles in its withdrawn form: buttons gone, no resolver.
            assert len(h.sink.card_updates) == 1
            _channel, _ts, message, _endpoint, settled = h.sink.card_updates[0]
            assert message.text == "Refund order 42"
            assert settled is not None
            assert (settled.decision, settled.resolver, settled.note) == ("withdrawn", None, None)
            assert not await h.async_redis.exists(h.config.approval_card_key("appr-1"))

    asyncio.run(go())


def test_a_wake_owed_past_the_done_marker_retention_is_settled_not_replayed(
    make_harness: Any,
) -> None:
    """The wake ran, lost its ``resumed_at`` mark, and the API came back after a day.

    By then the worker's done marker (``idempotency_ttl_s``) is gone, so a
    replayed copy would run the turn a second time. The production reconciler
    pass settles that owed row instead of appending it, and the kernel, fed
    every copy for this event that pass published, opens no second turn.
    """

    async def go() -> None:
        engine = create_async_engine(os.environ.get("TEST_DATABASE_URL", grants._DB_URL))
        try:
            await pg_connect_or_skip(engine)
            agent_id, approval_id = uuid.uuid4(), uuid.uuid4()
            await grants._seed_agent(engine, agent_id)
            await grants._seed_approval(
                engine, approval_id=approval_id, status="withdrawn",
                summary="Refund order 42", agent_id=agent_id,
            )
            async with engine.begin() as conn:
                await conn.execute(
                    text(
                        f"UPDATE {grants._SCHEMA}.approvals SET resolved_at = :at, "
                        "resumed_at = NULL WHERE id = :id"
                    ),
                    {"at": datetime.now(UTC).replace(tzinfo=None) - timedelta(days=2),
                     "id": approval_id},
                )
            try:
                reader = RecordingReader(_WITHDRAWN)
                reader.resolve(str(approval_id))
                async with make_harness(
                    approvals=RecordingApprovals(), approval_reader=reader,
                ) as h:
                    h.runner.default_script = [
                        Final(text="Acknowledged the withdrawal.", status=SessionStatus.DONE),
                    ]
                    first = _resume_turn(
                        _withdrawal_text(), thread=f"th-{approval_id.hex[:8]}",
                        approval_id=str(approval_id), author="system",
                    )
                    await h.kernel.process_event(first)
                    opened = len(h.runner.opened)
                    completions = len(h.sink.completions)
                    assert opened == 1 and await h.kernel._markers.is_terminal(first.event_id)

                    # A day later the worker's records that the turn ran have expired.
                    async for key in h.async_redis.scan_iter(match=f"*{first.event_id}*"):
                        await h.async_redis.delete(key)
                    assert not await h.kernel._markers.is_terminal(first.event_id)

                    stream = f"{h.config.key_prefix}:withdrawal-replay"
                    reconciler = ResumeReconciler(
                        async_sessionmaker(engine, expire_on_commit=False),
                        ResumeQueue(h.async_redis, stream=stream),
                        interval_seconds=1, grace_seconds=0, batch_limit=1000,
                    )
                    await reconciler.reconcile_once()
                    for _entry, fields in await h.async_redis.xrange(stream):
                        turn = QueuedTurn.model_validate_json(fields["payload"])
                        if turn.event_id == first.event_id:
                            await h.kernel.process_event(turn)
                    await h.async_redis.delete(stream)

                    assert len(h.runner.opened) == opened
                    assert len(h.sink.completions) == completions
                async with engine.connect() as conn:
                    resumed = await conn.scalar(
                        text(f"SELECT resumed_at FROM {grants._SCHEMA}.approvals WHERE id = :id"),
                        {"id": approval_id},
                    )
                assert resumed is not None
            finally:
                await grants._cleanup_agents(engine, [agent_id])
        finally:
            await engine.dispose()

    asyncio.run(go())


def test_the_reconciler_settles_before_the_worker_forgets_a_finished_turn() -> None:
    """#6310: the API's owed-wake horizon never outlives the worker's done marker."""
    from curie_api.config import Settings

    worker_marker_ttl = WorkerConfig.model_fields["idempotency_ttl_s"].default
    api_horizon = Settings.model_fields["resume_reconciler_max_age_seconds"].default
    assert api_horizon <= worker_marker_ttl


def test_a_withdrawn_reference_settles_its_retention_window(
    sync_redis: Any, names: dict[str, str],
) -> None:
    async def go() -> None:
        kwargs = sync_redis.connection_pool.connection_kwargs
        redis = Redis(**{key: kwargs[key] for key in ("host", "port", "password", "db")})
        config = WorkerConfig(
            key_prefix=names["prefix"], approval_pending_retention_enabled=True,
        )
        store = ApprovalCardStore(redis, config)
        try:
            await store.remember(
                "acme-withdrawn", channel="C0EXAMPLE1", ts="123.1", summary="Approve work",
                endpoint=None, kind="slack",
            )
            key = config.approval_card_key("acme-withdrawn")
            assert await redis.pttl(key) == -1

            class Reader:
                async def get(self, approval_id: str) -> SettledApproval:
                    return SettledApproval("withdrawn", None, None, datetime.now(UTC))

            await store.reconcile_pending(Reader())

            assert 0 < await redis.ttl(key) <= DEFAULT_CARD_TTL_S
            assert await redis.scard(config.approval_references_pending_key()) == 0
        finally:
            await redis.aclose()

    asyncio.run(go())


@pytest.mark.parametrize(
    ("method", "expected"),
    [
        ("approval_decision", "withdrawn"),
        ("approval_grant_tool", None),
        ("approval_grant_arguments", None),
        ("approval_resumed_kind", None),
    ],
)
def test_the_binding_reads_the_withdrawn_decision_and_no_grant(
    method: str, expected: str | None,
) -> None:
    async def go() -> None:
        engine = create_async_engine(
            os.environ.get("TEST_DATABASE_URL", grants._DB_URL)
        )
        try:
            await pg_connect_or_skip(engine)
            agent_id, approval_id = uuid.uuid4(), uuid.uuid4()
            await grants._seed_agent(engine, agent_id)
            await grants._seed_approval(
                engine, approval_id=approval_id, status="withdrawn",
                summary="Approve the synthetic access change", agent_id=agent_id,
                gate_kind="permission", granted_tool="mcp__access__execute",
                granted_arguments={"account": "acct-example-1"},
            )
            try:
                resolver = BindingResolver(engine, WorkerConfig(db_schema=grants._SCHEMA))
                event = resume_event_id(approval_id)
                assert await getattr(resolver, method)(event, agent_id) == expected
                assert await resolver.approval_grant_snapshot(event, agent_id) is None
            finally:
                await grants._cleanup_agents(engine, [agent_id])
        finally:
            await engine.dispose()

    asyncio.run(go())

