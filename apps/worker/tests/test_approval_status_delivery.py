"""Reply wire 1.6 approval status delivery from the API outbox (ADR 0309 decisions 3.4 and 4).

Each case commits a transition through the API's own ``enqueue_approval_status``
on the real migrated Postgres, then drives the worker's
``ApprovalStatusDeliveryLoop`` through the real ``HttpReplyAdapter`` to an
in-process adapter endpoint (``approval_status_fixtures``). What is asserted is
the body that left the process and the row the loop left behind.

Every identifier is a placeholder.
"""

from __future__ import annotations

import asyncio
import json
import sys
import uuid
from pathlib import Path

import pytest
from channel_protocol.reply import ReplyEvent, ReplyTarget, TurnCompleted
from curie_channel_gateway.reply_route import ReplyDestination
from curie_channel_gateway.reply_transport import MAX_ACK_BODY_BYTES, HttpReplyAdapter
from curie_worker.approval_status_delivery import (
    MAX_ATTEMPTS,
    ApprovalStatusDeliveryLoop,
    PostgresApprovalStatusStore,
)
from curie_worker.reply_sink import ObservedReplySink
from pydantic import TypeAdapter
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine

# importlib import mode does not add this test directory to sys.path.
sys.path.insert(0, str(Path(__file__).parent))

from approval_status_fixtures import (  # noqa: E402
    ADAPTER,
    ADAPTER_SECRET,
    STALLED_BODY,
    ConnectorSeed,
    ConnectorWriter,
    adapter_endpoint,
    connector_transition,
    database,
    drop_agent,
    make_due,
    outbox,
    seed_approval,
    seed_binding,
    seed_connector_approval,
    transition,
)

_EVENTS: TypeAdapter[ReplyEvent] = TypeAdapter(ReplyEvent)


def _loop(engine: AsyncEngine, adapter: HttpReplyAdapter) -> ApprovalStatusDeliveryLoop:
    return ApprovalStatusDeliveryLoop(
        store=PostgresApprovalStatusStore(
            engine,
            schema="curie",
            lease_owner=f"worker-{uuid.uuid4().hex[:8]}",
            backoff_base_seconds=0.001,
        ),
        replies=ObservedReplySink(adapter),
    )


async def _drain(loop: ApprovalStatusDeliveryLoop) -> int:
    settled = 0
    while await loop.deliver_one():
        settled += 1
    return settled


def test_a_resolved_approval_is_delivered_as_a_status_only_update_to_its_stored_route() -> None:
    async def go() -> None:
        async with database() as engine, adapter_endpoint() as endpoint:
            seeded = await seed_binding(engine, endpoint=endpoint.url, wire="1.6")
            adapter = HttpReplyAdapter({ADAPTER: ADAPTER_SECRET})
            try:
                approval_id = await seed_approval(engine, seeded, endpoint=endpoint.url)
                delivery_id = await transition(
                    engine, approval_id, "approved", approver_display_name="Ada Example"
                )
                assert delivery_id is not None
                assert await _drain(_loop(engine, adapter)) == 1
                assert len(endpoint.bodies) == 1
                body = endpoint.bodies[0]
                assert body == {
                    "version": "1.6",
                    "target": {
                        "kind": "webchat",
                        "address": seeded.address,
                        "conversation_id": "conv-example-1",
                        "reply_ref": "msg-pause-1",
                    },
                    "event": "reply.update",
                    "delivery_id": str(delivery_id),
                    "approval_status": {
                        "approval_id": str(approval_id),
                        "request_id": None,
                        "approval_state": "approved",
                        "grant_state": None,
                        "approver_display_name": "Ada Example",
                        "resource": None,
                        "level": None,
                        "duration": None,
                        "sequence": 2,
                    },
                }
                # A strict 1.6 decoder accepts it, as an adapter does.
                _EVENTS.validate_json(json.dumps(body))
                assert endpoint.secrets == [ADAPTER_SECRET]
                [row] = await outbox(engine, approval_id)
                assert (row["status"], row["attempts"]) == ("delivered", 1)
            finally:
                await adapter.aclose()
                await drop_agent(engine, seeded.agent_id)

    asyncio.run(go())


def test_a_transient_failure_retries_with_the_same_delivery_id_and_sequence() -> None:
    async def go() -> None:
        async with database() as engine, adapter_endpoint() as endpoint:
            seeded = await seed_binding(engine, endpoint=endpoint.url, wire="1.6")
            adapter = HttpReplyAdapter({ADAPTER: ADAPTER_SECRET})
            try:
                approval_id = await seed_approval(engine, seeded, endpoint=endpoint.url)
                await transition(engine, approval_id, "expired")
                endpoint.statuses = [503, 429]
                loop = _loop(engine, adapter)
                for _ in range(3):
                    await make_due(engine, approval_id)
                    assert await loop.deliver_one()
                assert len(endpoint.bodies) == 3
                assert {body["delivery_id"] for body in endpoint.bodies} == {
                    endpoint.bodies[0]["delivery_id"]
                }
                assert {body["approval_status"]["sequence"] for body in endpoint.bodies} == {2}
                assert endpoint.bodies[0]["approval_status"]["approval_state"] == "expired"
                assert endpoint.bodies[0]["approval_status"]["approver_display_name"] is None
                [row] = await outbox(engine, approval_id)
                assert (row["status"], row["attempts"]) == ("delivered", 3)
            finally:
                await adapter.aclose()
                await drop_agent(engine, seeded.agent_id)

    asyncio.run(go())


def test_five_failed_attempts_mark_the_row_failed_and_stop_sending() -> None:
    async def go() -> None:
        async with database() as engine, adapter_endpoint() as endpoint:
            seeded = await seed_binding(engine, endpoint=endpoint.url, wire="1.6")
            adapter = HttpReplyAdapter({ADAPTER: ADAPTER_SECRET})
            try:
                approval_id = await seed_approval(engine, seeded, endpoint=endpoint.url)
                await transition(engine, approval_id, "rejected")
                endpoint.statuses = [503] * 10
                loop = _loop(engine, adapter)
                for _ in range(MAX_ATTEMPTS + 2):
                    await make_due(engine, approval_id)
                    await loop.deliver_one()
                assert len(endpoint.bodies) == MAX_ATTEMPTS
                [row] = await outbox(engine, approval_id)
                assert (row["status"], row["attempts"], row["terminal_reason"]) == (
                    "failed", MAX_ATTEMPTS, "retry_limit",
                )
                assert "503" in row["last_error"]
            finally:
                await adapter.aclose()
                await drop_agent(engine, seeded.agent_id)

    asyncio.run(go())


@pytest.mark.parametrize(
    "answer",
    [
        422,
        (403, "missing_adapter_credential"),
        (400, "invalid_reply_target"),
        (422, "x" * (MAX_ACK_BODY_BYTES + 1)),
    ],
    ids=["unmapped-422", "missing-adapter-credential", "invalid-reply-target", "oversized-422"],
)
def test_a_non_retryable_refusal_fails_the_row_at_once(answer: int | tuple[int, str]) -> None:
    async def go() -> None:
        async with database() as engine, adapter_endpoint() as endpoint:
            seeded = await seed_binding(engine, endpoint=endpoint.url, wire="1.6")
            adapter = HttpReplyAdapter({ADAPTER: ADAPTER_SECRET})
            try:
                approval_id = await seed_approval(engine, seeded, endpoint=endpoint.url)
                await transition(engine, approval_id, "approved")
                endpoint.statuses = [answer]
                loop = _loop(engine, adapter)
                assert await loop.deliver_one()
                await make_due(engine, approval_id)
                assert not await loop.deliver_one()
                assert len(endpoint.bodies) == 1
                [row] = await outbox(engine, approval_id)
                assert (row["status"], row["attempts"], row["terminal_reason"]) == (
                    "failed", 1, "refused",
                )
            finally:
                await adapter.aclose()
                await drop_agent(engine, seeded.agent_id)

    asyncio.run(go())


def _downgrades() -> list[tuple[str, str]]:
    return [
        ("to 1.5", "UPDATE curie.agent_channels SET reply_wire_version = '1.5' WHERE id = :id"),
        ("to NULL", "UPDATE curie.agent_channels SET reply_wire_version = NULL WHERE id = :id"),
        ("removed", "DELETE FROM curie.agent_channels WHERE id = :id"),
        (
            "endpoint replaced",
            "UPDATE curie.agent_channels SET endpoint = 'http://127.0.0.1:9/other' WHERE id = :id",
        ),
    ]


def test_a_binding_that_left_reply_wire_1_6_drops_the_row_and_sends_nothing() -> None:
    async def go() -> None:
        async with database() as engine, adapter_endpoint() as endpoint:
            adapter = HttpReplyAdapter({ADAPTER: ADAPTER_SECRET})
            agents: list[uuid.UUID] = []
            try:
                for name, change in _downgrades():
                    seeded = await seed_binding(engine, endpoint=endpoint.url, wire="1.6")
                    agents.append(seeded.agent_id)
                    approval_id = await seed_approval(engine, seeded, endpoint=endpoint.url)
                    assert await transition(engine, approval_id, "approved") is not None
                    async with engine.begin() as connection:
                        await connection.execute(text(change), {"id": seeded.binding_id})
                    assert await _loop(engine, adapter).deliver_one(), name
                    [row] = await outbox(engine, approval_id)
                    assert (row["status"], row["terminal_reason"]) == (
                        "dropped", "wire_version_downgraded",
                    ), name
                assert endpoint.bodies == []
            finally:
                await adapter.aclose()
                for agent_id in agents:
                    await drop_agent(engine, agent_id)

    asyncio.run(go())


def test_a_later_sequence_waits_for_the_earlier_one() -> None:
    async def go() -> None:
        async with database() as engine, adapter_endpoint() as endpoint:
            seeded = await seed_binding(engine, endpoint=endpoint.url, wire="1.6")
            adapter = HttpReplyAdapter({ADAPTER: ADAPTER_SECRET})
            try:
                approval_id = await seed_approval(engine, seeded, endpoint=endpoint.url)
                await transition(engine, approval_id, "approved")
                await transition(
                    engine, approval_id, "approved", grant_state="applied", resource="example-db"
                )
                endpoint.statuses = [503]
                store = PostgresApprovalStatusStore(
                    engine, schema="curie", lease_owner="worker-ordering",
                    backoff_base_seconds=3600,
                )
                loop = ApprovalStatusDeliveryLoop(store=store, replies=adapter)
                assert await loop.deliver_one()
                # Sequence 2 is backing off; sequence 3 must not overtake it.
                assert not await loop.deliver_one()
                await make_due(engine, approval_id)
                assert await _drain(loop) == 2
                assert [body["approval_status"]["sequence"] for body in endpoint.bodies] == [
                    2, 2, 3,
                ]
                assert endpoint.bodies[-1]["approval_status"]["grant_state"] == "applied"
                assert [row["status"] for row in await outbox(engine, approval_id)] == [
                    "delivered", "delivered",
                ]
            finally:
                await adapter.aclose()
                await drop_agent(engine, seeded.agent_id)

    asyncio.run(go())


def test_bindings_off_reply_wire_1_6_owe_no_row() -> None:
    async def go() -> None:
        async with database() as engine:
            agents: list[uuid.UUID] = []
            try:
                for wire in (None, "1.5"):
                    seeded = await seed_binding(engine, endpoint="http://127.0.0.1:9/a", wire=wire)
                    agents.append(seeded.agent_id)
                    approval_id = await seed_approval(
                        engine, seeded, endpoint="http://127.0.0.1:9/a"
                    )
                    assert await transition(engine, approval_id, "approved") is None, wire
                    assert await outbox(engine, approval_id) == [], wire
            finally:
                for agent_id in agents:
                    await drop_agent(engine, agent_id)

    asyncio.run(go())


def test_an_unreachable_endpoint_counts_an_attempt_and_stays_pending() -> None:
    async def go() -> None:
        async with database() as engine:
            dead = "http://127.0.0.1:9/reply"
            seeded = await seed_binding(engine, endpoint=dead, wire="1.6")
            adapter = HttpReplyAdapter({ADAPTER: ADAPTER_SECRET}, timeout_s=2.0)
            try:
                approval_id = await seed_approval(engine, seeded, endpoint=dead)
                await transition(engine, approval_id, "approved")
                assert await _loop(engine, adapter).deliver_one()
                [row] = await outbox(engine, approval_id)
                assert (row["status"], row["attempts"]) == ("pending", 1)
            finally:
                await adapter.aclose()
                await drop_agent(engine, seeded.agent_id)

    asyncio.run(go())


def test_an_interrupted_delivery_still_spends_an_attempt_and_the_cap_holds() -> None:
    async def go() -> None:
        async with database() as engine:
            seeded = await seed_binding(engine, endpoint="http://127.0.0.1:9/reply", wire="1.6")
            try:
                approval_id = await seed_approval(
                    engine, seeded, endpoint="http://127.0.0.1:9/reply"
                )
                await transition(engine, approval_id, "approved")
                store = PostgresApprovalStatusStore(
                    engine, schema="curie", lease_owner="worker-crashing"
                )
                # Each claim stands for a worker that died mid-send: the lease
                # is taken, nothing is settled, and the lease then expires.
                for expected in range(1, MAX_ATTEMPTS + 1):
                    work = await store.claim()
                    assert work is not None and work.attempts == expected
                    async with engine.begin() as connection:
                        await connection.execute(
                            text(
                                "UPDATE curie.approval_status_outbox "
                                "SET lease_expires_at = now() - interval '1 second' "
                                "WHERE approval_id = :id"
                            ),
                            {"id": approval_id},
                        )
                assert await store.claim() is None
                [row] = await outbox(engine, approval_id)
                assert (row["status"], row["attempts"], row["terminal_reason"]) == (
                    "failed", MAX_ATTEMPTS, "retry_limit",
                )
            finally:
                await drop_agent(engine, seeded.agent_id)

    asyncio.run(go())


def test_a_downgrade_committed_while_the_ref_is_read_stops_the_send() -> None:
    """The binding is rechecked at send time, not only at claim: a downgrade that
    commits while a ref-less approval's notice ref is being read drops the row."""

    async def go() -> None:
        async with database() as engine, adapter_endpoint() as endpoint:
            seeded = await seed_binding(engine, endpoint=endpoint.url, wire="1.6")
            adapter = HttpReplyAdapter({ADAPTER: ADAPTER_SECRET})

            class DowngradingRefs:
                async def read_notice_ref(self, approval_id: str) -> str | None:
                    async with engine.begin() as connection:
                        await connection.execute(
                            text(
                                "UPDATE curie.agent_channels SET reply_wire_version = '1.5' "
                                "WHERE id = :id"
                            ),
                            {"id": seeded.binding_id},
                        )
                    return "msg-notice-1"

            try:
                approval_id = await seed_approval(
                    engine, seeded, endpoint=endpoint.url, placeholder=None
                )
                await transition(engine, approval_id, "approved")
                loop = ApprovalStatusDeliveryLoop(
                    store=PostgresApprovalStatusStore(
                        engine, schema="curie", lease_owner="worker-recheck"
                    ),
                    replies=ObservedReplySink(adapter),
                    notice_refs=DowngradingRefs(),
                )
                assert await loop.deliver_one()
                assert endpoint.bodies == []
                [row] = await outbox(engine, approval_id)
                assert (row["status"], row["terminal_reason"]) == (
                    "dropped", "wire_version_downgraded",
                )
            finally:
                await adapter.aclose()
                await drop_agent(engine, seeded.agent_id)

    asyncio.run(go())


def test_a_failed_delivery_never_persists_endpoint_credentials() -> None:
    async def go() -> None:
        async with database() as engine, adapter_endpoint() as endpoint:
            secret_url = endpoint.url.replace("http://", "http://user:pw-s3cr3t@") + (
                "?token=tok-s3cr3t"
            )
            agents: list[uuid.UUID] = []
            adapter = HttpReplyAdapter({ADAPTER: ADAPTER_SECRET}, timeout_s=2.0)
            try:
                for url, answer in (
                    (secret_url, 503),
                    ("http://user:pw-s3cr3t@127.0.0.1:9/reply?token=tok-s3cr3t", None),
                ):
                    seeded = await seed_binding(engine, endpoint=url, wire="1.6")
                    agents.append(seeded.agent_id)
                    approval_id = await seed_approval(engine, seeded, endpoint=url)
                    await transition(engine, approval_id, "approved")
                    if answer is not None:
                        endpoint.statuses = [answer]
                    assert await _loop(engine, adapter).deliver_one()
                    [row] = await outbox(engine, approval_id)
                    assert row["status"] == "pending"
                    assert row["last_error"], row
                    assert "s3cr3t" not in row["last_error"], row["last_error"]
                    assert "127.0.0.1" not in row["last_error"], row["last_error"]
                    # Settle this case's row so the next case claims its own.
                    await drop_agent(engine, agents.pop())
            finally:
                await adapter.aclose()
                for agent_id in agents:
                    await drop_agent(engine, agent_id)

    asyncio.run(go())


def test_a_refusal_whose_body_never_finishes_fails_on_its_first_attempt() -> None:
    """A 422 whose body read times out is still a refusal: failed at once, no retry."""

    async def go() -> None:
        async with database() as engine, adapter_endpoint() as endpoint:
            seeded = await seed_binding(engine, endpoint=endpoint.url, wire="1.6")
            adapter = HttpReplyAdapter({ADAPTER: ADAPTER_SECRET}, timeout_s=1.0)
            try:
                approval_id = await seed_approval(engine, seeded, endpoint=endpoint.url)
                await transition(engine, approval_id, "rejected")
                endpoint.statuses = [(422, STALLED_BODY)]
                loop = _loop(engine, adapter)
                assert await loop.deliver_one()
                await make_due(engine, approval_id)
                assert not await loop.deliver_one()
                assert len(endpoint.bodies) == 1
                [row] = await outbox(engine, approval_id)
                assert (row["status"], row["attempts"], row["terminal_reason"]) == (
                    "failed", 1, "refused",
                )
            finally:
                await adapter.aclose()
                await drop_agent(engine, seeded.agent_id)

    asyncio.run(go())


_WRITERS = pytest.mark.parametrize("writer", ["withdrawn", "grant-applied"])
_ANSWER_FIELDS = (
    "text",
    "message",
    "settled",
    "nav",
    "progress",
    "text_mode",
    "plain_notice",
    "pending_approval_id",
    "message_mode",
)


async def _connector_seed(
    engine: AsyncEngine,
    endpoint: str,
    writer: ConnectorWriter,
    placeholder: str | None = "msg-pause-1",
) -> ConnectorSeed:
    """A withdrawal needs a pending approval; a grant report an approved one."""
    return await seed_connector_approval(
        engine,
        endpoint=endpoint,
        status="pending" if writer == "withdrawn" else "approved",
        placeholder=placeholder,
    )


@_WRITERS
@pytest.mark.parametrize("placeholder", ["msg-pause-1", None], ids=["with-ref", "ref-less"])
def test_a_connector_transition_after_turn_completed_is_delivered_status_only(
    writer: ConnectorWriter,
    placeholder: str | None,
) -> None:
    async def go() -> None:
        async with database() as engine, adapter_endpoint() as endpoint:
            adapter = HttpReplyAdapter({ADAPTER: ADAPTER_SECRET})
            seed = await _connector_seed(engine, endpoint.url, writer, placeholder)
            target = {
                "kind": seed.seeded.kind,
                "address": seed.seeded.address,
                "conversation_id": "conv-example-1",
                "reply_ref": placeholder,
            }
            try:
                await adapter.emit(
                    TurnCompleted(
                        version="1.0",
                        event="turn.completed",
                        target=ReplyTarget(**target),
                        event_id="turn-example-1",
                        outcome="delivered",
                    ),
                    route=ReplyDestination(endpoint=endpoint.url, adapter=ADAPTER),
                )
                assert [body["event"] for body in endpoint.bodies] == ["turn.completed"]

                delivery_id = await connector_transition(engine, seed, writer)
                assert await _drain(_loop(engine, adapter)) == 1

                [body] = endpoint.bodies[1:]
                [row] = await outbox(engine, seed.approval_id)
                assert (body["version"], body["event"]) == ("1.6", "reply.update")
                assert body["delivery_id"] == str(delivery_id)
                assert body["target"] == target
                assert body["approval_status"] == row["payload"]
                expected = ("withdrawn", None) if writer == "withdrawn" else ("approved", "applied")
                assert (
                    row["payload"]["approval_state"],
                    row["payload"]["grant_state"],
                    row["payload"]["sequence"],
                ) == (*expected, 2)
                assert not set(_ANSWER_FIELDS) & set(body), body
                _EVENTS.validate_json(json.dumps(body))
                assert (row["status"], row["attempts"]) == ("delivered", 1)
            finally:
                await adapter.aclose()
                await drop_agent(engine, seed.seeded.agent_id)

    asyncio.run(go())


@_WRITERS
def test_a_connector_transition_retries_with_the_same_delivery_id_and_sequence(
    writer: ConnectorWriter,
) -> None:
    async def go() -> None:
        async with database() as engine, adapter_endpoint() as endpoint:
            adapter = HttpReplyAdapter({ADAPTER: ADAPTER_SECRET})
            seed = await _connector_seed(engine, endpoint.url, writer)
            try:
                delivery_id = await connector_transition(engine, seed, writer)
                endpoint.statuses = [500, 200]
                loop = _loop(engine, adapter)
                for _ in range(2):
                    await make_due(engine, seed.approval_id)
                    assert await loop.deliver_one()
                assert [body["delivery_id"] for body in endpoint.bodies] == [
                    str(delivery_id),
                    str(delivery_id),
                ]
                assert [body["approval_status"]["sequence"] for body in endpoint.bodies] == [
                    2,
                    2,
                ]
                [row] = await outbox(engine, seed.approval_id)
                assert (row["status"], row["attempts"]) == ("delivered", 2)
            finally:
                await adapter.aclose()
                await drop_agent(engine, seed.seeded.agent_id)

    asyncio.run(go())


@_WRITERS
@pytest.mark.parametrize("wire", ["1.5", None], ids=["to-1.5", "to-null"])
def test_a_connector_transition_on_a_downgraded_binding_is_dropped(
    writer: ConnectorWriter,
    wire: str | None,
) -> None:
    async def go() -> None:
        async with database() as engine, adapter_endpoint() as endpoint:
            adapter = HttpReplyAdapter({ADAPTER: ADAPTER_SECRET})
            seed = await _connector_seed(engine, endpoint.url, writer)
            try:
                await connector_transition(engine, seed, writer)
                async with engine.begin() as connection:
                    await connection.execute(
                        text(
                            "UPDATE curie.agent_channels SET reply_wire_version = :wire "
                            "WHERE id = :id"
                        ),
                        {"wire": wire, "id": seed.seeded.binding_id},
                    )
                assert await _loop(engine, adapter).deliver_one()
                [row] = await outbox(engine, seed.approval_id)
                assert (row["status"], row["terminal_reason"]) == (
                    "dropped",
                    "wire_version_downgraded",
                )
                assert endpoint.bodies == []
            finally:
                await adapter.aclose()
                await drop_agent(engine, seed.seeded.agent_id)

    asyncio.run(go())


@_WRITERS
@pytest.mark.parametrize(
    ("statuses", "sends", "reason"),
    [([500] * (MAX_ATTEMPTS + 2), MAX_ATTEMPTS, "retry_limit"), ([422], 1, "refused")],
    ids=["five-500s", "a-422"],
)
def test_a_connector_transition_fails_after_five_attempts_or_a_4xx(
    writer: ConnectorWriter,
    statuses: list[int],
    sends: int,
    reason: str,
) -> None:
    async def go() -> None:
        async with database() as engine, adapter_endpoint() as endpoint:
            adapter = HttpReplyAdapter({ADAPTER: ADAPTER_SECRET})
            seed = await _connector_seed(engine, endpoint.url, writer)
            try:
                await connector_transition(engine, seed, writer)
                endpoint.statuses = list(statuses)
                loop = _loop(engine, adapter)
                for _ in range(MAX_ATTEMPTS + 2):
                    await make_due(engine, seed.approval_id)
                    await loop.deliver_one()
                assert len(endpoint.bodies) == sends
                [row] = await outbox(engine, seed.approval_id)
                assert (row["status"], row["attempts"], row["terminal_reason"]) == (
                    "failed",
                    sends,
                    reason,
                )
            finally:
                await adapter.aclose()
                await drop_agent(engine, seed.seeded.agent_id)

    asyncio.run(go())
