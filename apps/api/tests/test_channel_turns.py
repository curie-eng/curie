"""Operators can join a connector call to the channel turn that made it.

The id on the turn record is the value the connector receives as
``X-Curie-Turn-Id``. A resumed approval keeps that id. Token counts from
the two segments are summed. The record has a final reply time and no price.
"""

from __future__ import annotations

import asyncio
import uuid
from datetime import UTC, datetime

from curie_api.config import get_settings
from curie_api.resumequeue import resume_event_id
from fastapi.testclient import TestClient
from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine

pytest_plugins: list[str] = []

_FORBIDDEN = ("cost", "price", "usd")


def _worker() -> dict[str, str]:
    return {"X-Curie-Worker-Token": get_settings().internal_worker_token}


def _agent(client: TestClient, headers: dict[str, str], name: str) -> str:
    created = client.post(
        "/agents",
        json={"name": name, "channel": {"kind": "slack", "address": f"C0{name[:6].upper()}"}},
        headers=headers,
    )
    assert created.status_code == 201, created.text
    return str(created.json()["id"])


def _open(client: TestClient, agent_id: str, surface: str, event_id: str) -> dict[str, object]:
    response = client.post(
        "/channel-turns",
        json={
            "agent_id": agent_id,
            "surface": surface,
            "event_id": event_id,
            "model_id": "example-model",
        },
        headers=_worker(),
    )
    assert response.status_code in (200, 201), response.text
    return response.json()


def _no_price(body: dict[str, object]) -> None:
    blob = " ".join(body)
    assert not any(word in blob for word in _FORBIDDEN)


def test_slack_and_mail_turns_publish_the_connector_id(
    client: TestClient, auth_headers: dict[str, str]
) -> None:
    slack_agent = _agent(client, auth_headers, "slackturn")
    mail_agent = _agent(client, auth_headers, "mailturn")
    slack = _open(client, slack_agent, "slack", "slack-event-1")
    mail = _open(client, mail_agent, "email", "mail-event-1")
    assert slack["id"] != mail["id"]
    assert slack["surface"] == "slack"
    assert mail["surface"] == "email"
    assert slack["agent_id"] == slack_agent
    assert slack["model_id"] == "example-model"
    assert slack["started_at"]
    assert slack["ended_at"] is None
    assert slack["replied_at"] is None
    assert slack["outcome"] is None
    _no_price(slack)

    approval_id = uuid.uuid4()

    async def seed() -> None:
        engine = create_async_engine(get_settings().database_url)
        try:
            async with engine.begin() as conn:
                await conn.execute(
                    text(
                        "INSERT INTO curie.approvals (id, agent_id, conversation_id, author, "
                        "summary, reply_kind, reply_channel, dedupe_key, status) "
                        "VALUES (:id, :agent_id, :conversation_id, :author, :summary, "
                        ":reply_kind, :reply_channel, :dedupe_key, 'approved')"
                    ),
                    {
                        "id": approval_id,
                        "agent_id": slack_agent,
                        "conversation_id": "thread-1",
                        "author": "person@example.com",
                        "summary": "send the note",
                        "reply_kind": "slack",
                        "reply_channel": "C0EXAMPLE1",
                        "dedupe_key": "slack-event-1",
                    },
                )
        finally:
            await engine.dispose()

    asyncio.run(seed())
    resumed = _open(client, slack_agent, "slack", resume_event_id(approval_id))
    assert resumed["id"] == slack["id"]

    token = _worker()
    first = {
        "segment_id": "slack-event-1",
        "model_id": "example-model",
        "input_tokens": 10,
        "output_tokens": 4,
        "cached_input_tokens": 3,
        "cache_write_tokens": 1,
    }
    second = {
        "segment_id": resume_event_id(approval_id),
        "model_id": "example-model",
        "input_tokens": 7,
        "output_tokens": 2,
        "cached_input_tokens": 1,
        "cache_write_tokens": 0,
    }
    assert (
        client.post(
            f"/channel-turns/{slack['id']}/usage", json=first, headers=token
        ).status_code
        == 204
    )
    assert (
        client.post(
            f"/channel-turns/{slack['id']}/usage", json=second, headers=token
        ).status_code
        == 204
    )
    # The same segment posted again replaces its counts instead of adding them.
    replay = {**first, "input_tokens": 11}
    assert (
        client.post(
            f"/channel-turns/{slack['id']}/usage", json=replay, headers=token
        ).status_code
        == 204
    )
    refused = client.post(
        f"/channel-turns/{slack['id']}/usage",
        json={**first, "cost_usd": "1.00"},
        headers=token,
    )
    assert refused.status_code == 422

    replied = datetime(2026, 12, 12, 16, 4, tzinfo=UTC)
    ended = datetime(2026, 12, 12, 16, 5, tzinfo=UTC)
    patched = client.patch(
        f"/channel-turns/{slack['id']}",
        json={
            "outcome": "delivered",
            "replied_at": replied.isoformat(),
            "ended_at": ended.isoformat(),
        },
        headers=_worker(),
    )
    assert patched.status_code == 200, patched.text
    record = client.get(f"/channel-turns/{slack['id']}", headers=auth_headers)
    assert record.status_code == 200, record.text
    body = record.json()
    _no_price(body)
    assert body["id"] == slack["id"]
    assert body["agent_id"] == slack_agent
    assert body["surface"] == "slack"
    assert body["outcome"] == "delivered"
    assert body["model_id"] == "example-model"
    assert body["input_tokens"] == 18
    assert body["output_tokens"] == 6
    assert body["cached_input_tokens"] == 4
    assert body["cache_write_tokens"] == 1
    assert body["replied_at"].startswith("2026-12-12T16:04:00")
    assert body["ended_at"].startswith("2026-12-12T16:05:00")
    assert body["started_at"]
    segments = {item["segment_id"]: item for item in body["segments"]}
    assert segments["slack-event-1"]["input_tokens"] == 11
    assert segments[resume_event_id(approval_id)]["input_tokens"] == 7
    mail_record = client.get(f"/channel-turns/{mail['id']}", headers=auth_headers)
    assert mail_record.status_code == 200
    assert mail_record.json()["surface"] == "email"
    assert client.get(f"/channel-turns/{slack['id']}").status_code == 401


def test_two_approval_pauses_keep_the_origin_id(
    client: TestClient, auth_headers: dict[str, str]
) -> None:
    agent_id = _agent(client, auth_headers, "twopause")
    opened = _open(client, agent_id, "slack", "origin-event")
    first = uuid.uuid4()
    second = uuid.uuid4()

    async def seed() -> None:
        engine = create_async_engine(get_settings().database_url)
        try:
            async with engine.begin() as conn:
                await conn.execute(
                    text(
                        "INSERT INTO curie.approvals (id, agent_id, conversation_id, author, "
                        "summary, reply_kind, reply_channel, dedupe_key, status) "
                        "VALUES (:id, :agent_id, :conversation_id, :author, :summary, "
                        ":reply_kind, :reply_channel, :dedupe_key, 'approved')"
                    ),
                    {
                        "id": first,
                        "agent_id": agent_id,
                        "conversation_id": "thread-1",
                        "author": "person@example.com",
                        "summary": "first pause",
                        "reply_kind": "slack",
                        "reply_channel": "C0EXAMPLE1",
                        "dedupe_key": "origin-event",
                    },
                )
                await conn.execute(
                    text(
                        "INSERT INTO curie.approvals (id, agent_id, conversation_id, author, "
                        "summary, reply_kind, reply_channel, dedupe_key, status) "
                        "VALUES (:id, :agent_id, :conversation_id, :author, :summary, "
                        ":reply_kind, :reply_channel, :dedupe_key, 'approved')"
                    ),
                    {
                        "id": second,
                        "agent_id": agent_id,
                        "conversation_id": "thread-1",
                        "author": "person@example.com",
                        "summary": "second pause",
                        "reply_kind": "slack",
                        "reply_channel": "C0EXAMPLE1",
                        "dedupe_key": resume_event_id(first),
                    },
                )
        finally:
            await engine.dispose()

    asyncio.run(seed())
    resumed = _open(client, agent_id, "slack", resume_event_id(second))
    assert resumed["id"] == opened["id"]
