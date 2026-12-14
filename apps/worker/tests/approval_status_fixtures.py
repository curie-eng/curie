"""Shared fixtures for reply wire 1.6 approval status delivery tests (ADR 0309).

Rows are written by the API's own ``enqueue_approval_status`` against the real
migrated Postgres the worker suite uses, and delivered by the worker's
``ApprovalStatusDeliveryLoop`` through the real ``HttpReplyAdapter`` to an
in-process aiohttp endpoint. Only the channel adapter on the far side of the
HTTP call is a fixture; it answers with a scripted status per request.

Every identifier is a placeholder.
"""

from __future__ import annotations

import asyncio
import os
import uuid
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from typing import Any

from aiohttp import web
from aiohttp.test_utils import TestServer
from curie_api.approval_status_outbox import enqueue_approval_status
from curie_test_support.postgres import pg_connect_or_skip
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine, async_sessionmaker, create_async_engine
from sqlalchemy.pool import NullPool

DB_URL = os.environ.get(
    "TEST_DATABASE_URL", "postgresql+asyncpg://postgres:postgres@localhost:25432/postgres"
)
ADAPTER = "webchat-example"
ADAPTER_SECRET = "test-webchat-egress-secret"
SECRET_HEADER = "X-Curie-Adapter-Secret"
STALLED_BODY = "__stalled_body__"
"""A scripted detail that sends the status, then never finishes the body."""


@dataclass
class AdapterEndpoint:
    """A channel adapter endpoint that records each body and answers scripted statuses."""

    # Each entry is a status, or a (status, detail) pair for a mapped refusal.
    statuses: list[int | tuple[int, str]] = field(default_factory=list)
    bodies: list[dict[str, Any]] = field(default_factory=list)
    secrets: list[str | None] = field(default_factory=list)
    url: str = ""

    async def handle(self, request: web.Request) -> web.Response:
        self.bodies.append(await request.json())
        self.secrets.append(request.headers.get(SECRET_HEADER))
        scripted = self.statuses.pop(0) if self.statuses else 200
        status, detail = scripted if isinstance(scripted, tuple) else (scripted, "scripted failure")
        if detail == STALLED_BODY:
            # The status and headers arrive; the body never finishes.
            response = web.StreamResponse(
                status=status, headers={"Content-Type": "application/json"}
            )
            await response.prepare(request)
            await response.write(b'{"detail": "')
            await asyncio.Event().wait()
            return response
        if status >= 400:
            return web.json_response({"detail": detail}, status=status)
        return web.json_response({"ref": "msg-adapter"})


@asynccontextmanager
async def adapter_endpoint() -> AsyncIterator[AdapterEndpoint]:
    endpoint = AdapterEndpoint()
    app = web.Application()
    app.router.add_post("/reply", endpoint.handle)
    server = TestServer(app)
    await server.start_server()
    endpoint.url = str(server.make_url("/reply"))
    try:
        yield endpoint
    finally:
        await server.close()


@asynccontextmanager
async def database() -> AsyncIterator[AsyncEngine]:
    engine = create_async_engine(DB_URL, poolclass=NullPool)
    try:
        await pg_connect_or_skip(engine)
        yield engine
    finally:
        await engine.dispose()


@dataclass(frozen=True)
class Seeded:
    agent_id: uuid.UUID
    binding_id: uuid.UUID
    kind: str
    address: str


async def seed_binding(
    engine: AsyncEngine,
    *,
    endpoint: str,
    wire: str | None,
    kind: str = "webchat",
    address: str | None = None,
    adapter: str = ADAPTER,
) -> Seeded:
    """One agent with one HTTP binding on ``wire``."""

    agent_id = uuid.uuid4()
    binding_id = uuid.uuid4()
    address = address or f"chat-{uuid.uuid4().hex[:12]}"
    async with engine.begin() as connection:
        await connection.execute(
            text("INSERT INTO curie.agents (id, name) VALUES (:id, :name)"),
            {"id": agent_id, "name": f"status-{agent_id.hex[:8]}"},
        )
        await connection.execute(
            text(
                "INSERT INTO curie.agent_channels "
                "(id, agent_id, kind, address, endpoint, adapter, reply_wire_version) "
                "VALUES (:id, :agent_id, :kind, :address, :endpoint, :adapter, :wire)"
            ),
            {
                "id": binding_id,
                "agent_id": agent_id,
                "kind": kind,
                "address": address,
                "endpoint": endpoint,
                "adapter": adapter,
                "wire": wire,
            },
        )
    return Seeded(agent_id=agent_id, binding_id=binding_id, kind=kind, address=address)


async def seed_approval(
    engine: AsyncEngine,
    seeded: Seeded,
    *,
    endpoint: str,
    approval_id: uuid.UUID | None = None,
    conversation_id: str = "conv-example-1",
    placeholder: str | None = "msg-pause-1",
    adapter: str = ADAPTER,
) -> uuid.UUID:
    """A pending approval whose stored reply route is the seeded binding's."""

    approval_id = approval_id or uuid.uuid4()
    async with engine.begin() as connection:
        await connection.execute(
            text(
                "INSERT INTO curie.approvals "
                "(id, agent_id, conversation_id, author, summary, dedupe_key, reply_kind, "
                "reply_channel, reply_placeholder, reply_endpoint, reply_adapter, status) "
                "VALUES (:id, :agent_id, :conversation, 'requester@example.test', "
                "'Ship the patch', :dedupe, :kind, :address, :placeholder, :endpoint, "
                ":adapter, 'pending')"
            ),
            {
                "id": approval_id,
                "agent_id": seeded.agent_id,
                "conversation": conversation_id,
                "dedupe": f"status-{approval_id}",
                "kind": seeded.kind,
                "address": seeded.address,
                "placeholder": placeholder,
                "endpoint": endpoint,
                "adapter": adapter,
            },
        )
    return approval_id


async def transition(
    engine: AsyncEngine, approval_id: uuid.UUID, state: str, **details: Any
) -> uuid.UUID | None:
    """Commit one transition and its outbox row together, as the API's writers do."""

    sessions = async_sessionmaker(engine, expire_on_commit=False)
    async with sessions() as session, session.begin():
        if state in ("approved", "rejected", "expired") and "grant_state" not in details:
            await session.execute(
                text(
                    "UPDATE curie.approvals SET status = :state, resolved_at = now() "
                    "WHERE id = :id AND status = 'pending'"
                ),
                {"state": state, "id": approval_id},
            )
        return await enqueue_approval_status(
            session, approval_id, approval_state=state, **details
        )


async def outbox(engine: AsyncEngine, approval_id: uuid.UUID) -> list[dict[str, Any]]:
    async with engine.connect() as connection:
        rows = await connection.execute(
            text(
                "SELECT delivery_id, sequence, payload, status, attempts, terminal_reason, "
                "last_error FROM curie.approval_status_outbox WHERE approval_id = :id "
                "ORDER BY sequence"
            ),
            {"id": approval_id},
        )
        return [dict(row) for row in rows.mappings()]


async def make_due(engine: AsyncEngine, approval_id: uuid.UUID) -> None:
    """Skip the backoff wait, so a test drives the next attempt at once."""

    async with engine.begin() as connection:
        await connection.execute(
            text(
                "UPDATE curie.approval_status_outbox SET next_attempt_at = now() "
                "WHERE approval_id = :id AND status = 'pending'"
            ),
            {"id": approval_id},
        )


async def drop_agent(engine: AsyncEngine, agent_id: uuid.UUID) -> None:
    async with engine.begin() as connection:
        await connection.execute(
            text("DELETE FROM curie.approvals WHERE agent_id = :id"), {"id": agent_id}
        )
        await connection.execute(
            text("DELETE FROM curie.agent_channels WHERE agent_id = :id"), {"id": agent_id}
        )
        await connection.execute(text("DELETE FROM curie.agents WHERE id = :id"), {"id": agent_id})
