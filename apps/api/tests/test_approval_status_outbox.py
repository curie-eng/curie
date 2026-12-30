"""Reply wire 1.6 approval status outbox writes at the API (ADR 0309).

A resolve through ``POST /approvals/{id}/resolve`` commits the approval's
status and its ``approval_status_outbox`` row together, only when the
approval's stored reply route names a binding on reply wire 1.6. The display
name comes only from a verified principal row in its own tenant.

Every identifier is a placeholder.
"""

from __future__ import annotations

import asyncio
import time
import uuid
from collections.abc import Iterator
from typing import Any

import pytest
from curie_api import approval_principal
from curie_api.approval_status_outbox import approver_display_name
from curie_api.config import get_settings
from curie_api.main import create_app
from fastapi.testclient import TestClient
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, create_async_engine

PRINCIPAL_HEADER = "X-Curie-Approval-Principal"
APPROVER = "U0EXAMPLE1"
CARD_CHANNEL = "C0EXAMPLE1"
ENDPOINT = "http://curie-mail-adapter:8080/"
ADAPTER = "agentmail-sandbox"


@pytest.fixture
def approvals_client(_disposable_db: Any, runs_stream: str) -> Iterator[TestClient]:
    with TestClient(create_app()) as test_client:
        yield test_client


def _operator_token() -> str:
    return approval_principal.mint(
        get_settings().api_key,
        subject=APPROVER,
        kind="operator",
        scope=approval_principal.APPROVE_SCOPE,
        exp=int(time.time()) + 60,
    )


def _sql(statement: str, params: dict[str, Any]) -> list[dict[str, Any]]:
    async def run() -> list[dict[str, Any]]:
        engine = create_async_engine(get_settings().database_url)
        try:
            async with engine.begin() as connection:
                result = await connection.execute(text(statement), params)
                return [dict(row) for row in result.mappings()] if result.returns_rows else []
        finally:
            await engine.dispose()

    return asyncio.run(run())


def _paused_approval(
    client: TestClient, auth_headers: dict[str, str], *, wire: str | None
) -> str:
    """An agent whose HTTP binding is on ``wire``, and a pending approval routed
    back to that binding, bound to an explicit approver list."""

    route = f"operators-{uuid.uuid4().hex[:8]}"
    address = f"status-{uuid.uuid4().hex[:8]}@example.test"
    channel: dict[str, Any] = {
        "kind": "email", "address": address, "endpoint": ENDPOINT, "adapter": ADAPTER,
    }
    if wire is not None:
        channel["reply_wire_version"] = wire
    agent = client.post(
        "/agents",
        json={
            "name": f"approval-status-{uuid.uuid4().hex[:8]}",
            "channel": channel,
            "approval_routes": {
                route: {
                    "resolution": {"kind": "slack", "address": CARD_CHANNEL},
                    "approvers": {"users": [APPROVER]},
                }
            },
        },
        headers=auth_headers,
    )
    assert agent.status_code == 201, agent.text
    approval_id = str(uuid.uuid4())
    _sql(
        "INSERT INTO curie.approvals (id, agent_id, conversation_id, author, summary, "
        "dedupe_key, reply_kind, reply_channel, reply_placeholder, reply_endpoint, "
        "reply_adapter, route, card_channel, gate_kind, status) VALUES (:id, :agent, "
        "'conv-example-1', 'U0EXAMPLE2', 'Ship the patch', :dedupe, 'email', :address, "
        "'msg-pause-1', :endpoint, :adapter, :route, :card, 'policy', 'pending')",
        {
            "id": approval_id, "agent": agent.json()["id"], "dedupe": uuid.uuid4().hex,
            "address": address, "endpoint": ENDPOINT, "adapter": ADAPTER, "route": route,
            "card": CARD_CHANNEL,
        },
    )
    return approval_id


def _resolve(client: TestClient, approval_id: str, decision: str) -> None:
    resolved = client.post(
        f"/approvals/{approval_id}/resolve",
        json={"decision": decision},
        headers={PRINCIPAL_HEADER: _operator_token()},
    )
    assert resolved.status_code == 200, resolved.text


def _outbox(approval_id: str) -> list[dict[str, Any]]:
    return _sql(
        "SELECT o.delivery_id, o.sequence, o.payload, o.status, o.attempts, a.status AS "
        "approval_status FROM curie.approval_status_outbox o JOIN curie.approvals a "
        "ON a.id = o.approval_id WHERE o.approval_id = :id ORDER BY o.sequence",
        {"id": approval_id},
    )


@pytest.mark.parametrize("decision", ["approved", "rejected"])
def test_a_resolve_on_a_1_6_route_commits_its_status_row(
    approvals_client: TestClient, auth_headers: dict[str, str], clean_db: None, decision: str
) -> None:
    approval_id = _paused_approval(approvals_client, auth_headers, wire="1.6")
    _resolve(approvals_client, approval_id, decision)
    [row] = _outbox(approval_id)
    assert row["approval_status"] == decision
    assert (row["sequence"], row["status"], row["attempts"]) == (2, "pending", 0)
    assert row["payload"] == {
        "approval_id": approval_id,
        "request_id": None,
        "approval_state": decision,
        "grant_state": None,
        # An operator credential names no verified principal row, so no name:
        # never the Slack id the operator signed as.
        "approver_display_name": None,
        "resource": None,
        "level": None,
        "duration": None,
        "sequence": 2,
    }
    uuid.UUID(str(row["delivery_id"]))


@pytest.mark.parametrize("wire", [None, "1.5"])
def test_a_resolve_on_an_older_wire_writes_no_status_row(
    approvals_client: TestClient, auth_headers: dict[str, str], clean_db: None,
    wire: str | None,
) -> None:
    approval_id = _paused_approval(approvals_client, auth_headers, wire=wire)
    _resolve(approvals_client, approval_id, "approved")
    assert _outbox(approval_id) == []
    [row] = _sql("SELECT status FROM curie.approvals WHERE id = :id", {"id": approval_id})
    assert row["status"] == "approved"


def test_the_display_name_is_the_verified_principal_in_its_own_tenant(
    _disposable_db: Any, clean_db: None
) -> None:
    tenant = uuid.uuid4()
    other_tenant = uuid.uuid4()
    named = uuid.uuid4()
    blank = uuid.uuid4()
    for tenant_id in (tenant, other_tenant):
        _sql(
            "INSERT INTO curie.tenants (id, deployment_id, status) "
            "VALUES (:id, 'deployment-example', 'active')",
            {"id": tenant_id},
        )
    for principal_id, name in ((named, "  Ada Example "), (blank, "   ")):
        _sql(
            "INSERT INTO curie.principals (id, tenant_id, idp_issuer, idp_subject, type, "
            "display_name, email) VALUES (:id, :tenant, 'https://idp.example', :subject, "
            "'human', :name, 'ada@example.test')",
            {"id": principal_id, "tenant": tenant, "subject": f"sub-{principal_id}", "name": name},
        )

    async def names() -> list[str | None]:
        engine = create_async_engine(get_settings().database_url)
        try:
            async with AsyncSession(engine) as session:
                return [
                    await approver_display_name(
                        session, principal_id=principal_id, tenant_id=tenant_id
                    )
                    for principal_id, tenant_id in (
                        (named, tenant),
                        (named, str(tenant)),
                        (named, other_tenant),
                        (blank, tenant),
                        (None, tenant),
                        (named, None),
                    )
                ]
        finally:
            await engine.dispose()

    assert asyncio.run(names()) == ["Ada Example", "Ada Example", None, None, None, None]
