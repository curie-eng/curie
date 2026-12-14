"""Connector withdrawal and grant status reports on reply wire 1.6 (#6278, ADR 0309).

A connector withdrawal commits its status-only ``withdrawn`` update in the
withdrawing transaction, and a connector's grant report on an approved request
queues one status-only update with the next sequence. Both are scoped strictly
to the authenticated registration's agent, tenant and connector: another
tenant's or agent's registration, or the owning agent's other connector, sees
the same 404 as an unknown nonce and writes nothing. Postgres, Valkey and the
synthetic TLS identity provider are real; every identifier is a placeholder.
"""

from __future__ import annotations

import uuid
from types import SimpleNamespace
from typing import Any

import pytest
from _migration_support import sql_rows
from approval_answer_support import NATIVE_A, approval_row, still_pending
from approver_dm_support import DM_CHANNEL, dm_answer
from approver_ticket_support import APPROVER_A, CONNECTOR, OTHER_CONNECTOR
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from curie_api.crud import hosted_connectors
from curie_api.models import HostedConnectorRegistration
from role_policy_support import run
from sqlalchemy import update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from apps.api.tests.test_connector_approval_withdrawal import (
    URL,
    _auth,
    _body,
    _public,
    _two_requests,
    withdraw,
)
from apps.api.tests.test_connector_approval_withdrawal import (
    cross_channel_case as cross_channel_case,
)
from apps.api.tests.test_connector_approval_withdrawal import (
    synthetic_provider as synthetic_provider,
)
from apps.api.tests.test_connector_approval_withdrawal import (
    withdrawal_case as withdrawal_case,
)

GRANT_URL = URL.replace("/approval-withdrawal", "/approval-grant-status")
UNKNOWN_NONCE = "A" * 43
DETAILS = {
    "request_id": "req-example-1",
    "resource": "example-resource",
    "level": "read",
    "duration": "1h",
}


def _opt_in(row: dict[str, Any], wire: str | None) -> None:
    """Move the approval's originating binding (its stored reply route) to ``wire``."""
    stored = approval_row(row["id"])
    updated = sql_rows(
        "UPDATE curie.agent_channels SET reply_wire_version = :wire "
        "WHERE agent_id = :agent AND kind = :kind AND address = :address RETURNING id",
        {
            "wire": wire,
            "agent": stored["agent_id"],
            "kind": stored["reply_kind"],
            "address": stored["reply_channel"],
        },
    )
    assert len(updated) == 1, updated


def _outbox(row: dict[str, Any]) -> list[dict[str, Any]]:
    return [
        dict(found._mapping)
        for found in sql_rows(
            "SELECT delivery_id, approval_id, sequence, payload, status, attempts, "
            "next_attempt_at, last_error, terminal_reason, terminal_at "
            "FROM curie.approval_status_outbox WHERE approval_id = :id ORDER BY sequence",
            {"id": uuid.UUID(str(row["id"]))},
        )
    ]


def _payload(row: dict[str, Any], sequence: int, **fields: Any) -> dict[str, Any]:
    return {
        "approval_id": str(row["id"]),
        "request_id": None,
        "approval_state": "approved",
        "grant_state": None,
        "approver_display_name": None,
        "resource": None,
        "level": None,
        "duration": None,
        "sequence": sequence,
        **fields,
    }


def report(
    case: SimpleNamespace,
    row: dict[str, Any],
    grant_state: str = "applied",
    *,
    registration: SimpleNamespace | None = None,
    headers: dict[str, str] | None = None,
    **changes: Any,
) -> Any:
    return case.client.post(
        GRANT_URL,
        json=_body(case, row, grant_state=grant_state, **changes),
        headers=_auth(registration or case.access) if headers is None else headers,
    )


def _approved(case: SimpleNamespace, wire: str | None) -> dict[str, Any]:
    row, _ = _two_requests(case, 2)
    _opt_in(row, wire)
    answered = dm_answer(case, row["id"], NATIVE_A, channel=DM_CHANNEL)
    assert answered.status_code == 200, answered.text
    assert approval_row(row["id"])["status"] == "approved"
    return row


def _registration(tenant_id: uuid.UUID, agent_id: uuid.UUID, connector: str) -> SimpleNamespace:
    """A hosted registration of ``connector`` for any agent, with a fresh proxy key."""
    key = Ed25519PrivateKey.generate()
    found: list[HostedConnectorRegistration] = []

    async def body(factory: async_sessionmaker[AsyncSession]) -> None:
        async with factory() as session:
            row = await hosted_connectors.ensure_registration(
                session,
                tenant_id=tenant_id,
                agent_id=agent_id,
                connector=connector,
            )
            await session.execute(
                update(HostedConnectorRegistration)
                .where(HostedConnectorRegistration.id == row.id)
                .values(proxy_public_key=_public(key))
            )
            await session.commit()
            found.append(row)

    run(body)
    return SimpleNamespace(
        id=found[0].id,
        tenant_id=tenant_id,
        agent_id=agent_id,
        connector=connector,
        key=key,
    )


def _agent(tenant_id: uuid.UUID) -> uuid.UUID:
    agent_id = uuid.uuid4()
    sql_rows(
        "INSERT INTO curie.agents (id, name, tenant_id) VALUES (:id, :name, :tenant)",
        {"id": agent_id, "name": f"foreign-{agent_id.hex[:12]}", "tenant": tenant_id},
    )
    return agent_id


def _foreign(case: SimpleNamespace) -> dict[str, SimpleNamespace]:
    """Registrations that must never reach the owning agent's approvals."""
    tenant = uuid.UUID(case.scope["tenant"])
    other_tenant = uuid.uuid4()
    sql_rows(
        "INSERT INTO curie.tenants (id, deployment_id, status) "
        "VALUES (:id, gen_random_uuid()::text, 'active')",
        {"id": other_tenant},
    )
    return {
        "same-tenant-other-agent": _registration(tenant, _agent(tenant), CONNECTOR),
        "other-tenant": _registration(other_tenant, _agent(other_tenant), CONNECTOR),
        "other-connector": SimpleNamespace(
            **vars(case.other),
            agent_id=uuid.UUID(case.scope["agent"]),
            connector=OTHER_CONNECTOR,
        ),
    }


def _own_identity(registration: SimpleNamespace) -> dict[str, str]:
    return {
        "tenant_id": str(registration.tenant_id),
        "agent_id": str(registration.agent_id),
        "connector": registration.connector,
    }


def _same_refusal(response: Any, unknown: Any) -> None:
    assert response.status_code == 404, response.text
    assert response.json() == {"detail": "approval_not_found"}
    assert response.content == unknown.content
    for header in ("cache-control", "content-type", "content-length"):
        assert response.headers.get(header) == unknown.headers.get(header), header


def test_a_withdrawal_on_a_1_6_binding_queues_exactly_one_status_update(
    withdrawal_case: SimpleNamespace,
) -> None:
    case = withdrawal_case
    first, second = _two_requests(case, 2)
    _opt_in(first, "1.6")

    response = withdraw(case, first)

    assert response.status_code == 200, response.text
    [row] = _outbox(first)
    assert (row["sequence"], row["status"], row["attempts"]) == (2, "pending", 0)
    assert row["payload"] == _payload(first, 2, approval_state="withdrawn")
    retried = withdraw(case, first)
    assert retried.status_code == 200, retried.text
    assert _outbox(first) == [row]
    assert _outbox(second) == []


@pytest.mark.parametrize("wire", [None, "1.5"], ids=["null", "1.5"])
def test_a_withdrawal_on_an_older_wire_queues_nothing(
    withdrawal_case: SimpleNamespace,
    wire: str | None,
) -> None:
    case = withdrawal_case
    first, _ = _two_requests(case, 2)
    _opt_in(first, wire)

    response = withdraw(case, first)

    assert response.status_code == 200, response.text
    assert approval_row(first["id"])["status"] == "withdrawn"
    assert _outbox(first) == []


def test_grant_reports_take_the_next_sequence_with_a_fresh_delivery_id(
    withdrawal_case: SimpleNamespace,
) -> None:
    case = withdrawal_case
    row = _approved(case, "1.6")
    [approved] = _outbox(row)
    assert (approved["sequence"], approved["payload"]["approval_state"]) == (2, "approved")

    applied = report(case, row, "applied", **DETAILS)

    assert applied.status_code == 200, applied.text
    assert applied.headers["cache-control"] == "no-store"
    assert applied.json() == {
        "approval_state": "approved",
        "grant_state": "applied",
        "queued": True,
    }
    written = _outbox(row)
    assert [entry["sequence"] for entry in written] == [2, 3]
    assert written[1]["payload"] == _payload(row, 3, grant_state="applied", **DETAILS)
    assert (written[1]["status"], written[1]["attempts"]) == ("pending", 0)

    for sequence, state in ((4, "revoked"), (5, "expired"), (6, "failed")):
        response = report(case, row, state)
        assert response.status_code == 200, response.text
        assert response.json() == {
            "approval_state": "approved",
            "grant_state": state,
            "queued": True,
        }
        assert _outbox(row)[-1]["payload"] == _payload(row, sequence, grant_state=state)
    written = _outbox(row)
    assert [entry["sequence"] for entry in written] == [2, 3, 4, 5, 6]
    assert len({entry["delivery_id"] for entry in written[1:]}) == 4

    repeated = report(case, row, "failed")

    assert repeated.status_code == 200, repeated.text
    assert repeated.json() == {
        "approval_state": "approved",
        "grant_state": "failed",
        "queued": True,
    }
    assert _outbox(row) == written


def test_a_grant_report_retried_after_a_later_transition_is_already_recorded(
    withdrawal_case: SimpleNamespace,
) -> None:
    case = withdrawal_case
    row = _approved(case, "1.6")
    assert report(case, row, "applied", **DETAILS).status_code == 200
    assert report(case, row, "revoked").status_code == 200
    before = _outbox(row)
    assert [entry["sequence"] for entry in before] == [2, 3, 4]

    retried = report(case, row, "applied", **DETAILS)

    assert retried.status_code == 200, retried.text
    assert retried.json() == {
        "approval_state": "approved",
        "grant_state": "applied",
        "queued": True,
    }
    assert _outbox(row) == before
    assert [e["sequence"] for e in before if e["payload"]["grant_state"] == "applied"] == [3]

    fresh = report(case, row, "applied", **{**DETAILS, "request_id": "req-example-2"})

    assert fresh.status_code == 200, fresh.text
    assert fresh.json()["queued"] is True
    written = _outbox(row)
    assert [entry["sequence"] for entry in written] == [2, 3, 4, 5]
    assert written[:3] == before
    assert written[3]["payload"] == _payload(
        row, 5, grant_state="applied", **{**DETAILS, "request_id": "req-example-2"}
    )


@pytest.mark.parametrize("name", ["Ada Example", None], ids=["named", "unnamed"])
def test_a_grant_update_carries_the_resolved_approver_display_name(
    withdrawal_case: SimpleNamespace,
    name: str | None,
) -> None:
    case = withdrawal_case
    row, _ = _two_requests(case, 2)
    _opt_in(row, "1.6")
    updated = sql_rows(
        "UPDATE curie.principals SET display_name = :name "
        "WHERE tenant_id = :tenant AND idp_subject = :subject RETURNING id",
        {"name": name, "tenant": uuid.UUID(case.scope["tenant"]), "subject": APPROVER_A},
    )
    assert len(updated) == 1, updated
    answered = dm_answer(case, row["id"], NATIVE_A, channel=DM_CHANNEL)
    assert answered.status_code == 200, answered.text
    [approved] = _outbox(row)
    assert approved["payload"]["approver_display_name"] == name

    for sequence, state in ((3, "applied"), (4, "revoked")):
        assert report(case, row, state).status_code == 200
        assert _outbox(row)[-1]["payload"] == _payload(
            row, sequence, grant_state=state, approver_display_name=name
        )


@pytest.mark.parametrize("wire", ["1.5", None], ids=["approved-on-1.5", "approved-on-null"])
def test_a_grant_update_names_the_approver_of_an_approval_resolved_before_the_opt_in(
    withdrawal_case: SimpleNamespace,
    wire: str | None,
) -> None:
    case = withdrawal_case
    row, _ = _two_requests(case, 2)
    _opt_in(row, wire)
    updated = sql_rows(
        "UPDATE curie.principals SET display_name = 'Ada Example' "
        "WHERE tenant_id = :tenant AND idp_subject = :subject RETURNING id",
        {"tenant": uuid.UUID(case.scope["tenant"]), "subject": APPROVER_A},
    )
    assert len(updated) == 1, updated
    answered = dm_answer(case, row["id"], NATIVE_A, channel=DM_CHANNEL)
    assert answered.status_code == 200, answered.text
    # Approved on an older wire: no approved update, so nothing to copy a name from.
    assert _outbox(row) == []
    _opt_in(row, "1.6")

    applied = report(case, row, "applied", **DETAILS)

    assert applied.status_code == 200, applied.text
    assert applied.json()["queued"] is True
    [written] = _outbox(row)
    assert written["payload"] == _payload(
        row, 2, grant_state="applied", approver_display_name="Ada Example", **DETAILS
    )


def test_a_grant_report_from_another_tenant_or_agent_is_404_and_writes_nothing(
    withdrawal_case: SimpleNamespace,
) -> None:
    case = withdrawal_case
    row = _approved(case, "1.6")
    owned = report(case, row, "applied")
    assert owned.status_code == 200, owned.text
    assert owned.json()["queued"] is True
    before = _outbox(row)
    assert [entry["sequence"] for entry in before] == [2, 3]
    unknown = report(case, row, "revoked", nonce=UNKNOWN_NONCE)
    assert unknown.status_code == 404, unknown.text

    for label, foreign in _foreign(case).items():
        response = report(
            case,
            row,
            "revoked",
            registration=foreign,
            **_own_identity(foreign),
        )
        _same_refusal(response, unknown)
        assert _outbox(row) == before, label
    assert approval_row(row["id"])["status"] == "approved"


def test_a_withdrawal_from_another_tenant_or_agent_is_404_and_writes_nothing(
    withdrawal_case: SimpleNamespace,
) -> None:
    case = withdrawal_case
    row, _ = _two_requests(case, 2)
    _opt_in(row, "1.6")
    unknown = withdraw(case, row, nonce=UNKNOWN_NONCE)
    assert unknown.status_code == 404, unknown.text

    for label, foreign in _foreign(case).items():
        response = withdraw(case, row, registration=foreign, **_own_identity(foreign))
        _same_refusal(response, unknown)
        still_pending(row["id"])
        assert _outbox(row) == [], label


def test_a_grant_report_on_an_unapproved_approval_is_refused(
    withdrawal_case: SimpleNamespace,
) -> None:
    case = withdrawal_case
    row, _ = _two_requests(case, 2)
    _opt_in(row, "1.6")

    pending = report(case, row, "applied")

    assert pending.status_code == 409, pending.text
    assert pending.headers["cache-control"] == "no-store"
    assert pending.json() == {"detail": {"code": "approval_not_approved", "status": "pending"}}
    assert _outbox(row) == []

    assert withdraw(case, row).status_code == 200
    [withdrawn] = _outbox(row)
    after = report(case, row, "applied")
    assert after.status_code == 409, after.text
    assert after.json() == {"detail": {"code": "approval_not_approved", "status": "withdrawn"}}
    assert _outbox(row) == [withdrawn]


def test_a_grant_report_with_a_mismatched_identity_or_body_is_refused(
    withdrawal_case: SimpleNamespace,
) -> None:
    case = withdrawal_case
    row = _approved(case, "1.6")
    before = _outbox(row)
    assert len(before) == 1

    refusals = [
        (report(case, row, tenant_id=str(uuid.uuid4())), 403, {"detail": "binding_mismatch"}),
        (report(case, row, agent_id=str(uuid.uuid4())), 403, {"detail": "binding_mismatch"}),
        (report(case, row, connector=OTHER_CONNECTOR), 403, {"detail": "binding_mismatch"}),
        (report(case, row, headers={}), 401, {"detail": "invalid_proxy_auth"}),
    ]
    for response, code, detail in refusals:
        assert response.status_code == code, response.text
        assert response.json() == detail
        assert _outbox(row) == before
    for response in (
        report(case, row, approval_id=str(row["id"])),
        report(case, row, "pending"),
        report(case, row, resource=""),
    ):
        assert response.status_code == 422, response.text
        assert _outbox(row) == before


def test_a_grant_report_on_an_older_wire_is_accepted_and_queues_nothing(
    withdrawal_case: SimpleNamespace,
) -> None:
    case = withdrawal_case
    row = _approved(case, None)
    assert _outbox(row) == []

    response = report(case, row, "applied", **DETAILS)

    assert response.status_code == 200, response.text
    assert response.json() == {
        "approval_state": "approved",
        "grant_state": "applied",
        "queued": False,
    }
    assert _outbox(row) == []
