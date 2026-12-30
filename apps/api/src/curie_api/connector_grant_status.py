"""A connector reports a grant transition of the approval it issued (#6278).

An approved request becomes a grant the connector applies, and later revokes,
lets expire, or fails to apply. A reply wire 1.6 binding renders that grant
state beside the approval it answered (ADR 0309 decision 4.3), so the
connector reports each transition here and the API queues one status-only
update for the worker to deliver, even after the turn completed.

The report is scoped strictly to the authenticated registration's agent,
tenant and connector (ADR 0309 decision 5.2): the body repeats that identity
and names the approval only by the ticket nonce the connector issued, through
the same stored correlation a withdrawal uses. Another tenant's or another
agent's approval, and another connector's, is the same 404 as an unknown one.
The report is display-only: it changes no approval, mints or redeems no grant,
and no authority flows from it.
"""

from __future__ import annotations

import logging
import uuid
from dataclasses import dataclass
from typing import Any

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from .approval_status_outbox import (
    GrantTransitionState,
    approver_display_name,
    enqueue_approval_status,
)
from .connector_withdrawal import ConnectorApprovalRefused, correlated_approval, require_bound
from .crud.approvals import RECOVERY_AUDIT_ACTION
from .identity.http_approval import verified_capsule
from .identity.http_invocation import HttpInvocationRuntime
from .models import (
    Approval,
    ApprovalAuditEntry,
    ApprovalStatus,
    ApprovalStatusOutbox,
    HostedConnectorRegistration,
)
from .schemas.connectors import ApprovalGrantStatusRequest

logger = logging.getLogger(__name__)

_DETAILS = ("grant_state", "request_id", "resource", "level", "duration")


@dataclass(frozen=True, slots=True)
class GrantStatusReport:
    """One accepted report. ``queued`` is whether an update is owed for it."""

    approval_id: uuid.UUID
    grant_state: GrantTransitionState
    queued: bool
    delivery_id: uuid.UUID | None


async def _verified_approver(
    session: AsyncSession,
    row: Approval,
    registration: HostedConnectorRegistration,
    runtime: HttpInvocationRuntime | None,
) -> dict[str, Any]:
    """The principal the approving answer verified, as ``approver_display_name`` takes it.

    The same principal #6277's approved transition named, read back from the
    approval itself, so the name holds whether or not the binding was on reply
    wire 1.6 when it was approved: the approver principal sealed into a
    selected row's identity capsule, else the console principal the approving
    audit entry records. Neither is None, which resolves no name.
    """
    if row.identity_context is not None:
        capsule = None if runtime is None else verified_capsule(runtime, row)
        if capsule is None or capsule.actor_principal is None or capsule.actor_scope is None:
            return {"principal_id": None, "tenant_id": None}
        return {
            "principal_id": uuid.UUID(capsule.actor_principal.principal_id),
            "tenant_id": capsule.actor_scope.tenant_id,
        }
    evidence = await session.scalar(
        select(ApprovalAuditEntry.evidence)
        .where(
            ApprovalAuditEntry.approval_id == row.id,
            ApprovalAuditEntry.action.in_(("resolved", RECOVERY_AUDIT_ACTION)),
            ApprovalAuditEntry.decision == ApprovalStatus.approved.value,
            ApprovalAuditEntry.authorized.is_(True),
        )
        .order_by(ApprovalAuditEntry.created_at.desc())
        .limit(1)
    )
    actor = (evidence or {}).get("authenticated_actor") or {}
    principal_id = actor.get("principal_id") if actor.get("kind") == "console" else None
    return {
        "principal_id": None if principal_id is None else uuid.UUID(principal_id),
        "tenant_id": registration.tenant_id,
    }


async def report_grant_status(
    session: AsyncSession,
    registration: HostedConnectorRegistration,
    request: ApprovalGrantStatusRequest,
    *,
    runtime: HttpInvocationRuntime | None,
) -> GrantStatusReport:
    """Queue the reported grant transition inside the caller's open transaction.

    Raises ``ConnectorApprovalRefused`` for an unknown correlation (404) or an
    approval that is not ``approved`` (409 with its status). A report identical
    to any earlier report of the approval (same grant state, request id,
    resource, level and duration) is already recorded: it writes nothing and
    answers with that row's delivery id.
    """
    found = list(
        await session.scalars(
            select(Approval.id).where(correlated_approval(registration, request.nonce)).limit(2)
        )
    )
    # The nonce is single use per agent; two rows would mean the stored
    # correlation is ambiguous, so neither is reported on.
    if len(found) != 1:
        raise ConnectorApprovalRefused(404, "approval_not_found")
    row = (
        await session.execute(
            select(Approval)
            .where(Approval.id == found[0], correlated_approval(registration, request.nonce))
            .with_for_update()
            .execution_options(populate_existing=True)
        )
    ).scalar_one_or_none()
    if row is None:
        raise ConnectorApprovalRefused(404, "approval_not_found")
    if row.status != ApprovalStatus.approved:
        raise ConnectorApprovalRefused(409, "approval_not_approved", status=str(row.status))

    earlier = (
        await session.execute(
            select(ApprovalStatusOutbox.delivery_id, ApprovalStatusOutbox.payload)
            .where(ApprovalStatusOutbox.approval_id == row.id)
            .order_by(ApprovalStatusOutbox.sequence)
        )
    ).all()
    for recorded in earlier:
        if recorded.payload.get("approval_state") == "approved" and all(
            recorded.payload.get(name) == getattr(request, name) for name in _DETAILS
        ):
            return GrantStatusReport(row.id, request.grant_state, True, recorded.delivery_id)
    resolved_name = await approver_display_name(
        session, **await _verified_approver(session, row, registration, runtime)
    )

    delivery_id = await enqueue_approval_status(
        session,
        row.id,
        approval_state="approved",
        grant_state=request.grant_state,
        approver_display_name=resolved_name,
        request_id=request.request_id,
        resource=request.resource,
        level=request.level,
        duration=request.duration,
    )
    return GrantStatusReport(row.id, request.grant_state, delivery_id is not None, delivery_id)


async def record_grant_status(
    state: Any,
    registration: HostedConnectorRegistration,
    request: ApprovalGrantStatusRequest,
) -> GrantStatusReport:
    """Bind, then report one grant transition in its own transaction.

    The approval row is only locked, never modified, so no identity fence or
    reseal is needed. Raises ``ConnectorApprovalRefused`` with nothing written
    for a mismatched identity (403), an unknown correlation (404), an approval
    that is not approved (409) or an unavailable database (503).
    """
    require_bound(registration, request)
    try:
        async with state.sessionmaker() as session, session.begin():
            return await report_grant_status(
                session, registration, request, runtime=_identity_runtime(state),
            )
    except ConnectorApprovalRefused:
        raise
    except Exception as error:  # noqa: BLE001 - SQL and provider details never cross.
        logger.warning("grant status report unavailable (%s)", type(error).__name__)
        raise ConnectorApprovalRefused(503, "authority_unavailable") from None


def _identity_runtime(state: Any) -> HttpInvocationRuntime | None:
    runtime = getattr(state, "http_identity_runtime", None)
    return runtime if type(runtime) is HttpInvocationRuntime else None


__all__ = ["GrantStatusReport", "record_grant_status", "report_grant_status"]
