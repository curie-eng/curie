"""The approval status outbox: the API half of reply wire 1.6 (ADR 0309 decisions 3 and 4).

Every approval transition after the pause (approved, rejected and expired here;
connector withdrawal and grant transitions later) is recorded by
``enqueue_approval_status`` in the SAME transaction that commits it, as one
``approval_status_outbox`` row carrying the next ``sequence``, a ``delivery_id``
minted once for the transition, and the display-only ``ApprovalStatusUpdate``
payload. The worker's approval status loop delivers each row to the approval's
stored reply route, retrying with the same ``delivery_id`` and ``sequence``.

A row is written only when the approval's originating binding (the agent, kind,
address, adapter and endpoint the approval stored at pause time) has opted into
reply wire 1.6. A binding on ``NULL`` or ``"1.5"``, one whose endpoint was
replaced, or one that no longer exists, owes nothing, and its adapter never
sees a 1.6 body. The worker re-reads the binding at delivery time, so an
opt-out after the row was written drops it there (ADR 0309 decision 3.4).

The payload carries no authority. ``approver_display_name`` comes only from
``approver_display_name`` below: the verified principal's display name, never a
native id, a principal id or an email address.
"""

from __future__ import annotations

import uuid
from typing import TYPE_CHECKING, Literal

from channel_protocol.reply import APPROVAL_STATUS_REPLY_WIRE_VERSION, ApprovalStatusUpdate
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from .models import AgentChannel, Approval, ApprovalStatusOutbox, Principal

if TYPE_CHECKING:
    from .approval_auth import AuthenticatedApprovalPrincipal

ApprovalTransitionState = Literal["approved", "rejected", "withdrawn", "expired"]
GrantTransitionState = Literal["applied", "revoked", "expired", "failed"]

# The pause notice is sequence 1 and the worker sends it itself (decision 4.1).
_PAUSE_SEQUENCE = 1


async def enqueue_approval_status(
    session: AsyncSession,
    approval_id: uuid.UUID,
    *,
    approval_state: ApprovalTransitionState,
    grant_state: GrantTransitionState | None = None,
    approver_display_name: str | None = None,
    request_id: str | None = None,
    resource: str | None = None,
    level: str | None = None,
    duration: str | None = None,
) -> uuid.UUID | None:
    """Record one approval status transition for delivery, inside the caller's transaction.

    Call it after the transition's own write and before that transaction
    commits, so the transition and its owed update commit or roll back
    together. It locks the approval row, so two transitions of one approval
    take consecutive sequences.

    Args:
        session: the transition's session, inside its open transaction.
        approval_id: the approval that transitioned.
        approval_state: its state after the transition. A grant transition
            passes ``"approved"`` with ``grant_state``.
        grant_state: the grant's new state, only alongside ``"approved"``.
        approver_display_name: from ``approver_display_name``; only on
            ``approved`` and ``rejected``.
        request_id, resource, level, duration: display details the transition
            carries, or None.

    Returns:
        The row's ``delivery_id``, or None when the approval's originating
        binding has not opted into reply wire 1.6 and nothing is owed.

    Raises:
        pydantic.ValidationError: the combination is not a valid
            ``ApprovalStatusUpdate`` (``grant_state`` without ``approved``).
    """

    approval = await session.scalar(
        select(Approval).where(Approval.id == approval_id).with_for_update()
    )
    if approval is None or approval.agent_id is None:
        return None
    opted_in = await session.scalar(
        select(AgentChannel.id).where(
            AgentChannel.agent_id == approval.agent_id,
            AgentChannel.kind == approval.reply_kind,
            AgentChannel.address == approval.reply_channel,
            AgentChannel.adapter.is_not_distinct_from(approval.reply_adapter),
            AgentChannel.endpoint.is_not_distinct_from(approval.reply_endpoint),
            AgentChannel.reply_wire_version == APPROVAL_STATUS_REPLY_WIRE_VERSION,
        )
    )
    if opted_in is None:
        return None
    if approval_state not in ("approved", "rejected"):
        approver_display_name = None
    previous = await session.scalar(
        select(func.max(ApprovalStatusOutbox.sequence)).where(
            ApprovalStatusOutbox.approval_id == approval_id
        )
    )
    sequence = (previous or _PAUSE_SEQUENCE) + 1
    payload = ApprovalStatusUpdate(
        approval_id=str(approval_id),
        request_id=request_id,
        approval_state=approval_state,
        grant_state=grant_state,
        approver_display_name=approver_display_name,
        resource=resource,
        level=level,
        duration=duration,
        sequence=sequence,
    )
    delivery_id = uuid.uuid4()
    session.add(
        ApprovalStatusOutbox(
            delivery_id=delivery_id,
            approval_id=approval_id,
            sequence=sequence,
            payload=payload.model_dump(mode="json"),
        )
    )
    await session.flush()
    return delivery_id


async def approver_display_name(
    session: AsyncSession, principal: AuthenticatedApprovalPrincipal
) -> str | None:
    """The verified approver's display name, or None (ADR 0309 decision 5.3).

    Only a principal whose credential names a verified ``principal_id`` (today,
    a console session) has a name, read from that principal in its own tenant.
    Everything else, and a blank name, is None: never the subject, a native id
    or an email address.
    """

    if principal.principal_id is None or principal.tenant_id is None:
        return None
    name = await session.scalar(
        select(Principal.display_name).where(
            Principal.id == principal.principal_id,
            Principal.tenant_id == principal.tenant_id,
        )
    )
    if name is None or not name.strip():
        return None
    return name.strip()


__all__ = [
    "ApprovalTransitionState",
    "GrantTransitionState",
    "approver_display_name",
    "enqueue_approval_status",
]
