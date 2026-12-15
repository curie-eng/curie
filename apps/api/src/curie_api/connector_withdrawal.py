"""A connector withdraws the exact pending approval it issued (#6310).

A requester can withdraw a request inside the connector that prepared it.
Before this module the connector had no way to tell Curie, so the approval
stayed pending, kept reminding its approver and held the suspended session
until its deadline. Withdrawal is neither an approver's decision (ADR 0106) nor
a deadline lapse: it is its own terminal state, ``withdrawn``.

The connector names the request by the identity it issued before any card
existed: its preparation ticket's tenant, agent, connector and single-use
nonce. The approval stored that nonce at creation, in ``selection_nonce`` on a
dynamic row (ADR 0271) or in ``source_provenance`` on a provenance-only row
(ADR 0297), each beside the connector name. Nothing here selects by resource,
summary text or recency.

``withdraw_connector_approval`` is the one transition. It serializes with every
answer, expiry and other withdrawal on the approval row lock, so exactly one
terminal outcome wins and an earlier one is never overwritten. A sealed row
(HTTP identity) changes under the identity writer and is resealed in the same
commit, exactly like ``identity.http_approval.expire_http_approval``. The
winning transaction clears reminders, appends one ``withdrawn`` audit row and,
through ``settle_withdrawn``, queues the status-only ``withdrawn`` update a
reply wire 1.6 binding is owed (ADR 0309 decision 4.2). No grant can follow:
only ``approved`` rows mint or redeem.

The wake is published after the commit through ``ResumeQueue.enqueue_approval``,
the same publisher answers and expiry use. A failed or unknown publish leaves
``resumed_at`` NULL, which the resume reconciler retries, so the suspended
turn ends once even across a restart between commit and wake.
"""

from __future__ import annotations

import logging
import uuid
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

from curie_internal import identity_approval as wire
from sqlalchemy import and_, or_, select
from sqlalchemy.ext.asyncio import AsyncSession

from . import identity_fence
from .approval_status_outbox import enqueue_approval_status
from .connector_proofs import connector_audience
from .crud import approvals as approvals_crud
from .identity.http_approval import (
    approval_is_selected,
    approval_record_digest,
    verified_capsule,
)
from .identity.http_invocation import HttpInvocationRuntime
from .models import Approval, ApprovalAuditEntry, ApprovalStatus, HostedConnectorRegistration
from .resumequeue import approval_trace_context
from .schemas.connectors import ApprovalTicketReference, ApprovalWithdrawalRequest

logger = logging.getLogger(__name__)

AUTHORIZER = "ConnectorWithdrawal"


class ConnectorApprovalRefused(Exception):  # noqa: N818 - a bounded answer, not a fault.
    """A refusal that changed nothing. ``status`` is the terminal state it met, if any."""

    def __init__(self, http_status: int, code: str, *, status: str | None = None) -> None:
        super().__init__(code)
        self.http_status = http_status
        self.code = code
        self.status = status


@dataclass(frozen=True, slots=True)
class Withdrawal:
    """The committed withdrawn row. ``settled`` is False on an idempotent retry."""

    approval: Approval
    settled: bool


def _now() -> datetime:
    return datetime.now(UTC).replace(tzinfo=None)


def correlated_approval(registration: HostedConnectorRegistration, nonce: str) -> Any:
    """The stored correlation of exactly one issued request (#6310 decision 2)."""
    connector = registration.connector
    return and_(
        Approval.agent_id == registration.agent_id,
        Approval.purpose == "session",
        or_(
            and_(
                Approval.selection_mode == "dynamic",
                Approval.selection_connector == connector,
                Approval.selection_nonce == nonce,
            ),
            and_(
                Approval.source_provenance.is_not(None),
                Approval.source_provenance["connector"].astext == connector,
                Approval.source_provenance["nonce"].astext == nonce,
            ),
        ),
    )


def require_bound(
    registration: HostedConnectorRegistration, request: ApprovalTicketReference,
) -> None:
    """The request repeats the authenticated registration's own identity."""
    if (
        request.tenant_id != registration.tenant_id
        or request.agent_id != registration.agent_id
        or request.connector != registration.connector
    ):
        raise ConnectorApprovalRefused(403, "binding_mismatch")


async def _locate(
    session: AsyncSession, registration: HostedConnectorRegistration, nonce: str,
) -> uuid.UUID:
    found = list(
        await session.scalars(
            select(Approval.id).where(correlated_approval(registration, nonce)).limit(2)
        )
    )
    # The nonce is single use per agent (``approvals_*_nonce_key``); two rows
    # would mean the stored correlation is ambiguous, so neither is touched.
    if len(found) != 1:
        raise ConnectorApprovalRefused(404, "approval_not_found")
    return found[0]


async def _locked(
    session: AsyncSession, approval_id: uuid.UUID, registration: HostedConnectorRegistration,
    nonce: str,
) -> Approval:
    row = (
        await session.execute(
            select(Approval)
            .where(Approval.id == approval_id, correlated_approval(registration, nonce))
            .with_for_update()
            .execution_options(populate_existing=True)
        )
    ).scalar_one_or_none()
    if row is None:
        raise ConnectorApprovalRefused(404, "approval_not_found")
    return row


def _admit(row: Approval, now: datetime) -> bool:
    """True when the locked row may be withdrawn, False for an idempotent retry."""
    if row.status == ApprovalStatus.withdrawn:
        return False
    if row.status != ApprovalStatus.pending:
        raise ConnectorApprovalRefused(409, "approval_settled", status=str(row.status))
    if row.expires_at is not None and row.expires_at <= now:
        # The deadline already decided it; the expiry owner records that.
        raise ConnectorApprovalRefused(409, "approval_settled", status=ApprovalStatus.expired)
    return True


async def settle_withdrawn(
    session: AsyncSession, row: Approval, registration: HostedConnectorRegistration,
    *, now: datetime,
) -> None:
    """Record the withdrawal on a locked pending row inside the caller's transaction.

    Clears reminders and leaves the wake owed (``resumed_at`` NULL). Names no
    resolver: the requester is never recorded as an approver. The status
    update a reply wire 1.6 binding is owed (ADR 0309) is queued here, in this
    same transaction.
    """
    row.status = ApprovalStatus.withdrawn
    row.next_remind_at = None
    row.resolved_at = now
    row.resolved_by = None
    row.resolution_note = None
    session.add(ApprovalAuditEntry(
        approval_id=row.id, action="withdrawn",
        actor=connector_audience(registration.tenant_id, registration.id),
        actor_channel=None, principal_kind=None, authenticated=True, principal_subject=None,
        decision="withdrawn", authorizer=AUTHORIZER, authorized=True,
        reason="withdrawn by its issuing connector",
        evidence={
            "connector_id": str(registration.id),
            "connector": registration.connector,
            "correlation": "selection" if row.selection_mode == "dynamic" else "source",
        },
    ))
    await enqueue_approval_status(session, row.id, approval_state="withdrawn")


async def _withdraw_sealed(
    factory: Any, valkey: Any, runtime: HttpInvocationRuntime, approval_id: uuid.UUID,
    registration: HostedConnectorRegistration, nonce: str,
) -> Withdrawal:
    """Status, seal and audit commit together under the identity writer."""
    async with identity_fence.mutation(factory, valkey) as writer:
        async with writer.begin():
            row = await _locked(writer, approval_id, registration, nonce)
            now = _now()
            saved = verified_capsule(runtime, row)
            if saved is None:
                raise ConnectorApprovalRefused(503, "authority_unavailable")
            if not _admit(row, now):
                return Withdrawal(row, settled=False)
            await settle_withdrawn(writer, row, registration, now=now)
            await writer.flush()
            resealed = saved.model_dump()
            resealed.update(
                status=ApprovalStatus.withdrawn.value,
                key_id=runtime._signing_key[0],
                key_generation=runtime._signing_key[1],
                approval_record_sha256=approval_record_digest(row),
            )
            row.identity_context = wire.seal_approval_context(
                wire.ApprovalContextV1.model_validate(resealed), runtime._context_keys,
            )
            await writer.flush()
    return Withdrawal(row, settled=True)


async def _withdraw_legacy(
    factory: Any, runtime: HttpInvocationRuntime | None, approval_id: uuid.UUID,
    registration: HostedConnectorRegistration, nonce: str,
) -> Withdrawal:
    """An unsealed row, classified under the identity reader lock it commits in."""
    async with factory() as session, session.begin():
        await identity_fence.lock_identity_reader(session)
        row = await _locked(session, approval_id, registration, nonce)
        now = _now()
        if row.identity_context is not None:
            # Sealed since it was located: the sealing owner must change it.
            raise ConnectorApprovalRefused(503, "authority_unavailable")
        if not _admit(row, now):
            return Withdrawal(row, settled=False)
        if await approval_is_selected(session, row, runtime=runtime):
            raise ConnectorApprovalRefused(503, "authority_unavailable")
        await settle_withdrawn(session, row, registration, now=now)
    return Withdrawal(row, settled=True)


async def withdraw_connector_approval(
    state: Any, registration: HostedConnectorRegistration, request: ApprovalWithdrawalRequest,
) -> Withdrawal:
    """Withdraw the one pending approval this connector's ticket created, once.

    Raises ``ConnectorApprovalRefused`` with nothing changed for a mismatched identity
    (403), an unknown correlation (404), a different terminal outcome (409) or
    unavailable identity authority (503). A repeat of a committed withdrawal
    returns it again with ``settled`` False and writes nothing.
    """
    require_bound(registration, request)
    try:
        return await _withdraw(state, registration, request)
    except ConnectorApprovalRefused:
        raise
    except Exception as error:  # noqa: BLE001 - SQL, fence and provider details never cross.
        logger.warning("approval withdrawal unavailable (%s)", type(error).__name__)
        raise ConnectorApprovalRefused(503, "authority_unavailable") from None


async def _withdraw(
    state: Any, registration: HostedConnectorRegistration, request: ApprovalWithdrawalRequest,
) -> Withdrawal:
    factory = state.sessionmaker
    runtime: HttpInvocationRuntime | None = getattr(state, "http_identity_runtime", None)
    async with factory() as session:
        approval_id = await _locate(session, registration, request.nonce)
        sealed = (
            await session.scalar(
                select(Approval.identity_context.is_not(None)).where(Approval.id == approval_id)
            )
        )
    if sealed:
        if type(runtime) is not HttpInvocationRuntime:
            raise ConnectorApprovalRefused(503, "authority_unavailable")
        return await _withdraw_sealed(
            factory, state.valkey, runtime, approval_id, registration, request.nonce,
        )
    return await _withdraw_legacy(factory, runtime, approval_id, registration, request.nonce)


async def publish_withdrawal_wake(state: Any, approval: Approval) -> None:
    """Wake the suspended session after the commit; a failure leaves it owed.

    The resume reconciler retries an owed wake, so a failure here is logged and
    never reported to the connector, whose withdrawal already committed.
    """
    try:
        await state.resume_queue.enqueue_approval(
            approval.id, parent=approval_trace_context(approval),
        )
    except Exception as error:  # noqa: BLE001 - the withdrawal stands; the wake stays owed.
        logger.warning(
            "approval %s withdrawn; resume left owed to the reconciler (%s)",
            approval.id, type(error).__name__,
        )
        return
    try:
        async with state.sessionmaker() as session:
            await approvals_crud.mark_approval_resumed(session, approval.id)
    except Exception:  # noqa: BLE001 - a duplicate wake is absorbed by the done-marker.
        logger.warning("approval %s withdrawal resume appended; marking it failed", approval.id)
