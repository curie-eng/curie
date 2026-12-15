"""Worker delivery of reply wire 1.6 approval status updates (ADR 0309 decisions 3.4 and 4.4).

The API records every approval transition after the pause (approved, rejected,
expired, and later connector withdrawal and grant transitions) as one
``approval_status_outbox`` row, in the transaction that commits the transition
(``curie_api.approval_status_outbox.enqueue_approval_status``). This loop
delivers each row as a status-only ``ReplyUpdate`` (version 1.6, the row's
``delivery_id`` and its ``approval_status`` payload, no answer fields) to the
approval's stored reply route, through the worker's one authenticated egress
(the reply sink router and its HTTP adapter). The API never holds adapter
credentials.

Per row, in order:

1. The binding is re-read at delivery time: the approval's agent, kind,
   address, adapter and endpoint must still name a binding on reply wire 1.6.
   A removed, replaced or downgraded binding drops the row (terminal,
   ``wire_version_downgraded``) and nothing is sent.
2. A route whose adapter does not declare reply wire 1.6 (the Slack sink, the
   cluster message relay) drops the row (``adapter_unsupported``).
3. Otherwise the update is sent. Success marks it ``delivered``. A refusal no
   retry can change (a 4xx other than 408 and 429, including an unaddressable
   target, a deleted thread and a missing adapter credential) marks it
   ``failed`` at once. Any other failure counts an
   attempt and backs off exponentially; the fifth failed attempt marks it
   ``failed`` with its last error.

An attempt is counted when its lease is taken, before anything is sent, so a
worker that dies mid-send still spends one of the five. A row whose fifth
lease expires unsettled is marked ``failed`` (``retry_limit``) by the next
claim instead of being sent a sixth time.

A retry reuses the row's ``delivery_id`` and ``sequence``, which adapters
dedupe and order on. A row is never sent while an earlier ``sequence`` of the
same approval is still pending, so updates leave in order. Rows are leased with
``FOR UPDATE SKIP LOCKED``, so replicas never send one row concurrently.
"""

from __future__ import annotations

import asyncio
import logging
import re
import uuid
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import timedelta
from typing import Final, Protocol

from channel_protocol.reply import (
    APPROVAL_STATUS_REPLY_WIRE_VERSION,
    ApprovalStatusUpdate,
    ReplyTarget,
    ReplyUpdate,
)
from curie_channel_gateway.reply_errors import (
    RejectedAdapterResponseError,
    reply_error_response,
)
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine

from .reply_sink import ReplySink, TargetRoute

logger = logging.getLogger(__name__)

_SAFE_SCHEMA = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")

MAX_ATTEMPTS: Final = 5
"""Total delivery attempts per row (ADR 0309 decision 3.4)."""

DROPPED_WIRE_VERSION_DOWNGRADED: Final = "wire_version_downgraded"
DROPPED_ADAPTER_UNSUPPORTED: Final = "adapter_unsupported"
FAILED_REFUSED: Final = "refused"
FAILED_RETRY_LIMIT: Final = "retry_limit"

# Statuses a retry can change: request timeout and rate limiting.
_RETRYABLE_CLIENT_STATUSES: Final = frozenset({408, 429})


class ApprovalStatusDeliveryError(RuntimeError):
    """A lease or settlement lost its compare and set."""


class NoticeRefs(Protocol):
    """The remembered pause-notice ref of a ref-less approval (the card store)."""

    async def read_notice_ref(self, approval_id: str) -> str | None: ...


@dataclass(frozen=True)
class ApprovalStatusWork:
    """One leased outbox row: the update and the stored route it goes to."""

    delivery_id: uuid.UUID
    approval_id: uuid.UUID
    sequence: int
    attempts: int
    approval_status: ApprovalStatusUpdate
    reply_kind: str
    reply_channel: str
    conversation_id: str | None
    reply_placeholder: str | None
    route: TargetRoute
    # The binding's current reply wire for the stored route; None when the
    # binding is gone or no longer matches that route.
    binding_wire_version: str | None


def is_refusal(exc: BaseException) -> bool:
    """Whether a delivery error is one no retry can change.

    The status is the one the adapter answered when the sender recorded it,
    else the status the gateway's error table gives the error's type (a
    missing adapter credential is 403, an unaddressable target 400). A 4xx
    other than 408 and 429 is a refusal; a 5xx, a connection failure or an
    unmapped error is transient.
    """

    status = exc.status if isinstance(exc, RejectedAdapterResponseError) else None
    if status is None and isinstance(exc, Exception):
        status, _ = reply_error_response(exc)
    return status is not None and 400 <= status < 500 and status not in _RETRYABLE_CLIENT_STATUSES


def error_summary(exc: BaseException) -> str:
    """What the row keeps of a failure: its type and HTTP status, never its message.

    A transport message can carry the endpoint, and an endpoint can carry
    credentials (userinfo or a query token), so none of it is persisted.
    """

    status = exc.status if isinstance(exc, RejectedAdapterResponseError) else None
    return type(exc).__name__ if status is None else f"{type(exc).__name__} status={status}"


def backoff(attempts: int, *, base_seconds: float = 2.0, cap_seconds: float = 300.0) -> timedelta:
    """The wait before the next attempt after ``attempts`` failed ones."""

    return timedelta(seconds=min(cap_seconds, base_seconds * (2 ** max(0, attempts - 1))))


class PostgresApprovalStatusStore:
    """Leases due outbox rows one at a time and settles them."""

    def __init__(
        self,
        engine: AsyncEngine,
        *,
        schema: str,
        lease_owner: str,
        lease_seconds: int = 60,
        backoff_base_seconds: float = 2.0,
    ) -> None:
        if not _SAFE_SCHEMA.fullmatch(schema):
            raise ValueError("approval status database schema is invalid")
        if not lease_owner:
            raise ValueError("approval status lease owner is required")
        if lease_seconds <= 0 or backoff_base_seconds <= 0:
            raise ValueError("approval status lease and backoff must be positive")
        self._engine = engine
        self._outbox = f'"{schema}".approval_status_outbox'
        self._approvals = f'"{schema}".approvals'
        self._channels = f'"{schema}".agent_channels'
        self._lease_owner = lease_owner
        self._lease_seconds = lease_seconds
        self._backoff_base = backoff_base_seconds

    async def claim(self) -> ApprovalStatusWork | None:
        """Lease the oldest due row whose earlier sequences have settled."""

        claim = text(
            f"""
            SELECT o.delivery_id, o.approval_id, o.sequence, o.attempts, o.payload,
                   a.reply_kind, a.reply_channel, a.reply_endpoint, a.reply_adapter,
                   a.conversation_id, a.reply_placeholder,
                   (
                       SELECT c.reply_wire_version
                         FROM {self._channels} c
                        WHERE c.agent_id = a.agent_id
                          AND c.kind = a.reply_kind
                          AND c.address = a.reply_channel
                          AND c.adapter IS NOT DISTINCT FROM a.reply_adapter
                          AND c.endpoint IS NOT DISTINCT FROM a.reply_endpoint
                        ORDER BY c.id
                        LIMIT 1
                   ) AS binding_wire_version
              FROM {self._outbox} o
              JOIN {self._approvals} a ON a.id = o.approval_id
             WHERE o.status = 'pending'
               AND o.attempts < :max_attempts
               AND o.next_attempt_at <= now()
               AND (o.lease_expires_at IS NULL OR o.lease_expires_at < now())
               AND NOT EXISTS (
                   SELECT 1 FROM {self._outbox} earlier
                    WHERE earlier.approval_id = o.approval_id
                      AND earlier.sequence < o.sequence
                      AND earlier.status = 'pending'
               )
             ORDER BY o.next_attempt_at, o.created_at, o.delivery_id
             FOR UPDATE OF o SKIP LOCKED
             LIMIT 1
            """
        )
        exhausted = text(
            f"""
            UPDATE {self._outbox}
               SET status = 'failed',
                   terminal_at = now(),
                   terminal_reason = :reason,
                   last_error = COALESCE(last_error, 'lease expired unsettled'),
                   lease_owner = NULL,
                   lease_expires_at = NULL,
                   updated_at = now()
             WHERE status = 'pending'
               AND attempts >= :max_attempts
               AND lease_expires_at < now()
            """
        )
        lease = text(
            f"""
            UPDATE {self._outbox}
               SET lease_owner = :owner,
                   lease_expires_at = now() + :lease,
                   attempts = attempts + 1,
                   updated_at = now()
             WHERE delivery_id = :delivery_id AND status = 'pending'
         RETURNING attempts
            """
        )
        async with self._engine.begin() as connection:
            await connection.execute(
                exhausted, {"reason": FAILED_RETRY_LIMIT, "max_attempts": MAX_ATTEMPTS}
            )
            row = (
                (await connection.execute(claim, {"max_attempts": MAX_ATTEMPTS}))
                .mappings()
                .first()
            )
            if row is None:
                return None
            attempts = (
                await connection.execute(
                    lease,
                    {
                        "owner": self._lease_owner,
                        "lease": timedelta(seconds=self._lease_seconds),
                        "delivery_id": row["delivery_id"],
                    },
                )
            ).scalar_one()
        return ApprovalStatusWork(
            delivery_id=uuid.UUID(str(row["delivery_id"])),
            approval_id=uuid.UUID(str(row["approval_id"])),
            sequence=int(row["sequence"]),
            attempts=int(attempts),
            approval_status=ApprovalStatusUpdate.model_validate(row["payload"]),
            reply_kind=str(row["reply_kind"]),
            reply_channel=str(row["reply_channel"]),
            conversation_id=row["conversation_id"],
            reply_placeholder=row["reply_placeholder"],
            route=TargetRoute(
                endpoint=row["reply_endpoint"],
                adapter=row["reply_adapter"],
                reply_wire_version=row["binding_wire_version"],
            ),
            binding_wire_version=row["binding_wire_version"],
        )

    @asynccontextmanager
    async def binding_held(self, work: ApprovalStatusWork) -> AsyncIterator[str | None]:
        """The stored route's current binding wire, share-locked until the block exits.

        Held across the send, so a binding change waits for an in-flight
        delivery and no 1.6 body leaves after a downgrade or removal commits.
        """

        async with self._engine.begin() as connection:
            wire = (
                await connection.execute(
                    text(
                        f"""
                        SELECT c.reply_wire_version
                          FROM {self._approvals} a
                          JOIN {self._channels} c
                            ON c.agent_id = a.agent_id
                           AND c.kind = a.reply_kind
                           AND c.address = a.reply_channel
                           AND c.adapter IS NOT DISTINCT FROM a.reply_adapter
                           AND c.endpoint IS NOT DISTINCT FROM a.reply_endpoint
                         WHERE a.id = :approval_id
                         ORDER BY c.id
                         LIMIT 1
                           FOR SHARE OF c
                        """
                    ),
                    {"approval_id": work.approval_id},
                )
            ).scalar_one_or_none()
            yield wire

    async def _settle(
        self,
        work: ApprovalStatusWork,
        *,
        status: str,
        reason: str | None = None,
        error: str | None = None,
        wait: timedelta | None = None,
    ) -> None:
        """Release the lease with the row's outcome; refuses a lease it lost.

        ``status`` stays ``pending`` for a retry, with ``wait`` before the next
        attempt. A drop keeps the last recorded error.
        """

        async with self._engine.begin() as connection:
            settled = (
                await connection.execute(
                    text(
                        f"""
                        UPDATE {self._outbox}
                           SET status = CAST(:status AS text),
                               terminal_at = CASE WHEN CAST(:status AS text) = 'pending'
                                                  THEN NULL ELSE now() END,
                               terminal_reason = CAST(:reason AS text),
                               last_error = CASE WHEN CAST(:status AS text) = 'dropped'
                                                 THEN last_error
                                                 ELSE CAST(:error AS text) END,
                               next_attempt_at = CASE
                                   WHEN CAST(:wait AS interval) IS NULL THEN next_attempt_at
                                   ELSE now() + CAST(:wait AS interval) END,
                               lease_owner = NULL,
                               lease_expires_at = NULL,
                               updated_at = now()
                         WHERE delivery_id = :delivery_id
                           AND status = 'pending'
                           AND lease_owner = :owner
                     RETURNING delivery_id
                        """
                    ),
                    {
                        "delivery_id": work.delivery_id,
                        "owner": self._lease_owner,
                        "status": status,
                        "reason": reason,
                        "error": None if error is None else error[:2000],
                        "wait": wait,
                    },
                )
            ).scalar_one_or_none()
        if settled is None:
            raise ApprovalStatusDeliveryError("approval status lease was lost before settling")

    async def mark_delivered(self, work: ApprovalStatusWork) -> None:
        await self._settle(work, status="delivered")

    async def mark_dropped(self, work: ApprovalStatusWork, *, reason: str) -> None:
        await self._settle(work, status="dropped", reason=reason)

    async def record_failure(
        self, work: ApprovalStatusWork, *, error: str, refused: bool
    ) -> str:
        """Settle one failed attempt (counted at claim); returns the row's status afterwards."""

        attempts = work.attempts
        if refused or attempts >= MAX_ATTEMPTS:
            await self._settle(
                work,
                status="failed",
                reason=FAILED_REFUSED if refused else FAILED_RETRY_LIMIT,
                error=error,
            )
            return "failed"
        await self._settle(
            work,
            status="pending",
            error=error,
            wait=backoff(attempts, base_seconds=self._backoff_base),
        )
        return "pending"


class ApprovalStatusDeliveryLoop:
    """Deliver each owed approval status update, then poll for the next."""

    def __init__(
        self,
        *,
        store: PostgresApprovalStatusStore,
        replies: ReplySink,
        notice_refs: NoticeRefs | None = None,
        interval_seconds: float = 2.0,
        batch_limit: int = 16,
    ) -> None:
        if interval_seconds <= 0 or batch_limit <= 0:
            raise ValueError("approval status interval and batch limit must be positive")
        self._store = store
        self._replies = replies
        self._notice_refs = notice_refs
        self._interval = interval_seconds
        self._batch_limit = batch_limit

    def _accepts(self, work: ApprovalStatusWork) -> bool:
        check = getattr(self._replies, "accepts_approval_status", None)
        return bool(check(work.reply_kind, work.route)) if check is not None else False

    async def _reply_ref(self, work: ApprovalStatusWork) -> str | None:
        """The pause notice's handle: the stored placeholder, else the remembered ref."""

        if work.reply_placeholder:
            return work.reply_placeholder
        if self._notice_refs is None:
            return None
        try:
            return await self._notice_refs.read_notice_ref(str(work.approval_id))
        except Exception as exc:  # noqa: BLE001 - a missing ref only means reply_ref is None
            logger.warning(
                "reading the notice ref for approval %s failed: %s", work.approval_id, exc
            )
            return None

    async def deliver_one(self) -> bool:
        """Settle one due row; False when none is due."""

        work = await self._store.claim()
        if work is None:
            return False
        if work.binding_wire_version != APPROVAL_STATUS_REPLY_WIRE_VERSION:
            await self._store.mark_dropped(work, reason=DROPPED_WIRE_VERSION_DOWNGRADED)
            logger.info(
                "approval status update dropped approval=%s sequence=%d reason=%s",
                work.approval_id, work.sequence, DROPPED_WIRE_VERSION_DOWNGRADED,
            )
            return True
        if not self._accepts(work):
            await self._store.mark_dropped(work, reason=DROPPED_ADAPTER_UNSUPPORTED)
            logger.info(
                "approval status update dropped approval=%s sequence=%d reason=%s",
                work.approval_id, work.sequence, DROPPED_ADAPTER_UNSUPPORTED,
            )
            return True
        reply_ref = await self._reply_ref(work)
        event = ReplyUpdate(
            version=APPROVAL_STATUS_REPLY_WIRE_VERSION,
            event="reply.update",
            target=ReplyTarget(
                kind=work.reply_kind,
                address=work.reply_channel,
                conversation_id=work.conversation_id,
                reply_ref=reply_ref,
            ),
            delivery_id=str(work.delivery_id),
            approval_status=work.approval_status,
        )
        failure: BaseException | None = None
        async with self._store.binding_held(work) as wire:
            # Rechecked at send time, under the lock: the claim's snapshot may
            # predate a downgrade that committed while the ref was read.
            if wire == APPROVAL_STATUS_REPLY_WIRE_VERSION:
                try:
                    await self._replies.emit(
                        event, route=work.route, best_effort_unreachable=False
                    )
                except Exception as exc:  # noqa: BLE001 - every failure is counted on the row
                    failure = exc
        if wire != APPROVAL_STATUS_REPLY_WIRE_VERSION:
            await self._store.mark_dropped(work, reason=DROPPED_WIRE_VERSION_DOWNGRADED)
            logger.info(
                "approval status update dropped approval=%s sequence=%d reason=%s",
                work.approval_id, work.sequence, DROPPED_WIRE_VERSION_DOWNGRADED,
            )
            return True
        if failure is not None:
            status = await self._store.record_failure(
                work, error=error_summary(failure), refused=is_refusal(failure)
            )
            logger.warning(
                "approval status update delivery failed approval=%s sequence=%d status=%s: %s",
                work.approval_id, work.sequence, status, type(failure).__name__,
            )
            return True
        await self._store.mark_delivered(work)
        logger.info(
            "approval status update delivered approval=%s sequence=%d",
            work.approval_id, work.sequence,
        )
        return True

    async def run_forever(self, shutdown: asyncio.Event) -> None:
        """Drain due rows each pass, bounded, until ``shutdown`` is set."""

        while not shutdown.is_set():
            for _ in range(self._batch_limit):
                try:
                    if not await self.deliver_one():
                        break
                except Exception:  # noqa: BLE001 - broad catch kept at a failure boundary
                    logger.exception("approval status delivery pass failed")
                    break
            try:
                await asyncio.wait_for(shutdown.wait(), timeout=self._interval)
            except TimeoutError:
                pass


__all__ = [
    "DROPPED_ADAPTER_UNSUPPORTED",
    "DROPPED_WIRE_VERSION_DOWNGRADED",
    "FAILED_REFUSED",
    "FAILED_RETRY_LIMIT",
    "MAX_ATTEMPTS",
    "ApprovalStatusDeliveryError",
    "ApprovalStatusDeliveryLoop",
    "ApprovalStatusWork",
    "PostgresApprovalStatusStore",
    "backoff",
    "error_summary",
    "is_refusal",
]
