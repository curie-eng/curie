"""One writer for the reply wire 1.6 approval status outbox (ADR 0309).

Every approval transition after the pause, whichever service commits it,
records its owed status update here, inside the transaction that commits the
transition: the API's resolve, recovery and expiry paths through
``curie_api.approval_status_outbox.enqueue_approval_status``, and the worker's
publication card expiry directly. Both use this one function, so the binding
check, the sequence and the row shape cannot drift apart.

A row is written only when the approval's stored reply route (agent, kind,
address, adapter and endpoint) still names a binding on reply wire 1.6. The
payload itself is the caller's: a ``channel_protocol`` ``ApprovalStatusUpdate``
dumped for the sequence this function assigns, so this package needs no
protocol dependency.
"""

from __future__ import annotations

import json
import re
import uuid
from collections.abc import Callable, Mapping
from typing import Any

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncSession

APPROVAL_STATUS_WIRE = "1.6"
PAUSE_SEQUENCE = 1
"""The pause notice is sequence 1, sent by the worker itself; outbox rows start at 2."""

_SAFE_SCHEMA = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


async def record_approval_status(
    connection: AsyncSession | AsyncConnection,
    approval_id: uuid.UUID,
    *,
    payload_for: Callable[[int], Mapping[str, Any]],
    schema: str = "curie",
) -> uuid.UUID | None:
    """Write one owed status update inside the caller's open transaction.

    Locks the approval row, so two transitions of one approval take
    consecutive sequences. Never commits or rolls back.

    Args:
        connection: the transition's session or connection, inside its transaction.
        approval_id: the approval that transitioned.
        payload_for: builds the JSON payload for the assigned sequence.
        schema: the database schema.

    Returns:
        The row's ``delivery_id``, or None when the approval's stored route
        does not name a reply wire 1.6 binding and nothing is owed.
    """

    if not _SAFE_SCHEMA.fullmatch(schema):
        raise ValueError("approval status database schema is invalid")
    approval = (
        await connection.execute(
            text(
                f'SELECT agent_id, reply_kind, reply_channel, reply_adapter, reply_endpoint '
                f'FROM "{schema}".approvals WHERE id = :id FOR UPDATE'
            ),
            {"id": approval_id},
        )
    ).mappings().first()
    if approval is None or approval["agent_id"] is None:
        return None
    opted_in = (
        await connection.execute(
            text(
                f'SELECT 1 FROM "{schema}".agent_channels '
                "WHERE agent_id = :agent AND kind = :kind AND address = :address "
                "AND adapter IS NOT DISTINCT FROM :adapter "
                "AND endpoint IS NOT DISTINCT FROM :endpoint "
                "AND reply_wire_version = :wire LIMIT 1"
            ),
            {
                "agent": approval["agent_id"],
                "kind": approval["reply_kind"],
                "address": approval["reply_channel"],
                "adapter": approval["reply_adapter"],
                "endpoint": approval["reply_endpoint"],
                "wire": APPROVAL_STATUS_WIRE,
            },
        )
    ).first()
    if opted_in is None:
        return None
    previous = (
        await connection.execute(
            text(
                f'SELECT max(sequence) FROM "{schema}".approval_status_outbox '
                "WHERE approval_id = :id"
            ),
            {"id": approval_id},
        )
    ).scalar_one_or_none()
    sequence = (previous or PAUSE_SEQUENCE) + 1
    payload = dict(payload_for(sequence))
    delivery_id = uuid.uuid4()
    await connection.execute(
        text(
            f'INSERT INTO "{schema}".approval_status_outbox '
            "(delivery_id, approval_id, sequence, payload) "
            "VALUES (:delivery_id, :approval_id, :sequence, CAST(:payload AS jsonb))"
        ),
        {
            "delivery_id": delivery_id,
            "approval_id": approval_id,
            "sequence": sequence,
            "payload": json.dumps(payload),
        },
    )
    return delivery_id


__all__ = ["APPROVAL_STATUS_WIRE", "PAUSE_SEQUENCE", "record_approval_status"]
