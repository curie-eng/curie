"""One-shot co-worker team backfill and legacy reconciliation (ADR 0307)."""

from __future__ import annotations

import uuid
from dataclasses import dataclass

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker


@dataclass(frozen=True)
class Phase1Result:
    ran: bool
    teams_created: int
    work_types_created: int


@dataclass(frozen=True)
class BackfillBatch:
    teams_created: int
    work_types_created: int
    legacy_policies_reconciled: int
    work_items_updated: int
    work_items_untyped: int
    skipped_no_team: int
    skipped_deleted_work_type: int
    remaining: int


async def backfill_agents_phase1(sessions: async_sessionmaker[AsyncSession]) -> Phase1Result:
    raise NotImplementedError


async def reconcile_legacy_policy_writes_in(session: AsyncSession) -> int | None:
    raise NotImplementedError


async def backfill_work_items_batch(
    sessions: async_sessionmaker[AsyncSession],
    *,
    tenant_id: uuid.UUID | None,
    batch_size: int,
) -> BackfillBatch:
    raise NotImplementedError
