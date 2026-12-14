"""Co-worker team backfill route (ADR 0307).

Lives apart from ``coworker_teams`` so the backfill package never shares a
router file with the teams HTTP package. Same prefix, same dependencies.
"""

from __future__ import annotations

from typing import Annotated, Any

from fastapi import APIRouter, Depends, Request, Response
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from .. import coworker_backfill
from ..auth import AdministrativeActor, CallerTenantDep, require_administrator
from ..schemas.coworker_teams import CoworkerTeamBackfillIn, CoworkerTeamBackfillOut

AdministratorDep = Annotated[AdministrativeActor, Depends(require_administrator)]

router = APIRouter(
    prefix="/coworker-teams",
    tags=["coworker-teams"],
    dependencies=[Depends(require_administrator)],
)

_RESPONSES: dict[int | str, dict[str, Any]] = {}


def _sessions(request: Request) -> async_sessionmaker[AsyncSession]:
    sessions: async_sessionmaker[AsyncSession] = request.app.state.sessionmaker
    return sessions


@router.post(
    "/backfill",
    response_model=CoworkerTeamBackfillOut,
    responses=_RESPONSES,
)
async def backfill_coworker_teams(
    body: CoworkerTeamBackfillIn,
    administrator: AdministratorDep,
    tenant_id: CallerTenantDep,
    request: Request,
    response: Response,
) -> CoworkerTeamBackfillOut:
    _ = administrator
    response.headers["Cache-Control"] = "no-store"
    batch = await coworker_backfill.backfill_work_items_batch(
        _sessions(request),
        tenant_id=tenant_id,
        batch_size=body.batch_size,
    )
    return CoworkerTeamBackfillOut(
        teams_created=batch.teams_created,
        work_types_created=batch.work_types_created,
        legacy_policies_reconciled=batch.legacy_policies_reconciled,
        work_items_updated=batch.work_items_updated,
        work_items_untyped=batch.work_items_untyped,
        skipped_no_team=batch.skipped_no_team,
        skipped_deleted_work_type=batch.skipped_deleted_work_type,
        remaining=batch.remaining,
    )
