"""Co-worker team backfill route (ADR 0307).

Lives apart from ``coworker_teams`` so the backfill package never shares a
router file with the teams HTTP package. Same prefix, same dependencies.
The body is filled in by the backfill package.
"""

from __future__ import annotations

from typing import Annotated, Any

from fastapi import APIRouter, Depends

from ..auth import AdministrativeActor, CallerTenantDep, require_administrator
from ..schemas.coworker_teams import CoworkerTeamBackfillIn, CoworkerTeamBackfillOut

AdministratorDep = Annotated[AdministrativeActor, Depends(require_administrator)]

router = APIRouter(
    prefix="/coworker-teams",
    tags=["coworker-teams"],
    dependencies=[Depends(require_administrator)],
)

_RESPONSES: dict[int | str, dict[str, Any]] = {}


@router.post(
    "/backfill",
    response_model=CoworkerTeamBackfillOut,
    responses=_RESPONSES,
)
async def backfill_coworker_teams(
    body: CoworkerTeamBackfillIn,
    administrator: AdministratorDep,
    tenant_id: CallerTenantDep,
) -> CoworkerTeamBackfillOut:
    raise NotImplementedError
