"""Co-worker team routes (ADR 0307).

Every route takes the platform key or a live console session
(``require_administrator``, ADR-0083); no scoped credential reaches them.
Tenant scope comes from ``CallerTenantDep``. Bodies are filled in by the
teams HTTP package; the routes, response models and refusal tables are
frozen here.
"""

from __future__ import annotations

import uuid
from typing import Annotated, Any

from fastapi import APIRouter, Depends, Query, Response, status

from ..auth import AdministrativeActor, CallerTenantDep, require_administrator
from ..schemas.coworker_teams import (
    CoworkerTeamConflict,
    CoworkerTeamCreateIn,
    CoworkerTeamListOut,
    CoworkerTeamOut,
    CoworkerTeamPatchIn,
    CoworkerTeamRefusal,
    CoworkerWorkTypeIn,
)

AdministratorDep = Annotated[AdministrativeActor, Depends(require_administrator)]

router = APIRouter(
    prefix="/coworker-teams",
    tags=["coworker-teams"],
    dependencies=[Depends(require_administrator)],
)

_NOT_FOUND: dict[int | str, dict[str, Any]] = {
    404: {"model": CoworkerTeamRefusal, "description": "Not found for this credential"}
}
_CONFLICT_OR_REFUSAL: dict[int | str, dict[str, Any]] = {
    409: {
        "model": CoworkerTeamConflict | CoworkerTeamRefusal,
        "description": "`team_version_conflict` or a coded refusal",
    }
}
_REFUSAL_409: dict[int | str, dict[str, Any]] = {
    409: {"model": CoworkerTeamRefusal, "description": "Refused; nothing was written"}
}
_UNBOUND: dict[int | str, dict[str, Any]] = {
    422: {
        "description": "Validation error or `repository_not_bound`",
        "content": {
            "application/json": {
                "schema": {
                    "anyOf": [
                        {"$ref": "#/components/schemas/HTTPValidationError"},
                        {"$ref": "#/components/schemas/CoworkerTeamRefusal"},
                    ]
                }
            }
        },
    }
}


@router.get(
    "",
    response_model=CoworkerTeamListOut,
    responses=_NOT_FOUND,
)
async def list_coworker_teams(
    administrator: AdministratorDep,
    tenant_id: CallerTenantDep,
    agent_id: Annotated[uuid.UUID | None, Query()] = None,
) -> CoworkerTeamListOut:
    raise NotImplementedError


@router.post(
    "",
    response_model=CoworkerTeamOut,
    status_code=status.HTTP_201_CREATED,
    responses={**_NOT_FOUND, **_REFUSAL_409},
)
async def create_coworker_team(
    body: CoworkerTeamCreateIn,
    administrator: AdministratorDep,
    tenant_id: CallerTenantDep,
) -> CoworkerTeamOut:
    raise NotImplementedError


@router.get(
    "/{team_id}",
    response_model=CoworkerTeamOut,
    responses=_NOT_FOUND,
)
async def get_coworker_team(
    team_id: uuid.UUID,
    administrator: AdministratorDep,
    tenant_id: CallerTenantDep,
) -> CoworkerTeamOut:
    raise NotImplementedError


@router.patch(
    "/{team_id}",
    response_model=CoworkerTeamOut,
    responses={**_NOT_FOUND, **_CONFLICT_OR_REFUSAL},
)
async def patch_coworker_team(
    team_id: uuid.UUID,
    body: CoworkerTeamPatchIn,
    administrator: AdministratorDep,
    tenant_id: CallerTenantDep,
) -> CoworkerTeamOut:
    raise NotImplementedError


@router.delete(
    "/{team_id}",
    status_code=status.HTTP_204_NO_CONTENT,
    responses={**_NOT_FOUND, **_CONFLICT_OR_REFUSAL},
)
async def delete_coworker_team(
    team_id: uuid.UUID,
    administrator: AdministratorDep,
    tenant_id: CallerTenantDep,
    expected_version: Annotated[int, Query(ge=1)],
) -> Response:
    raise NotImplementedError


@router.post(
    "/{team_id}/work-types",
    response_model=CoworkerTeamOut,
    status_code=status.HTTP_201_CREATED,
    responses={**_NOT_FOUND, **_CONFLICT_OR_REFUSAL, **_UNBOUND},
)
async def create_coworker_work_type(
    team_id: uuid.UUID,
    body: CoworkerWorkTypeIn,
    administrator: AdministratorDep,
    tenant_id: CallerTenantDep,
) -> CoworkerTeamOut:
    raise NotImplementedError


@router.put(
    "/{team_id}/work-types/{work_type_id}",
    response_model=CoworkerTeamOut,
    responses={**_NOT_FOUND, **_CONFLICT_OR_REFUSAL, **_UNBOUND},
)
async def upsert_coworker_work_type(
    team_id: uuid.UUID,
    work_type_id: uuid.UUID,
    body: CoworkerWorkTypeIn,
    administrator: AdministratorDep,
    tenant_id: CallerTenantDep,
) -> CoworkerTeamOut:
    raise NotImplementedError


@router.delete(
    "/{team_id}/work-types/{work_type_id}",
    response_model=CoworkerTeamOut,
    responses={**_NOT_FOUND, **_CONFLICT_OR_REFUSAL},
)
async def delete_coworker_work_type(
    team_id: uuid.UUID,
    work_type_id: uuid.UUID,
    administrator: AdministratorDep,
    tenant_id: CallerTenantDep,
    expected_version: Annotated[int, Query(ge=1)],
) -> CoworkerTeamOut:
    raise NotImplementedError
