"""Co-worker team routes (ADR 0307).

Every route takes the platform key or a live console session
(``require_administrator``, ADR-0083); no scoped credential reaches them.
Tenant scope comes from ``CallerTenantDep``: a principal-bound session sees
and modifies only its own tenant's teams, and another tenant's team answers
the same 404 as an unknown one. Writes run in one transaction per request
through the team store and answer the readback taken under that
transaction's lock. Actor attribution comes only from the credential, never
the body. Every response sets ``Cache-Control: no-store``.
"""

from __future__ import annotations

import uuid
from collections.abc import Callable, Coroutine
from typing import Annotated, Any, Literal

from fastapi import APIRouter, Depends, HTTPException, Query, Request, Response, status
from fastapi.exception_handlers import http_exception_handler, request_validation_exception_handler
from fastapi.exceptions import RequestValidationError
from fastapi.routing import APIRoute
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from .. import coworker_team_store
from ..auth import AdministrativeActor, CallerTenantDep, require_administrator
from ..factory_autonomy import AutonomyLevel, BoundWorkflow
from ..factory_autonomy_levels import ALWAYS_ASK, LEVELS
from ..forges.registry import ForgeRegistry
from ..forges.types import Actor, RepositoryRef
from ..models import DEFAULT_TENANT_ID, Agent, ConsoleSession, Principal
from ..schemas.coworker_teams import (
    CoworkerTeamConflict,
    CoworkerTeamConflictDetail,
    CoworkerTeamCreateIn,
    CoworkerTeamListOut,
    CoworkerTeamMemberOut,
    CoworkerTeamOut,
    CoworkerTeamOwnerOut,
    CoworkerTeamPatchIn,
    CoworkerTeamRefusal,
    CoworkerTeamScopeIn,
    CoworkerTeamScopeOut,
    CoworkerWorkTypeIn,
    CoworkerWorkTypeOut,
    CoworkerWorkTypeTriggerIn,
    CoworkerWorkTypeTriggerOut,
)
from ..schemas.factory_autonomy import (
    FactoryAutonomyActorOut,
    FactoryAutonomyEffectiveOut,
    FactoryAutonomyLevelOut,
    FactoryAutonomyRepositoryOut,
)

AdministratorDep = Annotated[AdministrativeActor, Depends(require_administrator)]


class _NoStoreRoute(APIRoute):
    """Mark every answer of a route uncacheable, including the ones FastAPI
    renders itself: the 401 from authentication and the 422 from validation."""

    def get_route_handler(self) -> Callable[[Request], Coroutine[Any, Any, Response]]:
        handler = super().get_route_handler()

        async def no_store_handler(request: Request) -> Response:
            try:
                response = await handler(request)
            except RequestValidationError as exc:
                response = await request_validation_exception_handler(request, exc)
            except HTTPException as exc:
                response = await http_exception_handler(request, exc)
            response.headers["Cache-Control"] = "no-store"
            return response

        return no_store_handler


router = APIRouter(
    prefix="/coworker-teams",
    tags=["coworker-teams"],
    dependencies=[Depends(require_administrator)],
    route_class=_NoStoreRoute,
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


_NO_STORE = {"Cache-Control": "no-store"}
_PLATFORM_KEY_ACTOR = Actor(id="platform-key", login="platform key")
_ANSWER_SURFACES: list[Literal["github", "slack", "console"]] = [
    "github",
    "slack",
    "console",
]


def _sessions(request: Request) -> async_sessionmaker[AsyncSession]:
    sessions: async_sessionmaker[AsyncSession] = request.app.state.sessionmaker
    return sessions


def _refusal(
    code: str, message: str, status_code: int = status.HTTP_404_NOT_FOUND
) -> HTTPException:
    return HTTPException(status_code, {"code": code, "message": message}, headers=_NO_STORE)


def _validation_error(message: str, loc: tuple[str | int, ...]) -> RequestValidationError:
    """FastAPI's standard 422 validation answer for malformed input shapes."""

    return RequestValidationError(
        [{"loc": ["body", *loc], "msg": message, "type": "value_error"}], body=None
    )


def _mapped(exc: Exception, *, agent_code: str = "agent_not_found") -> HTTPException:
    """The refusal for a store refusal; nothing was written for any of them."""

    store = coworker_team_store
    if isinstance(exc, store.TeamNotFound):
        return _refusal(
            "coworker_team_not_found", "No such co-worker team is visible to this credential."
        )
    if isinstance(exc, store.WorkTypeNotFound):
        return _refusal("work_type_not_found", "No such work type exists on this team.")
    if isinstance(exc, store.AgentNotFound):
        message = (
            "No such co-worker team is visible to this credential."
            if agent_code == "coworker_team_not_found"
            else "No such agent is visible to this credential."
        )
        return _refusal(agent_code, message)
    if isinstance(exc, store.PrincipalNotFound):
        return _refusal("principal_not_found", "No such principal is visible to this credential.")
    if isinstance(exc, store.TeamSlugExists):
        return _refusal(
            "team_slug_exists",
            "A team with this slug already exists in this tenant.",
            status.HTTP_409_CONFLICT,
        )
    if isinstance(exc, store.WorkTypeSlugExists):
        return _refusal(
            "work_type_slug_exists",
            "A work type with this slug already exists on this team.",
            status.HTTP_409_CONFLICT,
        )
    if isinstance(exc, store.AgentAlreadyAssigned):
        return _refusal(
            "agent_already_assigned",
            "This agent already belongs to a co-worker team.",
            status.HTTP_409_CONFLICT,
        )
    if isinstance(exc, store.TriggerConflict):
        return _refusal(
            "trigger_conflict",
            "The trigger set conflicts with an enabled trigger on this team.",
            status.HTTP_409_CONFLICT,
        )
    if isinstance(exc, store.WorkTypeInUse):
        return _refusal(
            "work_type_in_use",
            "This work type is still referenced by work items.",
            status.HTTP_409_CONFLICT,
        )
    if isinstance(exc, store.TeamInUse):
        return _refusal(
            "team_in_use",
            "This team is still referenced by work items.",
            status.HTTP_409_CONFLICT,
        )
    if isinstance(exc, store.TeamHasMembers):
        return _refusal(
            "team_has_members",
            "This team still has member agents.",
            status.HTTP_409_CONFLICT,
        )
    if isinstance(exc, store.RepositoryNotBound):
        return _refusal(
            "repository_not_bound",
            "No binding of this deployment's forges config lists this repository.",
            status.HTTP_422_UNPROCESSABLE_ENTITY,
        )
    if isinstance(exc, ValueError):
        raise _validation_error("The request could not be applied.", ())
    raise exc


async def _actor(
    request: Request, administrator: AdministrativeActor, tenant_id: uuid.UUID | None
) -> Actor:
    """Who is acting, named as the factory autonomy routes name it.

    A principal session acts as ``principal:<id>`` named by its display name,
    else its email, else that id. A login-code session acts as
    ``session:<id>`` named by the subject it was minted for, else "console
    session". The platform key acts as itself. Tenant visibility is the
    store's tenant filter; a principal this credential cannot resolve is a
    dead credential, refused 401.
    """

    if administrator.kind == "platform_key":
        return _PLATFORM_KEY_ACTOR
    subject = administrator.subject
    assert subject is not None  # a console session always has one
    kind, _, raw = subject.partition(":")
    try:
        identifier = uuid.UUID(raw)
    except ValueError:
        raise HTTPException(
            status.HTTP_401_UNAUTHORIZED, "missing or invalid API key", headers=_NO_STORE
        ) from None
    async with _sessions(request)() as session:
        if kind == "principal":
            principal = await session.get(Principal, identifier)
            if principal is None or principal.tenant_id != tenant_id:
                raise HTTPException(
                    status.HTTP_401_UNAUTHORIZED, "missing or invalid API key", headers=_NO_STORE
                )
            login = next(
                (
                    name
                    for name in (principal.display_name, principal.email)
                    if name and name.strip()
                ),
                subject,
            )
            return Actor(id=subject, login=login)
        bound = await session.scalar(
            select(ConsoleSession.subject).where(ConsoleSession.id == identifier)
        )
        login = bound if bound and bound.strip() else "console session"
        return Actor(id=subject, login=login)


def _actor_out(actor: Actor | None) -> FactoryAutonomyActorOut | None:
    return None if actor is None else FactoryAutonomyActorOut(id=actor.id, login=actor.login)


def _team_out(team: coworker_team_store.TeamReadback) -> CoworkerTeamOut:
    return CoworkerTeamOut(
        id=team.id,
        tenant_id=team.tenant_id,
        slug=team.slug,
        name=team.name,
        description=team.description,
        owners=[
            CoworkerTeamOwnerOut(
                principal_id=owner.principal_id,
                display_name=owner.display_name,
                email=owner.email,
            )
            for owner in team.owners
        ],
        scopes=[
            CoworkerTeamScopeOut(
                id=scope.id,
                resource_kind=scope.resource_kind,
                provider_kind=scope.provider_kind,
                host=scope.host,
                external_id=scope.external_id,
                display_name=scope.display_name,
            )
            for scope in team.scopes
        ],
        members=[
            CoworkerTeamMemberOut(
                agent_id=member.agent_id,
                agent_name=member.agent_name,
                assigned_at=member.assigned_at,
            )
            for member in team.members
        ],
        memory_scope_key=team.memory_scope_key,
        default_autonomy_level=int(team.default_autonomy_level),
        default_question_policy=team.default_question_policy,
        work_types=[
            CoworkerWorkTypeOut(
                id=work_type.id,
                slug=work_type.slug,
                name=work_type.name,
                objective=work_type.objective,
                acceptable_result=work_type.acceptable_result,
                triggers=[
                    CoworkerWorkTypeTriggerOut(
                        id=trigger.id,
                        trigger_kind=trigger.trigger_kind,
                        repository=(
                            None
                            if trigger.workflow is None
                            else FactoryAutonomyRepositoryOut(
                                kind=trigger.workflow.repository.kind,
                                host=trigger.workflow.repository.host,
                                project_id=trigger.workflow.repository.project_id,
                                path=trigger.workflow.repository.path,
                            )
                        ),
                        workflow_id=(
                            None if trigger.workflow is None else trigger.workflow.workflow_id
                        ),
                        enabled=trigger.enabled,
                    )
                    for trigger in work_type.triggers
                ],
                admission_mode=work_type.admission_mode,
                admission_rule=work_type.admission_rule,
                autonomy_override=(
                    "inherit"
                    if work_type.autonomy_override is None
                    else int(work_type.autonomy_override)
                ),
                effective_autonomy=FactoryAutonomyEffectiveOut(
                    level=int(work_type.effective.level), source=work_type.effective.source
                ),
                question_policy=work_type.question_policy,
                effective_question_policy=work_type.effective_question_policy,
                updated_by=_actor_out(work_type.updated_by),
                updated_at=work_type.updated_at,
            )
            for work_type in team.work_types
        ],
        levels=[
            FactoryAutonomyLevelOut(
                level=int(level.level), name=level.name, description=level.description
            )
            for level in LEVELS
        ],
        always_ask=ALWAYS_ASK,
        answer_surfaces=list(_ANSWER_SURFACES),
        version=team.version,
        policy_version=team.policy_version,
        created_at=team.created_at,
        updated_by=_actor_out(team.updated_by),
        updated_at=team.updated_at,
    )


def _conflict(current: coworker_team_store.TeamReadback) -> HTTPException:
    detail = CoworkerTeamConflictDetail(
        code="team_version_conflict", current_version=current.version, current=_team_out(current)
    )
    return HTTPException(
        status.HTTP_409_CONFLICT, detail.model_dump(mode="json"), headers=_NO_STORE
    )


def _check_visible(team: coworker_team_store.TeamReadback, tenant_id: uuid.UUID | None) -> None:
    """Refuse a readback outside the caller tenant, whatever the store returned."""

    if tenant_id is not None and team.tenant_id != tenant_id:
        raise _refusal(
            "coworker_team_not_found", "No such co-worker team is visible to this credential."
        )


def _scope_spec(scope: CoworkerTeamScopeIn) -> coworker_team_store.ScopeSpec:
    return coworker_team_store.ScopeSpec(
        resource_kind=scope.resource_kind,
        provider_kind=scope.provider_kind,
        host=scope.host,
        external_id=scope.external_id,
        display_name=scope.display_name,
    )


def _trigger_spec(trigger: CoworkerWorkTypeTriggerIn) -> coworker_team_store.TriggerSpec:
    if trigger.trigger_kind == "ci_workflow":
        if trigger.repository is None or trigger.workflow_id is None:
            raise _validation_error(
                "A ci_workflow trigger needs a repository and a workflow_id.", ("triggers",)
            )
        workflow = BoundWorkflow(
            repository=RepositoryRef(
                kind=trigger.repository.kind,
                host=trigger.repository.host,
                project_id=trigger.repository.project_id,
                path=trigger.repository.path,
            ),
            workflow_id=trigger.workflow_id,
        )
    elif trigger.repository is not None or trigger.workflow_id is not None:
        raise _validation_error(
            "Only a ci_workflow trigger carries a repository and workflow_id.", ("triggers",)
        )
    else:
        workflow = None
    return coworker_team_store.TriggerSpec(
        trigger_kind=trigger.trigger_kind, workflow=workflow, enabled=trigger.enabled
    )


async def _reject_slug_change(
    session: AsyncSession,
    team_id: uuid.UUID,
    work_type_id: uuid.UUID,
    slug: str,
    tenant_id: uuid.UUID | None,
) -> None:
    """Refuse a slug change before the store write, under the team lock.

    Locks the team FOR UPDATE first, then reads it back under that lock, so
    no read-then-lock upgrade happens in this write path. A team or work
    type outside the caller tenant falls through to the store, which
    answers the coded 404.
    """

    if not await coworker_team_store.lock_team_in(session, team_id):
        return
    try:
        current = await coworker_team_store.read_team_in(session, team_id, tenant_id=tenant_id)
    except coworker_team_store.TeamNotFound:
        return
    existing = next((w for w in current.work_types if w.id == work_type_id), None)
    if existing is not None and existing.slug != slug:
        raise _validation_error("Work type slugs cannot change.", ("slug",))


def _work_type_spec(body: CoworkerWorkTypeIn) -> coworker_team_store.WorkTypeSpec:
    enabled_ci = sum(
        1 for trigger in body.triggers if trigger.trigger_kind == "ci_workflow" and trigger.enabled
    )
    if enabled_ci > 1:
        raise _validation_error(
            "A work type carries at most one enabled ci_workflow trigger.", ("triggers",)
        )
    return coworker_team_store.WorkTypeSpec(
        slug=body.slug,
        name=body.name,
        objective=body.objective,
        acceptable_result=body.acceptable_result,
        admission_rule=body.admission_rule,
        triggers=tuple(_trigger_spec(trigger) for trigger in body.triggers),
        admission_mode=body.admission_mode,
        autonomy_override=(
            None if body.autonomy_override == "inherit" else AutonomyLevel(body.autonomy_override)
        ),
        question_policy=body.question_policy,
    )


@router.get(
    "",
    response_model=CoworkerTeamListOut,
    responses=_NOT_FOUND,
)
async def list_coworker_teams(
    request: Request,
    response: Response,
    administrator: AdministratorDep,
    tenant_id: CallerTenantDep,
    agent_id: Annotated[uuid.UUID | None, Query()] = None,
) -> CoworkerTeamListOut:
    try:
        async with _sessions(request).begin() as session:
            teams = await coworker_team_store.list_teams_in(
                session, tenant_id=tenant_id, agent_id=agent_id
            )
    except (LookupError, ValueError) as exc:
        raise _mapped(exc, agent_code="coworker_team_not_found") from None
    for team in teams:
        _check_visible(team, tenant_id)
    response.headers["Cache-Control"] = "no-store"
    return CoworkerTeamListOut(items=[_team_out(team) for team in teams])


@router.post(
    "",
    response_model=CoworkerTeamOut,
    status_code=status.HTTP_201_CREATED,
    responses={**_NOT_FOUND, **_REFUSAL_409},
)
async def create_coworker_team(
    body: CoworkerTeamCreateIn,
    request: Request,
    response: Response,
    administrator: AdministratorDep,
    tenant_id: CallerTenantDep,
) -> CoworkerTeamOut:
    actor = await _actor(request, administrator, tenant_id)
    try:
        async with _sessions(request).begin() as session:
            resolved_tenant = tenant_id
            if resolved_tenant is None:
                if body.member_agent_ids:
                    resolved_tenant = await session.scalar(
                        select(Agent.tenant_id).where(Agent.id == body.member_agent_ids[0])
                    )
                if resolved_tenant is None:
                    resolved_tenant = DEFAULT_TENANT_ID
            team = await coworker_team_store.create_team_in(
                session,
                coworker_team_store.TeamCreate(
                    tenant_id=resolved_tenant,
                    slug=body.slug,
                    name=body.name,
                    description=body.description,
                    owner_principal_ids=tuple(body.owner_principal_ids),
                    scopes=tuple(_scope_spec(scope) for scope in body.scopes),
                    member_agent_ids=tuple(body.member_agent_ids),
                    default_autonomy_level=AutonomyLevel(body.default_autonomy_level),
                    default_question_policy=body.default_question_policy,
                ),
                actor,
            )
    except (LookupError, ValueError) as exc:
        raise _mapped(exc) from None
    _check_visible(team, tenant_id)
    response.headers["Cache-Control"] = "no-store"
    return _team_out(team)


@router.get(
    "/{team_id}",
    response_model=CoworkerTeamOut,
    responses=_NOT_FOUND,
)
async def get_coworker_team(
    team_id: uuid.UUID,
    request: Request,
    response: Response,
    administrator: AdministratorDep,
    tenant_id: CallerTenantDep,
) -> CoworkerTeamOut:
    try:
        async with _sessions(request).begin() as session:
            team = await coworker_team_store.read_team_in(session, team_id, tenant_id=tenant_id)
    except (LookupError, ValueError) as exc:
        raise _mapped(exc) from None
    _check_visible(team, tenant_id)
    response.headers["Cache-Control"] = "no-store"
    return _team_out(team)


@router.patch(
    "/{team_id}",
    response_model=CoworkerTeamOut,
    responses={**_NOT_FOUND, **_CONFLICT_OR_REFUSAL},
)
async def patch_coworker_team(
    team_id: uuid.UUID,
    body: CoworkerTeamPatchIn,
    request: Request,
    response: Response,
    administrator: AdministratorDep,
    tenant_id: CallerTenantDep,
) -> CoworkerTeamOut:
    actor = await _actor(request, administrator, tenant_id)
    unset = coworker_team_store.UNSET
    patch = coworker_team_store.TeamPatch(
        name=unset if body.name is None else body.name,
        description=unset if body.description is None else body.description,
        owner_principal_ids=(
            unset if body.owner_principal_ids is None else tuple(body.owner_principal_ids)
        ),
        scopes=unset if body.scopes is None else tuple(_scope_spec(s) for s in body.scopes),
        member_agent_ids=(unset if body.member_agent_ids is None else tuple(body.member_agent_ids)),
        default_autonomy_level=(
            unset
            if body.default_autonomy_level is None
            else AutonomyLevel(body.default_autonomy_level)
        ),
        default_question_policy=(
            unset if body.default_question_policy is None else body.default_question_policy
        ),
    )
    try:
        async with _sessions(request).begin() as session:
            outcome = await coworker_team_store.patch_team_in(
                session, team_id, patch, body.expected_version, actor, tenant_id=tenant_id
            )
    except (LookupError, ValueError) as exc:
        raise _mapped(exc) from None
    if isinstance(outcome, coworker_team_store.TeamConflict):
        _check_visible(outcome.current, tenant_id)
        response.headers["Cache-Control"] = "no-store"
        raise _conflict(outcome.current)
    _check_visible(outcome.team, tenant_id)
    response.headers["Cache-Control"] = "no-store"
    return _team_out(outcome.team)


@router.delete(
    "/{team_id}",
    status_code=status.HTTP_204_NO_CONTENT,
    responses={**_NOT_FOUND, **_CONFLICT_OR_REFUSAL},
)
async def delete_coworker_team(
    team_id: uuid.UUID,
    request: Request,
    administrator: AdministratorDep,
    tenant_id: CallerTenantDep,
    expected_version: Annotated[int, Query(ge=1)],
) -> Response:
    try:
        async with _sessions(request).begin() as session:
            outcome = await coworker_team_store.delete_team_in(
                session, team_id, expected_version, tenant_id=tenant_id
            )
    except (LookupError, ValueError) as exc:
        raise _mapped(exc) from None
    if isinstance(outcome, coworker_team_store.TeamConflict):
        _check_visible(outcome.current, tenant_id)
        raise _conflict(outcome.current)
    return Response(status_code=status.HTTP_204_NO_CONTENT, headers=_NO_STORE)


@router.post(
    "/{team_id}/work-types",
    response_model=CoworkerTeamOut,
    status_code=status.HTTP_201_CREATED,
    responses={**_NOT_FOUND, **_CONFLICT_OR_REFUSAL, **_UNBOUND},
)
async def create_coworker_work_type(
    team_id: uuid.UUID,
    body: CoworkerWorkTypeIn,
    request: Request,
    response: Response,
    administrator: AdministratorDep,
    tenant_id: CallerTenantDep,
) -> CoworkerTeamOut:
    actor = await _actor(request, administrator, tenant_id)
    registry: ForgeRegistry = request.app.state.forges
    try:
        spec = _work_type_spec(body)
        async with _sessions(request).begin() as session:
            outcome = await coworker_team_store.upsert_work_type_in(
                session,
                team_id,
                None,
                spec,
                body.expected_version,
                actor,
                registry.config,
                tenant_id=tenant_id,
            )
    except (LookupError, ValueError) as exc:
        raise _mapped(exc) from None
    if isinstance(outcome, coworker_team_store.TeamConflict):
        _check_visible(outcome.current, tenant_id)
        response.headers["Cache-Control"] = "no-store"
        raise _conflict(outcome.current)
    _check_visible(outcome.team, tenant_id)
    response.headers["Cache-Control"] = "no-store"
    return _team_out(outcome.team)


@router.put(
    "/{team_id}/work-types/{work_type_id}",
    response_model=CoworkerTeamOut,
    responses={**_NOT_FOUND, **_CONFLICT_OR_REFUSAL, **_UNBOUND},
)
async def upsert_coworker_work_type(
    team_id: uuid.UUID,
    work_type_id: uuid.UUID,
    body: CoworkerWorkTypeIn,
    request: Request,
    response: Response,
    administrator: AdministratorDep,
    tenant_id: CallerTenantDep,
) -> CoworkerTeamOut:
    actor = await _actor(request, administrator, tenant_id)
    registry: ForgeRegistry = request.app.state.forges
    try:
        spec = _work_type_spec(body)
        async with _sessions(request).begin() as session:
            await _reject_slug_change(session, team_id, work_type_id, body.slug, tenant_id)
            outcome = await coworker_team_store.upsert_work_type_in(
                session,
                team_id,
                work_type_id,
                spec,
                body.expected_version,
                actor,
                registry.config,
                tenant_id=tenant_id,
            )
    except (LookupError, ValueError) as exc:
        raise _mapped(exc) from None
    if isinstance(outcome, coworker_team_store.TeamConflict):
        _check_visible(outcome.current, tenant_id)
        response.headers["Cache-Control"] = "no-store"
        raise _conflict(outcome.current)
    _check_visible(outcome.team, tenant_id)
    response.headers["Cache-Control"] = "no-store"
    return _team_out(outcome.team)


@router.delete(
    "/{team_id}/work-types/{work_type_id}",
    response_model=CoworkerTeamOut,
    responses={**_NOT_FOUND, **_CONFLICT_OR_REFUSAL},
)
async def delete_coworker_work_type(
    team_id: uuid.UUID,
    work_type_id: uuid.UUID,
    request: Request,
    response: Response,
    administrator: AdministratorDep,
    tenant_id: CallerTenantDep,
    expected_version: Annotated[int, Query(ge=1)],
) -> CoworkerTeamOut:
    actor = await _actor(request, administrator, tenant_id)
    try:
        async with _sessions(request).begin() as session:
            outcome = await coworker_team_store.delete_work_type_in(
                session, team_id, work_type_id, expected_version, actor, tenant_id=tenant_id
            )
    except (LookupError, ValueError) as exc:
        raise _mapped(exc) from None
    if isinstance(outcome, coworker_team_store.TeamConflict):
        _check_visible(outcome.current, tenant_id)
        response.headers["Cache-Control"] = "no-store"
        raise _conflict(outcome.current)
    _check_visible(outcome.team, tenant_id)
    response.headers["Cache-Control"] = "no-store"
    return _team_out(outcome.team)
