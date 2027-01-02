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

from .. import coworker_intake, coworker_team_store
from ..auth import AdministrativeActor, CallerTenantDep, require_administrator
from ..config import get_settings
from ..factory_autonomy import AutonomyLevel, BoundWorkflow
from ..factory_autonomy_levels import ALWAYS_ASK, LEVELS
from ..forges.registry import ForgeRegistry
from ..forges.types import Actor, RepositoryRef
from ..models import DEFAULT_TENANT_ID, Agent, ConsoleSession, Principal
from ..schemas.coworker_teams import (
    CoworkerIntakeRuleDraftIn,
    CoworkerIntakeRuleIn,
    CoworkerIntakeRuleMatchOut,
    CoworkerIntakeRuleOut,
    CoworkerIntakeRulePreviewIn,
    CoworkerIntakeRulePreviewOut,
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
    ProviderLabelOut,
    ProviderLabelsOut,
    ProviderOptionsOut,
    ProviderResourceOut,
    ProviderWorkflowOut,
    ProviderWorkflowsOut,
    SignalConditionOut,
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
    if isinstance(exc, store.IntakeRuleNotFound):
        return _refusal(
            "intake_rule_not_found", "No such intake rule exists on this team."
        )
    if isinstance(exc, coworker_intake.IntakeRuleError):
        return _refusal(
            "intake_rule_invalid",
            str(exc),
            status.HTTP_422_UNPROCESSABLE_ENTITY,
        )
    if isinstance(exc, ValueError):
        raise _validation_error(str(exc) or "The request could not be applied.", ())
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


def _rule_out(rule: coworker_intake.IntakeRuleReadback) -> CoworkerIntakeRuleOut:
    return CoworkerIntakeRuleOut(
        id=rule.id or uuid.uuid4(),
        team_id=rule.team_id,
        team_name=rule.team_name,
        work_type_id=rule.work_type_id,
        work_type_slug=rule.work_type_slug,
        work_type_name=rule.work_type_name,
        agent_id=rule.agent_id,
        agent_name=rule.agent_name,
        signal_key=rule.signal_key,
        provider_kind=rule.provider_kind,
        source_host=rule.source_host,
        connection_name=rule.connection_name,
        binding_name=rule.binding_name,
        resource_kind=rule.resource_kind,  # type: ignore[arg-type]
        resource_native_id=rule.resource_native_id,
        resource_display_name=rule.resource_display_name,
        pickup_labels=list(rule.pickup_labels),
        conditions=[
            SignalConditionOut(field=c.field, operator=c.operator, value=c.value)
            for c in rule.conditions
        ],
        notes=rule.notes,
        enabled=rule.enabled,
        match_summary=rule.match_summary,
        legacy_trigger_id=rule.legacy_trigger_id,
        updated_by=None,
        updated_at=None,
    )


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
        intake_rules=[
            _rule_out(rule)
            for rule in team.intake_rules
        ],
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


# ---- Intake rules, preview and provider options (ADR 0312, #6381) ----


def _draft_spec(body: CoworkerIntakeRuleDraftIn) -> coworker_intake.IntakeRuleSpec:
    return coworker_intake.IntakeRuleSpec(
        work_type_id=body.work_type_id,
        agent_id=body.agent_id,
        signal_key=body.signal_key,
        provider_kind=body.provider_kind,
        source_host=body.source_host,
        connection_name=body.connection_name,
        binding_name=body.binding_name,
        resource_kind=body.resource_kind,
        resource_native_id=body.resource_native_id,
        resource_display_name=body.resource_display_name,
        pickup_labels=tuple(body.pickup_labels),
        conditions=tuple(
            coworker_intake.IntakeCondition(
                field=condition.field,
                operator=condition.operator,
                value=condition.value,
            )
            for condition in body.conditions
        ),
        notes=body.notes,
        enabled=body.enabled,
    )


def _scope_match(
    team: coworker_team_store.TeamReadback,
    provider_kind: str,
    source_host: str,
    identities: set[str],
) -> bool:
    return any(
        scope.provider_kind == provider_kind
        and (not scope.host or not source_host or scope.host == source_host)
        and scope.external_id in identities
        for scope in team.scopes
    )


def _provider_resources(
    team: coworker_team_store.TeamReadback,
    config: Any,
    settings: Any,
    signal_key: str,
) -> tuple[list[ProviderResourceOut], bool, bool, bool, str | None]:
    catalog = _signal_catalog()
    pairs = {
        pair.provider_kind: pair.provider_name
        for pair in catalog.provider_pairs
        if pair.signal_key == signal_key
    }
    resources: list[ProviderResourceOut] = []
    tracker_picker = False
    workflow_picker = False
    independent_pickup = signal_key == "tracker.issue_selected"
    limitation: str | None = None
    if signal_key == "tracker.issue_selected":
        for tracker in config.trackers:
            if tracker.kind not in pairs:
                continue
            for binding in config.bindings:
                if binding.tracker != tracker.name:
                    continue
                repo_ids = {repo.project_id for repo in binding.repos}
                repo_paths = {repo.path for repo in binding.repos}
                identities = {binding.tracker_scope_id, binding.name, *repo_ids, *repo_paths}
                in_scope = _scope_match(team, tracker.kind, tracker.host, identities)
                display = binding.repos[0].path if binding.repos else binding.name
                tracker_picker = tracker_picker or tracker.kind == "github"
                if tracker.kind != "github":
                    limitation = (
                        "Label detection is implemented for this provider, but this console "
                        "cannot list its actual labels yet; connect a GitHub tracker to save "
                        "an enabled label rule."
                    )
                resources.append(
                    ProviderResourceOut(
                        connection_name=tracker.name,
                        provider_kind=tracker.kind,
                        provider_name=pairs[tracker.kind],
                        source_host=tracker.host,
                        binding_name=binding.name,
                        resource_kind="tracker",
                        resource_native_id=binding.tracker_scope_id,
                        resource_path=display,
                        display_name=display,
                        team_scope=in_scope,
                        configured=True,
                        observable=tracker.kind in pairs,
                        limitation=(
                            None
                            if tracker.kind == "github"
                            else "This provider's actual label picker is unavailable in this build."
                        ),
                    )
                )
    elif signal_key == "ci.scheduled_test_failure":
        configured = {
            (source.repository_id, source.wrapper_workflow_id)
            for source in settings.factory_scheduled_sources
        }
        repo_sources = {source.repository_id for source in settings.factory_scheduled_sources}
        for host in config.code_hosts:
            if host.kind not in pairs:
                continue
            workflow_picker = workflow_picker or host.kind == "github"
            for binding in config.bindings:
                for repo in binding.repos:
                    if repo.code_host != host.name:
                        continue
                    try:
                        repo_id = int(repo.project_id)
                    except ValueError:
                        repo_id = 0
                    in_scope = _scope_match(
                        team,
                        host.kind,
                        host.host,
                        {repo.project_id, repo.path, binding.name},
                    )
                    has_source = repo_id in repo_sources
                    limitation_here: str | None = None
                    if not has_source:
                        limitation_here = (
                            "No scheduled CI source is configured for this repository."
                        )
                    elif not in_scope:
                        limitation_here = "Add this repository to the team scope first."
                    resources.append(
                        ProviderResourceOut(
                            connection_name=host.name,
                            provider_kind=host.kind,
                            provider_name=pairs[host.kind],
                            source_host=host.host,
                            binding_name=binding.name,
                            resource_kind="repository",
                            resource_native_id=repo.project_id,
                            resource_path=repo.path,
                            display_name=repo.path,
                            team_scope=in_scope,
                            configured=bool(configured),
                            observable=has_source and in_scope,
                            limitation=limitation_here,
                        )
                    )
    return resources, tracker_picker, workflow_picker, independent_pickup, limitation


def _signal_catalog() -> Any:
    from ..signal_catalog import build_catalog

    return build_catalog()


async def _repo_for_connection(
    config: Any,
    connection_name: str,
    resource_native_id: str,
) -> tuple[Any, Any] | None:
    """Find the configured repository and its connection for a provider query."""

    for tracker in config.trackers:
        if tracker.name != connection_name:
            continue
        for binding in config.bindings:
            if binding.tracker != tracker.name:
                continue
            for repo in binding.repos:
                if (
                    binding.tracker_scope_id == resource_native_id
                    or repo.project_id == resource_native_id
                    or repo.path == resource_native_id
                ):
                    host = config.code_host(repo.code_host)
                    return tracker, (host, repo, binding)
    for host in config.code_hosts:
        if host.name != connection_name:
            continue
        for binding in config.bindings:
            for repo in binding.repos:
                if repo.code_host == host.name and repo.project_id == resource_native_id:
                    return host, (host, repo, binding)
    return None



def _team_resource_in_scope(
    team: coworker_team_store.TeamReadback,
    host: Any,
    repo: Any,
    binding: Any,
) -> bool:
    identities = {
        repo.project_id,
        repo.path,
        binding.name,
        getattr(binding, "tracker_scope_id", ""),
    }
    return any(
        scope.provider_kind == host.kind
        and (not scope.host or scope.host == host.host)
        and scope.external_id in identities
        for scope in team.scopes
    )

async def _provider_labels_in(
    request: Request,
    team: coworker_team_store.TeamReadback,
    connection_name: str,
    resource_native_id: str,
) -> ProviderLabelsOut:
    registry: ForgeRegistry = request.app.state.forges
    config = registry.config
    found = await _repo_for_connection(config, connection_name, resource_native_id)
    if found is None:
        return ProviderLabelsOut(
            labels=[],
            observable=False,
            limitation="The selected connection/resource is not configured for this deployment.",
        )
    config_entry, (host, repo, binding) = found
    if not _team_resource_in_scope(team, host, repo, binding):
        return ProviderLabelsOut(
            labels=[],
            observable=False,
            limitation="The selected resource is outside this team's scope.",
        )
    if getattr(config_entry, "kind", "") != "github" or host.kind != "github":
        return ProviderLabelsOut(
            labels=[],
            observable=False,
            limitation=(
                "Actual label listing is unavailable for this provider in this build."
            ),
        )
    repository = RepositoryRef(
        host.kind, host.host, repo.project_id, repo.path
    )
    connection = registry.code_host_for(host.kind, host.host)
    adapter = connection.adapter(
        request.app.state.http_client, repository=repository
    )
    lister = getattr(adapter, "list_repository_labels", None)
    if lister is None:
        return ProviderLabelsOut(
            labels=[],
            observable=False,
            limitation="This provider adapter cannot list repository labels.",
        )
    try:
        names = await lister(repository)
    except Exception:  # noqa: BLE001 - provider read failure is a stated limitation.
        return ProviderLabelsOut(
            labels=[],
            observable=False,
            limitation="The provider labels could not be read with the configured connection.",
        )
    return ProviderLabelsOut(
        labels=[
            ProviderLabelOut(name=name)
            for name in names
            if not name.startswith(("base:", "repo:"))
        ],
        observable=True,
    )


async def _provider_workflows_in(
    request: Request,
    team: coworker_team_store.TeamReadback,
    connection_name: str,
    resource_native_id: str,
) -> ProviderWorkflowsOut:
    registry: ForgeRegistry = request.app.state.forges
    config = registry.config
    found = await _repo_for_connection(config, connection_name, resource_native_id)
    if found is None:
        return ProviderWorkflowsOut(
            workflows=[],
            observable=False,
            limitation="The selected connection/resource is not configured for this deployment.",
        )
    config_entry, (host, repo, binding) = found
    if not _team_resource_in_scope(team, host, repo, binding):
        return ProviderWorkflowsOut(
            workflows=[],
            observable=False,
            limitation="The selected resource is outside this team's scope.",
        )
    if getattr(config_entry, "kind", "") != "github" or host.kind != "github":
        return ProviderWorkflowsOut(
            workflows=[],
            observable=False,
            limitation=(
                "Actual workflow listing is available for configured GitHub repositories only."
            ),
        )
    repository = RepositoryRef(host.kind, host.host, repo.project_id, repo.path)
    connection = registry.code_host_for(host.kind, host.host)
    adapter = connection.adapter(
        request.app.state.http_client, repository=repository
    )
    lister = getattr(adapter, "list_repository_workflows", None)
    if lister is None:
        return ProviderWorkflowsOut(
            workflows=[],
            observable=False,
            limitation="This provider adapter cannot list repository workflows.",
        )
    try:
        rows = await lister(repository)
    except Exception:  # noqa: BLE001
        return ProviderWorkflowsOut(
            workflows=[],
            observable=False,
            limitation="The provider workflows could not be read with the configured connection.",
        )
    settings = get_settings()
    try:
        repo_id = int(repo.project_id)
    except ValueError:
        repo_id = 0
    sources = {
        source.wrapper_workflow_id
        for source in settings.factory_scheduled_sources
        if source.repository_id == repo_id
    }
    workflows = [
        ProviderWorkflowOut(
            id=int(row["id"]),
            name=str(row["name"]),
            path=str(row["path"]),
            state=str(row["state"]),
            observable=int(row["id"]) in sources,
            limitation=(
                None
                if int(row["id"]) in sources
                else "No scheduled CI source is configured for this actual workflow."
            ),
        )
        for row in rows
    ]
    return ProviderWorkflowsOut(
        workflows=workflows,
        observable=bool(sources),
        limitation=(
            None
            if sources
            else "No scheduled CI source is configured for this repository."
        ),
    )


async def _validate_enabled_rule_observable(
    request: Request,
    team: coworker_team_store.TeamReadback,
    spec: coworker_intake.IntakeRuleSpec,
) -> None:
    if spec.signal_key == coworker_intake.TRACKER_SIGNAL_KEY:
        if spec.provider_kind != "github":
            raise coworker_intake.IntakeRuleError(
                "pickup_picker_unavailable",
                "Actual label listing is unavailable for this provider in this build; "
                "connect a GitHub tracker to save an enabled label rule.",
            )
        labels = await _provider_labels_in(
            request, team, spec.connection_name, spec.resource_native_id
        )
        if not labels.observable:
            raise coworker_intake.IntakeRuleError(
                "pickup_picker_unavailable",
                labels.limitation
                or "The provider cannot observe the selected pickup labels as independent events.",
            )
        actual = {label.name for label in labels.labels}
        missing = [label for label in spec.pickup_labels if label not in actual]
        if missing:
            raise coworker_intake.IntakeRuleError(
                "pickup_picker_unavailable",
                f"These labels are not present in the selected repository: {', '.join(missing)}.",
            )
        return
    if spec.signal_key == coworker_intake.CI_SIGNAL_KEY:
        workflow_ids = {
            int(condition.value)
            for condition in spec.conditions
            if condition.field == "wrapper_workflow_id"
            and condition.operator in {"eq", "equals"}
            and isinstance(condition.value, int)
            and not isinstance(condition.value, bool)
        }
        listed = await _provider_workflows_in(
            request, team, spec.connection_name, spec.resource_native_id
        )
        observable_ids = {
            workflow.id for workflow in listed.workflows if workflow.observable
        }
        if not workflow_ids or not workflow_ids <= observable_ids:
            raise coworker_intake.IntakeRuleError(
                "workflow_not_observable",
                "This actual workflow is not a configured observable scheduled CI source yet.",
            )


@router.post(
    "/{team_id}/intake-rules/preview",
    response_model=CoworkerIntakeRulePreviewOut,
)
async def preview_intake_rule(
    team_id: uuid.UUID,
    body: CoworkerIntakeRulePreviewIn,
    request: Request,
    response: Response,
    administrator: AdministratorDep,
    tenant_id: CallerTenantDep,
) -> CoworkerIntakeRulePreviewOut:
    _ = administrator
    response.headers["Cache-Control"] = "no-store"
    try:
        async with _sessions(request).begin() as session:
            team = await coworker_team_store.read_team_in(session, team_id, tenant_id=tenant_id)
            _check_visible(team, tenant_id)
            extra: tuple[coworker_intake.IntakeRuleReadback, ...] = ()
            sample = dict(body.sample)
            if body.rule is not None:
                spec = _draft_spec(body.rule)
                spec = coworker_intake.validate_rule_spec(
                    spec, forges=request.app.state.forges.config
                )
                await _validate_enabled_rule_observable(request, team, spec)
                work_type = next(
                    (wt for wt in team.work_types if wt.id == spec.work_type_id), None
                )
                if work_type is None:
                    raise coworker_intake.IntakeRuleError(
                        "work_type_not_found", "The rule's work type is not on this team."
                    )
                member = next(
                    (m for m in team.members if m.agent_id == spec.agent_id), None
                )
                if member is None:
                    raise coworker_intake.IntakeRuleError(
                        "agent_not_found", "The rule's co-worker is not on this team."
                    )
                extra = (
                    coworker_intake.IntakeRuleReadback(
                        id=body.rule_id,
                        team_id=team.id,
                        team_name=team.name,
                        work_type_id=work_type.id,
                        work_type_slug=work_type.slug,
                        work_type_name=work_type.name,
                        agent_id=member.agent_id,
                        agent_name=member.agent_name,
                        signal_key=spec.signal_key,
                        provider_kind=spec.provider_kind,
                        source_host=spec.source_host,
                        connection_name=spec.connection_name,
                        binding_name=spec.binding_name,
                        resource_kind=spec.resource_kind,
                        resource_native_id=spec.resource_native_id,
                        resource_display_name=spec.resource_display_name,
                        pickup_labels=spec.pickup_labels,
                        conditions=spec.conditions,
                        notes=spec.notes,
                        enabled=spec.enabled,
                        match_summary=coworker_intake.derive_match_summary(
                            spec, work_type_name=work_type.name, team_name=team.name
                        ),
                    ),
                )
            elif body.rule_id is not None:
                existing_rule = next(
                    (rule for rule in team.intake_rules if rule.id == body.rule_id), None
                )
                if existing_rule is None:
                    raise coworker_team_store.IntakeRuleNotFound(str(body.rule_id))
                extra = (existing_rule,)
            if extra:
                only = extra[0]
                sample.setdefault("signal_key", only.signal_key)
                sample.setdefault("source_system_kind", only.provider_kind)
                sample.setdefault("source_host", only.source_host)
                sample.setdefault("resource_native_id", only.resource_native_id)
                if only.signal_key == coworker_intake.CI_SIGNAL_KEY:
                    sample.setdefault("state", "failed")
            envelope = {"signal_key": body.signal_key, **sample}
            evaluation = await coworker_intake.evaluate_rules_in(
                session,
                envelope,
                labels=tuple(body.labels),
                tenant_id=team.tenant_id,
                team_id=None,
                include_disabled=True,
                extra_rules=extra,
                allow_missing_provenance=True,
            )
            matches = [
                CoworkerIntakeRuleMatchOut(
                    rule_id=match.rule.id,
                    team_id=match.team_id,
                    team_name=match.rule.team_name,
                    work_type_id=match.work_type_id,
                    work_type_name=match.rule.work_type_name,
                    agent_id=match.agent_id,
                    agent_name=match.rule.agent_name,
                    status=match.status,
                    reason=match.reason,
                    match_summary=match.rule.match_summary,
                )
                for match in evaluation.matches
            ]
            return CoworkerIntakeRulePreviewOut(
                outcome=evaluation.outcome,
                message=evaluation.message,
                matches=matches,
            )
    except coworker_intake.IntakeRuleError as exc:
        raise _refusal(
            "intake_rule_invalid", str(exc), status.HTTP_422_UNPROCESSABLE_ENTITY
        ) from None
    except (LookupError, ValueError) as exc:
        raise _mapped(exc) from None


@router.get(
    "/{team_id}/provider-options",
    response_model=ProviderOptionsOut,
)
async def get_provider_options(
    team_id: uuid.UUID,
    request: Request,
    response: Response,
    administrator: AdministratorDep,
    tenant_id: CallerTenantDep,
    signal_key: Annotated[str, Query()],
) -> ProviderOptionsOut:
    _ = administrator
    response.headers["Cache-Control"] = "no-store"
    try:
        async with _sessions(request).begin() as session:
            team = await coworker_team_store.read_team_in(session, team_id, tenant_id=tenant_id)
            _check_visible(team, tenant_id)
    except (LookupError, ValueError) as exc:
        raise _mapped(exc) from None
    registry: ForgeRegistry = request.app.state.forges
    resources, picker, workflow_picker, independent, limitation = _provider_resources(
        team, registry.config, get_settings(), signal_key
    )
    return ProviderOptionsOut(
        signal_key=signal_key,
        resources=resources,
        label_picker_available=picker,
        workflow_picker_available=workflow_picker,
        independent_pickup=independent,
        limitation=limitation,
    )


@router.get(
    "/{team_id}/provider-options/labels",
    response_model=ProviderLabelsOut,
)
async def get_provider_labels(
    team_id: uuid.UUID,
    request: Request,
    response: Response,
    administrator: AdministratorDep,
    tenant_id: CallerTenantDep,
    connection_name: Annotated[str, Query()],
    resource_native_id: Annotated[str, Query()],
) -> ProviderLabelsOut:
    _ = administrator
    response.headers["Cache-Control"] = "no-store"
    try:
        async with _sessions(request).begin() as session:
            team = await coworker_team_store.read_team_in(session, team_id, tenant_id=tenant_id)
            _check_visible(team, tenant_id)
    except (LookupError, ValueError) as exc:
        raise _mapped(exc) from None
    return await _provider_labels_in(
        request, team, connection_name, resource_native_id
    )


@router.get(
    "/{team_id}/provider-options/workflows",
    response_model=ProviderWorkflowsOut,
)
async def get_provider_workflows(
    team_id: uuid.UUID,
    request: Request,
    response: Response,
    administrator: AdministratorDep,
    tenant_id: CallerTenantDep,
    connection_name: Annotated[str, Query()],
    resource_native_id: Annotated[str, Query()],
) -> ProviderWorkflowsOut:
    _ = administrator
    response.headers["Cache-Control"] = "no-store"
    try:
        async with _sessions(request).begin() as session:
            team = await coworker_team_store.read_team_in(session, team_id, tenant_id=tenant_id)
            _check_visible(team, tenant_id)
    except (LookupError, ValueError) as exc:
        raise _mapped(exc) from None
    return await _provider_workflows_in(
        request, team, connection_name, resource_native_id
    )


async def _apply_intake_rule(
    request: Request,
    team_id: uuid.UUID,
    rule_id: uuid.UUID | None,
    body: CoworkerIntakeRuleIn,
    administrator: AdministrativeActor,
    tenant_id: uuid.UUID | None,
) -> CoworkerTeamOut:
    actor = await _actor(request, administrator, tenant_id)
    registry: ForgeRegistry = request.app.state.forges
    spec = _draft_spec(body)
    try:
        async with _sessions(request).begin() as session:
            team = await coworker_team_store.read_team_in(session, team_id, tenant_id=tenant_id)
            _check_visible(team, tenant_id)
        if spec.enabled:
            await _validate_enabled_rule_observable(request, team, spec)
        async with _sessions(request).begin() as session:
            outcome = await coworker_team_store.upsert_intake_rule_in(
                session,
                team_id,
                rule_id,
                spec,
                body.expected_version,
                actor,
                registry.config,
                tenant_id=tenant_id,
            )
    except coworker_intake.IntakeRuleError as exc:
        raise _refusal(
            "intake_rule_invalid", str(exc), status.HTTP_422_UNPROCESSABLE_ENTITY
        ) from None
    except (LookupError, ValueError) as exc:
        raise _mapped(exc) from None
    if isinstance(outcome, coworker_team_store.TeamConflict):
        _check_visible(outcome.current, tenant_id)
        raise _conflict(outcome.current)
    _check_visible(outcome.team, tenant_id)
    return _team_out(outcome.team)


@router.post(
    "/{team_id}/intake-rules",
    response_model=CoworkerTeamOut,
    status_code=status.HTTP_201_CREATED,
    responses={**_NOT_FOUND, **_REFUSAL_409, **_UNBOUND},
)
async def create_intake_rule(
    team_id: uuid.UUID,
    body: CoworkerIntakeRuleIn,
    request: Request,
    response: Response,
    administrator: AdministratorDep,
    tenant_id: CallerTenantDep,
) -> CoworkerTeamOut:
    result = await _apply_intake_rule(request, team_id, None, body, administrator, tenant_id)
    response.headers["Cache-Control"] = "no-store"
    return result


@router.put(
    "/{team_id}/intake-rules/{rule_id}",
    response_model=CoworkerTeamOut,
    responses={**_NOT_FOUND, **_CONFLICT_OR_REFUSAL, **_UNBOUND},
)
async def update_intake_rule(
    team_id: uuid.UUID,
    rule_id: uuid.UUID,
    body: CoworkerIntakeRuleIn,
    request: Request,
    response: Response,
    administrator: AdministratorDep,
    tenant_id: CallerTenantDep,
) -> CoworkerTeamOut:
    result = await _apply_intake_rule(
        request, team_id, rule_id, body, administrator, tenant_id
    )
    response.headers["Cache-Control"] = "no-store"
    return result


@router.delete(
    "/{team_id}/intake-rules/{rule_id}",
    response_model=CoworkerTeamOut,
    responses={**_NOT_FOUND, **_CONFLICT_OR_REFUSAL},
)
async def delete_intake_rule(
    team_id: uuid.UUID,
    rule_id: uuid.UUID,
    request: Request,
    response: Response,
    administrator: AdministratorDep,
    tenant_id: CallerTenantDep,
    expected_version: Annotated[int, Query(ge=1)],
) -> CoworkerTeamOut:
    actor = await _actor(request, administrator, tenant_id)
    try:
        async with _sessions(request).begin() as session:
            outcome = await coworker_team_store.delete_intake_rule_in(
                session, team_id, rule_id, expected_version, actor, tenant_id=tenant_id
            )
    except (LookupError, ValueError) as exc:
        raise _mapped(exc) from None
    if isinstance(outcome, coworker_team_store.TeamConflict):
        _check_visible(outcome.current, tenant_id)
        raise _conflict(outcome.current)
    _check_visible(outcome.team, tenant_id)
    response.headers["Cache-Control"] = "no-store"
    return _team_out(outcome.team)
