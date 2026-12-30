"""Read and change a factory's autonomy policy (ADR 0299).

Every route takes the platform key or a live console session
(``require_administrator``, ADR-0083); no scoped credential reaches them. A
principal's console session sees only an agent of its own tenant, and another
tenant's agent is the same 404 as an unknown one.

Writes go through ``compare_and_set_in`` and ``enroll_workflow_in``, the one
settings operation, and answer the full readback, taken in the write's own
transaction under the policy row lock it holds, so the answer is the version
this write produced or met and never a later one. A stale ``expected_version``
is a 409 carrying the current readback, so a client can show what changed
without another read.
The actor recorded on a change comes only from the credential, never the body.
"""

from __future__ import annotations

import uuid
from typing import Annotated, Any

from fastapi import APIRouter, Depends, HTTPException, Request, Response, status
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from ..auth import AdministrativeActor, require_administrator
from ..coworker_team_store import RepositoryNotBound
from ..factory_autonomy import (
    AutonomyLevel,
    BoundWorkflow,
    FactoryDefault,
    PolicyConflict,
    WorkflowOverride,
    WorkflowSetting,
)
from ..factory_autonomy_levels import ALWAYS_ASK, LEVELS
from ..factory_autonomy_store import (
    INHERIT,
    FactoryNotFound,
    PilotWorkflowAlreadyEnrolled,
    PolicyReadback,
    PostgresPolicySettings,
    WorkflowNotEnrolled,
    compare_and_set_in,
    enroll_workflow_in,
    readback_at_in,
)
from ..forges.registry import ForgeRegistry
from ..forges.types import Actor, RepositoryRef
from ..models import Agent, ConsoleSession, Principal
from ..schemas.factory_autonomy import (
    FactoryAutonomyActorOut,
    FactoryAutonomyConflict,
    FactoryAutonomyConflictDetail,
    FactoryAutonomyDefaultIn,
    FactoryAutonomyDefaultOut,
    FactoryAutonomyEffectiveOut,
    FactoryAutonomyEnrollIn,
    FactoryAutonomyLevelOut,
    FactoryAutonomyOut,
    FactoryAutonomyRefusal,
    FactoryAutonomyRepositoryOut,
    FactoryAutonomyWorkflowIn,
    FactoryAutonomyWorkflowOut,
)

AdministratorDep = Annotated[AdministrativeActor, Depends(require_administrator)]

router = APIRouter(
    prefix="/agents",
    tags=["factory-autonomy"],
    dependencies=[Depends(require_administrator)],
)

PLATFORM_KEY_ACTOR = Actor(id="platform-key", login="platform key")
_NOT_FOUND: dict[int | str, dict[str, Any]] = {
    404: {"model": FactoryAutonomyRefusal, "description": "`factory_not_found`"}
}
_WRITE_REFUSALS: dict[int | str, dict[str, Any]] = {
    **_NOT_FOUND,
    409: {"model": FactoryAutonomyConflict, "description": "`policy_version_conflict`"},
}
# Enrollment's 422 is either FastAPI's validation list or the coded refusal.
_SHAPE_OR_UNBOUND: dict[str, Any] = {
    "description": "Validation error or `repository_not_bound`",
    "content": {
        "application/json": {
            "schema": {
                "anyOf": [
                    {"$ref": "#/components/schemas/HTTPValidationError"},
                    {"$ref": "#/components/schemas/FactoryAutonomyRefusal"},
                ]
            }
        }
    },
}


def _sessions(request: Request) -> async_sessionmaker[AsyncSession]:
    sessions: async_sessionmaker[AsyncSession] = request.app.state.sessionmaker
    return sessions


def _refusal(
    code: str, message: str, status_code: int = status.HTTP_404_NOT_FOUND
) -> HTTPException:
    return HTTPException(status_code, {"code": code, "message": message})


def _factory_not_found() -> HTTPException:
    return _refusal("factory_not_found", "No such agent is visible to this credential.")


def _subject(actor: AdministrativeActor) -> tuple[str, uuid.UUID]:
    kind, _, raw = (actor.subject or "").partition(":")
    return kind, uuid.UUID(raw)


async def _visible_actor(
    request: Request, agent_id: uuid.UUID, administrator: AdministrativeActor
) -> Actor:
    """Who is acting, after refusing an agent this credential may not see.

    A principal session acts as ``principal:<id>`` named by its display name,
    else its email, else that id. A login-code session acts as
    ``session:<id>`` named by the subject it was minted for, else "console
    session". The platform key acts as itself.
    """

    async with _sessions(request)() as session:
        agent_tenant = await session.scalar(select(Agent.tenant_id).where(Agent.id == agent_id))
        if agent_tenant is None:
            raise _factory_not_found()
        if administrator.kind == "platform_key":
            return PLATFORM_KEY_ACTOR
        subject = administrator.subject
        assert subject is not None  # a console session always has one
        kind, identifier = _subject(administrator)
        if kind == "principal":
            principal = await session.get(Principal, identifier)
            if principal is None or principal.tenant_id != agent_tenant:
                raise _factory_not_found()
            names = (principal.display_name, principal.email)
            login = next((name for name in names if name and name.strip()), subject)
            return Actor(id=subject, login=login)
        bound = await session.scalar(
            select(ConsoleSession.subject).where(ConsoleSession.id == identifier)
        )
        login = bound if bound and bound.strip() else "console session"
        return Actor(id=subject, login=login)


def _actor_out(actor: Actor | None) -> FactoryAutonomyActorOut | None:
    return None if actor is None else FactoryAutonomyActorOut(id=actor.id, login=actor.login)


def _override_out(override: WorkflowOverride) -> Any:
    return INHERIT if override == INHERIT else int(override)


def _readback(policy: PolicyReadback) -> FactoryAutonomyOut:
    return FactoryAutonomyOut(
        version=policy.version,
        default=FactoryAutonomyDefaultOut(
            level=int(policy.default.level),
            updated_by=_actor_out(policy.default.updated_by),
            updated_at=policy.default.updated_at,
        ),
        workflows=[
            FactoryAutonomyWorkflowOut(
                repository=FactoryAutonomyRepositoryOut(
                    kind=workflow.workflow.repository.kind,
                    host=workflow.workflow.repository.host,
                    project_id=workflow.workflow.repository.project_id,
                    path=workflow.workflow.repository.path,
                ),
                workflow_id=workflow.workflow.workflow_id,
                override=_override_out(workflow.override),
                effective=FactoryAutonomyEffectiveOut(
                    level=int(workflow.effective.level), source=workflow.effective.source
                ),
                enrolled_at=workflow.enrolled_at,
                updated_by=FactoryAutonomyActorOut(
                    id=workflow.updated_by.id, login=workflow.updated_by.login
                ),
                updated_at=workflow.updated_at,
            )
            for workflow in policy.workflows
        ],
        levels=[
            FactoryAutonomyLevelOut(
                level=int(level.level), name=level.name, description=level.description
            )
            for level in LEVELS
        ],
        always_ask=ALWAYS_ASK,
    )


async def _current(settings: PostgresPolicySettings, agent_id: uuid.UUID) -> FactoryAutonomyOut:
    try:
        return _readback(await settings.read_policy(agent_id))
    except FactoryNotFound:
        raise _factory_not_found() from None


async def _apply(
    request: Request,
    agent_id: uuid.UUID,
    administrator: AdministrativeActor,
    change: FactoryDefault | WorkflowSetting,
    expected_version: int,
) -> FactoryAutonomyOut:
    """Change the policy and answer the version this change produced or met.

    The readback is taken in the change's own transaction, under the policy
    row lock it holds, so a write that commits right after this one never
    shows in this one's answer.
    """

    actor = await _visible_actor(request, agent_id, administrator)
    try:
        async with _sessions(request).begin() as session:
            outcome = await compare_and_set_in(session, agent_id, change, expected_version, actor)
            version = (
                outcome.current_version if isinstance(outcome, PolicyConflict) else outcome.version
            )
            current = _readback(await readback_at_in(session, agent_id, version))
    except FactoryNotFound:
        raise _factory_not_found() from None
    except WorkflowNotEnrolled:
        raise _refusal(
            "workflow_not_enrolled",
            "This workflow is not enrolled in the factory's autonomy policy. Enroll it first.",
        ) from None
    if isinstance(outcome, PolicyConflict):
        detail = FactoryAutonomyConflictDetail(
            code="policy_version_conflict", current_version=current.version, current=current
        )
        raise HTTPException(status.HTTP_409_CONFLICT, detail.model_dump(mode="json"))
    return current


@router.get(
    "/{agent_id}/factory-autonomy",
    response_model=FactoryAutonomyOut,
    responses=_NOT_FOUND,
)
async def read_factory_autonomy(
    agent_id: uuid.UUID, request: Request, administrator: AdministratorDep
) -> FactoryAutonomyOut:
    """The factory default, every enrolled workflow, and what each level means."""

    await _visible_actor(request, agent_id, administrator)
    return await _current(PostgresPolicySettings(_sessions(request)), agent_id)


@router.put(
    "/{agent_id}/factory-autonomy/default",
    response_model=FactoryAutonomyOut,
    responses=_WRITE_REFUSALS,
)
async def set_factory_autonomy_default(
    agent_id: uuid.UUID,
    body: FactoryAutonomyDefaultIn,
    request: Request,
    administrator: AdministratorDep,
) -> FactoryAutonomyOut:
    """Set the factory default level, if the policy is still at ``expected_version``."""

    change = FactoryDefault(level=AutonomyLevel(body.level))
    return await _apply(request, agent_id, administrator, change, body.expected_version)


@router.put(
    "/{agent_id}/factory-autonomy/workflow",
    response_model=FactoryAutonomyOut,
    responses={
        **_WRITE_REFUSALS,
        404: {
            "model": FactoryAutonomyRefusal,
            "description": "`factory_not_found` or `workflow_not_enrolled`",
        },
    },
)
async def set_factory_autonomy_workflow(
    agent_id: uuid.UUID,
    body: FactoryAutonomyWorkflowIn,
    request: Request,
    administrator: AdministratorDep,
) -> FactoryAutonomyOut:
    """Set an enrolled workflow's override, or ``inherit`` to follow the default."""

    repository = body.repository
    workflow = BoundWorkflow(
        # The path is display only and never part of identity, and a change
        # never writes it, so the identity stands in for it here.
        repository=RepositoryRef(
            kind=repository.kind,
            host=repository.host,
            project_id=repository.project_id,
            path=repository.project_id,
        ),
        workflow_id=body.workflow_id,
    )
    override: WorkflowOverride = (
        INHERIT if body.override == INHERIT else AutonomyLevel(body.override)
    )
    change = WorkflowSetting(workflow=workflow, override=override)
    return await _apply(request, agent_id, administrator, change, body.expected_version)


@router.post(
    "/{agent_id}/factory-autonomy/workflows",
    response_model=FactoryAutonomyOut,
    status_code=status.HTTP_201_CREATED,
    responses={
        **_NOT_FOUND,
        200: {"model": FactoryAutonomyOut, "description": "Already enrolled; nothing changed"},
        409: {
            "model": FactoryAutonomyRefusal,
            "description": "`pilot_workflow_already_enrolled`",
        },
        422: _SHAPE_OR_UNBOUND,
    },
)
async def enroll_factory_autonomy_workflow(
    agent_id: uuid.UUID,
    body: FactoryAutonomyEnrollIn,
    request: Request,
    response: Response,
    administrator: AdministratorDep,
) -> FactoryAutonomyOut:
    """Enroll the factory's one pilot CI workflow at the pilot override (201).

    Enrolling the workflow already enrolled changes nothing (200). A
    repository no binding of this deployment's forges config lists is 422
    ``repository_not_bound``; a different workflow while one is enrolled is
    409 ``pilot_workflow_already_enrolled``. Neither refusal writes anything.
    """

    actor = await _visible_actor(request, agent_id, administrator)
    repository = body.repository
    workflow = BoundWorkflow(
        repository=RepositoryRef(
            kind=repository.kind,
            host=repository.host,
            project_id=repository.project_id,
            path=repository.path,
        ),
        workflow_id=body.workflow_id,
    )
    registry: ForgeRegistry = request.app.state.forges
    try:
        async with _sessions(request).begin() as session:
            enrollment = await enroll_workflow_in(
                session, agent_id, workflow, actor, registry.config
            )
            current = _readback(await readback_at_in(session, agent_id, enrollment.version))
    except FactoryNotFound:
        raise _factory_not_found() from None
    except RepositoryNotBound:
        raise _refusal(
            "repository_not_bound",
            "No binding of this deployment's forges config lists this repository.",
            status.HTTP_422_UNPROCESSABLE_ENTITY,
        ) from None
    except PilotWorkflowAlreadyEnrolled:
        raise _refusal(
            "pilot_workflow_already_enrolled",
            "This factory already has its one pilot workflow enrolled.",
            status.HTTP_409_CONFLICT,
        ) from None
    if not enrollment.enrolled:
        response.status_code = status.HTTP_200_OK
    return current
