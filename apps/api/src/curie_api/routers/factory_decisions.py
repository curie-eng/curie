"""Answer a factory work-item decision from the console (ADR 0299).

``POST /agents/{agent_id}/work-items/{work_item_id}/decision`` takes a
principal console session only, from the console's own origin, and refuses
any other credential sent beside it: the platform key, an operator or
adapter principal and the worker token decide nothing, alone or together
with a session. The person decides through the GitHub account linked to
them: their one active link in the GitHub host namespace of the governed
item's repository, whose current login the code host answers, and the
decision authority the GitHub and Slack surfaces use too
(`factory_decisions.decision_authority`, the start authority of the binding
serving the item). An administrator role grants nothing here.

The provider reads run with no database transaction open. The answer is then
applied once by `factory_decisions.apply_decision`, whose first step is this
route's fence: under the identity reader lock it locks the exact console
session row the cookie names ``FOR SHARE`` (logout's revocation update waits
for it), refuses a session revoked or expired since, re-reads the principal
active in an active tenant and requires the same single link. A logout, a
disabled principal, a suspended tenant or a revoked link during the provider
reads therefore leaves the decision outstanding with nothing written.

Every answer, refusals included, is ``Cache-Control: no-store``.
"""

from __future__ import annotations

import uuid
from collections.abc import Callable, Coroutine
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Annotated, Any

import httpx
from fastapi import APIRouter, Depends, HTTPException, Request, Response
from fastapi.exceptions import RequestValidationError
from fastapi.routing import APIRoute
from pydantic import ValidationError
from sqlalchemy import select
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from starlette.exceptions import HTTPException as StarletteHTTPException

from .. import factory_decisions as fd
from .. import identity_fence
from ..approval_auth import enforce_console_cookie_origin
from ..auth import require_principal_session
from ..config import get_settings
from ..crud.console import hash_console_credential, principal_is_active
from ..deps import SessionDep
from ..factory_autonomy import (
    AllowedOnce,
    AlwaysAllowed,
    AutonomyLevel,
    Decision,
    DecisionReceipt,
    DecisionRefused,
    DecisionStale,
    DecisionSuperseded,
)
from ..forges import types as forge_types
from ..forges.capabilities import Operation, supports
from ..forges.errors import ForgeError
from ..forges.hosts import issue_url as tracker_issue_url
from ..forges.registry import ForgeRegistry
from ..forges.types import Actor
from ..github_app import GitHubAppError
from ..models import (
    Agent,
    ConsoleSession,
    FactoryWorkItemDecision,
    IdentityLink,
    IdentityNamespace,
    Principal,
    WorkItem,
)
from ..schemas.factory_decisions import (
    FactoryDecisionAuthRefusal,
    FactoryDecisionIn,
    FactoryDecisionOut,
    FactoryDecisionRefusal,
    WorkItemDecisionOut,
)
from ..workitem_outcomes import decision_out
from .personal_enrollments import FOREIGN_CREDENTIAL_HEADERS, UNAUTHENTICATED

NO_STORE = {"Cache-Control": "no-store"}
# The ``identity_namespaces`` kind holding code host accounts by host.
GITHUB_HOST_KIND = "github_host"
_MESSAGES: dict[str, tuple[int, str]] = {
    "invalid_request": (
        422,
        "Send exactly decision_id, question_version, choice, displayed_level and request_key.",
    ),
    "not_found": (404, "No such agent, work item or decision is visible to this session."),
    "link_required": (
        403,
        "Deciding needs a GitHub account linked to you that can write to this repository.",
    ),
    "link_ambiguous": (
        403,
        "More than one GitHub account on this host is linked to you; keep exactly one to decide.",
    ),
    "not_eligible": (
        403,
        "Your linked GitHub account may not decide for this repository; it needs write access.",
    ),
    "authority_unavailable": (
        503,
        "GitHub could not be asked whether you may decide. Retry in a moment; "
        "the decision is still waiting.",
    ),
    "already_decided": (409, "This decision was already made."),
    "stale": (409, "The decision changed since it was shown. Review it again and answer."),
    "closed": (409, "This decision is no longer open."),
    "choice_not_offered": (422, "That choice is not offered for this decision."),
    "unavailable": (503, "The decision could not be recorded. Retry in a moment."),
}
_CODED: dict[str, Any] = {"model": FactoryDecisionRefusal}
_RESPONSES: dict[int | str, dict[str, Any]] = {
    401: {
        "model": FactoryDecisionAuthRefusal,
        "description": "Not an active principal's live console session, or another credential sent",
    },
    403: {
        "model": FactoryDecisionRefusal | FactoryDecisionAuthRefusal,
        "description": "`link_required`, `link_ambiguous`, `not_eligible`, or the console "
        "session origin rejected",
    },
    404: {**_CODED, "description": "`not_found`"},
    409: {
        **_CODED,
        "description": "`already_decided` (with the recorded outcome), `stale` (with the "
        "refreshed decision) or `closed`",
    },
    422: {**_CODED, "description": "`invalid_request` or `choice_not_offered`"},
    503: {**_CODED, "description": "`authority_unavailable` or `unavailable`"},
}


def _refusal(code: str, decision: WorkItemDecisionOut | None = None) -> HTTPException:
    status, message = _MESSAGES[code]
    detail: dict[str, Any] = {"code": code, "message": message}
    if decision is not None:
        detail["decision"] = decision.model_dump(mode="json")
    return HTTPException(status, detail, headers=NO_STORE)


def _unauthenticated() -> HTTPException:
    return HTTPException(401, UNAUTHENTICATED, headers=NO_STORE)


class _DecisionRoute(APIRoute):
    """Every answer is ``no-store``; a malformed request is one coded 422."""

    def get_route_handler(self) -> Callable[[Request], Coroutine[Any, Any, Response]]:
        handler = super().get_route_handler()

        async def no_store(request: Request) -> Response:
            try:
                response = await handler(request)
            except (RequestValidationError, ValidationError):
                raise _refusal("invalid_request") from None
            except StarletteHTTPException as error:
                error.headers = {**(error.headers or {}), **NO_STORE}
                raise
            response.headers.update(NO_STORE)
            return response

        return no_store


async def _session_only(request: Request) -> None:
    if any(name in request.headers for name in (*FOREIGN_CREDENTIAL_HEADERS, "Authorization")):
        raise _unauthenticated()


def _same_origin(request: Request) -> None:
    enforce_console_cookie_origin(request)


def governed_items(request: Request) -> fd.GovernedWorkItems:
    """The governed item port; tests override this dependency with a fake."""

    del request
    return fd.governed_work_items(get_settings())


DeciderDep = Annotated[Principal, Depends(require_principal_session)]
SameOriginDep = Annotated[None, Depends(_same_origin)]
GovernedDep = Annotated[fd.GovernedWorkItems, Depends(governed_items)]

router = APIRouter(
    prefix="/agents",
    tags=["factory-decisions"],
    route_class=_DecisionRoute,
    dependencies=[Depends(_session_only)],
)


@dataclass(frozen=True)
class _Link:
    """One identity link and the code host account id it names."""

    id: uuid.UUID
    account_id: str


async def _links(session: AsyncSession, principal: Principal, item: fd.GovernedItem) -> list[_Link]:
    """The principal's active links in the GitHub host namespace of the item's repository."""

    repository = item.repository
    if repository.kind != forge_types.GITHUB:
        return []
    host = repository.host.lower()
    rows = await session.execute(
        select(IdentityLink.id, IdentityLink.provider_native_id)
        .join(IdentityNamespace, IdentityNamespace.id == IdentityLink.identity_namespace_id)
        .where(
            IdentityNamespace.tenant_id == principal.tenant_id,
            IdentityNamespace.provider == repository.kind,
            IdentityNamespace.kind == GITHUB_HOST_KIND,
            IdentityNamespace.authority == host,
            IdentityNamespace.key == host,
            IdentityNamespace.status == "active",
            IdentityLink.tenant_id == principal.tenant_id,
            IdentityLink.principal_id == principal.id,
            IdentityLink.revoked_at.is_(None),
        )
        .order_by(IdentityLink.id)
    )
    return [_Link(link_id, str(account)) for link_id, account in rows.tuples().all()]


async def _actor(
    registry: ForgeRegistry, client: httpx.AsyncClient, item: fd.GovernedItem, link: _Link
) -> Actor:
    """The linked account's current login, read from the code host now; no
    database transaction is open."""

    repository = item.repository
    installations = (
        None if item.installation_id is None else {repository.path: item.installation_id}
    )
    try:
        connection = registry.code_host_for(repository.kind, repository.host)
        code_host = connection.adapter(client, installations=installations, repository=repository)
        if not supports(code_host.capabilities, Operation.ACCOUNT_LOGIN):
            raise _refusal("not_eligible")
        login = await code_host.account_login(repository, link.account_id)
    except (ForgeError, GitHubAppError, httpx.HTTPError):
        raise _refusal("authority_unavailable") from None
    if login is None:
        raise _refusal("not_eligible")
    return Actor(id=link.account_id, login=login)


def _fence(
    token: str, principal_id: uuid.UUID, tenant_id: uuid.UUID, item: fd.GovernedItem, link: _Link
) -> Callable[[AsyncSession], Coroutine[Any, Any, None]]:
    """The identity fence `apply_decision` runs first in its transaction."""

    async def revalidate(session: AsyncSession) -> None:
        await identity_fence.lock_identity_reader(session)
        # FOR SHARE conflicts with logout's revocation update, so a logout
        # either landed before this read (refused here) or waits for commit.
        row = await session.scalar(
            select(ConsoleSession)
            .where(ConsoleSession.session_token_hash == hash_console_credential(token))
            .with_for_update(read=True)
            .execution_options(populate_existing=True)
        )
        now = datetime.now(UTC).replace(tzinfo=None)
        if (
            row is None
            or row.principal_id != principal_id
            or row.revoked_at is not None
            or row.session_expires_at is None
            or row.session_expires_at <= now
        ):
            raise _unauthenticated()
        principal = await session.get(Principal, principal_id, populate_existing=True)
        if (
            principal is None
            or principal.tenant_id != tenant_id
            or not await principal_is_active(session, principal)
        ):
            raise _unauthenticated()
        if await _links(session, principal, item) != [link]:
            raise _refusal("link_required")

    return revalidate


async def _governed(
    session: AsyncSession,
    principal: Principal,
    agent_id: uuid.UUID,
    work_item_id: uuid.UUID,
    decision_id: uuid.UUID,
    governed: fd.GovernedWorkItems,
) -> fd.GovernedItem:
    """Visibility, then the governed item; every miss is the same 404."""

    agent_tenant = await session.scalar(select(Agent.tenant_id).where(Agent.id == agent_id))
    if agent_tenant is None or agent_tenant != principal.tenant_id:
        raise _refusal("not_found")
    found = await session.scalar(
        select(FactoryWorkItemDecision.id)
        .join(WorkItem, WorkItem.id == FactoryWorkItemDecision.work_item_id)
        .where(
            FactoryWorkItemDecision.id == decision_id,
            FactoryWorkItemDecision.work_item_id == work_item_id,
            FactoryWorkItemDecision.agent_id == agent_id,
            WorkItem.agent_id == agent_id,
            WorkItem.tenant_id == principal.tenant_id,
        )
    )
    if found is None:
        raise _refusal("not_found")
    item = await governed.lookup(session, work_item_id)
    if item is None or item.factory != agent_id:
        raise _refusal("closed")
    return item


def _answer(outcome: fd.ApplyOutcome, issue_url: str) -> FactoryDecisionOut:
    result = outcome.result
    view = None if outcome.view is None else decision_out(outcome.view, issue_url)
    if isinstance(result, AllowedOnce | AlwaysAllowed):
        assert view is not None
        if isinstance(result, AlwaysAllowed):
            return FactoryDecisionOut(result="always_allowed", decision=view)
        return FactoryDecisionOut(result="allowed_once", decision=view)
    if isinstance(result, DecisionSuperseded):
        raise _refusal("already_decided", view)
    if isinstance(result, DecisionStale):
        raise _refusal("stale", view)
    if isinstance(result, fd.DecisionClosed):
        raise _refusal("closed")
    assert isinstance(result, DecisionRefused)
    if result.reason == "choice_not_offered":
        raise _refusal("choice_not_offered", view)
    if result.reason == "actor_not_eligible":
        raise _refusal("not_eligible")
    raise _refusal("authority_unavailable")


@router.post(
    "/{agent_id}/work-items/{work_item_id}/decision",
    response_model=FactoryDecisionOut,
    responses=_RESPONSES,
)
async def decide_work_item(
    request: Request,
    agent_id: uuid.UUID,
    work_item_id: uuid.UUID,
    body: FactoryDecisionIn,
    principal: DeciderDep,
    _origin: SameOriginDep,
    session: SessionDep,
    governed: GovernedDep,
) -> FactoryDecisionOut:
    """Allow the decision's repair once, or always allow its level on the workflow.

    "once" covers this work item's proposed repair only. "always" sets the
    workflow's own level to the level the repair needs (offered only when that
    level is known); the factory default and other workflows are untouched.
    """

    token = request.state.principal_session_token
    tenant_id, principal_id = principal.tenant_id, principal.id
    try:
        item = await _governed(
            session, principal, agent_id, work_item_id, body.decision_id, governed
        )
        links = await _links(session, principal, item)
    except DBAPIError:
        await session.rollback()
        raise _refusal("unavailable") from None
    # End the read transaction: no snapshot or lock is held across provider reads.
    await session.rollback()
    if not links:
        raise _refusal("link_required")
    if len(links) > 1:
        raise _refusal("link_ambiguous")
    (link,) = links
    registry: ForgeRegistry = request.app.state.forges
    client: httpx.AsyncClient = request.app.state.http_client
    actor = await _actor(registry, client, item, link)
    try:
        if not await fd.decision_authority(registry, client, item, actor):
            raise _refusal("not_eligible")
    except fd.AuthorityUnavailable:
        raise _refusal("authority_unavailable") from None
    decision = Decision(
        work_item_id=work_item_id,
        question_id=body.decision_id,
        question_version=body.question_version,
        choice=body.choice,
        displayed_level="unknown"
        if body.displayed_level == "unknown"
        else AutonomyLevel(body.displayed_level),
        actor=actor,
        receipt=DecisionReceipt(surface="console", source_id=str(body.request_key)),
    )
    sessions: async_sessionmaker[AsyncSession] = request.app.state.sessionmaker
    try:
        outcome = await fd.apply_decision(
            sessions,
            decision,
            governed=governed,
            revalidate=_fence(token, principal_id, tenant_id, item, link),
        )
    except fd.DecisionNotFound:
        raise _refusal("not_found") from None
    except (fd.ContinuationUnavailable, DBAPIError):
        raise _refusal("unavailable") from None
    return _answer(outcome, tracker_issue_url(get_settings(), item.issue, item.repository))
