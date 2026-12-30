"""Signed proxy-to-API proof endpoints (ADR 0297).

Runs 2a and 2b: the workload proof exchange, for MCP calls and uploads. Run 4:
the worker's registration of an approved resume's execution grant, and the
proxy's approval redemption. Run 6: the hosted peer exchange, where a calling
connector's implementation trades the agent workload token it received for one
addressed to a peer connector. ADR 0301: the proxy reads the decision of an
approval its own connector's ticket created.
"""

from __future__ import annotations

import math
import time
import uuid
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Annotated, cast

from curie_connector_auth import ProofRefused
from curie_connector_auth._wire import Scope
from fastapi import APIRouter, Depends, HTTPException, Request, Response, status
from fastapi.responses import JSONResponse
from sqlalchemy import select
from sqlalchemy.exc import IntegrityError

from .. import (
    connector_attachment_uploads,
    connector_grant_status,
    connector_redemption,
    connector_withdrawal,
)
from ..__main__ import TLS_LISTENER_SCOPE_KEY
from ..auth import require_internal_worker_token
from ..config import Settings, get_settings
from ..connector_proofs import (
    PROXY_AUTH_HEADER,
    ConnectorProofSigner,
    ProxyAuthClaims,
    agent_subject,
    connector_audience,
    exchange_audience,
    parse_proxy_auth_unverified,
    peer_credential_sha256,
    verify_caller_token,
    verify_parent_workload,
    verify_proxy_auth_signature,
    verify_upload_token,
)
from ..crud import agents as crud_agents
from ..crud import hosted_connectors as crud_hosted_connectors
from ..deps import SessionDep
from ..identity.http_approval import identity_runtime
from ..models import Agent, Approval, ApprovalStatus, HostedConnectorRegistration
from ..schemas.connectors import (
    ApprovalGrantRegistered,
    ApprovalGrantRegistration,
    ApprovalGrantStatusRequest,
    ApprovalGrantStatusResponse,
    ApprovalRedemptionRequest,
    ApprovalRedemptionResponse,
    ApprovalStatusRequest,
    ApprovalStatusResponse,
    ApprovalWithdrawalRequest,
    ApprovalWithdrawalResponse,
    ConnectorStateTokenOut,
    PeerExchangeRequest,
    WorkloadExchangeRequest,
    WorkloadExchangeResponse,
)
from . import state as state_router

router = APIRouter(prefix="/v1/connector-proofs", tags=["connector proofs"])
internal_router = APIRouter(
    prefix="/v1/internal/connector-proofs",
    tags=["internal-connector-proofs"],
    dependencies=[Depends(require_internal_worker_token)],
)


def _refused(code: str) -> HTTPException:
    return HTTPException(
        status_code=status.HTTP_503_SERVICE_UNAVAILABLE
        if code == "authority_unavailable"
        else status.HTTP_403_FORBIDDEN,
        detail=code,
        headers={"Cache-Control": "no-store"},
    )


def _require_https(request: Request) -> None:
    """Refuse a request that did not arrive on the API's HTTPS listener."""
    tls_listener = request.scope.get(TLS_LISTENER_SCOPE_KEY)
    if tls_listener is False or (tls_listener is None and request.scope.get("scheme") != "https"):
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="https_required",
            headers={"Cache-Control": "no-store"},
        )


@dataclass(frozen=True, slots=True)
class _AuthenticatedProxy:
    registration: HostedConnectorRegistration
    claims: ProxyAuthClaims
    settings: Settings
    signer: ConnectorProofSigner
    now: int


async def _authenticate_connector_proxy(
    request: Request, session: SessionDep
) -> _AuthenticatedProxy:
    """Authenticate ``X-Curie-Connector-Proxy-Auth`` over HTTPS before body parsing.

    Refuses cleartext HTTP requests with 403 ``https_required``, and returns 401
    on missing, repeated, comma-joined, expired, wrong-audience, wrong-role or
    unverified proxy assertions, never accepting ``X-API-Key``.
    """
    _require_https(request)
    headers = request.headers.getlist(PROXY_AUTH_HEADER)
    if len(headers) != 1 or not headers[0] or "," in headers[0]:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="invalid_proxy_auth",
            headers={"Cache-Control": "no-store"},
        )
    settings = get_settings()
    signer = ConnectorProofSigner(settings)
    try:
        expected_aud = exchange_audience(signer.issuer)
    except ProofRefused:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="authority_unavailable",
            headers={"Cache-Control": "no-store"},
        ) from None

    now = math.floor(time.time())
    try:
        claims = parse_proxy_auth_unverified(
            headers[0], expected_exchange_audience=expected_aud, now=now
        )
    except ValueError:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="invalid_proxy_auth",
            headers={"Cache-Control": "no-store"},
        ) from None

    registration = await crud_hosted_connectors.get_registration_by_id(
        session, claims.connector_id
    )
    if (
        registration is None
        or registration.tenant_id != claims.tenant_id
        or not registration.proxy_public_key
    ):
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="invalid_proxy_auth",
            headers={"Cache-Control": "no-store"},
        )
    try:
        verify_proxy_auth_signature(claims, registration.proxy_public_key)
    except ValueError:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="invalid_proxy_auth",
            headers={"Cache-Control": "no-store"},
        ) from None

    return _AuthenticatedProxy(
        registration=registration,
        claims=claims,
        settings=settings,
        signer=signer,
        now=now,
    )


ProxyAuthDep = Annotated[_AuthenticatedProxy, Depends(_authenticate_connector_proxy)]


@router.post("/exchange", response_model=WorkloadExchangeResponse)
async def exchange_workload_proof(
    data: WorkloadExchangeRequest,
    request: Request,
    proxy: ProxyAuthDep,
    session: SessionDep,
    response: Response,
) -> WorkloadExchangeResponse:
    """Exchange a verified ``cct`` (MCP) or ``ccu`` (upload) for a ``curie-workload+jwt``."""
    response.headers["Cache-Control"] = "no-store"
    registration = proxy.registration
    settings = proxy.settings
    expected_connector_aud = connector_audience(registration.tenant_id, registration.id)

    if data.aud != expected_connector_aud:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="wrong_audience",
            headers={"Cache-Control": "no-store"},
        )
    scope = data.scope
    if (scope, data.body_sha256 is None) not in (
        ("mcp", True),
        ("upload", False),
        ("attachment_upload", False),
    ):
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="binding_mismatch",
            headers={"Cache-Control": "no-store"},
        )
    if not (settings.connector_proof_required or registration.proof_required):
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="binding_mismatch",
            headers={"Cache-Control": "no-store"},
        )

    caller_proxy = settings.connector_proxy()
    if caller_proxy is None or not caller_proxy.public_keys:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="authority_unavailable",
            headers={"Cache-Control": "no-store"},
        )

    try:
        if scope in ("upload", "attachment_upload"):
            verified_caller = verify_upload_token(
                caller_proxy.public_keys,
                data.caller_token,
                connector=registration.connector,
                now=proxy.now,
                require_attachment=scope == "attachment_upload",
            )
        else:
            verified_caller = verify_caller_token(
                caller_proxy.public_keys, data.caller_token, now=proxy.now
            )
    except ProofRefused as exc:
        code = exc.code
        http_status = (
            status.HTTP_503_SERVICE_UNAVAILABLE
            if code == "authority_unavailable"
            else status.HTTP_403_FORBIDDEN
        )
        raise HTTPException(
            status_code=http_status,
            detail=code,
            headers={"Cache-Control": "no-store"},
        ) from None

    owning_agent = await crud_agents.get_agent(
        session, registration.agent_id, tenant_id=registration.tenant_id
    )
    if owning_agent is None or owning_agent.tenant_id != registration.tenant_id:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="binding_mismatch",
            headers={"Cache-Control": "no-store"},
        )
    allowed_agents = (
        set(registration.admitted_agents)
        if registration.admitted_agents is not None
        else {owning_agent.name}
    )
    if verified_caller.agent not in allowed_agents:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="binding_mismatch",
            headers={"Cache-Control": "no-store"},
        )

    caller_agent = (
        owning_agent
        if verified_caller.agent == owning_agent.name
        else await crud_agents.get_agent_by_name(
            session, verified_caller.agent, tenant_id=registration.tenant_id
        )
    )
    if caller_agent is None or caller_agent.tenant_id != registration.tenant_id:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="binding_mismatch",
            headers={"Cache-Control": "no-store"},
        )

    if scope == "attachment_upload":
        assert data.body_sha256 is not None
        try:
            await connector_attachment_uploads.require_verified_attachment(
                request.app.state.valkey,
                session,
                agent_id=caller_agent.id,
                claim=verified_caller.claim,
                digest=data.body_sha256,
            )
        except ProofRefused as exc:
            raise _refused(exc.code) from None

    try:
        signed = proxy.signer.mint_workload(
            tenant_id=registration.tenant_id,
            audience=expected_connector_aud,
            subject=agent_subject(registration.tenant_id, caller_agent.id),
            scope=cast(Scope, scope),
            body_sha256=data.body_sha256,
            parent_exp=verified_caller.exp,
        )
    except ProofRefused as exc:
        http_status = (
            status.HTTP_503_SERVICE_UNAVAILABLE
            if exc.code == "authority_unavailable"
            else status.HTTP_403_FORBIDDEN
        )
        raise HTTPException(
            status_code=http_status,
            detail=exc.code,
            headers={"Cache-Control": "no-store"},
        ) from None
    except ValueError:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="expired",
            headers={"Cache-Control": "no-store"},
        ) from None

    return WorkloadExchangeResponse(workload_token=signed.token)


WORKLOAD_HEADER = "X-Curie-Workload"
_BEARER_PREFIX = "Bearer "


def _peer_unauthorized() -> HTTPException:
    return HTTPException(
        status_code=status.HTTP_401_UNAUTHORIZED,
        detail="invalid_peer_credential",
        headers={"Cache-Control": "no-store", "WWW-Authenticate": "Bearer"},
    )


def _extract_peer_credential_digest(request: Request) -> str:
    """Extract and digest ``Authorization: Bearer`` after verifying HTTPS."""
    _require_https(request)
    values = request.headers.getlist("Authorization")
    if len(values) != 1 or not values[0].startswith(_BEARER_PREFIX):
        raise _peer_unauthorized()
    try:
        return peer_credential_sha256(values[0][len(_BEARER_PREFIX) :])
    except ValueError:
        raise _peer_unauthorized() from None


async def _authenticate_peer_caller(
    request: Request, session: SessionDep
) -> HostedConnectorRegistration:
    """The calling connector whose peer credential digest the bearer text matches.

    Refuses cleartext HTTP with 403 ``https_required`` and a missing, repeated,
    malformed or unknown bearer with 401 before any body parsing.
    """
    digest = _extract_peer_credential_digest(request)
    caller = await crud_hosted_connectors.get_registration_by_peer_credential(session, digest)
    if caller is None:
        raise _peer_unauthorized()
    return caller


PeerCallerDep = Annotated[HostedConnectorRegistration, Depends(_authenticate_peer_caller)]


@router.post("/state-token", response_model=ConnectorStateTokenOut)
async def refresh_connector_state_token(
    request: Request,
    session: SessionDep,
    response: Response,
) -> ConnectorStateTokenOut:
    """Self-refresh a 1-hour ``state.connector`` token using the connector's peer credential.

    Amends ADR 0297 per ADR 0311: requires verified HTTPS and ``Authorization: Bearer``
    matching ``HostedConnectorRegistration.peer_credential_sha256``, locks the registration
    row with ``FOR UPDATE`` + ``populate_existing`` before re-checking the digest, effective
    proof requirement, and active hosted admission (``admitted_agents is not None``), and
    mints a short-lived token bound to the locked row's ``state_token_generation``.
    """
    digest = _extract_peer_credential_digest(request)
    caller = await crud_hosted_connectors.get_registration_by_peer_credential(session, digest)
    if caller is None:
        raise _peer_unauthorized()
    row = await crud_hosted_connectors.lock_registration_by_id(session, caller.id)
    if row is None or row.peer_credential_sha256 != digest:
        raise _peer_unauthorized()
    settings = get_settings()
    if not (settings.connector_proof_required or row.proof_required) or row.admitted_agents is None:
        raise _refused("binding_mismatch")
    token, credential_id, exp = state_router.mint_connector_state_token(
        api_key=settings.api_key,
        agent_id=row.agent_id,
        connector=row.connector,
        registration_id=row.id,
        generation=row.state_token_generation,
        ttl_s=state_router.CONNECTOR_STATE_SELF_REFRESH_TTL_S,
    )
    out = ConnectorStateTokenOut(
        token=token,
        credential_id=credential_id,
        agent_id=row.agent_id,
        connector=row.connector,
        registration_id=row.id,
        namespace=state_router.connector_namespace(row.connector),
        generation=row.state_token_generation,
        expires_at=datetime.fromtimestamp(exp, tz=UTC),
    )
    await session.commit()
    response.headers["Cache-Control"] = "no-store"
    return out


@router.post("/peer-exchange", response_model=WorkloadExchangeResponse)
async def exchange_peer_workload_proof(
    data: PeerExchangeRequest,
    caller: PeerCallerDep,
    request: Request,
    session: SessionDep,
) -> JSONResponse:
    """Exchange an agent workload token received by A for one addressed to peer B.

    A authenticates with its peer credential and presents, in
    ``X-Curie-Workload``, the unexpired direct agent token its own proxy
    forwarded to it. The minted token's ``sub`` is A's connector URN, its
    ``act.sub`` is the originating agent, and its expiry is capped by the
    parent. A peer token is never exchanged again (no second hop).
    """
    settings = get_settings()
    signer = ConnectorProofSigner(settings)
    now = math.floor(time.time())
    if not (settings.connector_proof_required or caller.proof_required):
        raise _refused("binding_mismatch")

    presented = request.headers.getlist(WORKLOAD_HEADER)
    if not presented:
        raise _refused("missing")
    if len(presented) != 1 or "," in presented[0]:
        raise _refused("malformed")
    caller_aud = connector_audience(caller.tenant_id, caller.id)
    try:
        parent = verify_parent_workload(signer, presented[0], audience=caller_aud, now=now)
    except ProofRefused as exc:
        raise _refused(exc.code) from None
    # A direct agent token only: a peer token (``act`` set) is never exchanged
    # again, and its subject is a connector, not an agent.
    if parent.act is not None or parent.scope == "attachment_upload":
        raise _refused("binding_mismatch")
    if (data.scope, data.body_sha256 is None) not in (("mcp", True), ("upload", False)):
        raise _refused("binding_mismatch")

    target = await _peer_target(session, caller, data.aud)
    if target is None:
        raise _refused("wrong_audience")
    if not (settings.connector_proof_required or target.proof_required):
        raise _refused("binding_mismatch")
    origin = await _origin_agent(session, parent.sub, caller.tenant_id)
    if origin is None or not await _admitted_at(session, target, origin.name):
        raise _refused("binding_mismatch")

    try:
        signed = signer.mint_workload(
            tenant_id=caller.tenant_id,
            audience=data.aud,
            subject=caller_aud,
            scope="upload" if data.scope == "upload" else "mcp",
            origin_agent=parent.sub,
            body_sha256=data.body_sha256,
            parent_exp=parent.exp,
        )
    except ProofRefused as exc:
        raise _refused(exc.code) from None
    except ValueError:
        raise _refused("expired") from None
    return JSONResponse({"workload_token": signed.token}, headers={"Cache-Control": "no-store"})


async def _peer_target(
    session: SessionDep, caller: HostedConnectorRegistration, aud: str
) -> HostedConnectorRegistration | None:
    """The registration ``aud`` names when it admits ``caller`` as a peer, else None."""
    prefix = "urn:curie:connector:"
    tenant_text, _, connector_text = aud.removeprefix(prefix).partition(":")
    try:
        tenant_id, connector_id = uuid.UUID(tenant_text), uuid.UUID(connector_text)
    except ValueError:
        return None
    if not aud.startswith(prefix) or aud != connector_audience(tenant_id, connector_id):
        return None
    if tenant_id != caller.tenant_id or connector_id == caller.id:
        return None
    target = await crud_hosted_connectors.get_registration_by_id(session, connector_id)
    if target is None or target.tenant_id != caller.tenant_id:
        return None
    if caller.id not in crud_hosted_connectors.peer_caller_ids(target):
        return None
    # Only a hosted connector whose render recorded its peer MCP URL is a peer target.
    if target.peer_mcp_url is None:
        return None
    return target


async def _origin_agent(session: SessionDep, subject: str, tenant_id: uuid.UUID) -> Agent | None:
    prefix = f"urn:curie:agent:{tenant_id}:"
    if not subject.startswith(prefix):
        return None
    try:
        agent_id = uuid.UUID(subject.removeprefix(prefix))
    except ValueError:
        return None
    agent = await crud_agents.get_agent(session, agent_id, tenant_id=tenant_id)
    if agent is None or agent.tenant_id != tenant_id:
        return None
    return agent


async def _admitted_at(
    session: SessionDep, target: HostedConnectorRegistration, agent_name: str
) -> bool:
    """Whether the receiving connector's admission list names ``agent_name``."""
    if target.admitted_agents is not None:
        return agent_name in target.admitted_agents
    owner = await crud_agents.get_agent(session, target.agent_id, tenant_id=target.tenant_id)
    return owner is not None and owner.name == agent_name


@router.post("/approval-redemption", response_model=ApprovalRedemptionResponse)
async def redeem_approval_proof(
    data: ApprovalRedemptionRequest,
    proxy: ProxyAuthDep,
    request: Request,
    session: SessionDep,
    response: Response,
) -> ApprovalRedemptionResponse:
    """Spend the registered execution grant once for a signed approval assertion.

    The authenticated proxy's own registration is the destination. An identical
    retry before the assertion expires returns the original bytes.
    """
    response.headers["Cache-Control"] = "no-store"
    registration = proxy.registration
    if not (proxy.settings.connector_proof_required or registration.proof_required):
        raise _refused("binding_mismatch")
    runtime = identity_runtime(request.app.state)
    if runtime is None:
        raise _refused("authority_unavailable")
    try:
        token = await connector_redemption.redeem(
            session,
            runtime,
            proxy.settings,
            proxy.signer,
            registration,
            token=data.grant,
            args_sha256=data.args_sha256,
            now=proxy.now,
        )
        await session.commit()
    except ProofRefused as exc:
        await session.rollback()
        raise _refused(exc.code) from None
    except ValueError:
        await session.rollback()
        raise _refused("authority_unavailable") from None
    return ApprovalRedemptionResponse(approval_token=token)


_TERMINAL_STATUSES = frozenset(
    {
        ApprovalStatus.approved,
        ApprovalStatus.rejected,
        ApprovalStatus.expired,
        ApprovalStatus.withdrawn,
    }
)


@router.post("/approval-status", response_model=ApprovalStatusResponse)
async def read_approval_status(
    data: ApprovalStatusRequest,
    proxy: ProxyAuthDep,
    session: SessionDep,
    response: Response,
) -> ApprovalStatusResponse:
    """The decision of one approval the authenticated proxy's own connector created (ADR 0301).

    The lookup is scoped to the proxy's registration: the row must belong to its
    agent and carry a ticket selection naming its connector and this nonce.
    Anything else, including another connector's or another agent's approval,
    is the same 404 ``approval_not_found``. A pending row past its deadline
    reads as expired, as a resolve attempt would settle it. Only the status,
    whether it is final and when it was settled leave the API.
    """
    response.headers["Cache-Control"] = "no-store"
    registration = proxy.registration
    # A share lock waits for an answer that already holds the row: the answer
    # owner checks the deadline under its row lock and may commit after it, so
    # an unlocked read could call that row expired and then see it approved.
    approval = await session.scalar(
        select(Approval)
        .where(
            Approval.agent_id == registration.agent_id,
            Approval.selection_mode == "dynamic",
            Approval.selection_connector == registration.connector,
            Approval.selection_nonce == data.nonce,
        )
        .with_for_update(read=True)
    )
    if approval is None:
        await session.rollback()
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="approval_not_found",
            headers={"Cache-Control": "no-store"},
        )
    stored, resolved_at = approval.status, approval.resolved_at
    # The resolve path's deadline rule: naive UTC, as the column stores it.
    now = datetime.now(UTC).replace(tzinfo=None)
    lapsed = (
        stored == ApprovalStatus.pending
        and approval.expires_at is not None
        and approval.expires_at <= now
    )
    await session.rollback()
    if lapsed:
        return ApprovalStatusResponse(status="expired", terminal=True, resolved_at=None)
    if stored == ApprovalStatus.pending:
        return ApprovalStatusResponse(status="pending", terminal=False, resolved_at=None)
    if stored not in _TERMINAL_STATUSES:
        # A status this endpoint does not know is never reported as a decision.
        raise _refused("authority_unavailable")
    return ApprovalStatusResponse(
        status=ApprovalStatus(stored).value,
        terminal=True,
        resolved_at=resolved_at.replace(tzinfo=UTC) if resolved_at is not None else None,
    )


@router.post("/approval-withdrawal", response_model=ApprovalWithdrawalResponse)
async def withdraw_approval(
    data: ApprovalWithdrawalRequest,
    proxy: ProxyAuthDep,
    request: Request,
    response: Response,
) -> ApprovalWithdrawalResponse:
    """Settle the pending approval this connector's preparation ticket created.

    Authenticated with the registration's proxy assertion. The body repeats the
    ticket's tenant, agent and connector and names its nonce. An identical retry
    after a lost response answers the same committed withdrawal again. Another
    terminal outcome is 409 with its ``status``; nothing is ever overwritten.
    """
    response.headers["Cache-Control"] = "no-store"
    try:
        withdrawal = await connector_withdrawal.withdraw_connector_approval(
            request.app.state, proxy.registration, data,
        )
    except connector_withdrawal.ConnectorApprovalRefused as refused:
        raise _approval_refused(refused) from None
    approval = withdrawal.approval
    if withdrawal.settled:
        await connector_withdrawal.publish_withdrawal_wake(request.app.state, approval)
    assert approval.resolved_at is not None
    return ApprovalWithdrawalResponse(status="withdrawn", resolved_at=approval.resolved_at)


@router.post("/approval-grant-status", response_model=ApprovalGrantStatusResponse)
async def report_approval_grant_status(
    data: ApprovalGrantStatusRequest,
    proxy: ProxyAuthDep,
    request: Request,
    response: Response,
) -> ApprovalGrantStatusResponse:
    """Report a grant transition of the approved request this connector's ticket created.

    Authenticated with the registration's proxy assertion; the body repeats the
    ticket's tenant, agent and connector and names its nonce. Display-only: a
    reply wire 1.6 binding is queued one status update, and a report identical
    to any earlier report of the approval is already recorded and queues
    nothing more. A request that is not approved
    is 409 with its ``status``.
    """
    response.headers["Cache-Control"] = "no-store"
    try:
        report = await connector_grant_status.record_grant_status(
            request.app.state,
            proxy.registration,
            data,
        )
    except connector_withdrawal.ConnectorApprovalRefused as refused:
        raise _approval_refused(refused) from None
    return ApprovalGrantStatusResponse(
        approval_state="approved",
        grant_state=report.grant_state,
        queued=report.queued,
    )


def _approval_refused(refused: connector_withdrawal.ConnectorApprovalRefused) -> HTTPException:
    detail: str | dict[str, str] = refused.code
    if refused.status is not None:
        detail = {"code": refused.code, "status": refused.status}
    return HTTPException(
        status_code=refused.http_status,
        detail=detail,
        headers={"Cache-Control": "no-store"},
    )


@internal_router.post("/approval-grants", response_model=ApprovalGrantRegistered)
async def register_approval_grant(
    data: ApprovalGrantRegistration,
    request: Request,
    session: SessionDep,
    response: Response,
) -> ApprovalGrantRegistered:
    """Register an approved resume's single execution grant against its approval row."""
    response.headers["Cache-Control"] = "no-store"
    runtime = identity_runtime(request.app.state)
    try:
        registered = await connector_redemption.register_grant(
            session,
            runtime,
            get_settings(),
            approval_id=data.approval_id,
            token=data.grant,
        )
        await session.commit()
    except ProofRefused as exc:
        await session.rollback()
        raise _refused(exc.code) from None
    except IntegrityError:
        # Another approval already holds this grant id.
        await session.rollback()
        raise _refused("replay") from None
    except ValueError:
        await session.rollback()
        raise _refused("authority_unavailable") from None
    return ApprovalGrantRegistered(status="registered" if registered else "not_required")
