"""Signed proxy-to-API proof endpoints (ADR 0297).

Runs 2a and 2b: the workload proof exchange, for MCP calls and uploads. Run 4:
the worker's registration of an approved resume's execution grant, and the
proxy's approval redemption.
"""

from __future__ import annotations

import math
import time
from dataclasses import dataclass
from typing import Annotated

from curie_connector_auth import ProofRefused
from fastapi import APIRouter, Depends, HTTPException, Request, Response, status
from sqlalchemy.exc import IntegrityError

from .. import connector_redemption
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
    verify_caller_token,
    verify_proxy_auth_signature,
    verify_upload_token,
)
from ..crud import agents as crud_agents
from ..crud import hosted_connectors as crud_hosted_connectors
from ..deps import SessionDep
from ..identity.http_approval import identity_runtime
from ..models import HostedConnectorRegistration
from ..schemas.connectors import (
    ApprovalGrantRegistered,
    ApprovalGrantRegistration,
    ApprovalRedemptionRequest,
    ApprovalRedemptionResponse,
    WorkloadExchangeRequest,
    WorkloadExchangeResponse,
)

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
    tls_listener = request.scope.get(TLS_LISTENER_SCOPE_KEY)
    if tls_listener is False or (
        tls_listener is None and request.scope.get("scheme") != "https"
    ):
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="https_required",
            headers={"Cache-Control": "no-store"},
        )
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
    # ADR 0297: an MCP token carries no body digest; an upload token always
    # carries the digest of the exact bytes the proxy spooled.
    if (data.scope, data.body_sha256 is None) not in (("mcp", True), ("upload", False)):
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
        if data.scope == "upload":
            verified_caller = verify_upload_token(
                caller_proxy.public_keys,
                data.caller_token,
                connector=registration.connector,
                now=proxy.now,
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

    owning_agent = await crud_agents.get_agent(session, registration.agent_id)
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
        else await crud_agents.get_agent_by_name(session, verified_caller.agent)
    )
    if caller_agent is None or caller_agent.tenant_id != registration.tenant_id:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="binding_mismatch",
            headers={"Cache-Control": "no-store"},
        )

    try:
        signed = proxy.signer.mint_workload(
            tenant_id=registration.tenant_id,
            audience=expected_connector_aud,
            subject=agent_subject(registration.tenant_id, caller_agent.id),
            scope="upload" if data.scope == "upload" else "mcp",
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
