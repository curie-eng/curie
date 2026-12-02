"""Signed proxy-to-API workload proof exchange endpoint (ADR 0297 Run 2a)."""

from __future__ import annotations

import math
import time
from dataclasses import dataclass
from typing import Annotated

from curie_connector_auth import ProofRefused
from fastapi import APIRouter, Depends, HTTPException, Request, Response, status

from ..__main__ import TLS_LISTENER_SCOPE_KEY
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
)
from ..crud import agents as crud_agents
from ..crud import hosted_connectors as crud_hosted_connectors
from ..deps import SessionDep
from ..models import HostedConnectorRegistration
from ..schemas.connectors import WorkloadExchangeRequest, WorkloadExchangeResponse

router = APIRouter(prefix="/v1/connector-proofs", tags=["connector proofs"])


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
    """Exchange a verified caller ``cct`` for a short-lived ``curie-workload+jwt``."""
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
    if data.scope != "mcp":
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
            scope="mcp",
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
