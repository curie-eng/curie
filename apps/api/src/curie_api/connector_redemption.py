"""Approved execution for ADR 0297: grant registration and assertion redemption.

At an approved, proof-required human resume the worker registers the single
``ccg`` execution grant it minted against the approval row. At dispatch the
caller proxy presents that grant and the digest it inspected. One transaction
checks the registered tuple and the sealed decision, spends the grant, and
persists the signed approval assertion bytes, nonce and expiry under the
approval ID. An identical retry by the same destination before expiry gets
the original bytes; any other binding, or a retry after expiry, is refused.
"""

from __future__ import annotations

import math
import time
import uuid
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

from cryptography.exceptions import InvalidSignature
from curie_connector_auth import ProofRefused
from curie_connector_auth._json import decode_object
from curie_connector_auth._wire import Principal as SignedPrincipal
from curie_connector_auth._wire import b64decode
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from .config import Settings
from .connector_decisions import arguments_digest
from .connector_proofs import (
    ConnectorProofSigner,
    agent_subject,
    connector_audience,
    decode_caller_public_keys,
)
from .crud import approvals as approvals_crud
from .models import Agent, Approval, ConnectorApprovalRedemption, HostedConnectorRegistration

GRANT_PREFIX = "ccg"
_GRANT_CLAIMS = frozenset({"agent", "args", "connector", "exp", "jti", "tool"})
_MAX_GRANT_CHARS = 8192


@dataclass(frozen=True, slots=True)
class VerifiedGrant:
    agent: str
    connector: str
    tool: str
    args: str
    exp: int
    jti: uuid.UUID


def verify_grant(settings: Settings, token: str) -> VerifiedGrant:
    """A worker-signed ``ccg`` grant, or a bounded refusal."""
    proxy = settings.connector_proxy()
    if proxy is None or not proxy.public_keys:
        raise ProofRefused("authority_unavailable")
    keys = decode_caller_public_keys(proxy.public_keys)
    if not isinstance(token, str) or not token.isascii() or len(token) > _MAX_GRANT_CHARS:
        raise ProofRefused("malformed")
    parts = token.split(".")
    if len(parts) != 3:
        raise ProofRefused("malformed")
    if parts[0] != GRANT_PREFIX:
        raise ProofRefused("wrong_type")
    try:
        payload = b64decode(parts[1])
        signature = b64decode(parts[2], size=64)
    except ValueError:
        raise ProofRefused("malformed") from None
    signed = f"{parts[0]}.{parts[1]}".encode("ascii")
    for key in keys:
        try:
            key.verify(signature, signed)
        except InvalidSignature:
            continue
        break
    else:
        raise ProofRefused("bad_signature")
    try:
        claims = decode_object(payload)
    except (ValueError, RecursionError):
        raise ProofRefused("malformed") from None
    if not isinstance(claims, dict) or frozenset(claims) != _GRANT_CLAIMS:
        raise ProofRefused("malformed")
    text_claims = [claims[name] for name in ("agent", "connector", "tool", "args", "jti")]
    if any(not isinstance(value, str) or not value for value in text_claims):
        raise ProofRefused("malformed")
    if type(claims["exp"]) is not int:
        raise ProofRefused("malformed")
    try:
        jti = uuid.UUID(claims["jti"])
    except ValueError:
        raise ProofRefused("malformed") from None
    if str(jti) != claims["jti"]:
        raise ProofRefused("malformed")
    return VerifiedGrant(
        agent=claims["agent"],
        connector=claims["connector"],
        tool=claims["tool"],
        args=claims["args"],
        exp=claims["exp"],
        jti=jti,
    )


def _grant_digest(grant: VerifiedGrant) -> str:
    try:
        return arguments_digest(grant.args.encode("utf-8"))
    except (ValueError, TypeError, RecursionError, ArithmeticError, UnicodeError):
        raise ProofRefused("malformed") from None


async def _bound_decision(
    session: AsyncSession, runtime: Any, approval_id: uuid.UUID, grant: VerifiedGrant
) -> approvals_crud.ConnectorDecision:
    """The sealed decision this grant names exactly, or ``binding_mismatch``."""
    decision = await approvals_crud.get_connector_decision(session, approval_id, runtime=runtime)
    if decision is None:
        raise ProofRefused("binding_mismatch")
    request = decision.request
    agent = await session.get(Agent, request.agent_id)
    if (
        agent is None
        or agent.status != "active"
        or agent.tenant_id != request.tenant_id
        or agent.name != grant.agent
        or request.connector != grant.connector
        or request.tool != grant.tool
    ):
        raise ProofRefused("binding_mismatch")
    if request.args_sha256 != _grant_digest(grant):
        raise ProofRefused("digest_mismatch")
    return decision


async def register_grant(
    session: AsyncSession,
    runtime: Any,
    settings: Settings,
    *,
    approval_id: uuid.UUID,
    token: str,
    now: int | None = None,
) -> bool:
    """Bind the resume's execution grant to its approval; False when the row has no proof.

    The caller owns the transaction. A later grant for the same unredeemed row
    replaces the earlier one, so only the newest resume grant can redeem; a
    redeemed row accepts no other grant.
    """
    now = math.floor(time.time()) if now is None else now
    row = await session.get(Approval, approval_id)
    if row is None:
        raise ProofRefused("binding_mismatch")
    if row.proof_request is None:
        return False
    if runtime is None:
        raise ProofRefused("authority_unavailable")
    grant = verify_grant(settings, token)
    if grant.exp <= now:
        raise ProofRefused("expired")
    decision = await _bound_decision(session, runtime, approval_id, grant)
    if decision.destination_audience is None:
        raise ProofRefused("binding_mismatch")
    locked = (
        await session.execute(
            select(ConnectorApprovalRedemption)
            .where(ConnectorApprovalRedemption.approval_id == approval_id)
            .with_for_update()
            .execution_options(populate_existing=True)
        )
    ).scalar_one_or_none()
    if locked is None:
        session.add(
            ConnectorApprovalRedemption(
                approval_id=approval_id, grant_jti=grant.jti, grant_exp=grant.exp
            )
        )
    elif locked.redeemed_at is not None:
        if locked.grant_jti != grant.jti:
            raise ProofRefused("replay")
    else:
        locked.grant_jti = grant.jti
        locked.grant_exp = grant.exp
        locked.registered_at = datetime.now(UTC)
    await session.flush()
    return True


async def redeem(
    session: AsyncSession,
    runtime: Any,
    settings: Settings,
    signer: ConnectorProofSigner,
    destination: HostedConnectorRegistration,
    *,
    token: str,
    args_sha256: str,
    now: int | None = None,
) -> str:
    """Spend the registered grant once and return the signed approval assertion.

    The caller owns the transaction and commits after this returns.
    """
    now = math.floor(time.time()) if now is None else now
    grant = verify_grant(settings, token)
    if grant.exp <= now:
        raise ProofRefused("expired")
    if grant.connector != destination.connector:
        raise ProofRefused("binding_mismatch")
    if _grant_digest(grant) != args_sha256:
        raise ProofRefused("digest_mismatch")
    # Lock order is the approval row, then its redemption row, the order
    # register_grant takes, so a replacement registration racing this
    # redemption waits instead of deadlocking.
    approval_id = (
        await session.execute(
            select(ConnectorApprovalRedemption.approval_id).where(
                ConnectorApprovalRedemption.grant_jti == grant.jti
            )
        )
    ).scalar_one_or_none()
    if approval_id is None:
        raise ProofRefused("binding_mismatch")
    decision = await _bound_decision(session, runtime, approval_id, grant)
    redemption = (
        await session.execute(
            select(ConnectorApprovalRedemption)
            .where(ConnectorApprovalRedemption.approval_id == approval_id)
            .with_for_update()
            .execution_options(populate_existing=True)
        )
    ).scalar_one_or_none()
    if redemption is None or redemption.grant_jti != grant.jti or redemption.grant_exp != grant.exp:
        raise ProofRefused("binding_mismatch")
    audience = connector_audience(destination.tenant_id, destination.id)
    if (
        decision.destination_audience != audience
        or decision.request.tenant_id != destination.tenant_id
        or decision.request.agent_id != destination.agent_id
    ):
        raise ProofRefused("binding_mismatch")
    if redemption.redeemed_at is not None:
        assert redemption.expires_at is not None and redemption.assertion is not None
        if redemption.destination_audience != audience:
            raise ProofRefused("binding_mismatch")
        if now >= redemption.expires_at:
            raise ProofRefused("expired")
        return redemption.assertion
    request = decision.request
    signed = signer.mint_approval(
        tenant_id=request.tenant_id,
        audience=audience,
        subject=agent_subject(request.tenant_id, request.agent_id),
        approval_id=decision.approval_id,
        approved_at=decision.approved_at,
        tool=request.tool,
        args_sha256=request.args_sha256,
        # The signed claims' identity type, not the canonical principal model.
        approver=SignedPrincipal(**decision.approver.model_dump()),
        requester=SignedPrincipal(**request.requester.model_dump()),
        source_revision=None
        if decision.source_ack is None
        else decision.source_ack.source_revision,
    )
    redemption.redeemed_at = datetime.now(UTC)
    redemption.destination_audience = audience
    redemption.assertion = signed.token
    redemption.nonce = signed.nonce
    redemption.expires_at = signed.expires_at
    await session.flush()
    return signed.token
