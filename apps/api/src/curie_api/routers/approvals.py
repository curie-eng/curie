"""Durable approvals: create, inspect, and resolve-once (#244, ADR-0010).

The worker creates a record when a run ends awaiting-approval and suspends the
session; resolving the record enqueues the resume turn back onto the runs
stream, so the whole pause/resume survives every component restarting. The
resolve endpoint owns the claim race: a conditional UPDATE picks exactly one
winner, losers get 409 with who resolved it, and a past-SLA record flips to
expired (410) instead of resolving.

Administrative and read routes retain platform API-key authentication. The
resolver instead requires an authenticated chat, console, operator, or adapter
principal and derives the actor and channel evidence from it (ADR-0106). A
channel adapter principal (ADR-0154) may also list approvals, but only those
routed to a binding it serves; the same served predicate gates its resolve. The decision
point remains here, on the server that owns the record, never in the sandbox.
"""

import logging
import time
import uuid
from datetime import UTC, datetime, timedelta
from typing import Annotated

from curie_telemetry import (
    TRACEPARENT_STREAM_FIELD,
    agent_metric_label,
    canonicalize_traceparent,
    operation_span,
    record_metric,
)
from fastapi import APIRouter, Depends, HTTPException, Request, Response, status
from opentelemetry.trace import SpanKind
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from curie_api.crud import agents as crud_agents
from curie_api.crud import approvals as crud_approvals
from curie_api.crud import channels as crud_channels
from curie_api.schemas.approvals import (
    AdapterPrincipalMint,
    AdapterPrincipalOut,
    AdapterPrincipalRotate,
    ApprovalAuditOut,
    ApprovalCreateOut,
    ApprovalOut,
    ApprovalPrincipalMint,
    ApprovalPrincipalOut,
    ApprovalResolve,
)

from .. import adapter_principal, approval_principal, approver_tickets
from ..action_forward import ForwardRefused
from ..admission import admit
from ..approval_auth import (
    APPROVAL_PRINCIPAL_HEADER,
    ApprovalPrincipalDep,
    AuthenticatedApprovalPrincipal,
    PlatformOrAdapter,
    platform_key_or_adapter,
    require_adapter_principal,
)
from ..approval_selection import canonical_route
from ..approval_status_outbox import approver_display_name
from ..approval_teams import (
    approval_team_decision,
    authenticated_actor_evidence,
    team_restriction,
)
from ..approvers import ApproverSetSelector, IdpTeamApprovers, card_on_requesting_surface
from ..auth import (
    CallerTenantDep,
    require_administrator,
    require_api_key,
    require_non_principal_administrator,
    require_platform_key,
)
from ..authorizer import AuthzDecision, authorize_approval
from ..config import get_settings
from ..connector_decisions import requested_proof
from ..deps import ApproverSetSelectorDep, ResumeQueueDep, SessionDep, get_store
from ..identity.http_approval import (
    approval_is_selected,
    identity_runtime,
    require_legacy_approval_creation,
)
from ..identity.http_approval_answer import (
    PROOF_HEADER,
    ApprovalAnswer,
    ApprovalSettled,
    answer_http_approval,
    answer_listed_http_approval,
    publish_answered_resume,
)
from ..identity_fence import lock_identity_reader
from ..models import Approval, ApprovalStatus
from ..remediation_approvals import (
    REMEDIATION_PURPOSE,
    execute_approved,
    resolution_refusal,
    settle_remediation_approval,
)
from ..remediation_escalation import is_undo_approval, undo_subject
from ..resumequeue import (
    approval_trace_context,
    build_expiry_resume_turn,
    build_resume_turn,
)
from ..storage import ObjectStore
from ..wirebody import ApprovalRequestBody
from .actions import rule_undo

logger = logging.getLogger(__name__)

# Frozen with the dispatcher in tests/vectors/approval-ownership.json. A 404
# with this exact detail means this release's database does not have the row;
# a dispatcher sharing a Slack app treats that as an ownership miss and leaves
# the Socket Mode envelope unacked so Slack retries the owner. Do not widen it
# to a generic "Not Found" -- that is how an ingress/proxy miss would read.
APPROVAL_NOT_FOUND_DETAIL = "approval not found"

# Frozen with the worker in tests/vectors/approval-reraise-refusal.json. The
# 409 code for an agent re-raising an approval a person rejected in the same
# thread with nobody asking since (#2885); the worker posts the detail's
# message to the thread instead of escalating.
APPROVAL_REJECTED_IN_THREAD_CODE = "approval.rejected_in_thread"
# The summary is model-authored and unbounded; the refusal quotes a bounded,
# single-line prefix of it so the thread message stays one readable sentence.
_REFUSAL_SUMMARY_MAX = 200

router = APIRouter(prefix="/approvals", tags=["approvals"])


def _approval_not_found() -> HTTPException:
    return HTTPException(status.HTTP_404_NOT_FOUND, APPROVAL_NOT_FOUND_DETAIL)


def _remediation_refused(refused: ForwardRefused) -> HTTPException:
    """The 409 naming why an approved remediation executes nothing (AUTOMATED-REMEDIATION-16)."""

    return HTTPException(
        status.HTTP_409_CONFLICT, {"code": refused.code, "message": refused.reason}
    )


def _issue_operator_principal(subject: str, scope: str, response: Response) -> ApprovalPrincipalOut:
    now = datetime.now(UTC)
    expires_at = now + timedelta(seconds=approval_principal.OPERATOR_TOKEN_TTL_SECONDS)
    token = approval_principal.mint(
        get_settings().api_key,
        subject=subject,
        kind="operator",
        scope=scope,
        exp=int(expires_at.timestamp()),
    )
    response.headers["Cache-Control"] = "no-store"
    return ApprovalPrincipalOut(
        token=token,
        subject=subject,
        expires_at=expires_at,
    )


@router.post(
    "/principals/operator",
    response_model=ApprovalPrincipalOut,
    status_code=status.HTTP_201_CREATED,
    dependencies=[Depends(require_platform_key)],
)
async def mint_operator_principal(
    data: ApprovalPrincipalMint, response: Response
) -> ApprovalPrincipalOut:
    """Mint an operator credential; the platform key authorizes issuance only.

    The token is returned once and marked non-cacheable.  Resolution will
    authenticate the subject from this credential rather than accepting a
    caller-supplied actor string.
    """

    return _issue_operator_principal(data.subject, approval_principal.APPROVE_SCOPE, response)


@router.post(
    "/principals/remediation-operator",
    response_model=ApprovalPrincipalOut,
    status_code=status.HTTP_201_CREATED,
    dependencies=[Depends(require_platform_key)],
)
async def mint_remediation_operator_principal(
    data: ApprovalPrincipalMint, response: Response
) -> ApprovalPrincipalOut:
    """Mint a remediation operator credential (#4228).

    The token carries the ``remediation.administer`` scope, which remediation
    policy and qualification writes require; it never resolves an approval,
    and an approval operator token never writes remediation policy.  Returned
    once and marked non-cacheable, as the approval operator mint is.
    """

    return _issue_operator_principal(
        data.subject, approval_principal.REMEDIATION_ADMIN_SCOPE, response
    )


def _issue_adapter_principal(
    subject: str, bindings: frozenset[uuid.UUID], ttl_s: int, response: Response
) -> AdapterPrincipalOut:
    expires_at = datetime.now(UTC) + timedelta(seconds=ttl_s)
    token = adapter_principal.mint(
        get_settings().api_key,
        subject=subject,
        bindings=bindings,
        exp=int(expires_at.timestamp()),
    )
    response.headers["Cache-Control"] = "no-store"
    return AdapterPrincipalOut(
        token=token,
        subject=subject,
        binding_ids=sorted(bindings, key=str),
        scopes=list(adapter_principal.SCOPES),
        expires_at=expires_at,
    )


@router.post(
    "/principals/adapter",
    response_model=AdapterPrincipalOut,
    status_code=status.HTTP_201_CREATED,
    dependencies=[Depends(require_platform_key)],
)
async def mint_adapter_principal(
    data: AdapterPrincipalMint, session: SessionDep, response: Response
) -> AdapterPrincipalOut:
    """Issue a channel adapter credential (ADR-0154); the platform key
    authorizes issuance once and the adapter never presents it at runtime.

    Every binding must exist now: a credential naming a row that does not
    exist would serve nothing, and silently dropping it would hide a typo.
    """

    requested = frozenset(data.binding_ids)
    if await crud_channels.existing_channel_binding_ids(session, requested) != requested:
        raise HTTPException(
            status.HTTP_422_UNPROCESSABLE_ENTITY,
            "every binding_id must name an existing channel binding",
        )
    return _issue_adapter_principal(data.subject, requested, data.ttl_s, response)


@router.post(
    "/principals/adapter/rotate",
    response_model=AdapterPrincipalOut,
    status_code=status.HTTP_201_CREATED,
)
async def rotate_adapter_principal(
    session: SessionDep,
    response: Response,
    claims: Annotated[adapter_principal.AdapterClaims, Depends(require_adapter_principal)],
    data: AdapterPrincipalRotate | None = None,
) -> AdapterPrincipalOut:
    """Exchange a live adapter credential for the next one, same subject and
    bindings (ADR-0154), so the platform key never mints at runtime.

    Bindings deleted since issuance are dropped rather than carried forward;
    an adapter left serving nothing gets 401, as an unusable credential would.
    """

    remaining = await crud_channels.existing_channel_binding_ids(session, claims.bindings)
    if not remaining or claims.exp <= int(time.time()):
        raise HTTPException(
            status.HTTP_401_UNAUTHORIZED,
            "missing or invalid adapter principal",
            headers={"Cache-Control": "no-store"},
        )
    ttl_s = data.ttl_s if data is not None else adapter_principal.DEFAULT_TTL_SECONDS
    successor = _issue_adapter_principal(claims.subject, remaining, ttl_s, response)
    logger.info(
        "adapter principal rotated principal_kind=adapter subject=%s binding_count=%d",
        claims.subject,
        len(remaining),
    )
    return successor


def _expired(approval: Approval) -> bool:
    """True when a pending record's SLA has passed (naive-UTC comparison,
    matching the DateTime columns)."""

    return approval.expires_at is not None and approval.expires_at <= datetime.now(UTC).replace(
        tzinfo=None
    )


def _withdrawn_conflict() -> HTTPException:
    """A withdrawn request is settled with no resolver to name (#6310).

    409, not 410: a stale card's click reads as settled and retires its buttons,
    while 410 would render as an expiry.
    """

    return HTTPException(
        status.HTTP_409_CONFLICT,
        "the request was withdrawn by its requester and can no longer be resolved",
    )


@router.post(
    "",
    response_model=ApprovalCreateOut,
    status_code=status.HTTP_201_CREATED,
    dependencies=[Depends(require_api_key), Depends(require_non_principal_administrator)],
)
async def create_approval(
    data: ApprovalRequestBody,
    request: Request,
    session: SessionDep,
    response: Response,
) -> ApprovalCreateOut:
    """Create a pending approval; idempotent on ``dedupe_key``.

    A redelivered worker turn that re-requests the same approval gets the
    existing record back (200) instead of forking a second pending record for
    one human decision.

    A request for an approval a person rejected in this thread, raised with no
    person asking since, is refused with 409 and audited on the rejected record
    (#2885, ``crud.approvals.find_rejected_reraise``). Decided here rather than in the
    runner, so a sandbox cannot talk its way past it.
    """

    # ADR 0271 decision 2 (@spec REQUEST-APPROVAL-2): the same route lock as the
    # HTTP owner, before anything else. Only the HTTP owner verifies a selection,
    # so a dynamic request or any carried ticket never creates here.
    try:
        agent = None if data.agent_id is None else await crud_agents.get_agent(
            session, data.agent_id, tenant_id=None
        )
        if requested_proof(agent, data) is not None:
            raise HTTPException(status.HTTP_403_FORBIDDEN, "identity_policy")
        if approver_tickets.check_tool_route(agent, data) is not None:
            raise approver_tickets.ApproverTicketRefusal(
                status.HTTP_409_CONFLICT, approver_tickets.REQUIRES_HTTP_CREATION,
            )
    except approver_tickets.ApproverTicketRefusal as exc:
        raise HTTPException(exc.status, exc.code) from None
    await require_legacy_approval_creation(
        session, data, runtime=identity_runtime(request.app.state),
    )
    traceparent = canonicalize_traceparent(
        request.headers.get(TRACEPARENT_STREAM_FIELD)
    )
    existing = await crud_approvals.get_approval_by_dedupe_key(session, data.dedupe_key)
    if existing is not None:
        response.status_code = status.HTTP_200_OK
        result = ApprovalCreateOut.model_validate(existing)
        result.requested_by = await crud_approvals.approval_display_requester(session, existing)
        return result
    rejected = await crud_approvals.find_rejected_reraise(session, data)
    # An existing row for this dedupe_key is a replay of a request this route
    # already accepted, so the idempotent 200 below still owns it.
    if rejected is not None and await crud_approvals.get_approval_by_dedupe_key(
        session, data.dedupe_key
    ) is None:
        raise await _refuse_rejected_reraise(session, data, rejected)
    try:
        # The route lock again, on the agent row locked until create_approval
        # commits, so a registration landing since the first check is judged.
        locked_route = await approver_tickets.locked_tool_route(session, data)
        locked_agent = None if data.agent_id is None else await crud_agents.get_agent(
            session, data.agent_id, tenant_id=None,
        )
        if requested_proof(locked_agent, data) is not None:
            raise HTTPException(status.HTTP_403_FORBIDDEN, "identity_policy")
        if locked_route is not None:
            raise approver_tickets.ApproverTicketRefusal(
                status.HTTP_409_CONFLICT, approver_tickets.REQUIRES_HTTP_CREATION,
            )
    except approver_tickets.ApproverTicketRefusal as exc:
        raise HTTPException(exc.status, exc.code) from None
    try:
        approval = await crud_approvals.create_approval(session, data, traceparent=traceparent)
    except IntegrityError as exc:
        await session.rollback()
        existing = await crud_approvals.get_approval_by_dedupe_key(session, data.dedupe_key)
        if existing is None:  # raced with a delete; surface the conflict as-is
            raise HTTPException(
                status.HTTP_409_CONFLICT, "approval violates a uniqueness constraint"
            ) from exc
        response.status_code = status.HTTP_200_OK
        approval = existing
    result = ApprovalCreateOut.model_validate(approval)
    result.requested_by = await crud_approvals.approval_display_requester(session, approval)
    return result


async def _refuse_rejected_reraise(
    session: SessionDep, data: ApprovalRequestBody, rejected: Approval
) -> HTTPException:
    """Audit a refused re-raise on the rejected record and build its 409 (#2885).

    Args:
        session: the request's database session.
        data: the refused request.
        rejected: the rejected approval it would have raised again.

    Returns:
        The 409 to raise. Its detail carries the frozen code, the rejected
        approval's id, who rejected it and when, and the one-line message the
        worker posts to the thread.
    """

    # Plain values first: the audit append commits, and nothing below should
    # depend on reloading ``rejected`` afterwards.
    rejected_id = rejected.id
    rejected_by = rejected.resolved_by or "an approver"
    rejected_at = rejected.resolved_at
    when = f" at {rejected_at:%Y-%m-%d %H:%M} UTC" if rejected_at is not None else ""
    summary = " ".join(rejected.summary.split())
    if len(summary) > _REFUSAL_SUMMARY_MAX:
        summary = summary[: _REFUSAL_SUMMARY_MAX - 1] + "\u2026"
    message = (
        f'Not requesting approval again: "{summary}" (approval {rejected_id}) was '
        f"rejected by {rejected_by}{when}, and nobody has asked for it since. Nothing "
        "was done. To raise it again, a person must ask for it in this thread."
    )
    await crud_approvals.append_approval_audit(
        session,
        approval_id=rejected_id,
        action="reraise_refused",
        actor="system",
        actor_channel=None,
        decision="",
        authorizer="RejectedReraiseGuard",
        authorized=False,
        reason=(
            f"refused a new request for this rejected approval from turn "
            f"{data.dedupe_key}, raised with no person asking since the rejection"
        ),
        evidence={
            "dedupe_key": data.dedupe_key,
            "author": data.author,
            "summary": data.summary,
            "route": data.route,
            "gate_kind": data.gate_kind,
            "granted_tool": data.granted_tool,
        },
    )
    logger.info(
        "approval re-raise refused: rejected=%s conversation=%s dedupe_key=%s",
        rejected_id,
        data.conversation_id,
        data.dedupe_key,
    )
    return HTTPException(
        status.HTTP_409_CONFLICT,
        {
            "code": APPROVAL_REJECTED_IN_THREAD_CODE,
            "message": message,
            "approval_id": str(rejected_id),
            "rejected_by": rejected.resolved_by,
            "rejected_at": rejected_at.isoformat() if rejected_at is not None else None,
        },
    )


@router.get("", response_model=list[ApprovalOut])
async def list_approvals(
    session: SessionDep,
    caller: Annotated[
        PlatformOrAdapter,
        Depends(platform_key_or_adapter(adapter_principal.SCOPE_APPROVALS_READ)),
    ],
    status_filter: str | None = None,
    agent_id: uuid.UUID | None = None,
    conversation_id: str | None = None,
    limit: int = 50,
) -> list[ApprovalOut]:
    """List approvals, newest first. The platform key sees every row; an
    adapter principal sees only approvals routed to a binding it serves."""

    # A principal console session sees only its own tenant's approvals.
    adapter = caller.adapter
    approvals = await crud_approvals.list_approvals(
        session,
        status=status_filter,
        agent_id=agent_id,
        conversation_id=conversation_id,
        limit=min(max(limit, 1), 200),
        served_by=adapter.bindings if adapter is not None else None,
        tenant_id=caller.tenant_id,
    )
    if adapter is not None:
        # ADR-0154: an adapter's approval read is recorded with its subject.
        logger.info(
            "approvals listed principal_kind=adapter subject=%s count=%d",
            adapter.subject,
            len(approvals),
        )
    return [ApprovalOut.model_validate(a) for a in approvals]


@router.get(
    "/{approval_id}",
    response_model=ApprovalOut,
    dependencies=[Depends(require_administrator)],
)
async def get_approval(
    approval_id: uuid.UUID, session: SessionDep, tenant_id: CallerTenantDep
) -> ApprovalOut:
    approval = await crud_approvals.get_approval(session, approval_id, tenant_id=tenant_id)
    if approval is None:
        raise _approval_not_found()
    return ApprovalOut.model_validate(approval)


@router.get(
    "/{approval_id}/audit",
    response_model=list[ApprovalAuditOut],
    dependencies=[Depends(require_administrator)],
)
async def get_approval_audit(
    approval_id: uuid.UUID, session: SessionDep, tenant_id: CallerTenantDep
) -> list[ApprovalAuditOut]:
    """The approval's audit trail (#247), oldest first: every resolution
    attempt with the authorizer snapshot that counted or refused it."""

    approval = await crud_approvals.get_approval(session, approval_id, tenant_id=tenant_id)
    if approval is None:
        raise _approval_not_found()
    entries = await crud_approvals.list_approval_audit(session, approval_id)
    return [ApprovalAuditOut.model_validate(e) for e in entries]


# The channel port's refusal detail (``routers.channels.CALLER_NOT_ALLOWED_DETAIL``),
# restated rather than imported so this router does not depend on that one. An
# adapter already reads it as "refused for good, send nothing back" (ADR 0175
# decision 3), on an answer exactly as on a turn.
CALLER_NOT_ALLOWED_DETAIL = "caller_not_allowed"


async def _admit_adapter_answer(session: AsyncSession, approval: Approval, sender: str) -> None:
    """Refuse an adapter's answer from a sender the asking binding does not admit.

    ADR-0177 amendment A2: the inbound allowlist comes before any approval logic.
    An answer carried by an adapter comes from the conversation that asked, so
    the binding that took that conversation's turns decides, through the one
    admission check (``admission.admit``, ADR 0175), whether its sender may use
    the bot at all. Only then is the approver set read. A refusal writes no
    audit row, as a refused turn writes nothing: it is a log line naming the
    binding, never the sender.

    Args:
        session: the request's database session.
        approval: the served approval, whose card is in the asking conversation.
        sender: the actor the adapter reports, the sender it verified.

    Raises:
        HTTPException: 403 ``caller_not_allowed`` when the binding's
            ``allowed_callers`` do not admit ``sender``.
    """

    try:
        row = await crud_channels.binding_for_route(
            session,
            approval.reply_kind or "",
            approval.reply_adapter,
            approval.reply_channel,
            agent_id=approval.agent_id,
            tenant_id=None,
        )
    except crud_channels.AmbiguousRoute:
        # The served check matched the asking route exactly, so this cannot
        # select two rows; if it ever does, no single list can be read and the
        # answer is refused rather than admitted.
        row = None
        refused = True
    else:
        refused = row is None or not admit(row, [sender]).allowed
    if refused:
        logger.info(
            "approval answer refused approval=%s binding=%s reason=%s",
            approval.id,
            row.id if row is not None else None,
            CALLER_NOT_ALLOWED_DETAIL,
        )
        raise HTTPException(status.HTTP_403_FORBIDDEN, CALLER_NOT_ALLOWED_DETAIL)


async def _refuse_off_composition(
    session: AsyncSession,
    approval: Approval,
    principal: AuthenticatedApprovalPrincipal,
    approver_sets: ApproverSetSelector,
    data: ApprovalResolve,
) -> None:
    """A selected row's canonical route judges a principal the HTTP answer cannot carry.

    ADR 0271 decisions 5 and 6: an operator, console or test-driver principal
    on a dynamic or requester-excluding route is refused by the shared
    authorizer (an operator first, before any set's eligibility), audited
    ``denied`` with its evidence, and answered 403 with the authorizer's
    reason. Any other route returns, keeping today's bare refusal.
    @spec REQUEST-APPROVAL-5 REQUEST-APPROVAL-6.

    Raises:
        HTTPException: 403 with the authorizer's reason on a canonical route.
    """

    binding = await crud_approvals.get_approval_route_binding(session, approval)
    if not canonical_route(approval, binding):
        return
    name, decision = await authorize_approval(
        approval,
        principal.subject,
        principal.actor_channel,
        approver_set=approver_sets(approval, binding),
        principal_kind=principal.kind,
        route_binding=binding,
    )
    if decision.allowed:  # Unreachable: only the HTTP answer owns a canonical route.
        return
    await crud_approvals.append_approval_audit(
        session,
        approval_id=approval.id,
        action="denied",
        actor=principal.subject,
        actor_channel=principal.actor_channel,
        principal_kind=principal.kind,
        authenticated=True,
        principal_subject=principal.adapter,
        decision=data.decision,
        authorizer=name,
        authorized=False,
        reason=decision.reason,
        evidence=decision.evidence,
    )
    raise HTTPException(status.HTTP_403_FORBIDDEN, decision.reason)


@router.post("/{approval_id}/resolve", response_model=ApprovalOut)
async def resolve_approval(
    approval_id: uuid.UUID,
    data: ApprovalResolve,
    request: Request,
    session: SessionDep,
    resume_queue: ResumeQueueDep,
    approver_sets: ApproverSetSelectorDep,
    principal: ApprovalPrincipalDep,
    store: Annotated[ObjectStore | None, Depends(get_store)] = None,
) -> ApprovalOut:
    """Claim the resolution (resolve-once) and wake the suspended session.

    The authorizer runs first, server-side (#246): the route's approvers decide
    whether the authenticated principal belongs -- an explicit user list, a
    Slack user group, or (declaring none) the card channel's members (#420).
    Requester equality neither grants nor vetoes membership, except on a
    canonical route (ADR 0271: dynamic selection or requester exclusion), which
    only the HTTP answer composition may answer; every other principal there is
    refused and audited, an operator first. Then exactly one
    authorized resolver wins
    the conditional UPDATE; a loser gets 409 naming who resolved it, and a
    past-SLA record flips to expired and returns 410 while still enqueuing the
    expiry resume turn so the suspended session wakes down its timeout branch.
    The winner's response is sent only after the resume turn is enqueued.
    """

    approval = await crud_approvals.get_approval(
        session, approval_id, tenant_id=principal.tenant_id
    )
    if approval is None:
        raise _approval_not_found()
    # An adapter may resolve only approvals it serves (ADR-0154), by the same
    # predicate that filters its list. Unserved reads exactly as a missing row,
    # before any authorization or audit, so it is not an existence oracle.
    if principal.kind == "adapter" and not await crud_approvals.approval_served_by(
        session, approval, principal.adapter_bindings
    ):
        raise _approval_not_found()
    stored_parent = approval_trace_context(approval)
    agent = (
        await crud_agents.get_agent(session, approval.agent_id, tenant_id=principal.tenant_id)
        if approval.agent_id is not None else None
    )
    metric_agent = agent_metric_label(agent.name if agent is not None else None)
    # @spec HTTP-APPROVAL-CONTINUITY-7/10: a selected row never reaches legacy
    # admission, team lookup or CAS. Its deadline expiry goes through the sealing
    # owner, and an authenticated Slack answer through the approval commit owner;
    # either way its wake stays owed rather than context-free.
    if await approval_is_selected(
        session, approval, runtime=identity_runtime(request.app.state),
    ):
        await session.commit()
        gone: Approval | None = approval if approval.status == ApprovalStatus.expired else None
        if approval.status == ApprovalStatus.pending and _expired(approval):
            try:
                gone = await request.app.state.http_approval_expiry(approval_id)
                if gone is None:
                    # A concurrent expiry may have won; it is still the 410 answer.
                    current = await crud_approvals.reread_approval(session, approval_id)
                    if current is not None and current.status == ApprovalStatus.expired:
                        gone = current
            except Exception:  # noqa: BLE001 - bounded answer, never a raw 500.
                raise HTTPException(
                    status.HTTP_503_SERVICE_UNAVAILABLE, "authority_unavailable"
                ) from None
        if gone is not None:
            raise HTTPException(
                status.HTTP_410_GONE,
                f"approval expired at {gone.expires_at} and can no longer be resolved",
            )
        proof = request.headers.get(PROOF_HEADER)
        attestation = request.headers.get(APPROVAL_PRINCIPAL_HEADER)
        # A mail adapter's email reply carries its signed email answer proof and
        # no chat attestation. @spec HTTP-APPROVAL-CONTINUITY-15.
        emailed = principal.kind == "adapter" and proof is not None
        listed = approval.proof_request is not None and principal.kind in ("operator", "console")
        if principal.kind not in ("chat", "adapter"):
            await _refuse_off_composition(session, approval, principal, approver_sets, data)
        if not listed and (proof is None or (not emailed and (
            attestation is None or principal.kind != "chat"
        ))):
            # 403, not 409: a 409 reads as settled and would retire a card whose
            # row is still pending. Only a receiver-proved answer qualifies.
            raise HTTPException(status.HTTP_403_FORBIDDEN, "unsupported_approval")
        try:
            if listed:
                resolved = await answer_listed_http_approval(
                    request, approval_id, principal=principal,
                    decision=data.decision, note=data.note,
                    source_revision=data.source_revision,
                    source_revision_sha256=data.source_revision_sha256,
                )
            else:
                resolved = await answer_http_approval(
                    request, approval_id, principal=principal, approver_sets=approver_sets,
                    answer=ApprovalAnswer(
                        operation="resolve", decision=data.decision, note=data.note,
                        body=await request.body(), attestation=attestation or "", proof=proof or "",
                        source_revision=data.source_revision,
                        source_revision_sha256=data.source_revision_sha256,
                    ),
                )
        except ApprovalSettled as settled:
            if settled.status in (ApprovalStatus.expired, "expired"):
                raise HTTPException(
                    status.HTTP_410_GONE, "approval expired and can no longer be resolved",
                ) from None
            if settled.status == ApprovalStatus.withdrawn:
                raise _withdrawn_conflict() from None
            raise HTTPException(
                status.HTTP_409_CONFLICT,
                f"already resolved by {settled.resolved_by} ({settled.status})",
            ) from None
        record_metric(
            "curie.approval.lifecycle",
            attributes={"service.name": "curie-api", "operation": "resolve",
                        "outcome": "resolved", "agent": metric_agent},
        )
        # @spec HTTP-APPROVAL-CONTINUITY-11: only after the acknowledged commit.
        out = ApprovalOut.model_validate(resolved)
        await publish_answered_resume(
            session, resume_queue, resolved,
            reconciler_enabled=get_settings().resume_reconciler_enabled,
        )
        return out

    if approval.source_provenance is not None:
        # ADR 0297: a provenance row is created and answered only through the
        # HTTP identity composition, which judges its acknowledgement.
        raise HTTPException(status.HTTP_403_FORBIDDEN, "unsupported_approval")
    # The route binding is read fresh at resolve time (#420), so revoking an
    # approver takes effect on the next click rather than at the next restart.
    binding = await crud_approvals.get_approval_route_binding(session, approval)
    if principal.kind == "adapter" and card_on_requesting_surface(approval, binding):
        await _admit_adapter_answer(session, approval, principal.subject)
    approver_set = approver_sets(approval, binding)
    team_decision = await approval_team_decision(session, approval, principal)
    if team_decision.restricted:
        approver_set = IdpTeamApprovers(
            allowed=team_decision.allowed,
            reason=team_decision.reason,
            restriction=approver_set if team_restriction(approval, binding) else None,
        )
    # Release the pooled DB connection before the membership lookup. A
    # group-bound set performs a Slack HTTP call (up to the client timeout), and
    # holding the read transaction's connection across it lets a Slack outage
    # plus concurrent clicks exhaust the pool and stall unrelated routes (#420).
    # The reads above are complete; expire_on_commit is False (create_sessionmaker)
    # so `approval` stays usable, and the CAS/audit below check out a fresh
    # connection, each committing itself as they already do.
    await session.commit()
    authorizer_name, decision = await authorize_approval(
        approval,
        principal.subject,
        principal.actor_channel,
        approver_set=approver_set,
        principal_kind=principal.kind,
        route_binding=binding,
    )

    if principal.kind == "test_driver" and not team_decision.restricted:
        settings = get_settings()
        declared = any(
            driver.bot_user_id == principal.subject and driver.channel_id == principal.actor_channel
            for driver in settings.test_installation_drivers
        )
        card_channel = approval.card_channel or approval.reply_channel
        if (
            not settings.test_installation_enabled
            or not declared
            or principal.actor_channel != card_channel
        ):
            decision = AuthzDecision(
                allowed=False,
                reason="This installation does not accept this test driver approval.",
                evidence={
                    "kind": "test_driver_admission",
                    "enabled": settings.test_installation_enabled,
                    "declared": declared,
                    "card_channel_matches": principal.actor_channel == card_channel,
                },
            )

    async def _audit(action: str, *, authorized: bool, reason: str | None) -> None:
        # The audit log (#247): every authorization-relevant event, with the
        # authorizer snapshot that counted (or refused) the actor, and the
        # membership evidence it decided on (#420).
        await crud_approvals.append_approval_audit(
            session,
            approval_id=approval_id,
            action=action,
            actor=principal.subject,
            actor_channel=principal.actor_channel,
            principal_kind=principal.kind,
            authenticated=True,
            principal_subject=principal.adapter,
            decision=data.decision,
            authorizer=authorizer_name,
            authorized=authorized,
            reason=reason,
            evidence=(
                {**(decision.evidence or {}),
                 "authenticated_actor": authenticated_actor_evidence(principal)}
                if action == "resolved" and authorized else decision.evidence
            ),
            team_id=team_decision.team_id if team_decision.restricted else None,
            team_epoch=team_decision.epoch if team_decision.restricted else None,
            team_digest=team_decision.digest if team_decision.restricted else None,
        )

    async def _refresh_authority() -> None:
        nonlocal team_decision, decision
        # A committing read helper releases transaction advisory locks. Every
        # refresh re-acquires the fence and reads the current actor and policy.
        was_restricted = team_decision.restricted
        await lock_identity_reader(session)
        # @spec HTTP-APPROVAL-CONTINUITY-14: a role change or adoption committed
        # since the first classification (say, during the approver lookup) is
        # seen here, under the lock the expiry and claim below commit under. It
        # is a denial: the caller audits it and refuses 403 before any write.
        if await approval_is_selected(
            session, approval, runtime=identity_runtime(request.app.state),
        ):
            decision = AuthzDecision(
                False, "unsupported_approval", evidence={"kind": "http_selection"},
            )
            return
        team_decision = await approval_team_decision(session, approval, principal)
        current_binding = await crud_approvals.get_approval_route_binding(session, approval)
        if (was_restricted != team_decision.restricted
                or team_decision.restricted and (
                    not team_decision.allowed or current_binding != binding
                )):
            decision = AuthzDecision(False, "approver team membership or policy changed",
                                     evidence={"kind": "idp_team", "reason": team_decision.reason})

    if decision.allowed:
        await _refresh_authority()
    if not decision.allowed:
        await _audit("denied", authorized=False, reason=decision.reason)
        raise HTTPException(status.HTTP_403_FORBIDDEN, decision.reason)

    if approval.status == ApprovalStatus.pending and _expired(approval):
        with operation_span(
            "curie.approval.expire",
            kind=SpanKind.INTERNAL,
            parent=stored_parent,
            attributes={
                "service.name": "curie-api",
                "operation": "expire",
            },
        ):
            expired = await crud_approvals.expire_approval(session, approval_id)
        # None means a concurrent resolution won the CAS before the expiry did;
        # fall through to the claim below, which will lose and report the winner.
        if expired is not None:
            # Read expires_at into a plain value up front: the except below now
            # rolls back, which expires every ORM instance in this session, so
            # reading it off the record afterwards for the 410 message would
            # trigger an implicit reload (MissingGreenlet under the async
            # session) and turn the owed 410 back into a 500.
            expires_at = expired.expires_at
            record_metric(
                "curie.approval.lifecycle",
                attributes={
                    "service.name": "curie-api",
                    "operation": "expire",
                    "agent": metric_agent,
                    "outcome": "expired",
                },
            )
            await _audit(
                "expired",
                authorized=True,
                reason=f"approval expired at {expires_at}",
            )
            if expired.purpose == REMEDIATION_PURPOSE:
                # AUTOMATED-REMEDIATION-16: an expired remediation creates
                # nothing and ends its nominations; no model wake is owed.
                await settle_remediation_approval(session, approval_id, ApprovalStatus.expired)
            if expired.purpose in crud_approvals.NO_WAKE_PURPOSES:
                raise HTTPException(
                    status.HTTP_410_GONE,
                    f"approval expired at {expires_at} and can no longer be resolved",
                )
            # This resolver lost the SLA (it still gets 410), but the session is
            # suspended and must be woken down its timeout branch. This resolver
            # won the expiry CAS (expire_approval returned non-None), so it is
            # the only writer that enqueues for this approval; a sweeper racing
            # the same flip gets None back and skips it. The shared
            # resume_event_id via build_expiry_resume_turn only guards against a
            # redelivery of an already-finished turn re-running; it is the CAS,
            # not the shared key, that keeps this wakeup single.
            try:
                await resume_queue.enqueue(
                    build_expiry_resume_turn(expired), parent=stored_parent
                )
                # Enqueue-first-then-mark (#418): only a wake that reached the
                # stream is written off, so a failure below leaves resumed_at
                # NULL for the reconciler: a failed enqueue on its next pass
                # (#4016), a failed mark past its grace horizon.
                # This is the sole recovery path for an expiry wake -- a flipped
                # record is no longer pending, so no later sweep re-selects it.
                await crud_approvals.mark_approval_resumed(session, approval_id)
            except Exception:
                # Reset the session before raising: the mark inside the try is a
                # DB write, so its failure leaves this session in
                # PendingRollbackError until dependency teardown. Nothing
                # committed is discarded -- expire_approval and the audit each
                # commit themselves above, so the rollback only clears the failed
                # mark's aborted transaction. Mirrors the sweeper's except.
                await session.rollback()
                # A queue blip must not turn the 410 into a 500; the flip is
                # already committed, so report the expiry regardless. Unlike the
                # resolve path below, this branch never re-raises when the
                # reconciler is disabled: a 410 claims no delivery, it reports
                # the true fact that the approval expired, and a 500 here would
                # misinform the resolver about an outcome that did happen.
                #
                # The log must not name the enqueue as the failure: this except
                # also catches a failed mark, in which case the wake DID reach
                # the stream. An operator reads this line while deciding whether
                # a session is stranded, so it states the uncertainty rather than
                # guessing.
                retry = (
                    "the reconciler will re-enqueue it past its grace horizon "
                    "(a redundant wake if it did land, which is the safe "
                    "direction)"
                    if get_settings().resume_reconciler_enabled
                    else "nothing will retry it (resume reconciler disabled) "
                    "and the session wakeup may be lost"
                )
                logger.exception(
                    "expiry wakeup incomplete for approval %s on the resolve "
                    "path; the resume turn may or may not have reached the "
                    "stream, so %s",
                    approval_id,
                    retry,
                )
            raise HTTPException(
                status.HTTP_410_GONE,
                f"approval expired at {expires_at} and can no longer be resolved",
            )

    if (
        approval.purpose == REMEDIATION_PURPOSE
        and not is_undo_approval(approval)
        and data.decision == ApprovalStatus.approved
    ):
        # AUTOMATED-REMEDIATION-16: judged before the claim, so a refused
        # approval executes nothing and stays undecided.
        refused = await resolution_refusal(session, approval)
        if refused is not None:
            await _audit("remediation_refused", authorized=True, reason=refused.code)
            raise _remediation_refused(refused)
        # resolution_refusal commits its read transaction. Do not let that
        # release create an authorization gap before the resolution claim.
        await _refresh_authority()
        if not decision.allowed:
            await _audit("denied", authorized=False, reason=decision.reason)
            raise HTTPException(status.HTTP_403_FORBIDDEN, decision.reason)

    display_name = await approver_display_name(
        session, principal_id=principal.principal_id, tenant_id=principal.tenant_id
    )
    with operation_span(
        "curie.approval.resolve",
        kind=SpanKind.INTERNAL,
        parent=stored_parent,
        attributes={
            "service.name": "curie-api",
            "operation": "resolve",
        },
    ):
        claimed = await crud_approvals.claim_approval_resolution(
            session,
            approval_id,
            decision=data.decision,
            resolved_by=principal.subject,
            note=data.note,
            approver_display_name=display_name,
        )
    if claimed is None:
        current = await crud_approvals.get_approval(
            session, approval_id, tenant_id=principal.tenant_id
        )
        if current is None:
            raise _approval_not_found()
        if current.status == ApprovalStatus.expired:
            raise HTTPException(
                status.HTTP_410_GONE,
                "approval expired and can no longer be resolved",
            )
        if current.status == ApprovalStatus.withdrawn:
            await _audit(
                "race_lost", authorized=True, reason="withdrawn by its issuing connector",
            )
            raise _withdrawn_conflict()
        await _audit(
            "race_lost",
            authorized=True,
            reason=f"already resolved by {current.resolved_by} ({current.status})",
        )
        raise HTTPException(
            status.HTTP_409_CONFLICT,
            f"already resolved by {current.resolved_by} ({current.status})",
        )

    record_metric(
        "curie.approval.lifecycle",
        attributes={
            "service.name": "curie-api",
            "operation": "resolve",
            "agent": metric_agent,
            "outcome": "resolved",
        },
    )
    await _audit("resolved", authorized=True, reason=decision.reason or None)

    if is_undo_approval(claimed):
        # AUTOMATED-REMEDIATION-19: no model wake (purpose ``remediation``),
        # and no forward execution or nomination to settle. Approval drives the undo
        # ruling under the approving principal: exactly one restore, because
        # only the winner of the claim above reaches here. Rejection creates
        # nothing. A ruling refusal is returned as the ruling route returns it,
        # with its audit row on the record; a ruling that never committed is
        # rerun by the sweeper (``remediation_undo_recovery``).
        out = ApprovalOut.model_validate(claimed)
        if claimed.status == ApprovalStatus.approved:
            subject = await undo_subject(session, claimed)
            if subject is None:
                raise HTTPException(
                    status.HTTP_409_CONFLICT, "no undoable record is bound to this approval"
                )
            await rule_undo(
                session,
                subject,
                principal=principal,
                approver_sets=approver_sets,
                store=store,
                approval_id=claimed.id,
            )
        return out

    if claimed.purpose == REMEDIATION_PURPOSE:
        # AUTOMATED-REMEDIATION-16: no model wake (the claim marked it owed
        # nothing). Approval builds the one forward execution from the
        # nomination row; rejection ends the nominations.
        out = ApprovalOut.model_validate(claimed)
        if claimed.status == ApprovalStatus.approved:
            try:
                await execute_approved(session, approval_id)
            except ForwardRefused as exc:
                logger.warning(
                    "remediation approval %s approved but refused %s", approval_id, exc.code
                )
                raise _remediation_refused(exc) from None
        else:
            await settle_remediation_approval(session, approval_id, ApprovalStatus.rejected)
        return out

    if claimed.purpose == "publication":
        # Publication outcomes are consumed by the trusted worker and emitted
        # directly through the stored reply route. No model wake or grant is owed.
        return ApprovalOut.model_validate(claimed)

    # Wake the suspended session: the resume turn rides the normal runs stream,
    # so the kernel's ordinary consume -> claim path rehydrates the thread
    # (ADR-0003) and delivers the decision. The turn's event_id is deterministic
    # per approval, so the worker's done-marker absorbs a duplicate enqueue.
    # If the enqueue fails (a Valkey blip), the resolution still committed (CAS
    # won, audit written): return 200 and leave resumed_at NULL so the reconciler
    # (#411) backstops the failed enqueue on its next pass. Raising here would
    # dead-end the client into the 409-forever branch on retry.
    # BUT the 200-and-defer contract is only safe when a reconciler will recover
    # the owed wake. With resume_reconciler_enabled=false there is no backstop, so
    # a 200 would silently strand the suspended session -- re-raise instead, so the
    # failure surfaces as a 500 the caller can see (the CAS/audit already committed).
    try:
        stream_id = await resume_queue.enqueue(
            build_resume_turn(claimed), parent=stored_parent
        )
    except Exception:  # noqa: BLE001
        logger.warning(
            "approval %s %s by %s; resume enqueue failed, reconciler will retry",
            approval_id,
            claimed.status,
            claimed.resolved_by,
            exc_info=True,
        )
        if not get_settings().resume_reconciler_enabled:
            raise
        return ApprovalOut.model_validate(claimed)
    await crud_approvals.mark_approval_resumed(session, approval_id)
    logger.info(
        "approval %s %s by %s; resume turn enqueued (%s)",
        approval_id,
        claimed.status,
        claimed.resolved_by,
        stream_id,
    )
    return ApprovalOut.model_validate(claimed)
