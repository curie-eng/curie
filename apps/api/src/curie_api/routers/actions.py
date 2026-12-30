"""The action ledger: record what an agent did, and read it back (ADR-0117).

The worker has no database of its own -- it persists an approval by POSTing to
this API, and it records an action the same way. So the two ACI frames of one
side-effecting call arrive here as two requests: a create when the call was made,
and a completion when its result came back.

Both are idempotent, because the worker redelivers at least once (ADR-0013). A
replayed create adopts the record it already wrote; a replayed completion is
returned unchanged rather than overwriting the first account of the call. That
second one matters more than it looks: the prior state on a record is what a
restore replays, so a completion allowed to rewrite it moves the target of an
undo that has already been offered to a human.

Ruling on an undo is here, and executing one is the action executor's
(ACTION-EXECUTOR-3). A granted ruling writes a ``requested`` restore execution
and its ``authorized`` audit row in one transaction and returns the
execution's id; it never hands back the ``target`` or the sealed snapshot, and
never marks the action undone. The executor observes the live version through
the pinned connector and reports through ``routers/action_executions.py``,
which writes ``undone_at`` only when the restore is confirmed.

The ruling (``rule_undo``) is the one creator of a ``restore`` execution and
requires the authenticated principal. It is reached from ``POST
/actions/{id}/undo`` and from approving an undo approval
(AUTOMATED-REMEDIATION-19); a record the platform executed under a ``policy`` or
an ``approval`` is authorized against that authority's route, never ungated.
"""

import hashlib
import json
import logging
import re
import uuid
from collections.abc import Sequence
from dataclasses import dataclass, replace
from typing import Annotated, Any, NoReturn

from fastapi import APIRouter, Cookie, Depends, Header, HTTPException, Request, Response, status
from sqlalchemy import func
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from curie_api.crud import actions as crud_actions
from curie_api.crud import approvals as crud_approvals
from curie_api.schemas.actions import (
    ActionAuditOut,
    ActionComplete,
    ActionOut,
    ActionRecord,
    ActionUndo,
    ActionUndoOut,
)

from ..action_undoable import undo_refusal, undoable_action_ids
from ..approval_auth import (
    ADAPTER_PRINCIPAL_HEADER,
    APPROVAL_ACTOR_HEADER,
    APPROVAL_PRINCIPAL_HEADER,
    AuthenticatedApprovalPrincipal,
    authenticate_principal,
    principal_credentials_presented,
)
from ..approval_selection import canonical_route
from ..approval_teams import approval_team_decision, team_restriction
from ..approvers import ApproverSet, ApproverSetSelector, IdpTeamApprovers
from ..auth import (
    CONSOLE_SESSION_COOKIE,
    CallerTenantDep,
    require_administrator,
    require_non_principal_administrator,
    verify_internal_worker_token,
)
from ..authorizer import authorize_approval
from ..config import get_settings
from ..deps import ApproverSetSelectorDep, SessionDep, StoreDep, get_store
from ..identity_fence import lock_identity_reader
from ..models import (
    ActionAuditEntry,
    ActionExecution,
    ActionStatus,
    AgentAction,
    Approval,
    ExecutionKind,
    ExecutionState,
)
from ..remediation_escalation import undo_route_approval
from ..remediation_forward import APPROVAL_AUTHORITY, POLICY_AUTHORITY
from ..storage import ObjectStore, build_bundle_store
from ..team_authorization import TeamDecision

logger = logging.getLogger(__name__)

router = APIRouter(
    prefix="/actions", tags=["actions"], dependencies=[Depends(require_administrator)]
)


def _out(action: AgentAction, *, undoable: bool) -> ActionOut:
    fields = {name: getattr(action, name) for name in ActionOut.model_fields if name != "undoable"}
    return ActionOut.model_validate({**fields, "undoable": undoable})


async def _outs(
    session: SessionDep, store: StoreDep, actions: Sequence[AgentAction]
) -> list[ActionOut]:
    """Render actions with ``undoable`` derived at read time.

    @spec ACTION-EXECUTOR-11: every read of an action, single or listed, takes
    ``undoable`` from the one derivation, so the two can never disagree.
    """

    undoable = await undoable_action_ids(session, store, actions)
    return [_out(action, undoable=action.id in undoable) for action in actions]


@router.post(
    "",
    response_model=ActionOut,
    status_code=status.HTTP_201_CREATED,
    dependencies=[Depends(require_non_principal_administrator)],
)
async def record_action(
    data: ActionRecord, session: SessionDep, store: StoreDep, response: Response
) -> ActionOut:
    """Record a side-effecting call; idempotent on ``dedupe_key``.

    Created ``pending``: the call was made and nothing has come back to say what
    it did, which is also the state a turn that dies mid-call leaves behind.
    """

    try:
        action = await crud_actions.create_action(session, data)
    except IntegrityError as exc:
        await session.rollback()
        existing = await crud_actions.get_action_by_dedupe_key(session, data.dedupe_key)
        if existing is None:  # raced with a delete; surface the conflict as-is
            raise HTTPException(
                status.HTTP_409_CONFLICT, "action violates a uniqueness constraint"
            ) from exc
        response.status_code = status.HTTP_200_OK
        return (await _outs(session, store, [existing]))[0]
    return (await _outs(session, store, [action]))[0]


@router.get("", response_model=list[ActionOut])
async def list_actions(
    session: SessionDep,
    store: StoreDep,
    tenant_id: CallerTenantDep,
    conversation_id: str | None = None,
    agent_id: uuid.UUID | None = None,
    limit: int = 50,
) -> list[ActionOut]:
    """A conversation's actions, oldest first -- the order a receipt lists them."""

    actions = await crud_actions.list_actions(
        session,
        conversation_id=conversation_id,
        agent_id=agent_id,
        limit=min(max(limit, 1), 200),
        tenant_id=tenant_id,
    )
    return await _outs(session, store, actions)


@router.get("/{action_id}", response_model=ActionOut)
async def get_action(
    action_id: uuid.UUID, session: SessionDep, store: StoreDep, tenant_id: CallerTenantDep
) -> ActionOut:
    action = await crud_actions.get_action(session, action_id, tenant_id=tenant_id)
    if action is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, "action not found")
    return (await _outs(session, store, [action]))[0]


# A hosted connector's tool as the runner names it, ``mcp__<connector>__<tool>``,
# with the connector half in the connector grammar (so ``mcp__plugin_*`` servers
# name no connector).
_HOSTED_TOOL = re.compile(r"^mcp__([a-z0-9](?:[a-z0-9-]*[a-z0-9])?)__.+$")


def _tool_connector(tool: str) -> str | None:
    match = _HOSTED_TOOL.match(tool)
    return match.group(1) if match else None


# The ``dedupe_key`` and ``call_id`` prefix of a forward execution's ledger row
# (ACTION-EXECUTOR-19), written only by the dispatch commit.
_EXECUTED_CALL_PREFIX = "exec:"


def _platform_executed(action: AgentAction) -> bool:
    """Whether the executor, not a model turn, made this call (ACTION-EXECUTOR-19)."""

    return action.authority_kind is not None or action.dedupe_key.startswith(_EXECUTED_CALL_PREFIX)


@router.post(
    "/{action_id}/complete",
    response_model=ActionOut,
    dependencies=[Depends(require_non_principal_administrator)],
)
async def complete_action(
    action_id: uuid.UUID,
    data: ActionComplete,
    session: SessionDep,
    store: StoreDep,
    tenant_id: CallerTenantDep,
    x_curie_worker_token: Annotated[str | None, Header(alias="X-Curie-Worker-Token")] = None,
) -> ActionOut:
    """Record what the tool answered.

    ``prior_state`` and ``target`` are what a restore replays. A completion that
    carries neither produces a record that is not undoable, which is the honest
    answer for a connector that replied in prose -- nothing has to declare it.

    @spec ACTION-EXECUTOR-11 @spec ACTION-EXECUTOR-12: ``connector`` and
    ``connector_digest`` are the worker's attribution, so a completion carrying
    them also needs the internal worker token (403 otherwise), and the connector
    must be the one the stored tool names (422 otherwise). Either refusal stores
    nothing. A completion without them still takes the platform key alone,
    except for a forward execution's ``exec:`` row (ACTION-EXECUTOR-19), which
    only the worker token completes (403 otherwise, nothing stored).
    """

    if data.connector is not None and not verify_internal_worker_token(x_curie_worker_token):
        raise HTTPException(
            status.HTTP_403_FORBIDDEN,
            "connector attribution requires the internal worker token",
            headers={"Cache-Control": "no-store"},
        )
    action = await crud_actions.get_action(session, action_id, tenant_id=tenant_id)
    if action is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, "action not found")
    if _platform_executed(action) and not verify_internal_worker_token(x_curie_worker_token):
        # @spec ACTION-EXECUTOR-19: a forward execution's ledger row is the
        # platform's own record of a call the worker made, so only the worker
        # completes it; the platform key alone could forge a restore target.
        raise HTTPException(
            status.HTTP_403_FORBIDDEN,
            "a platform-executed action is completed only by the worker",
            headers={"Cache-Control": "no-store"},
        )
    if data.connector is not None and _tool_connector(action.tool) != data.connector:
        raise HTTPException(
            status.HTTP_422_UNPROCESSABLE_ENTITY,
            "connector is not the connector the action's tool names",
        )
    completed = await crud_actions.complete_action(session, action, data)
    return (await _outs(session, store, [completed]))[0]


@router.get("/{action_id}/audit", response_model=list[ActionAuditOut])
async def get_action_audit(
    action_id: uuid.UUID, session: SessionDep, tenant_id: CallerTenantDep
) -> list[ActionAuditOut]:
    """The action's audit trail, oldest first.

    A refused undo leaves no trace anywhere else -- the world did not change and
    the record did not move -- so this is the only place the reason survives.
    """

    action = await crud_actions.get_action(session, action_id, tenant_id=tenant_id)
    if action is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, "action not found")
    entries = await crud_actions.list_action_audit(session, action_id)
    return [ActionAuditOut.model_validate(e) for e in entries]


# The request's bundle store, or None when the ruling is called outside a
# request (an in-process caller); the ruling then opens the configured store.
_RulingStoreDep = Annotated[ObjectStore | None, Depends(get_store)]

# @spec ACTION-EXECUTOR-11: the stated reason for each missing ingredient. Each
# names what is missing and never a state, an envelope or a version value.
_INGREDIENT_REASONS = {
    "refused_no_agent": "this action ran under no agent, so no binding can restore it",
    "refused_unsealed": "no sealed snapshot was recorded, so this cannot be undone",
    "refused_unversioned": (
        "this call never reported the version it left, so whether the world has "
        "moved since cannot be determined"
    ),
    "refused_irreversible": "no target was recorded, so there is nowhere to restore to",
    "refused_no_digest": "the connector image this call ran under was not recorded",
    "refused_restore_in_flight": "a restore of this action already exists",
    "refused_not_restore_capable": "this connector image is not known to restore",
    "refused_key_custody": (
        "the agent's in-force version does not hold the sealing key for this connector"
    ),
}

# The authorizer name recorded when nothing gated the forward call. Not "none":
# the audit row is read by a human asking who permitted a write into their
# infrastructure, and "ungated" answers that question where a blank does not.
UNGATED = "ungated"


async def _membership(
    approver_set: ApproverSet, principal: AuthenticatedApprovalPrincipal
) -> tuple[str | None, bool, str]:
    """Whether ``principal`` is in ``approver_set``, failing closed when undetermined."""

    if approver_set.audit_name is None:
        return None, False, "no legacy undo authority was established"
    verdict = await approver_set.contains(principal.subject, principal.actor_channel)
    if verdict.undetermined:
        # `member` is meaningless here. Failing open would let an outage at the
        # membership provider authorize a write into a customer's cluster.
        return (
            approver_set.audit_name,
            False,
            verdict.reason or "could not establish whether the actor may undo this",
        )
    return approver_set.audit_name, verdict.member, verdict.reason


@dataclass(frozen=True)
class UndoAuthorization:
    authorizer: str | None
    allowed: bool
    reason: str
    team: TeamDecision | None = None
    binding: Any = None
    context: tuple[object, ...] | None = None


def approval_context(approval: Approval) -> tuple[object, ...]:
    return (
        approval.agent_id,
        approval.route,
        approval.reply_kind,
        approval.reply_adapter,
        approval.reply_endpoint,
        approval.reply_channel,
        approval.card_channel,
    )


async def _route_membership(
    session: AsyncSession,
    approval: Approval,
    principal: AuthenticatedApprovalPrincipal,
    approver_sets: ApproverSetSelector,
    *,
    agent_id: uuid.UUID | None,
) -> UndoAuthorization:
    """The same current IdP authority as the forward approval, plus narrowing.

    A canonical route (ADR 0271: a dynamic approval, or requester exclusion)
    goes through the shared authorizer even without a team restriction, so its
    refusal of every principal but the HTTP answer composition holds here too:
    undo has no canonical identity facts, and a dynamic route's set judges
    nobody on its own. @spec REQUEST-APPROVAL-5/6.
    """
    binding = await crud_approvals.get_approval_route_binding(session, approval)
    team = await approval_team_decision(session, approval, principal, agent_id=agent_id)
    selected = approver_sets(approval, binding)
    served = principal.kind != "adapter" or await crud_approvals.approval_served_by(
        session,
        approval,
        principal.adapter_bindings,
    )
    # The provider lookup must not hold a database connection. Final identity
    # authority is fenced after all external reads and before restore insertion.
    await session.commit()
    if not served:
        return UndoAuthorization(
            None,
            False,
            "the adapter no longer serves this approval",
            team,
            binding,
            approval_context(approval),
        )
    if team.restricted or canonical_route(approval, binding):
        if team.restricted:
            selected = IdpTeamApprovers(
                allowed=team.allowed,
                reason=team.reason,
                restriction=selected if team_restriction(approval, binding) else None,
            )
        name, verdict = await authorize_approval(
            approval,
            principal.subject,
            principal.actor_channel,
            approver_set=selected,
            principal_kind=principal.kind,
            route_binding=binding,
        )
        return UndoAuthorization(
            name, verdict.allowed, verdict.reason, team, binding, approval_context(approval)
        )
    name, allowed, reason = await _membership(selected, principal)
    return UndoAuthorization(name, allowed, reason, team, binding, approval_context(approval))


# @spec AUTOMATED-REMEDIATION-19: the authorizer recorded when a platform-executed
# record's authority resolves to no route. Never ``ungated``: something did
# authorize the forward call, and no principal is in an unreadable set.
_UNRESOLVED_AUTHORIZER = {
    POLICY_AUTHORITY: "policy-route-unresolved",
    APPROVAL_AUTHORITY: "approval-route-unresolved",
}


async def _authorize_authority(
    session: AsyncSession,
    action: AgentAction,
    principal: AuthenticatedApprovalPrincipal,
    approver_sets: ApproverSetSelector,
) -> UndoAuthorization:
    """Authority-aware undo authorization of a platform-executed record.

    @spec AUTOMATED-REMEDIATION-19: "a record with ``authority_kind`` ``policy``
    requires a principal in the policy route's approver set, and a record with
    ``authority_kind`` ``approval`` requires one in the approval route's set
    (through ``gate_approval_id``)", replacing ACTION-EXECUTOR-19's interim
    ``refused_authority_unresolved``. ADR 0117 decision 3's ungated default
    never applies: a record whose authority resolves to no route admits nobody.
    Any other authority kind fails closed.
    """

    kind = str(action.authority_kind)
    unresolved = _UNRESOLVED_AUTHORIZER.get(kind, f"{kind}-authority")
    if kind == APPROVAL_AUTHORITY:
        approval = (
            await session.get(Approval, action.gate_approval_id)
            if action.gate_approval_id is not None
            else None
        )
        if approval is None:
            return UndoAuthorization(
                unresolved, False, "the approval that authorized this action cannot be read"
            )
        return await _route_membership(
            session, approval, principal, approver_sets, agent_id=action.agent_id
        )
    if kind == POLICY_AUTHORITY:
        approval = await undo_route_approval(session, action)
        if approval is None:
            return UndoAuthorization(
                unresolved,
                False,
                "the policy that authorized this action names no route that can be read",
            )
        return await _route_membership(
            session, approval, principal, approver_sets, agent_id=action.agent_id
        )
    return UndoAuthorization(
        unresolved, False, "no route authorizes an undo of this action's authority"
    )


async def _authorize_undo(
    session: AsyncSession,
    action: AgentAction,
    principal: AuthenticatedApprovalPrincipal,
    approver_sets: ApproverSetSelector,
) -> UndoAuthorization:
    """Decide whether ``principal`` may undo ``action`` (ADR-0117 decision 3).

    Symmetry, in both directions. A call nobody had to approve is not gated on
    the way back: the state being restored is one the cluster was already in, and
    it got there without anyone approving it. A call that WAS gated needs an
    authorizer of that same route, resolved against membership the way ADR-0034
    resolves an approver -- someone who could have permitted the change.

    @spec AUTOMATED-REMEDIATION-19: a record the platform executed under an
    authority (``policy`` or ``approval``) is never ungated: its authority's
    route decides (``_authorize_authority``).

    @spec ACTION-EXECUTOR-3: a ruling now causes a real restore, so the actor
    and its channel evidence are the authenticated ADR-0106 principal's, never a
    body field. Membership is asked about that principal exactly as the approval
    resolver asks it. No distinct-requester rule is added; one would demand MORE
    authorization than the forward action needed, which decision 3 rules out in
    the same sentence that requires the route.
    """

    if action.authority_kind is not None:
        return await _authorize_authority(session, action, principal, approver_sets)

    if action.gate_approval_id is None:
        return UndoAuthorization(UNGATED, True, "")

    approval = await session.get(Approval, action.gate_approval_id)
    if approval is None:
        # The gate is unreadable, not absent. Treating it as absent would let a
        # deleted approval turn a gated action into a freely undoable one.
        return UndoAuthorization(
            UNGATED, False, "the approval that gated this action can no longer be read"
        )

    return await _route_membership(
        session, approval, principal, approver_sets, agent_id=action.agent_id
    )


async def _refresh_undo_authority(
    session: AsyncSession,
    action: AgentAction,
    principal: AuthenticatedApprovalPrincipal,
    authority: UndoAuthorization,
) -> UndoAuthorization:
    if authority.context is None:
        return authority  # ADR 0117's ungated ruling retains its own authority.
    await lock_identity_reader(session)
    approval = (
        await undo_route_approval(session, action)
        if action.authority_kind == POLICY_AUTHORITY
        else await session.get(Approval, action.gate_approval_id, populate_existing=True)
        if action.gate_approval_id is not None
        else None
    )
    if approval is None:
        return replace(authority, allowed=False, reason="the gated undo authority changed")
    team = await approval_team_decision(session, approval, principal, agent_id=action.agent_id)
    binding = await crud_approvals.get_approval_route_binding(session, approval)
    served = principal.kind != "adapter" or await crud_approvals.approval_served_by(
        session,
        approval,
        principal.adapter_bindings,
    )
    was_restricted = authority.team is not None and authority.team.restricted
    changed = (
        not served
        or was_restricted != team.restricted
        or team.restricted
        and not team.allowed
        or binding != authority.binding
        or approval_context(approval) != authority.context
    )
    return replace(
        authority,
        allowed=not changed,
        team=team,
        reason="the gated undo authority changed" if changed else authority.reason,
    )


async def _refuse(
    session: AsyncSession,
    action_id: uuid.UUID,
    principal: AuthenticatedApprovalPrincipal,
    *,
    kind: str,
    reason: str,
    code: int,
    authorizer: str | None = "conflict-check",
    team_id: uuid.UUID | None = None,
    team_epoch: int | None = None,
    team_digest: str | None = None,
    evidence: dict[str, object] | None = None,
) -> NoReturn:
    """Record the refusal, then raise it.

    Committed before the exception, so the reason outlives the HTTP response
    that carried it. An operator who pressed undo and saw a red message has
    somewhere to look; an operator who never saw the message still does.
    """

    session.add(
        ActionAuditEntry(
            action_id=action_id,
            action=kind,
            actor=principal.subject,
            actor_channel=principal.actor_channel,
            # @spec AUTOMATED-REMEDIATION-14: the undo ruling's principal acted.
            actor_kind="undo_ruling",
            authorizer=authorizer,
            team_id=team_id,
            team_epoch=team_epoch,
            team_digest=team_digest,
            authorized=False,
            reason=reason,
            evidence=evidence,
            # A stale contender may start its transaction before the winner
            # but insert its refusal afterward. now() uses transaction start.
            created_at=func.clock_timestamp(),
        )
    )
    await session.commit()
    raise HTTPException(code, reason)


_EXECUTOR_DISABLED_REASON = "the action executor is not enabled on this installation"

# @spec ACTION-EXECUTOR-3: the undo ruling is authenticated by an ADR-0106
# principal, not by the platform key, so it lives on its own router without
# the ``require_api_key`` dependency the ledger routes share.
undo_router = APIRouter(prefix="/actions", tags=["actions"])


async def require_undo_principal(
    action_id: uuid.UUID,
    request: Request,
    session: SessionDep,
    x_curie_approval_principal: Annotated[
        str | None, Header(alias=APPROVAL_PRINCIPAL_HEADER)
    ] = None,
    console_session: Annotated[str | None, Cookie(alias=CONSOLE_SESSION_COOKIE)] = None,
    x_curie_adapter_principal: Annotated[str | None, Header(alias=ADAPTER_PRINCIPAL_HEADER)] = None,
    x_curie_approval_actor: Annotated[str | None, Header(alias=APPROVAL_ACTOR_HEADER)] = None,
) -> AuthenticatedApprovalPrincipal:
    """The authenticated principal ruling an undo of ``action_id``.

    @spec ACTION-EXECUTOR-3, the executor route decisions: the actor and its
    channel evidence come from exactly one chat, console, operator or adapter
    credential, authenticated by the approval resolver's own implementation.
    A chat credential is bound to an approval, and here that is the approval
    that gated the action, so an ungated action admits no chat credential. An
    adapter may rule only on an action whose gating approval it serves, by the
    resolver's predicate; anything else reads as a missing action.
    """

    principal_credentials_presented(
        x_curie_approval_principal, console_session, x_curie_adapter_principal
    )
    # Console credentials do not depend on gate_approval_id: authenticate first
    # and perform a single tenant-scoped action lookup so a foreign action row
    # is never loaded at all.
    if console_session is not None:
        principal = await authenticate_principal(
            approval_id=None,
            request=request,
            session=session,
            x_curie_approval_principal=None,
            console_session=console_session,
            x_curie_adapter_principal=None,
            x_curie_approval_actor=x_curie_approval_actor,
        )
        action = await crud_actions.get_action(session, action_id, tenant_id=principal.tenant_id)
        if action is None:
            raise HTTPException(status.HTTP_404_NOT_FOUND, "action not found")
        return principal
    # The action is read only for the approval a chat credential is bound to.
    # Authentication answers first: a missing action is reported only to an
    # authenticated caller, so action identifiers are no oracle (and a chat
    # credential for a missing action, bound to nothing, never authenticates).
    action = await crud_actions.get_action(session, action_id, tenant_id=None)
    gate_id = action.gate_approval_id if action is not None else None
    principal = await authenticate_principal(
        approval_id=gate_id,
        request=request,
        session=session,
        x_curie_approval_principal=x_curie_approval_principal,
        console_session=None,
        x_curie_adapter_principal=x_curie_adapter_principal,
        x_curie_approval_actor=x_curie_approval_actor,
    )
    if action is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, "action not found")
    if (
        principal.tenant_id is not None
        and await crud_actions.get_action(session, action_id, tenant_id=principal.tenant_id) is None
    ):
        raise HTTPException(status.HTTP_404_NOT_FOUND, "action not found")
    if principal.kind == "adapter":
        approval = await session.get(Approval, gate_id) if gate_id is not None else None
        if approval is None or not await crud_approvals.approval_served_by(
            session, approval, principal.adapter_bindings
        ):
            raise HTTPException(status.HTTP_404_NOT_FOUND, "action not found")
    return principal


UndoPrincipalDep = Annotated[AuthenticatedApprovalPrincipal, Depends(require_undo_principal)]

# @spec ACTION-EXECUTOR-2: what a uniqueness or key violation on the ruling's
# commit means, by the constraint it names. Only the live restore index is a
# restore in flight; any other name is re-raised rather than misreported.
_COMMIT_REFUSALS = {
    "uq_action_executions_live_restore": (
        "refused_restore_in_flight",
        _INGREDIENT_REASONS["refused_restore_in_flight"],
    ),
    "uq_action_executions_agent_idempotency_key": (
        "refused_duplicate_ruling",
        "an execution under this ruling's key already exists; rule again",
    ),
    "fk_action_executions_subject_agent": (
        "refused_no_agent",
        _INGREDIENT_REASONS["refused_no_agent"],
    ),
    "action_executions_agent_id_fkey": (
        "refused_no_agent",
        _INGREDIENT_REASONS["refused_no_agent"],
    ),
}


def _violated_constraint(exc: IntegrityError) -> str | None:
    return getattr(exc.orig.__cause__, "constraint_name", None) if exc.orig else None


def restore_arguments_sha256(target: dict[str, object], prior_state: dict[str, object]) -> str:
    """SHA-256 of the restore call's canonical argument bytes.

    @spec ACTION-EXECUTOR-7, route decisions: the ruling is the restore's
    creator, so it stores the digest of ``{"target", "prior_state"}`` in the
    proxy's canonical form (sorted keys, ``,``/``:``, ``ensure_ascii=False``).
    ``expected_version`` joins the call only when the connector's schema
    declares it (ACTION-EXECUTOR-15), which the ruling cannot know; the worker
    recomputes over these two keys before adding it.
    """

    text = json.dumps(
        {"target": target, "prior_state": prior_state},
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
    )
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


@undo_router.post(
    "/{action_id}/undo", response_model=ActionUndoOut, status_code=status.HTTP_202_ACCEPTED
)
async def undo_action(
    action_id: uuid.UUID,
    data: ActionUndo,
    session: SessionDep,
    approver_sets: ApproverSetSelectorDep,
    principal: UndoPrincipalDep,
    store: _RulingStoreDep = None,
) -> ActionUndoOut:
    """Rule on putting back what this action changed, and request the restore.

    @spec ACTION-EXECUTOR-3. A 202 means a ``requested`` restore execution and
    its ``authorized`` audit row were written together; every other outcome is
    a refusal that wrote one audit row and no execution. The refusals are
    ordered from the record's own state outward, so the most specific true
    reason is the one the operator is told.

    The actor is ``principal``, authenticated as the approval resolver
    authenticates one; a body ``actor`` is not authority, and one that differs
    from the principal is refused before anything else is examined.

    Authorization runs first, before any of the record's own state is examined:
    whether an actor may undo at all precedes whether this particular undo is
    possible, and it keeps a refused actor from learning anything about the
    record, its versions included.

    The caller no longer supplies the live state: the executor observes the
    version through the pinned connector and the API compares it before any
    write (ACTION-EXECUTOR-15).
    """

    action = await crud_actions.get_action(session, action_id, tenant_id=principal.tenant_id)
    if action is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, "action not found")

    if data.actor is not None and data.actor.strip() != principal.subject:
        await _refuse(
            session,
            action.id,
            principal,
            kind="refused_actor_mismatch",
            reason="the request names an actor other than the authenticated principal",
            code=status.HTTP_403_FORBIDDEN,
            authorizer="principal",
        )

    return await rule_undo(
        session, action, principal=principal, approver_sets=approver_sets, store=store
    )


async def rule_undo(
    session: AsyncSession,
    action: AgentAction,
    *,
    principal: AuthenticatedApprovalPrincipal,
    approver_sets: ApproverSetSelector,
    store: ObjectStore | None,
    approval_id: uuid.UUID | None = None,
) -> ActionUndoOut:
    """The undo ruling (ACTION-EXECUTOR-3): authorize, check, request one restore.

    @spec AUTOMATED-REMEDIATION-19 @spec AUTOMATED-REMEDIATION-14: the one place
    a ``restore`` execution is created, and only under ``principal``, which is
    required: the ruling route and an approved undo approval
    (``routers/approvals.py``) both call it with the authenticated principal,
    and nothing calls it without one. Raises the refusal as an
    ``HTTPException`` after committing its audit row.

    ``approval_id`` is the undo approval driving the ruling, when one is. Every
    audit row the ruling writes then names it in its evidence, and the restore
    is keyed ``restore:<action id>:approval:<approval id>``, so an approval
    yields at most one restore however often its ruling is rerun
    (``remediation_undo_recovery``) and a rerun can tell that it was decided.
    """

    ruling_evidence: dict[str, object] | None = (
        {"approval_id": str(approval_id)} if approval_id is not None else None
    )
    authority = await _authorize_undo(session, action, principal, approver_sets)

    def team_fields() -> dict[str, Any]:
        team = authority.team
        return (
            {"team_id": team.team_id, "team_epoch": team.epoch, "team_digest": team.digest}
            if team and team.restricted
            else {}
        )

    async def refuse(
        session: AsyncSession,
        action_id: uuid.UUID,
        principal: AuthenticatedApprovalPrincipal,
        **kwargs: Any,
    ) -> NoReturn:
        await _refuse(
            session, action_id, principal, evidence=ruling_evidence, **team_fields(), **kwargs
        )

    if not authority.allowed:
        await refuse(
            session,
            action.id,
            principal,
            kind="refused_unauthorized",
            reason=authority.reason or "not authorized to undo this action",
            code=status.HTTP_403_FORBIDDEN,
            authorizer=authority.authorizer,
        )

    if action.undone_at is not None:
        await refuse(
            session,
            action.id,
            principal,
            kind="refused_already_undone",
            reason="this action was already undone",
            code=status.HTTP_409_CONFLICT,
        )
    if action.status != ActionStatus.succeeded:
        await refuse(
            session,
            action.id,
            principal,
            kind="refused_unsuccessful",
            reason=(
                f"the call did not succeed (status {action.status}), so there is nothing "
                "known to reverse"
            ),
            code=status.HTTP_409_CONFLICT,
        )
    # @spec ACTION-EXECUTOR-11: the ruling follows the derived ``undoable``. A
    # record missing any ingredient, or holding a live restore, is refused with
    # that code before any granted-undo audit row could be written.
    code = await undo_refusal(session, store or build_bundle_store(get_settings()), action)
    if code is not None:
        reason = _INGREDIENT_REASONS.get(code, "this action cannot be undone")
        if code == "refused_unsealed" and action.detail:
            # The connector's own words when it had them: the receipt and the
            # refusal state the same sentence.
            reason = action.detail
        await refuse(
            session, action.id, principal, kind=code, reason=reason, code=status.HTTP_409_CONFLICT
        )
    # @spec ACTION-EXECUTOR-1 @spec ACTION-EXECUTOR-20: the last ruling check.
    # Off, an undo that would authorize a restore is refused with 503, one
    # audit row and no execution.
    if not get_settings().action_executor_enabled:
        await refuse(
            session,
            action.id,
            principal,
            kind="executor_disabled",
            reason=_EXECUTOR_DISABLED_REASON,
            code=status.HTTP_503_SERVICE_UNAVAILABLE,
        )

    authority = await _refresh_undo_authority(session, action, principal, authority)
    if not authority.allowed:
        await refuse(
            session,
            action.id,
            principal,
            kind="refused_unauthorized",
            reason=authority.reason,
            code=status.HTTP_403_FORBIDDEN,
            authorizer=authority.authorizer,
        )

    # Narrowed by ``undo_refusal``: a record with every ingredient has an
    # agent, a sealed envelope, a version, a connector and its digest.
    assert action.agent_id is not None and action.prior_state is not None
    assert action.connector is not None and action.connector_digest is not None
    assert action.target is not None
    subject_id = action.id
    audit_id = uuid.uuid4()
    execution_id = uuid.uuid4()
    execution = ActionExecution(
        id=execution_id,
        kind=ExecutionKind.restore.value,
        agent_id=action.agent_id,
        connector=action.connector,
        tool="restore",
        subject_action_id=subject_id,
        connector_digest=action.connector_digest,
        authority_kind="undo_ruling",
        authority_ref=str(audit_id),
        requested_by=principal.subject,
        arguments_sha256=restore_arguments_sha256(action.target, action.prior_state),
        # @spec ACTION-EXECUTOR-2: keyed by the authorizing audit row, or by
        # the undo approval that drives it (AUTOMATED-REMEDIATION-19).
        idempotency_key=(
            f"restore:{subject_id}:approval:{approval_id}"
            if approval_id is not None
            else f"restore:{subject_id}:{audit_id}"
        ),
        state=ExecutionState.requested.value,
        attempt=0,
    )
    session.add(execution)
    session.add(
        ActionAuditEntry(
            id=audit_id,
            action_id=subject_id,
            action="authorized",
            actor=principal.subject,
            actor_channel=principal.actor_channel,
            # @spec AUTOMATED-REMEDIATION-14: the undo ruling's principal acted.
            actor_kind="undo_ruling",
            authorizer=authority.authorizer,
            **team_fields(),
            authorized=True,
            # @spec ACTION-EXECUTOR-3: the execution id, the key identifier and
            # the recorded version only; never the envelope or a state.
            evidence={
                "execution_id": str(execution_id),
                "kid": action.prior_state.get("kid"),
                "version": action.post_version,
                **(ruling_evidence or {}),
            },
            created_at=func.clock_timestamp(),
        )
    )
    try:
        await session.commit()
    except IntegrityError as exc:
        # Mapped by the constraint it names (route decisions): a concurrent
        # ruling winning the live restore index is a restore in flight; any
        # other named violation is its own refusal, and an unknown one is not
        # dressed up as either.
        await session.rollback()
        mapped = _COMMIT_REFUSALS.get(_violated_constraint(exc) or "")
        if mapped is None:
            raise
        kind, reason = mapped
        await refuse(
            session,
            subject_id,
            principal,
            kind=kind,
            reason=reason,
            code=status.HTTP_409_CONFLICT,
        )
    return ActionUndoOut(execution_id=execution_id, state=ExecutionState.requested.value)
