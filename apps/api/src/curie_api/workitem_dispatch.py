"""WorkItem admission, dispatch ownership, and runtime fencing."""

from __future__ import annotations

import logging
import uuid
from collections.abc import Awaitable, Callable, Mapping
from contextlib import nullcontext
from dataclasses import dataclass, replace
from datetime import datetime, timedelta
from typing import TYPE_CHECKING, Any, Literal, cast

import httpx
from aci_protocol.turn import route_identity
from curie_telemetry.redact import redact_text
from pydantic import BaseModel, ConfigDict
from sqlalchemy import and_, exists, func, or_, select, update
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import aliased
from sqlalchemy.sql.elements import ColumnElement

from curie_api.crud import channels as crud_channels
from curie_api.workitems import lifecycle, resource_gate
from curie_api.workitems.lifecycle import (
    ExecutionRequestSnapshot,
    RetryConditionFact,
    WorkItemConflict,
    WorkItemOutcome,
    WorkItemSnapshot,
    database_now,
    lock_request,
    lock_request_by_id,
    lock_work_item,
    outcome,
    record_runtime_termination_where,
    reload_request,
    reload_work_item,
    start_execution_where,
    terminalize_execution,
)

from . import (
    coworker_policy,
    coworker_team_store,
    factory_steering_execution,
    factory_steering_ledger,
)
from .config import Settings, get_settings
from .coworker_policy import AdmissionSignal
from .factory_conflict_authority import (
    ConflictAuthorityMismatch,
    ConflictPublicationSettled,
    conflict_publication_authority,
)
from .factory_facts_store import read_observation
from .factory_maintenance import RefusalReason
from .factory_maintenance_progress import record_event as record_maintenance_event
from .factory_notices import ANSWER_PULL_REQUEST_ENDED_SENTENCE, start_failed_sentence
from .factory_reply_target import reply_columns
from .factory_retry_policy import RetrySafety
from .forges import surfaces, types
from .forges.errors import NotFound
from .forges.registry import forges_registry
from .forges.trackers import binding_for_scope, reply_route
from .forges.types import ReplyTarget, RepositoryRef, TrackerIssueRef
from .models import (
    Agent,
    AgentChannel,
    ExecutionRequest,
    FactoryBaseTransition,
    FactoryMaintenanceAdmission,
    PersonalClaudeEnrollment,
    WorkItem,
)
from .personal_execution import (
    ContextConflict,
    ModelAuthMode,
    OwnerContext,
    OwnerRefusal,
    OwnerRefusalCode,
    existing_work_item_refusal,
    new_work_item_owner,
    revalidate_for_owner_admission,
)
from .requester_instruction_admission import requester_is_active
from .threadkeys import (
    legacy_route_adapter_of,
    pre_identity_key_of,
    pre_identity_thread_key_for,
    route_thread_key,
    route_thread_key_matches,
)
from .workspace_policy import repository_allowed

logger = logging.getLogger(__name__)

# Only a non-capacity defer whose reason carries this prefix is a failed
# sandbox start: the worker's kernel defers with
# ``run.defer(f"not_started:{telemetry_outcome}", capacity=False)`` when the
# sandbox never started. Those count toward the start deferral limit and can
# end the request (#4170). Every other non-capacity reason is a wait, for
# example the kernel's ``thread_busy`` while another turn holds the thread: it
# keeps the flat base backoff, is not counted, and never ends the request.
START_DEFERRAL_REASON_PREFIX = "not_started:"
# A gated retry's current limit is not yet strictly larger than the one that
# failed (#5427). The worker defers with it before any sandbox claim, or after
# a start refused on the gate; it is never counted and waits one probe.
RESOURCE_GATE_UNMET = "resource_gate_unmet"
# A fenced successor's predecessor sandbox claim is still present (#5427). The
# worker defers with it before any claim of its own; it is never counted and
# waits one probe.
PREDECESSOR_RUNTIME_PRESENT = "predecessor_runtime_present"
MAINTENANCE_ACQUIRE_RETRY_WINDOW = timedelta(minutes=15)

# #4930: the stored bound on a pre-start workspace diagnostic. Redaction runs
# before the clip, so a clip can never cut a credential into a shape the
# redaction rules no longer match.
START_FAILURE_DETAIL_MAX = 2000


def _start_failure_detail(detail: str | None) -> str | None:
    if detail is None:
        return None
    safe = " ".join(redact_text(detail).split())[:START_FAILURE_DETAIL_MAX].rstrip()
    return safe or None


RefusalCode = Literal[
    "not_found",
    "requester_principal_invalid",
    "identity_mismatch",
    "active_request",
    "work_item_cancelled",
    "not_dispatchable",
    "not_published",
    "duplicate",
    "stale_owner",
    "not_running",
    "waiting_deadline_elapsed",
    "binding_missing",
    "repository_not_allowed",
    "publication_pending",
    "factory_wake_mismatch",
    "factory_agent_missing",
    "factory_agent_mismatch",
    "factory_tenant_mismatch",
    "factory_binding_missing",
    "factory_binding_ambiguous",
    "factory_binding_changed",
    "factory_surface_mismatch",
    "factory_start_failed",
    # A termination record whose request version moved since its claim, or
    # whose observation is blank (#5377).
    "stale_version",
    "termination_observation_required",
    # A gated retry's start did not deliver a strictly larger limit (#5427).
    "resource_gate_unmet",
    # Execution owner admission refusals (#5376).
    OwnerRefusalCode,
]

type AdmissionRefusalCode = Literal[
    "policy_off", "admission_denied", "trigger_unmatched", "env_model_credit"
]

DispatchResult = WorkItemOutcome | WorkItemConflict


if TYPE_CHECKING:
    from .factory_base import ResolvedBase


@dataclass(frozen=True)
class Admission:
    """Trusted, normalized facts that admit or revise one WorkItem (ADR 0162).

    ``issue`` keys the WorkItem and ``repository`` is the binding frozen on it
    (ADR 0197). ``code_host_installation_id`` is the GitHub installation that
    verified the work; other code hosts leave it None.
    """

    agent_id: uuid.UUID
    kind: str
    address: str
    reply_conversation_id: str
    issue: TrackerIssueRef
    repository: RepositoryRef
    code_host_installation_id: int | None
    objective: str
    requester: str
    request_id: uuid.UUID
    # An explicit base pin supplied by the caller.
    base: ResolvedBase | None = None
    # Where the request's status reply lands, and the feedback URL it answers.
    # None is the tracker issue; review feedback sets its pull request target.
    reply_target: ReplyTarget | None = None
    reply_url: str | None = None
    # The trigger label that admitted this run (#4361 decision 10), stored on
    # the WorkItem at admission and readmission. None for an admission no label
    # started (a revision, review feedback, the work-items API).
    trigger_label: str | None = None
    # Trusted internal admissions and verified GitHub label actors name owners.
    # Existing WorkItems keep their owner tuple (personal_execution).
    model_auth_mode: ModelAuthMode = "service"
    owner: OwnerContext | None = None
    requester_principal_id: uuid.UUID | None = None
    admission_signal: AdmissionSignal | None = None
    # Refuse a new WorkItem with ``env_model_credit`` while the agent's model
    # credit is known to be below the minimum (ADR 0204 decision 2.1, #4451).
    # Only a caller that tells the ticket and judges it again may set this.
    hold_on_low_credit: bool = False


@dataclass(frozen=True)
class DispatchConflict:
    code: RefusalCode | AdmissionRefusalCode
    work_item_id: uuid.UUID | None = None
    request_id: uuid.UUID | None = None
    status: str | None = None


@dataclass(frozen=True)
class AcquireGrant:
    generation: int
    work_item_id: uuid.UUID
    conversation_id: str
    wait_deadline: datetime
    repository_path: str
    context: FactoryContext
    # What the request runs, and the retained candidate a publication recovery
    # publishes (#5429), read from the request row.
    execution_kind: ExecutionKindName
    recovery_candidate_id: uuid.UUID | None
    # The resource gate a retry waits on, with the current limit of an API
    # owned dimension; None for an ungated request (#5427).
    resource_gate: dict[str, Any] | None
    # The predecessor's sandbox claim a fenced automatic successor must see
    # gone before it claims its own; None when no fence applies (#5427).
    predecessor_claim_name: str | None
    conflict_head_sha: str | None
    conflict_base_sha: str | None
    conflict_paths: tuple[str, ...] | None


class FactoryWake(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    kind: str
    address: str
    adapter: str | None
    conversation_id: str


class FactoryContext(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    agent_id: uuid.UUID
    tenant_id: uuid.UUID
    binding_id: uuid.UUID
    kind: str
    address: str
    adapter: str | None


@dataclass(frozen=True)
class RunningResult:
    lease_held_to_deadline: bool
    request_id: uuid.UUID
    work_item_id: uuid.UUID
    agent_id: uuid.UUID
    generation: int
    conversation_id: str
    wait_deadline: datetime
    repository_path: str
    runtime_epoch: int
    execution_deadline: datetime
    context: FactoryContext | None
    refusal: RefusalCode | None
    conflict_head_sha: str | None
    conflict_base_sha: str | None
    conflict_paths: tuple[str, ...] | None


@dataclass(frozen=True)
class DeferResult:
    dispatch_generation: int
    not_before: datetime | None
    terminal_cause: str | None = None


@dataclass(frozen=True)
class StartResult:
    runtime_epoch: int
    execution_deadline: datetime
    remaining_s: float
    heartbeat_interval_s: int


@dataclass(frozen=True)
class HeartbeatResult:
    status: str
    terminal_cause: str | None
    work_item_cancelled: bool


@dataclass(frozen=True)
class TerminationClaim:
    """The epoch and request version a termination record must present (#5377)."""

    runtime_epoch: int
    request_version: int


@dataclass(frozen=True)
class ClaimedDispatch:
    request_id: uuid.UUID
    epoch: int
    generation: int


@dataclass(frozen=True)
class RuntimeOwnerRow:
    request_id: uuid.UUID
    runtime_owner: str
    runtime_epoch: int


@dataclass(frozen=True)
class OwnerLostResult:
    status: str
    terminal_cause: str | None


@dataclass(frozen=True)
class TerminatePublish:
    request_id: uuid.UUID
    reply_kind: str
    reply_address: str
    reply_conversation_id: str
    requester: str | None
    reply_adapter: str | None


async def _refuse(
    session: AsyncSession,
    code: RefusalCode | AdmissionRefusalCode,
    *,
    work_item_id: uuid.UUID | None = None,
    request_id: uuid.UUID | None = None,
    status: str | None = None,
) -> DispatchConflict:
    result = DispatchConflict(
        code=code,
        work_item_id=work_item_id,
        request_id=request_id,
        status=status,
    )
    await session.commit()
    return result


def _facts_conversation(facts: Any, adapter: str | None) -> str:
    return route_thread_key(facts.kind, adapter, facts.address, facts.reply_conversation_id)


def _snapshot_values(facts: Any) -> dict[str, str | None]:
    # Only factory review feedback names a pull request reply target; every
    # other admission (an issue label or mention, the work-items API) answers
    # on the tracker issue.
    reply = reply_columns(getattr(facts, "reply_target", None), getattr(facts, "reply_url", None))
    return {
        "objective": facts.objective,
        "requester": facts.requester,
        "reply_kind": facts.kind,
        "reply_address": facts.address,
        "reply_conversation_id": facts.reply_conversation_id,
        **reply,
    }


ExecutionKindName = Literal["implementation", "publication_recovery"]


def _execution_kind(row: ExecutionRequest) -> ExecutionKindName:
    """The request's stored execution kind (the column CHECK admits two)."""

    kind = row.execution_kind
    assert kind in ("implementation", "publication_recovery"), kind
    return cast(ExecutionKindName, kind)


def _snapshot_matches(row: ExecutionRequest, facts: Any) -> bool:
    return all(getattr(row, column) == value for column, value in _snapshot_values(facts).items())


def work_item_matches(item: WorkItem, facts: Any, adapter: str | None) -> bool:
    return (
        item.agent_id == facts.agent_id
        and item.tracker_issue == facts.issue
        and lifecycle.same_repository(item.repository, facts.repository)
        and item.code_host_installation_id == facts.code_host_installation_id
        and route_thread_key_matches(
            facts.kind,
            adapter,
            facts.address,
            facts.reply_conversation_id,
            item.conversation_id,
        )
    )


async def _write_snapshot(
    session: AsyncSession, request_id: uuid.UUID, facts: Any
) -> ExecutionRequest | DispatchConflict:
    """Write the admission snapshot that makes a request dispatchable.

    ``claim_due`` skips a request whose objective is NULL, so a request is
    dispatched only once this statement has written its snapshot.
    """

    await session.execute(
        update(ExecutionRequest)
        .where(
            ExecutionRequest.id == request_id,
            ExecutionRequest.objective.is_(None),
        )
        .values(
            **_snapshot_values(facts),
            updated_at=func.clock_timestamp(),
        )
    )
    row = await reload_request(session, request_id)
    if not _snapshot_matches(row, facts):
        return await _refuse(session, "identity_mismatch", request_id=request_id)
    return row


async def _replay_existing(
    session: AsyncSession, request: ExecutionRequest, facts: Any, adapter: str | None
) -> WorkItemOutcome | DispatchConflict:
    work_item = await lock_work_item(session, request.work_item_id)
    if work_item is None:
        return await _refuse(session, "not_found", request_id=request.id)
    locked = await lock_request(session, work_item_id=work_item.id, request_id=request.id)
    if locked is None:
        return await _refuse(session, "not_found", work_item_id=work_item.id, request_id=request.id)
    if not work_item_matches(work_item, facts, adapter):
        return await _refuse(
            session,
            "identity_mismatch",
            work_item_id=work_item.id,
            request_id=locked.id,
        )
    refused = await existing_work_item_refusal(session, work_item, facts)
    if refused is not None:
        return await _refuse(session, refused.code, work_item_id=work_item.id, request_id=locked.id)
    if locked.objective is None:
        written = await _write_snapshot(session, locked.id, facts)
        if isinstance(written, DispatchConflict):
            return written
        locked = written
    elif not _snapshot_matches(locked, facts):
        return await _refuse(
            session,
            "identity_mismatch",
            work_item_id=work_item.id,
            request_id=locked.id,
        )
    return await outcome(session, work_item, locked, replayed=True)


async def _admission_refusal(session: AsyncSession, facts: Any) -> DispatchConflict | AgentChannel:
    """The binding that authorizes this admission, or the refusal.

    Every caller below reuses THIS binding for the rest of its own
    transaction rather than re-resolving `crud.channels.binding_for_route`: under
    Postgres's default READ COMMITTED isolation, a second read in the same
    transaction sees any rebind already committed since the first, so
    re-resolving could key the work item by a binding other than the one
    that just authorized it.
    """

    agent = await session.get(Agent, facts.agent_id)
    if agent is None:
        return await _refuse(session, "not_found")
    # `facts` (a GitHub event's admission facts) names no adapter -- there is
    # no such field on it -- so `adapter=None` is the whole request: the
    # default Slack identity or the agent's single route on a non-Slack pair
    # (ADR-0168 decision 3). Scoped to the agent, since another agent's route
    # on the pair is not this work item's; two of this agent's routes on one
    # pair are ambiguous, which admission refuses rather than picking one.
    try:
        binding = await crud_channels.binding_for_route(
            session, facts.kind, None, facts.address, agent_id=facts.agent_id, tenant_id=None
        )
    except crud_channels.AmbiguousRoute:
        logger.warning("work item admission for agent %s is ambiguous", facts.agent_id)
        binding = None
    if binding is None or binding.agent_id != facts.agent_id:
        return await _refuse(session, "binding_missing")
    if not repository_allowed(get_settings(), facts.repository):
        return await _refuse(session, "repository_not_allowed")
    objective = facts.objective
    requester = facts.requester
    if (
        not isinstance(objective, str)
        or not 1 <= len(objective) <= 65536
        or not objective.strip()
        or not isinstance(requester, str)
        or not requester.strip()
    ):
        return await _refuse(session, "identity_mismatch")
    return binding


async def admit(
    session: AsyncSession, facts: Any
) -> WorkItemOutcome | WorkItemConflict | DispatchConflict:
    resolved = await _admission_refusal(session, facts)
    if isinstance(resolved, DispatchConflict):
        return resolved
    existing = await session.scalar(
        select(ExecutionRequest).where(ExecutionRequest.id == facts.request_id)
    )
    if existing is not None:
        return await _replay_existing(session, existing, facts, resolved.adapter)
    return await _admit_new(session, facts, resolved.adapter)


async def admit_for_verified_owner(
    session: AsyncSession,
    facts: Admission,
    *,
    work_item_id: uuid.UUID,
    principal_id: uuid.UUID,
    admit: Callable[[AsyncSession, Admission], Awaitable[DispatchResult | DispatchConflict]],
) -> DispatchResult | DispatchConflict | ContextConflict:
    """Apply an explicit owner resume and its successor as one write."""

    work_item = await lock_work_item(session, work_item_id)
    if (
        work_item is None
        or work_item.agent_id != facts.agent_id
        or work_item.tracker_issue != facts.issue
        or work_item.model_auth_mode != "personal"
        or work_item.owner_principal_id != principal_id
        or (facts.owner is not None and work_item.tenant_id != facts.owner.tenant_id)
        or work_item.readmit_request_id == facts.request_id
        or await session.get(ExecutionRequest, facts.request_id) is not None
    ):
        return await admit(session, facts)

    async with session.begin_nested() as atomic:
        rebound = await revalidate_for_owner_admission(session, work_item)
        if isinstance(rebound, ContextConflict):
            return (
                ContextConflict("stale_version")
                if rebound.code == "generation_current"
                else rebound
            )
        if rebound is not None:
            if facts.owner is not None:
                facts = replace(
                    facts,
                    owner=replace(facts.owner, enrollment_generation=rebound.enrollment_generation),
                )
            # Lifecycle helpers commit intermediate steps. Their savepoints sit
            # inside the savepoint that contains the rebind.
            async with AsyncSession(
                bind=await session.connection(),
                join_transaction_mode="create_savepoint",
                expire_on_commit=False,
            ) as admission:
                result = await admit(admission, facts)
            if (
                not isinstance(result, WorkItemOutcome)
                or result.replayed
                or result.request is None
                or result.request.id != facts.request_id
            ):
                await atomic.rollback()
                if isinstance(result, WorkItemOutcome) and not result.replayed:
                    return DispatchConflict("active_request", work_item_id=work_item_id)
            return result

    return await admit(session, facts)


async def admit_revision(
    session: AsyncSession, facts: Any
) -> WorkItemOutcome | WorkItemConflict | DispatchConflict:
    """Accept a verified mention even while its WorkItem has a live run."""

    resolved = await _admission_refusal(session, facts)
    if isinstance(resolved, DispatchConflict):
        return resolved
    existing = await session.scalar(
        select(ExecutionRequest).where(ExecutionRequest.id == facts.request_id)
    )
    if existing is not None:
        return await _replay_existing(session, existing, facts, resolved.adapter)
    work_item = await session.scalar(
        select(WorkItem)
        .where(*lifecycle.for_tracker_issue(facts.issue))
        .with_for_update()
        .execution_options(populate_existing=True)
    )
    if work_item is None:
        return await _refuse(session, "not_found")
    if not work_item_matches(work_item, facts, resolved.adapter):
        return await _refuse(session, "identity_mismatch", work_item_id=work_item.id)
    refused = await existing_work_item_refusal(session, work_item, facts)
    if refused is not None:
        return await _refuse(session, refused.code, work_item_id=work_item.id)
    now = await database_now(session)
    requested = await lifecycle.create_revision_request(
        session,
        work_item_id=work_item.id,
        request_id=facts.request_id,
        wait_deadline=now + timedelta(seconds=get_settings().work_item_wait_budget_seconds),
        expected_work_item_version=work_item.version,
        snapshot=_snapshot_values(facts),
    )
    if isinstance(requested, WorkItemConflict):
        return requested
    assert requested.request is not None
    if requested.request.status == "queued":
        return requested
    written = await _write_snapshot(session, facts.request_id, facts)
    if isinstance(written, DispatchConflict):
        return written
    reloaded = await reload_work_item(session, work_item.id)
    return await outcome(session, reloaded, written, replayed=requested.replayed)


@dataclass(frozen=True)
class TicketRevision:
    """The snapshot of a revision that answers on the WorkItem's own ticket."""

    objective: str
    requester: str
    kind: str
    address: str
    reply_conversation_id: str


async def create_answer_request(
    session: AsyncSession,
    *,
    work_item: WorkItem,
    request_id: uuid.UUID,
    revision: TicketRevision,
) -> WorkItemOutcome | WorkItemConflict | DispatchConflict:
    """Create the implementation request an answer starts (#5786).

    ``work_item`` is the caller's locked row, so its version is the expected
    one. The request is created exactly as `admit_revision` creates a
    mention's: waiting when nothing is live on the WorkItem, else queued
    behind it. A waiting request gets its admission snapshot under the
    implementation contract, which makes it dispatchable. Commits like the
    lifecycle functions it calls.
    """

    now = await database_now(session)
    requested = await lifecycle.create_revision_request(
        session,
        work_item_id=work_item.id,
        request_id=request_id,
        wait_deadline=now + timedelta(seconds=get_settings().work_item_wait_budget_seconds),
        expected_work_item_version=work_item.version,
        snapshot=_snapshot_values(revision),
    )
    if isinstance(requested, WorkItemConflict):
        return requested
    assert requested.request is not None
    if requested.request.status == "queued":
        return requested
    written = await _write_snapshot(session, request_id, revision)
    if isinstance(written, DispatchConflict):
        return written
    reloaded = await reload_work_item(session, work_item.id)
    return await outcome(session, reloaded, written, replayed=requested.replayed)


async def readmit(
    session: AsyncSession, facts: Any
) -> WorkItemOutcome | WorkItemConflict | DispatchConflict:
    """Admit a label addition. On an existing WorkItem it starts a new run.

    When the WorkItem still has a running request, the outcome carries that
    request, not ``facts.request_id``: the new run starts once it has stopped.
    """

    resolved = await _admission_refusal(session, facts)
    if isinstance(resolved, DispatchConflict):
        return resolved
    existing = await session.scalar(
        select(ExecutionRequest).where(ExecutionRequest.id == facts.request_id)
    )
    if existing is not None:
        return await _replay_existing(session, existing, facts, resolved.adapter)
    work_item = await session.scalar(
        select(WorkItem).where(*lifecycle.for_tracker_issue(facts.issue))
    )
    if work_item is None:
        return await _admit_new(session, facts, resolved.adapter)
    if not work_item_matches(work_item, facts, resolved.adapter):
        return await _refuse(session, "identity_mismatch", work_item_id=work_item.id)
    refused = await existing_work_item_refusal(session, work_item, facts)
    if refused is not None:
        return await _refuse(session, refused.code, work_item_id=work_item.id)
    now = await database_now(session)
    readmitted = await lifecycle.readmit(
        session,
        work_item_id=work_item.id,
        request_id=facts.request_id,
        wait_deadline=now + timedelta(seconds=get_settings().work_item_wait_budget_seconds),
        objective=facts.objective,
        requester=facts.requester,
        base=getattr(facts, "base", None),
        trigger_label=facts.trigger_label,
        base_settle_until=(
            now + timedelta(seconds=get_settings().factory_base_label_settle_s)
            if facts.trigger_label
            else None
        ),
    )
    if isinstance(readmitted, WorkItemConflict):
        return readmitted
    assert readmitted.request is not None
    if readmitted.request.id != facts.request_id:
        return readmitted
    written = await _write_snapshot(session, facts.request_id, facts)
    if isinstance(written, DispatchConflict):
        return written
    reloaded = await reload_work_item(session, work_item.id)
    return await outcome(session, reloaded, written)


async def _admit_new(
    session: AsyncSession, facts: Any, adapter: str | None
) -> WorkItemOutcome | WorkItemConflict | DispatchConflict:
    async with session.begin_nested() as atomic:
        async with AsyncSession(
            bind=await session.connection(),
            join_transaction_mode="create_savepoint",
            expire_on_commit=False,
        ) as transaction:
            result = await _admit_new_transaction(transaction, facts, adapter)
        if not isinstance(result, WorkItemOutcome):
            await atomic.rollback()
    await session.commit()
    return result


async def _low_model_credit(session: AsyncSession, facts: Any) -> bool:
    """Whether this admission must wait for model credit (#4451).

    Only a current ``insufficient`` observation holds. A missing, expired or
    unreadable one, and a provider that reports no balance, admit as before.
    A personal run spends its owner's plan, not the observed credential.
    """

    if not getattr(facts, "hold_on_low_credit", False) or facts.model_auth_mode != "service":
        return False
    credit = await read_observation(
        session, kind="model_credit", agent_id=facts.agent_id, scope="", item=""
    )
    return credit.state == "insufficient"


async def _admit_new_transaction(
    session: AsyncSession, facts: Any, adapter: str | None
) -> WorkItemOutcome | WorkItemConflict | DispatchConflict:
    agent_locked = await session.scalar(
        select(Agent.id)
        .where(Agent.id == facts.agent_id)
        .with_for_update(read=True, key_share=True)
    )
    if agent_locked is None:
        return await _refuse(session, "not_found")
    # The owner is settled before any row is written, in the transaction that
    # inserts the WorkItem (#5376): a refusal leaves no WorkItem or request. An
    # existing WorkItem stays locked so it keeps the tuple it is compared to.
    existing = await session.scalar(
        select(WorkItem)
        .where(*lifecycle.for_tracker_issue(facts.issue))
        .with_for_update()
        .execution_options(populate_existing=True)
    )
    owner = (
        await existing_work_item_refusal(session, existing, facts)
        if existing is not None
        else await new_work_item_owner(session, facts)
    )
    if isinstance(owner, OwnerRefusal):
        return await _refuse(
            session, owner.code, work_item_id=existing.id if existing is not None else None
        )
    requester = getattr(facts, "requester_principal_id", None)
    team_id: uuid.UUID | None = None
    work_type_id: uuid.UUID | None = None
    work_type_source: Literal["admitted", "derived_backfill"] | None = None
    autonomy_level_at_intake: int | None = None
    if existing is None:
        if owner is not None and owner.is_personal:
            if requester is not None and requester != owner.owner_principal_id:
                return await _refuse(session, "requester_principal_invalid")
            requester = owner.owner_principal_id
        if requester is not None and not await requester_is_active(
            session, agent_id=facts.agent_id, principal_id=requester
        ):
            return await _refuse(session, "requester_principal_invalid")
        signal = getattr(facts, "admission_signal", None)
        if signal is None:
            return await _refuse(session, "trigger_unmatched")
        if await coworker_team_store.team_id_for_agent_in(session, facts.agent_id) is None:
            await coworker_team_store.ensure_default_team_in(session, facts.agent_id)
        decision = await coworker_policy.resolve_admission_in(session, facts.agent_id, signal)
        if isinstance(decision, coworker_policy.AdmissionRefused):
            refusal_code: AdmissionRefusalCode = (
                "trigger_unmatched" if decision.reason == "no_team" else decision.reason
            )
            return await _refuse(session, refusal_code)
        if await _low_model_credit(session, facts):
            return await _refuse(session, "env_model_credit")
        team_id = decision.team_id
        work_type_id = decision.work_type_id
        work_type_source = "admitted"
        autonomy_level_at_intake = int(decision.level)
    created = await lifecycle.create_or_get_work_item(
        session,
        issue=facts.issue,
        repository=facts.repository,
        code_host_installation_id=facts.code_host_installation_id,
        agent_id=facts.agent_id,
        conversation_id=_facts_conversation(facts, adapter),
        base=getattr(facts, "base", None),
        trigger_label=facts.trigger_label,
        owner=owner,
        requester_principal_id=requester,
        team_id=team_id,
        work_type_id=work_type_id,
        work_type_source=work_type_source,
        autonomy_level_at_intake=autonomy_level_at_intake,
    )
    if isinstance(created, WorkItemConflict):
        return created
    now = await database_now(session)
    wait_deadline = now + timedelta(seconds=get_settings().work_item_wait_budget_seconds)
    requested = await lifecycle.create_execution_request(
        session,
        work_item_id=created.work_item.id,
        request_id=facts.request_id,
        wait_deadline=wait_deadline,
        expected_work_item_version=created.work_item.version,
        base_settle_until=(
            now + timedelta(seconds=get_settings().factory_base_label_settle_s)
            if facts.trigger_label
            else None
        ),
    )
    if isinstance(requested, WorkItemConflict):
        if requested.code == "identity_mismatch":
            existing = await session.scalar(
                select(ExecutionRequest).where(ExecutionRequest.id == facts.request_id)
            )
            if existing is not None:
                return await _replay_existing(session, existing, facts, adapter)
        return requested
    assert requested.request is not None
    written = await _write_snapshot(session, requested.request.id, facts)
    if isinstance(written, DispatchConflict):
        return written
    work_item = await reload_work_item(session, created.work_item.id)
    return await outcome(session, work_item, written, replayed=requested.replayed)


async def claim_due(
    session: AsyncSession, owner: str, limit: int, lease_s: int
) -> list[ClaimedDispatch]:
    due = (
        select(ExecutionRequest.id)
        .where(
            ExecutionRequest.status == "waiting",
            ExecutionRequest.wait_deadline > func.clock_timestamp(),
            # A guarded request's own dispatch time; its dispatch_not_before
            # holds the waiting deadline so an older claim never matches it.
            # Spelled per column so each partial due index serves its rows.
            or_(
                and_(
                    ExecutionRequest.guarded_dispatch_not_before.is_(None),
                    ExecutionRequest.dispatch_not_before <= func.clock_timestamp(),
                ),
                ExecutionRequest.guarded_dispatch_not_before <= func.clock_timestamp(),
            ),
            # A successor blocked on a typed condition is never dispatched
            # (ADR 0269), except a resource gate, which is offered every probe
            # so the worker can check the current limit (#5427).
            or_(
                ExecutionRequest.blocked_on.is_(None),
                and_(
                    ExecutionRequest.resource_gate.is_not(None),
                    ExecutionRequest.blocked_on.in_(sorted(resource_gate.GATE_CONDITIONS)),
                ),
            ),
            ExecutionRequest.objective.is_not(None),
            ~exists().where(
                WorkItem.id == ExecutionRequest.work_item_id,
                WorkItem.readmit_request_id.is_not(None),
            ),
            ~exists().where(
                FactoryBaseTransition.work_item_id == ExecutionRequest.work_item_id,
                or_(
                    FactoryBaseTransition.phase.not_in(("applied", "conflict", "refused")),
                    and_(
                        FactoryBaseTransition.phase == "applied",
                        FactoryBaseTransition.outcome_ready_at.is_(None),
                    ),
                    and_(
                        FactoryBaseTransition.phase.in_(("conflict", "refused")),
                        FactoryBaseTransition.request_id == ExecutionRequest.id,
                    ),
                ),
            ),
            ExecutionRequest.published_generation.is_distinct_from(
                ExecutionRequest.dispatch_generation
            ),
            or_(
                ExecutionRequest.dispatch_lease_expires_at.is_(None),
                ExecutionRequest.dispatch_lease_expires_at <= func.clock_timestamp(),
            ),
        )
        .order_by(ExecutionRequest.dispatch_due)
        .limit(limit)
        .with_for_update(skip_locked=True)
    )
    rows = (
        await session.execute(
            update(ExecutionRequest)
            .where(ExecutionRequest.id.in_(due))
            .values(
                dispatch_owner=owner,
                dispatch_epoch=ExecutionRequest.dispatch_epoch + 1,
                dispatch_lease_expires_at=func.clock_timestamp() + timedelta(seconds=lease_s),
                updated_at=func.clock_timestamp(),
            )
            .returning(
                ExecutionRequest.id,
                ExecutionRequest.dispatch_epoch,
                ExecutionRequest.dispatch_generation,
            )
        )
    ).all()
    await session.commit()
    return [
        ClaimedDispatch(
            request_id=row.id, epoch=row.dispatch_epoch, generation=row.dispatch_generation
        )
        for row in rows
    ]


async def fence_published(
    session: AsyncSession, request_id: uuid.UUID, epoch: int, generation: int
) -> bool:
    changed_id = await session.scalar(
        update(ExecutionRequest)
        .where(
            ExecutionRequest.id == request_id,
            ExecutionRequest.dispatch_epoch == epoch,
            ExecutionRequest.dispatch_generation == generation,
            ExecutionRequest.status == "waiting",
        )
        .values(
            published_generation=generation,
            dispatch_owner=None,
            dispatch_lease_expires_at=None,
            updated_at=func.clock_timestamp(),
        )
        .returning(ExecutionRequest.id)
    )
    await session.commit()
    return changed_id is not None


def _generation_refusal(generation: int, dispatch_generation: int) -> RefusalCode:
    if generation < dispatch_generation:
        return "not_published"
    return "not_dispatchable"


async def _lock_pair(
    session: AsyncSession, request_id: uuid.UUID
) -> tuple[WorkItem, ExecutionRequest] | DispatchConflict:
    found = await session.scalar(select(ExecutionRequest).where(ExecutionRequest.id == request_id))
    if found is None:
        return await _refuse(session, "not_found", request_id=request_id)
    work_item = await lock_work_item(session, found.work_item_id)
    if work_item is None:
        return await _refuse(session, "not_found", request_id=request_id)
    request = await lock_request(session, work_item_id=work_item.id, request_id=request_id)
    if request is None:
        return await _refuse(session, "not_found", work_item_id=work_item.id, request_id=request_id)
    return work_item, request


async def _factory_wake_matches(
    session: AsyncSession, work_item: WorkItem, request: ExecutionRequest, wake: FactoryWake
) -> bool:
    adapter = await legacy_route_adapter_of(session, work_item.agent_id, work_item.conversation_id)
    return (
        wake.kind == request.reply_kind
        and wake.address == request.reply_address
        and wake.conversation_id == request.reply_conversation_id
        and route_identity(wake.kind, wake.adapter) == route_identity(wake.kind, adapter)
    )


def _factory_surface_matches(
    work_item: WorkItem, request: ExecutionRequest, binding: AgentChannel
) -> bool:
    if binding.kind not in surfaces.TRACKER_SURFACE_KINDS:
        return True
    registry = forges_registry(get_settings())
    issue, repository = work_item.tracker_issue, work_item.repository
    try:
        target = surfaces.resolve_surface(registry, binding.kind, binding.address)
        route = reply_route(registry, issue, repository.path)
    except (surfaces.SurfaceUnconfigured, NotFound):
        return False
    tracker = target.tracker
    if (
        tracker is None
        or tracker.kind != issue.kind
        or tracker.host != issue.host
        or not any(
            host.kind == repository.kind and host.host == repository.host
            for host in registry.config.code_hosts
        )
        or route != (request.reply_kind, request.reply_address, request.reply_conversation_id)
    ):
        return False
    if issue.kind in {types.GITHUB, types.GITLAB} and (
        repository.kind != issue.kind
        or repository.host != issue.host
        or repository.project_id != issue.scope_id
    ):
        return False
    if issue.kind != types.GITHUB:
        configured = binding_for_scope(registry, issue)
        if configured is None or configured.name != target.binding_name:
            return False
        policy = registry.binding_repository_policy(configured, repository)
        if policy is None or policy.project_id != repository.project_id:
            return False
    return True


async def _factory_context(
    session: AsyncSession, work_item: WorkItem, request: ExecutionRequest
) -> FactoryContext | RefusalCode:
    agent = await session.get(Agent, work_item.agent_id, populate_existing=True)
    if agent is None:
        return "factory_agent_missing"
    if (
        request.work_item_id != work_item.id
        or not request.reply_kind
        or not request.reply_address
        or not request.reply_conversation_id
    ):
        return "factory_surface_mismatch"
    adapter = await legacy_route_adapter_of(session, work_item.agent_id, work_item.conversation_id)
    if not route_thread_key_matches(
        request.reply_kind,
        adapter,
        request.reply_address,
        request.reply_conversation_id,
        work_item.conversation_id,
    ):
        return "factory_surface_mismatch"
    try:
        binding = await crud_channels.binding_for_route(
            session,
            request.reply_kind,
            adapter,
            request.reply_address,
            agent_id=work_item.agent_id,
            tenant_id=None,
        )
    except crud_channels.AmbiguousRoute:
        return "factory_binding_ambiguous"
    if binding is None:
        return "factory_binding_missing"
    if binding.agent_id != work_item.agent_id:
        return "factory_agent_mismatch"
    if binding.tenant_id != agent.tenant_id:
        return "factory_tenant_mismatch"
    if not _factory_surface_matches(work_item, request, binding):
        return "factory_surface_mismatch"
    return FactoryContext(
        agent_id=agent.id,
        tenant_id=agent.tenant_id,
        binding_id=binding.id,
        kind=binding.kind,
        address=binding.address,
        adapter=route_identity(binding.kind, binding.adapter),
    )


def _factory_context_change(
    current: FactoryContext, expected: FactoryContext
) -> RefusalCode | None:
    if current.agent_id != expected.agent_id:
        return "factory_agent_mismatch"
    if current.tenant_id != expected.tenant_id:
        return "factory_tenant_mismatch"
    if current != expected:
        return "factory_binding_changed"
    return None


async def _defer_factory_refusal(
    session: AsyncSession,
    work_item: WorkItem,
    request: ExecutionRequest,
    *,
    owner: str,
    generation: int,
    refusal: RefusalCode,
) -> DispatchConflict:
    work_item_id, request_id = work_item.id, request.id
    result = await _apply_deferral(
        session,
        work_item,
        request,
        owner=owner,
        generation=generation,
        reason=f"not_started:{refusal}",
        capacity=False,
        start_failure_detail=None,
        now=await database_now(session),
    )
    if isinstance(result, DispatchConflict):
        return result
    return DispatchConflict(
        code="factory_start_failed" if result.terminal_cause is not None else refusal,
        work_item_id=work_item_id,
        request_id=request_id,
    )


async def _unsettled_base_transition(
    session: AsyncSession,
    work_item: WorkItem,
    *,
    base_branch: str | None,
    base_commit: str | None,
) -> FactoryBaseTransition | None:
    from .models import ThreadPublicationLineage

    if work_item.publication_lineage_id is None:
        return None
    transition: FactoryBaseTransition | None = await session.scalar(
        select(FactoryBaseTransition)
        .join(
            ThreadPublicationLineage,
            ThreadPublicationLineage.id == FactoryBaseTransition.lineage_id,
        )
        .where(
            FactoryBaseTransition.work_item_id == work_item.id,
            FactoryBaseTransition.lineage_id == work_item.publication_lineage_id,
            FactoryBaseTransition.phase == "applied",
            FactoryBaseTransition.outcome_ready_at.is_not(None),
            FactoryBaseTransition.ci_settled_at.is_(None),
            FactoryBaseTransition.target_base_ref == base_branch,
            FactoryBaseTransition.target_base_sha == base_commit,
            ThreadPublicationLineage.head_sha == FactoryBaseTransition.verification_head_sha,
            ThreadPublicationLineage.base_ref == FactoryBaseTransition.target_base_ref,
            ThreadPublicationLineage.base_sha == FactoryBaseTransition.target_base_sha,
        )
        .order_by(FactoryBaseTransition.applied_at.desc())
        .limit(1)
        .with_for_update()
    )
    return transition


async def _check_acquirable(
    session: AsyncSession,
    work_item: WorkItem,
    request: ExecutionRequest,
    *,
    owner: str,
    generation: int,
    wake: FactoryWake,
) -> tuple[WorkItem, ExecutionRequest, datetime, datetime] | DispatchConflict:
    if work_item.cancelled_at is not None:
        return await _refuse(
            session,
            "work_item_cancelled",
            work_item_id=work_item.id,
            request_id=request.id,
        )
    if request.status != "waiting":
        return await _refuse(
            session,
            "factory_start_failed"
            if request.terminal_cause == "maintenance_refused"
            else "not_dispatchable",
            work_item_id=work_item.id,
            request_id=request.id,
            status=request.status,
        )
    deadline = request.wait_deadline
    if deadline is None:
        return await _refuse(
            session,
            "not_dispatchable",
            work_item_id=work_item.id,
            request_id=request.id,
            status=request.status,
        )
    if generation != request.dispatch_generation:
        return await _refuse(
            session,
            _generation_refusal(generation, request.dispatch_generation),
            work_item_id=work_item.id,
            request_id=request.id,
        )
    now = await database_now(session)
    if now >= deadline:
        return await _refuse(
            session,
            "waiting_deadline_elapsed",
            work_item_id=work_item.id,
            request_id=request.id,
        )
    held = (
        request.acquire_owner is not None
        and request.acquired_generation == generation
        and request.acquire_expires_at is not None
        and request.acquire_expires_at > now
    )
    if held and request.acquire_owner != owner:
        return await _refuse(
            session,
            "duplicate",
            work_item_id=work_item.id,
            request_id=request.id,
        )
    if not await _factory_wake_matches(session, work_item, request, wake):
        return await _refuse(
            session,
            "factory_wake_mismatch",
            work_item_id=work_item.id,
            request_id=request.id,
        )
    return work_item, request, deadline, now


async def _lock_acquirable(
    session: AsyncSession,
    request_id: uuid.UUID,
    *,
    owner: str,
    generation: int,
    wake: FactoryWake,
) -> tuple[WorkItem, ExecutionRequest, datetime, datetime] | DispatchConflict:
    locked = await _lock_pair(session, request_id)
    if isinstance(locked, DispatchConflict):
        return locked
    work_item, request = locked
    return await _check_acquirable(
        session, work_item, request, owner=owner, generation=generation, wake=wake
    )


async def _claim_acquire(
    session: AsyncSession,
    work_item: WorkItem,
    request: ExecutionRequest,
    *,
    owner: str,
    generation: int,
    now: datetime,
) -> DispatchConflict | None:
    lease = timedelta(seconds=get_settings().work_item_acquire_lease_seconds)
    changed_id = await session.scalar(
        update(ExecutionRequest)
        .where(
            ExecutionRequest.id == request.id,
            ExecutionRequest.status == "waiting",
            ExecutionRequest.dispatch_generation == generation,
        )
        .values(
            acquired_generation=generation,
            acquire_owner=owner,
            acquire_expires_at=now + lease,
            updated_at=func.clock_timestamp(),
        )
        .returning(ExecutionRequest.id)
    )
    if changed_id is None:
        return await _refuse(
            session,
            "not_dispatchable",
            work_item_id=work_item.id,
            request_id=request.id,
        )
    return None


async def _refuse_maintenance_acquire(
    session: AsyncSession,
    work_item: WorkItem,
    request: ExecutionRequest,
    *,
    reason: RefusalReason,
    owner: str,
    generation: int,
    now: datetime,
) -> DispatchConflict:
    work_item_id, request_id = work_item.id, request.id
    admission = (
        await session.scalars(
            select(FactoryMaintenanceAdmission).where(
                FactoryMaintenanceAdmission.repair_request_id == request_id
            )
        )
    ).one()
    retry_deadline = admission.admitted_at + MAINTENANCE_ACQUIRE_RETRY_WINDOW
    if reason in ("foreign_head", "evidence_unavailable") and now < retry_deadline:
        claimed = await _claim_acquire(
            session, work_item, request, owner=owner, generation=generation, now=now
        )
        if claimed is not None:
            return claimed
        await record_maintenance_event(session, admission, reason, repair_request_id=request_id)
        result = await _apply_deferral(
            session,
            work_item,
            request,
            owner=owner,
            generation=generation,
            reason=reason,
            capacity=False,
            start_failure_detail=None,
            now=now,
            retry_deadline=retry_deadline,
        )
        if isinstance(result, DispatchConflict):
            return result
        return DispatchConflict(
            code="not_dispatchable", work_item_id=work_item_id, request_id=request_id
        )

    changed = await session.scalar(
        update(ExecutionRequest)
        .where(
            ExecutionRequest.id == request_id,
            ExecutionRequest.version == request.version,
            ExecutionRequest.status == "waiting",
        )
        .values(
            status="failed",
            terminal_at=func.clock_timestamp(),
            terminal_cause="maintenance_refused",
            dispatch_owner=None,
            dispatch_lease_expires_at=None,
            acquired_generation=None,
            acquire_owner=None,
            acquire_expires_at=None,
            version=ExecutionRequest.version + 1,
            updated_at=func.clock_timestamp(),
        )
        .returning(ExecutionRequest.id)
    )
    if changed is None:
        return await _refuse(
            session, "not_dispatchable", work_item_id=work_item_id, request_id=request_id
        )
    await record_maintenance_event(session, admission, reason, repair_request_id=request_id)
    request = await reload_request(session, request_id)
    await lifecycle.settle_terminal(session, work_item, request, detail=reason)
    now = await database_now(session)
    await lifecycle.admit_next_revision(
        session,
        work_item_id=work_item_id,
        wait_deadline=now + timedelta(seconds=get_settings().work_item_wait_budget_seconds),
    )
    return DispatchConflict(
        code="factory_start_failed",
        work_item_id=work_item_id,
        request_id=request_id,
        status="failed",
    )


async def acquire(
    session: AsyncSession,
    request_id: uuid.UUID,
    *,
    owner: str,
    generation: int,
    wake: FactoryWake,
    context: FactoryContext | None,
    client: httpx.AsyncClient,
    input_sha256: str | None = None,
) -> AcquireGrant | DispatchConflict:
    from .factory_base_reconcile import resolve_for_acquire
    from .factory_maintenance_observer import repair_refusal

    request = await session.get(ExecutionRequest, request_id, populate_existing=True)
    if request is None:
        return await _refuse(session, "not_found", request_id=request_id)
    work_item = await session.get(WorkItem, request.work_item_id, populate_existing=True)
    if work_item is None:
        return await _refuse(session, "not_found", request_id=request_id)
    checked = await _check_acquirable(
        session, work_item, request, owner=owner, generation=generation, wake=wake
    )
    if isinstance(checked, DispatchConflict):
        return checked
    current = await _factory_context(session, work_item, request)
    refusal = (
        current
        if isinstance(current, str)
        else _factory_context_change(current, context) if context is not None else None
    )
    if refusal is not None:
        await session.commit()
        session.expire_all()
        locked = await _lock_acquirable(
            session, request_id, owner=owner, generation=generation, wake=wake
        )
        if isinstance(locked, DispatchConflict):
            return locked
        work_item, request, _, now = locked
        current = await _factory_context(session, work_item, request)
        refusal = (
            current
            if isinstance(current, str)
            else _factory_context_change(current, context) if context is not None else None
        )
        if refusal is not None:
            claimed = await _claim_acquire(
                session, work_item, request, owner=owner, generation=generation, now=now
            )
            if claimed is not None:
                return claimed
            return await _defer_factory_refusal(
                session, work_item, request, owner=owner, generation=generation, refusal=refusal
            )
    maintenance_refusal = await repair_refusal(session, request_id, get_settings(), client)
    await session.commit()
    session.expire_all()
    if maintenance_refusal is not None:
        locked = await _lock_acquirable(
            session, request_id, owner=owner, generation=generation, wake=wake
        )
        if isinstance(locked, DispatchConflict):
            return locked
        work_item, request, _, now = locked
        return await _refuse_maintenance_acquire(
            session,
            work_item,
            request,
            reason=maintenance_refusal,
            owner=owner,
            generation=generation,
            now=now,
        )
    ready = await resolve_for_acquire(
        session,
        request_id=request_id,
        owner=owner,
        generation=generation,
        settings=get_settings(),
        client=client,
    )
    if not ready:
        return await _refuse(session, "not_dispatchable", request_id=request_id)
    locked = await _lock_acquirable(
        session, request_id, owner=owner, generation=generation, wake=wake
    )
    if isinstance(locked, DispatchConflict):
        return locked
    work_item, request, deadline, now = locked
    already_acquired = request.acquired_generation == generation
    claimed = await _claim_acquire(
        session, work_item, request, owner=owner, generation=generation, now=now
    )
    if claimed is not None:
        return claimed
    current = await _factory_context(session, work_item, request)
    refusal = (
        current
        if isinstance(current, str)
        else _factory_context_change(current, context) if context is not None else None
    )
    if refusal is not None:
        return await _defer_factory_refusal(
            session, work_item, request, owner=owner, generation=generation, refusal=refusal
        )
    assert isinstance(current, FactoryContext)
    pending_pin = session.info.pop("factory_base_pin", None)
    try:
        conflict = await conflict_publication_authority(session, request)
    except ConflictPublicationSettled:
        await session.rollback()
        return await _refuse(session, "not_dispatchable", request_id=request_id)
    except ConflictAuthorityMismatch:
        return await _refuse_maintenance_acquire(
            session,
            work_item,
            request,
            reason="conflict_authority_mismatch",
            owner=owner,
            generation=generation,
            now=now,
        )
    if pending_pin is not None:
        from .factory_notices import mark_status_comment_stale
        from .models import ThreadPublicationLineage

        pin_item_id, pin_request_id, selected_base, settle_until, empty_lineage_id, base_commit = (
            pending_pin
        )
        if pin_item_id != work_item.id or pin_request_id != request.id:
            await session.rollback()
            return await _refuse(session, "not_dispatchable", request_id=request_id)
        transition = await _unsettled_base_transition(
            session,
            work_item,
            base_branch=selected_base.branch,
            base_commit=base_commit,
        )
        if transition is not None:
            prior = await session.get(ExecutionRequest, transition.ci_request_id)
            if (
                transition.ci_request_id != work_item.base_resolved_request_id
                or prior is None
                or prior.work_item_id != work_item.id
                or (
                    prior.id != request.id
                    and (
                        prior.sequence >= request.sequence
                        or prior.status not in ("completed", "failed", "expired", "cancelled")
                    )
                )
            ):
                return await _defer_factory_refusal(
                    session,
                    work_item,
                    request,
                    owner=owner,
                    generation=generation,
                    refusal="not_dispatchable",
                )
            if prior.id != request.id:
                transition.ci_request_id = request.id
                transition.ci_ready_at = None
                transition.version += 1
        if empty_lineage_id is not None:
            from .factory_base_reconcile import lineage_busy, lineage_empty

            lineage = await session.scalar(
                select(ThreadPublicationLineage)
                .where(ThreadPublicationLineage.id == empty_lineage_id)
                .with_for_update()
                .execution_options(populate_existing=True)
            )
            if (
                work_item.publication_lineage_id != empty_lineage_id
                or lineage is None
                or not lineage_empty(lineage)
                or await lineage_busy(session, empty_lineage_id)
            ):
                await session.rollback()
                return await _refuse(session, "not_dispatchable", request_id=request_id)
            lineage.base_ref, lineage.base_sha = selected_base.branch, selected_base.commit
            lineage.version += 1
        request.base_settle_until = settle_until
        work_item.base_branch, work_item.base_source, work_item.base_commit = (
            selected_base.branch,
            selected_base.source,
            base_commit,
        )
        work_item.base_resolved_request_id = request.id
        work_item.base_label_ignored = None
        work_item.base_selection_fingerprint = None
        work_item.base_requested_branch, work_item.base_requested_source = None, None
        work_item.version += 1
        await mark_status_comment_stale(session, work_item.id)
    else:
        transition = await _unsettled_base_transition(
            session,
            work_item,
            base_branch=work_item.base_branch,
            base_commit=work_item.base_commit,
        )
        if transition is not None and (
            transition.ci_request_id != request.id
            or work_item.base_resolved_request_id != request.id
        ):
            return await _defer_factory_refusal(
                session,
                work_item,
                request,
                owner=owner,
                generation=generation,
                refusal="not_dispatchable",
            )
    if await factory_steering_execution.requires_redispatch(
        session,
        work_item,
        request,
        already_acquired=already_acquired,
        generation=generation,
        digest=input_sha256,
        now=now,
        deadline=deadline,
        backoff_seconds=get_settings().work_item_backoff_base_seconds,
    ):
        return await _refuse(
            session, "not_published", work_item_id=work_item.id, request_id=request_id
        )
    gate = (
        None
        if request.resource_gate is None
        else resource_gate.grant_view(
            request.resource_gate,
            history_capacity_bytes=get_settings().transcript_max_thread_bytes,
            # Exactly the value a start now would set its deadline from.
            execution_seconds=await lifecycle.execution_deadline_seconds(
                session, work_item.agent_id
            ),
        )
    )
    grant = AcquireGrant(
        generation=generation,
        work_item_id=work_item.id,
        conversation_id=work_item.conversation_id,
        wait_deadline=deadline,
        repository_path=work_item.repository_path,
        context=current,
        execution_kind=_execution_kind(request),
        recovery_candidate_id=request.recovery_candidate_id,
        resource_gate=gate,
        predecessor_claim_name=await _fenced_predecessor_claim(session, request),
        conflict_head_sha=conflict.head_sha if conflict else None,
        conflict_base_sha=conflict.base_sha if conflict else None,
        conflict_paths=conflict.conflict_paths if conflict else None,
    )
    await session.commit()
    return grant


async def _fenced_predecessor_claim(session: AsyncSession, request: ExecutionRequest) -> str | None:
    """The predecessor claim a resource or node disruption successor fences on.

    The failed attempt's pod and runner must be confirmed absent before the
    new attempt claims a sandbox (#5427), so the grant names the claim the
    predecessor recorded at its start.
    """

    if request.retry_of_request_id is None:
        return None
    predecessor = await session.get(ExecutionRequest, request.retry_of_request_id)
    if predecessor is None:
        return None
    if (
        request.resource_gate is None
        and predecessor.terminal_cause not in resource_gate.FENCED_PREDECESSOR_CAUSES
    ):
        return None
    return predecessor.runtime_claim_name


def _backoff_seconds(settings: Settings, count: int) -> int:
    return min(
        settings.work_item_backoff_base_seconds * int(2**count),
        settings.work_item_backoff_max_seconds,
    )


async def defer(
    session: AsyncSession,
    request_id: uuid.UUID,
    *,
    owner: str,
    generation: int,
    reason: str,
    capacity: bool,
    start_failure_detail: str | None,
) -> DeferResult | DispatchConflict:
    counts_as_start = not capacity and reason.startswith(START_DEFERRAL_REASON_PREFIX)
    if not counts_as_start:
        # Capacity defers and other waits never settle the request, so the
        # request lock alone suffices.
        request = await lock_request_by_id(session, request_id)
        if request is None:
            return await _refuse(session, "not_found", request_id=request_id)
        work_item = None
    else:
        # A start deferral may settle the request, so it takes the locks in
        # the order every settling path does: work item, then request.
        locked = await _lock_pair(session, request_id)
        if isinstance(locked, DispatchConflict):
            return locked
        work_item, request = locked
    if request.status != "waiting":
        return await _refuse(
            session,
            "not_dispatchable",
            request_id=request.id,
            status=request.status,
        )
    if generation != request.dispatch_generation:
        return await _refuse(
            session,
            _generation_refusal(generation, request.dispatch_generation),
            request_id=request.id,
        )
    now = await database_now(session)
    if (
        request.acquire_owner != owner
        or request.acquired_generation != generation
        or request.acquire_expires_at is None
        or request.acquire_expires_at <= now
    ):
        return await _refuse(session, "not_dispatchable", request_id=request.id)
    if reason == RESOURCE_GATE_UNMET and (capacity or request.resource_gate is None):
        # Only a gated retry may wait on its gate; anything else would be an
        # uncounted wait a worker could hold a request in forever.
        return await _refuse(session, "not_dispatchable", request_id=request.id)
    if reason == PREDECESSOR_RUNTIME_PRESENT and (capacity or request.retry_of_request_id is None):
        # Only an automatic successor has a predecessor to fence on.
        return await _refuse(session, "not_dispatchable", request_id=request.id)
    return await _apply_deferral(
        session,
        work_item,
        request,
        owner=owner,
        generation=generation,
        reason=reason,
        capacity=capacity,
        start_failure_detail=start_failure_detail,
        now=now,
    )


async def _answer_on_terminal_lineage(
    session: AsyncSession, work_item: WorkItem, request: ExecutionRequest
) -> bool:
    """Whether ``request`` was started by an answer (#5786 decision 5) on a
    WorkItem whose pull request is merged or closed.

    Such a request can never start: the worker refuses a turn on a terminal
    pull request before any sandbox starts (one ticket ADR, decision 10).
    """

    from . import factory_questions
    from .models import ThreadPublicationLineage

    if work_item.publication_lineage_id is None:
        return False
    lineage_status = await session.scalar(
        select(ThreadPublicationLineage.status).where(
            ThreadPublicationLineage.id == work_item.publication_lineage_id
        )
    )
    if lineage_status in (None, "open"):
        return False
    return await factory_questions.answer_started(session, work_item.id, request.id)


async def _end_answer_on_terminal_lineage(
    session: AsyncSession,
    work_item: WorkItem,
    request: ExecutionRequest,
    *,
    owner: str,
    generation: int,
    reason: str,
    now: datetime,
) -> DeferResult | DispatchConflict:
    """End an answer's request whose pull request merged or closed before it
    started (#5786) at its first start deferral, instead of retrying a start
    the worker always refuses until the start limit fails it.

    The request fails ``start_failed`` (the one ending an unstarted waiting
    request has) with a sentence that says why. Its settlement clears the
    question round and posts the request's status comment, and the state
    label that asked for an answer is replaced.
    """

    changed_id = await session.scalar(
        update(ExecutionRequest)
        .where(
            ExecutionRequest.id == request.id,
            ExecutionRequest.status == "waiting",
            ExecutionRequest.acquire_owner == owner,
            ExecutionRequest.acquired_generation == generation,
        )
        .values(
            status="failed",
            terminal_at=now,
            terminal_cause="start_failed",
            dispatch_generation=ExecutionRequest.dispatch_generation + 1,
            acquired_generation=None,
            acquire_owner=None,
            acquire_expires_at=None,
            last_deferral_reason=reason,
            last_start_failure_detail=ANSWER_PULL_REQUEST_ENDED_SENTENCE,
            version=ExecutionRequest.version + 1,
            updated_at=func.clock_timestamp(),
        )
        .returning(ExecutionRequest.id)
    )
    if changed_id is None:
        return await _refuse(session, "not_dispatchable", request_id=request.id)
    request = await reload_request(session, request.id)
    await lifecycle.settle_terminal(
        session, work_item, request, detail=ANSWER_PULL_REQUEST_ENDED_SENTENCE
    )
    result = DeferResult(
        dispatch_generation=request.dispatch_generation,
        not_before=None,
        terminal_cause="start_failed",
    )
    await session.commit()
    logger.info(
        "work item request %s ended start_failed: its pull request is no longer open",
        request.id,
    )
    return result


async def _apply_deferral(
    session: AsyncSession,
    work_item: WorkItem | None,
    request: ExecutionRequest,
    *,
    owner: str,
    generation: int,
    reason: str,
    capacity: bool,
    start_failure_detail: str | None,
    now: datetime,
    retry_deadline: datetime | None = None,
) -> DeferResult | DispatchConflict:
    counts_as_start = not capacity and reason.startswith(START_DEFERRAL_REASON_PREFIX)
    if (
        counts_as_start
        and work_item is not None
        and await _answer_on_terminal_lineage(session, work_item, request)
    ):
        return await _end_answer_on_terminal_lineage(
            session, work_item, request, owner=owner, generation=generation, reason=reason, now=now
        )
    settings = get_settings()
    # Failed starts and structural workspace timeout waits retain supplied diagnostics.
    detail = (
        _start_failure_detail(start_failure_detail)
        if counts_as_start or (not capacity and reason == "workspace_timeout")
        else None
    )
    values: dict[str, Any] = {}
    if capacity:
        delay = _backoff_seconds(settings, request.capacity_deferrals)
        values["capacity_deferrals"] = ExecutionRequest.capacity_deferrals + 1
    elif reason in (RESOURCE_GATE_UNMET, PREDECESSOR_RUNTIME_PRESENT):
        delay = settings.work_item_resource_gate_probe_seconds
    elif not counts_as_start:
        delay = settings.work_item_backoff_base_seconds
    else:
        delay = _backoff_seconds(settings, request.start_deferrals)
        values["start_deferrals"] = ExecutionRequest.start_deferrals + 1
    if detail is not None:
        values["last_start_failure_detail"] = detail
    fails_start = (
        counts_as_start and request.start_deferrals + 1 >= settings.work_item_start_deferral_limit
    )
    if fails_start:
        # #4170: the sandbox never started within the limit, so the request
        # ends here. dispatch_not_before is left untouched.
        values.update(
            status="failed",
            terminal_at=now,
            terminal_cause="start_failed",
            version=ExecutionRequest.version + 1,
        )
    else:
        not_before = now + timedelta(seconds=delay)
        if retry_deadline is not None:
            not_before = min(not_before, retry_deadline)
            values.update(dispatch_owner=None, dispatch_lease_expires_at=None)
        values["dispatch_not_before"] = not_before
    changed_id = await session.scalar(
        update(ExecutionRequest)
        .where(
            ExecutionRequest.id == request.id,
            ExecutionRequest.status == "waiting",
            ExecutionRequest.acquire_owner == owner,
            ExecutionRequest.acquired_generation == generation,
        )
        .values(
            dispatch_generation=ExecutionRequest.dispatch_generation + 1,
            acquired_generation=None,
            acquire_owner=None,
            acquire_expires_at=None,
            last_deferral_reason=reason,
            updated_at=func.clock_timestamp(),
            **values,
        )
        .returning(ExecutionRequest.id)
    )
    if changed_id is None:
        return await _refuse(session, "not_dispatchable", request_id=request.id)
    request = await reload_request(session, request.id)
    if not fails_start:
        result = DeferResult(
            dispatch_generation=request.dispatch_generation,
            not_before=request.dispatch_due,
        )
        await session.commit()
        return result
    assert work_item is not None
    attempts = request.start_deferrals
    await lifecycle.settle_terminal(
        session,
        work_item,
        request,
        detail=start_failed_sentence(attempts, reason),
    )
    result = DeferResult(
        dispatch_generation=request.dispatch_generation,
        not_before=None,
        terminal_cause="start_failed",
    )
    await session.commit()
    logger.warning(
        "work item request %s failed to start after %d start deferrals; last reason %s",
        changed_id,
        attempts,
        reason,
    )
    return result


async def start(
    session: AsyncSession,
    request_id: uuid.UUID,
    *,
    owner: str,
    generation: int,
    claim_name: str,
    sandbox_name: str,
    context: FactoryContext,
    delivered_limits: Mapping[str, Any],
    input_sha256: str | None = None,
) -> StartResult | DispatchConflict:
    locked = await _lock_pair(session, request_id)
    if isinstance(locked, DispatchConflict):
        return locked
    work_item, request = locked
    if request.terminal_cause == "maintenance_refused":
        return await _refuse(
            session, "factory_start_failed", work_item_id=work_item.id, request_id=request.id
        )
    now = await database_now(session)
    if (
        request.dispatch_generation != generation
        or request.acquire_owner != owner
        or request.acquired_generation != generation
        or request.acquire_expires_at is None
        or request.acquire_expires_at <= now
    ):
        return await _refuse(
            session,
            "not_dispatchable",
            work_item_id=work_item.id,
            request_id=request.id,
        )
    if work_item.cancelled_at is not None:
        return await _refuse(
            session, "work_item_cancelled", work_item_id=work_item.id, request_id=request.id
        )
    if request.status != "waiting" or request.wait_deadline is None:
        return await _refuse(
            session, "not_dispatchable", work_item_id=work_item.id, request_id=request.id
        )
    if now >= request.wait_deadline:
        return await _refuse(
            session, "waiting_deadline_elapsed", work_item_id=work_item.id, request_id=request.id
        )
    if request.base_settle_until is not None and work_item.base_resolved_request_id != request.id:
        return await _refuse(
            session, "not_dispatchable", work_item_id=work_item.id, request_id=request.id
        )
    current = await _factory_context(session, work_item, request)
    refusal = current if isinstance(current, str) else _factory_context_change(current, context)
    if refusal is not None:
        return await _defer_factory_refusal(
            session, work_item, request, owner=owner, generation=generation, refusal=refusal
        )
    enrollment_refusal = await _personal_enrollment_refusal(session, request)
    if enrollment_refusal is not None:
        # #5378: the request stays waiting with its acquire held, so the worker
        # releases the claim it made and defers; revalidation can rebind it.
        return await _refuse(
            session, enrollment_refusal, work_item_id=work_item.id, request_id=request.id
        )
    settings = get_settings()
    ttl = timedelta(seconds=settings.work_item_runtime_ttl_seconds)
    objective, entries = await factory_steering_execution.selected_input(session, request)
    if entries and (
        objective is None
        or any(
            entry.state == "refused" and entry.execution_request_id == request.id
            for entry in entries
        )
        or factory_steering_ledger.digest(objective) != input_sha256
    ):
        return await _refuse(
            session, "not_dispatchable", work_item_id=work_item.id, request_id=request_id
        )
    # Lifecycle commits its transition. Keep that commit inside the transaction
    # recording the first consuming start for a guided request.
    transaction = (
        AsyncSession(
            bind=await session.connection(),
            join_transaction_mode="create_savepoint",
            expire_on_commit=False,
        )
        if entries
        else nullcontext(session)
    )
    async with transaction as starting:
        result = await start_execution_where(
            starting,
            work_item_id=work_item.id,
            request_id=request.id,
            expected_work_item_version=work_item.version,
            expected_request_version=request.version,
            extra_where=(
                ExecutionRequest.dispatch_generation == generation,
                ExecutionRequest.acquire_owner == owner,
                ExecutionRequest.acquired_generation == generation,
                ExecutionRequest.acquire_expires_at > func.clock_timestamp(),
            ),
            extra_values={
                "execution_attempts": 1,
                "runtime_owner": owner,
                "runtime_epoch": ExecutionRequest.runtime_epoch + 1,
                "runtime_heartbeat_expires_at": func.clock_timestamp() + ttl,
                "runtime_claim_name": claim_name,
                "runtime_sandbox_name": sandbox_name,
                "acquired_generation": None,
                "acquire_owner": None,
                "acquire_expires_at": None,
            },
            delivered_limits=delivered_limits,
        )
    if entries:
        if isinstance(result, WorkItemOutcome):
            await factory_steering_ledger.apply(
                session,
                request,
                [entry.steering_id for entry in entries if entry.state == "queued"],
            )
        await session.commit()
    if isinstance(result, WorkItemConflict):
        mapped = _map_start_conflict(result)
        return DispatchConflict(
            code=mapped,
            work_item_id=result.work_item_id,
            request_id=result.request_id,
        )
    assert result.request is not None
    row = await reload_request(session, result.request.id)
    assert row.execution_deadline is not None
    remaining = (row.execution_deadline - await database_now(session)).total_seconds()
    return StartResult(
        runtime_epoch=row.runtime_epoch,
        execution_deadline=row.execution_deadline,
        remaining_s=max(0.0, remaining),
        heartbeat_interval_s=settings.work_item_runtime_ttl_seconds // 3,
    )


async def _personal_enrollment_refusal(
    session: AsyncSession, request: ExecutionRequest
) -> Literal["enrollment_inactive", "enrollment_generation_mismatch"] | None:
    """Whether a personal request's owner is still enrolled at its generation (#5378).

    Read ``FOR SHARE`` after the WorkItem and request locks, the order an
    enrollment publish takes, so a disconnect or replacement cannot commit
    between this check and the start below. A service request passes.
    """

    if request.model_auth_mode != "personal":
        return None
    enrollment = (
        await session.execute(
            select(PersonalClaudeEnrollment.generation, PersonalClaudeEnrollment.active)
            .where(
                PersonalClaudeEnrollment.tenant_id == request.tenant_id,
                PersonalClaudeEnrollment.principal_id == request.owner_principal_id,
            )
            .with_for_update(read=True)
        )
    ).one_or_none()
    if enrollment is None or not enrollment.active:
        return "enrollment_inactive"
    if enrollment.generation != request.enrollment_generation:
        return "enrollment_generation_mismatch"
    return None


def _map_start_conflict(result: WorkItemConflict) -> RefusalCode:
    if result.code in {
        "not_found",
        "work_item_cancelled",
        "waiting_deadline_elapsed",
        # #5378: the worker keeps a personal request waiting on these.
        "enrollment_inactive",
        "enrollment_generation_mismatch",
        # #5427: the request stays waiting with its acquire held, so the worker
        # releases its claim and defers ``resource_gate_unmet``.
        "resource_gate_unmet",
    }:
        return cast(RefusalCode, result.code)
    return "not_dispatchable"


async def heartbeat(
    session: AsyncSession, request_id: uuid.UUID, *, runtime_epoch: int
) -> HeartbeatResult | DispatchConflict:
    request = await lock_request_by_id(session, request_id)
    if request is None:
        return await _refuse(session, "not_found", request_id=request_id)
    if request.status not in {"running", "cancellation_requested"}:
        return await _refuse(
            session,
            "stale_owner",
            request_id=request.id,
            status=request.status,
        )
    if request.runtime_epoch != runtime_epoch:
        return await _refuse(
            session,
            "stale_owner",
            request_id=request.id,
            status=request.status,
        )
    now = await database_now(session)
    late = (
        request.runtime_heartbeat_expires_at is not None
        and now >= request.runtime_heartbeat_expires_at
    )
    past_deadline = request.execution_deadline is not None and now >= request.execution_deadline
    # The matching epoch still owns a running request, so a late heartbeat
    # can renew its lease before the execution deadline.
    if late and (request.status != "running" or past_deadline):
        return await _refuse(
            session,
            "stale_owner",
            request_id=request.id,
            status=request.status,
        )
    settings = get_settings()
    if request.status == "running":
        await session.execute(
            update(ExecutionRequest)
            .where(
                ExecutionRequest.id == request.id,
                ExecutionRequest.runtime_epoch == runtime_epoch,
                ExecutionRequest.status == "running",
            )
            .values(
                runtime_heartbeat_expires_at=func.clock_timestamp()
                + timedelta(seconds=settings.work_item_runtime_ttl_seconds),
                updated_at=func.clock_timestamp(),
            )
        )
        request = await reload_request(session, request.id)
    work_item = await session.scalar(select(WorkItem).where(WorkItem.id == request.work_item_id))
    cancelled = work_item is not None and work_item.cancelled_at is not None
    result = HeartbeatResult(
        status=request.status,
        terminal_cause=request.terminal_cause,
        work_item_cancelled=cancelled,
    )
    await session.commit()
    return result


async def hold_for_approval(
    session: AsyncSession, request_id: uuid.UUID, *, runtime_epoch: int
) -> HeartbeatResult | DispatchConflict:
    """Keep a suspended approval inside the request's execution deadline.

    The worker stops refreshing the short runtime lease when the turn suspends.
    This sets that lease to the execution deadline. It does not finish the request.
    """

    request = await lock_request_by_id(session, request_id)
    if request is None:
        return await _refuse(session, "not_found", request_id=request_id)
    if request.status != "running" or request.runtime_epoch != runtime_epoch:
        return await _refuse(
            session,
            "stale_owner",
            request_id=request.id,
            status=request.status,
        )
    now = await database_now(session)
    if request.execution_deadline is None or now >= request.execution_deadline:
        return await _refuse(
            session,
            "not_running",
            request_id=request.id,
            status=request.status,
        )
    changed_id = await session.scalar(
        update(ExecutionRequest)
        .where(
            ExecutionRequest.id == request.id,
            ExecutionRequest.status == "running",
            ExecutionRequest.runtime_epoch == runtime_epoch,
            ExecutionRequest.execution_deadline > func.clock_timestamp(),
        )
        .values(
            runtime_heartbeat_expires_at=ExecutionRequest.execution_deadline,
            updated_at=func.clock_timestamp(),
        )
        .returning(ExecutionRequest.id)
    )
    if changed_id is None:
        return await _refuse(
            session,
            "stale_owner",
            request_id=request.id,
            status=request.status,
        )
    request = await reload_request(session, request.id)
    work_item = await session.scalar(select(WorkItem).where(WorkItem.id == request.work_item_id))
    result = HeartbeatResult(
        status=request.status,
        terminal_cause=request.terminal_cause,
        work_item_cancelled=work_item is not None and work_item.cancelled_at is not None,
    )
    await session.commit()
    return result


def _not_approval_hold() -> ColumnElement[bool]:
    # hold_for_approval parks the lease at exactly the execution deadline. A
    # hold protects the request only while that deadline is still in the
    # future; once it passes, the run is reclaimable as an orphan (#3564).
    return or_(
        ExecutionRequest.runtime_heartbeat_expires_at.is_distinct_from(
            ExecutionRequest.execution_deadline
        ),
        ExecutionRequest.execution_deadline <= func.clock_timestamp(),
    )


def _not_awaiting_publication() -> ColumnElement[bool]:
    return lifecycle.not_awaiting_publication()


async def list_runtime_owners(
    session: AsyncSession, *, limit: int, after: uuid.UUID | None = None
) -> list[RuntimeOwnerRow]:
    """Running requests with a live runtime owner, unexpired approval holds excluded.

    Ordered by id so a caller pages with `after` set to the last id it saw.
    """

    rows = (
        await session.execute(
            select(
                ExecutionRequest.id,
                ExecutionRequest.runtime_owner,
                ExecutionRequest.runtime_epoch,
            )
            .where(
                ExecutionRequest.status == "running",
                ExecutionRequest.runtime_owner.is_not(None),
                _not_approval_hold(),
                _not_awaiting_publication(),
                *(() if after is None else (ExecutionRequest.id > after,)),
            )
            .order_by(ExecutionRequest.id)
            .limit(limit)
        )
    ).all()
    await session.commit()
    return [
        RuntimeOwnerRow(
            request_id=row.id,
            runtime_owner=row.runtime_owner,
            runtime_epoch=row.runtime_epoch,
        )
        for row in rows
        if row.runtime_owner is not None
    ]


async def declare_owner_lost(
    session: AsyncSession,
    request_id: uuid.UUID,
    *,
    owner: str,
    runtime_epoch: int,
) -> OwnerLostResult | DispatchConflict:
    """A worker proved ``owner`` dead; hand the run to the terminate chain.

    The runtime lease expires now so any worker can claim the termination.
    """

    locked = await _lock_pair(session, request_id)
    if isinstance(locked, DispatchConflict):
        return locked
    work_item, request = locked
    if work_item.cancelled_at is not None:
        return await _refuse(
            session,
            "work_item_cancelled",
            work_item_id=work_item.id,
            request_id=request.id,
            status=request.status,
        )
    now = await database_now(session)
    held = (
        request.runtime_heartbeat_expires_at is not None
        and request.runtime_heartbeat_expires_at == request.execution_deadline
        and now < request.execution_deadline
    )
    awaiting_publication = await session.scalar(
        select(~lifecycle.not_awaiting_publication()).where(ExecutionRequest.id == request.id)
    )
    if (
        request.status != "running"
        or request.runtime_owner != owner
        or request.runtime_epoch != runtime_epoch
        or held
        or awaiting_publication
    ):
        return await _refuse(
            session,
            "stale_owner",
            work_item_id=work_item.id,
            request_id=request.id,
            status=request.status,
        )
    changed_id = await session.scalar(
        update(ExecutionRequest)
        .where(
            ExecutionRequest.id == request.id,
            ExecutionRequest.status == "running",
            ExecutionRequest.runtime_owner == owner,
            ExecutionRequest.runtime_epoch == runtime_epoch,
            _not_approval_hold(),
            _not_awaiting_publication(),
        )
        .values(
            status="cancellation_requested",
            terminal_cause="owner_lost",
            cancellation_requested_at=func.clock_timestamp(),
            runtime_heartbeat_expires_at=func.clock_timestamp(),
            version=ExecutionRequest.version + 1,
            updated_at=func.clock_timestamp(),
        )
        .returning(ExecutionRequest.id)
    )
    if changed_id is None:
        return await _refuse(
            session,
            "stale_owner",
            work_item_id=work_item.id,
            request_id=request.id,
            status=request.status,
        )
    request = await reload_request(session, request.id)
    result = OwnerLostResult(status=request.status, terminal_cause=request.terminal_cause)
    await session.commit()
    return result


def _map_finish_conflict(result: WorkItemConflict, request: ExecutionRequest | None) -> RefusalCode:
    if result.code == "not_found":
        return "not_found"
    if result.code == "work_item_cancelled":
        return "work_item_cancelled"
    if result.code == "stale_version":
        return "stale_owner"
    if result.code == "publication_pending":
        return "publication_pending"
    if result.code == "termination_observation_required":
        return "termination_observation_required"
    if request is not None and request.status == "cancellation_requested":
        if request.terminal_cause in ("issue_cancelled", "issue_deleted"):
            return "work_item_cancelled"
        return "not_running"
    return "not_running"


async def finish(
    session: AsyncSession,
    request_id: uuid.UUID,
    *,
    runtime_epoch: int,
    outcome: Literal["completed", "failed"],
    cause: str,
    detail: str | None,
    ci_fix_round: int | None,
    retry_safety: RetrySafety | None,
    retry_condition: RetryConditionFact | None,
    exhausted_volume: str | None,
) -> WorkItemOutcome | DispatchConflict:
    locked = await _lock_pair(session, request_id)
    if isinstance(locked, DispatchConflict):
        return locked
    work_item, request = locked
    if request.runtime_epoch != runtime_epoch:
        return await _refuse(
            session,
            "stale_owner",
            work_item_id=work_item.id,
            request_id=request.id,
            status=request.status,
        )
    now = await database_now(session)
    if (
        request.runtime_heartbeat_expires_at is not None
        and now >= request.runtime_heartbeat_expires_at
    ):
        return await _refuse(
            session,
            "stale_owner",
            work_item_id=work_item.id,
            request_id=request.id,
            status=request.status,
        )
    result = await terminalize_execution(
        session,
        work_item_id=work_item.id,
        request_id=request.id,
        expected_work_item_version=work_item.version,
        expected_request_version=request.version,
        status=outcome,
        cause=cause,
        detail=detail,
        ci_fix_round=ci_fix_round,
        extra_where=(ExecutionRequest.runtime_epoch == runtime_epoch,),
        retry_safety=retry_safety,
        retry_condition=retry_condition,
        exhausted_volume=exhausted_volume,
        finisher="worker",
    )
    if isinstance(result, WorkItemConflict):
        # The conflict path commits and expires this row.
        await session.refresh(request)
        return DispatchConflict(
            code=_map_finish_conflict(result, request),
            work_item_id=result.work_item_id,
            request_id=result.request_id,
            status=request.status,
        )
    return result


_ACTIVE_STATUSES = ("waiting", "running", "cancellation_requested")


def _unconfirmed_settle_teardown() -> ColumnElement[bool]:
    """A force-settled cancellation whose sandbox teardown is still owed.

    Teardown is thread-scoped, so a newer relabeled request on the same work
    item owns the sandbox while it is active. Such a row is left flagged, not
    cleared: once the sibling reaches a terminus the wake resumes and tears
    down whatever the old claim left behind.
    """

    sibling = aliased(ExecutionRequest)
    return and_(
        ExecutionRequest.status == "cancelled",
        ExecutionRequest.teardown_unconfirmed_at.is_not(None),
        ~exists().where(
            sibling.work_item_id == ExecutionRequest.work_item_id,
            sibling.id != ExecutionRequest.id,
            sibling.status.in_(_ACTIVE_STATUSES),
        ),
    )


def _unconfirmed_terminal_teardown() -> ColumnElement[bool]:
    """A started terminal request whose runtime teardown is still owed.

    A started personal request's own completed or failed write marks it
    (#5840); the enrollment fence (#5377) marks one that ended without that
    mark, for example a row settled before it.

    The sibling rule is narrower than a settled cancellation's: only a request
    that may own the thread's sandbox blocks the teardown, that is a running or
    stopping one, or a waiting one under a live acquire lease (a worker is
    starting it). A waiting request nobody is acquiring owns no sandbox, and
    revalidation must still be able to rebind it once the teardown is
    confirmed.
    """

    sibling = aliased(ExecutionRequest)
    return and_(
        ExecutionRequest.status.in_(lifecycle.TEARDOWN_TERMINAL_STATUSES),
        ExecutionRequest.started_at.is_not(None),
        ExecutionRequest.teardown_unconfirmed_at.is_not(None),
        ~exists().where(
            sibling.work_item_id == ExecutionRequest.work_item_id,
            sibling.id != ExecutionRequest.id,
            or_(
                sibling.status.in_(("running", "cancellation_requested")),
                and_(
                    sibling.status == "waiting",
                    sibling.acquire_expires_at > func.clock_timestamp(),
                ),
            ),
        ),
    )


async def claim_termination(
    session: AsyncSession, request_id: uuid.UUID, *, owner: str
) -> TerminationClaim | DispatchConflict:
    """Lease the termination of a stopping request, or of a terminal one owing teardown.

    The claimant holds the runtime lease until it lapses; another owner is
    refused ``duplicate`` meanwhile. Claiming a stopping request or a settled
    cancellation advances the runtime epoch only when the claim takes the
    runtime over: from a different owner, from a lapsed heartbeat, or from no
    owner. The live owner's own claim renews its lease and keeps the epoch, so
    the turn it is stopping still finishes with the epoch it started with and
    is answered ``not_running`` rather than ``stale_owner``; a superseded
    previous owner still presents an older epoch. Claiming a completed, failed
    or expired request leaves the epoch alone, since an ADR 0251 recovery
    capture of that run is bound to it, and advances the request version
    instead, so only the latest claimant's record is accepted (#5377). The
    claim returns the request's epoch and version as they stand after it.
    """

    request = await lock_request_by_id(session, request_id)
    if request is None:
        return await _refuse(session, "not_found", request_id=request_id)
    settled_teardown = request.status == "cancelled" and request.teardown_unconfirmed_at is not None
    terminal_teardown = (
        request.status in lifecycle.TEARDOWN_TERMINAL_STATUSES
        and request.teardown_unconfirmed_at is not None
    )
    # A teardown claim is re-checked against siblings in the guarded update below.
    if not (settled_teardown or terminal_teardown) and request.status != "cancellation_requested":
        return await _refuse(
            session,
            "not_running",
            request_id=request.id,
            status=request.status,
        )
    now = await database_now(session)
    heartbeat_live = (
        request.runtime_heartbeat_expires_at is not None
        and request.runtime_heartbeat_expires_at > now
    )
    live_owner = heartbeat_live and request.runtime_owner == owner
    allowed = request.runtime_owner is None or not heartbeat_live or live_owner
    if not allowed:
        return await _refuse(session, "duplicate", request_id=request.id)
    if terminal_teardown:
        eligible = _unconfirmed_terminal_teardown()
        fence: dict[str, Any] = {"version": ExecutionRequest.version + 1}
    else:
        eligible = (
            _unconfirmed_settle_teardown()
            if settled_teardown
            else ExecutionRequest.status == "cancellation_requested"
        )
        # A renewal by the live owner keeps the epoch its running turn holds.
        fence = {} if live_owner else {"runtime_epoch": ExecutionRequest.runtime_epoch + 1}
    settings = get_settings()
    changed_id = await session.scalar(
        update(ExecutionRequest)
        .where(ExecutionRequest.id == request.id, eligible)
        .values(
            runtime_owner=owner,
            runtime_heartbeat_expires_at=func.clock_timestamp()
            + timedelta(seconds=settings.work_item_runtime_ttl_seconds),
            updated_at=func.clock_timestamp(),
            **fence,
        )
        .returning(ExecutionRequest.id)
    )
    if changed_id is None:
        if settled_teardown or terminal_teardown:
            # A newer request on the thread owns the sandbox lifecycle.
            return await _refuse(
                session,
                "not_running",
                request_id=request.id,
                status=request.status,
            )
        return await _refuse(session, "duplicate", request_id=request.id)
    request = await reload_request(session, request.id)
    claimed = TerminationClaim(runtime_epoch=request.runtime_epoch, request_version=request.version)
    await session.commit()
    return claimed


async def record_termination(
    session: AsyncSession,
    request_id: uuid.UUID,
    *,
    runtime_epoch: int,
    expected_request_version: int,
    observation: str,
) -> WorkItemOutcome | DispatchConflict:
    """Record a claimed termination's observation.

    The epoch and request version are the ones the claim returned: another
    epoch is ``stale_owner``, another version ``stale_version`` (a later claim
    or write superseded this one), and a blank observation
    ``termination_observation_required``. A terminal request keeps its
    status, cause and ``terminal_at`` (#5377).
    """

    locked = await _lock_pair(session, request_id)
    if isinstance(locked, DispatchConflict):
        return locked
    work_item, request = locked
    if request.runtime_epoch != runtime_epoch:
        return await _refuse(
            session,
            "stale_owner",
            work_item_id=work_item.id,
            request_id=request.id,
            status=request.status,
        )
    if request.version != expected_request_version:
        return await _refuse(
            session,
            "stale_version",
            work_item_id=work_item.id,
            request_id=request.id,
            status=request.status,
        )
    result = await record_runtime_termination_where(
        session,
        work_item_id=work_item.id,
        request_id=request.id,
        termination_observation=observation,
        expected_work_item_version=work_item.version,
        expected_request_version=expected_request_version,
        extra_where=(ExecutionRequest.runtime_epoch == runtime_epoch,),
    )
    if isinstance(result, WorkItemConflict):
        # The conflict path commits and expires this row.
        await session.refresh(request)
        return DispatchConflict(
            code=_map_finish_conflict(result, request),
            work_item_id=result.work_item_id,
            request_id=result.request_id,
            status=request.status,
        )
    return result


async def cancel(
    session: AsyncSession,
    *,
    work_item_id: uuid.UUID,
    expected_version: int,
    cause: lifecycle.CancellationCause = "issue_cancelled",
    retain_personal_resume: bool = False,
) -> WorkItemOutcome | WorkItemConflict:
    return await lifecycle.request_cancellation(
        session,
        work_item_id=work_item_id,
        expected_work_item_version=expected_version,
        cause=cause,
        retain_personal_resume=retain_personal_resume,
    )


async def running_for_conversation(
    session: AsyncSession, conversation_id: str, *, wake: FactoryWake
) -> tuple[Literal["absent", "ended", "running"], RunningResult | DispatchConflict | None]:
    """The execution whose work item uses this scoped conversation.

    ``absent`` is an ordinary approval with no factory run. ``ended`` means
    the run already finished, so a resume must not start another turn.
    ``running`` is the request the continuation still owns.
    """

    work_item = await session.scalar(
        select(WorkItem).where(WorkItem.conversation_id == conversation_id)
    )
    old = pre_identity_key_of(conversation_id) if work_item is None else None
    if old is not None:
        # This endpoint names no agent, so the owner of the old-key row must
        # prove the old key is its route's (ADR-0168 decision 4).
        candidate = await session.scalar(select(WorkItem).where(WorkItem.conversation_id == old))
        if candidate is not None and (
            await pre_identity_thread_key_for(session, candidate.agent_id, conversation_id) == old
        ):
            work_item = candidate
    if work_item is None:
        return "absent", None
    running = cast(
        ExecutionRequest | None,
        await session.scalar(
            select(ExecutionRequest).where(
                ExecutionRequest.work_item_id == work_item.id,
                ExecutionRequest.status == "running",
                ExecutionRequest.runtime_epoch.is_not(None),
                ExecutionRequest.execution_deadline.is_not(None),
            )
        ),
    )
    if running is None:
        return "ended", None
    locked = await _lock_pair(session, running.id)
    if isinstance(locked, DispatchConflict):
        return "ended", None
    work_item, running = locked
    now = await database_now(session)
    if (
        running.status != "running"
        or work_item.cancelled_at is not None
        or running.execution_deadline is None
        or running.wait_deadline is None
        or now >= running.execution_deadline
    ):
        return "ended", None
    if not await _factory_wake_matches(session, work_item, running, wake):
        return "running", DispatchConflict(code="factory_wake_mismatch", request_id=running.id)
    current = await _factory_context(session, work_item, running)
    try:
        conflict = (
            await conflict_publication_authority(session, running)
            if isinstance(current, FactoryContext)
            else None
        )
    except ConflictPublicationSettled:
        return "ended", None
    except ConflictAuthorityMismatch:
        return "running", DispatchConflict(code="not_dispatchable", request_id=running.id)
    result = RunningResult(
        lease_held_to_deadline=(
            running.runtime_heartbeat_expires_at is not None
            and running.runtime_heartbeat_expires_at == running.execution_deadline
            and now < running.execution_deadline
        ),
        request_id=running.id,
        work_item_id=work_item.id,
        agent_id=work_item.agent_id,
        generation=running.dispatch_generation,
        conversation_id=work_item.conversation_id,
        wait_deadline=running.wait_deadline,
        repository_path=work_item.repository_path,
        runtime_epoch=running.runtime_epoch,
        execution_deadline=running.execution_deadline,
        context=current if isinstance(current, FactoryContext) else None,
        refusal=current if isinstance(current, str) else None,
        conflict_head_sha=conflict.head_sha if conflict else None,
        conflict_base_sha=conflict.base_sha if conflict else None,
        conflict_paths=conflict.conflict_paths if conflict else None,
    )
    await session.commit()
    return "running", result


async def get_request(session: AsyncSession, request_id: uuid.UUID) -> ExecutionRequest | None:
    return cast(
        ExecutionRequest | None,
        await session.scalar(select(ExecutionRequest).where(ExecutionRequest.id == request_id)),
    )


async def redispatch_lapsed_acquisitions(session: AsyncSession) -> int:
    settings = get_settings()
    not_before = func.clock_timestamp() + timedelta(seconds=settings.work_item_backoff_base_seconds)
    changed = await session.scalars(
        update(ExecutionRequest)
        .where(
            ExecutionRequest.status == "waiting",
            ExecutionRequest.acquired_generation == ExecutionRequest.dispatch_generation,
            ExecutionRequest.acquire_expires_at.is_not(None),
            ExecutionRequest.acquire_expires_at <= func.clock_timestamp(),
        )
        .values(
            dispatch_generation=ExecutionRequest.dispatch_generation + 1,
            acquired_generation=None,
            acquire_owner=None,
            acquire_expires_at=None,
            last_deferral_reason="acquire_lost",
            dispatch_not_before=not_before,
            updated_at=func.clock_timestamp(),
        )
        .returning(ExecutionRequest.id)
    )
    count = len(list(changed.all()))
    await session.commit()
    return count


async def claim_terminate_publishes(
    session: AsyncSession, *, retry_seconds: int, limit: int
) -> list[TerminatePublish]:
    """Claim the terminate wakes that are due and stamp each as published.

    A wake is due for a stopping request, for a settled cancellation still
    owing its sandbox teardown, and for a started terminal request owing its
    runtime teardown once that request's runtime lease has lapsed (#5840).
    A published wake is republished after ``retry_seconds``.
    """

    due = (
        select(ExecutionRequest.id)
        .where(
            ExecutionRequest.reply_kind.is_not(None),
            or_(
                and_(
                    ExecutionRequest.status == "cancellation_requested",
                    or_(
                        # An issue cancellation or an enrollment fence stops a
                        # live runtime too.
                        ExecutionRequest.terminal_cause.in_(
                            ("issue_cancelled", "issue_deleted", "enrollment_fenced")
                        ),
                        ExecutionRequest.runtime_owner.is_(None),
                        ExecutionRequest.runtime_heartbeat_expires_at.is_(None),
                        ExecutionRequest.runtime_heartbeat_expires_at <= func.clock_timestamp(),
                    ),
                ),
                # A forced settle still owes the sandbox a teardown, and so
                # does a started terminal request its own terminal write or
                # an enrollment fence marked.
                _unconfirmed_settle_teardown(),
                and_(
                    _unconfirmed_terminal_teardown(),
                    # Wait out a live runtime lease. A worker's own finish
                    # leaves its short lease live, and that worker may still
                    # claim the termination; a wake taking the thread lock
                    # first would delete the claim before its ADR 0251
                    # recovery capture runs (#5840). The heartbeat refuses
                    # terminal rows, so the lease lapses within its TTL.
                    or_(
                        ExecutionRequest.runtime_owner.is_(None),
                        ExecutionRequest.runtime_heartbeat_expires_at.is_(None),
                        ExecutionRequest.runtime_heartbeat_expires_at <= func.clock_timestamp(),
                    ),
                ),
            ),
            or_(
                ExecutionRequest.terminate_published_at.is_(None),
                ExecutionRequest.terminate_published_at
                <= func.clock_timestamp() - timedelta(seconds=retry_seconds),
            ),
        )
        .order_by(ExecutionRequest.updated_at)
        .limit(limit)
        .with_for_update(skip_locked=True)
    )
    rows = (
        await session.execute(
            update(ExecutionRequest)
            .where(ExecutionRequest.id.in_(due))
            .values(
                terminate_published_at=func.clock_timestamp(),
                updated_at=func.clock_timestamp(),
            )
            .returning(
                ExecutionRequest.id,
                ExecutionRequest.work_item_id,
                ExecutionRequest.reply_kind,
                ExecutionRequest.reply_address,
                ExecutionRequest.reply_conversation_id,
                ExecutionRequest.requester,
            )
        )
    ).all()
    await session.commit()
    # This endpoint names no live channel to copy `adapter` from -- the owning
    # binding may already be gone by the time termination fires -- so it is
    # decoded back out of the work item's OWN stored route instead, the same
    # key `_facts_conversation` minted at admission (ADR-0168 decision 4). A
    # work item admitted before decision 4 has no identity to decode there,
    # so `legacy_route_adapter_of` falls back to its agent's one binding --
    # the same live lookup its CURRENT execute wake already resolves.
    work_items: dict[uuid.UUID, WorkItem] = {}
    if rows:
        work_items = {
            found.id: found
            for found in await session.scalars(
                select(WorkItem).where(WorkItem.id.in_({row.work_item_id for row in rows}))
            )
        }
    published: list[TerminatePublish] = []
    for row in rows:
        if row.reply_kind is None or row.reply_address is None:
            continue
        if row.reply_conversation_id is None:
            continue
        work_item = work_items.get(row.work_item_id)
        published.append(
            TerminatePublish(
                request_id=row.id,
                reply_kind=row.reply_kind,
                reply_address=row.reply_address,
                reply_conversation_id=row.reply_conversation_id,
                requester=row.requester,
                reply_adapter=(
                    None
                    if work_item is None
                    else await legacy_route_adapter_of(
                        session, work_item.agent_id, work_item.conversation_id
                    )
                ),
            )
        )
    return published


async def load_execute_wake(
    session: AsyncSession, request_id: uuid.UUID
) -> tuple[ExecutionRequest, WorkItem, AgentChannel | None] | None:
    request = await session.scalar(
        select(ExecutionRequest).where(ExecutionRequest.id == request_id)
    )
    if request is None:
        return None
    work_item = await session.scalar(select(WorkItem).where(WorkItem.id == request.work_item_id))
    if work_item is None:
        return None
    binding = None
    if request.reply_kind is not None and request.reply_address is not None:
        # `ExecutionRequest` carries no `reply_adapter` column, so the identity
        # is decoded from the work item's own key, the same source the
        # terminate wake uses (ADR-0168 decisions 3 and 4), and the lookup is
        # scoped to the work item's agent: a route belonging to a DIFFERENT
        # agent reads as no binding, not this agent's wake target.
        adapter = await legacy_route_adapter_of(
            session, work_item.agent_id, work_item.conversation_id
        )
        try:
            binding = await crud_channels.binding_for_route(
                session,
                request.reply_kind,
                adapter,
                request.reply_address,
                agent_id=work_item.agent_id,
                tenant_id=None,
            )
        except crud_channels.AmbiguousRoute:
            logger.warning("execute wake for request %s names an ambiguous route", request.id)
            binding = None
    return request, work_item, binding


def request_view(row: ExecutionRequest) -> dict[str, Any]:
    return {
        "id": row.id,
        "work_item_id": row.work_item_id,
        "sequence": row.sequence,
        "status": row.status,
        "wait_deadline": row.wait_deadline,
        "started_at": row.started_at,
        "execution_deadline": row.execution_deadline,
        "terminal_at": row.terminal_at,
        "terminal_cause": row.terminal_cause,
        "termination_observation": row.termination_observation,
        "version": row.version,
        "dispatch_generation": row.dispatch_generation,
        "published_generation": row.published_generation,
        "dispatch_not_before": row.dispatch_due,
        "capacity_deferrals": row.capacity_deferrals,
        "last_deferral_reason": row.last_deferral_reason,
        "last_start_failure_detail": row.last_start_failure_detail,
        "execution_attempts": row.execution_attempts,
        "runtime_owner": row.runtime_owner,
        "runtime_epoch": row.runtime_epoch,
        "runtime_heartbeat_expires_at": row.runtime_heartbeat_expires_at,
        "runtime_claim_name": row.runtime_claim_name,
        "runtime_sandbox_name": row.runtime_sandbox_name,
        "objective": row.objective,
        "requester": row.requester,
        "reply_kind": row.reply_kind,
        "reply_address": row.reply_address,
        "reply_conversation_id": row.reply_conversation_id,
    }


def tracker_view(issue: TrackerIssueRef) -> dict[str, Any]:
    return {
        "kind": issue.kind,
        "host": issue.host,
        "scope_id": issue.scope_id,
        "issue_id": issue.issue_id,
        "display_key": issue.display_key,
    }


def repository_view(repository: RepositoryRef) -> dict[str, Any]:
    return {
        "code_host_kind": repository.kind,
        "host": repository.host,
        "project_id": repository.project_id,
        "path": repository.path,
    }


def work_item_view(row: WorkItemSnapshot) -> dict[str, Any]:
    return {
        "id": row.id,
        "tracker": tracker_view(row.tracker_issue),
        "repository": repository_view(row.repository),
        "code_host_installation_id": row.code_host_installation_id,
        "agent_id": row.agent_id,
        "conversation_id": row.conversation_id,
        "publication_lineage_id": row.publication_lineage_id,
        "cancelled_at": row.cancelled_at,
        "version": row.version,
        "next_sequence": row.next_sequence,
        **_owner_view(row),
        "requester_principal_id": row.requester_principal_id,
        "coding_instructions": row.coding_instructions.model_dump(),
        "memory_rules": row.memory_rules.model_dump(),
    }


def _owner_view(row: WorkItemSnapshot | ExecutionRequestSnapshot) -> dict[str, Any]:
    """The owner tuple (#5376): identifiers and a generation, never a credential."""

    return {
        "tenant_id": row.tenant_id,
        "model_auth_mode": row.model_auth_mode,
        "owner_principal_id": row.owner_principal_id,
        "enrollment_generation": row.enrollment_generation,
    }


def request_snapshot_view(row: ExecutionRequestSnapshot) -> dict[str, Any]:
    return {
        "id": row.id,
        "work_item_id": row.work_item_id,
        "sequence": row.sequence,
        "status": row.status,
        "wait_deadline": row.wait_deadline,
        "started_at": row.started_at,
        "execution_deadline": row.execution_deadline,
        "terminal_at": row.terminal_at,
        "terminal_cause": row.terminal_cause,
        "termination_observation": row.termination_observation,
        "version": row.version,
        **_owner_view(row),
        "coding_instructions_selection_id": row.coding_instructions_selection_id,
        "coding_instructions_evidence": row.coding_instructions_evidence,
        "memory_rules_evidence": row.memory_rules_evidence,
    }
