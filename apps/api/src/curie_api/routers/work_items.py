"""Internal worker-token WorkItem admission and dispatch routes."""

from __future__ import annotations

import uuid
from datetime import datetime
from typing import Annotated, Any, Literal, Self

from channel_protocol.work_item_events import CI_FIRST_FIX_ROUND, CI_MAX_ROUNDS
from fastapi import APIRouter, Depends, HTTPException, Query, Request, Response, status
from pydantic import BaseModel, ConfigDict, Field, StrictBool, StringConstraints, model_validator

from curie_api.workitems.lifecycle import RetryConditionFact, WorkItemConflict, WorkItemOutcome

from .. import (
    factory_questions,
    memory_rules_context,
    personal_execution,
    requester_instruction_context,
    workitem_dispatch,
)
from ..auth import require_internal_worker_token
from ..config import get_settings
from ..coworker_policy import AdmissionSignal
from ..deps import LivenessSessionDep, SessionDep
from ..forges.types import RepositoryRef, TrackerIssueRef
from ..personal_execution import ModelAuthMode, OwnerContext
from ..wirebody import RetryConditionBody
from ..workitem_dispatch import DispatchConflict

router = APIRouter(
    prefix="/v1/internal/work-items",
    tags=["internal-work-items"],
    dependencies=[Depends(require_internal_worker_token)],
)


class TrackerIssueIn(BaseModel):
    """The tracker issue that keys the WorkItem (ADR 0197 identity rule 1)."""

    kind: str = Field(min_length=1)
    host: str = Field(min_length=1)
    scope_id: str = Field(min_length=1)
    issue_id: str = Field(min_length=1)
    display_key: str | None = Field(default=None, min_length=1)


class RepositoryIn(BaseModel):
    """The repository frozen on the WorkItem (ADR 0197 identity rules 2 and 3)."""

    code_host_kind: str = Field(min_length=1)
    host: str = Field(min_length=1)
    project_id: str = Field(min_length=1)
    path: str = Field(min_length=1)


class OwnerContextIn(BaseModel):
    """The verified owner a personal execution runs as (#5376, ADR 0268).

    Accepted only here, from the trusted worker: a principal of the agent's
    tenant and the enrollment generation it is bound to.
    """

    tenant_id: uuid.UUID
    principal_id: uuid.UUID
    enrollment_generation: int = Field(ge=1)


class AdmissionFacts(BaseModel):
    agent_id: uuid.UUID
    kind: str = Field(min_length=1)
    address: str = Field(min_length=1)
    reply_conversation_id: str = Field(min_length=1)
    tracker: TrackerIssueIn
    repository: RepositoryIn
    code_host_installation_id: int | None = Field(default=None, gt=0)
    objective: str = Field(min_length=1, max_length=65536)
    requester: str = Field(min_length=1)
    request_id: uuid.UUID
    model_auth_mode: ModelAuthMode = "service"
    owner: OwnerContextIn | None = None
    requester_principal_id: uuid.UUID | None = None

    def admission(self) -> workitem_dispatch.Admission:
        tracker, repository, owner = self.tracker, self.repository, self.owner
        return workitem_dispatch.Admission(
            agent_id=self.agent_id,
            kind=self.kind,
            address=self.address,
            reply_conversation_id=self.reply_conversation_id,
            issue=TrackerIssueRef(
                tracker.kind,
                tracker.host,
                tracker.scope_id,
                tracker.issue_id,
                tracker.display_key,
            ),
            repository=RepositoryRef(
                repository.code_host_kind, repository.host, repository.project_id, repository.path
            ),
            code_host_installation_id=self.code_host_installation_id,
            objective=self.objective,
            requester=self.requester,
            request_id=self.request_id,
            requester_principal_id=self.requester_principal_id,
            model_auth_mode=self.model_auth_mode,
            owner=(
                OwnerContext(
                    tenant_id=owner.tenant_id,
                    principal_id=owner.principal_id,
                    enrollment_generation=owner.enrollment_generation,
                )
                if owner is not None
                else None
            ),
            admission_signal=AdmissionSignal("manual_api"),
        )


class CancelBody(BaseModel):
    expected_version: int = Field(ge=1)


class AcquireBody(BaseModel):
    owner: str = Field(min_length=1)
    generation: int = Field(ge=1)
    wake: workitem_dispatch.FactoryWake
    context: workitem_dispatch.FactoryContext | None
    input_sha256: str | None = Field(default=None, pattern="^[0-9a-f]{64}$")


class DeferBody(BaseModel):
    owner: str = Field(min_length=1)
    generation: int = Field(ge=1)
    reason: str = Field(min_length=1)
    capacity: bool
    # #4930: a pre-start workspace preparation diagnostic. Stored on
    # non-capacity `not_started:` and `workspace_timeout` defers, redacted
    # and clipped by the API.
    start_failure_detail: str | None = None


# A Kubernetes volume name: a DNS label, as the sandbox pod spec names it.
VOLUME_NAME_PATTERN = r"^[a-z0-9]([a-z0-9.-]{0,61}[a-z0-9])?$"
VolumeName = Annotated[str, StringConstraints(pattern=VOLUME_NAME_PATTERN)]


class DeliveredLimitsIn(BaseModel):
    """The limits the worker read from the sandbox it claimed (#5427).

    Read from the created sandbox, never from desired configuration. A null or
    absent volume means the substrate enforces no such limit, which can never
    release a resource gate.
    """

    model_config = ConfigDict(extra="forbid")

    # The runner container's memory limit.
    memory_bytes: int | None = Field(ge=1)
    # The sum of the pod's regular containers' ephemeral storage limits, the
    # quantity the kubelet compares.
    ephemeral_storage_bytes: int | None = Field(ge=1)
    scratch_bytes: dict[VolumeName, Annotated[int, Field(ge=1)]]
    # The turn limit in the boot environment the claim used.
    max_turns: int | None = Field(ge=1)


class StartBody(BaseModel):
    owner: str = Field(min_length=1)
    generation: int = Field(ge=1)
    claim_name: str = Field(min_length=1)
    sandbox_name: str = Field(min_length=1)
    context: workitem_dispatch.FactoryContext
    delivered_limits: DeliveredLimitsIn
    input_sha256: str | None = Field(default=None, pattern="^[0-9a-f]{64}$")


class HeartbeatBody(BaseModel):
    runtime_epoch: int = Field(ge=1)


class OwnerLostBody(BaseModel):
    owner: str = Field(min_length=1)
    runtime_epoch: int = Field(ge=1)


class FinishBody(BaseModel):
    runtime_epoch: int = Field(ge=1)
    outcome: Literal["completed", "failed"]
    cause: str = Field(min_length=1)
    # The provider's own failure message (#3073). The API redacts and clips it.
    detail: str | None = Field(default=None, max_length=4000)
    # The CI fix round whose turn ended unpublished (#4330). Required for
    # ``ci_fix_unpublished`` and refused for every other cause.
    ci_fix_round: int | None = Field(default=None, ge=CI_FIRST_FIX_ROUND, le=CI_MAX_ROUNDS)
    # The worker's typed safety fact for this turn (ADR 0269). A worker from
    # an earlier release sends none; the body carries no protocol version to
    # tell it from a current worker, so a missing fact is accepted as unknown:
    # stored as NULL, which admits no implementation retry, never as clean.
    retry_safety: Literal["no_effects", "flagged", "uncertain"] | None = None
    # The provider retry condition the worker received, decoded tolerantly.
    retry_condition: RetryConditionBody | None = None
    # The scratch volume a scratch exhaustion filled (#5427). Required for
    # ``sandbox_scratch_exhausted`` and refused for every other cause.
    exhausted_volume: VolumeName | None = None

    @model_validator(mode="after")
    def _round_matches_cause(self) -> Self:
        unpublished = self.cause.strip() == "ci_fix_unpublished"
        if unpublished and self.ci_fix_round is None:
            raise ValueError("ci_fix_unpublished requires ci_fix_round")
        if not unpublished and self.ci_fix_round is not None:
            raise ValueError("ci_fix_round is only valid with cause ci_fix_unpublished")
        return self

    @model_validator(mode="after")
    def _safety_absent_not_null(self) -> Self:
        # Only an omitted fact reads as unknown; an explicit null is no fact.
        if "retry_safety" in self.model_fields_set and self.retry_safety is None:
            raise ValueError("retry_safety must be a safety fact when present")
        return self

    @model_validator(mode="after")
    def _volume_matches_cause(self) -> Self:
        scratch = self.cause.strip() == "sandbox_scratch_exhausted"
        if scratch and self.exhausted_volume is None:
            raise ValueError("sandbox_scratch_exhausted requires exhausted_volume")
        if not scratch and self.exhausted_volume is not None:
            raise ValueError("exhausted_volume is only valid with cause sandbox_scratch_exhausted")
        return self


class TerminationClaimBody(BaseModel):
    owner: str = Field(min_length=1)


class TerminationClaimOut(BaseModel):
    """What the claimant's termination record presents back (#5377)."""

    runtime_epoch: int
    request_version: int


class TerminationBody(BaseModel):
    runtime_epoch: int = Field(ge=1)
    # The request version the claim returned; a later claim or write moves it.
    expected_request_version: int = Field(ge=1)
    observation: str = Field(min_length=1)


class RunningWorkItemRequest(BaseModel):
    lease_held_to_deadline: StrictBool
    work_item_id: uuid.UUID
    request_id: uuid.UUID
    runtime_epoch: int
    execution_deadline: datetime
    status: Literal["running"]
    agent_id: uuid.UUID
    generation: int
    conversation_id: str
    wait_deadline: datetime
    repository_path: str
    context: workitem_dispatch.FactoryContext | None
    refusal: workitem_dispatch.RefusalCode | None
    conflict_head_sha: str | None = None
    conflict_base_sha: str | None = None
    conflict_paths: tuple[str, ...] | None = None


class PersonalContextRequestOut(BaseModel):
    """The WorkItem's latest request and the generation it snapshotted."""

    id: uuid.UUID
    sequence: int
    status: str
    version: int
    enrollment_generation: int | None


class PersonalContextEnrollmentOut(BaseModel):
    """The owner's enrollment header: its generation, state and CAS version."""

    generation: int
    active: bool
    version: int


class PersonalContextOut(BaseModel):
    """A personal WorkItem's owner, bound generation and versions (#5376).

    Token free: identifiers, generations and versions only. ``enrollment`` is
    null when the owner has no enrollment row.
    """

    work_item_id: uuid.UUID
    agent_id: uuid.UUID
    tenant_id: uuid.UUID
    model_auth_mode: ModelAuthMode
    owner_principal_id: uuid.UUID
    enrollment_generation: int
    work_item_version: int
    request: PersonalContextRequestOut | None
    enrollment: PersonalContextEnrollmentOut | None


class RevalidationBody(BaseModel):
    """The versions the caller read, compared and set in one transaction."""

    tenant_id: uuid.UUID
    agent_id: uuid.UUID
    owner_principal_id: uuid.UUID
    request_id: uuid.UUID
    expected_work_item_version: int = Field(ge=1)
    expected_request_version: int = Field(ge=1)
    expected_enrollment_version: int = Field(ge=1)


class RevalidationOut(BaseModel):
    """The generation the WorkItem is now bound to and the versions it moved to."""

    work_item_id: uuid.UUID
    request_id: uuid.UUID
    previous_generation: int
    enrollment_generation: int
    work_item_version: int
    request_version: int
    enrollment_version: int


# One body for a missing, other-tenant, other-agent, other-owner or service item.
_NOT_FOUND = {"code": "not_found"}


def _raise_conflict(result: object) -> None:
    code = getattr(result, "code", None)
    if isinstance(code, str):
        raise HTTPException(status.HTTP_409_CONFLICT, {"code": code})


def _admission_body(result: WorkItemOutcome) -> dict[str, Any]:
    assert result.request is not None
    return {
        "work_item": workitem_dispatch.work_item_view(result.work_item),
        "request": workitem_dispatch.request_snapshot_view(result.request),
        "replayed": result.replayed,
    }


@router.post("/admissions")
async def admit_work_item(
    facts: AdmissionFacts, session: SessionDep
) -> dict[str, Any]:
    result = await workitem_dispatch.admit(session, facts.admission())
    if isinstance(result, WorkItemOutcome):
        if result.request is None:
            raise HTTPException(status.HTTP_409_CONFLICT, {"code": "not_found"})
        return _admission_body(result)
    _raise_conflict(result)
    raise HTTPException(status.HTTP_409_CONFLICT, {"code": "not_found"})


@router.get("/running", response_model=RunningWorkItemRequest)
async def running_work_item_request(
    conversation_id: str,
    session: SessionDep,
    wake_kind: str,
    wake_address: str,
    wake_conversation_id: str,
    wake_adapter: str | None = Query(...),
) -> RunningWorkItemRequest:
    state, row = await workitem_dispatch.running_for_conversation(
        session,
        conversation_id,
        wake=workitem_dispatch.FactoryWake(
            kind=wake_kind,
            address=wake_address,
            adapter=wake_adapter or None,
            conversation_id=wake_conversation_id,
        ),
    )
    if isinstance(row, DispatchConflict):
        _raise_conflict(row)
    assert not isinstance(row, DispatchConflict)
    if state == "absent" or row is None:
        if state == "ended":
            raise HTTPException(status.HTTP_409_CONFLICT, {"code": "execution_ended"})
        raise HTTPException(status.HTTP_404_NOT_FOUND, {"code": "not_found"})
    return RunningWorkItemRequest(
        lease_held_to_deadline=row.lease_held_to_deadline,
        work_item_id=row.work_item_id,
        request_id=row.request_id,
        runtime_epoch=row.runtime_epoch,
        execution_deadline=row.execution_deadline,
        status="running",
        agent_id=row.agent_id,
        generation=row.generation,
        conversation_id=row.conversation_id,
        wait_deadline=row.wait_deadline,
        repository_path=row.repository_path,
        context=row.context,
        refusal=row.refusal,
        conflict_head_sha=row.conflict_head_sha,
        conflict_base_sha=row.conflict_base_sha,
        conflict_paths=row.conflict_paths,
    )


@router.get("/runtime-owners")
async def list_work_item_runtime_owners(
    session: SessionDep, after: uuid.UUID | None = None
) -> dict[str, Any]:
    rows = await workitem_dispatch.list_runtime_owners(
        session, limit=get_settings().work_item_batch_limit, after=after
    )
    return {
        "requests": [
            {
                "request_id": str(row.request_id),
                "runtime_owner": row.runtime_owner,
                "runtime_epoch": row.runtime_epoch,
            }
            for row in rows
        ]
    }


@router.get("/requests/{request_id}")
async def get_work_item_request(
    request_id: uuid.UUID, session: SessionDep
) -> dict[str, Any]:
    row = await workitem_dispatch.get_request(session, request_id)
    if row is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, {"code": "not_found"})
    view = workitem_dispatch.request_view(row)
    # ADR 0286 decision 2 (#5785): the worker does not re-prompt a request
    # whose question round is posted, since asking ends it.
    view["questions_posted"] = await factory_questions.round_posted(
        session, row.work_item_id, row.id
    )
    # #6456: an authorized answer that started this request lets the worker
    # keep a read-only settled no-change reply instead of re-prompting it.
    view["answer_started"] = await factory_questions.answer_started(
        session, row.work_item_id, row.id
    )
    return view


@router.post("/{work_item_id}/cancel")
async def cancel_work_item(
    work_item_id: uuid.UUID, body: CancelBody, session: SessionDep
) -> dict[str, Any]:
    result = await workitem_dispatch.cancel(
        session, work_item_id=work_item_id, expected_version=body.expected_version
    )
    if isinstance(result, WorkItemConflict):
        _raise_conflict(result)
    assert isinstance(result, WorkItemOutcome)
    return {
        "work_item": workitem_dispatch.work_item_view(result.work_item),
        "request": (
            workitem_dispatch.request_snapshot_view(result.request)
            if result.request is not None
            else None
        ),
    }


@router.get("/{work_item_id}/personal-context", response_model=PersonalContextOut)
async def read_personal_context(
    work_item_id: uuid.UUID,
    tenant_id: uuid.UUID,
    agent_id: uuid.UUID,
    owner_principal_id: uuid.UUID,
    session: SessionDep,
) -> PersonalContextOut:
    """The token-free facts a worker revalidates a personal WorkItem from (#5376)."""

    context = await personal_execution.read_context(
        session,
        work_item_id=work_item_id,
        tenant_id=tenant_id,
        agent_id=agent_id,
        owner_principal_id=owner_principal_id,
    )
    if context is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, _NOT_FOUND)
    return PersonalContextOut.model_validate(context, from_attributes=True)


@router.post("/{work_item_id}/personal-context/revalidate", response_model=RevalidationOut)
async def revalidate_personal_context(
    work_item_id: uuid.UUID, body: RevalidationBody, session: SessionDep
) -> RevalidationOut:
    """Bind a personal WorkItem to its owner's current enrollment generation.

    Compare-and-set on the WorkItem, request and enrollment versions; a stale
    version, another owner, an inactive enrollment, a live runtime or an
    unchanged generation is 409 with its code (#5376).
    """

    result = await personal_execution.revalidate(
        session,
        work_item_id=work_item_id,
        tenant_id=body.tenant_id,
        agent_id=body.agent_id,
        owner_principal_id=body.owner_principal_id,
        request_id=body.request_id,
        expected_work_item_version=body.expected_work_item_version,
        expected_request_version=body.expected_request_version,
        expected_enrollment_version=body.expected_enrollment_version,
    )
    if isinstance(result, personal_execution.ContextConflict):
        if result.code == "not_found":
            raise HTTPException(status.HTTP_404_NOT_FOUND, _NOT_FOUND)
        raise HTTPException(status.HTTP_409_CONFLICT, {"code": result.code})
    return RevalidationOut.model_validate(result, from_attributes=True)


@router.post("/requests/{request_id}/acquire")
async def acquire_work_item_request(
    request_id: uuid.UUID, body: AcquireBody, session: SessionDep, request: Request
) -> dict[str, Any]:
    result = await workitem_dispatch.acquire(
        session,
        request_id,
        owner=body.owner,
        generation=body.generation,
        wake=body.wake,
        context=body.context,
        client=request.app.state.http_client,
        input_sha256=body.input_sha256,
    )
    if isinstance(result, DispatchConflict):
        _raise_conflict(result)
    assert not isinstance(result, DispatchConflict)
    return {
        "generation": result.generation,
        "work_item_id": result.work_item_id,
        "conversation_id": result.conversation_id,
        "wait_deadline": result.wait_deadline,
        "repository_path": result.repository_path,
        "context": result.context,
        "execution_kind": result.execution_kind,
        "recovery_candidate_id": result.recovery_candidate_id,
        "resource_gate": result.resource_gate,
        "predecessor_claim_name": result.predecessor_claim_name,
        "conflict_head_sha": result.conflict_head_sha,
        "conflict_base_sha": result.conflict_base_sha,
        "conflict_paths": result.conflict_paths,
    }


@router.post("/requests/{request_id}/defer")
async def defer_work_item_request(
    request_id: uuid.UUID, body: DeferBody, session: SessionDep
) -> dict[str, Any]:
    result = await workitem_dispatch.defer(
        session,
        request_id,
        owner=body.owner,
        generation=body.generation,
        reason=body.reason,
        capacity=body.capacity,
        start_failure_detail=body.start_failure_detail,
    )
    if isinstance(result, DispatchConflict):
        _raise_conflict(result)
    assert not isinstance(result, DispatchConflict)
    return {
        "dispatch_generation": result.dispatch_generation,
        "not_before": result.not_before,
        "terminal_cause": result.terminal_cause,
    }


@router.post("/requests/{request_id}/start")
async def start_work_item_request(
    request_id: uuid.UUID, body: StartBody, session: SessionDep
) -> dict[str, Any]:
    result = await workitem_dispatch.start(
        session,
        request_id,
        owner=body.owner,
        generation=body.generation,
        claim_name=body.claim_name,
        sandbox_name=body.sandbox_name,
        context=body.context,
        delivered_limits=body.delivered_limits.model_dump(),
        input_sha256=body.input_sha256,
    )
    if isinstance(result, DispatchConflict):
        _raise_conflict(result)
    assert not isinstance(result, DispatchConflict)
    return {
        "runtime_epoch": result.runtime_epoch,
        "execution_deadline": result.execution_deadline,
        "remaining_s": result.remaining_s,
        "heartbeat_interval_s": result.heartbeat_interval_s,
    }


@router.post("/requests/{request_id}/heartbeat")
async def heartbeat_work_item_request(
    request_id: uuid.UUID, body: HeartbeatBody, session: LivenessSessionDep
) -> dict[str, Any]:
    result = await workitem_dispatch.heartbeat(
        session, request_id, runtime_epoch=body.runtime_epoch
    )
    if isinstance(result, DispatchConflict):
        _raise_conflict(result)
    assert not isinstance(result, DispatchConflict)
    return {
        "status": result.status,
        "terminal_cause": result.terminal_cause,
        "work_item_cancelled": result.work_item_cancelled,
    }


@router.post("/requests/{request_id}/hold-approval")
async def hold_work_item_for_approval(
    request_id: uuid.UUID, body: HeartbeatBody, session: SessionDep
) -> dict[str, Any]:
    result = await workitem_dispatch.hold_for_approval(
        session, request_id, runtime_epoch=body.runtime_epoch
    )
    if isinstance(result, DispatchConflict):
        _raise_conflict(result)
    assert not isinstance(result, DispatchConflict)
    return {
        "status": result.status,
        "terminal_cause": result.terminal_cause,
        "work_item_cancelled": result.work_item_cancelled,
    }


@router.post("/requests/{request_id}/owner-lost")
async def declare_work_item_owner_lost(
    request_id: uuid.UUID, body: OwnerLostBody, session: SessionDep
) -> dict[str, Any]:
    result = await workitem_dispatch.declare_owner_lost(
        session, request_id, owner=body.owner, runtime_epoch=body.runtime_epoch
    )
    if isinstance(result, DispatchConflict):
        _raise_conflict(result)
    assert not isinstance(result, DispatchConflict)
    return {"status": result.status, "terminal_cause": result.terminal_cause}


@router.post("/requests/{request_id}/finish")
async def finish_work_item_request(
    request_id: uuid.UUID, body: FinishBody, session: SessionDep
) -> dict[str, Any]:
    result = await workitem_dispatch.finish(
        session,
        request_id,
        runtime_epoch=body.runtime_epoch,
        outcome=body.outcome,
        cause=body.cause,
        detail=body.detail,
        ci_fix_round=body.ci_fix_round,
        retry_safety=body.retry_safety,
        retry_condition=(
            None
            if body.retry_condition is None
            else RetryConditionFact(
                reason=body.retry_condition.reason.value,
                retry_at=body.retry_condition.retry_at,
                scope_key=body.retry_condition.scope_key,
            )
        ),
        exhausted_volume=body.exhausted_volume,
    )
    if isinstance(result, DispatchConflict):
        _raise_conflict(result)
    assert isinstance(result, WorkItemOutcome)
    row = await workitem_dispatch.get_request(session, request_id)
    if row is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, {"code": "not_found"})
    return workitem_dispatch.request_view(row)


@router.post("/requests/{request_id}/termination/claim")
async def claim_work_item_termination(
    request_id: uuid.UUID, body: TerminationClaimBody, session: SessionDep
) -> TerminationClaimOut:
    result = await workitem_dispatch.claim_termination(
        session, request_id, owner=body.owner
    )
    if isinstance(result, DispatchConflict):
        _raise_conflict(result)
    assert not isinstance(result, DispatchConflict)
    return TerminationClaimOut(
        runtime_epoch=result.runtime_epoch, request_version=result.request_version
    )


@router.post("/requests/{request_id}/termination")
async def record_work_item_termination(
    request_id: uuid.UUID, body: TerminationBody, session: SessionDep
) -> dict[str, Any]:
    result = await workitem_dispatch.record_termination(
        session,
        request_id,
        runtime_epoch=body.runtime_epoch,
        expected_request_version=body.expected_request_version,
        observation=body.observation,
    )
    if isinstance(result, DispatchConflict):
        _raise_conflict(result)
    row = await workitem_dispatch.get_request(session, request_id)
    if row is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, {"code": "not_found"})
    return workitem_dispatch.request_view(row)


# Requester coding instructions (ADR 0278 section 3 and 6, #5592) -----------------


@router.post("/requests/{request_id}/requester-context")
async def read_requester_context(
    request_id: uuid.UUID,
    body: requester_instruction_context.ContextBody,
    session: SessionDep,
    response: Response,
) -> dict[str, Any]:
    """The running request's version 1 context envelope, for the current fence."""

    response.headers["Cache-Control"] = "no-store"
    result = await requester_instruction_context.read_envelope(
        session, request_id, runtime_epoch=body.runtime_epoch
    )
    await session.rollback()
    if isinstance(result, requester_instruction_context.Refused):
        raise HTTPException(status.HTTP_409_CONFLICT, {"code": result.code})
    return result


@router.post("/requests/{request_id}/requester-context/acknowledgment")
async def acknowledge_requester_context(
    request_id: uuid.UUID,
    body: requester_instruction_context.AcknowledgmentBody,
    session: SessionDep,
) -> dict[str, Any]:
    """Accept the relayed acknowledgment only for the current request and fence."""

    result = await requester_instruction_context.accept_acknowledgment(session, request_id, body)
    if isinstance(result, requester_instruction_context.Refused):
        raise HTTPException(status.HTTP_409_CONFLICT, {"code": result.code})
    return {"evidence": result}


# Learned rules (#5798), delivered beside the requester envelope ---------------------


@router.post("/requests/{request_id}/memory-rules-context")
async def read_memory_rules_context(
    request_id: uuid.UUID,
    body: memory_rules_context.ContextBody,
    session: SessionDep,
    response: Response,
) -> dict[str, Any]:
    """The running request's version 1 learned rules envelope, for the current fence."""

    response.headers["Cache-Control"] = "no-store"
    result = await memory_rules_context.read_envelope(
        session, request_id, runtime_epoch=body.runtime_epoch
    )
    await session.rollback()
    if isinstance(result, memory_rules_context.Refused):
        raise HTTPException(status.HTTP_409_CONFLICT, {"code": result.code})
    return result


@router.post("/requests/{request_id}/memory-rules-context/acknowledgment")
async def acknowledge_memory_rules_context(
    request_id: uuid.UUID,
    body: memory_rules_context.AcknowledgmentBody,
    session: SessionDep,
) -> dict[str, Any]:
    """Accept the relayed acknowledgment only for the current request and fence."""

    result = await memory_rules_context.accept_acknowledgment(session, request_id, body)
    if isinstance(result, memory_rules_context.Refused):
        raise HTTPException(status.HTTP_409_CONFLICT, {"code": result.code})
    return {"evidence": result}
