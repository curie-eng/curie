"""Operator read model for factory work item outcomes (#2577).

The single home of outcome semantics: ``derive_outcome`` is the only place an
outcome ``state`` and ``actionable_cause`` are computed, and the CLI and the
console render those strings verbatim. The module reads canonical WorkItem,
ExecutionRequest, publication-lineage, Publication, Approval, factory status
comment, execution phase report and maintenance event rows.
The title and progress strip come from the status comment rows and the phase
reports through ``curie_internal.factory_phase_view.phase_view``, the same
derivation the GitHub status card uses (#4102).

Output is an allowlist: every view is built from explicit fields below, never
from an ORM row, so a runtime-owner token, a reply transport address, a patch,
a publication body/error or an approval summary cannot reach an operator even
when a new column is added later. CI is observed live on the detail route
only; bounded recovery stores separate item-level proof. Any failed live read is
``unavailable`` with a
fixed reason code that never carries a response body, header, URL or token.
"""

from __future__ import annotations

import re
import uuid
from collections import defaultdict
from collections.abc import Iterable, Sequence
from datetime import UTC, datetime, timedelta
from typing import Literal, cast

from curie_internal.factory_cause import SETTLED_NO_CHANGE, cause_text
from curie_internal.factory_draft import REVIEW_NOT_APPROVED
from curie_internal.factory_phase_view import phase_view
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from curie_api.forges.errors import ForgeError
from curie_api.forges.hosts import issue_url as tracker_issue_url
from curie_api.forges.ports import CodeHost
from curie_api.forges.types import RepositoryRef, RollupState
from curie_api.schemas.factory_decisions import (
    FactoryDecisionActorOut,
    FactoryDecisionEffectiveOut,
    FactoryDecisionLevelOut,
    FactoryDecisionOutcomeOut,
    FactoryDecisionRepositoryOut,
    FactoryDecisionWorkflowOut,
    WorkItemDecisionOut,
)
from curie_api.schemas.workitems import (
    ResourceGateOut,
    WorkItemCiObservationOut,
    WorkItemCiOut,
    WorkItemCiState,
    WorkItemCorrectnessOut,
    WorkItemMaintenanceEventOut,
    WorkItemOutcomeOut,
    WorkItemOutcomeState,
    WorkItemProgressOut,
    WorkItemPrOut,
    WorkItemPublicationOut,
    WorkItemRepositoryOut,
    WorkItemRequestOut,
    WorkItemStageOut,
    WorkItemTrackerOut,
    WorkItemWorkTypeOut,
)

from . import factory_decisions, memory_rules_admission
from .config import Settings
from .factory_autonomy import AutonomyLevel
from .factory_autonomy_levels import LEVELS
from .factory_no_change import no_change_reason
from .factory_notices import (
    is_waiting_on_answers,
    outstanding_question_rounds,
    questions_asked_completion,
    start_failed_sentence,
)
from .factory_progress import VERIFICATION_PREFLIGHT_PHASE
from .factory_retry_policy import RetrySafety, condition_text
from .models import (
    Approval,
    CoworkerWorkType,
    ExecutionRequest,
    ExecutionRequestPhaseReport,
    FactoryCiObservation,
    FactoryMaintenanceEvent,
    FactoryScheduledItem,
    FactoryStatusComment,
    Publication,
    ThreadPublicationLineage,
    WorkItem,
)
from .personal_execution import mode_of
from .requester_instruction_admission import evidence, metadata
from .workitems.lifecycle import AUTOMATIC_RETRY_LIMIT

OBJECTIVE_LIMIT = 512
_SHA = re.compile(r"[0-9a-fA-F]{7,64}")
_CI_STATES: dict[RollupState, WorkItemCiState] = {
    RollupState.NONE: "none",
    RollupState.PENDING: "pending",
    RollupState.SUCCESS: "passing",
    RollupState.FAILURE: "failing",
}

_PUBLISHING = frozenset({"approved", "launching", "running"})
_ACTIVE_REQUEST_STATUSES = frozenset({"waiting", "running", "cancellation_requested"})



# --- derivation (pure) -------------------------------------------------------


def _iso(value: datetime | None) -> str:
    return value.isoformat() if value is not None else "unknown"


def _deadline_seconds(req: ExecutionRequest) -> str:
    """The execution deadline this row was started with, in whole seconds (#3071)."""
    if req.started_at is None or req.execution_deadline is None:
        return "unknown"
    return str(int((req.execution_deadline - req.started_at).total_seconds()))


def _previous_start_failure(req: ExecutionRequest) -> str:
    """The safe diagnostic of the last failed sandbox start, if one is kept (#4930)."""
    detail = req.last_start_failure_detail
    return f"; previous start failure: {detail}" if detail else ""


# Curie writes lineage.updated_at when it observes the merge, which can be
# after GitHub has already closed the issue. The close counts when it is
# within ten minutes before or after that observation.
_OBSERVED_MERGE_CLOSE_TOLERANCE = timedelta(minutes=10)


def _utc(value: datetime) -> datetime:
    """Read a stamp as UTC.

    The lineage stores the time Curie observed the merge without a time zone.
    The request and the issue close store a time zone. Both clocks are UTC.
    """

    if value.tzinfo is None or value.utcoffset() is None:
        return value.replace(tzinfo=UTC)
    return value.astimezone(UTC)


def _close_matches_observed_merge(
    cancelled_at: datetime | None, observed_at: datetime | None
) -> bool:
    """Whether the close is the one Curie ties to an observed merge.

    ``observed_at`` is the lineage's ``updated_at``, written when Curie records
    the merge, not GitHub's merge time. The close counts when it is within ten
    minutes before or after that stamp.
    """

    if cancelled_at is None or observed_at is None:
        return False
    cancelled = _utc(cancelled_at)
    observed = _utc(observed_at)
    return (
        observed - _OBSERVED_MERGE_CLOSE_TOLERANCE
        <= cancelled
        <= observed + _OBSERVED_MERGE_CLOSE_TOLERANCE
    )


def _own_merged_pr(
    req: ExecutionRequest | None,
    lineage: ThreadPublicationLineage | None,
    *,
    cancelled_at: datetime | None = None,
) -> bool:
    """Whether this request's own pull request is merged within the time rules.

    The stamp is the lineage's ``updated_at``, written when Curie observes the
    merge, not when GitHub merged. A request admitted after that observation
    is a later run that still points at the merged pull request. A lineage
    with no stamp skips the admission time check. A close counts when it is
    within ten minutes before or after the observation. A close further away
    does not.
    """

    if (
        req is None
        or lineage is None
        or lineage.status != "merged"
        or lineage.pr_number is None
    ):
        return False
    observed_at = lineage.updated_at
    if observed_at is not None and (
        req.created_at is None or _utc(req.created_at) > _utc(observed_at)
    ):
        return False
    if cancelled_at is not None and not _close_matches_observed_merge(cancelled_at, observed_at):
        return False
    return True


def _merged_completion(
    req: ExecutionRequest | None,
    lineage: ThreadPublicationLineage | None,
    *,
    cancelled_at: datetime | None = None,
) -> bool:
    """Whether a completed request finished by merging its own pull request."""

    if req is None or req.status != "completed" or req.terminal_cause != "completed":
        return False
    return _own_merged_pr(req, lineage, cancelled_at=cancelled_at)


def _merged_failure_completion(
    req: ExecutionRequest | None,
    lineage: ThreadPublicationLineage | None,
    *,
    cancelled_at: datetime | None = None,
) -> bool:
    """Whether a failed or expired request still owns its merged pull request."""

    if req is None or req.status not in {"failed", "expired"}:
        return False
    return _own_merged_pr(req, lineage, cancelled_at=cancelled_at)


def _cause(
    state: WorkItemOutcomeState,
    req: ExecutionRequest | None,
    lineage: ThreadPublicationLineage | None,
    publication: Publication | None,
    approval: Approval | None,
    now: datetime,
    *,
    cancelled_at: datetime | None,
    terminal_detail: str | None = None,
) -> str:
    if req is None:
        if state == "cancelled":
            return "issue canceled before any execution request was recorded"
        return (
            "no execution request recorded yet; an authorized issue mention "
            "admits one"
        )
    cause = req.terminal_cause
    if state == "queued":
        return "revision waiting on the current run"
    if state == "cancellation_requested":
        reasons = {
            "issue_cancelled": "the issue was canceled (label removed or issue closed)",
            "issue_deleted": "the tracker issue no longer exists",
            "execution_deadline": (
                f"the {_deadline_seconds(req)} s execution deadline elapsed"
            ),
            "owner_lost": "the runtime owner stopped heartbeating",
            "enrollment_fenced": (
                "the owner replaced or disconnected the personal Claude enrollment"
            ),
        }
        return (
            f"cancellation requested: {cause} ({reasons.get(cause or '', 'unknown')}); "
            "termination is awaiting a runtime observation"
        )
    if state == "waiting":
        deadline = req.wait_deadline
        if deadline is None:
            raise ValueError("a waiting request has no capacity deadline")
        if req.blocked_on is not None:
            text = (
                f"automatic retry blocked on {req.blocked_on}: it waits for "
                f"{condition_text(req.blocked_on)}"
            )
            if now >= deadline:
                return (
                    f"{text}; the waiting deadline elapsed at {_iso(deadline)} "
                    "and expiry is pending the reconciler"
                )
            return f"{text}; waiting deadline {_iso(deadline)}"
        if req.retry_of_request_id is not None and now < req.dispatch_due:
            return (
                f"automatic retry scheduled for {_iso(req.dispatch_due)}; "
                f"waiting deadline {_iso(deadline)}"
            )
        text = "waiting for sandbox capacity"
        if req.last_deferral_reason == "admission_unavailable":
            text = "waiting for sandbox admission observations"
        elif req.capacity_deferrals:
            text += (
                f"; deferred {req.capacity_deferrals} time(s) for capacity, "
                f"last reason: {req.last_deferral_reason or 'unknown'}"
            )
        text += _previous_start_failure(req)
        if now >= deadline:
            return (
                f"{text}; the waiting deadline elapsed at {_iso(deadline)} "
                "and expiry is pending the reconciler"
            )
        return f"{text}; waiting deadline {_iso(deadline)}"
    if state == "running":
        return (
            f"running since {_iso(req.started_at)}, bounded by the execution "
            f"deadline {_iso(req.execution_deadline)}"
        )
    if state == "cancelled":
        if cause == "lineage_closed":
            text = "canceled: the pull request closed before this revision could start"
        elif cause == "issue_deleted":
            text = "canceled: the tracker issue no longer exists"
        else:
            text = "canceled: the issue label was removed or the issue was closed"
        if lineage is not None and lineage.pr_number is not None:
            text += f"; pull request #{lineage.pr_number} is retained"
        return text
    if state == "expired":
        # The state shape check keeps blocked_on on every retry_condition_expired row.
        if cause == "retry_condition_expired" and req.blocked_on is not None:
            return (
                f"expired: retry_condition_expired, the automatic retry was still blocked on "
                f"{req.blocked_on} ({condition_text(req.blocked_on)}) when its waiting "
                f"deadline {_iso(req.wait_deadline)} elapsed"
            )
        if cause == "capacity_wait_expired":
            return (
                "expired: capacity_wait_expired, sandbox admission did not complete before the "
                "waiting deadline"
            ) + _previous_start_failure(req)
        return (
            f"expired: {cause}, the execution exceeded {_deadline_seconds(req)} s "
            "and termination "
            "was observed"
        )
    if state == "failed":
        if cause == "start_failed":
            return (
                "failed: start_failed, "
                + start_failed_sentence(req.start_deferrals, req.last_deferral_reason or "unknown")
                + _previous_start_failure(req)
            )
        text = f"failed: {cause}"
        if cause in {
            "enrollment_fenced",
            "authentication_required",
            "maintenance_refused",
            REVIEW_NOT_APPROVED,
        }:
            guidance = cause_text(cause)
            text += f". {guidance[:1].upper()}{guidance[1:]}"
        elif cause == "deadline_halted":
            text += (
                "; the run hit the delivery budget, raise "
                "worker.deliveryBudgetSeconds if the work needs longer"
            )
        return text
    if state == "awaiting_approval":
        if approval is not None and approval.status == "pending":
            return (
                "publication approval pending; resolve it with "
                "`curie <local|cluster> approvals <agent> --list`"
            )
        return (
            "a tool approval is pending on this conversation; resolve it with "
            "`curie <local|cluster> approvals <agent> --list`"
        )
    if state == "publishing":
        assert publication is not None
        if lineage is not None and lineage.pr_number is not None:
            return (
                f"publication revision in progress ({publication.status}); "
                f"updating pull request #{lineage.pr_number}"
            )
        return (
            f"publication in progress ({publication.status}); the pull request "
            "has not been opened yet"
        )
    if state == "published":
        assert lineage is not None
        if _merged_completion(req, lineage, cancelled_at=cancelled_at) or (
            _merged_failure_completion(req, lineage, cancelled_at=cancelled_at)
        ):
            closed = " and closed the issue" if cancelled_at is not None else ""
            return f"completed: pull request #{lineage.pr_number} merged{closed}"
        return f"pull request #{lineage.pr_number} opened; CI and review are the next signals"
    # completed_unpublished
    if req is not None and req.terminal_cause == SETTLED_NO_CHANGE:
        answer = no_change_reason(terminal_detail)
        sentence = "nothing needs to change"
        if answer:
            sentence += f": {answer}"
        if not sentence.endswith((".", "!", "?")):
            sentence += "."
        return f"settled: {sentence} Please close the ticket if that is right."
    if publication is None:
        return "execution completed without a publication"
    return f"execution completed; publication {publication.status}, no pull request"


def _current_request(ordered: Sequence[ExecutionRequest]) -> ExecutionRequest | None:
    """Prefer the live run, then the last revision that reached execution.

    A revision refused because its pull request closed never ran, so its
    cancellation must not replace the preceding completed run's outcome.
    """

    active = next(
        (req for req in reversed(ordered) if req.status in _ACTIVE_REQUEST_STATUSES),
        None,
    )
    if active is not None:
        return active
    return next(
        (
            req
            for req in reversed(ordered)
            if not (req.status == "cancelled" and req.terminal_cause == "lineage_closed")
        ),
        ordered[-1] if ordered else None,
    )


def derive_outcome(
    item: WorkItem,
    requests: Sequence[ExecutionRequest],
    lineage: ThreadPublicationLineage | None,
    publication: Publication | None,
    approval: Approval | None,
    pending_turn_approval: bool,
    now: datetime,
    *,
    issue_url: str,
    observation: FactoryCiObservation | None = None,
    memory_rule_numbers: Sequence[int] = (),
    question_round_outstanding: bool = False,
    terminal_detail: str | None = None,
) -> WorkItemOutcomeOut:
    """Derive one operator view. Pure: no I/O. ``ci`` is left null.

    ``memory_rule_numbers`` are the WorkItem's pinned learned rule numbers,
    read from its snapshot by the caller.
    """

    ordered = sorted(requests, key=lambda r: r.sequence)
    req = _current_request(ordered)
    owns_lineage = (
        lineage is not None
        and item.publication_lineage_id is not None
        and item.publication_lineage_id == lineage.id
    )
    failed_or_expired_merged = (
        owns_lineage
        and _merged_failure_completion(req, lineage, cancelled_at=item.cancelled_at)
    )
    merge_closed_for_failed_or_expired = (
        owns_lineage
        and req is not None
        and req.status in {"failed", "expired"}
        and lineage is not None
        and lineage.status == "merged"
        and lineage.pr_number is not None
        and item.cancelled_at is not None
        and _close_matches_observed_merge(item.cancelled_at, lineage.updated_at)
    )
    state: WorkItemOutcomeState
    if req is None:
        state = "cancelled" if item.cancelled_at is not None else "waiting"
    elif req.status == "queued":
        state = "queued"
    elif req.status == "cancellation_requested":
        state = "cancellation_requested"
    elif req.status == "waiting":
        state = "waiting"
    elif req.status == "running" and (
        (approval is not None and approval.status == "pending") or pending_turn_approval
    ):
        # Publication and tool approvals happen while the execution is still
        # running. Completion is refused until a pull request is open.
        state = "awaiting_approval"
    elif (
        req.status == "running"
        and publication is not None
        and publication.status in _PUBLISHING
    ):
        state = "publishing"
    elif (
        req.status == "running"
        and publication is not None
        and publication.status == "denied"
    ):
        state = "completed_unpublished"
    elif req.status == "running":
        state = "running"
    elif req.status == "cancelled" or (
        item.cancelled_at is not None
        and not _merged_completion(req, lineage, cancelled_at=item.cancelled_at)
        and not merge_closed_for_failed_or_expired
    ):
        state = "cancelled"
    elif failed_or_expired_merged:
        state = "published"
    elif req.status == "expired":
        state = "expired"
    elif req.status == "failed":
        state = "failed"
    elif (approval is not None and approval.status == "pending") or pending_turn_approval:
        state = "awaiting_approval"
    elif publication is not None and publication.status in _PUBLISHING:
        state = "publishing"
    elif lineage is not None and lineage.pr_number is not None:
        state = "published"
    else:
        state = "completed_unpublished"

    observed_completion = (
        observation is not None
        and observation.status == "completed"
        and req is not None
        and observation.request_id == req.id
        and item.cancelled_at is None
        and lineage is not None
        and lineage.status == "open"
        and observation.lineage_id == lineage.id
        and observation.head_sha == lineage.head_sha
    )
    if observed_completion:
        state = "published"

    snapshot = next(
        (
            r
            for r in reversed(ordered)
            if req is not None and r.sequence <= req.sequence and r.objective is not None
        ),
        None,
    )
    objective = snapshot.objective if snapshot is not None else None
    truncated = objective is not None and len(objective) > OBJECTIVE_LIMIT
    pr = (
        WorkItemPrOut(
            number=lineage.pr_number, url=lineage.pr_url or "", status=lineage.status
        )
        if lineage is not None and lineage.pr_number is not None
        else None
    )
    latest_req = ordered[-1] if ordered else None
    waiting_on_people = (
        latest_req is not None
        and state not in {"cancelled", "failed", "expired"}
        and is_waiting_on_answers(
            latest_req.status,
            latest_req.terminal_cause,
            item.cancelled_at,
            round_outstanding=question_round_outstanding,
        )
    )
    return WorkItemOutcomeOut(
        id=item.id,
        agent_id=item.agent_id,
        origin="selected" if item.trigger_label is not None else "unknown",
        origin_workflow_id=None,
        tracker=WorkItemTrackerOut(
            kind=item.tracker_kind,
            host=item.tracker_host,
            scope_id=item.tracker_scope_id,
            issue_id=item.tracker_issue_id,
            display_key=item.tracker_display_key,
            url=issue_url,
        ),
        repository=WorkItemRepositoryOut(
            code_host_kind=item.code_host_kind,
            host=item.code_host_host,
            project_id=item.repository_project_id,
            path=item.repository_path,
        ),
        cancelled_at=item.cancelled_at,
        created_at=item.created_at,
        updated_at=item.updated_at,
        state=state,
        actionable_cause=(
            "ci_observed_after_run"
            if observed_completion
            else _cause(
                state,
                req,
                lineage,
                publication,
                approval,
                now,
                cancelled_at=item.cancelled_at,
                terminal_detail=terminal_detail,
            )
        ),
        objective=objective[:OBJECTIVE_LIMIT] if objective is not None else None,
        objective_truncated=truncated,
        requester=snapshot.requester if snapshot is not None else None,
        pr=pr,
        publication=(
            WorkItemPublicationOut(
                status=publication.status,
                revision_number=publication.revision_number,
                approval_status=approval.status if approval is not None else None,
            )
            if publication is not None
            else None
        ),
        correctness=WorkItemCorrectnessOut(),
        ci=None,
        ci_observation=(
            WorkItemCiObservationOut(
                status=cast(
                    Literal["observing", "completed", "expired", "invalidated"], observation.status
                ),
                head_sha=observation.head_sha,
                reason=observation.reason,
                created_at=observation.created_at,
                expires_at=observation.expires_at,
                observed_at=observation.observed_at,
            )
            if observation is not None
            else None
        ),
        requests=[_request_view(r) for r in ordered],
        tenant_id=item.tenant_id,
        model_auth_mode=mode_of(item.model_auth_mode),
        owner_principal_id=item.owner_principal_id,
        enrollment_generation=item.enrollment_generation,
        requester_principal_id=item.requester_principal_id,
        coding_instructions=metadata(item),
        memory_rules=memory_rules_admission.metadata(item, memory_rule_numbers),
        automatic_retries_used=item.automatic_retries_used,
        automatic_retry_limit=AUTOMATIC_RETRY_LIMIT,
        waiting_on_people=waiting_on_people,
    )


_ABSENT_AT_RE = re.compile(r"(?:^|\s)absent_at=(\S+)")


def _safe_termination(observation: str | None) -> str | None:
    """Project a raw termination observation to a fixed, safe form.

    The raw string carries the observer (the runtime owner) and runtime object
    names; only the fact of the observation and its absence time are exposed.
    """

    if observation is None:
        return None
    match = _ABSENT_AT_RE.search(observation)
    if match is not None:
        try:
            absent_at = datetime.fromisoformat(match.group(1)).isoformat()
        except ValueError:
            absent_at = None
        if absent_at is not None:
            return f"runtime termination observed; absent at {absent_at}"
    return "runtime termination observed"


def _request_view(req: ExecutionRequest) -> WorkItemRequestOut:
    return WorkItemRequestOut(
        sequence=req.sequence,
        status=req.status,
        created_at=req.created_at,
        wait_deadline=req.wait_deadline,
        started_at=req.started_at,
        execution_deadline=req.execution_deadline,
        terminal_at=req.terminal_at,
        terminal_cause=req.terminal_cause,
        termination_observation=_safe_termination(req.termination_observation),
        capacity_deferrals=req.capacity_deferrals,
        last_deferral_reason=req.last_deferral_reason,
        last_start_failure_detail=req.last_start_failure_detail,
        tenant_id=req.tenant_id,
        model_auth_mode=mode_of(req.model_auth_mode),
        owner_principal_id=req.owner_principal_id,
        enrollment_generation=req.enrollment_generation,
        coding_instructions_selection_id=req.coding_instructions_selection_id,
        coding_instructions_evidence=evidence(req.coding_instructions_evidence),
        memory_rules_evidence=memory_rules_admission.evidence(req.memory_rules_evidence),
        retry_of_request_id=req.retry_of_request_id,
        retry_kind=(
            "owner_loss"
            if req.owner_lost_retry
            else "failure"
            if req.retry_of_request_id is not None
            else None
        ),
        dispatch_not_before=req.dispatch_due,
        blocked_on=req.blocked_on,
        resource_gate=(
            None
            if req.resource_gate is None
            else ResourceGateOut.model_validate(
                {
                    key: req.resource_gate.get(key)
                    for key in ("condition", "dimension", "volume", "failed_limit")
                }
            )
        ),
        retry_safety=cast(RetrySafety | None, req.retry_safety),
    )


# --- loaders -------------------------------------------------------------------


def _pick_lineage(
    item: WorkItem, lineages: Iterable[ThreadPublicationLineage]
) -> ThreadPublicationLineage | None:
    """The linked lineage when set; otherwise the conversation's lineage for the
    same agent and repository, open first, then newest for older unlinked rows."""

    candidates = list(lineages)
    if item.publication_lineage_id is not None:
        return next((x for x in candidates if x.id == item.publication_lineage_id), None)
    matching = [
        x
        for x in candidates
        if x.agent_id == item.agent_id
        and x.conversation_id == item.conversation_id
        and x.repo_full_name.lower() == item.repository_path.lower()
    ]
    if not matching:
        return None
    return max(matching, key=lambda x: (x.status == "open", x.created_at))


async def _views(
    session: AsyncSession, items: Sequence[WorkItem], settings: Settings
) -> list[tuple[WorkItemOutcomeOut, ThreadPublicationLineage | None]]:
    if not items:
        return []
    now = (await session.execute(select(func.now()))).scalar_one()
    ids = [item.id for item in items]
    scheduled: dict[uuid.UUID, FactoryScheduledItem] = {}
    for scheduled_row in (
        await session.scalars(
            select(FactoryScheduledItem).where(FactoryScheduledItem.work_item_id.in_(ids))
        )
    ).all():
        assert scheduled_row.work_item_id is not None
        scheduled[scheduled_row.work_item_id] = scheduled_row
    work_type_rows: dict[uuid.UUID, CoworkerWorkType] = {}
    work_type_ids = {item.work_type_id for item in items if item.work_type_id is not None}
    if work_type_ids:
        for loaded in (
            await session.scalars(
                select(CoworkerWorkType).where(CoworkerWorkType.id.in_(work_type_ids))
            )
        ).all():
            work_type_rows[loaded.id] = loaded
    requests: dict[uuid.UUID, list[ExecutionRequest]] = defaultdict(list)
    for req in (
        await session.scalars(
            select(ExecutionRequest).where(ExecutionRequest.work_item_id.in_(ids))
        )
    ).all():
        requests[req.work_item_id].append(req)

    linked = {i.publication_lineage_id for i in items if i.publication_lineage_id}
    lineage_rows: list[ThreadPublicationLineage] = []
    if linked:
        lineage_rows.extend(
            (
                await session.scalars(
                    select(ThreadPublicationLineage).where(
                        ThreadPublicationLineage.id.in_(linked)
                    )
                )
            ).all()
        )
    unlinked = [i for i in items if i.publication_lineage_id is None]
    if unlinked:
        lineage_rows.extend(
            (
                await session.scalars(
                    select(ThreadPublicationLineage).where(
                        ThreadPublicationLineage.agent_id.in_(
                            {i.agent_id for i in unlinked}
                        ),
                        ThreadPublicationLineage.conversation_id.in_(
                            {i.conversation_id for i in unlinked}
                        ),
                    )
                )
            ).all()
        )
    chosen = {item.id: _pick_lineage(item, lineage_rows) for item in items}

    lineage_ids = {x.id for x in chosen.values() if x is not None}
    latest_pub: dict[uuid.UUID, Publication] = {}
    if lineage_ids:
        for pub in (
            await session.scalars(
                select(Publication).where(Publication.lineage_id.in_(lineage_ids))
            )
        ).all():
            assert pub.lineage_id is not None
            current = latest_pub.get(pub.lineage_id)
            if current is None or (pub.created_at, pub.revision_number or 0) > (
                current.created_at,
                current.revision_number or 0,
            ):
                latest_pub[pub.lineage_id] = pub
    approvals: dict[uuid.UUID, Approval] = {}
    if latest_pub:
        for approval in (
            await session.scalars(
                select(Approval).where(
                    Approval.id.in_({p.approval_id for p in latest_pub.values()})
                )
            )
        ).all():
            approvals[approval.id] = approval

    pending_tuples: set[tuple[uuid.UUID, str, str, str]] = set()
    for approval in (
        await session.scalars(
            select(Approval).where(
                Approval.status == "pending",
                Approval.agent_id.in_({i.agent_id for i in items}),
            )
        )
    ).all():
        assert approval.agent_id is not None
        pending_tuples.add(
            (
                approval.agent_id,
                approval.reply_kind,
                approval.reply_channel,
                approval.conversation_id,
            )
        )

    sequences = {req.id: req.sequence for rows in requests.values() for req in rows}
    comments: dict[uuid.UUID, list[FactoryStatusComment]] = defaultdict(list)
    for comment in (
        await session.scalars(
            select(FactoryStatusComment).where(FactoryStatusComment.work_item_id.in_(ids))
        )
    ).all():
        comments[comment.work_item_id].append(comment)
    latest: dict[uuid.UUID, ExecutionRequest] = {
        item_id: max(rows, key=lambda r: r.sequence) for item_id, rows in requests.items() if rows
    }
    latest_comment: dict[uuid.UUID, FactoryStatusComment] = {}
    for item_id, req in latest.items():
        row = next((c for c in comments[item_id] if c.execution_request_id == req.id), None)
        if row is not None:
            latest_comment[item_id] = row
    reports: dict[uuid.UUID, list[ExecutionRequestPhaseReport]] = defaultdict(list)
    progressed = {latest[item_id].id for item_id in latest_comment}
    if progressed:
        for report in (
            await session.scalars(
                select(ExecutionRequestPhaseReport)
                .where(ExecutionRequestPhaseReport.execution_request_id.in_(progressed))
                .order_by(ExecutionRequestPhaseReport.id)
            )
        ).all():
            reports[report.execution_request_id].append(report)

    observations = {
        row.request_id: row
        for row in (
            await session.scalars(
                select(FactoryCiObservation).where(FactoryCiObservation.work_item_id.in_(ids))
            )
        ).all()
    }
    maintenance: dict[uuid.UUID, list[WorkItemMaintenanceEventOut]] = defaultdict(list)
    for event in await session.scalars(
        select(FactoryMaintenanceEvent)
        .where(FactoryMaintenanceEvent.work_item_id.in_(ids))
        .order_by(FactoryMaintenanceEvent.id)
    ):
        maintenance[event.work_item_id].append(
            WorkItemMaintenanceEventOut(
                id=event.id,
                recorded_at=event.recorded_at,
                lineage_id=event.lineage_id,
                source_request_id=event.source_request_id,
                repair_request_id=event.repair_request_id,
                reason=event.reason,
                outcome=event.outcome,
                head_sha=event.head_sha,
                base_ref=event.base_ref,
                base_sha=event.base_sha,
            )
        )
    pinned_rules = await memory_rules_admission.rule_numbers(session, ids)
    question_candidates = [
        (item.id, latest[item.id].id)
        for item in items
        if item.cancelled_at is None
        and item.id in latest
        and questions_asked_completion(latest[item.id].status, latest[item.id].terminal_cause)
    ]
    outstanding_rounds = await outstanding_question_rounds(session, question_candidates)
    views = []
    for item in items:
        item_requests = requests.get(item.id, [])
        current_request = _current_request(sorted(item_requests, key=lambda r: r.sequence))
        pending_turn = (
            current_request is not None
            and current_request.reply_kind is not None
            and current_request.reply_address is not None
            and current_request.reply_conversation_id is not None
            and (
                item.agent_id,
                current_request.reply_kind,
                current_request.reply_address,
                current_request.reply_conversation_id,
            )
            in pending_tuples
        )
        lineage = chosen[item.id]
        chosen_pub = latest_pub.get(lineage.id) if lineage is not None else None
        current_comment = next(
            (
                comment
                for comment in comments.get(item.id, ())
                if current_request is not None
                and comment.execution_request_id == current_request.id
            ),
            None,
        )
        view = derive_outcome(
            item,
            item_requests,
            lineage,
            chosen_pub,
            approvals.get(chosen_pub.approval_id) if chosen_pub is not None else None,
            pending_turn,
            now,
            issue_url=tracker_issue_url(settings, item.tracker_issue, item.repository),
            observation=observations.get(current_request.id) if current_request else None,
            memory_rule_numbers=pinned_rules.get(item.id, ()),
            question_round_outstanding=item.id in outstanding_rounds,
            terminal_detail=(
                current_comment.detail if current_comment is not None else None
            ),
        )
        origin = scheduled.get(item.id)
        if origin is not None:
            view.origin = "ci_signal"
            view.origin_workflow_id = origin.wrapper_workflow_id
        view.team_id = item.team_id
        view.autonomy_level_at_intake = item.autonomy_level_at_intake
        if item.work_type_id is not None and item.work_type_source in (
            "admitted",
            "derived_backfill",
        ):
            work_type = work_type_rows.get(item.work_type_id)
            if work_type is not None and work_type.team_id == item.team_id:
                view.work_type = WorkItemWorkTypeOut(
                    id=work_type.id,
                    slug=work_type.slug,
                    name=work_type.name,
                    source=cast(Literal["admitted", "derived_backfill"], item.work_type_source),
                )
        view.title = _title(comments[item.id], sequences)
        view.maintenance_history = maintenance[item.id]
        comment_row = latest_comment.get(item.id)
        if comment_row is not None:
            req = latest[item.id]
            view.progress = _progress(comment_row, reports[req.id], req)
        views.append((view, lineage))
    return views


def _title(rows: Sequence[FactoryStatusComment], sequences: dict[uuid.UUID, int]) -> str | None:
    """The subject title of the work item's most recent status comment row."""

    if not rows:
        return None
    newest = max(
        rows,
        key=lambda row: (row.created_at, sequences.get(row.execution_request_id, 0)),
    )
    return newest.subject_title


def _progress(
    row: FactoryStatusComment,
    reports: Sequence[ExecutionRequestPhaseReport],
    req: ExecutionRequest,
) -> WorkItemProgressOut:
    """The status card's phase view for one request, as explicit fields."""

    view = phase_view(
        row.declaration or {"phases": [], "loops": []},
        reports,
        req.status,
        req.terminal_cause,
    )
    slots = view.stages if view.staged else view.phases
    return WorkItemProgressOut(
        current=view.current,
        note=next(
            (
                report.note
                for report in reversed(reports)
                if report.phase != VERIFICATION_PREFLIGHT_PHASE and report.note
            ),
            None,
        ),
        stages=[
            WorkItemStageOut(
                id=slot.id,
                label=slot.label,
                state=slot.state,
                round_label=slot.round_label,
            )
            for slot in slots
        ],
    )


async def load_outcomes(
    session: AsyncSession,
    *,
    agent_id: uuid.UUID | None,
    limit: int,
    settings: Settings,
    tenant_id: uuid.UUID | None = None,
) -> tuple[list[WorkItemOutcomeOut], bool]:
    """Newest-updated first; fetches ``limit + 1`` to report truncation.

    When ``tenant_id`` is set (a principal-bound console session), rows are
    filtered in SQL by ``WorkItem.tenant_id == tenant_id`` before any limit or
    projection runs, excluding both other tenants' items and legacy rows whose
    ``tenant_id`` is NULL.
    """

    query = select(WorkItem).order_by(WorkItem.updated_at.desc(), WorkItem.id)
    if tenant_id is not None:
        query = query.where(WorkItem.tenant_id == tenant_id)
    if agent_id is not None:
        query = query.where(WorkItem.agent_id == agent_id)
    items = list((await session.scalars(query.limit(limit + 1))).all())
    truncated = len(items) > limit
    views = await _views(session, items[:limit], settings)
    return [view for view, _ in views], truncated


async def load_outcome(
    session: AsyncSession,
    work_item_id: uuid.UUID,
    *,
    agent_id: uuid.UUID | None,
    settings: Settings,
    tenant_id: uuid.UUID | None = None,
    include_decision: bool = True,
) -> tuple[WorkItemOutcomeOut, WorkItem, ThreadPublicationLineage | None] | None:
    """None when missing, scoped to another agent, or outside ``tenant_id``, so
    all three 404 identically without loading or projecting any related rows.

    ``tenant_id`` is the tenant of a principal-bound console session, or None
    for the platform key and login-code console sessions. Filtering in SQL on
    ``WorkItem.tenant_id == tenant_id`` excludes both foreign-tenant rows and
    legacy ``tenant_id IS NULL`` rows before ``_views`` or decision reads run.
    """

    query = select(WorkItem).where(WorkItem.id == work_item_id)
    if tenant_id is not None:
        query = query.where(WorkItem.tenant_id == tenant_id)
    if agent_id is not None:
        query = query.where(WorkItem.agent_id == agent_id)
    item = await session.scalar(query)
    if item is None:
        return None
    ((view, lineage),) = await _views(session, [item], settings)
    if include_decision:
        found = await factory_decisions.decision_view(session, item.id)
        view.decision = None if found is None else decision_out(found, view.tracker.url)
    return view, item, lineage


def _level_out(level: AutonomyLevel) -> FactoryDecisionLevelOut:
    described = LEVELS[level]
    return FactoryDecisionLevelOut(
        level=int(level), name=described.name, permits=described.description
    )


def decision_out(view: factory_decisions.DecisionView, issue_url: str) -> WorkItemDecisionOut:
    """The console's view of one decision: an allowlist that never carries the
    evidence, the approved paths or the patch digest."""

    required = view.required_level
    repository = view.workflow.repository
    outcome = None
    if view.choice is not None and view.actor is not None and view.resolved_at is not None:
        assert view.surface is not None
        outcome = FactoryDecisionOutcomeOut(
            choice=view.choice,
            actor=FactoryDecisionActorOut(id=view.actor.id, login=view.actor.login),
            surface=view.surface,
            resolved_at=view.resolved_at,
            policy_version=view.policy_version,
        )
    return WorkItemDecisionOut(
        id=view.id,
        url=(
            f"{issue_url}#issuecomment-{view.github_comment_id}"
            if view.github_comment_state == "posted" and view.github_comment_id
            else None
        ),
        reference=view.reference,
        question_version=view.question_version,
        state=view.state,
        category=view.category,
        required_level="unknown" if required == "unknown" else int(required),
        offered=list(view.offered),
        effective=FactoryDecisionEffectiveOut(
            level=int(view.effective.level),
            name=LEVELS[view.effective.level].name,
            source=view.effective.source,
            policy_version=view.effective.version,
        ),
        proposed=None if required == "unknown" else _level_out(required),
        workflow=FactoryDecisionWorkflowOut(
            repository=FactoryDecisionRepositoryOut(
                kind=repository.kind,
                host=repository.host,
                project_id=repository.project_id,
                path=repository.path,
            ),
            workflow_id=view.workflow.workflow_id,
        ),
        outcome=outcome,
    )


async def observe_ci(
    code_host: CodeHost | None,
    settings: Settings,
    lineage: ThreadPublicationLineage | None,
    work_item: WorkItem,
    *,
    repository: RepositoryRef,
) -> WorkItemCiOut:
    """CI on the lineage's published head, live and never persisted.

    Every failure is ``unavailable`` with the code host's fixed reason code,
    which never carries a response body, header, URL or token. ``code_host``
    is None when the install configures no code host entry for the stored
    ``repository``, the one the caller chose ``code_host`` by.
    """

    if lineage is None or lineage.pr_number is None:
        return WorkItemCiOut(state="not_applicable", reason="no_pull_request")
    head_sha = lineage.head_sha
    if not isinstance(head_sha, str) or not _SHA.fullmatch(head_sha):
        return WorkItemCiOut(state="unavailable", reason="no_head_sha", observed_at=_now())
    if code_host is None:
        return WorkItemCiOut(
            state="unavailable",
            reason="app_not_configured",
            head_sha=head_sha,
            observed_at=_now(),
        )
    try:
        rollup = await code_host.observe_ci(repository, head_sha)
    except ForgeError as exc:
        return WorkItemCiOut(
            state="unavailable",
            reason=str(exc) or "unavailable",
            head_sha=head_sha,
            observed_at=_now(),
        )
    return WorkItemCiOut(
        state=_CI_STATES[rollup.state], reason=None, head_sha=head_sha, observed_at=_now()
    )


def _now() -> datetime:
    return datetime.now(UTC)
