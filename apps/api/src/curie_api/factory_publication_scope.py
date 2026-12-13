"""Bind scheduled publication authority to the worker-validated patch."""

from __future__ import annotations

import asyncio
import uuid
from collections.abc import Sequence
from dataclasses import dataclass
from typing import Literal

import httpx
from curie_internal.factory_scope import ChangedPath, classify_changes, load_catalog
from pydantic import TypeAdapter
from sqlalchemy import exists, select
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from . import completion_contract, coworker_policy, factory_decisions
from .config import Settings
from .crud.errors import PublicationLineageConflict
from .factory_autonomy import AutonomyLevel, BoundWorkflow, ScopeClassification
from .factory_autonomy_store import WorkflowNotEnrolled
from .factory_scope import UnparseablePatch, admits, changed_paths, combine, from_scope
from .forges import hosts
from .forges.errors import ForgeError
from .forges.types import RepositoryRef
from .github_app import GitHubAppError
from .models import (
    Agent,
    ExecutionRequest,
    FactoryScheduledItem,
    FactoryWorkItemDecision,
    Publication,
    ThreadPublicationLineage,
    WorkItem,
)
from .schemas.publications import PublicationCreate, ValidatedPublicationChange

DECISION_REQUIRED = "publication.scope_decision_required"
VERDICT_REQUIRED = "publication.scope_verdict_required"
SCOPE_WIDENED = "scope_widened_after_decision"
_READ_TIMEOUT_S = 20.0
_VERDICT_CHANGES = TypeAdapter(list[ValidatedPublicationChange])
_TERMINAL_DETAIL = "The cumulative CI repair scope could not be authorized at the admitted base."


class ScopeUnavailable(RuntimeError):
    """The actual patch could not be checked or the verdict could not be recorded."""


class ScopeDecisionRequired(Exception):
    def __init__(self, view: factory_decisions.DecisionView, *, created: bool) -> None:
        super().__init__(view.reference)
        self.view = view
        self.created = created


def _refusal() -> PublicationLineageConflict:
    return PublicationLineageConflict(
        VERDICT_REQUIRED, "The scheduled repair needs a passing scope check for this patch."
    )


def _widened() -> PublicationLineageConflict:
    return PublicationLineageConflict(f"publication.{SCOPE_WIDENED}", _TERMINAL_DETAIL)


async def _revision_lineage(
    session: AsyncSession, work_item: WorkItem, base_sha: str
) -> ThreadPublicationLineage | None:
    if work_item.publication_lineage_id is None:
        return None
    lineage = await session.get(
        ThreadPublicationLineage, work_item.publication_lineage_id, with_for_update={"read": True}
    )
    if (
        lineage is None
        or lineage.status != "open"
        or lineage.pr_number is None
        or lineage.head_sha != base_sha
        or lineage.agent_id != work_item.agent_id
        or lineage.conversation_id != work_item.conversation_id
        or lineage.repo_full_name.casefold() != work_item.repository_path.casefold()
    ):
        raise PublicationLineageConflict(
            "publication.lineage_stale",
            "the managed checkout is not at the current pull request head",
        )
    if await session.scalar(
        select(
            exists().where(
                Publication.lineage_id == lineage.id,
                Publication.status.in_(("pending", "approved", "launching", "running")),
            )
        )
    ):
        raise PublicationLineageConflict(
            "publication.revision_conflict",
            "another publication revision is still in progress for this thread",
        )
    return lineage


async def _cumulative_changes(
    session: AsyncSession,
    item: factory_decisions.GovernedItem,
    lineage: ThreadPublicationLineage,
    current: list[ChangedPath],
) -> tuple[list[ChangedPath], set[ScopeClassification]] | None:
    history = (
        await session.execute(
            select(Publication.changed_paths, ExecutionRequest.publication_scope_verdict)
            .join(ExecutionRequest, ExecutionRequest.id == Publication.execution_request_id)
            .where(
                Publication.lineage_id == lineage.id,
                Publication.status == "succeeded",
                ExecutionRequest.work_item_id == item.work_item_id,
            )
        )
    ).all()
    if not history:
        return None
    changes = set(current)
    classifications: set[ScopeClassification] = set()
    for paths, verdict in history:
        if not isinstance(verdict, dict) or verdict.get("admitted_base_sha") != item.base_sha:
            return None
        try:
            recorded = _VERDICT_CHANGES.validate_python(verdict.get("changes"))
            category = verdict.get("category")
            stored_level = verdict.get("required_level")
            if not isinstance(category, str) or (
                stored_level != "unknown" and type(stored_level) is not int
            ):
                return None
            level: AutonomyLevel | Literal["unknown"] = (
                "unknown" if stored_level == "unknown" else AutonomyLevel(stored_level)
            )
        except ValueError:
            return None
        if not set(paths) <= {change.path for change in recorded}:
            return None
        changes.update(ChangedPath(change.path, change.status) for change in recorded)
        classifications.add(ScopeClassification(category, (), level))
    return sorted(changes, key=lambda change: (change.path, change.status)), classifications


async def _decision_covers_revision(
    session: AsyncSession,
    item: factory_decisions.GovernedItem,
    changes: Sequence[ChangedPath],
    classification: ScopeClassification,
) -> bool:
    decision = FactoryWorkItemDecision
    level = classification.required_level
    return bool(
        await session.scalar(
            select(
                exists().where(
                    decision.work_item_id == item.work_item_id,
                    decision.state == factory_decisions.ALLOWED_ONCE,
                    decision.base_sha == item.base_sha,
                    decision.category == classification.category,
                    decision.required_level.is_not_distinct_from(
                        None if level == "unknown" else int(level)
                    ),
                    decision.paths_known.is_(True),
                    decision.approved_paths.contains(sorted({change.path for change in changes})),
                )
            )
        )
    )


async def _scope_widening_conflict(
    session: AsyncSession, pair: completion_contract.RuntimePair
) -> PublicationLineageConflict:
    from .workitems.lifecycle import WorkItemOutcome, terminalize_execution

    ended = await terminalize_execution(
        session,
        work_item_id=pair.work_item.id,
        request_id=pair.request.id,
        expected_work_item_version=pair.work_item.version,
        expected_request_version=pair.request.version,
        status="failed",
        cause=SCOPE_WIDENED,
        detail=_TERMINAL_DETAIL,
        ci_fix_round=None,
        extra_where=(),
        retry_safety=None,
        retry_condition=None,
        exhausted_volume=None,
        finisher="control_plane",
    )
    return _widened() if isinstance(ended, WorkItemOutcome) else _refusal()


@dataclass(frozen=True)
class LockedScopePolicy:
    """Co-worker team policy locked ``FOR SHARE`` before locking ``work_items``."""

    work_item_id: uuid.UUID
    work_type_id: uuid.UUID | None
    policy: coworker_policy.WorkTypePolicy | None


def _scheduled_workflow(scheduled_item: FactoryScheduledItem) -> BoundWorkflow:
    return BoundWorkflow(
        repository=RepositoryRef(
            kind=scheduled_item.code_host_kind,
            host=scheduled_item.code_host_host,
            project_id=scheduled_item.repository_project_id,
            path=scheduled_item.repository_path,
        ),
        workflow_id=scheduled_item.wrapper_workflow_id,
    )


async def lock_scope_policy(
    session: AsyncSession,
    *,
    agent_id: uuid.UUID,
    conversations: Sequence[str],
    request_id: uuid.UUID | None,
) -> LockedScopePolicy | None:
    """Lock ``agents FOR KEY SHARE`` then ``coworker_teams FOR SHARE`` before ``work_items``.

    Called by publication creation prior to locking ``work_items`` so that
    publication verification and decision apply never take team and work-item
    locks in opposite orders.
    """

    scheduled = (
        select(FactoryScheduledItem, WorkItem)
        .join(WorkItem, WorkItem.id == FactoryScheduledItem.work_item_id)
        .where(WorkItem.agent_id == agent_id, WorkItem.conversation_id.in_(conversations))
        .order_by(FactoryScheduledItem.created_at.desc(), FactoryScheduledItem.id.desc())
    )
    if request_id is not None:
        scheduled = scheduled.join(
            ExecutionRequest, ExecutionRequest.work_item_id == WorkItem.id
        ).where(ExecutionRequest.id == request_id)
    row = (await session.execute(scheduled.limit(1))).first()
    if row is None:
        return None
    scheduled_item, work_item = row
    await session.scalar(
        select(Agent.id).where(Agent.id == agent_id).with_for_update(read=True, key_share=True)
    )
    policy = await coworker_policy.resolve_work_type_policy_in(
        session,
        agent_id=agent_id,
        work_type_id=work_item.work_type_id,
        workflow=_scheduled_workflow(scheduled_item),
        lock="share",
    )
    return LockedScopePolicy(
        work_item_id=work_item.id,
        work_type_id=work_item.work_type_id,
        policy=policy,
    )


async def require_scope_verdict(
    session: AsyncSession,
    *,
    request: ExecutionRequest | None,
    agent_id: uuid.UUID,
    conversations: Sequence[str],
    base_sha: str,
    patch: bytes,
    locked_policy: LockedScopePolicy | None = None,
) -> None:
    """Fence every scheduled item, including a resume with no active request."""

    scheduled = (
        select(FactoryScheduledItem, WorkItem)
        .join(WorkItem, WorkItem.id == FactoryScheduledItem.work_item_id)
        .where(WorkItem.agent_id == agent_id, WorkItem.conversation_id.in_(conversations))
        .order_by(FactoryScheduledItem.created_at.desc(), FactoryScheduledItem.id.desc())
    )
    if request is not None:
        scheduled = scheduled.where(WorkItem.id == request.work_item_id)
    row = (await session.execute(scheduled.limit(1))).first()
    if row is None:
        return
    if request is None or not isinstance(verdict := request.publication_scope_verdict, dict):
        raise _refusal()
    if (
        verdict.get("reason") not in ("policy", "allowed_once")
        or verdict.get("base_sha") != base_sha
        or verdict.get("patch_sha256") != factory_decisions.patch_sha256(patch)
        or verdict.get("runtime_epoch") != request.runtime_epoch
    ):
        raise _refusal()
    if verdict["reason"] == "policy":
        scheduled_item, work_item = row
        if locked_policy is not None:
            if (
                locked_policy.work_item_id != work_item.id
                or locked_policy.work_type_id != work_item.work_type_id
            ):
                raise _refusal()
            policy = locked_policy.policy
        else:
            policy = await coworker_policy.resolve_work_type_policy_in(
                session,
                agent_id=agent_id,
                work_type_id=work_item.work_type_id,
                workflow=_scheduled_workflow(scheduled_item),
                lock="share",
            )
        verdict_version = verdict.get("policy_version")
        if (
            policy is None
            or type(verdict_version) is not int
            or policy.effective.version != verdict_version
            or verdict.get("team_id") != str(policy.team_id)
            or verdict.get("work_type_id") != str(policy.work_type_id)
        ):
            raise _refusal()


async def _running_at_epoch(
    session: AsyncSession, pair: completion_contract.RuntimePair, epoch: int
) -> bool:
    from .workitems.lifecycle import database_now

    request = pair.request
    now = await database_now(session)
    return (
        pair.work_item.cancelled_at is None
        and request.status == "running"
        and request.runtime_epoch == epoch
        and bool(request.runtime_owner)
        and request.runtime_heartbeat_expires_at is not None
        and request.runtime_heartbeat_expires_at > now
        and request.execution_deadline is not None
        and request.execution_deadline > now
    )


async def record_scope_verdict(
    sessions: async_sessionmaker[AsyncSession],
    settings: Settings,
    client: httpx.AsyncClient,
    data: PublicationCreate,
    patch: bytes,
    *,
    agent_id: uuid.UUID,
    conversation_id: str,
) -> None:
    """Classify from the validated changes before any publication can be created."""

    request_id = data.work_item_request_id
    epoch = data.work_item_runtime_epoch
    validated = data.validated_changes
    if request_id is None or epoch is None or validated is None:
        return
    governed = factory_decisions.governed_work_items(settings)
    try:
        async with sessions() as session:
            pair = await completion_contract.load_pair(session, request_id)
            if (
                pair is None
                or pair.work_item.agent_id != agent_id
                or pair.work_item.conversation_id != conversation_id
                or pair.work_item.repository_path.casefold() != data.repo_full_name.casefold()
            ):
                return
            if (
                pair.request.runtime_epoch == epoch
                and pair.request.status == "failed"
                and pair.request.terminal_cause == SCOPE_WIDENED
            ):
                raise _widened()
            if not await _running_at_epoch(session, pair, epoch):
                return
            item = await governed.lookup(session, pair.work_item.id)
            if item is None:
                return
            pre_work_type_id = pair.work_item.work_type_id
            prior = await factory_decisions.decision_view(session, pair.work_item.id)
        if prior is not None and prior.asking_request_id == request_id:
            raise ScopeDecisionRequired(prior, created=False)
        try:
            paths = set(changed_paths(patch)) if patch else set()
        except UnparseablePatch:
            raise _refusal() from None
        if (
            len(validated) != len(data.changed_paths)
            or paths != {change.path for change in validated}
            or paths != set(data.changed_paths)
        ):
            raise _refusal()
        changes = [ChangedPath(change.path, change.status) for change in validated]
        async with asyncio.timeout(_READ_TIMEOUT_S):
            files = hosts.governed_base_files(
                settings,
                client,
                item.repository,
                item.installation_id,
                timeout_s=_READ_TIMEOUT_S,
            )(item.repository, item.base_sha)
            catalog = await load_catalog(files.read)
        created = False

        async def note_created(
            _session: AsyncSession, _view: factory_decisions.DecisionView
        ) -> None:
            nonlocal created
            created = True

        async with sessions.begin() as session:
            await session.scalar(
                select(Agent.id)
                .where(Agent.id == agent_id)
                .with_for_update(read=True, key_share=True)
            )
            policy = await coworker_policy.resolve_work_type_policy_in(
                session,
                agent_id=item.factory,
                work_type_id=pre_work_type_id,
                workflow=item.workflow,
                lock="share",
            )
            if policy is None:
                raise WorkflowNotEnrolled(
                    f"{item.workflow!r} is not enrolled in factory {item.factory}"
                )
            pair = await completion_contract.load_pair(session, request_id, lock=True)
            if (
                pair is None
                or pair.work_item.id != item.work_item_id
                or pair.work_item.work_type_id != pre_work_type_id
                or not await _running_at_epoch(session, pair, epoch)
                or await governed.lookup(session, item.work_item_id) != item
            ):
                raise _refusal()
            prior = await factory_decisions.decision_view(session, item.work_item_id)
            if prior is not None and prior.asking_request_id == request_id:
                raise ScopeDecisionRequired(prior, created=False)
            if prior is not None and prior.outstanding:
                return
            lineage = await _revision_lineage(session, pair.work_item, data.base_sha)
            effective = policy.effective
            if lineage is None:
                if data.base_sha != item.base_sha:
                    raise _refusal()
                classification = from_scope(classify_changes(catalog, changes))
                if (
                    prior is not None
                    and prior.continuation_request_id == request_id
                    and prior.base_sha == data.base_sha
                    and prior.paths_known
                    and paths <= set(prior.approved_paths)
                ):
                    classification = combine(
                        classification,
                        ScopeClassification(prior.category, prior.evidence, prior.required_level),
                    )
                result = await factory_decisions.propose_scope(
                    session,
                    request_id=request_id,
                    item=item,
                    classification=classification,
                    effective=effective,
                    patch=patch,
                    base_sha=data.base_sha,
                    on_change=(note_created,),
                    resolved_policy=policy,
                )
            else:
                cumulative = await _cumulative_changes(session, item, lineage, changes)
                if cumulative is None:
                    raise await _scope_widening_conflict(session, pair)
                changes, prior_classifications = cumulative
                classification = from_scope(classify_changes(catalog, changes))
                for prior_scope in prior_classifications:
                    classification = combine(classification, prior_scope)
                if admits(effective.level, classification):
                    result = factory_decisions.Proceed(reason="policy", effective=effective)
                elif await _decision_covers_revision(session, item, changes, classification):
                    result = factory_decisions.Proceed(reason="allowed_once", effective=effective)
                else:
                    raise await _scope_widening_conflict(session, pair)
            if isinstance(result, factory_decisions.Proceed):
                pair.request.publication_scope_verdict = {
                    "base_sha": data.base_sha,
                    "admitted_base_sha": item.base_sha,
                    "changes": [
                        {"path": change.path, "status": change.status} for change in changes
                    ],
                    "patch_sha256": factory_decisions.patch_sha256(patch),
                    "runtime_epoch": epoch,
                    "reason": result.reason,
                    "category": classification.category,
                    "required_level": classification.required_level,
                    "policy_version": effective.version,
                    "team_id": str(policy.team_id),
                    "work_type_id": str(policy.work_type_id),
                }
        if isinstance(result, factory_decisions.DecisionPending):
            raise ScopeDecisionRequired(result.view, created=created)
    except (factory_decisions.AskingRequestClosed, factory_decisions.DecisionNotFound):
        raise _refusal() from None
    except (
        ForgeError,
        GitHubAppError,
        WorkflowNotEnrolled,
        SQLAlchemyError,
        httpx.HTTPError,
        TimeoutError,
        OSError,
    ) as exc:
        raise ScopeUnavailable from exc
