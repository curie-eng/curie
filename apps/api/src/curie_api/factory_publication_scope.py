"""Bind scheduled publication authority to the worker-validated patch."""

from __future__ import annotations

import asyncio
import uuid
from collections.abc import Sequence

import httpx
from curie_internal.factory_scope import ChangedPath, classify_changes, load_catalog
from sqlalchemy import exists, select
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from . import completion_contract, factory_decisions
from .config import Settings
from .crud.errors import PublicationLineageConflict
from .factory_autonomy import ScopeClassification
from .factory_autonomy_store import PostgresPolicySettings, WorkflowNotEnrolled
from .factory_scope import combine, from_scope
from .forges import hosts
from .forges.errors import ForgeError
from .github_app import GitHubAppError
from .models import Agent, ExecutionRequest, FactoryAutonomyPolicy, FactoryScheduledItem, WorkItem
from .schemas.publications import PublicationCreate

DECISION_REQUIRED = "publication.scope_decision_required"
VERDICT_REQUIRED = "publication.scope_verdict_required"
_READ_TIMEOUT_S = 20.0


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


async def require_scope_verdict(
    session: AsyncSession,
    *,
    request: ExecutionRequest | None,
    agent_id: uuid.UUID,
    conversations: Sequence[str],
    base_sha: str,
    patch: bytes,
) -> None:
    """Fence every scheduled item, including a resume with no active request."""

    scheduled = (
        select(FactoryScheduledItem.id)
        .join(WorkItem, WorkItem.id == FactoryScheduledItem.work_item_id)
        .where(WorkItem.agent_id == agent_id, WorkItem.conversation_id.in_(conversations))
    )
    if request is not None:
        scheduled = scheduled.where(WorkItem.id == request.work_item_id)
    if not await session.scalar(select(exists(scheduled))):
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
        version = await session.scalar(
            select(FactoryAutonomyPolicy.version)
            .where(FactoryAutonomyPolicy.agent_id == agent_id)
            .with_for_update(read=True)
        )
        if version is None or version != verdict.get("policy_version"):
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
                or not await _running_at_epoch(session, pair, epoch)
            ):
                return
            item = await governed.lookup(session, pair.work_item.id)
            if item is None:
                return
            prior = await factory_decisions.decision_view(session, pair.work_item.id)
        if prior is not None and prior.asking_request_id == request_id:
            raise ScopeDecisionRequired(prior, created=False)
        if (
            data.base_sha != item.base_sha
            or len(validated) != len(data.changed_paths)
            or {change.path for change in validated} != set(data.changed_paths)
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
            classification = from_scope(classify_changes(await load_catalog(files.read), changes))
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
            pair = await completion_contract.load_pair(session, request_id, lock=True)
            if (
                pair is None
                or pair.work_item.id != item.work_item_id
                or not await _running_at_epoch(session, pair, epoch)
                or await governed.lookup(session, item.work_item_id) != item
            ):
                raise _refusal()
            prior = await factory_decisions.decision_view(session, item.work_item_id)
            if prior is not None and prior.asking_request_id == request_id:
                raise ScopeDecisionRequired(prior, created=False)
            if prior is not None and prior.outstanding:
                return
            if (
                prior is not None
                and prior.continuation_request_id == request_id
                and prior.base_sha == data.base_sha
                and prior.paths_known
                and set(data.changed_paths) <= set(prior.approved_paths)
            ):
                classification = combine(
                    classification,
                    ScopeClassification(prior.category, prior.evidence, prior.required_level),
                )
            effective = await PostgresPolicySettings(sessions).resolve_in(
                session, item.factory, item.workflow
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
            )
            if isinstance(result, factory_decisions.Proceed):
                pair.request.publication_scope_verdict = {
                    "base_sha": data.base_sha,
                    "patch_sha256": factory_decisions.patch_sha256(patch),
                    "runtime_epoch": epoch,
                    "reason": result.reason,
                    "category": classification.category,
                    "policy_version": effective.version,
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
