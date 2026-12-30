"""A stopped factory run started again from its mapped Slack thread.

A run that failed or expired waits for a person, and the only way to start it
again used to be on the ticket: remove the factory label and add it back. A
threaded mention of the app that says only ``restart`` (or ``start again``) does
the same here. It admits the request the label would admit
(`github_factory.restart_facts`, `workitem_dispatch.readmit`): a new run from the
beginning, which no automatic retry allowance pays for or gives back (ADR 0269).

The text carries nothing into the run. It only selects this path, so guidance
for a run that ended without a pull request is still refused (ADR 0291 decision
3), and any longer message is handled as before.

`restart` runs inside the steer route after the decision replies and before an
answer. In order:

1. `_state_refusal`: only the newest request's own failure or expiry is a stop
   that needs a person, and the message must be written after it. A run that has
   a pull request is not started over. While it is open, a mention asks for a
   revision, and adding the label again would continue it too (ADR 0208). Once
   it is closed, no later run of the ticket can publish.
2. `factory_slack_ticket` decides who the person is and whether they may, as for
   an answer: a linked account with current write access, an open ticket, and
   the label still on it. A personal run also needs its owner (ADR 0291), and a
   ticket with two factory labels is refused as the label is (ADR 0215).
3. Under the identity, issue and WorkItem locks the first step and the person
   are checked again, and the request is admitted in the same transaction. So
   of two people who ask at once the second finds the first one's run.

The request's id is derived from the Slack message, so a redelivery, or another
event for the same message, finds the run it already started.
"""

from __future__ import annotations

import logging
import re
import uuid
from typing import Final

import httpx
from curie_internal.slack_mention_receipt import SlackMentionReceipt
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from . import (
    factory_decisions,
    factory_questions,
    github_factory,
    identity_fence,
    workitem_dispatch,
)
from .config import Settings
from .factory_slack import SlackSource, owner_refusal_for, thread_mapping
from .factory_slack_ticket import (
    TICKET_ONLY,
    on_github_ticket,
    sender_changed,
    ticket_account,
    ticket_labels,
    ticket_refusal,
    ticket_sender,
    ticket_url,
    written_at,
)
from .forges.registry import ForgeRegistry, forges_registry
from .forges.surfaces import SURFACE_KIND, agent_binding, bound_labels
from .forges.types import GITHUB
from .models import ExecutionRequest, FactoryQuestionRound, ThreadPublicationLineage, WorkItem
from .publication_truth import conversation_pr_lineage_id
from .schemas.workitems import FactorySlackSteerOut
from .workitems.lifecycle import WorkItemOutcome

__all__ = ["asks_restart", "restart", "restart_request_id"]

logger = logging.getLogger(__name__)

# The reasons of ``restart_refused`` this module gives; the worker words each one.
RUNNING: Final = "running"
WAITING: Final = "waiting"
WAITING_FOR_ANSWER: Final = "waiting_for_answer"
WAITING_FOR_DECISION: Final = "waiting_for_decision"
PULL_REQUEST_OPEN: Final = "pull_request_open"
PULL_REQUEST_UNLINKED: Final = "pull_request_unlinked"
PULL_REQUEST_CLOSED: Final = "pull_request_closed"
LABEL_CONFLICT: Final = "label_conflict"
OWNER_MISMATCH: Final = "owner_mismatch"
COMPLETED: Final = "completed"
BEFORE_STOP: Final = "before_stop"
NOT_STOPPED: Final = "not_stopped"
AUTHORITY_CHANGED: Final = "authority_changed"

_GITHUB_SURFACE: Final = SURFACE_KIND[GITHUB]
_MENTION = re.compile(r"<@[A-Z0-9]+(?:\|[^>\n]*)?>")
_FORM = re.compile(r"(?:please )?(?:restart|start again)(?:,? please)?", re.IGNORECASE)
# What may surround the words: the notice quotes them, and people end a sentence.
_AROUND: Final = " \t\r\n,:.!\"'`*_\u201c\u201d\u2018\u2019"
_LONGEST: Final = 200


def asks_restart(body: str) -> bool:
    """Whether a mention's whole text is a request to start the run again.

    Exactly one mention, the app's own: with a second one the message is for
    somebody else too. ``Please`` is allowed; anything more is not this request.
    """

    if len(body) > _LONGEST:
        return False
    words, mentions = _MENTION.subn(" ", body)
    return mentions == 1 and _FORM.fullmatch(" ".join(words.split()).strip(_AROUND)) is not None


def restart_request_id(source: SlackSource) -> uuid.UUID:
    """One request per Slack message, whatever event delivered it."""

    return uuid.uuid5(
        uuid.NAMESPACE_URL,
        f"curie-slack://factory/restart/{source.channel_identity}/{source.channel}/"
        f"{source.message_ts}",
    )


async def _already_started(session: AsyncSession, item: WorkItem, request_id: uuid.UUID) -> bool:
    if item.readmit_request_id == request_id:
        return True
    found = await session.get(ExecutionRequest, request_id)
    return found is not None and found.work_item_id == item.id


async def _label_conflict(
    session: AsyncSession, item: WorkItem, *, registry: ForgeRegistry, client: httpx.AsyncClient
) -> bool:
    """Whether the ticket carries more than one label that starts factory work.

    Read only where several labels are bound to the repository.
    """

    bound = await bound_labels(session, registry, _GITHUB_SURFACE, item.repository_path)
    if len(bound) < 2:
        return False
    return len(bound.keys() & await ticket_labels(item, registry=registry, client=client)) > 1


async def _state_refusal(session: AsyncSession, item: WorkItem, source: SlackSource) -> str | None:
    """Why ``item`` is not a stopped run that needs a person, or None."""

    if item.cancelled_at is not None:
        return factory_questions.WORK_ITEM_CANCELLED
    asked = await session.get(FactoryQuestionRound, item.id, populate_existing=True)
    if asked is not None and asked.state == factory_questions.OUTSTANDING:
        return WAITING_FOR_ANSWER
    if await factory_decisions.has_outstanding_decision(session, item.id):
        return WAITING_FOR_DECISION
    live = set(
        await session.scalars(
            select(ExecutionRequest.status).where(
                ExecutionRequest.work_item_id == item.id,
                ExecutionRequest.status.in_(
                    ("waiting", "queued", "running", "cancellation_requested")
                ),
            )
        )
    )
    if live & {"running", "cancellation_requested"}:
        return RUNNING
    if live or item.readmit_request_id is not None:
        return WAITING
    # Any pull request of this run, linked or not: publication finds it the same way,
    # and refuses a new one beside it (`publication_truth`).
    lineage = await session.scalar(
        select(ThreadPublicationLineage)
        .where(
            ThreadPublicationLineage.id
            == conversation_pr_lineage_id(
                agent_id=item.agent_id,
                conversation_id=item.conversation_id,
                repo_full_name=item.repository_path,
            ).scalar_subquery()
        )
        .execution_options(populate_existing=True)
    )
    if lineage is not None:
        if lineage.status == "merged":
            return COMPLETED
        if lineage.status != "open":
            return PULL_REQUEST_CLOSED
        if lineage.id != item.publication_lineage_id:
            return PULL_REQUEST_UNLINKED
        return PULL_REQUEST_OPEN
    latest = await session.scalar(
        select(ExecutionRequest)
        .where(ExecutionRequest.work_item_id == item.id)
        .order_by(ExecutionRequest.sequence.desc())
        .limit(1)
        .execution_options(populate_existing=True)
    )
    if (
        latest is not None
        and latest.status == "completed"
        and latest.terminal_cause != factory_questions.QUESTIONS_ASKED
    ):
        return COMPLETED
    if latest is None or latest.status not in ("failed", "expired") or latest.terminal_at is None:
        return NOT_STOPPED
    # A message sent while the run still worked, however late it is delivered, asked
    # for nothing that is needed now.
    written = written_at(source)
    if written is None or written <= latest.terminal_at:
        return BEFORE_STOP
    return None


async def restart(
    session: AsyncSession,
    receipt: SlackMentionReceipt,
    source: SlackSource,
    *,
    settings: Settings,
    client: httpx.AsyncClient,
) -> FactorySlackSteerOut | None:
    """The outcome of a restart request, or None when the mention is not one.

    Raises `CodeHostUnavailable` when GitHub could not say whether the person may
    restart the run. Nothing has been written then, and the delivery is retried.
    """

    if not asks_restart(receipt.body):
        return None
    registry = forges_registry(settings)
    request_id = restart_request_id(source)

    def started(*, replayed: bool) -> FactorySlackSteerOut:
        return FactorySlackSteerOut(
            outcome="restart_started", request_id=str(request_id), replayed=replayed
        )

    async with AsyncSession(bind=session.bind, expire_on_commit=False) as reader:
        mapping = await thread_mapping(reader, source)
        item = None if mapping is None else await reader.get(WorkItem, mapping[0])
        if mapping is None or item is None:
            return None
        role = mapping[1]

        def refused(reason: str) -> FactorySlackSteerOut:
            logger.info(
                "factory slack restart refused reason=%s work_item=%s message=%s",
                reason,
                item.id,
                source.message_ts,
            )
            return FactorySlackSteerOut(
                outcome="restart_refused",
                reason=reason,
                ticket_url=ticket_url(registry, item, role),
            )

        if await _already_started(reader, item, request_id):
            return started(replayed=True)
        if not on_github_ticket(item):
            return refused(TICKET_ONLY)
        refusal = await _state_refusal(reader, item, source)
        if refusal is not None:
            return refused(refusal)
        sender = await ticket_sender(
            reader, source, item, mapping, settings=settings, registry=registry, client=client
        )
        if isinstance(sender, str):
            return refused(sender)
        # First of all: connecting a plan of their own would not help anybody else.
        if (
            item.model_auth_mode == "personal"
            and sender.principal_id != item.owner_principal_id
        ):
            return refused(OWNER_MISMATCH)
        owner = await owner_refusal_for(
            reader, item, sender.principal_id, settings.factory_model_auth_mode, voice=False
        )
        # The owner may come back with a newer enrollment; admission takes it over.
        if owner is not None and owner.reason != "enrollment_generation_mismatch":
            return refused(owner.reason)

    account = await ticket_account(sender, registry=registry, client=client)
    if isinstance(account, str):
        return refused(account)
    async with AsyncSession(bind=session.bind) as reader:
        # The labels first: the rule then reads that the run's own label is still there,
        # so a second one that replaces it in between is refused either way.
        if await _label_conflict(reader, item, registry=registry, client=client):
            return refused(LABEL_CONFLICT)
        refusal = await ticket_refusal(reader, sender, account, registry=registry, client=client)
    if refusal is not None:
        return refused(refusal)

    async with AsyncSession(bind=session.bind, expire_on_commit=False) as turn:
        await identity_fence.lock_identity_reader(turn)
        await github_factory.lock_issue(turn, item.tracker_issue)
        current = await turn.get(WorkItem, item.id, with_for_update=True, populate_existing=True)
        if current is None or await sender_changed(turn, sender):
            return refused(AUTHORITY_CHANGED)
        if await _already_started(turn, current, request_id):
            return started(replayed=True)
        refusal = await _state_refusal(turn, current, source)
        if refusal is not None:
            return refused(refusal)
        binding = await agent_binding(
            turn, current.agent_id, _GITHUB_SURFACE, current.repository_path
        )
        if binding is None:
            return refused("binding_missing")
        facts = github_factory.restart_facts(
            current,
            binding,
            registry,
            label=github_factory.admitting_label(
                registry,
                current,
                kickoff_items=await github_factory.kickoff_work_items(turn, [current.id]),
            ),
            requester=account.requester,
            request_id=request_id,
        )
        # The dispatch helpers commit their own session; in a savepoint the locks
        # stay held until the request commits with everything it changed.
        async with AsyncSession(
            bind=await turn.connection(),
            join_transaction_mode="create_savepoint",
            expire_on_commit=False,
        ) as admission:
            result = await workitem_dispatch.admit_for_verified_owner(
                admission,
                facts,
                work_item_id=current.id,
                principal_id=sender.principal_id,
                admit=workitem_dispatch.readmit,
            )
            await admission.commit()
        if not isinstance(result, WorkItemOutcome):
            await turn.rollback()
            return refused(result.code)
        await turn.commit()
    logger.info("factory slack restart started work_item=%s request=%s", item.id, request_id)
    return started(replayed=False)
