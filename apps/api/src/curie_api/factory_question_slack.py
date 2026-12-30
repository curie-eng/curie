"""A factory question round answered in its run's mapped Slack thread.

ADR 0304 decision 3 names three places to answer: the ticket, the run's mapped
Slack thread and the console. This is the Slack one. The app receives only
``app_mention`` in channels, so the answer is a threaded mention of the app in
the WorkItem's mapped root. Its text is free: it is never parsed.

`answer` runs inside the steer route after the decision replies and before
steering. It returns None, and the mention is handled as before, unless the
WorkItem's current round still takes an answer (`factory_questions.takes_answer`)
and the message was written after the question. Then the mention is an answer
and never steers:

1. The person is resolved as for a decision reply (`factory_decision_slack`):
   an active principal of the receiving workspace with exactly one active link
   on the repository's code host.
2. `github_factory.answer_item_refusal` and `answer_ticket_refusal` decide, the
   same functions a ticket comment goes through, so who may answer and when is
   the ticket's rule.
3. The answer is copied to the ticket as one marked comment that names the
   person. The ticket stays the full record, and the next attempt reads it there
   with the rest of the thread. No answer text is stored (ADR 0286 decision 4).
4. `factory_questions.admit_answer` admits that comment by its id, with the
   person as the requester. The comment is the factory App's own, which is never
   an answer when it is only read on the ticket (ADR 0286 decision 5). Here the
   platform wrote it for a verified person and registers the id itself, so
   nothing is inferred from its text or author.

One round is settled once. The copies of one WorkItem are serialized, the
comment's marker and a second receipt are keyed by the Slack message, and the
receipts commit with the request they admit. A redelivery, or another event for
the same message such as an edit, therefore finds the first outcome. If the copy
cannot be written nothing starts and the person is told.

Only a GitHub ticket on the repository's own host is served: an account link
names a code host account, which another tracker's start authority does not know.
"""

from __future__ import annotations

import asyncio
import logging
import re
import uuid
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Final

import httpx
from curie_internal.slack_mention_receipt import SlackMentionReceipt
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from . import factory_decisions, factory_questions, github_factory, identity_fence
from .config import Settings
from .crud.console import principal_is_active
from .factory_comment_text import publishable_model_text
from .factory_slack import (
    CodeHostUnavailable,
    SlackSource,
    code_host_links,
    linked_code_host,
    receiving_team,
    resolve_slack_principal,
    thread_mapping,
)
from .forges.errors import ForgeError
from .forges.github.tracker import GitHubTracker
from .forges.registry import forges_registry
from .forges.trackers import issue_link, tracker_for_work_item
from .forges.types import GITHUB, ReplyTarget
from .github_app import GitHubAppError
from .github_review_events import FeedbackUnavailable
from .identity.slack import SlackEvidence
from .models import (
    DEFAULT_TENANT_ID,
    FactoryAnswerReceipt,
    FactoryQuestionRound,
    Principal,
    WorkItem,
)
from .schemas.workitems import FactorySlackSteerOut

__all__ = ["answer", "answer_text", "compose_copy"]

logger = logging.getLogger(__name__)

MARKER_PREFIX: Final = "curie-factory-slack-answer:"
# The receipt key of the Slack message, next to the receipt of the comment id.
# A tracker's own comment ids never carry the prefix.
RECEIPT_PREFIX: Final = "slack:"

# The reasons of ``answer_refused``; the worker words each one.
TICKET_ONLY: Final = "ticket_only"
EMPTY: Final = "empty"
TOO_LONG: Final = "too_long"
NOT_COPIED: Final = "not_copied"
NOT_STARTED: Final = "not_started"
NOT_WAITING: Final = "not_waiting"
AUTHORITY_CHANGED: Final = "authority_changed"

_STARTED: Final = frozenset(
    {factory_questions.ADMITTED, factory_questions.QUEUED_FOLLOW_UP, factory_questions.COALESCED}
)
_MENTION = r"<@[A-Z0-9]+(?:\|[^>\n]*)?>"
_OPENING_MENTION = re.compile(rf"\A\s*{_MENTION}[\s,:]*")
_ONE_MENTION = re.compile(_MENTION)
# Slack's control sequences: https://docs.slack.dev/messaging/formatting-message-text
_CONTROL = re.compile(r"<([^<>\n]+)>")
# A permalink names the workspace, the channel and the message.
_SLACK_LINK = re.compile(
    r"https?://(?:[a-z0-9-]+\.)*slack\.com(?![\w.-])[^\s<>()|\"'`]*", re.IGNORECASE
)


@dataclass(frozen=True)
class _Ask:
    """The round this mention answers."""

    item: WorkItem
    mapping: tuple[uuid.UUID, str]
    round_number: int


def _message_id(source: SlackSource) -> uuid.UUID:
    """One id per Slack message, whatever event delivered it."""

    return uuid.uuid5(
        uuid.NAMESPACE_URL,
        f"curie-slack://factory/answer/{source.channel_identity}/{source.channel}/"
        f"{source.message_ts}",
    )


def _written_at(source: SlackSource) -> datetime | None:
    try:
        return datetime.fromtimestamp(float(source.message_ts), UTC)
    except (ValueError, OverflowError, OSError):
        return None


def _control(match: re.Match[str]) -> str:
    """A Slack control sequence as plain text, with no Slack id left in it."""

    target, _, label = match.group(1).partition("|")
    if target.startswith("@"):
        return label or "(a person in Slack)"
    if target.startswith("#"):
        return "(a Slack channel)"
    if target.startswith("!"):
        return "(a group in Slack)"
    if _SLACK_LINK.match(target):
        named = label and not _SLACK_LINK.match(label)
        return f"{label} (a link in Slack)" if named else "(a link in Slack)"
    if not label or label == target or target == f"mailto:{label}":
        return label or target
    return f"{label} ({target})"


def answer_text(body: str) -> str:
    """What the person wrote, as plain ticket text.

    The mention that opens or ends the message only addresses the app, so it is
    dropped. The receipt does not say which user the app is, so with one at each
    end both stay, and neither person's name is lost.
    """

    body = body.strip()
    opening = _OPENING_MENTION.match(body)
    # Found from the end, so a long message costs one scan.
    last = body.rfind("<@")
    closes = last > 0 and _ONE_MENTION.fullmatch(body, last) is not None
    if opening is not None and not closes:
        body = body[opening.end() :]
    elif closes and opening is None:
        body = body[:last]
    text_ = _CONTROL.sub(_control, body)
    text_ = _SLACK_LINK.sub("(a link in Slack)", text_)
    return text_.replace("&lt;", "<").replace("&gt;", ">").replace("&amp;", "&").strip()


def compose_copy(login: str, round_number: int, answer_: str) -> str:
    """The ticket comment that records one Slack answer.

    The text is redacted and cannot mention anyone or carry a platform marker
    (`publishable_model_text`), since the factory's App posts it. Every line is
    quoted, so it cannot be read as the platform's own words.
    """

    quoted = "\n".join(
        f"> {line}".rstrip() for line in publishable_model_text(answer_).strip().split("\n")
    )
    return (
        f"### Answer from Slack (round {round_number} of {factory_questions.ROUND_LIMIT})\n\n"
        f"**{login}** answered the factory's questions in this run's Slack thread:\n\n"
        f"{quoted}\n"
    )


async def _find_ask(
    session: AsyncSession, source: SlackSource
) -> _Ask | FactorySlackSteerOut | None:
    """The round this mention answers, the first outcome of a message already
    taken as an answer, or None when the run asks this message nothing."""

    mapping = await thread_mapping(session, source)
    if mapping is None:
        return None
    item = await session.get(WorkItem, mapping[0], populate_existing=True)
    if item is None or item.cancelled_at is not None:
        return None
    receipt = await session.get(
        FactoryAnswerReceipt, (item.id, f"{RECEIPT_PREFIX}{_message_id(source)}")
    )
    if receipt is not None:
        return _received(receipt.request_id, replayed=True)
    row = await session.get(FactoryQuestionRound, item.id, populate_existing=True)
    if row is None or row.answer_after is None:
        return None
    if not await factory_questions.takes_answer(session, row):
        return None
    written = _written_at(source)
    # A message written before the question is not its answer, however late it is
    # delivered. The tracker reports whole seconds, so nothing written in the
    # question's own second counts; nobody reads and answers a question in it.
    question = row.answer_after.replace(microsecond=0)
    if written is None or written < question + timedelta(seconds=1):
        return None
    if await factory_decisions.has_outstanding_decision(session, item.id):
        # ADR 0299: only its reply forms continue the work.
        return None
    return _Ask(item, mapping, row.rounds_used)


def _received(request_id: uuid.UUID | None, *, replayed: bool) -> FactorySlackSteerOut:
    return FactorySlackSteerOut(
        outcome="answer_received",
        request_id=None if request_id is None else str(request_id),
        replayed=replayed,
    )


async def answer(
    session: AsyncSession,
    receipt: SlackMentionReceipt,
    source: SlackSource,
    *,
    settings: Settings,
    client: httpx.AsyncClient,
) -> FactorySlackSteerOut | None:
    """The outcome of an answer, or None when the mention answers no question.

    Raises `CodeHostUnavailable` when GitHub could not say whether the person may
    answer. Nothing has been written then, and the delivery is retried.
    """

    registry = forges_registry(settings)
    evidence = SlackEvidence.model_validate_json(source.evidence_json)
    async with AsyncSession(bind=session.bind, expire_on_commit=False) as reader:
        ask = await _find_ask(reader, source)
        if not isinstance(ask, _Ask):
            return ask
        item, repository, issue = ask.item, ask.item.repository, ask.item.tracker_issue

        def refused(reason: str) -> FactorySlackSteerOut:
            # Identifiers only: the message's text never reaches a log (ADR 0187).
            logger.info(
                "factory slack answer refused reason=%s work_item=%s message=%s",
                reason,
                item.id,
                source.message_ts,
            )
            url = None
            if ask.mapping[1] != "public":
                # A public acknowledgement carries no URL (ADR 0291 decision 2).
                try:
                    url = issue_link(registry, issue, repository)
                except ForgeError:
                    url = None
            return FactorySlackSteerOut(outcome="answer_refused", reason=reason, ticket_url=url)

        if (
            issue.kind != GITHUB
            or repository.kind != GITHUB
            or issue.host != repository.host
            or issue.scope_id != repository.project_id
        ):
            return refused(TICKET_ONLY)
        words = answer_text(receipt.body)
        if not publishable_model_text(words).strip():
            return refused(EMPTY)
        resolution = await resolve_slack_principal(reader, source, evidence)
        if resolution.status != "resolved" or resolution.principal_id is None:
            return refused("sender_unverified")
        principal_id = resolution.principal_id
        if source.team_id is not None and await receiving_team(reader, resolution) != (
            source.team_id
        ):
            return refused("sender_unverified")
        refusal = await github_factory.answer_item_refusal(
            reader,
            settings,
            item,
            repo_full_name=item.repository_path,
            installation_id=item.code_host_installation_id,
        )
        if refusal is not None:
            return refused(refusal)
        linked = await linked_code_host(
            reader, registry, client, principal_id, repository, item.code_host_installation_id
        )
        if isinstance(linked, FactorySlackSteerOut):
            return refused(linked.outcome)
        code_host, link = linked

    try:
        tracker = tracker_for_work_item(
            registry, client, issue, repository, item.code_host_installation_id
        )
        if not isinstance(tracker, GitHubTracker):
            return refused(TICKET_ONLY)
        # A renamed repository's reused name must not answer for the bound one.
        if not await tracker.repository_is_bound():
            return refused("repository_mismatch")
        login = await code_host.account_login(repository, link.account_id)
        if login is None:
            return refused("code_host_identity_missing")
    except (ForgeError, GitHubAppError) as exc:
        raise CodeHostUnavailable(type(exc).__name__) from None
    except httpx.HTTPError:
        raise CodeHostUnavailable("transport") from None

    async def ticket_refusal(reading: AsyncSession) -> str | None:
        """The ticket's own rule for this person, read from GitHub now."""

        try:
            return await github_factory.answer_ticket_refusal(
                reading,
                registry,
                tracker,
                item,
                issue_number=int(issue.issue_id),
                actor_id=int(link.account_id),
                actor_login=login,
            )
        except FeedbackUnavailable as exc:
            raise CodeHostUnavailable(exc.code) from None
        except (ForgeError, GitHubAppError) as exc:
            raise CodeHostUnavailable(type(exc).__name__) from None
        except httpx.HTTPError:
            raise CodeHostUnavailable("transport") from None

    copy = compose_copy(login, ask.round_number, words)
    if len(copy) > factory_questions.RENDERED_MAX_CHARS:
        return refused(TOO_LONG)

    # One transaction, so one connection. Its first lock is held over the comment
    # write and the admission, so two deliveries never write two comments and a
    # second answer finds the round settled. Nothing that holds the identity,
    # issue or WorkItem lock ever waits for that lock, and those are taken only
    # after the last GitHub call.
    async with AsyncSession(bind=session.bind, expire_on_commit=False) as turn:
        await turn.execute(
            text("SELECT pg_advisory_xact_lock(hashtextextended(:key, 0))"),
            {"key": f"factory-slack-answer:{item.id}"},
        )
        current = await _find_ask(turn, source)
        if not isinstance(current, _Ask):
            return current
        if current.round_number != ask.round_number:
            return refused(NOT_WAITING)
        refusal = await ticket_refusal(turn)
        if refusal is not None:
            return refused(refusal)
        try:
            async with asyncio.timeout(factory_questions.TRACKER_WRITE_SECONDS):
                written = await tracker.marked_comments.upsert_marked(
                    ReplyTarget.on_issue(issue), f"{MARKER_PREFIX}{_message_id(source)}", copy
                )
        except (GitHubAppError, ForgeError, ValueError, TimeoutError, httpx.HTTPError) as exc:
            logger.warning(
                "factory slack answer not copied work_item=%s error=%s",
                item.id,
                type(exc).__name__,
            )
            return refused(NOT_COPIED)

        # The write can take a while; the person and the ticket must still qualify.
        refusal = await ticket_refusal(turn)
        if refusal is not None:
            return refused(AUTHORITY_CHANGED)
        # The identity fence comes before the issue and WorkItem locks, as in
        # every steering and kickoff write.
        await identity_fence.lock_identity_reader(turn)
        await github_factory.lock_issue(turn, issue)
        principal = await turn.get(Principal, principal_id, populate_existing=True)
        if (
            principal is None
            or principal.tenant_id != DEFAULT_TENANT_ID
            or not await principal_is_active(turn, principal)
            or await resolve_slack_principal(turn, source, evidence) != resolution
            or await code_host_links(turn, principal_id, repository) != [link]
            or await thread_mapping(turn, source) != ask.mapping
        ):
            return refused(AUTHORITY_CHANGED)
        facts = factory_questions.AnswerFacts(
            work_item_id=item.id,
            issue=issue,
            comment_id=written.comment.id,
            created_at=_written_at(source),
            requester=f"{GITHUB}:{link.account_id}:{login}",
        )
        # The answer core commits its own session; in a savepoint the message's
        # receipt commits with the comment's receipt and the request.
        async with AsyncSession(
            bind=await turn.connection(),
            join_transaction_mode="create_savepoint",
            expire_on_commit=False,
        ) as answering:
            try:
                outcome = await factory_questions.admit_answer(answering, facts)
            except factory_questions.AnswerNotAdmitted as exc:
                await turn.rollback()
                logger.warning(
                    "factory slack answer not started work_item=%s code=%s", item.id, exc.code
                )
                return refused(
                    NOT_WAITING if exc.code == factory_questions.QUESTION_POSTING else NOT_STARTED
                )
        if outcome.outcome not in _STARTED:
            await turn.commit()
            return refused(NOT_WAITING)
        turn.add(
            FactoryAnswerReceipt(
                work_item_id=item.id,
                comment_key=f"{RECEIPT_PREFIX}{_message_id(source)}",
                outcome=outcome.outcome,
                request_id=outcome.request_id,
            )
        )
        await turn.commit()
        return _received(outcome.request_id, replayed=False)
