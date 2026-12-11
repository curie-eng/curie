"""The GitHub tracking issue surface of factory work-item decisions (ADR 0299).

Delivery. Each decision is one marked comment (``curie-factory-decision:<id>``)
on its WorkItem's tracking issue, rendered from the decision record alone and
written with the tracker's `upsert_marked`, so a refreshed or resolved
decision edits the same comment. `publish_decision` writes it after the
decision commits; every repository poll pass reconciles the decisions of that
repository (`reconcile_decisions`) whose comment is still owed or whose stored
digest differs from today's render. One sender at a time: delivery holds a
per-decision transaction-scoped advisory lock taken with try-lock around the
marker scan and the write; a sender that cannot take it skips and a later
pass retries. A write GitHub accepted whose answer was lost is found again by
the marker scan, so the issue keeps exactly one decision comment. The digest
recorded is that of the body actually sent.

Replies. `admit_decision_reply` recognizes a comment that parses with the one
reply grammar (`factory_decisions.parse_reply`) on an issue whose WorkItem has
a decision; anything else is None and the caller's existing comment rules
apply unchanged. A recognized reply is read back from GitHub through the App
before any lock: the same comment on the same issue, unedited, its body
unchanged and still the same reply, written by the same account, a ``User``
not acting through this factory's App. The actor is that account's immutable
id and current login, and its authority is `factory_decisions.decision_authority`
alone: no mention, assignment, code owner or owner list counts. Only then is
the answer applied (`factory_decisions.apply_decision`, receipt
``("github", <comment id>)``). The decision comment is refreshed and one short
reply comment, marked per answering comment and mentioning no one,
acknowledges the outcome. A provider failure raises `FeedbackUnavailable`
with nothing written, so the caller keeps the comment for a later read.

GitHub fields read here:
https://docs.github.com/en/rest/issues/comments#get-an-issue-comment
https://docs.github.com/en/rest/issues/comments#create-an-issue-comment
https://docs.github.com/en/rest/issues/comments#update-an-issue-comment
"""

from __future__ import annotations

import hashlib
import logging
import re
import uuid
from collections.abc import Awaitable, Callable
from typing import Final, Literal

import httpx
from sqlalchemy import select, text
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from . import completion_contract, factory_decisions
from .config import Settings
from .factory_autonomy import (
    AllowedOnce,
    AlwaysAllowed,
    AutonomyLevel,
    Decision,
    DecisionReceipt,
    DecisionRefused,
    DecisionResult,
    DecisionStale,
    DecisionSuperseded,
)
from .factory_autonomy_levels import LEVELS
from .factory_comment_text import publishable_model_text
from .factory_decisions import (
    ApplyOutcome,
    AuthorityUnavailable,
    ContinuationUnavailable,
    DecisionClosed,
    DecisionNotFound,
    DecisionView,
    ParsedReply,
    RequiredLevel,
    parse_reply,
)
from .forges.errors import ForgeError, NotFound
from .forges.ports import DecisionTracker, MarkedComments, RepositoryBound, Tracker
from .forges.registry import forges_registry
from .forges.types import Actor, ReplyTarget, RepositoryRef, TrackerComment, TrackerIssueRef
from .github_app import GitHubAppError
from .github_review_events import FeedbackUnavailable
from .models import FactoryWorkItemDecision, FactoryWorkItemDecisionReceipt, WorkItem
from .schemas.deployments import WebhookResult
from .workitems.lifecycle import for_tracker_issue

logger = logging.getLogger(__name__)

__all__ = [
    "ALLOWED_ALWAYS_STATUS",
    "ALLOWED_ONCE_STATUS",
    "REFUSALS",
    "Delivery",
    "admit_decision_reply",
    "body_sha256",
    "decision_issue_numbers",
    "decision_marker",
    "deliver_owed_decisions",
    "is_decision_reply",
    "publish_decision",
    "reconcile_decisions",
    "render_decision",
    "reply_marker",
]

# Webhook statuses of an applied reply (new wire values of ``WebhookResult.status``).
ALLOWED_ONCE_STATUS: Final = "factory_decision_allowed_once"
ALLOWED_ALWAYS_STATUS: Final = "factory_decision_always_allowed"

# Refusal codes a decision reply is answered with (``factory_ignored``).
SUPERSEDED: Final = "decision_superseded"
STALE: Final = "decision_stale"
CHOICE_NOT_OFFERED: Final = "decision_choice_not_offered"
NOT_ELIGIBLE: Final = "decision_actor_not_eligible"
CLOSED: Final = "decision_closed"
FROM_BOT: Final = "decision_from_bot"
COMMENT_CHANGED: Final = "decision_comment_changed"
COMMENT_UNAVAILABLE: Final = "decision_comment_unavailable"
TARGET_MISMATCH: Final = "decision_target_mismatch"
NOT_FOUND: Final = "decision_not_found"
REFUSALS: Final = frozenset(
    {
        SUPERSEDED,
        STALE,
        CHOICE_NOT_OFFERED,
        NOT_ELIGIBLE,
        CLOSED,
        FROM_BOT,
        COMMENT_CHANGED,
        COMMENT_UNAVAILABLE,
        TARGET_MISMATCH,
        NOT_FOUND,
    }
)

# The advisory lock class of decision comment delivery; the object id is the
# first 32 bits of the decision id. A collision only makes one sender skip.
_LOCK_CLASS: Final = 6065
_TRY_LOCK = text(
    "SELECT pg_try_advisory_xact_lock(CAST(:classid AS integer), CAST(:objid AS integer))"
)
_EVIDENCE_ITEMS: Final = 10
_EVIDENCE_CHARS: Final = 300

type Delivery = Literal["posted", "current", "busy", "deferred", "gone"]
type TrackerSource = DecisionTracker | Callable[[], Awaitable[DecisionTracker]]


def decision_marker(decision_id: uuid.UUID) -> str:
    return f"curie-factory-decision:{decision_id}"


def reply_marker(comment_id: int) -> str:
    """The marker of the one acknowledgement of answering comment ``comment_id``."""

    return f"curie-factory-decision-reply:{comment_id}"


def body_sha256(body: str) -> str:
    return hashlib.sha256(body.encode()).hexdigest()


# Rendering ------------------------------------------------------------------------

_FENCE_RUN = re.compile(r"`{3,}|~{3,}")
_OPENER = re.compile(r"#{1,6}(?=[ \t]|$)|>|[-+*](?=[ \t]|$)|<|\||=|\d{1,9}[.)](?=[ \t]|$)")


def _plain(text: str, limit: int = _EVIDENCE_CHARS) -> str:
    """Model or account text as one inert line: redacted, no control, no
    marker opener, no live mention, no code fence, no block syntax."""

    flat = " ".join(publishable_model_text(text).split())
    if len(flat) > limit:
        flat = flat[: limit - 3].rstrip() + "..."
    flat = _FENCE_RUN.sub(lambda run: "​".join(run.group(0)), flat).replace("`", "'")
    return "\\" + flat if _OPENER.match(flat) else flat


def _level_name(level: AutonomyLevel) -> str:
    return f"level {int(level)} ({LEVELS[level].name})"


def _shown(level: RequiredLevel) -> str:
    """The level as the reply grammar names it."""

    return "unknown" if level == "unknown" else str(int(level))


def _outstanding_body(view: DecisionView) -> list[str]:
    reference = view.reference
    category = _plain(view.category, 80)
    if view.required_level == "unknown":
        question = "of unknown scope"
        why = (
            "Why: the scope of this repair could not be classified, and unknown scope always asks."
        )
        scope = (
            f"The proposed repair's scope ({category}) could not be placed on an autonomy "
            "level: unknown scope. Unknown scope continues only with an explicit allow once."
        )
    else:
        question = f"at {_level_name(view.required_level)}"
        why = (
            f"Why: this repair is {category}, above this workflow's level "
            f"({_level_name(view.effective.level)})."
        )
        scope = (
            f"The proposed repair changes {category} scope, which needs autonomy "
            f"{_level_name(view.required_level)}."
        )
    origin = (
        "inherited from the factory default"
        if view.effective.source == "default"
        else "set explicitly for this workflow"
    )
    lines = [
        f"**Curie needs one call ({reference}): allow this repair {question}?**",
        "",
        why,
    ]
    evidence = [_plain(item) for item in view.evidence[:_EVIDENCE_ITEMS] if item.strip()]
    level = _shown(view.required_level)
    lines += [
        "",
        "To let this repair continue this one time, reply with exactly:",
        "",
        f"`allow once {reference} level {level}`",
    ]
    if "always" in view.offered and view.required_level != "unknown":
        required = view.required_level
        lines += [
            "",
            "To let this workflow make this kind of change from now on, reply with exactly:",
            "",
            f"`always allow {reference} level {level}`",
            "",
            f"That sets this workflow to {_level_name(required)}: {LEVELS[required].description}",
        ]
    lines += [
        "",
        "Anyone who may start factory work on this repository can answer. A reply that "
        "names another reference or level changes nothing.",
    ]
    lines += [
        "",
        "<details><summary>Details</summary>",
        "",
        scope,
        f"This workflow currently runs at {_level_name(view.effective.level)}, {origin}.",
    ]
    if evidence:
        lines += ["", "What the classification found:", ""]
        lines += [f"{index}. {item}" for index, item in enumerate(evidence, start=1)]
    lines += ["", "</details>"]
    return lines


def _resolved_body(view: DecisionView) -> list[str]:
    who = _plain(view.actor.login, 80) if view.actor is not None else "an eligible person"
    if view.state == factory_decisions.ALWAYS_ALLOWED and view.required_level != "unknown":
        required = view.required_level
        return [
            f"**Decision {view.reference} is resolved: always allowed by {who}.**",
            "",
            f"This workflow now runs at {_level_name(required)}: {LEVELS[required].description} "
            "The repair continues.",
        ]
    return [
        f"**Decision {view.reference} is resolved: allowed once by {who}.**",
        "",
        "The repair continues this one time. The workflow's autonomy level is unchanged.",
    ]


def render_decision(view: DecisionView) -> str:
    """The decision comment's body, from the decision record alone (no marker)."""

    if view.state == factory_decisions.BINDING_REMOVED:
        return (
            f"Decision {view.reference} closed because its repository binding was removed. "
            "This repair cannot continue from this question."
        )
    lines = _outstanding_body(view) if view.outstanding else _resolved_body(view)
    return "\n".join(lines)


def _outcome_words(view: DecisionView) -> str:
    who = _plain(view.actor.login, 80) if view.actor is not None else "an eligible person"
    if view.state == factory_decisions.ALWAYS_ALLOWED:
        return f"always allowed by {who}"
    return f"allowed once by {who}"


def _acknowledgement(result: DecisionResult | DecisionClosed, view: DecisionView | None) -> str:
    """The short reply to one answering comment; it mentions no one."""

    reference = view.reference if view is not None else "this decision"
    if isinstance(result, AllowedOnce | AlwaysAllowed):
        assert view is not None
        line = f"Decision {reference} recorded: {_outcome_words(view)}. The repair continues."
        if isinstance(result, AlwaysAllowed) and view.required_level != "unknown":
            line += f" This workflow now runs at {_level_name(view.required_level)}."
        return line
    if isinstance(result, DecisionSuperseded):
        words = _outcome_words(view) if view is not None else "already decided"
        return f"Decision {reference} was already decided ({words}). This reply changed nothing."
    if isinstance(result, DecisionStale):
        level = _shown(result.required_level)
        return (
            "This reply names an offer that is not current, so it changed nothing. The "
            f"current decision is {reference} at level {level}; see the decision comment "
            "for the exact replies."
        )
    if isinstance(result, DecisionClosed):
        return f"Decision {reference} is no longer open. This reply changed nothing."
    if result.reason == "choice_not_offered":
        return (
            f"Always allow is not offered for decision {reference}, so this reply changed "
            "nothing. See the decision comment for the replies it accepts."
        )
    return (
        "Only someone who may start factory work on this repository can answer "
        f"decision {reference}. This reply changed nothing."
    )


# Delivery -------------------------------------------------------------------------


def _lock_args(decision_id: uuid.UUID) -> dict[str, int]:
    return {
        "classid": _LOCK_CLASS,
        "objid": int.from_bytes(decision_id.bytes[:4], "big", signed=True),
    }


async def _view_of(session: AsyncSession, decision_id: uuid.UUID) -> DecisionView | None:
    found = (
        await session.execute(
            select(
                FactoryWorkItemDecision.repo_kind,
                FactoryWorkItemDecision.repo_host,
                FactoryWorkItemDecision.repo_project_id,
                FactoryWorkItemDecision.repo_path,
            ).where(FactoryWorkItemDecision.id == decision_id)
        )
    ).one_or_none()
    if found is None:
        return None
    repository = RepositoryRef(
        found.repo_kind, found.repo_host, found.repo_project_id, found.repo_path
    )
    for view in await factory_decisions.decisions_needing_github(session, repository):
        if view.id == decision_id:
            return view
    return None


def _owed(view: DecisionView) -> bool:
    return view.github_comment_state == "pending" or view.github_body_sha256 != body_sha256(
        render_decision(view)
    )


def _tracker_for(
    settings: Settings,
    client: httpx.AsyncClient,
    work_item: WorkItem,
    tracker: DecisionTracker | None,
) -> Tracker | DecisionTracker:
    """The poll pass's own tracker when the issue is on its repository, else the
    WorkItem's tracker under its recorded installation."""

    issue = work_item.tracker_issue
    if (
        tracker is not None
        and issue.kind == tracker.kind
        and issue.host == tracker.host
        and issue.scope_id == tracker.repository.project_id
    ):
        return tracker
    return completion_contract.work_item_tracker(settings, client, work_item)


async def _deferred(
    sessionmaker: async_sessionmaker[AsyncSession], decision_id: uuid.UUID
) -> Delivery:
    """Record the deferred attempt in a short transaction of its own, so the
    reconciler's tick retries the row only after the retry interval."""

    try:
        async with sessionmaker.begin() as session:
            await factory_decisions.mark_github_attempted(session, decision_id)
    except (SQLAlchemyError, OSError) as exc:
        logger.info(
            "factory decision attempt not recorded decision=%s reason=%s",
            decision_id,
            type(exc).__name__,
        )
    return "deferred"


async def publish_decision(
    sessionmaker: async_sessionmaker[AsyncSession],
    settings: Settings,
    client: httpx.AsyncClient,
    decision_id: uuid.UUID,
    *,
    tracker: DecisionTracker | None = None,
) -> Delivery:
    """Bring the decision's one marked comment up to date; call after commit.

    ``posted``: written and recorded; ``current``: already up to date;
    ``busy``: another sender holds this decision, or it was answered or
    refreshed while the comment was written, so it stays owed and a later
    pass retries;
    ``deferred``: the tracker failed, or the stored repository path no longer
    names the bound repository, so nothing was posted, the decision stays
    owed and the attempt is recorded; ``gone``: no such decision or WorkItem.
    Never raises for a provider failure.
    """

    async with sessionmaker() as session:
        try:
            locked = (await session.execute(_TRY_LOCK, _lock_args(decision_id))).scalar()
            if not locked:
                await session.rollback()
                return "busy"
            view = await _view_of(session, decision_id)
            work_item = None if view is None else await session.get(WorkItem, view.work_item_id)
            if view is None or work_item is None:
                await session.rollback()
                return "gone"
            body = render_decision(view)
            digest = body_sha256(body)
            if view.github_comment_state == "posted" and view.github_body_sha256 == digest:
                await session.rollback()
                return "current"
            target = _tracker_for(settings, client, work_item, tracker)
            # A renamed repository's reused name must not receive the comment.
            if isinstance(target, RepositoryBound) and not await target.repository_is_bound():
                await session.rollback()
                logger.info(
                    "factory decision comment deferred decision=%s reason=repository_not_bound",
                    decision_id,
                )
                return await _deferred(sessionmaker, decision_id)
            result = await target.marked_comments.upsert_marked(
                ReplyTarget.on_issue(work_item.tracker_issue), decision_marker(view.id), body
            )
            marked = await factory_decisions.mark_github_posted(
                session,
                view.id,
                result.comment.id,
                digest,
                state=view.state,
                question_version=view.question_version,
            )
            await session.commit()
            if not marked:
                return "busy"
        except (ForgeError, GitHubAppError, httpx.HTTPError, TimeoutError, ValueError) as exc:
            await session.rollback()
            logger.info(
                "factory decision comment deferred decision=%s reason=%s",
                decision_id,
                type(exc).__name__,
            )
            return await _deferred(sessionmaker, decision_id)
        except BaseException:
            await session.rollback()
            raise
    return "posted"


async def reconcile_decisions(
    sessionmaker: async_sessionmaker[AsyncSession],
    settings: Settings,
    client: httpx.AsyncClient,
    repository: RepositoryRef,
    *,
    tracker: DecisionTracker | None = None,
) -> None:
    """Deliver every decision comment of ``repository`` still owed: never
    posted, or rendered differently now (refreshed or resolved)."""

    async with sessionmaker() as session:
        views = await factory_decisions.decisions_needing_github(session, repository)
    for view in views:
        if _owed(view):
            await publish_decision(sessionmaker, settings, client, view.id, tracker=tracker)


async def decision_issue_numbers(
    sessionmaker: async_sessionmaker[AsyncSession], tracker: DecisionTracker
) -> set[int]:
    """The issues of ``tracker``'s repository whose WorkItem has a decision."""

    async with sessionmaker() as session:
        rows = await session.scalars(
            select(WorkItem.tracker_issue_id)
            .join(FactoryWorkItemDecision, FactoryWorkItemDecision.work_item_id == WorkItem.id)
            .where(
                WorkItem.tracker_kind == tracker.kind,
                WorkItem.tracker_host == tracker.host,
                WorkItem.tracker_scope_id == tracker.repository.project_id,
            )
            .distinct()
        )
    return {int(number) for number in rows if number.isdigit()}


# Replies --------------------------------------------------------------------------


async def is_decision_reply(
    sessionmaker: async_sessionmaker[AsyncSession], issue: TrackerIssueRef, body: object
) -> bool:
    """Whether ``body`` parses as a decision reply on an issue whose WorkItem
    has a decision: the comments `admit_decision_reply` decides."""

    if not isinstance(body, str) or parse_reply(body) is None:
        return False
    async with sessionmaker() as session:
        item = await session.scalar(select(WorkItem.id).where(*for_tracker_issue(issue)))
        return item is not None and await factory_decisions.decision_view(session, item) is not None


def _refuse(code: str, comment_id: int, actor: str | None = None) -> WebhookResult:
    # Identifiers and the reason only: never the comment's text.
    logger.info(
        "factory decision reply refused reason=%s comment=%s actor=%s", code, comment_id, actor
    )
    return WebhookResult(status="factory_ignored", errors=[{"code": code}])


async def _acknowledge(
    comments: MarkedComments,
    issue: TrackerIssueRef,
    comment_id: int,
    result: DecisionResult | DecisionClosed,
    view: DecisionView | None,
) -> None:
    try:
        await comments.upsert_marked(
            ReplyTarget.on_issue(issue), reply_marker(comment_id), _acknowledgement(result, view)
        )
    except (ForgeError, GitHubAppError, httpx.HTTPError, TimeoutError, ValueError) as exc:
        # The outcome is committed; the decision comment shows it.
        logger.info(
            "factory decision acknowledgement deferred comment=%s reason=%s",
            comment_id,
            type(exc).__name__,
        )


def _read_back_refusal(
    current: TrackerComment,
    *,
    comment_id: int,
    issue_number: int,
    claimed_body: str,
    claimed_author_id: int | None,
    parsed: ParsedReply,
) -> str | Actor:
    """The actor the tracker says wrote the reply now, or the refusal code."""

    if current.id != comment_id or current.issue.issue_id != str(issue_number):
        return TARGET_MISMATCH
    created, updated = current.created_at, current.updated_at
    if (
        created is None
        or (updated is not None and updated > created)
        or current.body != claimed_body
        or parse_reply(current.body) != parsed
    ):
        return COMMENT_CHANGED
    if current.actor_refusal in {"actor_bot", "actor_own_app"}:
        return FROM_BOT
    if current.actor is None or current.actor_refusal is not None:
        return NOT_ELIGIBLE
    if claimed_author_id is not None and str(claimed_author_id) != current.actor.id:
        return COMMENT_CHANGED
    return current.actor


async def admit_decision_reply(
    sessionmaker: async_sessionmaker[AsyncSession],
    settings: Settings,
    client: httpx.AsyncClient,
    *,
    issue: TrackerIssueRef,
    comment_id: int,
    claimed_body: object,
    claimed_author_id: int | None,
    tracker: TrackerSource,
) -> WebhookResult | None:
    """Decide one issue comment as a decision reply, or None when it is not one.

    ``claimed_body`` and ``claimed_author_id`` are what the webhook payload or
    the poll listing said; GitHub's own answer now must agree with both. None
    when the body is not a reply or the issue's WorkItem has no decision: the
    caller's existing rules then apply unchanged. Holds no lock and no
    transaction across a GitHub read. Raises `FeedbackUnavailable` when
    GitHub, the authority check or the continuation cannot answer yet; nothing
    is written then and the caller keeps the comment for a later read.
    """

    if not isinstance(claimed_body, str):
        return None
    parsed = parse_reply(claimed_body)
    if parsed is None:
        return None
    governed = factory_decisions.governed_work_items(settings)
    async with sessionmaker() as session:
        work_item = await session.scalar(select(WorkItem).where(*for_tracker_issue(issue)))
        if work_item is None:
            return None
        current = await factory_decisions.decision_view(session, work_item.id)
        if current is None:
            return None
        decision_id = await factory_decisions.resolve_reference(
            session, work_item.id, parsed.reference
        )
        if decision_id is not None and await session.scalar(
            select(FactoryWorkItemDecisionReceipt.outcome).where(
                FactoryWorkItemDecisionReceipt.decision_id == decision_id,
                FactoryWorkItemDecisionReceipt.surface == "github",
                FactoryWorkItemDecisionReceipt.source_id == str(comment_id),
            )
        ):
            logger.info("factory decision reply replayed comment=%s", comment_id)
            return WebhookResult(status="factory_duplicate")
        item = await governed.lookup(session, work_item.id)

    github = await tracker() if callable(tracker) else tracker
    try:
        read = await github.read_comment(comment_id)
    except NotFound:
        return _refuse(COMMENT_UNAVAILABLE, comment_id)
    except ForgeError:
        raise FeedbackUnavailable(COMMENT_UNAVAILABLE) from None
    checked = _read_back_refusal(
        read,
        comment_id=comment_id,
        issue_number=int(issue.issue_id),
        claimed_body=claimed_body,
        claimed_author_id=claimed_author_id,
        parsed=parsed,
    )
    if not isinstance(checked, Actor):
        return _refuse(checked, comment_id)
    actor = checked
    comments = github.marked_comments
    if item is None:
        closed = DecisionClosed(reason="not_governed")
        await _acknowledge(comments, issue, comment_id, closed, current)
        return _refuse(CLOSED, comment_id, actor.id)
    registry = forges_registry(settings)
    try:
        eligible = await factory_decisions.decision_authority(registry, client, item, actor)
    except AuthorityUnavailable:
        raise FeedbackUnavailable("authority_unavailable") from None
    if not eligible:
        # Nothing is written to the decision and no receipt binds this comment.
        await _acknowledge(
            comments, issue, comment_id, factory_decisions.refused("actor_not_eligible"), current
        )
        return _refuse(NOT_ELIGIBLE, comment_id, actor.id)
    if decision_id is None:
        stale = DecisionStale(
            question_version=current.question_version, required_level=current.required_level
        )
        await _acknowledge(comments, issue, comment_id, stale, current)
        return _refuse(STALE, comment_id, actor.id)
    decision = Decision(
        work_item_id=work_item.id,
        question_id=decision_id,
        question_version=parsed.version,
        choice=parsed.choice,
        displayed_level=parsed.level,
        actor=actor,
        receipt=DecisionReceipt(surface="github", source_id=str(comment_id)),
    )
    try:
        outcome = await factory_decisions.apply_decision(sessionmaker, decision, governed=governed)
    except ContinuationUnavailable as exc:
        raise FeedbackUnavailable(f"continuation_{exc.code}") from None
    except DecisionNotFound:
        return _refuse(NOT_FOUND, comment_id, actor.id)
    await _settled(sessionmaker, settings, client, github, outcome, issue, comment_id)
    return _result(outcome, comment_id, actor)


async def _settled(
    sessionmaker: async_sessionmaker[AsyncSession],
    settings: Settings,
    client: httpx.AsyncClient,
    github: DecisionTracker,
    outcome: ApplyOutcome,
    issue: TrackerIssueRef,
    comment_id: int,
) -> None:
    """After commit: refresh the decision comment, then acknowledge the reply."""

    view = outcome.view
    if view is not None:
        await publish_decision(sessionmaker, settings, client, view.id, tracker=github)
    await _acknowledge(github.marked_comments, issue, comment_id, outcome.result, view)


def _result(outcome: ApplyOutcome, comment_id: int, actor: Actor) -> WebhookResult:
    result = outcome.result
    if isinstance(result, AllowedOnce):
        return WebhookResult(status=ALLOWED_ONCE_STATUS)
    if isinstance(result, AlwaysAllowed):
        return WebhookResult(status=ALLOWED_ALWAYS_STATUS)
    if isinstance(result, DecisionSuperseded):
        return _refuse(SUPERSEDED, comment_id, actor.id)
    if isinstance(result, DecisionStale):
        return _refuse(STALE, comment_id, actor.id)
    if isinstance(result, DecisionClosed):
        return _refuse(CLOSED, comment_id, actor.id)
    assert isinstance(result, DecisionRefused)
    if result.reason == "choice_not_offered":
        return _refuse(CHOICE_NOT_OFFERED, comment_id, actor.id)
    return _refuse(NOT_ELIGIBLE, comment_id, actor.id)


async def deliver_owed_decisions(
    sessionmaker: async_sessionmaker[AsyncSession],
    settings: Settings,
    client: httpx.AsyncClient,
    *,
    limit: int = 50,
    closed_only: bool = False,
) -> int:
    """Deliver the decision comments still owed; how many came back ``posted``.

    In webhook intake nothing else re-reads a comment GitHub failed to take, so
    the work item reconciler calls this every tick; the poll pass reconciles its
    repositories itself. Each decision resolves its own WorkItem's tracker.
    """

    async with sessionmaker.begin() as session:
        await factory_decisions.close_removed_binding_decisions(session)
        owed = await factory_decisions.decisions_owing_github(
            session, limit=limit, closed_only=closed_only
        )
    posted = 0
    for decision_id in owed:
        if await publish_decision(sessionmaker, settings, client, decision_id) == "posted":
            posted += 1
    return posted
