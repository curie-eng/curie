"""The port-driven intake pass for every non-GitHub tracker (#4358 plan D1, D2).

GitHub keeps its webhook, ETag poll and missed-label reconciler. Every other
configured tracker binding is polled here through `Tracker.poll_marked`, and
each notice goes through the same admission the GitHub path applies:

1. ``verify_current``, then the binding's start authority for a label add, a
   mention or an answer (an actor without it is ignored, as GitHub ignores a
   non-writer);
2. the surface the label serves on the binding (none or two refuse
   ``binding_missing``), and the label refusal rules of #4361 decision 9;
3. the repository (`forges.resolution`) and base (`factory_base`, with the
   chosen binding's policy) choice, each refused with one marked comment;
4. the shared WorkItem dispatch: ``readmit``, ``admit_revision``,
   `factory_questions.admit_answer` or a cancel.

Answers (#5789). Each label's poll passes two issue sets: ``running``, the
binding scope's WorkItems not cancelled, which the adapter re-reads for a
cancellation, and ``answering``, those of them whose question row is
``posting``, ``outstanding`` or ``answered``. On an answering issue the adapter
turns every new comment by a person into an ``ANSWER`` notice, mention or not.
The notice passes ``verify_current`` (the issue is still labeled and open and
the comment stands) and the binding's start authority read now, then goes to
`factory_questions.admit_answer` with the comment's tracker id and creation
time, which owns the fence, the coalescing, the follow-up and the receipt. The
sweep passes no answering set.

The answering set is a snapshot taken before the tracker reads, and a second
label's poll on the same binding is not given its issues, so a comment that
mentions the factory can still arrive as a ``MENTION``. Its kind is therefore
decided at admission, under the WorkItem lock: a comment that already has an
answer receipt starts nothing more, and a mention on a WorkItem whose question
row is ``posting``, ``outstanding`` or ``answered`` goes to the answer core
like an answer. Any mention, answer or revision, acts only once
``verify_current`` holds it current as an answer under the WorkItem's trigger
label: the issue still carries that label and is open, and the comment
stands (a mention's own check reads only its comment on some trackers). One
comment never starts both an answer and a mention.

The snapshot can also be stale the other way: the round was ``answered`` when
the poll took it, then the answer's run ended and cleared it before the
tracker read a newer comment. That comment arrives as an ``ANSWER`` although
nothing is asked any more, and `admit_answer` would keep a permanent
``not_outstanding`` receipt that also suppresses it as a mention. So a
delivered answer whose row, read under the WorkItem lock, is no longer
``posting``, ``outstanding`` or ``answered`` is held like a ``posting`` one
below. The next poll's snapshot leaves the issue out, so the replayed comment
arrives as a mention if it mentions the factory, and as nothing otherwise; a
first poll, which a label with a held first page repeats, delivers a running
issue's mentions since its label was last added for this reason.

A ``posting`` row is in the answering set on purpose. Its question comment may
already be on the ticket while the row is not yet ``outstanding`` (the tracker
write landed but its answer was lost, and the asking request retries the
route). `admit_answer` would answer such a comment ``not_outstanding`` and keep
that receipt forever, so the intake reads the row under the WorkItem lock first
(every row writer but the tracker write holds it, and that one only moves a
``posting`` row on) and, on ``posting``, holds the issue as a deferral does,
logged at INFO, with no hold comment: its later notices wait, the cursor stays,
and the next poll replays the page. A ``posting`` row ends ``outstanding`` (the
write is recorded) or ``cleared`` (the asking request ended), so the hold lasts
at most the asking request's lifetime.

A running WorkItem of a configured tracker whose scope no binding serves any
more (the binding was removed or rescoped) can no longer be polled, admitted or
cancelled through a tracker, so each poll of that tracker cancels it.

The opaque ``poll_marked`` cursor is kept per label in the tracker scope's
``factory_poll_cursors`` row, under ``etags["marked:<label>"]``, and saved only
after every notice of a page was applied or deliberately refused. A notice
whose tracker or code host could not answer holds only its own issue (#4621):
the issue's later notices in the page wait behind it, it gets one marked hold
comment, the cursor stays, and every other issue in the page is still applied.
The next poll replays the page, and an already applied notice replays under
its request id. A refused admission is not held: every
``factory_reconcile_interval_s`` a sweep re-reads the latest label add of every
labeled issue and applies it again under the original event's request id, so
a repaired ticket admits and an admitted one replays.

The pass holds ``pg_try_advisory_lock(3745, 197)`` on one connection, so only
one replica polls. A tracker's credential and responses stay in the API: logs
name the tracker and binding, never a token.
"""

from __future__ import annotations

import logging
import uuid
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from typing import Any, assert_never

import httpx
from sqlalchemy import or_, select, text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from . import coworker_intake, factory_questions, factory_rediscovery, workitem_dispatch
from .config import Settings
from .coworker_policy import AdmissionSignal
from .factory_admission import LABEL_REFUSAL_MARKER, cancel_work_item, label_refusal
from .forges.authority import may_start_with
from .forges.config import BindingConfig, RepositoryBindingConfig, TrackerConfig
from .forges.connections import CodeHostConnection
from .forges.errors import CredentialUnreadable, ForgeError, NotFound, Unauthorized, Unavailable
from .forges.hosts import resolve_stored
from .forges.identity import notice_request_id
from .forges.ports import CodeHost, Tracker
from .forges.registry import ForgeRegistry, forges_registry
from .forges.resolution import REFUSAL_MARKER as REPO_REFUSAL_MARKER
from .forges.resolution import Refusal, refusal_body, resolve_repository
from .forges.surfaces import agent_binding, binding_location, bound_labels
from .forges.trackers import (
    binding_for_scope,
    issue_link,
    mention_comment_id,
    mention_objective,
    reply_route,
    tracker_for_binding,
)
from .forges.types import (
    GITHUB,
    GITLAB,
    JIRA_CLOUD,
    LINEAR,
    Disposition,
    MarkedNotice,
    ReplyTarget,
    RepositoryRef,
    TrackerIssueRef,
)
from .github_factory import lock_issue, work_item_for
from .github_review_events import FeedbackUnavailable
from .models import (
    CoworkerIntakeRule,
    ExecutionRequest,
    FactoryAnswerReceipt,
    FactoryPollCursor,
    FactoryQuestionRound,
    WorkItem,
)
from .signal_occurrences import (
    record_tracker_selection,
    tracker_issue_logical_work_key,
    tracker_selection_envelope,
)
from .workitem_dispatch import Admission
from .workitems import lifecycle

logger = logging.getLogger(__name__)

_LOCK = text("SELECT pg_try_advisory_lock(CAST(:classid AS integer), CAST(:objid AS integer))")
_UNLOCK = text("SELECT pg_advisory_unlock(CAST(:classid AS integer), CAST(:objid AS integer))")
_LOCK_ARGS = {"classid": 3745, "objid": 197}

# The tracker or a code host could not answer now, or refused the credential.
# On a page read the label's pass stops; on one notice only its issue is held.
# Either way the label's cursor stays.
_DEFERRED = (Unavailable, Unauthorized, FeedbackUnavailable)

# The question rows whose ticket comments are read as answers (#5789 decision
# 1). ``posting`` is one: see `_AnswerAwaitsQuestion`.
_ANSWERING_STATES = (
    factory_questions.POSTING,
    factory_questions.OUTSTANDING,
    factory_questions.ANSWERED,
)


class _AnswerAwaitsQuestion(Exception):
    """An answer arrived while its question row is still ``posting``, or after
    the row left the answering states the poll's snapshot saw.

    While ``posting`` the question comment may be on the ticket already, but
    the row is not yet ``outstanding``; once the row is ``cleared`` or
    ``exhausted`` the comment is no answer at all. Either way admitting now
    would record a permanent ``not_outstanding`` receipt. The label pass holds
    the issue without a hold comment, and the next poll replays the notice
    against a fresh snapshot. ``reason`` is logged and names no ticket content.
    """

    def __init__(self, reason: str) -> None:
        super().__init__(reason)
        self.reason = reason


HOLD_MARKER = "curie-factory-intake-hold"
_HOLD_BODY = (
    "Curie could not start this issue yet: a tracker or code host it needs did not "
    "answer. Curie retries on its next poll; nothing is needed unless this persists."
)
# A hold for a rejected or unreadable credential instead names the operator's
# action (#4755): fixed text, never the token or the exception's words.
_CREDENTIAL_HOLD_BODY = (
    "Curie could not start this issue yet: a tracker or code host credential it "
    "needs was rejected or could not be read. The operator must replace that "
    "credential. Curie retries on its next poll."
)


@dataclass(frozen=True)
class _Scope:
    """One binding of one tracker, as the pass walks it."""

    registry: ForgeRegistry
    settings: Settings
    client: httpx.AsyncClient
    tracker: TrackerConfig
    binding: BindingConfig
    surface_kind: str
    location: str

    @property
    def cursor_key(self) -> tuple[str, str, str]:
        return (self.tracker.kind, self.tracker.host, self.binding.tracker_scope_id)


def _engine(sessionmaker: async_sessionmaker[AsyncSession]) -> Any:
    bind = sessionmaker.kw.get("bind")
    if bind is None:
        raise RuntimeError("tracker intake sessionmaker has no bind")
    return bind


async def poll_trackers(
    sessionmaker: async_sessionmaker[AsyncSession],
    settings: Settings,
    client: httpx.AsyncClient,
    *,
    due: dict[str, float],
    clock: float,
) -> None:
    """One locked pass over every non-GitHub tracker binding.

    ``due`` holds the caller's next due time per poll and sweep key, on the
    caller's monotonic ``clock``; a key not yet in it is due now. Returns
    without a tracker read when another replica holds the lock.
    """

    async with _engine(sessionmaker).connect() as connection:
        locked = (await connection.execute(_LOCK, _LOCK_ARGS)).scalar()
        await connection.commit()
        if not locked:
            return
        try:
            await _poll_locked(sessionmaker, settings, client, due=due, clock=clock)
        finally:
            await connection.execute(_UNLOCK, _LOCK_ARGS)
            await connection.commit()


def take_due(due: dict[str, float], key: str, clock: float, interval: float) -> bool:
    """Whether ``key`` is due at ``clock``; if so, schedule it ``interval`` later."""

    if interval <= 0 or clock < due.get(key, clock):
        return False
    due[key] = clock + interval
    return True


async def _poll_locked(
    sessionmaker: async_sessionmaker[AsyncSession],
    settings: Settings,
    client: httpx.AsyncClient,
    *,
    due: dict[str, float],
    clock: float,
) -> None:
    registry = forges_registry(settings)
    config = registry.config
    for tracker in config.trackers:
        if tracker.kind == GITHUB:
            continue
        polling = take_due(due, f"poll:{tracker.name}", clock, tracker.poll_interval_s)
        if polling:
            await _cancel_orphans(sessionmaker, registry, tracker)
        for binding in config.bindings:
            if binding.tracker != tracker.name:
                continue
            surface_kind, location = binding_location(binding, tracker)
            scope = _Scope(registry, settings, client, tracker, binding, surface_kind, location)
            running, answering = await _running(sessionmaker, scope)
            labels = await _labels(sessionmaker, scope, running)
            sweeps = {
                label
                for label in labels
                if take_due(
                    due,
                    f"sweep:{tracker.name}:{binding.name}:{label}",
                    clock,
                    settings.factory_reconcile_interval_s,
                )
            }
            if polling or sweeps:
                await _poll_binding(
                    sessionmaker,
                    scope,
                    running,
                    answering,
                    labels if polling else sorted(sweeps),
                    polling=polling,
                    sweeps=sweeps,
                )


async def _cancel_orphans(
    sessionmaker: async_sessionmaker[AsyncSession],
    registry: ForgeRegistry,
    tracker: TrackerConfig,
) -> None:
    """Cancel the tracker's running WorkItems whose scope no binding serves."""

    async with sessionmaker() as session:
        rows = await session.scalars(
            select(WorkItem).where(
                WorkItem.tracker_kind == tracker.kind,
                WorkItem.tracker_host == tracker.host,
                WorkItem.cancelled_at.is_(None),
            )
        )
        orphans = [
            item.tracker_issue
            for item in rows
            if binding_for_scope(registry, item.tracker_issue) is None
        ]
    for issue in orphans:
        async with sessionmaker() as session:
            await lock_issue(session, issue)
            existing = await work_item_for(session, issue)
            if existing is None or existing.cancelled_at is not None:
                continue
            result = await cancel_work_item(session, existing)
            await session.commit()
        logger.warning(
            "tracker intake cancelled work item %s on tracker %s: no binding serves its scope (%s)",
            existing.id,
            tracker.name,
            result.status,
        )


async def _labels(
    sessionmaker: async_sessionmaker[AsyncSession],
    scope: _Scope,
    running: dict[str, list[TrackerIssueRef]],
) -> list[str]:
    """The labels bound on the binding's surface plus those its open work runs under."""

    async with sessionmaker() as session:
        bound = await bound_labels(session, scope.registry, scope.surface_kind, scope.location)
    return sorted(set(bound) | set(running))


async def _running(
    sessionmaker: async_sessionmaker[AsyncSession], scope: _Scope
) -> tuple[dict[str, list[TrackerIssueRef]], dict[str, list[TrackerIssueRef]]]:
    """The binding scope's WorkItems not cancelled, by the label that admitted
    them, and the answering ones among them: those whose question row is in
    ``_ANSWERING_STATES``, grouped the same way."""

    async with sessionmaker() as session:
        rows = await session.execute(
            select(WorkItem, FactoryQuestionRound.state)
            .outerjoin(FactoryQuestionRound, FactoryQuestionRound.work_item_id == WorkItem.id)
            .where(
                WorkItem.tracker_kind == scope.tracker.kind,
                WorkItem.tracker_host == scope.tracker.host,
                WorkItem.tracker_scope_id == scope.binding.tracker_scope_id,
                WorkItem.cancelled_at.is_(None),
            )
        )
        running: dict[str, list[TrackerIssueRef]] = {}
        answering: dict[str, list[TrackerIssueRef]] = {}
        for item, state in rows.tuples():
            label = item.trigger_label or scope.tracker.label
            running.setdefault(label, []).append(item.tracker_issue)
            if state in _ANSWERING_STATES:
                answering.setdefault(label, []).append(item.tracker_issue)
    return running, answering


async def _poll_binding(
    sessionmaker: async_sessionmaker[AsyncSession],
    scope: _Scope,
    running: dict[str, list[TrackerIssueRef]],
    answering: dict[str, list[TrackerIssueRef]],
    labels: list[str],
    *,
    polling: bool,
    sweeps: set[str],
) -> None:
    for label in labels:
        try:
            tracker = tracker_for_binding(scope.registry, scope.client, scope.binding, label=label)
        except ForgeError:
            logger.warning(
                "tracker intake skipped binding %s: tracker %s cannot be built",
                scope.binding.name,
                scope.tracker.name,
            )
            return
        # A label whose page could not be read is not swept in the same pass:
        # the tracker could not answer it now. A held issue does not stop the
        # sweep, which skips that issue until the next pass.
        held: set[TrackerIssueRef] = set()
        polled = not polling or await _poll_label(
            sessionmaker,
            scope,
            tracker,
            label,
            running.get(label, []),
            answering.get(label, []),
            held,
        )
        if polling and polled:
            await _observe_existing_bases(sessionmaker, scope, tracker, label)
        if polled and label in sweeps:
            await _sweep_label(sessionmaker, scope, tracker, label, held)


async def _observe_existing_bases(
    sessionmaker: async_sessionmaker[AsyncSession], scope: _Scope, tracker: Tracker, label: str
) -> None:
    from .factory_base_reconcile import completed_base_relabel_authority, observe_base_labels
    from .forges.trackers import code_host_for_repository

    latest_status = (
        select(ExecutionRequest.status)
        .where(ExecutionRequest.work_item_id == WorkItem.id)
        .order_by(ExecutionRequest.sequence.desc())
        .limit(1)
        .scalar_subquery()
    )
    async with sessionmaker() as session:
        items = list(
            await session.scalars(
                select(WorkItem).where(
                    WorkItem.tracker_kind == scope.tracker.kind,
                    WorkItem.tracker_host == scope.tracker.host,
                    WorkItem.tracker_scope_id == scope.binding.tracker_scope_id,
                    WorkItem.trigger_label == label,
                    WorkItem.cancelled_at.is_(None),
                    or_(
                        latest_status.in_(("waiting", "running")),
                        completed_base_relabel_authority(),
                    ),
                )
            )
        )
    for item in items:
        try:
            ticket = await tracker.ticket_labels(item.tracker_issue)
            host = code_host_for_repository(scope.registry, scope.client, item.repository)
            repository = await host.resolve_repository(item.repository_project_id)
            if repository != item.repository or repository.path != item.repository_path:
                continue
            async with sessionmaker() as session:
                current = await session.get(WorkItem, item.id)
                if current is None or current.version != item.version:
                    continue
                await observe_base_labels(
                    session,
                    item=current,
                    labels=set(ticket.labels),
                    default_branch=repository.default_branch,
                    event_identity=None,
                    settings=scope.settings,
                    client=scope.client,
                )
                await session.commit()
        except (ForgeError, FeedbackUnavailable):
            continue


def _deferred(scope: _Scope, label: str, what: str, exc: Exception) -> None:
    """Log a deferred pass. A refused or unreadable credential is a WARNING with
    a fixed classification and never the exception's text (#4630), so an
    operator sees a rotation gone wrong; any other deferral stays INFO."""

    classification = (
        "credential unreadable"
        if isinstance(exc, CredentialUnreadable)
        else "authentication rejected"
        if isinstance(exc, Unauthorized)
        else None
    )
    if classification is not None:
        logger.warning(
            "tracker intake %s for tracker %s binding %s label %r deferred: %s",
            what,
            scope.tracker.name,
            scope.binding.name,
            label,
            classification,
        )
        return
    # A port error carries only its code, never forge text (ADR 0197).
    logger.info(
        "tracker intake %s for tracker %s binding %s label %r deferred: %s %s",
        what,
        scope.tracker.name,
        scope.binding.name,
        label,
        type(exc).__name__,
        exc,
    )


async def _hold(
    scope: _Scope, tracker: Tracker, label: str, issue: TrackerIssueRef, exc: Exception
) -> None:
    """Log one issue's deferral and say so on the issue once (upserted).

    The body follows the cause (#4755): a rejected or unreadable credential
    names the operator's action, anything else says the host did not answer.
    The credential classes are matched before any generic fallback, since
    ``CredentialUnreadable`` is an ``Unavailable``.
    """

    _deferred(scope, label, "notice", exc)
    body = (
        _CREDENTIAL_HOLD_BODY
        if isinstance(exc, (CredentialUnreadable, Unauthorized))
        else _HOLD_BODY
    )
    try:
        await tracker.marked_comments.upsert_marked(ReplyTarget.on_issue(issue), HOLD_MARKER, body)
    except ForgeError as failed:
        # The retained cursor is the retry authority; the hold is a courtesy.
        logger.info(
            "tracker intake for binding %s could not post a hold: %s",
            scope.binding.name,
            type(failed).__name__,
        )


async def _poll_label(
    sessionmaker: async_sessionmaker[AsyncSession],
    scope: _Scope,
    tracker: Tracker,
    label: str,
    running: list[TrackerIssueRef],
    answering: list[TrackerIssueRef],
    held: set[TrackerIssueRef],
) -> bool:
    """Poll one label from its stored cursor; False when the page was not read.

    A deferred notice adds its issue to ``held``: that issue's later notices
    wait, the others are applied, and the cursor stays for the next poll to
    replay. An answer to a question still ``posting`` holds its issue the same
    way, without a hold comment.
    """

    key = f"marked:{label}"
    stored = await _load_cursor(sessionmaker, scope, key)
    try:
        page = await tracker.poll_marked(stored, running=tuple(running), answering=tuple(answering))
    except _DEFERRED as exc:
        _deferred(scope, label, "poll", exc)
        return False
    except ValueError:
        # A stored cursor this adapter cannot read is left as it is: resetting
        # it to a first poll would drop the adds since.
        logger.warning(
            "tracker intake for tracker %s binding %s label %r has an unreadable cursor",
            scope.tracker.name,
            scope.binding.name,
            label,
        )
        return False
    for notice in page.notices:
        if notice.issue in held:
            continue
        try:
            await _apply(sessionmaker, scope, tracker, label, notice)
        except _DEFERRED as exc:
            held.add(notice.issue)
            await _hold(scope, tracker, label, notice.issue, exc)
        except _AnswerAwaitsQuestion as waiting:
            # Identifiers only; nothing is posted on the ticket.
            held.add(notice.issue)
            logger.info(
                "tracker intake for binding %s label %r holds an answer: %s",
                scope.binding.name,
                label,
                waiting.reason,
            )
    if not held:
        await _save_cursor(sessionmaker, scope, key, page.cursor)
    return True


async def _sweep_label(
    sessionmaker: async_sessionmaker[AsyncSession],
    scope: _Scope,
    tracker: Tracker,
    label: str,
    held: set[TrackerIssueRef],
) -> None:
    """Apply the latest label add of every labeled issue again (plan D2).

    No cursor is read or written. An admitted issue replays under its request
    id; a refused one is judged again on its current ticket. An issue in
    ``held`` is skipped, and one that defers here is held.
    """

    try:
        page = await tracker.poll_marked(None, running=(), answering=())
    except _DEFERRED as exc:
        _deferred(scope, label, "sweep", exc)
        return
    for notice in page.notices:
        if notice.disposition is not Disposition.ADMIT or notice.issue in held:
            continue
        try:
            await _apply(sessionmaker, scope, tracker, label, notice)
        except _DEFERRED as exc:
            held.add(notice.issue)
            await _hold(scope, tracker, label, notice.issue, exc)


async def _load_cursor(
    sessionmaker: async_sessionmaker[AsyncSession], scope: _Scope, key: str
) -> str | None:
    async with sessionmaker() as session:
        row = await session.get(FactoryPollCursor, scope.cursor_key)
    if row is None or not isinstance(row.etags, dict):
        return None
    value = row.etags.get(key)
    return value if isinstance(value, str) else None


async def _save_cursor(
    sessionmaker: async_sessionmaker[AsyncSession], scope: _Scope, key: str, cursor: str
) -> None:
    async with sessionmaker() as session:
        row = await session.get(FactoryPollCursor, scope.cursor_key)
        if row is None:
            kind, host, scope_id = scope.cursor_key
            session.add(
                FactoryPollCursor(
                    tracker_kind=kind,
                    tracker_host=host,
                    tracker_scope_id=scope_id,
                    scope_path=scope.binding.name,
                    etags={key: cursor},
                    updated_at=datetime.now(UTC),
                )
            )
        else:
            etags = dict(row.etags) if isinstance(row.etags, dict) else {}
            etags[key] = cursor
            row.etags = etags
            row.scope_path = scope.binding.name
            row.updated_at = datetime.now(UTC)
        await session.commit()


async def _apply(
    sessionmaker: async_sessionmaker[AsyncSession],
    scope: _Scope,
    tracker: Tracker,
    label: str,
    notice: MarkedNotice,
) -> None:
    """Apply one notice under its issue lock, committing what it decided.

    A deliberate refusal returns; a deferral raises one of ``_DEFERRED``, or
    `_AnswerAwaitsQuestion`, so the notice's issue is held and the label's
    cursor stays. An answer's admission commits or rolls back its own
    transaction, so the closing commit then has nothing left to write.
    """

    async with sessionmaker() as session:
        await lock_issue(session, notice.issue)
        try:
            if not await tracker.verify_current(notice):
                return
            if notice.disposition is Disposition.ADMIT:
                await _admit(session, scope, tracker, label, notice)
            elif notice.disposition is Disposition.MENTION:
                await _mention(session, scope, tracker, notice)
            elif notice.disposition is Disposition.ANSWER:
                await _answer(session, scope, tracker, notice)
            elif notice.disposition is Disposition.CANCEL:
                await _cancel(
                    session,
                    scope,
                    label,
                    notice,
                    cause="issue_deleted" if notice.event_id == "deleted" else "issue_cancelled",
                )
            else:
                assert_never(notice.disposition)
        except NotFound:
            await session.rollback()
            if notice.disposition is Disposition.CANCEL:
                await lock_issue(session, notice.issue)
                await _cancel(session, scope, label, notice, cause="issue_deleted")
                await session.commit()
                return
            # A mention or an answer on a missing issue is dropped.
            logger.info(
                "tracker intake for binding %s skipped a notice on a missing issue",
                scope.binding.name,
            )
            return
        except BaseException:
            await session.rollback()
            raise
        await session.commit()


async def _comment(tracker: Tracker, issue: TrackerIssueRef, marker: str, body: str) -> None:
    try:
        await tracker.marked_comments.upsert_marked(ReplyTarget.on_issue(issue), marker, body)
    except ForgeError:
        raise FeedbackUnavailable("refusal_comment_unavailable") from None


async def _record_tracker_selection(
    session: AsyncSession,
    scope: _Scope,
    tracker: Tracker,
    issue: TrackerIssueRef,
    label: str,
    notice: MarkedNotice,
) -> None:
    """Persist the normalized selection after source and actor authority.

    Only GitLab and Jira Cloud are implemented normalized tracker pairs in this
    delivery; Linear keeps its existing admission path untouched. A Jira issue
    created with the pickup label already present uses the adapter's stable
    ``creation:<issue_id>:<created_ms>`` notice identity. A missing issue
    display key/link is optional evidence and never drops an otherwise verified
    occurrence.
    """

    if issue.kind not in {GITLAB, JIRA_CLOUD}:
        return
    issue_url: str | None
    try:
        issue_url = tracker.issue_url(issue)
    except ForgeError:
        issue_url = None
    await record_tracker_selection(
        session,
        issue=issue,
        label=label,
        provider_event_id=notice.event_id,
        occurred_at=notice.occurred_at,
        actor=notice.actor,
        issue_url=issue_url,
        connection_provenance={
            "tracker_kind": scope.tracker.kind,
            "tracker_host": scope.tracker.host,
            "tracker_scope_id": scope.binding.tracker_scope_id,
            "binding": scope.binding.name,
        },
    )


async def _admit(
    session: AsyncSession,
    scope: _Scope,
    tracker: Tracker,
    label: str,
    notice: MarkedNotice,
) -> None:
    issue = notice.issue
    binding = scope.binding
    if not await may_start_with(binding.start_authority, issue, notice.actor, tracker=tracker):
        logger.info(
            "tracker intake for binding %s ignored a label by an account without start authority",
            binding.name,
        )
        return
    await _record_tracker_selection(session, scope, tracker, issue, label, notice)
    existing = await work_item_for(session, issue)
    has_rules = (
        await session.scalar(
            select(CoworkerIntakeRule.id)
            .where(
                CoworkerIntakeRule.signal_key == coworker_intake.TRACKER_SIGNAL_KEY,
                CoworkerIntakeRule.resource_native_id == issue.scope_id,
                CoworkerIntakeRule.legacy_trigger_id.is_(None),
            )
            .limit(1)
        )
        is not None
    )
    ticket = None
    rule_signal: AdmissionSignal | None = None
    if has_rules:
        ticket = await tracker.ticket_labels(issue)
        envelope = tracker_selection_envelope(
            source_system_kind=issue.kind,
            source_host=issue.host,
            resource_native_id=issue.scope_id,
            subject_native_id=issue.issue_id,
            provider_event_id=notice.event_id,
            occurred_at=notice.occurred_at,
            label=label,
            logical_key=tracker_issue_logical_work_key(issue),
            actor_id=notice.actor.id if notice.actor is not None else None,
            actor_login=notice.actor.login if notice.actor is not None else None,
        )
        envelope["connection_provenance"] = {
            "tracker_kind": issue.kind,
            "tracker_host": issue.host,
            "binding": binding.name,
        }
        evaluation = await coworker_intake.evaluate_rules_in(
            session,
            envelope,
            labels=tuple(sorted(ticket.labels)),
            existing=existing,
        )
        if evaluation.outcome == "conflict":
            await _comment(
                tracker,
                issue,
                "<!-- curie-intake-conflict -->",
                "Curie did not start this issue: "
                f"{evaluation.message}\n\n<!-- curie-intake-conflict -->\n",
            )
            return
        if evaluation.outcome == "denied":
            logger.info(
                "tracker intake refused %s label %r: rule denied", binding.name, label
            )
            return
        if evaluation.outcome == "match" and evaluation.selected is not None:
            selected_rule = evaluation.selected
            assert selected_rule.agent_id is not None
            rule_surface = await agent_binding(
                session, selected_rule.agent_id, scope.surface_kind, scope.location
            )
            if rule_surface is None:
                await _comment(
                    tracker,
                    issue,
                    "<!-- curie-intake-conflict -->",
                    "Curie did not start this issue: the selected co-worker has no route "
                    "for this source.\n\n<!-- curie-intake-conflict -->\n",
                )
                return
            surface = rule_surface
            rule_signal = AdmissionSignal(
                "label",
                work_type_id=selected_rule.work_type_id,
                intake_rule_id=selected_rule.rule.id,
            )
    if rule_signal is None:
        bound = await bound_labels(session, scope.registry, scope.surface_kind, scope.location)
        matches = bound.get(label, [])
        if len(matches) != 1:
            if matches:
                logger.warning(
                    "tracker intake refused binding %s label %r: agents %s all serve it",
                    binding.name,
                    label,
                    ", ".join(str(row.agent_id) for row in matches),
                )
            else:
                logger.info(
                    "tracker intake refused binding %s label %r: binding_missing",
                    binding.name,
                    label,
                )
            return
        surface = matches[0]
    if (
        existing is not None
        and issue.kind == LINEAR
        and issue.display_key is not None
        and existing.tracker_display_key != issue.display_key
    ):
        # A moved issue keeps its stable id but answers a new key; the stored
        # key is what links and the issue read render.
        existing.tracker_display_key = issue.display_key
        await session.flush()
    if ticket is None:
        ticket = await tracker.ticket_labels(issue)
    if rule_signal is None:
        refusal = label_refusal(
            label=label,
            owner_label=None if existing is None else existing.trigger_label or scope.tracker.label,
            other_agent=existing is not None and existing.agent_id != surface.agent_id,
            present=sorted(name for name in bound if name in ticket.labels),
        )
        if refusal is not None:
            await _comment(tracker, issue, LABEL_REFUSAL_MARKER, refusal[1])
            return
    chosen = resolve_repository(
        binding, tracker=scope.tracker, labels=ticket.labels, components=ticket.components
    )
    if isinstance(chosen, Refusal):
        await _comment(tracker, issue, REPO_REFUSAL_MARKER, refusal_body(chosen))
        return
    try:
        connection, _, repository = await _chosen_repository(scope, chosen)
    except NotFound:
        await tracker.ticket_labels(issue)
        logger.warning(
            "tracker intake for binding %s refused repository alias %s path %s: "
            "not found or inaccessible",
            binding.name,
            chosen.alias,
            chosen.path,
        )
        await _comment(
            tracker,
            issue,
            REPO_REFUSAL_MARKER,
            f"Curie did not start this issue: repository `{chosen.alias}` was not found or "
            "could not be accessed. Check this binding's repository path and code host "
            "permissions, then re-add the factory label."
            f"\n\n{REPO_REFUSAL_MARKER}\n",
        )
        return
    if existing is None and await _rediscovered(scope, tracker, notice, repository):
        return
    admission = await _admission(
        tracker,
        scope,
        label,
        notice,
        surface.agent_id,
        connection,
        repository,
        admission_signal=rule_signal,
    )
    async with AsyncSession(
        bind=await session.connection(),
        join_transaction_mode="create_savepoint",
        expire_on_commit=False,
    ) as dispatch:
        result = await workitem_dispatch.readmit(dispatch, admission)
        if existing is None and isinstance(result, lifecycle.WorkItemOutcome):
            from .factory_base_reconcile import initialize_base_selection

            await initialize_base_selection(
                dispatch,
                item_id=result.work_item.id,
                labels=set(ticket.labels),
                default_branch=repository.default_branch,
                settings=scope.settings,
            )
    _log_dispatch(scope, result)


async def _chosen_repository(
    scope: _Scope, repo: RepositoryBindingConfig
) -> tuple[CodeHostConnection, CodeHost, RepositoryRef]:
    """The chosen repository's code host entry, its adapter, and the repository
    read now by its configured path; the answer's immutable id must be the
    configured one, or the repository is refused as moved."""

    connection = scope.registry.code_host(repo.code_host)
    descriptor = RepositoryRef(
        connection.config.kind, connection.config.host, repo.project_id, repo.path
    )
    code_host = connection.adapter(scope.client, repository=descriptor)
    repository = await resolve_stored(code_host, descriptor)
    return connection, code_host, repository


async def _rediscovered(
    scope: _Scope, tracker: Tracker, notice: MarkedNotice, repository: RepositoryRef
) -> bool:
    """True when the code host already has this issue's factory publication,
    so an admission with no local WorkItem is refused (#4629).

    An open, ambiguous or unconfirmed (Bitbucket Cloud, #4747) one is named
    on the issue; a completed one
    whose trigger this notice replays is only logged. Evidence that cannot be
    read completely defers (one of ``_DEFERRED``), so the cursor stays. A
    `NotFound` from the listing defers too: the repository was just resolved, so
    a missing answer is incomplete evidence, not a missing issue.
    """

    code_host = factory_rediscovery.publishing_code_host(scope.settings, scope.client, repository)
    try:
        found = await factory_rediscovery.rediscover(
            tracker, code_host, notice.issue, repository, event_at=notice.occurred_at
        )
    except (Unavailable, Unauthorized):
        raise
    except ForgeError as exc:
        raise Unavailable("publication_listing") from exc
    if found.verdict == "clear":
        return False
    try:
        await factory_rediscovery.report(tracker, notice.issue, found)
    except ForgeError:
        raise FeedbackUnavailable("publication_report_unavailable") from None
    logger.info(
        "tracker intake for binding %s refused an admission: publication_exists (%s)",
        scope.binding.name,
        found.verdict,
    )
    return True


async def _admission(
    tracker: Tracker,
    scope: _Scope,
    label: str,
    notice: MarkedNotice,
    agent_id: uuid.UUID,
    connection: CodeHostConnection,
    repository: RepositoryRef,
    *,
    admission_signal: AdmissionSignal | None = None,
) -> Admission:
    """The admission facts on the chosen repository."""

    installation = await connection.installation_for(repository)
    kind, address, conversation = reply_route(scope.registry, notice.issue, repository.path)
    return Admission(
        agent_id=agent_id,
        kind=kind,
        address=address,
        reply_conversation_id=conversation,
        issue=notice.issue,
        repository=repository,
        code_host_installation_id=installation,
        objective=issue_link(scope.registry, notice.issue, repository),
        requester=f"{tracker.kind}:{notice.actor.id}:{notice.actor.login}",
        request_id=notice_request_id(notice),
        trigger_label=label,
        # The installation's mode and never an owner: the actor is not one (#5376).
        model_auth_mode=scope.settings.factory_model_auth_mode,
        admission_signal=admission_signal or AdmissionSignal("label"),
    )


async def _mention(
    session: AsyncSession, scope: _Scope, tracker: Tracker, notice: MarkedNotice
) -> None:
    issue = notice.issue
    existing = await work_item_for(session, issue)
    if existing is None:
        return
    binding = scope.binding
    if not await may_start_with(binding.start_authority, issue, notice.actor, tracker=tracker):
        logger.info(
            "tracker intake for binding %s ignored a mention by an account without start authority",
            binding.name,
        )
        return
    # The comment's kind is decided now, under the WorkItem lock, not by the
    # answering set the poll was given: a mention on an answering issue is an
    # answer, however the poll delivered it (a second label's poll, a page
    # replayed after the round cleared, a question posted mid-poll).
    work_item_id = existing.id
    if await lifecycle.lock_work_item(session, work_item_id) is None:
        return
    comment_id = mention_comment_id(issue.kind, notice.event_id)
    decided = await session.scalar(
        select(FactoryAnswerReceipt.work_item_id).where(
            FactoryAnswerReceipt.work_item_id == work_item_id,
            FactoryAnswerReceipt.comment_key == comment_id,
        )
    )
    if decided is not None:
        logger.info(
            "tracker intake for binding %s skipped a mention already decided as an answer "
            "on work item %s",
            binding.name,
            work_item_id,
        )
        return
    # Whether it answers or revises, a mention acts only on the open issue that
    # still carries the WorkItem's trigger label, with its comment standing
    # (#5789 decision 3). The mention's own check, made under whichever
    # label's poll delivered it, does not say so on every tracker (GitLab's
    # reads only the note), and a mention replayed after a hold can arrive
    # before the poll that cancels the WorkItem.
    trigger_label = existing.trigger_label or scope.tracker.label
    as_answer = replace(notice, disposition=Disposition.ANSWER, marker=trigger_label)
    if not await tracker.verify_current(as_answer):
        logger.info(
            "tracker intake for binding %s ignored a mention on work item %s whose issue is "
            "closed or no longer carries its trigger label",
            binding.name,
            work_item_id,
        )
        return
    state = await session.scalar(
        select(FactoryQuestionRound.state).where(FactoryQuestionRound.work_item_id == work_item_id)
    )
    if state in _ANSWERING_STATES:
        await _to_answer_core(session, scope, tracker, notice, work_item_id)
        return
    surface = await agent_binding(session, existing.agent_id, scope.surface_kind, scope.location)
    if surface is None:
        return
    repository = existing.repository
    kind, address, conversation = reply_route(scope.registry, issue, repository.path)
    link = issue_link(scope.registry, issue, repository)
    admission = Admission(
        agent_id=existing.agent_id,
        kind=kind,
        address=address,
        reply_conversation_id=conversation,
        issue=issue,
        repository=repository,
        code_host_installation_id=existing.code_host_installation_id,
        objective=mention_objective(
            link, issue.kind, mention_comment_id(issue.kind, notice.event_id)
        ),
        requester=f"{tracker.kind}:{notice.actor.id}:{notice.actor.login}",
        request_id=notice_request_id(notice),
        model_auth_mode=scope.settings.factory_model_auth_mode,
    )
    async with AsyncSession(
        bind=await session.connection(),
        join_transaction_mode="create_savepoint",
        expire_on_commit=False,
    ) as dispatch:
        result = await workitem_dispatch.admit_revision(dispatch, admission)
    _log_dispatch(scope, result)


async def _answer(
    session: AsyncSession, scope: _Scope, tracker: Tracker, notice: MarkedNotice
) -> None:
    """Hand a person's comment on an answering issue to the answer core (#5789
    decisions 4 and 5): who may answer is who may start the ticket, read now.

    Logs identifiers only, never the comment's text. Raises
    `_AnswerAwaitsQuestion` while the question row is ``posting``, or when it
    left the answering states after the poll's snapshot.
    """

    issue = notice.issue
    existing = await work_item_for(session, issue)
    if existing is None:
        return
    binding = scope.binding
    if not await may_start_with(binding.start_authority, issue, notice.actor, tracker=tracker):
        logger.info(
            "tracker intake for binding %s ignored an answer by an account without start authority",
            binding.name,
        )
        return
    await _to_answer_core(session, scope, tracker, notice, existing.id)


async def _to_answer_core(
    session: AsyncSession,
    scope: _Scope,
    tracker: Tracker,
    notice: MarkedNotice,
    work_item_id: uuid.UUID,
) -> None:
    """`factory_questions.admit_answer` for an authorized comment, held while
    the question row is ``posting`` or no longer answering. The caller checked
    start authority."""

    # Under the WorkItem lock the row cannot move into ``posting``; only the
    # tracker write, which does not take this lock, moves it out of it.
    if await lifecycle.lock_work_item(session, work_item_id) is None:
        return
    state = await session.scalar(
        select(FactoryQuestionRound.state).where(FactoryQuestionRound.work_item_id == work_item_id)
    )
    if state == factory_questions.POSTING:
        await session.rollback()
        raise _AnswerAwaitsQuestion("its question is still posting")
    if state not in _ANSWERING_STATES:
        # Only an adapter's ``ANSWER`` reaches this: the round left the
        # answering states after the poll's snapshot.
        await session.rollback()
        raise _AnswerAwaitsQuestion("its question round ended after the poll's snapshot")
    issue = notice.issue
    facts = factory_questions.AnswerFacts(
        work_item_id=work_item_id,
        issue=issue,
        comment_id=mention_comment_id(issue.kind, notice.event_id),
        created_at=notice.occurred_at,
        requester=f"{tracker.kind}:{notice.actor.id}:{notice.actor.login}",
    )
    try:
        await factory_questions.admit_answer(session, facts)
    except factory_questions.AnswerNotAdmitted as refused:
        # ``work_item_id`` is a plain value: the core rolled back, so no
        # ORM attribute is read after it.
        logger.info(
            "tracker intake for binding %s did not admit an answer on work item %s: %s",
            scope.binding.name,
            work_item_id,
            refused.code,
        )


async def _cancel(
    session: AsyncSession,
    scope: _Scope,
    label: str,
    notice: MarkedNotice,
    *,
    cause: lifecycle.CancellationCause,
) -> None:
    """Removing the label that admitted the WorkItem, or closing the issue, cancels it."""

    existing = await work_item_for(session, notice.issue)
    if existing is None:
        return
    if (existing.trigger_label or scope.tracker.label) != label:
        return
    await cancel_work_item(session, existing, cause=cause)


def _log_dispatch(scope: _Scope, result: Any) -> None:
    code = getattr(result, "code", None)
    if code is not None:
        logger.info("tracker intake dispatch for binding %s refused: %s", scope.binding.name, code)
