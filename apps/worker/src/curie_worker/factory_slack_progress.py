"""Durable factory run progress in one Slack thread per WorkItem (#5414, #5380, #5715).

``factory_slack_threads`` binds a WorkItem to its Slack root for the WorkItem's
whole life, across revisions. Its ``origin`` says how the root came to be:

1. ``configured``: an agent with ``factory_slack_channel`` set posts each
   factory run's progress to that channel, as the agent's one Slack binding
   for that channel (exactly one ``agent_channels`` row of kind ``slack`` with
   that address and an adapter; the adapter names the posting identity).
   Discovery below inserts such a thread unrooted and owes its root post, one
   short line naming the repository and issue. Nothing is discovered for an
   agent without a destination or whose destination has no single bound
   identity. The thread stays in the channel its root was posted to for as
   long as the agent has any destination: changing the destination moves only
   WorkItems discovered afterward, and clearing it stops every configured
   thread.
2. ``kickoff``: the API's Slack kickoff route inserts the thread already
   rooted at the message that started the run, so no root post is ever owed
   and discovery skips the WorkItem. It needs no destination: clearing,
   setting or changing ``factory_slack_channel`` neither stops nor moves it.
   The route also stores the dispatcher's placeholder reply as ``card_ts`` and
   the sender as ``requester_slack_user``.

Origin is stored, never inferred from ``root_ts``. For both origins a thread
is delivered only while its channel still holds exactly one adapter-bearing
Slack binding of the agent and that binding names the thread's identity; a
removed or changed binding leaves its posts owed and its card unedited until
it is restored.

Each thread has one live progress card (``factory_slack_card``), the first
reply under the root. It always shows the shown request: the latest
implementation request at or after ``first_sequence``, so a steering revision
or an automatic retry changes the card and never adds a second one. A kickoff
thread's card is the placeholder. Any other thread owes one ``card`` post, a
plain line the first edit replaces. It is owed when the shown request was
live at or after the durable migration cutoff, even across a worker outage.

Each pass re-renders every card whose shown request is live or ended after
the card's last edit, under a per-thread lease, because a replace edit carries
no revision and lands last write wins. An edit is a reply wire 1.3 replace and
is sent only when the render's digest differs from the last acknowledged one,
and, while the run is live, at least ``card_edit_spacing_seconds`` after the
previous edit. A finished, stopped or needs a person render is sent at once.
A refused edit keeps the lease's expiry as its retry time.

``factory_slack_posts`` is the owed outbox, with the lease discipline of
``remediation_receipts``. Each pass first materializes what is owed from
existing records, with no lifecycle hook:

1. a configured thread and its root post for a WorkItem with an eligible
   request. A request is eligible when it was live at or after
   ``factory_slack_since`` (created then or later, still open, or ended then or
   later). ``first_sequence`` is the smallest eligible sequence, set once here
   and never advanced (a kickoff thread's is its kickoff request's). A
   configured thread with no root post yet, which Alembic revision 0188
   records ahead of a WorkItem's next request, gets its root post once an
   eligible request at or after its ``first_sequence`` exists, and its
   ``first_sequence`` moves to that request;
2. the card post described above;
3. one ``needs_person`` reply per request at or after ``first_sequence`` that
   ended ``failed`` or ``expired`` with no automatic retry admitted, and one
   ``ready`` reply per implementation request whose own publication opened or
   updated the WorkItem's pull request. Both mention the requester: the
   kickoff sender, or for a configured thread the WorkItem owner's (else
   requester's) one active Slack link in the posting identity's workspace,
   and no one when there is none. A request a pre-card ``terminal`` or
   ``pull_request`` post already announced owes neither. The public role's
   ``needs_person`` payload is empty: at delivery it names the last reported
   step and the recorded cause, and links the ticket and an open pull request
   only when the API verifies that the repository is shareable;
4. one reply per eligible maintenance outcome, in recorded order. A CI settlement
   recorded while maintenance repair is enabled names the checked head and
   distinguishes verified green from permitted no CI;

5. one ``decision`` reply per offer of a factory work-item decision (ADR
   0299) asked at or after ``first_sequence`` while it is outstanding (keyed
   by decision id and question version, so a refreshed offer posts again and
   an offer refreshed or answered before delivery is never sent), and one
   ``decision_resolved`` reply once it is answered. Both payloads are empty
   and the text is rendered at delivery from an allowlisted projection of the
   decision row: the run id, the decision reference, the proposed level's
   name and what it permits, the reply forms, and after resolution the
   outcome. Never the repository, URLs, evidence or paths; the origin role
   may add the category. No one is mentioned;
6. one ``help_over`` reply for a thread's latest ``needs_person`` or
   ``needs_answer`` reply that went out, once a person has nothing left to do:
   a new request is live, the question is answered, the checks passed after the
   run ended, or the pull request or the ticket is closed. The state is read
   again at delivery, and a reply whose state no longer holds is never sent. It
   covers only a change of the last hour, so a first start does not announce
   old ones. It is a ``maintenance`` row keyed ``help_over:<request id>``: like
   maintenance it says what happened after a run ended, and the kinds a stored
   row may have do not change. A ``needs_person`` reply still unsent when the
   next request is live is dropped, and then owes no ``help_over``.

``phase``, ``pull_request`` and ``terminal`` rows from before the card are
never delivered and never hold a later post back. A worker from before the
decision kinds filters them out of its claim and earlier-post reads, so they
neither deliver nor hold a later post back there either.

``factory_slack_refusal_posts`` is a second outbox, one row per intake notice
that resolved an agent with a factory Slack channel. A refusal has no
WorkItem, so it is one channel post and never a thread reply.

``factory_grant_notices`` is one direct message per owner and enrollment
generation (#5720). A personal request that ends ``failed`` with
``authentication_required`` owes it only while the owner's enrollment is still
active at the WorkItem's generation. The first such failure's issue is the
one named. Delivery is ``chat.postMessage`` to the owner's Slack user id, resolved
again at send from the one active link in the serving workspace. A revoked,
reassigned, disabled or disconnected link sends nothing and logs
``grant_notice_no_recipient`` once. The issue title is read at send. While it
is still empty the notice waits, then sends the sentence without a title so
the line stays grammatical.

A public thread's root is posted with the repository, the issue number and the
link, and no provider is asked first. ``title_roots`` then edits the issue
title into a root this worker just posted, once, when the API verified that the
repository is publicly readable. It runs beside the passes, never inside one,
so a slow check holds back no post. The title is not owed: it is tried a few
times from memory, and a root without one keeps its first text. A thread
rooted at a person's own message has no root post and gets no title.

Every root post ends with the run's latest status. ``show_statuses`` edits that
line when the status changes, after the titles and beside the passes. The
thread's ``root_status`` is what the message shows, and a root an earlier release
posted has none and is never edited. Every edit of a root writes its whole text
under one advisory lock, so none removes what another added. An edit that failed
may still land: the next one waits until it cannot, then always goes out.

A public ``needs_answer`` reply works the same way (ADR 0323): it is
posted with the link only, and ``show_questions`` then edits the questions into
it, in a lane of its own. The API reads them back from the ticket, because no
question text is stored. The reply keeps its first text for a repository that
is not verified as public, and when the round no longer waits for an answer.

Delivery of a WorkItem is ordered by (sequence, rank, ordinal): the root first,
then the card, every other post only once the root has a ts, and never a post
before an earlier unposted one of the same WorkItem. A rejected send stays
owed and is retried after a backoff, including a send for an identity this
worker has no token for; only an invalid target fails permanently. Delivery is
at least once: a crash between the post and its record posts again. Payloads
hold structured fields only; text is rendered at delivery with Slack's ``&``,
``<`` and ``>`` escaped.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import re
import time
import uuid
from collections import deque
from collections.abc import AsyncIterator, Awaitable, Callable, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any, Final

from channel_protocol import MESSAGE_VERSION, MessageLink, OutboundMessage
from channel_protocol.reply import (
    PROGRESS_REPLY_WIRE_VERSION,
    SCOPED_REPLY_WIRE_VERSION,
    ReplyPost,
    ReplyTarget,
    ReplyUpdate,
)
from curie_channel_gateway.reply_errors import InvalidReplyTargetError, reply_error_response
from curie_internal.factory_cause import PERSONAL_RESUME_STEPS, stop_cause
from curie_internal.factory_draft import UNAPPROVED_DRAFT_LINE
from sqlalchemy import text
from sqlalchemy.engine import RowMapping
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine

from . import factory_slack_marks as marks
from .factory_slack_card import (
    HELP_OVER_CHECKS_PASSED,
    PUBLIC_STARTING_TEXT,
    ROOT_WORKING,
    CardRender,
    CardRequest,
    CardSubject,
    card_reports,
    help_over_text,
    inert_title,
    needs_person_text,
    public_stop_text,
    question_text,
    ready_text,
    render_card,
    render_public_card,
    starting_text,
    with_latest_status,
    with_questions,
)
from .factory_slack_marks import marked
from .reply_sink import ReplySink, TargetRoute

logger = logging.getLogger(__name__)

_SAFE_SCHEMA = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_SLACK_KIND: Final = "slack"
_TEXT_MAX: Final = 2000
_ERROR_MAX: Final = 2000
_PERMANENT_ERRORS: Final = (InvalidReplyTargetError,)
_STEERING_AT_SOURCE: Final = """
    (g.source_identity, g.source_channel, g.source_root_ts) =
    (t.channel_identity, t.channel, t.root_ts)
"""


class FactorySlackProgressError(RuntimeError):
    """A post lease or acknowledgment lost its compare and set."""


def _escaped(value: object) -> str:
    """Slack's three control characters, escaped so nothing in ``value`` is live."""

    raw = str(value)
    bounded = raw if len(raw) <= _TEXT_MAX else raw[: _TEXT_MAX - 1] + "..."
    return bounded.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")


_REFUSAL_SENTENCES: Final[dict[str, str]] = {
    "actor_bot": (
        "The factory label was added by a bot account. Please ask a person with write access to "
        "add it again"
    ),
    "actor_own_app": (
        "The factory label was added through Curie's own GitHub App. Please add it on GitHub, or "
        "through another tool"
    ),
    "actor_unverifiable": (
        "It couldn't be confirmed who added the factory label. Please ask a person with write "
        "access to add it again"
    ),
    "publication_completed": (
        "This ticket already has a completed factory pull request. To run it again, please remove "
        "the factory label and add it back"
    ),
    "installation_changed": (
        "Earlier work on this ticket belongs to a previous installation of the GitHub App. Please "
        "ask your Curie administrator to recover or close it, then add the factory label again"
    ),
}
_REFUSAL_REASONS: Final[tuple[str, ...]] = (
    "actor_bot",
    "actor_own_app",
    "actor_no_permission",
    "actor_unverifiable",
    "personal_owner_required",
    "enrollment_inactive",
    "publication_completed",
    "installation_changed",
)
# A literal, so the worker SQL contract can plan the refusal INSERT. The assert
# keeps it the same list as _REFUSAL_REASONS.
_REFUSAL_REASON_SQL = (
    "'actor_bot', 'actor_own_app', 'actor_no_permission', 'actor_unverifiable', "
    "'personal_owner_required', 'enrollment_inactive', 'publication_completed', "
    "'installation_changed'"
)
assert _REFUSAL_REASON_SQL == ", ".join(repr(reason) for reason in _REFUSAL_REASONS)
# The WorkItem owns the issue identity; a revision objective contains instructions.
_ISSUE_URL_SQL = """
    CASE WHEN w.tracker_kind = 'github'
         THEN 'https://' || w.tracker_host || '/' || w.repository_path
              || '/issues/' || w.tracker_issue_id
         ELSE (
             SELECT NULLIF(split_part(split_part(split_part(initial.objective,
                        '?focusedCommentId=', 1), '#', 1), chr(10), 1), '')
               FROM {requests} initial
              WHERE initial.work_item_id = w.id
              ORDER BY initial.sequence
              LIMIT 1
         ) END
"""
# The root line's fields for an unposted root. Aliases are w and n.
_ROOT_PAYLOAD_SQL = """
    jsonb_strip_nulls(jsonb_build_object(
        'repository_path', w.repository_path,
        'issue_id', w.tracker_issue_id,
        'display_key', w.tracker_display_key,
        'title', n.subject_title,
        'ticket_url', {issue_url}
    ))
"""
# The kinds this lane delivers. Rows of the pre-card kinds stay in the table
# and neither deliver nor hold a later post back.
_DELIVERED_KINDS_SQL = "'root', 'card', 'needs_person', 'needs_answer', 'ready', 'maintenance'"
# The post key prefix of a `help_over_text` reply.
_HELP_OVER_KEY: Final = "help_over:"
# ``moment`` came after the call for help ``h`` went out, and within the last hour.
_AFTER_HELP_SQL = "({moment} > h.posted_at AND {moment} > now() - interval '1 hour')"
# A restart removes the factory label and adds it back; only a longer absence is an end.
_HELP_OVER_RELABEL: Final = "interval '3 minutes'"
_LIVE_SQL = "'queued', 'waiting', 'running', 'cancellation_requested'"
_CARD_SEND_TIMEOUT: Final = 30.0
# A public root's title is tried this often in all, this far apart.
_TITLE_ATTEMPTS: Final = 3
_TITLE_RETRY_SECONDS: Final = 30.0
# Roots waiting for a title, at most. More than this in an outage go without one.
# The same limits hold for replies waiting for their questions.
_TITLE_BACKLOG: Final = 100
# What ``root_status`` holds after an edit that failed: the message may show either text.
_ROOT_UNKNOWN: Final = "unknown"
# Longer than the gateway works on one reply (120 seconds), so a failed edit of a root
# cannot land after the next one.
_ROOT_EDIT_WAIT: Final = "interval '3 minutes'"
# The read of a root's public facts and its edit, together.
_ROOT_EDIT_TIMEOUT: Final = 45.0
# A merged, closed or canceled root this old is not read again.
_ROOT_STATUS_WINDOW: Final = "interval '90 days'"
# The latest implementation request at or after the thread's first sequence,
# the one the card shows. Alias t is the thread.
_SHOWN_SQL = """
    SELECT s.*
      FROM {requests} s
     WHERE s.work_item_id = t.work_item_id
       AND s.sequence >= t.first_sequence
     ORDER BY s.sequence DESC
     LIMIT 1
"""
# The Slack user a notify reply mentions. Aliases are t, w and a.
_MENTION_SQL = """
    CASE WHEN t.origin = 'kickoff' THEN COALESCE(
        t.requester_slack_user,
        (SELECT NULLIF(split_part(k.requester, ':', 2), '')
           FROM {requests} k
          WHERE k.work_item_id = t.work_item_id
            AND k.sequence = t.first_sequence
            AND k.requester LIKE 'slack:%')
    ) ELSE (
        SELECT min(l.provider_native_id)
          FROM {identities} ci
          JOIN {installations} pi ON pi.id = ci.provider_installation_id
          JOIN {namespaces} ns
            ON ns.tenant_id = ci.tenant_id
           AND ns.provider = 'slack'
           AND ns.kind = 'slack_workspace'
           AND ns.authority = pi.authority
           AND ns.key = pi.external_account_id
           AND ns.status = 'active'
          JOIN {links} l
            ON l.identity_namespace_id = ns.id
           AND l.tenant_id = ns.tenant_id
           AND l.revoked_at IS NULL
         WHERE ci.tenant_id = a.tenant_id
           AND ci.provider = 'slack'
           AND ci.name = t.channel_identity
           AND NOT ci.installation_mismatch
           AND pi.provider = 'slack'
           AND l.principal_id = COALESCE(w.owner_principal_id, w.requester_principal_id)
        HAVING count(*) = 1
    ) END
"""


def _issue_label(payload: dict[str, Any]) -> str:
    label = payload.get("display_key") or f"#{payload.get('issue_id') or ''}"
    return _escaped(label)


def _with_url(line: str, url: object) -> str:
    if url:
        return f"{line}\n{_escaped(url)}"
    return line


def _root_line(payload: dict[str, Any]) -> str:
    repository = _escaped(payload.get("repository_path") or "")
    line = f"{marks.RUN} Factory run: {repository} issue ticket {_issue_label(payload)}"
    title = payload.get("title")
    if title:
        line += f" {_escaped(title)}"
    return _with_url(line, payload.get("ticket_url"))


def _refusal_sentence(reason: str, login: object) -> str:
    if reason == "actor_no_permission":
        who = str(login) if login else "the account"
        return (
            f"{who} doesn't have write access to the repository. Please ask someone who does to "
            "add the factory label"
        )
    if reason == "personal_owner_required":
        who = str(login) if login else "the account"
        return (
            f"{who} isn't linked to a personal model account. Please ask your Curie administrator "
            "to link it, or ask someone who is linked to add the factory label"
        )
    if reason == "enrollment_inactive":
        who = str(login) if login else "the account"
        return (
            f"{who} has no connected personal Claude plan. Please connect it, then add the factory "
            "label again"
        )
    sentence = _REFUSAL_SENTENCES.get(reason)
    if sentence is None:
        raise ValueError(f"unknown factory Slack refusal reason {reason!r}")
    return sentence


# Why no automatic repair was started. Only a reason a person can act on asks for something.
_LOOK_AT_PULL_REQUEST: Final = "Please take a look at the pull request."
_NOTHING_TO_DO: Final = "There's nothing you need to do"
_MAINTENANCE_REFUSALS = {
    "repair_disabled": f"automatic fixes are turned off. {_LOOK_AT_PULL_REQUEST}",
    "reason_unavailable": (
        f"this kind of problem can't be fixed automatically. {_LOOK_AT_PULL_REQUEST}"
    ),
    "work_item_cancelled": "the run was canceled. There's nothing you need to do.",
    "pr_closed": "the pull request is closed. There's nothing you need to do.",
    "identity_unverified": f"the pull request couldn't be confirmed. {_LOOK_AT_PULL_REQUEST}",
    "owner_changed": f"the owner of this run changed. {_LOOK_AT_PULL_REQUEST}",
    "enrollment_fenced": (
        "the owner's personal plan changed. Please check that plan, then take a look at the pull "
        "request."
    ),
    "superseded": "a newer request takes its place. There's nothing you need to do.",
    "snapshot_changed": (
        "the ticket or the pull request changed during the check. There's nothing you need to do "
        "right now."
    ),
    "foreign_head": f"someone else pushed to the pull request. {_LOOK_AT_PULL_REQUEST}",
    "conflict_authority_mismatch": (
        f"the merge conflict changed after the fix was planned. {_LOOK_AT_PULL_REQUEST}"
    ),
    "base_changed": f"the base branch changed. {_LOOK_AT_PULL_REQUEST}",
    "window_expired": (
        f"the time for automatic fixes on this pull request is over. {_LOOK_AT_PULL_REQUEST}"
    ),
    "budget_exhausted": (
        f"this pull request has used all of its automatic fixes. {_LOOK_AT_PULL_REQUEST}"
    ),
    "source_not_completed": f"the run before it didn't complete. {_LOOK_AT_PULL_REQUEST}",
    "prior_green_missing": (
        f"the checks had not passed before on this pull request. {_LOOK_AT_PULL_REQUEST}"
    ),
    "evidence_unavailable": (
        f"the current state of the checks couldn't be confirmed. {_LOOK_AT_PULL_REQUEST}"
    ),
    "failure_not_attributable": (
        "it isn't clear that this pull request caused the failing check. "
        f"{_LOOK_AT_PULL_REQUEST}"
    ),
    "no_current_conflict": (
        "the merge conflict couldn't be confirmed. There's nothing you need to do right now."
    ),
    "retarget_pending": (
        "the pull request is waiting for its base branch to change. There's nothing you need to "
        "do right now."
    ),
}


def _maintenance_text(payload: dict[str, Any]) -> str:
    outcome = str(payload.get("outcome"))
    if outcome in {"green", "no_ci"}:
        # A public thread's payload names no commit.
        head = str(payload.get("head_sha") or "")
        if head and not re.fullmatch(r"(?:[0-9a-fA-F]{40}|[0-9a-fA-F]{64})", head):
            return marked(marks.NOT_USED, "The recorded CI result has no valid commit identifier.")
        on = f" on {head[:7]}" if head else ""
        if outcome == "green":
            return marked(marks.DONE, f"The checks passed{on}.")
        return marked(marks.NOTHING_TO_DO, f"There are no checks to wait for{on}.")
    if outcome == "admitted":
        if payload.get("reason") == "base_conflict":
            return marked(
                marks.FIXING,
                "The pull request conflicts with its base branch. An automatic fix is starting, "
                "and there's nothing you need to do right now.",
            )
        return marked(
            marks.FIXING,
            "Some checks failed. An automatic fix is starting, and there's nothing you need to do "
            "right now.",
        )
    reason = _MAINTENANCE_REFUSALS.get(outcome)
    if reason is None:
        return marked(
            marks.NOT_USED, "Please see the ticket for the result of the automatic fix."
        )
    mark = marks.NOTHING_TO_DO if _NOTHING_TO_DO in reason else marks.NOT_USED
    return marked(mark, f"No automatic fix was started, because {reason}")


_SAVED_NOT_USED: Final = marked(
    marks.NOT_USED, "A saved message wasn't used. Please send it again if it's still needed."
)


def render_post(kind: str, payload: dict[str, Any]) -> str:
    """The message text of one owed post, from its structured payload only."""

    if kind == "root":
        return _root_line(payload)
    if kind == "card":
        return starting_text(_subject(payload))
    if kind == "needs_person":
        return needs_person_text(
            _user(payload),
            _str(payload.get("cause")),
            restart_here=payload.get("restart_here") is True,
        )
    if kind == "ready":
        return ready_text(_user(payload), str(payload.get("url") or ""))
    if kind == "maintenance":
        return _maintenance_text(payload)
    raise ValueError(f"unknown factory Slack post kind {kind!r}")


def _str(value: object) -> str | None:
    return str(value) if value is not None else None


def _user(payload: dict[str, Any]) -> str | None:
    return _str(payload.get("user"))


def _subject(payload: dict[str, Any]) -> CardSubject:
    return CardSubject(
        repository=str(payload.get("repository_path") or ""),
        issue_label=str(payload.get("display_key") or f"#{payload.get('issue_id') or ''}"),
        issue_title=_str(payload.get("title")),
        issue_url=_str(payload.get("ticket_url")),
        requester_slack_user=_str(payload.get("requester_slack_user")),
        requester_login=_str(payload.get("requester_login")),
    )


# The names and plain-language meaning of each factory autonomy level, mirrored
# from the API's one copy (``curie_api.factory_autonomy_levels.LEVELS``), which
# the worker does not import. A parity test holds the two equal.
DECISION_LEVELS: Final[tuple[tuple[str, str], ...]] = (
    ("Off", "Leave this workflow's signals alone."),
    (
        "Supervised",
        "Investigate and show a plan; ask before making any engineering choice.",
    ),
    (
        "Guided",
        "Make implementation-detail decisions, including ordinary local test fixes; "
        "ask about service structure, shared boundaries and architecture.",
    ),
    (
        "Trusted",
        "Also decide structure within one service; ask about shared boundaries and architecture.",
    ),
    (
        "Autonomous",
        "Also decide known shared service contracts; ask about architecture, including "
        "adding a service or a new public API.",
    ),
)
# The ordinal of a decision's resolved reply, after every offer of it: the
# largest integer, as a string so the worker SQL contract can read the statement.
_RESOLVED_ORDINAL: Final = "2147483647"


def decision_reference(decision_id: uuid.UUID, question_version: int) -> str:
    """The displayed reference ``D-<first 8 hex of the id>v<question version>``."""

    return f"D-{decision_id.hex[:8]}v{question_version}"


def _level_words(level: int | None) -> str:
    if level is None or not 0 <= level < len(DECISION_LEVELS):
        return "unknown scope"
    name, _description = DECISION_LEVELS[level]
    return f"level {level} ({name})"


def render_decision(
    reference: str,
    required_level: int | None,
    offered_always: bool,
    *,
    category: str | None = None,
) -> str:
    """The reply asking for one decision, from its allowlisted fields only.

    ``category`` is given only on a private (origin) thread.
    """

    if required_level is None or not 0 <= required_level < len(DECISION_LEVELS):
        level = "unknown"
        scope = "of unknown scope"
    else:
        level = str(required_level)
        scope = f"at the {DECISION_LEVELS[required_level][0]} level"
    lines = [
        f"{marks.ACT} This run needs your decision ({_escaped(reference)}): may it make this fix "
        f"{scope}?"
    ]
    if category:
        lines.append(f"Category: {_escaped(category)}")
    lines.append("Please mention this app in a reply in this thread, with one of these lines:")
    lines.append(f"allow once {_escaped(reference)} level {level}")
    if offered_always and level != "unknown":
        lines.append(f"always allow {_escaped(reference)} level {level}")
    return "\n".join(lines)


def render_decision_resolved(
    reference: str, choice: str | None, required_level: int | None
) -> str:
    """The reply naming how one decision was answered, from its allowlisted fields only."""

    if choice == "always":
        outcome = f"always allowed: this workflow now runs at {_level_words(required_level)}"
    elif choice == "once":
        outcome = f"allowed once at {_level_words(required_level)}"
    else:
        outcome = "closed"
    return marked(
        marks.NOTHING_TO_DO,
        f"Decision {_escaped(reference)}: {outcome}. There's nothing more you need to do.",
    )


def render_refusal(payload: dict[str, Any]) -> str:
    """The channel text of one refused trigger label, from its payload only.

    Its sentence has no final punctuation, because the ticket's link follows it.
    """

    sentence = _refusal_sentence(str(payload.get("reason") or ""), payload.get("actor_login"))
    line = (
        f"{marks.NOT_USED} This run didn't start: {_escaped(payload.get('repository_path') or '')} "
        f"issue ticket #{_escaped(payload.get('issue_id') or '')}\n{_escaped(sentence)}"
    )
    url = payload.get("issue_url")
    return _with_url(f"{line}:", url) if url else f"{line}."


def delivery_id_for(work_item_id: uuid.UUID, post_key: str) -> str:
    """The deterministic idempotency key of one post (reply wire 1.1)."""

    return str(
        uuid.uuid5(uuid.NAMESPACE_URL, f"curie-slack://factory/progress/{work_item_id}/{post_key}")
    )


def refusal_delivery_id(notice_id: int) -> str:
    """The deterministic idempotency key of one refusal post."""

    return str(uuid.uuid5(uuid.NAMESPACE_URL, f"curie-slack://factory/refusal/{notice_id}"))


GRANT_NOTICE_BUTTON: Final = "Reconnect your Claude plan"
GRANT_NOTICE_NO_RECIPIENT: Final = "grant_notice_no_recipient"
GRANT_NOTICE_TITLE_PENDING: Final = "grant_notice_title_pending"
# Sends without a title after this many waits, so a run whose tracker never
# records one still gets a grammatical sentence.
_GRANT_TITLE_WAITS: Final = 5
_GRANT_RECONNECT_PATH: Final = "/settings/claude-plan"


def reconnect_url_for(origin: str) -> str | None:
    """``<origin>/settings/claude-plan`` when ``origin`` is an absolute http(s) URL."""

    bare = origin.strip().rstrip("/")
    if bare.startswith("https://") or bare.startswith("http://"):
        return f"{bare}{_GRANT_RECONNECT_PATH}"
    return None


def render_grant_notice(payload: dict[str, Any]) -> tuple[str, tuple[MessageLink, ...]]:
    """The DM text and reconnect button for one rejected Claude plan."""

    key = _escaped(payload.get("issue_key") or "")
    title = payload.get("title")
    titled = f" {_escaped(title)}" if title else ""
    line = (
        f"{marks.ACT} Your Claude plan was rejected when Curie tried to use it, so your factory "
        f"run for {key}{titled} stopped. The work is kept. {PERSONAL_RESUME_STEPS}"
    )
    url = payload.get("reconnect_url")
    links: tuple[MessageLink, ...] = ()
    if isinstance(url, str) and (url.startswith("https://") or url.startswith("http://")):
        links = (MessageLink(label=GRANT_NOTICE_BUTTON, url=url),)
    return _with_url(line, payload.get("ticket_url")), links


def grant_notice_delivery_id(principal_id: uuid.UUID, generation: int) -> str:
    """The deterministic idempotency key of one grant notice."""

    return str(
        uuid.uuid5(
            uuid.NAMESPACE_URL,
            f"curie-slack://factory/grant-notice/{principal_id}/{generation}",
        )
    )


@dataclass(frozen=True)
class PublicIssueReference:
    """The GitHub issue facts a public run root names from stored identity.

    ``title`` is set only when the API verified the repository as public.
    """

    repository_path: str
    issue_id: str
    url: str
    title: str = ""


def _public_root_text(reference: PublicIssueReference) -> str:
    """A public root: the repository, the issue number, any title, and the link."""

    line = (
        f"{marks.RUN} Factory run: {_escaped(reference.repository_path)} "
        f"issue ticket #{_escaped(reference.issue_id)}"
    )
    title = inert_title(reference.title)
    return _with_url(f"{line} {title}" if title else line, reference.url)


def _public_root(reference: PublicIssueReference | None) -> str:
    """A public root, which names nothing when the stored identity has no issue."""

    return marked(marks.RUN, "Factory run") if reference is None else _public_root_text(reference)


@dataclass(frozen=True)
class PublicQuestions:
    """The questions a run waits on, on a repository the API verified as public."""

    issue_url: str
    questions: tuple[str, ...]


@dataclass
class _LaterEdit:
    """A public post of this worker, ``text`` at ``ts``, waiting for more from its ticket."""

    work: FactorySlackWork
    ts: str
    text: str
    attempts: int = 0
    not_before: float = 0.0


@dataclass(frozen=True)
class FactorySlackWork:
    """One leased post: what to say and where to say it."""

    post_id: int
    work_item_id: uuid.UUID
    post_key: str
    kind: str
    payload: dict[str, Any]
    attempts: int
    channel_identity: str
    channel: str
    root_ts: str | None


@dataclass(frozen=True)
class FactorySlackRoot:
    """One root post whose latest status changed; ``payload`` is what it was posted from."""

    work_item_id: uuid.UUID
    channel_identity: str
    channel: str
    ts: str
    payload: dict[str, Any]


@dataclass
class HeldRoot:
    """A root only this worker may edit: the status it shows, the one that holds now, and when.

    ``sending`` is awaited before the edit goes out. It records that the message may show
    either text, so an edit that fails, or a worker that dies, never counts as done.
    """

    shown: str | None
    status: str | None
    read_at: datetime
    sending: Callable[[], Awaitable[None]]


@dataclass(frozen=True)
class FactorySlackCard:
    """One leased card: where it is and what it last showed."""

    work_item_id: uuid.UUID
    channel_identity: str
    channel: str
    root_ts: str
    card_ts: str
    digest: str | None
    edited_at: datetime | None


@dataclass(frozen=True)
class FactorySlackRefusal:
    """One leased refusal post: what to say and which channel to say it in."""

    post_id: int
    notice_id: int
    payload: dict[str, Any]
    attempts: int
    channel_identity: str
    channel: str


@dataclass(frozen=True)
class FactoryGrantNotice:
    """One leased grant notice: who to tell and which generation it names.

    ``recipient`` is the link captured when the row was inserted. Delivery
    does not post to it; it resolves the owner's active link again.
    """

    post_id: int
    tenant_id: uuid.UUID
    principal_id: uuid.UUID
    generation: int
    payload: dict[str, Any]
    attempts: int
    channel_identity: str | None
    recipient: str | None


def _render(row: RowMapping, reports: Sequence[RowMapping]) -> CardRender:
    """The card for one thread's facts row and its shown request's reports."""

    declaration = row["declaration"]
    if isinstance(declaration, str):
        declaration = json.loads(declaration)
    published = row["published"] is True
    subject = CardSubject(
        repository=str(row["repository_path"]),
        issue_label=str(row["tracker_display_key"] or f"#{row['tracker_issue_id']}"),
        issue_title=_str(row["title"]),
        issue_url=_str(row["ticket_url"]),
        requester_slack_user=_str(row["requester_slack_user"]),
        requester_login=_str(row["requester_login"]),
    )
    request = CardRequest(
        status=str(row["status"]),
        terminal_cause=_str(row["terminal_cause"]),
        detail=_str(row["terminal_detail"]),
        first=row["sequence"] == row["first_sequence"],
        declaration=dict(declaration) if isinstance(declaration, dict) else None,
        reports=card_reports([dict(report) for report in reports]),
        started_at=row["started_at"],
        terminal_at=row["terminal_at"],
        published_at=row["published_at"] if published else None,
        pr_number=int(row["pr_number"]) if published and row["pr_number"] is not None else None,
        pr_url=_str(row["pr_url"]) if published else None,
        pr_title=_str(row["pr_title"]) if published else None,
        plan_still_connected=row["plan_still_connected"] is True,
        personal=row["personal"] is True,
        work_item_cancelled=row["work_item_cancelled"] is True,
        answer_here=row["answer_here"] is True,
        restart_here=row["restart_here"] is True,
    )
    return render_card(subject, request, now=row["now"])


class PostgresFactorySlackStore:
    """Materializes owed posts and leases posts and cards without blocking peers."""

    def __init__(
        self,
        engine: AsyncEngine,
        *,
        schema: str,
        lease_owner: str,
        lease_seconds: int = 60,
        backoff_base_seconds: float = 2.0,
        backoff_max_seconds: float = 300.0,
        card_edit_spacing_seconds: float = 30.0,
        console_origin: str = "",
        public_role: bool = False,
        publication: Callable[[uuid.UUID], Awaitable[str]] | None = None,
        issue_reference: Callable[[uuid.UUID], Awaitable[PublicIssueReference | None]]
        | None = None,
        stop_links: Callable[[uuid.UUID], Awaitable[tuple[str, str]]] | None = None,
        titled_issue: Callable[[uuid.UUID], Awaitable[PublicIssueReference | None]] | None = None,
        root_issue: Callable[[uuid.UUID], Awaitable[PublicIssueReference | None]] | None = None,
        asked_questions: Callable[[uuid.UUID, uuid.UUID], Awaitable[PublicQuestions | None]]
        | None = None,
        answers_in_thread: bool = False,
    ) -> None:
        """``answers_in_thread`` is whether this installation can hand a thread
        reply to the API at all; `_answer_here` and `_restart_here` add the run's
        own conditions."""

        if not _SAFE_SCHEMA.fullmatch(schema):
            raise ValueError("factory Slack progress database schema is invalid")
        if not lease_owner:
            raise ValueError("factory Slack progress lease owner is required")
        if (
            lease_seconds <= 0
            or backoff_base_seconds <= 0
            or backoff_max_seconds <= 0
            or card_edit_spacing_seconds <= 0
        ):
            raise ValueError("factory Slack progress lease, backoff and spacing must be positive")
        self._engine = engine
        self._agents = f'"{schema}".agents'
        self._channels = f'"{schema}".agent_channels'
        self._work_items = f'"{schema}".work_items'
        self._requests = f'"{schema}".execution_requests'
        self._reports = f'"{schema}".execution_request_phase_reports'
        self._lineages = f'"{schema}".thread_publication_lineages'
        self._publications = f'"{schema}".publications'
        self._maintenance_events = f'"{schema}".factory_maintenance_events'
        self.public_role = public_role
        self.publication = publication
        self.issue_reference = issue_reference
        self.stop_links = stop_links
        # Answers None when the title may not be shown, and raises when that is not known.
        self.titled_issue = titled_issue
        self.root_issue = root_issue
        self.asked_questions = asked_questions
        self._reserve_public_root = f'"{schema}".reserve_factory_slack_public_root'
        self._origin_posts = f'"{schema}".factory_slack_posts'
        self._public_threads = f'"{schema}".factory_slack_public_threads'
        self._origin_threads = f'"{schema}".factory_slack_threads'
        self._ledger = f'"{schema}".factory_steering_ledger'
        self._decisions = f'"{schema}".factory_work_item_decisions'
        self._question_rounds = f'"{schema}".factory_question_rounds'
        # Whether a reply in the thread of WorkItem ``w`` answers its questions, as
        # `curie_api.factory_question_slack` decides it: a GitHub ticket on the
        # repository's own host, in a tenant whose Slack turns carry a mention
        # receipt (turns selected through the HTTP receiver never do).
        self._answer_here = (
            f"""(
                w.tracker_kind = 'github' AND w.code_host_kind = 'github'
                AND w.tracker_host = w.code_host_host
                AND w.tracker_scope_id = w.repository_project_id
                AND NOT EXISTS (
                    SELECT 1 FROM {self._agents} h
                      JOIN "{schema}".tenant_identity_providers i ON i.tenant_id = h.tenant_id
                     WHERE h.id = w.agent_id AND i.http_selection IS NOT NULL
                )
            )"""
            if answers_in_thread
            else "false"
        )
        # Whether "restart" there can start it again once it stopped, as
        # `curie_api.factory_slack_restart` decides it: the same, and no pull request,
        # linked to the WorkItem or not (`publication_truth.conversation_pr_lineage_id`).
        self._restart_here = f"""(
            {self._answer_here} AND w.cancelled_at IS NULL AND NOT EXISTS (
                SELECT 1 FROM {self._lineages} o
                 WHERE o.agent_id = w.agent_id AND o.conversation_id = w.conversation_id
                   AND lower(o.repo_full_name) = lower(w.repository_path)
                   AND o.pr_number IS NOT NULL)
        )"""
        self._question_surface = "slack_public" if public_role else "slack_origin"
        self._question_reply_due = f"""
            EXISTS (
                SELECT 1 FROM {self._question_rounds} r
                 WHERE r.work_item_id = p.work_item_id
                   AND p.post_key = 'needs_answer:' || r.asking_request_id
                   AND r.state = 'outstanding'
                   AND r.addressed_surface = '{self._question_surface}'
            )
        """
        # What ended the need for help that request ``q`` of WorkItem ``w`` announced
        # at ``h.posted_at``, as a `help_over_text` state, or NULL while a person is
        # still needed. A merge is its lineage's last write
        # (`mark_publication_lineage_terminal`). An answer given in Slack already got
        # its own reply there.
        self._help_over_state = f"""
            (SELECT CASE
                WHEN l.status = 'merged' AND {_AFTER_HELP_SQL.format(moment="l.updated_at")}
                    THEN 'merged'
                WHEN {_AFTER_HELP_SQL.format(moment="w.cancelled_at")}
                     AND w.cancelled_at < now() - {_HELP_OVER_RELABEL}
                     AND w.readmit_request_id IS NULL
                    THEN 'cancelled'
                WHEN w.cancelled_at IS NULL AND EXISTS (
                    SELECT 1 FROM {self._requests} s
                     WHERE s.work_item_id = w.id AND s.sequence > q.sequence
                       AND s.status IN ({_LIVE_SQL})
                       AND {_AFTER_HELP_SQL.format(moment="s.created_at")}
                       AND (h.kind = 'needs_person' OR NOT EXISTS (
                           SELECT 1 FROM "{schema}".factory_answer_receipts r
                            WHERE r.work_item_id = w.id AND r.comment_key LIKE 'slack:%'
                              AND r.created_at >= h.posted_at))
                ) THEN CASE h.kind WHEN 'needs_person' THEN 'working'
                                   ELSE 'answered' END
                WHEN l.status = 'closed' AND {_AFTER_HELP_SQL.format(moment="l.updated_at")}
                    THEN 'closed'
                WHEN h.kind = 'needs_person' AND w.cancelled_at IS NULL
                     AND l.status = 'open' AND EXISTS (
                    SELECT 1 FROM "{schema}".factory_ci_observations o
                     WHERE o.request_id = q.id AND o.status = 'completed'
                       AND o.lineage_id = l.id AND o.head_sha = l.head_sha
                       AND {_AFTER_HELP_SQL.format(moment="o.observed_at")}
                ) THEN 'checks_passed'
            END
              FROM (SELECT 1) one
              LEFT JOIN {self._lineages} l ON l.id = w.publication_lineage_id)
        """
        self._threads = self._public_threads if public_role else self._origin_threads
        post_table = "factory_slack_public_posts" if public_role else "factory_slack_posts"
        self._posts = f'"{schema}".{post_table}'
        # The state behind a ``help_over`` row ``p``, from its own help reply ``h``.
        self._help_over_now = f"""
            (SELECT {self._help_over_state}
               FROM {self._posts} h
               JOIN {self._requests} q
                 ON q.work_item_id = h.work_item_id
                AND h.post_key = h.kind || ':' || q.id
               JOIN {self._work_items} w ON w.id = h.work_item_id
              WHERE h.work_item_id = p.work_item_id
                AND h.kind IN ('needs_person', 'needs_answer')
                AND h.posted_at IS NOT NULL
                AND p.post_key = '{_HELP_OVER_KEY}' || q.id)
        """
        # The latest status of the shown request ``q`` of WorkItem ``w`` with lineage
        # ``l``, or NULL while it cannot be told, which keeps the status shown. Help is
        # needed once the thread asked for it, so an automatic retry never shows it. A
        # label that was just removed may come back (`_HELP_OVER_RELABEL`).
        # A draft that review did not approve still needs a person, whatever follows it.
        reviewable = f"""
            CASE WHEN EXISTS (
                SELECT 1 FROM (
                    SELECT b.body FROM {self._publications} b
                     WHERE b.lineage_id = l.id AND b.status = 'succeeded'
                     ORDER BY b.terminal_at DESC NULLS LAST, b.id DESC
                     LIMIT 1
                ) latest WHERE starts_with(latest.body, :unapproved_draft_line)
            ) THEN 'needs_help' ELSE 'ready' END
        """
        self._root_status_now = f"""
            CASE
                WHEN l.status IN ('merged', 'closed') AND q.created_at <= l.updated_at
                    THEN l.status
                WHEN q.status = 'completed' AND l.status = 'open'
                     AND q.terminal_cause IS DISTINCT FROM 'questions_asked'
                    THEN {reviewable}
                WHEN w.cancelled_at IS NOT NULL
                    THEN CASE WHEN w.cancelled_at < now() - {_HELP_OVER_RELABEL}
                                   AND w.readmit_request_id IS NULL THEN 'canceled' END
                WHEN q.status IN ('cancelled', 'cancellation_requested') THEN 'canceled'
                WHEN EXISTS (
                    SELECT 1 FROM {self._decisions} d
                     WHERE d.work_item_id = w.id AND d.asking_request_id = q.id
                       AND d.state = 'outstanding'
                ) THEN 'needs_help'
                WHEN q.status = 'completed'
                    THEN CASE WHEN q.terminal_cause = 'questions_asked' THEN 'question'
                              WHEN l.status IN ('merged', 'closed') THEN l.status END
                WHEN q.status IN ('failed', 'expired') THEN CASE
                    WHEN l.status = 'open' AND EXISTS (
                        SELECT 1 FROM "{schema}".factory_ci_observations o
                         WHERE o.request_id = q.id AND o.status = 'completed'
                           AND o.lineage_id = l.id AND o.head_sha = l.head_sha
                    ) THEN {reviewable}
                    WHEN EXISTS (
                        SELECT 1 FROM {self._posts} h
                         WHERE h.work_item_id = w.id AND h.post_key = 'needs_person:' || q.id
                    ) THEN 'needs_help' END
                ELSE 'working'
            END
        """
        self._role_eligible = (
            "true"
            if public_role
            else f"""
            NOT EXISTS (SELECT 1 FROM {self._agents} mode WHERE mode.id = t.agent_id
                         AND mode.factory_public_slack_channel = t.channel)
            AND NOT EXISTS (SELECT 1 FROM {self._public_threads} d
                         WHERE (d.work_item_id, d.channel_identity, d.channel) =
                               (t.work_item_id, t.channel_identity, t.channel))
        """
        )
        self._live_thread = (
            "a.factory_public_slack_channel IS NOT NULL"
            if public_role
            else "(t.origin = 'kickoff' OR a.factory_slack_channel IS NOT NULL)"
        )
        delivery_enabled = (
            f"""({self._live_thread} OR (
                {{post}}.kind IN ('steering_applied', 'steering_refused') AND EXISTS (
                    SELECT 1 FROM {self._ledger} g
                     WHERE g.work_item_id = t.work_item_id AND {_STEERING_AT_SOURCE}
                       AND {{post}}.kind = 'steering_' || g.state
                       AND {{post}}.post_key = {{post}}.kind || ':' || g.steering_id)))"""
            if public_role
            else self._live_thread
        )
        self._post_delivery_enabled = delivery_enabled.format(post="p")
        self._earlier_post_delivery_enabled = delivery_enabled.format(post="e")
        self._delivered_kinds = (
            _DELIVERED_KINDS_SQL
            + ", 'steering_queued', 'steering_applied', 'steering_refused'"
            + ", 'decision', 'decision_resolved'"
        )
        self._notices = f'"{schema}".factory_terminal_notices'
        self._intake = f'"{schema}".factory_intake_notices'
        refusal_table = (
            "factory_slack_public_refusal_posts" if public_role else "factory_slack_refusal_posts"
        )
        self._refusals = f'"{schema}".{refusal_table}'
        self._channel_setting = (
            "factory_public_slack_channel" if public_role else "factory_slack_channel"
        )
        self._grants = f'"{schema}".factory_grant_notices'
        self._enrollments = f'"{schema}".personal_claude_enrollments'
        self._identities = f'"{schema}".channel_identities'
        self._installations = f'"{schema}".provider_installations'
        self._namespaces = f'"{schema}".identity_namespaces'
        self._links = f'"{schema}".identity_links'
        self._reconnect_url = reconnect_url_for(console_origin)
        self._issue_url = _ISSUE_URL_SQL.format(requests=self._requests)
        self._root_payload = _ROOT_PAYLOAD_SQL.format(issue_url=self._issue_url)
        self._shown = _SHOWN_SQL.format(requests=self._requests)
        # What `_root_status_now` and the thread's liveness read, for a thread ``t``.
        self._root_facts = f"""
              JOIN {self._agents} a ON a.id = t.agent_id
              JOIN {self._work_items} w ON w.id = t.work_item_id
              CROSS JOIN LATERAL ({self._shown}) q
              LEFT JOIN {self._lineages} l ON l.id = w.publication_lineage_id
        """
        self._mention = _MENTION_SQL.format(
            requests=self._requests,
            identities=f'"{schema}".channel_identities',
            installations=f'"{schema}".provider_installations',
            namespaces=f'"{schema}".identity_namespaces',
            links=f'"{schema}".identity_links',
        )
        self._lease_owner = lease_owner
        self._lease_seconds = lease_seconds
        self._backoff_base = backoff_base_seconds
        self._backoff_max = backoff_max_seconds
        self._card_spacing = timedelta(seconds=card_edit_spacing_seconds)
        self._bound_thread = f"""
            (
                SELECT array_agg(CAST(c.adapter AS text))
                  FROM {self._channels} c
                 WHERE c.agent_id = t.agent_id
                   AND c.kind = 'slack'
                   AND c.address = t.channel
                   AND c.adapter IS NOT NULL
            ) = ARRAY[t.channel_identity]
        """

    def _grant_notices(self) -> Any:
        """One DM per principal and generation, while that enrollment is still active.

        The first failed ``authentication_required`` request at that generation
        names the issue. A thread's Slack identity wins; otherwise the agent's
        single Slack binding does. No link or no single binding still inserts
        the row, with a null recipient, so the no-recipient log happens once.
        """

        issue_url = self._issue_url
        return text(
            f"""
            INSERT INTO {self._grants} AS g
                   (tenant_id, principal_id, generation, channel_identity, recipient, payload)
            SELECT owed.tenant_id, owed.principal_id, owed.generation, ident.name,
                   (
                       SELECT min(l.provider_native_id)
                         FROM {self._identities} ci
                         JOIN {self._installations} pi
                           ON pi.id = ci.provider_installation_id
                         JOIN {self._namespaces} ns
                           ON ns.tenant_id = ci.tenant_id
                          AND ns.provider = 'slack'
                          AND ns.kind = 'slack_workspace'
                          AND ns.authority = pi.authority
                          AND ns.key = pi.external_account_id
                          AND ns.status = 'active'
                         JOIN {self._links} l
                           ON l.identity_namespace_id = ns.id
                          AND l.tenant_id = ns.tenant_id
                          AND l.revoked_at IS NULL
                        WHERE ci.tenant_id = owed.tenant_id
                          AND ci.provider = 'slack'
                          AND ci.name = ident.name
                          AND NOT ci.installation_mismatch
                          AND pi.provider = 'slack'
                          AND l.principal_id = owed.principal_id
                       HAVING count(*) = 1
                   ),
                   jsonb_strip_nulls(jsonb_build_object(
                       'issue_key', owed.issue_key,
                       'title', owed.title,
                       'ticket_url', owed.ticket_url,
                       'reconnect_url', CAST(:reconnect_url AS text)
                   ))
              FROM (
                   SELECT DISTINCT ON (
                              w.tenant_id, w.owner_principal_id, w.enrollment_generation
                          )
                          w.tenant_id,
                          w.owner_principal_id AS principal_id,
                          w.enrollment_generation AS generation,
                          w.agent_id,
                          COALESCE(
                              NULLIF(btrim(w.tracker_display_key), ''),
                              '#' || w.tracker_issue_id
                          ) AS issue_key,
                          n.subject_title AS title,
                          {issue_url} AS ticket_url,
                          t.channel_identity AS thread_identity
                     FROM {self._requests} q
                     JOIN {self._work_items} w ON w.id = q.work_item_id
                     JOIN {self._enrollments} e
                       ON e.tenant_id = w.tenant_id
                      AND e.principal_id = w.owner_principal_id
                      AND e.active
                      AND e.generation = w.enrollment_generation
                     LEFT JOIN {self._notices} n ON n.execution_request_id = q.id
                     LEFT JOIN {self._threads} t ON t.work_item_id = w.id
                    WHERE w.model_auth_mode = 'personal'
                      AND q.status = 'failed'
                      AND q.terminal_cause = 'authentication_required'
                    ORDER BY w.tenant_id, w.owner_principal_id, w.enrollment_generation,
                             q.terminal_at NULLS LAST, q.id
                   ) owed
              LEFT JOIN LATERAL (
                   SELECT CASE
                              WHEN owed.thread_identity IS NOT NULL THEN owed.thread_identity
                              ELSE (
                                  SELECT min(CAST(c.adapter AS text))
                                    FROM {self._channels} c
                                   WHERE c.agent_id = owed.agent_id
                                     AND c.kind = 'slack'
                                     AND c.adapter IS NOT NULL
                                  HAVING count(*) = 1
                              )
                          END AS name
                   ) ident ON true
            ON CONFLICT (tenant_id, principal_id, generation) DO NOTHING
            """
        )

    async def _adopt_public_kickoffs(self) -> None:
        # Settings changes and earlier API versions can leave a live kickoff without a reservation.
        # Capture only the physical kickoff at this binding. Other audiences wait for a new request.
        async with self._engine.begin() as connection:
            candidates = (
                await connection.execute(
                    text(f"""
                SELECT w.id, COALESCE(q.live_from, q.latest, t.first_sequence) AS first_sequence
                  FROM {self._agents} a
                  JOIN {self._origin_threads} t ON t.agent_id = a.id
                  JOIN {self._work_items} w ON w.id = t.work_item_id
                  LEFT JOIN {self._public_threads} p ON p.work_item_id = w.id
                  CROSS JOIN LATERAL (
                      SELECT min(r.sequence) FILTER (WHERE r.terminal_at IS NULL
                                  OR r.terminal_at >= a.factory_slack_since) AS live_from,
                             max(r.sequence) AS latest
                        FROM {self._requests} r
                       WHERE r.work_item_id = w.id AND r.sequence >= t.first_sequence
                  ) q
                 WHERE a.factory_public_slack_channel IS NOT NULL
                   AND t.origin = 'kickoff' AND t.root_ts IS NOT NULL
                   AND (p.work_item_id IS NOT NULL OR t.channel = a.factory_public_slack_channel)
                   AND {self._bound_thread}
                   AND (p.work_item_id IS NULL OR (p.channel_identity, p.channel, p.root_ts)
                       = (t.channel_identity, t.channel, t.root_ts))
                   AND ((p.work_item_id IS NULL AND q.live_from IS NOT NULL) OR EXISTS (
                       SELECT 1 FROM {self._origin_posts} old
                        WHERE old.work_item_id = w.id AND old.posted_at IS NULL
                          AND old.kind IN ({self._delivered_kinds})
                          AND (old.failed_at IS NULL OR old.last_error = 'transferred_to_public')
                          AND NOT EXISTS (SELECT 1 FROM {self._posts} mirrored
                               WHERE mirrored.work_item_id = w.id
                                 AND mirrored.post_key = old.post_key)
                   ))
                 ORDER BY w.id LIMIT 16 FOR UPDATE OF w SKIP LOCKED
            """)
                )
            ).all()
            for item, sequence in candidates:
                await connection.execute(
                    text(f"SELECT {self._reserve_public_root}(:id, :seq, true)"),
                    {"id": item, "seq": sequence},
                )

    async def _public_events(self, connection: AsyncConnection) -> None:
        await connection.execute(
            text(f"""
            INSERT INTO {self._posts}
                     (work_item_id, post_key, kind, sequence, rank, ordinal, payload)
            SELECT t.work_item_id, 'root', 'root', 0, 0, 0, '{{}}'::jsonb
              FROM {self._threads} t JOIN {self._agents} a ON a.id = t.agent_id
             WHERE t.root_ts IS NULL AND a.factory_public_slack_channel IS NOT NULL
               AND EXISTS (SELECT 1 FROM {self._requests} q WHERE q.work_item_id = t.work_item_id
                            AND q.sequence >= t.first_sequence
                            AND (q.created_at >= a.factory_slack_since OR q.terminal_at IS NULL
                                 OR q.terminal_at >= a.factory_slack_since))
            ON CONFLICT (work_item_id, post_key) DO NOTHING
        """)
        )

    async def _steering_events(self, connection: AsyncConnection) -> None:
        eligible = (
            f"({self._live_thread} OR (transition.state <> 'queued' AND {_STEERING_AT_SOURCE}))"
            if self.public_role
            else f"({self._live_thread} AND {_STEERING_AT_SOURCE} AND transition.state <> 'queued')"
        )
        await connection.execute(
            text(f"""
            INSERT INTO {self._posts}
                     (work_item_id, post_key, kind, sequence, rank, ordinal, payload)
            SELECT t.work_item_id, 'steering_' || transition.state || ':' || g.steering_id,
                   'steering_' || transition.state, t.first_sequence,
                   4, transition.ord, '{{}}'::jsonb
              FROM {self._threads} t JOIN {self._agents} a ON a.id = t.agent_id
              JOIN {self._ledger} g ON g.work_item_id = t.work_item_id
              CROSS JOIN (VALUES ('queued', 0), ('applied', 1), ('refused', 2))
                    transition(state, ord)
             WHERE (transition.state = 'queued' OR transition.state = g.state)
               AND {self._role_eligible} AND {eligible}
            ON CONFLICT (work_item_id, post_key) DO NOTHING
        """)
        )

    @asynccontextmanager
    async def delivery_guard(self, work: FactorySlackWork) -> AsyncIterator[bool]:
        # Adoption uses this same lock. A claimed origin payload can outlive its lease.
        async with self._engine.begin() as connection:
            await connection.execute(
                text("SELECT pg_advisory_xact_lock(hashtextextended(CAST(:id AS text), 194))"),
                {"id": str(work.work_item_id)},
            )
            due = await connection.scalar(
                text(f"""
                SELECT EXISTS (
                    SELECT 1 FROM {self._posts} p
                      JOIN {self._threads} t USING (work_item_id)
                      JOIN {self._agents} a ON a.id = t.agent_id
                     WHERE p.id = :post AND p.lease_owner = :owner AND p.failed_at IS NULL
                       AND p.posted_at IS NULL AND {self._role_eligible}
                       AND (p.kind <> 'needs_answer' OR {self._question_reply_due})
                       AND (NOT starts_with(p.post_key, '{_HELP_OVER_KEY}')
                            OR {self._help_over_now} IS NOT NULL)
                       AND {self._bound_thread} AND {self._post_delivery_enabled})
            """),
                {"post": work.post_id, "owner": self._lease_owner},
            )
            yield bool(due)

    async def _publication_text(self, work_item_id: uuid.UUID) -> str:
        return await self.publication(work_item_id) if self.publication is not None else ""

    async def _public_links(self, work_item_id: uuid.UUID) -> tuple[str, str]:
        """The ticket's and the open pull request's URLs a public message may show."""

        if self.stop_links is None:
            return "", ""
        return await self.stop_links(work_item_id)

    async def _public_stop_text(self, work: FactorySlackWork, user: str | None) -> str:
        """A public stop reply, from the stopped request's recorded cause and last step."""

        async with self._engine.connect() as connection:
            result = await connection.execute(
                text(f"""
                    SELECT q.terminal_cause, r.phase, r.loop_round,
                           (SELECT n.detail FROM {self._notices} n
                             WHERE n.execution_request_id = q.id) AS detail,
                           {self._restart_here} AS restart_here
                      FROM {self._requests} q
                      JOIN {self._work_items} w ON w.id = q.work_item_id
                      LEFT JOIN LATERAL (
                          SELECT p.phase, p.loop_round FROM {self._reports} p
                           WHERE p.execution_request_id = q.id ORDER BY p.id DESC LIMIT 1
                      ) r ON true
                     WHERE q.work_item_id = :item AND q.id = :request
                """),
                {"item": work.work_item_id, "request": uuid.UUID(work.post_key.split(":", 1)[1])},
            )
            stopped = result.mappings().one()
        issue_url, pull_url = await self._public_links(work.work_item_id)
        return public_stop_text(
            stopped["phase"],
            stopped["loop_round"],
            # Only which limit it was, never the recorded text.
            stop_cause(stopped["terminal_cause"], stopped["detail"]),
            issue_url=issue_url,
            pull_url=pull_url,
            restart_here=stopped["restart_here"] is True,
            user=user,
        )

    async def _help_over_text(self, work: FactorySlackWork) -> str:
        """Why nobody has to help any more, read when the reply is sent."""

        async with self._engine.connect() as connection:
            row = (
                await connection.execute(
                    text(f"""
                    SELECT {self._help_over_now} AS state, l.pr_url
                      FROM {self._posts} p
                      JOIN {self._work_items} w ON w.id = p.work_item_id
                      LEFT JOIN {self._lineages} l ON l.id = w.publication_lineage_id
                     WHERE p.id = :post
                """),
                    {"post": work.post_id},
                )
            ).one()
        if row.state is None:
            raise FactorySlackProgressError("the state behind a help over reply changed")
        pull_url = row.pr_url or ""
        if self.public_role:
            pull_url = (
                (await self._public_links(work.work_item_id))[1]
                if row.state == HELP_OVER_CHECKS_PASSED
                else ""
            )
        return help_over_text(row.state, pull_url)

    async def _render_public_card(
        self, card: FactorySlackCard
    ) -> tuple[CardRender, datetime] | None:
        async with self._engine.connect() as connection:
            facts = (
                (
                    await connection.execute(
                        text(f"""
                SELECT q.status, q.terminal_cause, clock_timestamp() AS now,
                       w.cancelled_at IS NOT NULL AS work_item_cancelled,
                       {self._answer_here} AS answer_here,
                       (SELECT r.phase FROM {self._reports} r
                         WHERE r.execution_request_id = q.id ORDER BY r.id DESC LIMIT 1) AS phase,
                       EXISTS (SELECT 1 FROM {self._publications} b
                                WHERE b.execution_request_id = q.id
                                  AND b.status = 'succeeded') AS published
                  FROM {self._threads} t JOIN {self._work_items} w ON w.id = t.work_item_id
                 CROSS JOIN LATERAL ({self._shown}) q
                 WHERE t.work_item_id = :item
            """),
                        {"item": card.work_item_id},
                    )
                )
                .mappings()
                .first()
            )
        if facts is None:
            return None
        publication = await self._publication_text(card.work_item_id) if facts["published"] else ""
        render = render_public_card(
            facts["status"],
            facts["phase"],
            publication,
            terminal_cause=facts["terminal_cause"],
            work_item_cancelled=facts["work_item_cancelled"],
            answer_here=facts["answer_here"] is True,
        )
        return render, facts["now"]

    async def _decision_text(self, work: FactorySlackWork) -> str:
        """A decision post's text, from an allowlisted projection of its decision row."""

        key = work.post_key.split(":")
        decision_id = uuid.UUID(key[1])
        # The category is read only for a private thread; a public one never selects it.
        category = "NULL" if self.public_role else "d.category"
        async with self._engine.connect() as connection:
            row = (
                (
                    await connection.execute(
                        text(f"""
                    SELECT d.question_version, d.required_level, d.offered_always,
                           d.choice, d.state, {category} AS category
                      FROM {self._decisions} d
                     WHERE d.work_item_id = :item AND d.id = :decision
                """),
                        {"item": work.work_item_id, "decision": decision_id},
                    )
                )
                .mappings()
                .first()
            )
        if row is None:
            return marked(
                marks.NOTHING_TO_DO,
                "A decision in this thread is no longer open. There's nothing you need to do.",
            )
        if row["state"] == "binding_removed":
            reference = decision_reference(decision_id, int(row["question_version"]))
            return marked(
                marks.NOTHING_TO_DO,
                f"Decision {reference} was closed, because the repository is no longer connected. "
                "There's nothing you need to do.",
            )
        if work.kind == "decision":
            version = int(key[2].removeprefix("v"))
            return render_decision(
                decision_reference(decision_id, version),
                row["required_level"],
                bool(row["offered_always"]),
                category=None if self.public_role else _str(row["category"]),
            )
        return render_decision_resolved(
            decision_reference(decision_id, int(row["question_version"])),
            _str(row["choice"]),
            row["required_level"],
        )

    async def post_text(self, work: FactorySlackWork) -> str:
        if work.kind in {"decision", "decision_resolved"}:
            return await self._decision_text(work)
        if work.kind.startswith("steering_"):
            if work.kind == "steering_queued":
                return marked(
                    marks.WORKING, "A message is saved. The run will use it in its next part."
                )
            async with self._engine.connect() as connection:
                detail = (
                    await connection.execute(
                        text(f"""
                    SELECT g.applied_request_id, g.refusal_code,
                           {_STEERING_AT_SOURCE} AS at_source
                      FROM {self._ledger} g JOIN {self._threads} t USING (work_item_id)
                     WHERE g.work_item_id = :item AND g.steering_id = :steer
                """),
                        {
                            "item": work.work_item_id,
                            "steer": uuid.UUID(work.post_key.split(":", 1)[1]),
                        },
                    )
                ).one()
            if work.kind == "steering_applied":
                return marked(marks.FIXING, "The run is now using the saved message.")
            if detail.at_source and (
                not self.public_role
                or detail.refusal_code
                in {
                    "guidance_expired",
                    "objective_too_large",
                    "work_item_cancelled",
                    "lineage_closed",
                    "execution_ended",
                    "no_pull_request",
                    "authority_changed",
                    "not_authorized",
                    "owner_mismatch",
                    "enrollment_inactive",
                    "enrollment_generation_mismatch",
                    "pull_request_not_open",
                    "pull_request_branch_mismatch",
                }
            ):
                return f"{_SAVED_NOT_USED}\nOutcome: {_escaped(detail.refusal_code)}"
            return _SAVED_NOT_USED
        if work.post_key.startswith(_HELP_OVER_KEY):
            return await self._help_over_text(work)
        if self.public_role and work.kind == "root":
            reference = (
                await self.issue_reference(work.work_item_id)
                if self.issue_reference is not None
                else None
            )
            return with_latest_status(_public_root(reference), ROOT_WORKING)
        if self.public_role and work.kind == "card":
            return PUBLIC_STARTING_TEXT
        if self.public_role and work.kind == "maintenance":
            async with self._engine.connect() as connection:
                result = await connection.execute(
                    text(f"""
                        SELECT outcome, reason FROM {self._maintenance_events}
                         WHERE work_item_id = :item AND id = :event
                    """),
                    {"item": work.work_item_id, "event": int(work.post_key.split(":", 1)[1])},
                )
                event = result.mappings().one()
            return _maintenance_text(dict(event))
        payload = dict(work.payload)
        if work.kind in {"ready", "needs_person", "needs_answer"}:
            async with self._engine.connect() as connection:
                payload["user"] = await connection.scalar(
                    text(f"""
                    SELECT {self._mention} FROM {self._threads} t
                      JOIN {self._work_items} w ON w.id = t.work_item_id
                      JOIN {self._agents} a ON a.id = t.agent_id
                     WHERE t.work_item_id = :id
                """),
                    {"id": work.work_item_id},
                )
        if work.kind == "needs_answer":
            issue_url = (await self._public_links(work.work_item_id))[0] if self.public_role else ""
            async with self._engine.connect() as connection:
                answer_here = await connection.scalar(
                    text(f"""
                    SELECT {self._answer_here} FROM {self._work_items} w WHERE w.id = :id
                """),
                    {"id": work.work_item_id},
                )
            return question_text(_user(payload), issue_url, answer_here=answer_here is True)
        if not self.public_role:
            if work.kind == "needs_person":
                async with self._engine.connect() as connection:
                    payload["restart_here"] = await connection.scalar(
                        text(f"""
                        SELECT {self._restart_here} FROM {self._work_items} w WHERE w.id = :id
                    """),
                        {"id": work.work_item_id},
                    )
                    if payload.get("cause") == "budget_exceeded":
                        payload["cause"] = stop_cause(
                            "budget_exceeded",
                            await connection.scalar(
                                text(f"""
                                SELECT detail FROM {self._notices}
                                 WHERE execution_request_id = :request
                            """),
                                {"request": uuid.UUID(work.post_key.split(":", 1)[1])},
                            ),
                        )
            posted = render_post(work.kind, payload)
            return with_latest_status(posted, ROOT_WORKING) if work.kind == "root" else posted
        if work.kind == "ready":
            return ready_text(_user(payload), (await self._public_links(work.work_item_id))[1])
        return await self._public_stop_text(work, _user(payload))

    async def question_editable(self, work: FactorySlackWork, ts: str) -> bool:
        """Whether the reply at ``ts`` still asks: its round waits for an answer,
        in a live thread whose binding the app holds.

        An API from before the question rounds cancels a WorkItem and leaves its
        round, so the cancellation is read too.
        """

        async with self._engine.connect() as connection:
            waits = await connection.scalar(
                text(f"""
                SELECT EXISTS (
                    SELECT 1 FROM {self._posts} p
                      JOIN {self._threads} t USING (work_item_id)
                      JOIN {self._agents} a ON a.id = t.agent_id
                      JOIN {self._work_items} w ON w.id = t.work_item_id
                     WHERE p.id = :post AND p.posted_ref = :ts AND {self._question_reply_due}
                       AND w.cancelled_at IS NULL
                       AND {self._live_thread} AND {self._bound_thread})
            """),
                {"post": work.post_id, "ts": ts},
            )
        return bool(waits)

    async def adopt_root_statuses(self) -> None:
        """Take over the status line of a root that moved from the origin lane to this one.

        The origin lane may be editing it right now, so what it shows is not known, and
        this lane edits it once that edit can no longer land.
        """

        async with self._engine.begin() as connection:
            await connection.execute(
                text(f"""
                UPDATE {self._public_threads} p
                   SET root_status = '{_ROOT_UNKNOWN}',
                       root_edit_after = now() + {_ROOT_EDIT_WAIT}
                  FROM {self._origin_threads} t
                 WHERE t.work_item_id = p.work_item_id AND t.root_ts = p.root_ts
                   AND p.root_status IS NULL AND t.root_status IS NOT NULL
            """)
            )

    async def changed_roots(self, *, limit: int) -> list[FactorySlackRoot]:
        """The root posts that show a status other than the one that holds now."""

        changed = text(
            f"""
            SELECT t.work_item_id, t.channel_identity, t.channel, t.root_ts, r.payload
              FROM {self._threads} t
              JOIN {self._posts} r ON r.work_item_id = t.work_item_id AND r.post_key = 'root'
              {self._root_facts}
             WHERE t.root_status IS NOT NULL
               AND t.root_ts IS NOT NULL
               AND (t.root_edit_after IS NULL OR t.root_edit_after <= now())
               AND (t.root_status NOT IN ('merged', 'closed', 'canceled')
                    OR t.created_at > now() - {_ROOT_STATUS_WINDOW})
               AND {self._live_thread} AND {self._role_eligible}
               AND {self._root_status_now} <> t.root_status
               AND {self._bound_thread}
             ORDER BY t.root_edit_after NULLS FIRST, t.created_at DESC
             LIMIT :limit
            """
        )
        async with self._engine.connect() as connection:
            rows = (
                (
                    await connection.execute(
                        changed, {"limit": limit, "unapproved_draft_line": UNAPPROVED_DRAFT_LINE}
                    )
                )
                .mappings()
                .all()
            )
        return [
            FactorySlackRoot(
                work_item_id=uuid.UUID(str(row["work_item_id"])),
                channel_identity=str(row["channel_identity"]),
                channel=str(row["channel"]),
                ts=str(row["root_ts"]),
                payload=(
                    json.loads(row["payload"])
                    if isinstance(row["payload"], str)
                    else dict(row["payload"])
                ),
            )
            for row in rows
        ]

    @asynccontextmanager
    async def held_root(
        self, work_item_id: uuid.UUID, root_ts: str
    ) -> AsyncIterator[HeldRoot | None]:
        """Let one worker at a time edit the root ``root_ts``.

        None when it no longer roots a live thread whose binding the app holds.
        Raises when it cannot be edited now: another worker holds it, or an edit that
        failed may still land. Once the body sent its edit and succeeded, the status
        that held when it was read is stored as the shown one.
        """

        async with self._engine.connect() as connection:
            # Not the thread's row lock: posts and cards must not wait for a slow edit.
            locked = await connection.scalar(
                text("SELECT pg_try_advisory_xact_lock(hashtextextended(:key, 222))"),
                {"key": f"factory-slack-root:{work_item_id}"},
            )
            row = (
                (
                    await connection.execute(
                        text(f"""
                    SELECT t.root_status, {self._root_status_now} AS status,
                           COALESCE(t.root_edit_after > now(), false) AS waiting,
                           clock_timestamp() AS read_at
                      FROM {self._threads} t
                      {self._root_facts}
                     WHERE t.work_item_id = :item AND t.root_ts = :root
                       AND {self._live_thread} AND {self._role_eligible}
                       AND {self._bound_thread}
                """),
                        {
                            "item": work_item_id,
                            "root": root_ts,
                            "unapproved_draft_line": UNAPPROVED_DRAFT_LINE,
                        },
                    )
                )
                .mappings()
                .first()
            )
            if row is None:
                yield None
                return
            if not locked or row["waiting"]:
                raise FactorySlackProgressError("the root cannot be edited right now")
            shown = _str(row["root_status"])
            status = None if shown is None else _str(row["status"]) or shown
            if status == _ROOT_UNKNOWN:
                raise FactorySlackProgressError("the root's status cannot be told right now")
            sent = False

            async def sending() -> None:
                nonlocal sent
                sent = True
                await self._store_root(
                    work_item_id, None if shown is None else _ROOT_UNKNOWN, wait=True
                )

            yield HeldRoot(shown=shown, status=status, read_at=row["read_at"], sending=sending)
            if sent:
                await self._store_root(work_item_id, status, wait=False)

    async def _store_root(self, work_item_id: uuid.UUID, status: str | None, *, wait: bool) -> None:
        """Record what the root shows, in a transaction of its own beside the held lock."""

        async with self._engine.begin() as connection:
            await connection.execute(
                text(
                    f"UPDATE {self._threads} SET root_status = :status, "
                    f"root_edit_after = CASE WHEN :wait THEN now() + {_ROOT_EDIT_WAIT} END "
                    "WHERE work_item_id = :id"
                ),
                {"status": status, "wait": wait, "id": work_item_id},
            )

    async def postpone_root(self, root: FactorySlackRoot) -> None:
        """Hold back the next status edit of a root whose edit failed."""

        async with self._engine.begin() as connection:
            await connection.execute(
                text(
                    f"UPDATE {self._threads} SET root_edit_after = now() + {_ROOT_EDIT_WAIT} "
                    "WHERE work_item_id = :id"
                ),
                {"id": root.work_item_id},
            )

    async def root_text(self, root: FactorySlackRoot) -> str:
        """The root post's text without its status; raises when it could not be read now."""

        if not self.public_role:
            return render_post("root", root.payload)
        if self.root_issue is None:
            raise FactorySlackProgressError("a public root cannot be read without the API")
        reference = await self.root_issue(root.work_item_id)
        return _public_root(reference)

    async def materialize(self) -> None:
        """Record every post now owed, once; repeated passes add nothing new."""

        # Discovery roots a configured thread in the agent's destination while
        # exactly one Slack binding there names an adapter. A kickoff thread is
        # inserted rooted by the API, so the NOT EXISTS below skips it. A
        # configured thread recorded with no root post (revision 0188 records
        # one ahead of a WorkItem's next request) is rooted at its first
        # eligible request at or after its first sequence, by the same
        # destination cutoff, in the destination's current binding.
        discover = text(
            f"""
            WITH discovered AS (
                INSERT INTO {self._threads} AS t
                       (work_item_id, agent_id, channel_identity, channel,
                        root_ts, first_sequence, origin)
                SELECT w.id, w.agent_id, b.adapters[1], a.factory_slack_channel,
                       NULL, e.first_sequence, 'configured'
                  FROM {self._work_items} w
                  JOIN {self._agents} a ON a.id = w.agent_id
                  CROSS JOIN LATERAL (
                      SELECT min(q.sequence) AS first_sequence
                        FROM {self._requests} q
                       WHERE q.work_item_id = w.id
                         AND (q.created_at >= a.factory_slack_since
                              OR q.terminal_at IS NULL
                              OR q.terminal_at >= a.factory_slack_since)
                  ) e
                  CROSS JOIN LATERAL (
                      SELECT array_agg(CAST(c.adapter AS text)) AS adapters
                        FROM {self._channels} c
                       WHERE c.agent_id = a.id
                         AND c.kind = 'slack'
                         AND c.address = a.factory_slack_channel
                         AND c.adapter IS NOT NULL
                  ) b
                 WHERE a.factory_slack_channel IS NOT NULL
                   AND a.factory_slack_since IS NOT NULL
                   AND e.first_sequence IS NOT NULL
                   AND cardinality(b.adapters) = 1
                   AND NOT EXISTS (
                       SELECT 1 FROM {self._public_threads} d WHERE d.work_item_id = w.id
                   )
                   AND NOT EXISTS (
                       SELECT 1 FROM {self._threads} x WHERE x.work_item_id = w.id
                   )
                ON CONFLICT (work_item_id) DO NOTHING
                RETURNING t.work_item_id, t.first_sequence
            ),
            dormant AS (
                SELECT t.work_item_id, b.adapters[1] AS channel_identity,
                       a.factory_slack_channel AS channel, e.first_sequence
                  FROM {self._threads} t
                  JOIN {self._agents} a ON a.id = t.agent_id
                  CROSS JOIN LATERAL (
                      SELECT min(q.sequence) AS first_sequence
                        FROM {self._requests} q
                       WHERE q.work_item_id = t.work_item_id
                         AND q.sequence >= t.first_sequence
                         AND (q.created_at >= a.factory_slack_since
                              OR q.terminal_at IS NULL
                              OR q.terminal_at >= a.factory_slack_since)
                  ) e
                  CROSS JOIN LATERAL (
                      SELECT array_agg(CAST(c.adapter AS text)) AS adapters
                        FROM {self._channels} c
                       WHERE c.agent_id = a.id
                         AND c.kind = 'slack'
                         AND c.address = a.factory_slack_channel
                         AND c.adapter IS NOT NULL
                  ) b
                 WHERE t.origin = 'configured'
                   AND NOT EXISTS (SELECT 1 FROM {self._public_threads} d
                                    WHERE d.work_item_id = t.work_item_id)
                   AND t.root_ts IS NULL
                   AND a.factory_slack_channel IS NOT NULL
                   AND a.factory_slack_since IS NOT NULL
                   AND e.first_sequence IS NOT NULL
                   AND cardinality(b.adapters) = 1
                   AND NOT EXISTS (
                       SELECT 1 FROM {self._posts} r
                        WHERE r.work_item_id = t.work_item_id AND r.post_key = 'root'
                   )
            ),
            woken AS (
                UPDATE {self._threads} AS t
                   SET channel_identity = d.channel_identity,
                       channel = d.channel,
                       first_sequence = d.first_sequence
                  FROM dormant d
                 WHERE t.work_item_id = d.work_item_id
                RETURNING t.work_item_id, t.first_sequence
            )
            INSERT INTO {self._posts} AS p
                   (work_item_id, post_key, kind, sequence, rank, ordinal, payload)
            SELECT d.work_item_id, 'root', 'root', 0, 0, 0,
                   {self._root_payload}
              FROM (
                  SELECT work_item_id, first_sequence FROM discovered
                  UNION ALL
                  SELECT work_item_id, first_sequence FROM woken
              ) d
              JOIN {self._work_items} w ON w.id = d.work_item_id
              JOIN {self._requests} q
                ON q.work_item_id = d.work_item_id AND q.sequence = d.first_sequence
              LEFT JOIN {self._notices} n ON n.execution_request_id = q.id
            ON CONFLICT (work_item_id, post_key) DO NOTHING
            """
        )
        # Posts delivered after this change pick up the root fields. A root
        # that already has a ts keeps the text it was posted with.
        refresh_roots = text(
            f"""
            UPDATE {self._posts} AS p
               SET payload = {self._root_payload}
              FROM {self._threads} t
              JOIN {self._work_items} w ON w.id = t.work_item_id
              JOIN {self._requests} q
                ON q.work_item_id = t.work_item_id AND q.sequence = t.first_sequence
              LEFT JOIN {self._notices} n ON n.execution_request_id = q.id
             WHERE p.work_item_id = t.work_item_id
               AND p.kind = 'root'
               AND {self._role_eligible}
               AND p.failed_at IS NULL
               AND p.posted_at IS NULL
            """
        )
        # A configured thread is live while its agent has any destination; a
        # kickoff thread needs none.
        live_threads = f"""
            SELECT t.work_item_id, t.first_sequence, t.origin, t.channel_identity,
                   t.requester_slack_user, t.card_ts, t.agent_id, t.card_upgrade_cutoff
              FROM {self._threads} t
              JOIN {self._agents} a ON a.id = t.agent_id
             WHERE {self._live_thread} AND {self._role_eligible}
        """
        # The card's first post, for a thread with no placeholder. Ranked right
        # after the root, so it is the thread's first reply.
        card_payload = f"""jsonb_strip_nulls(jsonb_build_object(
                       'issue_id', w.tracker_issue_id,
                       'display_key', w.tracker_display_key,
                       'title', (
                           SELECT n.subject_title
                             FROM {self._notices} n
                             JOIN {self._requests} r ON r.id = n.execution_request_id
                            WHERE r.work_item_id = t.work_item_id
                              AND n.subject_title IS NOT NULL
                            ORDER BY r.sequence DESC
                            LIMIT 1
                       )
                   ))"""
        needs_payload = "jsonb_strip_nulls(jsonb_build_object('cause', q.terminal_cause))"
        ready_payload = (
            "jsonb_strip_nulls(jsonb_build_object('url', l.pr_url, 'number', l.pr_number))"
        )
        maintenance_payload = """jsonb_strip_nulls(jsonb_build_object(
                       'outcome', e.outcome, 'reason', e.reason,
                       'head_sha', CASE WHEN e.outcome IN ('green', 'no_ci') THEN e.head_sha END
                   ))"""
        if self.public_role:
            maintenance_payload = "'{}'::jsonb"
            card_payload = needs_payload = ready_payload = "'{}'::jsonb"
        cards = text(
            f"""
            INSERT INTO {self._posts} AS p
                   (work_item_id, post_key, kind, sequence, rank, ordinal, payload)
            SELECT t.work_item_id, 'card', 'card', 0, 0, 1,
                   {card_payload}
              FROM ({live_threads}) t
              JOIN {self._work_items} w ON w.id = t.work_item_id
              CROSS JOIN LATERAL ({self._shown}) q
             WHERE t.card_ts IS NULL
               AND (q.terminal_at IS NULL OR q.terminal_at >= t.card_upgrade_cutoff)
            ON CONFLICT (work_item_id, post_key) DO NOTHING
            """
        )
        # One needs a person reply per request that ended needing one. An
        # automatic retry admitted with the failure carries the card on, and a
        # pre-card terminal post already announced its request.
        needs_person = text(
            f"""
            INSERT INTO {self._posts} AS p
                   (work_item_id, post_key, kind, sequence, rank, ordinal, payload)
            SELECT t.work_item_id, 'needs_person:' || q.id, 'needs_person', q.sequence, 3, 0,
                   {needs_payload}
              FROM ({live_threads}) t
              JOIN {self._agents} a ON a.id = t.agent_id
              JOIN {self._work_items} w ON w.id = t.work_item_id
              JOIN {self._requests} q
                ON q.work_item_id = t.work_item_id AND q.sequence >= t.first_sequence
             WHERE q.terminal_at IS NOT NULL
               AND q.status IN ('failed', 'expired')
               AND NOT EXISTS (
                   SELECT 1 FROM {self._requests} s WHERE s.retry_of_request_id = q.id
               )
               AND NOT EXISTS (
                   SELECT 1
                     FROM {self._posts} x
                    WHERE x.work_item_id = t.work_item_id
                      AND x.post_key = 'terminal:' || q.id
                      AND x.posted_at IS NOT NULL
               )
            ON CONFLICT (work_item_id, post_key) DO NOTHING
            """
        )
        needs_answer = text(
            f"""
            INSERT INTO {self._posts}
                   (work_item_id, post_key, kind, sequence, rank, ordinal, payload)
            SELECT t.work_item_id, 'needs_answer:' || q.id, 'needs_answer',
                   q.sequence, 3, 0, '{{}}'::jsonb
              FROM ({live_threads}) t
              JOIN {self._question_rounds} r ON r.work_item_id = t.work_item_id
              JOIN {self._requests} q
                ON q.id = r.asking_request_id AND q.sequence >= t.first_sequence
             WHERE q.terminal_at IS NOT NULL
               AND r.state = 'outstanding'
               AND r.addressed_surface = '{self._question_surface}'
            ON CONFLICT (work_item_id, post_key) DO NOTHING
            """
        )
        discard_stale_questions = text(
            f"""
            UPDATE {self._posts} p
               SET failed_at = now(), last_error = 'question_round_inactive'
             WHERE p.kind = 'needs_answer'
               AND p.posted_at IS NULL AND p.failed_at IS NULL
               AND (p.lease_expires_at IS NULL OR p.lease_expires_at < now())
               AND NOT {self._question_reply_due}
            """
        )
        # A help reply still unsent when a newer request exists would ask for help that
        # nobody needs, also when that request has already ended: like the latest
        # status, only the newest request can ask. A leased send is left to finish.
        discard_stale_help = text(
            f"""
            UPDATE {self._posts} p
               SET failed_at = now(), last_error = 'superseded_by_new_request'
              FROM {self._requests} q
             WHERE p.kind = 'needs_person'
               AND q.work_item_id = p.work_item_id
               AND p.post_key = 'needs_person:' || q.id
               AND p.posted_at IS NULL AND p.failed_at IS NULL
               AND (p.lease_expires_at IS NULL OR p.lease_expires_at < now())
               AND EXISTS (
                   SELECT 1 FROM {self._requests} s
                    WHERE s.work_item_id = q.work_item_id AND s.sequence > q.sequence
               )
            """
        )
        # One reply once nobody has to help any more, for the thread's latest call
        # for help only, and only when that one went out.
        help_over = text(
            f"""
            INSERT INTO {self._posts} AS p
                   (work_item_id, post_key, kind, sequence, rank, ordinal, payload)
            SELECT t.work_item_id, '{_HELP_OVER_KEY}' || q.id, 'maintenance',
                   q.sequence, 6, 0, '{{}}'::jsonb
              FROM ({live_threads}) t
              JOIN {self._work_items} w ON w.id = t.work_item_id
              JOIN LATERAL (
                  SELECT x.*
                    FROM {self._posts} x
                   WHERE x.work_item_id = t.work_item_id
                     AND x.kind IN ('needs_person', 'needs_answer')
                     AND x.failed_at IS NULL
                   ORDER BY x.sequence DESC, x.id DESC
                   LIMIT 1
              ) h ON h.posted_at IS NOT NULL
              JOIN {self._requests} q
                ON q.work_item_id = t.work_item_id AND h.post_key = h.kind || ':' || q.id
             WHERE {self._help_over_state} IS NOT NULL
            ON CONFLICT (work_item_id, post_key) DO NOTHING
            """
        )
        discard_stale_help_over = text(
            f"""
            UPDATE {self._posts} p
               SET failed_at = now(), last_error = 'help_needed_again'
             WHERE starts_with(p.post_key, '{_HELP_OVER_KEY}')
               AND p.posted_at IS NULL AND p.failed_at IS NULL
               AND (p.lease_expires_at IS NULL OR p.lease_expires_at < now())
               AND {self._help_over_now} IS NULL
            """
        )
        # One ready reply per implementation request whose own publication
        # succeeded on the WorkItem's pull request while it is still open; a
        # merged or closed one is not ready for review, and neither is a draft
        # that review did not approve (ADR 0321). A pre-card
        # pull_request post covers every request up to its sequence.
        ready = text(
            f"""
            INSERT INTO {self._posts} AS p
                   (work_item_id, post_key, kind, sequence, rank, ordinal, payload)
            SELECT t.work_item_id, 'ready:' || q.id, 'ready', q.sequence, 2, 0,
                   {ready_payload}
              FROM ({live_threads}) t
              JOIN {self._agents} a ON a.id = t.agent_id
              JOIN {self._work_items} w ON w.id = t.work_item_id
              JOIN {self._lineages} l ON l.id = w.publication_lineage_id
              JOIN {self._requests} q
                ON q.work_item_id = t.work_item_id AND q.sequence >= t.first_sequence
             WHERE l.pr_url IS NOT NULL
               AND l.status = 'open'
               AND EXISTS (
                   SELECT 1
                     FROM {self._publications} b
                    WHERE b.execution_request_id = q.id
                      AND b.lineage_id = l.id
                      AND b.status = 'succeeded'
                      AND NOT starts_with(b.body, :unapproved_draft_line)
               )
               AND NOT EXISTS (
                   SELECT 1
                     FROM {self._posts} x
                    WHERE x.work_item_id = t.work_item_id
                      AND x.kind = 'pull_request'
                      AND x.posted_at IS NOT NULL
                      AND x.sequence >= q.sequence
               )
            ON CONFLICT (work_item_id, post_key) DO NOTHING
            """
        )
        maintenance = text(
            f"""
            INSERT INTO {self._posts}
                   (work_item_id, post_key, kind, sequence, rank, ordinal, payload)
            SELECT t.work_item_id, 'maintenance:' || e.id, 'maintenance',
                   max(q.sequence) OVER (PARTITION BY t.work_item_id ORDER BY e.id), 4, e.id,
                   {maintenance_payload}
              FROM ({live_threads}) t
              JOIN {self._maintenance_events} e ON e.work_item_id = t.work_item_id
              JOIN {self._requests} q
                ON q.id = e.source_request_id AND q.sequence >= t.first_sequence
             WHERE e.notify_slack
            ON CONFLICT (work_item_id, post_key) DO NOTHING
            """
        )
        # One reply per outstanding offer and one once it is answered. The
        # payload is empty for both roles: the text is rendered at delivery
        # from the decision row's allowlisted fields.
        decisions = text(
            f"""
            INSERT INTO {self._posts}
                   (work_item_id, post_key, kind, sequence, rank, ordinal, payload)
            SELECT t.work_item_id,
                   CASE WHEN d.state = 'outstanding'
                        THEN format('decision:%s:v%s', d.id, d.question_version)
                        ELSE 'decision_resolved:' || d.id END,
                   CASE WHEN d.state = 'outstanding' THEN 'decision'
                        ELSE 'decision_resolved' END,
                   q.sequence, 5,
                   CASE WHEN d.state = 'outstanding' THEN d.question_version
                        ELSE {_RESOLVED_ORDINAL} END,
                   '{{}}'::jsonb
              FROM ({live_threads}) t
              JOIN {self._decisions} d ON d.work_item_id = t.work_item_id
              JOIN {self._requests} q
                ON q.id = d.asking_request_id AND q.sequence >= t.first_sequence
            ON CONFLICT (work_item_id, post_key) DO NOTHING
            """
        )
        # An offer refreshed or answered before its reply went out is never
        # sent: the current offer or the resolved reply says what holds. A
        # leased send is left to finish.
        superseded = text(
            f"""
            UPDATE {self._posts} AS p
               SET failed_at = now(), last_error = 'decision_superseded'
              FROM {self._decisions} d
             WHERE p.kind = 'decision'
               AND p.work_item_id = d.work_item_id
               AND split_part(p.post_key, ':', 2) = CAST(d.id AS text)
               AND p.posted_at IS NULL AND p.failed_at IS NULL
               AND (p.lease_expires_at IS NULL OR p.lease_expires_at < now())
               AND (d.state <> 'outstanding'
                    OR p.post_key <> format('decision:%s:v%s', d.id, d.question_version))
            """
        )
        refusal_payload = """jsonb_strip_nulls(jsonb_build_object(
                       'repository_path', n.repository_path,
                       'issue_id', n.tracker_issue_id,
                       'issue_url', NULLIF(split_part(n.issue_url, '#', 1), ''),
                       'reason', n.reason,
                       'actor_login', n.actor_login
                   ))"""
        if self.public_role:
            refusal_payload = "'{}'::jsonb"
        refusals = text(
            f"""
            INSERT INTO {self._refusals} AS r
                   (notice_id, channel_identity, channel, payload)
            SELECT n.id, b.adapters[1], a.{self._channel_setting},
                   {refusal_payload}
              FROM {self._intake} n
              JOIN {self._agents} a ON a.id = n.agent_id
              CROSS JOIN LATERAL (
                  SELECT array_agg(CAST(c.adapter AS text)) AS adapters
                    FROM {self._channels} c
                   WHERE c.agent_id = a.id
                     AND c.kind = 'slack'
                     AND c.address = a.{self._channel_setting}
                     AND c.adapter IS NOT NULL
              ) b
             WHERE n.reason IN ({_REFUSAL_REASON_SQL})
               AND a.{self._channel_setting} IS NOT NULL
               AND a.factory_slack_since IS NOT NULL
               AND n.observed_at >= a.factory_slack_since
               AND cardinality(b.adapters) = 1
            ON CONFLICT (notice_id) DO NOTHING
            """
        )
        if self.public_role:
            await self._adopt_public_kickoffs()
        async with self._engine.begin() as connection:
            if self.public_role:
                await self._public_events(connection)
            else:
                await connection.execute(discover)
                await connection.execute(refresh_roots)
            await self._steering_events(connection)
            await connection.execute(cards)
            await connection.execute(needs_person)
            await connection.execute(needs_answer)
            await connection.execute(discard_stale_questions)
            await connection.execute(discard_stale_help)
            await connection.execute(discard_stale_help_over)
            await connection.execute(help_over)
            await connection.execute(ready, {"unapproved_draft_line": UNAPPROVED_DRAFT_LINE})
            await connection.execute(maintenance)
            await connection.execute(decisions)
            await connection.execute(superseded)
            await connection.execute(refusals)
            if not self.public_role:
                await connection.execute(
                    self._grant_notices(), {"reconnect_url": self._reconnect_url}
                )

    async def claim_next(self) -> FactorySlackWork | None:
        """Lease the next deliverable post, or None when nothing is due."""

        owed = text(
            f"""
            SELECT p.id, p.work_item_id, p.post_key, p.kind, p.payload, p.attempts,
                   t.channel_identity, t.channel, t.root_ts
              FROM {self._posts} p
              JOIN {self._threads} t ON t.work_item_id = p.work_item_id
              JOIN {self._agents} a ON a.id = t.agent_id
             WHERE {self._post_delivery_enabled} AND {self._role_eligible}
               AND p.posted_at IS NULL
               AND p.failed_at IS NULL
               AND (p.lease_expires_at IS NULL OR p.lease_expires_at < now())
               AND (p.not_before IS NULL OR p.not_before <= now())
               AND (p.kind = 'root' OR t.root_ts IS NOT NULL)
               AND p.kind IN ({self._delivered_kinds})
               AND {self._bound_thread}
               AND NOT EXISTS (
                   SELECT 1
                     FROM {self._posts} e
                    WHERE e.work_item_id = p.work_item_id
                      AND e.posted_at IS NULL
                      AND e.failed_at IS NULL
                      AND e.kind IN ({self._delivered_kinds})
                      AND {self._earlier_post_delivery_enabled}
                      AND (e.sequence, e.rank, e.ordinal, e.id)
                          < (p.sequence, p.rank, p.ordinal, p.id)
               )
             ORDER BY p.created_at, p.id
             LIMIT 1
             FOR UPDATE OF p SKIP LOCKED
            """
        )
        lease = text(
            f"""
            UPDATE {self._posts}
               SET lease_owner = :owner,
                   lease_expires_at = now() + :lease
             WHERE id = :id
            """
        )
        async with self._engine.begin() as connection:
            row = (await connection.execute(owed)).mappings().first()
            if row is None:
                return None
            await connection.execute(
                lease,
                {
                    "id": row["id"],
                    "owner": self._lease_owner,
                    "lease": timedelta(seconds=self._lease_seconds),
                },
            )
        payload = row["payload"]
        if isinstance(payload, str):
            payload = json.loads(payload)
        return FactorySlackWork(
            post_id=int(row["id"]),
            work_item_id=uuid.UUID(str(row["work_item_id"])),
            post_key=str(row["post_key"]),
            kind=str(row["kind"]),
            payload=dict(payload) if isinstance(payload, dict) else {},
            attempts=int(row["attempts"]),
            channel_identity=str(row["channel_identity"]),
            channel=str(row["channel"]),
            root_ts=str(row["root_ts"]) if row["root_ts"] else None,
        )

    async def mark_posted(self, work: FactorySlackWork, ref: str | None) -> None:
        """Record the post, and a root's or card's ts on the thread, in one transaction."""

        if work.kind in ("root", "card") and not ref:
            raise FactorySlackProgressError(f"a {work.kind} post returned no Slack ts")
        async with self._engine.begin() as connection:
            updated = (
                await connection.execute(
                    text(
                        f"""
                        UPDATE {self._posts}
                           SET posted_at = now(),
                               posted_ref = :ref,
                               last_error = NULL,
                               lease_owner = NULL,
                               lease_expires_at = NULL
                         WHERE id = :id
                           AND posted_at IS NULL
                           AND lease_owner = :owner
                     RETURNING id
                        """
                    ),
                    {"id": work.post_id, "ref": ref, "owner": self._lease_owner},
                )
            ).scalar_one_or_none()
            if updated is None:
                raise FactorySlackProgressError("factory Slack post acknowledgement was lost")
            if self.public_role and work.kind in ("steering_applied", "steering_refused"):
                # A cleared destination can settle its own guidance before its queued notice.
                await connection.execute(
                    text(f"""
                    INSERT INTO {self._posts} AS q
                           (work_item_id, post_key, kind, sequence, rank, ordinal, payload,
                            failed_at, last_error)
                    SELECT work_item_id, :queued_key, 'steering_queued', sequence, rank, 0,
                           '{{}}'::jsonb, now(), 'superseded_by_settlement'
                      FROM {self._posts} WHERE id = :id
                    ON CONFLICT (work_item_id, post_key) DO UPDATE
                       SET failed_at = EXCLUDED.failed_at, last_error = EXCLUDED.last_error,
                           lease_owner = NULL, lease_expires_at = NULL
                     WHERE q.posted_at IS NULL AND q.failed_at IS NULL
                """),
                    {
                        "id": work.post_id,
                        "queued_key": "steering_queued:" + work.post_key.split(":", 1)[1],
                    },
                )
            if work.kind in ("root", "card"):
                column = "root_ts" if work.kind == "root" else "card_ts"
                await connection.execute(
                    text(
                        f"""
                        UPDATE {self._threads}
                           SET {column} = :ref,
                               -- What `post_text` ended the root with.
                               root_status = COALESCE(:status, root_status)
                         WHERE work_item_id = :work_item_id
                           AND {column} IS NULL
                        """
                    ),
                    {
                        "ref": ref,
                        "status": ROOT_WORKING if work.kind == "root" else None,
                        "work_item_id": work.work_item_id,
                    },
                )

    @asynccontextmanager
    async def claim_card(
        self,
        excluded: Sequence[uuid.UUID],
    ) -> AsyncIterator[tuple[FactorySlackCard, AsyncConnection] | None]:
        """Claim one due card and hold its row lock through the send and acknowledgment."""

        due = text(
            f"""
            SELECT t.work_item_id, t.channel_identity, t.channel, t.root_ts, t.card_ts,
                   t.card_digest, t.card_edited_at
              FROM {self._threads} t
              JOIN {self._agents} a ON a.id = t.agent_id
              CROSS JOIN LATERAL ({self._shown}) q
             WHERE {self._live_thread} AND {self._role_eligible}
               AND NOT (t.work_item_id = ANY(:excluded))
               AND t.card_ts IS NOT NULL
               AND t.root_ts IS NOT NULL
               AND (t.card_lease_expires_at IS NULL OR t.card_lease_expires_at < now())
               AND (
                   q.terminal_at IS NULL
                   OR t.card_edited_at IS NULL
                   OR t.card_edited_at <= q.terminal_at
                   OR (
                       q.terminal_cause = 'questions_asked'
                       AND EXISTS (
                           SELECT 1
                             FROM {self._work_items} w
                            WHERE w.id = t.work_item_id
                              AND w.cancelled_at IS NOT NULL
                              AND t.card_edited_at < w.cancelled_at
                       )
                   )
                   OR (:public_role AND t.card_edited_at <= now() - CAST(:spacing AS interval))
               )
               AND (
                   t.card_edited_at IS NULL
                   OR t.card_edited_at <= now() - CAST(:spacing AS interval)
                   OR q.status NOT IN ({_LIVE_SQL})
                   OR EXISTS (
                       SELECT 1
                         FROM {self._publications} b
                        WHERE b.execution_request_id = q.id
                          AND b.status = 'succeeded'
                   )
               )
               AND {self._bound_thread}
             ORDER BY t.card_edited_at NULLS FIRST, t.work_item_id
             LIMIT 1
             FOR NO KEY UPDATE OF t SKIP LOCKED
            """
        )
        async with self._engine.begin() as connection:
            row = (
                (
                    await connection.execute(
                        due,
                        {
                            "spacing": self._card_spacing,
                            "excluded": list(excluded),
                            "public_role": self.public_role,
                        },
                    )
                )
                .mappings()
                .first()
            )
            if row is None:
                yield None
                return
            await connection.execute(
                text(f"""
                UPDATE {self._threads}
                   SET card_lease_owner = :owner,
                       card_lease_expires_at = clock_timestamp() + :lease
                 WHERE work_item_id = :id
            """),
                {
                    "id": row["work_item_id"],
                    "owner": self._lease_owner,
                    "lease": timedelta(seconds=self._lease_seconds),
                },
            )
            yield (
                FactorySlackCard(
                    work_item_id=uuid.UUID(str(row["work_item_id"])),
                    channel_identity=str(row["channel_identity"]),
                    channel=str(row["channel"]),
                    root_ts=str(row["root_ts"]),
                    card_ts=str(row["card_ts"]),
                    digest=_str(row["card_digest"]),
                    edited_at=row["card_edited_at"],
                ),
                connection,
            )

    async def owns_card(self, connection: AsyncConnection, card: FactorySlackCard) -> bool:
        return (
            await connection.execute(
                text(f"""
            SELECT EXISTS (
                SELECT 1 FROM {self._threads}
                 WHERE work_item_id = :id AND card_lease_owner = :owner
                   AND card_lease_expires_at > clock_timestamp()
            )
        """),
                {"id": card.work_item_id, "owner": self._lease_owner},
            )
        ).scalar_one() is True

    async def render(self, card: FactorySlackCard) -> tuple[CardRender, datetime] | None:
        """The card's render from current records, and the database time it was read at."""

        if self.public_role:
            return await self._render_public_card(card)

        facts = text(
            f"""
            SELECT now() AS now,
                   w.repository_path, w.tracker_issue_id, w.tracker_display_key,
                   t.first_sequence, t.origin,
                   COALESCE(
                       t.requester_slack_user,
                       CASE WHEN t.origin = 'kickoff' AND q.requester LIKE 'slack:%'
                            THEN NULLIF(split_part(q.requester, ':', 2), '') END
                   ) AS requester_slack_user,
                   CASE WHEN q.requester LIKE 'github:%'
                        THEN NULLIF(split_part(q.requester, ':', 3), '') END
                       AS requester_login,
                   {self._issue_url} AS ticket_url,
                   q.id AS request_id, q.sequence, q.status, q.terminal_cause,
                   (
                       SELECT n.detail FROM {self._notices} n
                        WHERE n.execution_request_id = q.id
                   ) AS terminal_detail,
                   (w.cancelled_at IS NOT NULL) AS work_item_cancelled,
                   {self._answer_here} AS answer_here,
                   {self._restart_here} AS restart_here,
                   (w.model_auth_mode = 'personal') AS personal,
                   EXISTS (
                       SELECT 1
                         FROM {self._enrollments} e
                        WHERE e.tenant_id = w.tenant_id
                          AND e.principal_id = w.owner_principal_id
                          AND e.active
                          AND e.generation = w.enrollment_generation
                   ) AS plan_still_connected,
                   COALESCE(q.started_at, q.created_at) AS started_at, q.terminal_at,
                   (
                       SELECT n.subject_title
                         FROM {self._notices} n
                         JOIN {self._requests} r ON r.id = n.execution_request_id
                        WHERE r.work_item_id = t.work_item_id
                          AND n.subject_title IS NOT NULL
                        ORDER BY r.sequence DESC
                        LIMIT 1
                   ) AS title,
                   (
                       SELECT n.declaration
                         FROM {self._notices} n
                         JOIN {self._requests} r ON r.id = n.execution_request_id
                        WHERE r.work_item_id = t.work_item_id
                          AND r.sequence <= q.sequence
                          AND n.declaration IS NOT NULL
                        ORDER BY r.sequence DESC
                        LIMIT 1
                   ) AS declaration,
                   l.pr_url, l.pr_number, pub.title AS pr_title,
                   COALESCE(pub.terminal_at, q.terminal_at) AS published_at,
                   (pub.title IS NOT NULL) AS published
              FROM {self._threads} t
              JOIN {self._work_items} w ON w.id = t.work_item_id
              CROSS JOIN LATERAL ({self._shown}) q
              LEFT JOIN {self._lineages} l ON l.id = w.publication_lineage_id
              LEFT JOIN LATERAL (
                  SELECT b.title, b.terminal_at
                    FROM {self._publications} b
                   WHERE b.execution_request_id = q.id
                     AND b.lineage_id = l.id
                     AND b.status = 'succeeded'
                     -- An unapproved draft is never "finished" while its run settles.
                     AND (q.terminal_at IS NOT NULL
                          OR NOT starts_with(b.body, :unapproved_draft_line))
                   ORDER BY b.terminal_at NULLS LAST, b.id
                   LIMIT 1
              ) pub ON true
             WHERE t.work_item_id = :work_item_id
            """
        )
        reports = text(
            f"""
            SELECT id, phase, note, loop_round
              FROM {self._reports}
             WHERE execution_request_id = :request_id
             ORDER BY id
            """
        )
        async with self._engine.connect() as connection:
            row = (
                (await connection.execute(
                        facts,
                        {
                            "work_item_id": card.work_item_id,
                            "unapproved_draft_line": UNAPPROVED_DRAFT_LINE,
                        },
                    ))
                .mappings()
                .first()
            )
            if row is None:
                return None
            report_rows = (
                (await connection.execute(reports, {"request_id": row["request_id"]}))
                .mappings()
                .all()
            )
        return _render(row, report_rows), row["now"]

    async def ack_card(
        self,
        connection: AsyncConnection,
        card: FactorySlackCard,
        render: CardRender,
        read_at: datetime,
    ) -> None:
        """Record the edit Slack accepted and release the lease.

        The edit time stored is ``read_at``, when its records were read, so a
        run that ended after the read is still later than the edit and its
        final render is owed on the next pass.
        """

        updated = (
            await connection.execute(
                text(
                    f"""
                    UPDATE {self._threads}
                       SET card_digest = :digest,
                           card_edited_at = :read_at,
                           card_lease_owner = NULL,
                           card_lease_expires_at = NULL
                     WHERE work_item_id = :work_item_id
                       AND card_lease_owner = :owner
                 RETURNING work_item_id
                    """
                ),
                {
                    "digest": render.digest,
                    "read_at": read_at,
                    "work_item_id": card.work_item_id,
                    "owner": self._lease_owner,
                },
            )
        ).scalar_one_or_none()
        if updated is None:
            raise FactorySlackProgressError("factory Slack card acknowledgement was lost")

    async def release_card(
        self,
        connection: AsyncConnection,
        card: FactorySlackCard,
        *,
        settled_at: datetime | None = None,
        retry: bool = False,
    ) -> None:
        """Release a card's lease with no edit sent.

        ``settled_at`` records that the card already showed its final render
        when the records were read then, so later passes skip it until the run
        changes after that time. ``retry`` keeps the lease's expiry as the
        time a refused edit is tried again.
        """

        await connection.execute(
            text(
                f"""
                UPDATE {self._threads}
                   SET card_edited_at = COALESCE(:settled_at, card_edited_at),
                       card_lease_owner = NULL,
                       card_lease_expires_at = CASE WHEN CAST(:retry AS boolean)
                                                    THEN now() + :backoff END
                 WHERE work_item_id = :work_item_id
                   AND card_lease_owner = :owner
                """
            ),
            {
                "settled_at": settled_at,
                "retry": retry,
                "backoff": timedelta(seconds=self._backoff_max / 10),
                "work_item_id": card.work_item_id,
                "owner": self._lease_owner,
            },
        )

    def render_due(self, card: FactorySlackCard, render: CardRender, now: datetime) -> bool:
        """True when ``render`` should be sent now."""

        if render.digest == card.digest:
            return False
        if render.final or card.edited_at is None:
            return True
        return now - card.edited_at >= self._card_spacing

    async def retry(self, work: FactorySlackWork, *, error: str, permanent: bool) -> None:
        """Release the lease: back off a rejected send, or fail it when it never can post."""

        async with self._engine.begin() as connection:
            await connection.execute(
                text(
                    f"""
                    UPDATE {self._posts}
                       SET attempts = attempts + 1,
                           last_error = :error,
                           failed_at = CASE WHEN CAST(:permanent AS boolean)
                                            THEN now() ELSE failed_at END,
                           not_before = now() + make_interval(
                               secs => LEAST(
                                   CAST(:backoff_max AS double precision),
                                   CAST(:backoff_base AS double precision)
                                       * power(2, LEAST(attempts, 16))
                               )
                           ),
                           lease_owner = NULL,
                           lease_expires_at = NULL
                     WHERE id = :id
                       AND posted_at IS NULL
                       AND lease_owner = :owner
                    """
                ),
                {
                    "id": work.post_id,
                    "owner": self._lease_owner,
                    "error": error[:_ERROR_MAX],
                    "permanent": permanent,
                    "backoff_base": self._backoff_base,
                    "backoff_max": self._backoff_max,
                },
            )

    async def claim_refusal(self) -> FactorySlackRefusal | None:
        """Lease the next due refusal post, or None when none is due."""

        owed = text(
            f"""
            SELECT r.id, r.notice_id, r.payload, r.attempts, r.channel_identity, r.channel
              FROM {self._refusals} r
              JOIN {self._intake} n ON n.id = r.notice_id
              JOIN {self._agents} a ON a.id = n.agent_id
             WHERE a.{self._channel_setting} IS NOT NULL
               AND r.posted_at IS NULL
               AND r.failed_at IS NULL
               AND (r.lease_expires_at IS NULL OR r.lease_expires_at < now())
               AND (r.not_before IS NULL OR r.not_before <= now())
               AND (
                   SELECT array_agg(CAST(c.adapter AS text))
                     FROM {self._channels} c
                    WHERE c.agent_id = a.id
                      AND c.kind = 'slack'
                      AND c.address = r.channel
                      AND c.adapter IS NOT NULL
               ) = ARRAY[r.channel_identity]
             ORDER BY r.created_at, r.id
             LIMIT 1
             FOR UPDATE OF r SKIP LOCKED
            """
        )
        lease = text(
            f"""
            UPDATE {self._refusals}
               SET lease_owner = :owner,
                   lease_expires_at = now() + :lease
             WHERE id = :id
            """
        )
        async with self._engine.begin() as connection:
            row = (await connection.execute(owed)).mappings().first()
            if row is None:
                return None
            await connection.execute(
                lease,
                {
                    "id": row["id"],
                    "owner": self._lease_owner,
                    "lease": timedelta(seconds=self._lease_seconds),
                },
            )
        payload = row["payload"]
        if isinstance(payload, str):
            payload = json.loads(payload)
        return FactorySlackRefusal(
            post_id=int(row["id"]),
            notice_id=int(row["notice_id"]),
            payload=dict(payload) if isinstance(payload, dict) else {},
            attempts=int(row["attempts"]),
            channel_identity=str(row["channel_identity"]),
            channel=str(row["channel"]),
        )

    async def mark_refusal_posted(self, work: FactorySlackRefusal, ref: str | None) -> None:
        """Record that the refusal post was accepted."""

        async with self._engine.begin() as connection:
            updated = (
                await connection.execute(
                    text(
                        f"""
                        UPDATE {self._refusals}
                           SET posted_at = now(),
                               posted_ref = :ref,
                               last_error = NULL,
                               lease_owner = NULL,
                               lease_expires_at = NULL
                         WHERE id = :id
                           AND posted_at IS NULL
                           AND lease_owner = :owner
                     RETURNING id
                        """
                    ),
                    {"id": work.post_id, "ref": ref, "owner": self._lease_owner},
                )
            ).scalar_one_or_none()
            if updated is None:
                raise FactorySlackProgressError("factory Slack refusal acknowledgement was lost")

    async def retry_refusal(
        self, work: FactorySlackRefusal, *, error: str, permanent: bool
    ) -> None:
        """Release a refusal lease: back off a rejected send, or fail it permanently."""

        async with self._engine.begin() as connection:
            await connection.execute(
                text(
                    f"""
                    UPDATE {self._refusals}
                       SET attempts = attempts + 1,
                           last_error = :error,
                           failed_at = CASE WHEN CAST(:permanent AS boolean)
                                            THEN now() ELSE failed_at END,
                           not_before = now() + make_interval(
                               secs => LEAST(
                                   CAST(:backoff_max AS double precision),
                                   CAST(:backoff_base AS double precision)
                                       * power(2, LEAST(attempts, 16))
                               )
                           ),
                           lease_owner = NULL,
                           lease_expires_at = NULL
                     WHERE id = :id
                       AND posted_at IS NULL
                       AND lease_owner = :owner
                    """
                ),
                {
                    "id": work.post_id,
                    "owner": self._lease_owner,
                    "error": error[:_ERROR_MAX],
                    "permanent": permanent,
                    "backoff_base": self._backoff_base,
                    "backoff_max": self._backoff_max,
                },
            )

    async def resolve_grant_recipient(self, work: FactoryGrantNotice) -> str | None:
        """The owner's one active Slack user in the serving workspace, read now.

        A revoked link, a disabled identity, a disconnected installation, or
        anything other than one active link answers nothing. A link replaced
        since the row was inserted answers the new user.
        """

        if work.channel_identity is None:
            return None
        query = text(
            f"""
            SELECT min(l.provider_native_id) AS recipient
              FROM {self._identities} ci
              JOIN {self._installations} pi
                ON pi.id = ci.provider_installation_id
              JOIN {self._namespaces} ns
                ON ns.tenant_id = ci.tenant_id
               AND ns.provider = 'slack'
               AND ns.kind = 'slack_workspace'
               AND ns.authority = pi.authority
               AND ns.key = pi.external_account_id
               AND ns.status = 'active'
              JOIN {self._links} l
                ON l.identity_namespace_id = ns.id
               AND l.tenant_id = ns.tenant_id
               AND l.revoked_at IS NULL
             WHERE ci.tenant_id = :tenant_id
               AND ci.provider = 'slack'
               AND ci.name = :identity
               AND ci.status = 'active'
               AND NOT ci.installation_mismatch
               AND pi.provider = 'slack'
               AND pi.status = 'connected'
               AND l.principal_id = :principal_id
            HAVING count(*) = 1
            """
        )
        async with self._engine.connect() as connection:
            recipient = (
                await connection.execute(
                    query,
                    {
                        "tenant_id": work.tenant_id,
                        "identity": work.channel_identity,
                        "principal_id": work.principal_id,
                    },
                )
            ).scalar_one_or_none()
        return None if recipient is None else str(recipient)

    async def grant_notice_title(self, work: FactoryGrantNotice) -> str | None:
        """The title of the request whose issue key this notice already stored.

        Several runs can fail in one generation. The outbox keeps the first
        issue key, and a later earlier failure must not lend its title. A
        missing key returns nothing rather than another issue's title.
        """

        issue_key = str(work.payload.get("issue_key") or "").strip()
        if not issue_key:
            return None
        query = text(
            f"""
            SELECT n.subject_title
              FROM {self._requests} q
              JOIN {self._work_items} w ON w.id = q.work_item_id
              LEFT JOIN {self._notices} n ON n.execution_request_id = q.id
             WHERE w.tenant_id = :tenant_id
               AND w.owner_principal_id = :principal_id
               AND w.enrollment_generation = :generation
               AND w.model_auth_mode = 'personal'
               AND q.status = 'failed'
               AND q.terminal_cause = 'authentication_required'
               AND COALESCE(
                       NULLIF(btrim(w.tracker_display_key), ''),
                       '#' || w.tracker_issue_id
                   ) = :issue_key
             ORDER BY q.terminal_at NULLS LAST, q.id
             LIMIT 1
            """
        )
        async with self._engine.connect() as connection:
            title = (
                await connection.execute(
                    query,
                    {
                        "tenant_id": work.tenant_id,
                        "principal_id": work.principal_id,
                        "generation": work.generation,
                        "issue_key": issue_key,
                    },
                )
            ).scalar_one_or_none()
        if not isinstance(title, str):
            return None
        stripped = title.strip()
        return stripped or None

    async def claim_grant_notice(self) -> FactoryGrantNotice | None:
        """Lease the next due grant notice, or None when none is due."""

        owed = text(
            f"""
            SELECT g.id, g.tenant_id, g.principal_id, g.generation, g.payload, g.attempts,
                   g.channel_identity, g.recipient
              FROM {self._grants} g
             WHERE g.posted_at IS NULL
               AND g.failed_at IS NULL
               AND (g.lease_expires_at IS NULL OR g.lease_expires_at < now())
               AND (g.not_before IS NULL OR g.not_before <= now())
             ORDER BY g.created_at, g.id
             LIMIT 1
             FOR UPDATE OF g SKIP LOCKED
            """
        )
        lease = text(
            f"""
            UPDATE {self._grants}
               SET lease_owner = :owner,
                   lease_expires_at = now() + :lease
             WHERE id = :id
            """
        )
        async with self._engine.begin() as connection:
            row = (await connection.execute(owed)).mappings().first()
            if row is None:
                return None
            await connection.execute(
                lease,
                {
                    "id": row["id"],
                    "owner": self._lease_owner,
                    "lease": timedelta(seconds=self._lease_seconds),
                },
            )
        payload = row["payload"]
        if isinstance(payload, str):
            payload = json.loads(payload)
        tenant = row["tenant_id"]
        principal = row["principal_id"]
        identity = row["channel_identity"]
        return FactoryGrantNotice(
            post_id=int(row["id"]),
            tenant_id=tenant if isinstance(tenant, uuid.UUID) else uuid.UUID(str(tenant)),
            principal_id=(
                principal if isinstance(principal, uuid.UUID) else uuid.UUID(str(principal))
            ),
            generation=int(row["generation"]),
            payload=dict(payload) if isinstance(payload, dict) else {},
            attempts=int(row["attempts"]),
            channel_identity=None if identity is None else str(identity),
            recipient=None if row["recipient"] is None else str(row["recipient"]),
        )

    async def mark_grant_posted(self, work: FactoryGrantNotice, ref: str | None) -> None:
        """Record that the grant notice was accepted."""

        async with self._engine.begin() as connection:
            updated = (
                await connection.execute(
                    text(
                        f"""
                        UPDATE {self._grants}
                           SET posted_at = now(),
                               posted_ref = :ref,
                               last_error = NULL,
                               lease_owner = NULL,
                               lease_expires_at = NULL
                         WHERE id = :id
                           AND posted_at IS NULL
                           AND lease_owner = :owner
                     RETURNING id
                        """
                    ),
                    {"id": work.post_id, "ref": ref, "owner": self._lease_owner},
                )
            ).scalar_one_or_none()
            if updated is None:
                raise FactorySlackProgressError(
                    "factory Slack grant notice acknowledgement was lost"
                )

    async def fail_grant_notice(self, work: FactoryGrantNotice, *, error: str) -> None:
        """Close a grant notice that cannot be posted, without a send."""

        async with self._engine.begin() as connection:
            updated = (
                await connection.execute(
                    text(
                        f"""
                        UPDATE {self._grants}
                           SET failed_at = now(),
                               last_error = :error,
                               lease_owner = NULL,
                               lease_expires_at = NULL
                         WHERE id = :id
                           AND posted_at IS NULL
                           AND lease_owner = :owner
                     RETURNING id
                        """
                    ),
                    {"id": work.post_id, "error": error[:_ERROR_MAX], "owner": self._lease_owner},
                )
            ).scalar_one_or_none()
            if updated is None:
                raise FactorySlackProgressError("factory Slack grant notice close was lost")

    async def retry_grant_notice(
        self, work: FactoryGrantNotice, *, error: str, permanent: bool
    ) -> None:
        """Release a grant-notice lease: back off a rejected send, or fail it."""

        async with self._engine.begin() as connection:
            await connection.execute(
                text(
                    f"""
                    UPDATE {self._grants}
                       SET attempts = attempts + 1,
                           last_error = :error,
                           failed_at = CASE WHEN CAST(:permanent AS boolean)
                                            THEN now() ELSE failed_at END,
                           not_before = now() + make_interval(
                               secs => LEAST(
                                   CAST(:backoff_max AS double precision),
                                   CAST(:backoff_base AS double precision)
                                       * power(2, LEAST(attempts, 16))
                               )
                           ),
                           lease_owner = NULL,
                           lease_expires_at = NULL
                     WHERE id = :id
                       AND posted_at IS NULL
                       AND lease_owner = :owner
                    """
                ),
                {
                    "id": work.post_id,
                    "owner": self._lease_owner,
                    "error": error[:_ERROR_MAX],
                    "permanent": permanent,
                    "backoff_base": self._backoff_base,
                    "backoff_max": self._backoff_max,
                },
            )


class FactorySlackProgressLoop:
    """Materialize owed progress, then post it in order, each pass."""

    def __init__(
        self,
        *,
        store: PostgresFactorySlackStore,
        replies: ReplySink,
        interval_seconds: float = 2.0,
        batch_limit: int = 16,
        public_store: PostgresFactorySlackStore | None = None,
    ) -> None:
        if interval_seconds <= 0 or batch_limit <= 0:
            raise ValueError("factory Slack progress interval and batch limit must be positive")
        self._store = store
        self._replies = replies
        self._interval = interval_seconds
        self._batch_limit = batch_limit
        self._untitled: deque[_LaterEdit] = deque(maxlen=_TITLE_BACKLOG)
        self._unshown: deque[_LaterEdit] = deque(maxlen=_TITLE_BACKLOG)
        self._public_loop = (
            FactorySlackProgressLoop(store=public_store, replies=replies, batch_limit=batch_limit)
            if public_store is not None
            else None
        )

    async def _emit(
        self,
        *,
        text_value: str,
        delivery_id: str,
        channel: str,
        identity: str,
        conversation_id: str | None,
        links: Sequence[MessageLink] = (),
        plan_url: str | None = None,
        public: bool = False,
    ) -> str | None:
        composed = list(links)
        if plan_url:
            composed.append(MessageLink(label="Connect your Claude plan", url=plan_url))
        ack = await self._replies.emit(
            ReplyPost(
                version=PROGRESS_REPLY_WIRE_VERSION,
                event="reply.post",
                target=ReplyTarget(
                    kind=_SLACK_KIND,
                    address=channel,
                    conversation_id=conversation_id,
                    reply_ref=None,
                ),
                message=OutboundMessage(
                    version=MESSAGE_VERSION,
                    text=text_value,
                    links=composed,
                ),
                requested_by="",
                delivery_id=delivery_id,
            ),
            route=TargetRoute(adapter=identity, factory_public=public),
            best_effort_unreachable=False,
        )
        return ack.ref

    async def _deliver(self) -> bool | None:
        """None when nothing is due; True when a post went out; False when it was refused.

        WorkItem posts are preferred, then a grant notice, then a refusal.
        A grant notice or refusal is delivered in the same batch once no
        earlier post is due, so a quiet channel still hears it and a busy one
        does not drop it.
        """

        work = await self._store.claim_next()
        if work is not None:
            async with self._store.delivery_guard(work) as due:
                return await self._deliver_work(work) if due else False
        if not self._store.public_role:
            grant = await self._store.claim_grant_notice()
            if grant is not None:
                return await self._deliver_grant(grant)
        refusal = await self._store.claim_refusal()
        if refusal is None:
            return None
        return await self._deliver_refusal(refusal)

    async def _deliver_work(self, work: FactorySlackWork) -> bool:
        try:
            text_value = await self._store.post_text(work)
            ref = await self._emit(
                text_value=text_value,
                delivery_id=delivery_id_for(
                    work.work_item_id,
                    f"public/{work.post_key}" if self._store.public_role else work.post_key,
                ),
                public=self._store.public_role,
                channel=work.channel,
                identity=work.channel_identity,
                conversation_id=None if work.kind == "root" else work.root_ts,
            )
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001 - broad catch kept at a failure boundary
            permanent = isinstance(exc, _PERMANENT_ERRORS)
            await self._store.retry(
                work,
                error=reply_error_response(exc)[1]
                if self._store.public_role
                else f"{type(exc).__name__}: {str(exc)[:1000]}",
                permanent=permanent,
            )
            logger.warning(
                "factory Slack post %s for work item %s refused (%s); %s",
                work.post_key,
                work.work_item_id,
                type(exc).__name__,
                "failed permanently" if permanent else "retrying after backoff",
            )
            return False
        await self._store.mark_posted(work, ref)
        logger.info("factory Slack post %s for work item %s", work.post_key, work.work_item_id)
        if work.kind == "root" and ref and self._store.titled_issue is not None:
            self._untitled.append(_LaterEdit(work, ref, text_value))
        if work.kind == "needs_answer" and ref and self._store.asked_questions is not None:
            self._unshown.append(_LaterEdit(work, ref, text_value))
        return True

    async def title_roots(self) -> int:
        """Edit the issue title into each public root due for one; returns edits sent."""

        if self._public_loop is not None:
            return await self._public_loop.title_roots()
        return await self._later_edits(self._untitled, self._title_root, "title")

    async def show_questions(self) -> int:
        """Edit the questions into each public reply due for them; returns edits sent."""

        if self._public_loop is not None:
            return await self._public_loop.show_questions()
        return await self._later_edits(self._unshown, self._show_question, "questions")

    async def edit_roots(self) -> int:
        """Add the titles, then the statuses, one root at a time; returns edits sent."""

        return await self.title_roots() + await self.show_statuses()

    async def show_statuses(self) -> int:
        """Edit the latest status into each root that shows an older one; returns edits sent."""

        edited = 0
        if self._store.public_role:
            await self._store.adopt_root_statuses()
        for root in await self._store.changed_roots(limit=self._batch_limit):
            try:
                edited += await self._show_status(root)
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # noqa: BLE001 - broad catch kept at a failure boundary
                await self._store.postpone_root(root)
                logger.warning(
                    "factory Slack status for work item %s not shown (%s); retrying after a wait",
                    root.work_item_id,
                    type(exc).__name__,
                )
        if self._public_loop is not None:
            edited += await self._public_loop.show_statuses()
        return edited

    async def _show_status(self, root: FactorySlackRoot) -> bool:
        """Edit one root to the status that holds now; False when it already shows it."""

        async with (
            asyncio.timeout(_ROOT_EDIT_TIMEOUT),
            self._store.held_root(root.work_item_id, root.ts) as held,
        ):
            if held is None or held.status == held.shown:
                return False
            shown = with_latest_status(await self._store.root_text(root), held.status)
            await held.sending()
            await self._replace_root(
                root.work_item_id, root.channel_identity, root.channel, root.ts, shown, held
            )
        logger.info(
            "factory Slack root for work item %s shows %s", root.work_item_id, held.status
        )
        return True

    async def _replace_root(
        self,
        work_item_id: uuid.UUID,
        identity: str,
        channel: str,
        ts: str,
        shown: str,
        held: HeldRoot,
    ) -> None:
        """Replace the whole text of the root at ``ts``."""

        role = "public/root" if self._store.public_role else "root"
        await self._replies.emit(
            ReplyUpdate(
                version=SCOPED_REPLY_WIRE_VERSION,
                event="reply.update",
                target=ReplyTarget(
                    kind=_SLACK_KIND, address=channel, conversation_id=ts, reply_ref=ts
                ),
                # A status can come back, and the gateway sends an identical request only
                # once, so each edit has its own id.
                delivery_id=delivery_id_for(work_item_id, f"{role}/{held.read_at}"),
                message=OutboundMessage(version=MESSAGE_VERSION, text=shown),
                message_mode="replace",
            ),
            route=TargetRoute(adapter=identity, factory_public=self._store.public_role),
            best_effort_unreachable=False,
        )

    async def _later_edits(
        self,
        waiting: deque[_LaterEdit],
        edit: Callable[[_LaterEdit], Awaitable[bool]],
        what: str,
    ) -> int:
        """Try each due edit once; one that fails is tried again a few times."""

        edited = 0
        for _ in range(len(waiting)):
            post = waiting.popleft()
            if post.not_before > time.monotonic():
                waiting.append(post)
                continue
            try:
                edited += await edit(post)
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # noqa: BLE001 - broad catch kept at a failure boundary
                post.attempts += 1
                again = post.attempts < _TITLE_ATTEMPTS
                if again:
                    post.not_before = time.monotonic() + _TITLE_RETRY_SECONDS
                    waiting.append(post)
                logger.warning(
                    "factory Slack %s for work item %s not added (%s); %s",
                    what,
                    post.work.work_item_id,
                    type(exc).__name__,
                    "retrying" if again else "the message keeps its first text",
                )
        return edited

    async def _title_root(self, post: _LaterEdit) -> bool:
        """Edit one root when its title may be shown; False when it stays as posted."""

        work = post.work
        if self._store.titled_issue is None:
            return False
        async with (
            asyncio.timeout(_ROOT_EDIT_TIMEOUT),
            self._store.held_root(work.work_item_id, post.ts) as held,
        ):
            if held is None:
                return False
            # Read while no other worker can edit the root, so no later answer is undone.
            reference = await self._store.titled_issue(work.work_item_id)
            if reference is None or not inert_title(reference.title):
                return False
            shown = with_latest_status(_public_root_text(reference), held.status)
            await held.sending()
            await self._replace_root(
                work.work_item_id, work.channel_identity, work.channel, post.ts, shown, held
            )
        logger.info("factory Slack root title added for work item %s", work.work_item_id)
        return True

    async def _show_question(self, post: _LaterEdit) -> bool:
        """Edit one reply when its questions may be shown; False when it stays as posted."""

        work = post.work
        if self._store.asked_questions is None or work.root_ts is None:
            return False
        request_id = uuid.UUID(work.post_key.split(":", 1)[1])
        asked = await self._store.asked_questions(work.work_item_id, request_id)
        if asked is None:
            return False
        # Read last: a question answered during the read above is not shown.
        if not await self._store.question_editable(work, post.ts):
            return False
        shown = with_questions(post.text, asked.issue_url, asked.questions)
        await self._replace_public(work, post.ts, shown, root_ts=work.root_ts, key=work.post_key)
        logger.info("factory Slack questions added for work item %s", work.work_item_id)
        return True

    async def _replace_public(
        self, work: FactorySlackWork, ts: str, shown: str, *, root_ts: str, key: str
    ) -> None:
        """Replace the text of the public message at ``ts``."""

        digest = hashlib.sha256(shown.encode()).hexdigest()
        await self._replies.emit(
            ReplyUpdate(
                version=SCOPED_REPLY_WIRE_VERSION,
                event="reply.update",
                target=ReplyTarget(
                    kind=_SLACK_KIND,
                    address=work.channel,
                    conversation_id=root_ts,
                    reply_ref=ts,
                ),
                delivery_id=delivery_id_for(work.work_item_id, f"public/{key}/{digest}"),
                message=OutboundMessage(version=MESSAGE_VERSION, text=shown),
                message_mode="replace",
            ),
            route=TargetRoute(adapter=work.channel_identity, factory_public=True),
            best_effort_unreachable=False,
        )

    async def _deliver_grant(self, work: FactoryGrantNotice) -> bool:
        if not work.channel_identity:
            await self._store.fail_grant_notice(work, error=GRANT_NOTICE_NO_RECIPIENT)
            logger.info(GRANT_NOTICE_NO_RECIPIENT)
            return False
        # The title read is the only await before the link is resolved. A
        # revoke during that read must not be posted to the earlier user.
        payload = dict(work.payload)
        title = await self._store.grant_notice_title(work)
        if title:
            payload["title"] = title
        elif not payload.get("title") and work.attempts < _GRANT_TITLE_WAITS:
            await self._store.retry_grant_notice(
                work, error=GRANT_NOTICE_TITLE_PENDING, permanent=False
            )
            logger.info(GRANT_NOTICE_TITLE_PENDING)
            return False
        recipient = await self._store.resolve_grant_recipient(work)
        if not recipient:
            await self._store.fail_grant_notice(work, error=GRANT_NOTICE_NO_RECIPIENT)
            logger.info(GRANT_NOTICE_NO_RECIPIENT)
            return False
        text_value, links = render_grant_notice(payload)
        try:
            ref = await self._emit(
                text_value=text_value,
                delivery_id=grant_notice_delivery_id(work.principal_id, work.generation),
                channel=recipient,
                identity=work.channel_identity,
                conversation_id=None,
                links=links,
            )
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001 - broad catch kept at a failure boundary
            permanent = isinstance(exc, _PERMANENT_ERRORS)
            await self._store.retry_grant_notice(
                work, error=f"{type(exc).__name__}: {str(exc)[:1000]}", permanent=permanent
            )
            logger.warning(
                "factory Slack grant notice %s refused (%s); %s",
                work.post_id,
                type(exc).__name__,
                "failed permanently" if permanent else "retrying after backoff",
            )
            return False
        await self._store.mark_grant_posted(work, ref)
        logger.info("factory Slack grant notice %s posted", work.post_id)
        return True

    async def _deliver_refusal(self, work: FactorySlackRefusal) -> bool:
        try:
            ref = await self._emit(
                text_value="A factory request was refused."
                if self._store.public_role
                else render_refusal(work.payload),
                public=self._store.public_role,
                delivery_id=refusal_delivery_id(work.notice_id),
                channel=work.channel,
                identity=work.channel_identity,
                conversation_id=None,
                plan_url=(
                    str(work.payload["plan_url"])
                    if work.payload.get("plan_url")
                    and work.payload.get("reason")
                    in {"personal_owner_required", "enrollment_inactive"}
                    else None
                ),
            )
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001 - broad catch kept at a failure boundary
            permanent = isinstance(exc, _PERMANENT_ERRORS)
            await self._store.retry_refusal(
                work,
                error=reply_error_response(exc)[1]
                if self._store.public_role
                else f"{type(exc).__name__}: {str(exc)[:1000]}",
                permanent=permanent,
            )
            logger.warning(
                "factory Slack refusal %s refused (%s); %s",
                work.notice_id,
                type(exc).__name__,
                "failed permanently" if permanent else "retrying after backoff",
            )
            return False
        await self._store.mark_refusal_posted(work, ref)
        logger.info("factory Slack refusal %s posted", work.notice_id)
        return True

    async def _edit_card(self, card: FactorySlackCard, connection: AsyncConnection) -> bool:
        """Render one leased card and send it when due; True when an edit went out."""

        try:
            rendered = await self._store.render(card)
        except BaseException:
            await self._store.release_card(connection, card)
            raise
        if rendered is None:
            await self._store.release_card(connection, card)
            return False
        render, now = rendered
        if not self._store.render_due(card, render, now):
            # An ended run whose card already shows its last render is settled.
            await self._store.release_card(
                connection,
                card,
                settled_at=now if render.final and render.digest == card.digest else None,
            )
            return False
        if not await self._store.owns_card(connection, card):
            await self._store.release_card(connection, card)
            return False
        try:
            await self._replies.emit(
                ReplyUpdate(
                    version=SCOPED_REPLY_WIRE_VERSION,
                    event="reply.update",
                    target=ReplyTarget(
                        kind=_SLACK_KIND,
                        address=card.channel,
                        conversation_id=card.root_ts,
                        reply_ref=card.card_ts,
                    ),
                    delivery_id=(
                        delivery_id_for(
                            card.work_item_id, f"public/card/{card.edited_at}/{render.digest}"
                        )
                        if self._store.public_role
                        else None
                    ),
                    message=render.message,
                    message_mode="replace",
                ),
                route=TargetRoute(
                    adapter=card.channel_identity, factory_public=self._store.public_role
                ),
                best_effort_unreachable=False,
            )
        except asyncio.CancelledError:
            await self._store.release_card(connection, card)
            raise
        except Exception as exc:  # noqa: BLE001 - broad catch kept at a failure boundary
            await self._store.release_card(connection, card, retry=True)
            logger.warning(
                "factory Slack card for work item %s refused (%s); retrying after backoff",
                card.work_item_id,
                reply_error_response(exc)[1] if self._store.public_role else type(exc).__name__,
            )
            return False
        await self._store.ack_card(connection, card, render, now)
        logger.info(
            "factory Slack card for work item %s edited (%s)", card.work_item_id, render.state
        )
        return True

    async def edit_cards(self) -> int:
        """Send every due card edit, up to ``batch_limit``; returns edits sent."""

        seen: list[uuid.UUID] = []
        edited = 0
        for _ in range(self._batch_limit):
            async with self._store.claim_card(seen) as leased:
                if leased is None:
                    break
                card, connection = leased
                seen.append(card.work_item_id)
                async with asyncio.timeout(_CARD_SEND_TIMEOUT):
                    if await self._edit_card(card, connection):
                        edited += 1
        return edited

    async def deliver_once(self) -> bool:
        """Attempt one due post; False when nothing is due."""

        if await self._deliver() is not None:
            return True
        return self._public_loop is not None and await self._public_loop.deliver_once()

    async def run_pass(self) -> int:
        """Materialize, attempt up to ``batch_limit`` posts, then edit due cards.

        Returns posts delivered plus card edits sent.
        """

        await self._store.materialize()
        delivered = 0
        for _ in range(self._batch_limit):
            outcome = await self._deliver()
            if outcome is None:
                break
            if outcome:
                delivered += 1
        delivered += await self.edit_cards()
        if self._public_loop is not None:
            delivered += await self._public_loop.run_pass()
        return delivered

    async def run_forever(self, shutdown: asyncio.Event) -> None:
        """Run a pass each interval until ``shutdown`` is set, and the later edits beside it.

        A title or a question's text is not owed, so the passes ending ends a
        check in flight.
        """

        beside = [
            asyncio.create_task(self._repeat(self.edit_roots, "root pass", shutdown)),
            asyncio.create_task(self._repeat(self.show_questions, "question pass", shutdown)),
        ]
        try:
            await self._repeat(self.run_pass, "pass", shutdown)
        finally:
            for task in beside:
                task.cancel()
            await asyncio.gather(*beside, return_exceptions=True)

    async def _repeat(
        self, step: Callable[[], Awaitable[int]], name: str, shutdown: asyncio.Event
    ) -> None:
        """Run ``step`` each interval until ``shutdown`` is set; a failure ends only that turn."""

        while not shutdown.is_set():
            try:
                await step()
            except asyncio.CancelledError:
                raise
            except Exception:  # noqa: BLE001 - broad catch kept at a failure boundary
                logger.exception("factory Slack progress %s failed", name)
            try:
                await asyncio.wait_for(shutdown.wait(), timeout=self._interval)
            except TimeoutError:
                pass


__all__ = [
    "FactoryGrantNotice",
    "FactorySlackCard",
    "FactorySlackProgressError",
    "FactorySlackProgressLoop",
    "FactorySlackRefusal",
    "FactorySlackWork",
    "GRANT_NOTICE_BUTTON",
    "GRANT_NOTICE_NO_RECIPIENT",
    "GRANT_NOTICE_TITLE_PENDING",
    "PostgresFactorySlackStore",
    "PublicQuestions",
    "delivery_id_for",
    "grant_notice_delivery_id",
    "reconnect_url_for",
    "refusal_delivery_id",
    "render_grant_notice",
    "render_post",
    "render_refusal",
]
