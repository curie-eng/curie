"""Factory run steering and kickoff from Slack (#5414, #5380).

The kernel asks ``FactorySteeringClient.steer`` about every turn right after
its identity preparation, before the cron branch and before any binding,
shimmer or sandbox claim. The answer is None for every turn that is neither a
Slack turn in a factory run's Slack root nor a factory kickoff, and the
ordinary path then runs unchanged.

A Slack turn's root is mapped when ``factory_slack_threads`` names it, read
here by direct SQL like ``binding.py``. The same read says whether this exact
delivery's kickoff request (``kickoff_request_id``) already exists on the
mapped WorkItem, so one turn is handled in this order:

1. A mapped root whose kickoff request is this delivery's: a redelivered
   kickoff whose admission committed. It replays through kickoff and never
   steers (the steer route would refuse it: the new run has no pull request).
2. Any other mapped root: steering, unchanged. A mapped turn never enters
   ordinary chat. It is refused here with ``steering_evidence_missing`` when
   it carries an HTTP identity context, is a block action, or has no stored
   version 1 thread receipt that matches it (``curie_internal.slack_mention_receipt``,
   written by the native Socket Mode lane before the dedupe claim). A worker
   with no internal worker token refuses it first, with ``steering_unconfigured``
   and no API call. Otherwise the API decides at ``POST
   /v1/internal/factory-slack/steer`` and its outcome is the reply.
3. An unmapped root is a kickoff candidate only when it is not a block
   action, its channel is a public or private channel (``C`` or ``G``; a
   direct message stays ordinary), its queued text holds an issue-shaped link
   (``curie_internal.issue_links``), and the receiving Slack binding's agent
   also holds a ``github`` surface. Anything else is None. A worker with no
   internal worker token returns None for a candidate too: whether the
   installation runs the factory is the API's decision, so ordinary chat runs
   as before. A candidate whose link appears only in quoted thread context,
   not in its receipt's body, is None as well.

A kickoff asks ``POST /v1/internal/factory-slack/kickoff``. It is refused
locally with ``kickoff_evidence_missing`` when it carries an HTTP identity
context or has no stored receipt (version 1 or a version 2 declared driver)
that matches it, with ``kickoff_budget_expired`` when the delivery's budget is
spent, and, for a replay only, with ``kickoff_unconfigured`` when this worker
has no token. The API answer ``not_factory`` (the factory is off, or no
configured GitHub tracker serves the link's repository for this agent) makes
an unmapped candidate None: the intent marker this attempt recorded is
cleared first, so a later failure of the ordinary turn still gets the
generic notice. An ``admitted`` answer, fresh or replayed, posts no reply:
the request carries the turn's placeholder ts (``placeholder_ts``, None when
the dispatcher posted none), the API stores it as the run's card, and the
progress lane renders the card into that placeholder or, with none, posts it
as the first reply (#5715). Every other answer is the reply in the thread.

The client is always built when the worker has its database engine, so no
switch lets a mapped root fall through to ordinary chat. A transport failure,
a 404, a 5xx or a malformed answer raises ``SteeringUnavailable``: the delivery
stays pending under the existing lease and delivery cap, so an outage fails
closed and is bounded.

The kernel passes the delivery's remaining budget. A decision whose budget is
at or below the kernel's minimum attempt budget is refused before any API
call; any other budget bounds the API call, and a call that outlives it raises
``SteeringUnavailable`` (admission is idempotent by its deterministic request
id, so a later delivery admits at most once).
"""

from __future__ import annotations

import asyncio
import logging
import re
import uuid
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, replace
from typing import Any, Final

import httpx
from aci_protocol import QueuedTurn, ReplyHandle, TurnSource
from aci_protocol.turn import route_identity
from channel_protocol import (
    MESSAGE_VERSION,
    SCOPED_REPLY_WIRE_VERSION,
    MessageLink,
    OutboundMessage,
    ReplyPost,
    ReplyTarget,
    ReplyUpdate,
)
from curie_internal.factory_cause import PERSONAL_RESUME_RUNTIME_LIVE
from curie_internal.issue_links import find_issue_links
from curie_internal.slack_mention_receipt import (
    FACTORY_VOICE_TURN,
    MalformedMentionReceiptError,
    SlackMentionReceipt,
    kickoff_request_id,
    read_receipt,
)
from redis.asyncio import Redis as AsyncRedis
from redis.exceptions import RedisError
from sqlalchemy import text
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncEngine

from . import factory_slack_marks as marks
from .binding import binding_adapter_for_handle
from .factory_slack_marks import marked
from .kernel import constants as kernel_constants
from .kernel.identity import CURRENT as HTTP_TURN_CARRY
from .reply_sink import ReplySink, TargetRoute

logger = logging.getLogger(__name__)

_SAFE_SCHEMA = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
STEER_PATH: Final = "/v1/internal/factory-slack/steer"
KICKOFF_PATH: Final = "/v1/internal/factory-slack/kickoff"
EVIDENCE_MISSING: Final = "steering_evidence_missing"
UNCONFIGURED: Final = "steering_unconfigured"
BUDGET_EXPIRED: Final = "steering_budget_expired"
KICKOFF_EVIDENCE_MISSING: Final = "kickoff_evidence_missing"
KICKOFF_UNCONFIGURED: Final = "kickoff_unconfigured"
KICKOFF_BUDGET_EXPIRED: Final = "kickoff_budget_expired"
NOT_MAPPED: Final = "not_mapped"
NOT_FACTORY: Final = "not_factory"
ADMITTED: Final = "admitted"
# The dispatcher's block action delivery ids start with this
# (``handlers.process_action``); a click is never steering or kickoff evidence.
_ACTION_EVENT_PREFIX: Final = "action-"
_SLACK_KIND: Final = "slack"
# A public or private channel id. Direct messages (``D``) never kick off.
_KICKOFF_CHANNEL: Final = re.compile(r"^[CG][A-Z0-9]+$")
_TEXT_MAX: Final = 300
# Ways a database read can fail before or inside the driver: a refused or
# timed out connection can escape the driver unwrapped.
_READ_ERRORS: Final = (SQLAlchemyError, OSError, TimeoutError)

_HEADLINES: Final = {
    ADMITTED: "Thank you. The change you asked for is queued for this pull request.",
    "queued": "Thank you. Your message is saved, and the run will use it in its next part.",
    "applied": "The run is now using your message.",
    "source_changed": (
        "The original message changed, so it wasn't used. Please send it again as a new message."
    ),
    "target_mismatch": (
        "This message belongs to a different run, so it wasn't used. Please send it in that "
        "run's thread."
    ),
    "guidance_queue_full": (
        "This run already has eight messages waiting, so this one wasn't used. Please send it "
        "again a little later."
    ),
    "guidance_expired": (
        "This message expired before the run could use it. Please send it again if it's still "
        "needed."
    ),
    "invalid_text": (
        "This message had no text to use. Please mention this app again and write what you'd "
        "like in the same message."
    ),
    EVIDENCE_MISSING: (
        "This message can't be used for this run. Please send it again as a new message in this "
        "thread."
    ),
    UNCONFIGURED: (
        "This server isn't set up to take messages for a run. Please comment on the pull request, "
        "or ask your Curie administrator for help."
    ),
    BUDGET_EXPIRED: (
        "This message couldn't be confirmed in time. Please check this thread for a new revision "
        "before you send it again."
    ),
    # Answered only when the API disagrees with this worker's mapped read,
    # which is refused here as steering_evidence_missing instead.
    NOT_MAPPED: "This thread doesn't belong to a run. Please send the message in the run's thread.",
    "receipt_mismatch": (
        "This message can't be used for this run. Please send it again as a new message in this "
        "thread."
    ),
    "sender_unverified": (
        "Your Slack account couldn't be verified for this workspace. Please ask your Curie "
        "administrator for help."
    ),
    "code_host_identity_missing": (
        "Your Slack account isn't linked to an account on this repository's code host. Please "
        "comment on the pull request, or ask your Curie administrator to link it."
    ),
    "code_host_identity_ambiguous": (
        "Your Slack account is linked to more than one code host account. Please comment on the "
        "pull request, or ask your Curie administrator for help."
    ),
    "code_host_identity_unsupported": (
        "This repository's code host doesn't support linked accounts. Please comment on the pull "
        "request."
    ),
    "code_host_mismatch": (
        "This pull request is on a code host that isn't set up here. Please ask your Curie "
        "administrator for help."
    ),
    "repository_mismatch": (
        "This pull request's repository changed, so this message wasn't used. Please comment on "
        "the pull request."
    ),
    "not_authorized": (
        "You don't have write access to this repository. Please ask someone who does to send this "
        "message."
    ),
    "authority_changed": (
        "Your access changed while this message was being checked, so it wasn't used. Please check "
        "your access, then send it again."
    ),
    "work_item_cancelled": (
        "This run was canceled, so this message wasn't used. Please add the factory label again "
        "if the work should continue."
    ),
    "lineage_closed": (
        "This run's pull request is closed, so this message wasn't used. Please open a new ticket "
        "if more work is needed."
    ),
    "no_pull_request": (
        "This run has no pull request yet, so there's nothing to change. Please try again when "
        "the pull request is ready."
    ),
    "pull_request_not_open": (
        "This run's pull request isn't open, so this message wasn't used. Please open a new "
        "ticket if more work is needed."
    ),
    "pull_request_branch_mismatch": (
        "This run's pull request now uses another branch, so this message wasn't used. Please "
        "make the change on the pull request."
    ),
    "objective_too_large": (
        "This message is too long to use. Please send a shorter one, or write it in a comment on "
        "the pull request."
    ),
    "admission_refused": (
        "This message couldn't start a revision. Please see the pull request for its current state."
    ),
    # A decision reply (ADR 0299); ``render_decision_reply`` names the reference.
    "decision_applied": "The decision was recorded. The run continues.",
    "decision_already_decided": "This decision was already decided. Nothing changed.",
    "decision_stale": "This decision is out of date, so nothing changed.",
    "decision_not_eligible": "You cannot make this decision for this run. Nothing changed.",
    "decision_unavailable": (
        "This decision could not be checked right now. It is still waiting; please reply again "
        "later."
    ),
    "decision_not_found": "No such decision is waiting in this run's thread. Nothing changed.",
    # A reply to the run's questions (ADR 0304); ``render_answer_reply`` says more.
    "answer_received": "Thank you for your answer. The work is starting again.",
    "answer_refused": "This answer couldn't be used here.",
    # A request to start a stopped run again; ``render_restart_reply`` says more.
    "restart_started": (
        "The work is starting again from the beginning. This is a new run, so it has its own cost."
    ),
    "restart_refused": "This run couldn't be restarted here.",
}
# What each headline starts with; every other one says that the message wasn't used.
_HEADLINE_MARKS: Final = {
    ADMITTED: marks.FIXING,
    "queued": marks.WORKING,
    "applied": marks.FIXING,
    "code_host_identity_missing": marks.LINK_ACCOUNT,
    "decision_applied": marks.DECISION_RECORDED,
    "decision_already_decided": marks.NOTHING_TO_DO,
    "answer_received": marks.STARTED,
    "restart_started": marks.STARTED,
}


def _headline_mark(outcome: str) -> str:
    return _HEADLINE_MARKS.get(outcome, marks.NOT_USED)


_FALLBACK_HEADLINE: Final = (
    "This message couldn't start a revision. Please see the pull request for its current state."
)
# Every refusal can follow an earlier attempt of the same delivery whose
# admission committed with its answer lost (plan R1-1), so no refusal ever says
# nothing was queued: it names this attempt's refusal and leaves the earlier
# outcome to the run thread.
_EARLIER_ATTEMPTS: Final = "If this message did start a revision, you'll see it in this thread."

# An admitted kickoff has no text: its reply is the run's progress card.
_KICKOFF_HEADLINES: Final = {
    KICKOFF_EVIDENCE_MISSING: (
        "This message can't start a run. Please send it again as a new message."
    ),
    KICKOFF_UNCONFIGURED: (
        "This server isn't set up to start runs from Slack. Please add the factory label to the "
        "ticket, or ask your Curie administrator for help."
    ),
    KICKOFF_BUDGET_EXPIRED: (
        "This message couldn't be confirmed in time. Please check this thread for a run before "
        "you send it again."
    ),
    # Never shown for an unmapped root, which takes the ordinary path on this
    # answer; a replay that meets it is refused as kickoff_evidence_missing.
    NOT_FACTORY: (
        "Factory work isn't set up for this repository here. Please ask your Curie administrator "
        "for help."
    ),
    "receipt_mismatch": "This message can't start a run. Please send it again as a new message.",
    "test_driver_refused": (
        "This test driver isn't set up for this channel. Please ask your Curie administrator for "
        "help."
    ),
    "binding_missing": (
        "The app you mentioned isn't set up for this channel. Please ask your Curie administrator "
        "for help."
    ),
    "binding_ambiguous": (
        "The app you mentioned is set up more than once for this channel. Please ask your Curie "
        "administrator for help."
    ),
    "link_missing": (
        "This message has no link to an issue ticket. Please send it again with one link."
    ),
    "link_multiple": (
        "This message links more than one issue ticket. Please send one message for each ticket."
    ),
    "link_malformed": (
        "This link doesn't go to an issue ticket. Please check it and send it again."
    ),
    "link_host_unsupported": (
        "This ticket is on a code host that isn't set up here. Please ask your Curie administrator "
        "for help."
    ),
    "link_pull_request": (
        "This link goes to a pull request. Please send a link to an issue ticket instead."
    ),
    "sender_unverified": (
        "Your Slack account couldn't be verified for this workspace. Please ask your Curie "
        "administrator for help."
    ),
    "enrollment_inactive": (
        "Your personal plan isn't connected. Please connect it, then send this message again."
    ),
    "issue_inaccessible": (
        "This ticket can't be read from here. Please check the link and the app's access to the "
        "repository."
    ),
    "issue_closed": "This ticket is closed. Please reopen it first if the work should start.",
    "publication_exists": (
        "This ticket already has a factory pull request. Please continue there."
    ),
    "base_refused": (
        "No base branch could be chosen for this ticket. Please check the base branch label on "
        "the ticket."
    ),
    "thread_conflict": (
        "This ticket or this thread already belongs to another run. Please continue in that run's "
        "thread."
    ),
    "authority_changed": (
        "Your access changed while this message was being checked, so it wasn't used. Please check "
        "your access, then send it again."
    ),
    "admission_refused": (
        "This message couldn't start a run. Please see the ticket for its current state."
    ),
}
_KICKOFF_FALLBACK_HEADLINE: Final = (
    "This message couldn't start a run. Please see the ticket for its current state."
)
# As for steering: a refusal may follow an earlier attempt of this delivery
# whose answer was lost, so it never says no run started.
_KICKOFF_EARLIER_ATTEMPTS: Final = "If this message did start a run, you'll see it in this thread."


# What a person without account links reads, privately (ADR 0322). The API
# decides the state; an unknown one is an ordinary refusal.
_LINK_NOTICES: Final = {
    "offered": (
        f"{marks.LINK_ACCOUNT} "
        "Your Slack account is not linked to a GitHub account yet, so this message was not "
        "used.\nPlease select the button below, sign in with GitHub and confirm. Then send your "
        "message again in this thread. The link works once, for 10 minutes, and only for you: "
        "please do not share it."
    ),
    "recent": (
        f"{marks.LINK_ACCOUNT} "
        "Your Slack account is not linked to a GitHub account yet, so this message was not "
        "used.\nA private link was already created for you in the last few minutes. Please use it, "
        "or mention the app again in a few minutes to get a new one."
    ),
    "setup_needed": (
        f"{marks.LINK_ACCOUNT} "
        "Your Slack account is not linked to a GitHub account, so this message was not used.\n"
        "Linking accounts is not set up on this server yet. Please ask the operator to set "
        "{missing}."
    ),
}
# The private notice's own limit, so a slow Slack leaves time for the thread reply.
_LINK_NOTICE_S: Final = 10.0
_LINK_BUTTON: Final = "Link your accounts"
_LINK_THREAD_TEXT: Final = (
    f"{marks.LINK_ACCOUNT} "
    "This message was not used, because its sender's Slack account is not linked to a GitHub "
    "account. Please see the private message in this thread for the next step."
)
_LINK_UNDELIVERED_TEXT: Final = (
    f"{marks.LINK_ACCOUNT} "
    "This message was not used, because its sender's Slack account is not linked to a GitHub "
    "account. The private message with the next step could not be delivered. Please mention the "
    "app again in a few minutes."
)


UNCONFIRMED_TEXT: Final = (
    f"{marks.WORKING} "
    "This message isn't confirmed yet. Please don't send it again. If it starts a revision, "
    "you'll see it in this thread."
)
KICKOFF_UNCONFIRMED_TEXT: Final = (
    f"{marks.WORKING} "
    "This message isn't confirmed yet. Please don't send it again. If it starts a run, you'll "
    "see it in this thread."
)


class SteeringUnavailable(RuntimeError):
    """The steering or kickoff decision could not be read; the delivery must stay pending.

    Raised only where steering or kickoff may own the delivery, so its retry
    never invites a resend: a resend is a new delivery id, so a new request,
    and an earlier attempt of this delivery may already have admitted with its
    answer lost. ``pending_text`` is set once this attempt's request may have
    reached the API, and is told to the person; otherwise the thread keeps
    whatever it already shows.
    """

    def __init__(self, message: str, *, pending_text: str | None = None) -> None:
        super().__init__(message)
        self.pending_text = pending_text


@dataclass(frozen=True)
class SteeringReply:
    """What the kernel tells the person, and the decision it reports."""

    outcome: str
    text: str
    request_id: str | None = None
    pull_request_url: str | None = None
    delivered: bool = False
    # An admitted kickoff, fresh or replayed (#5715): the turn posts no reply
    # and leaves the placeholder alone, because the progress lane renders the
    # run's card into it (or posts the card first when there is none).
    progress_card: bool = False
    # The answer to a decision reply (ADR 0299), to a reply to the run's questions
    # (ADR 0304), to a restart request, or to a person without an account link
    # (ADR 0322). Its text carries nothing a public thread may not show, so it is
    # shown as it is.
    decision: bool = False

    @property
    def admitted(self) -> bool:
        """Whether the decision queued (or had already queued) the request."""
        return (
            self.outcome in {ADMITTED, "queued", "applied", ANSWER_RECEIVED, RESTART_STARTED}
            or self.delivered
        )


@dataclass(frozen=True)
class MappedRoot:
    """A factory run's Slack root, and whether this delivery's kickoff request is on it."""

    work_item_id: uuid.UUID
    kickoff_replay: bool
    destination_role: str


@dataclass(frozen=True)
class _Turn:
    """The Slack facts one decision reads, taken once from the queued turn."""

    qevent: QueuedTurn
    handle: ReplyHandle
    identity: str
    root_ts: str


def _plain(value: str) -> str:
    """A bounded value with Slack's three control characters escaped."""

    bounded = value if len(value) <= _TEXT_MAX else value[: _TEXT_MAX - 1] + "..."
    return bounded.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")


def _detail(outcome: str, reason: str | None) -> str:
    detail = f"Outcome: {_plain(outcome)}"
    if reason:
        detail += f" ({_plain(reason)})"
    return detail


def render_reply(
    outcome: str,
    *,
    reason: str | None = None,
    request_id: str | None = None,
    pull_request_url: str | None = None,
    replayed: bool = False,
) -> str:
    """The short plain steering reply for one outcome; it always names the outcome code."""

    mark = _headline_mark(outcome)
    headline = _HEADLINES.get(outcome, _FALLBACK_HEADLINE)
    if outcome == ADMITTED and replayed:
        mark = marks.NOTHING_TO_DO
        headline = "This change was already queued, so there's nothing more you need to do."
    elif outcome == "admission_refused" and reason == "runtime_live":
        mark = marks.WORKING
        headline = PERSONAL_RESUME_RUNTIME_LIVE
    elif outcome == "queued" and replayed:
        mark = marks.NOTHING_TO_DO
        headline = "This message was already saved, so there's nothing more you need to do."
    lines = [headline]
    if outcome == ADMITTED and pull_request_url:
        lines = [f"{headline.removesuffix('.')}:", _plain(pull_request_url)]
    if outcome in {"applied", "queued"} and request_id:
        try:
            lines.append(f"Execution: {uuid.UUID(request_id)}")
        except ValueError:
            pass
    if outcome not in {ADMITTED, "applied", "queued", BUDGET_EXPIRED}:
        lines.append(_EARLIER_ATTEMPTS)
    lines.append(_detail(outcome, reason))
    return marked(mark, "\n".join(lines))


# A decision reply's outcomes (ADR 0299). The API answers them before, and
# instead of, steering; the text names only the decision reference, which is
# public-safe, so the same text serves a public thread.
DECISION_OUTCOMES: Final = frozenset(
    {
        "decision_applied",
        "decision_already_decided",
        "decision_stale",
        "decision_not_eligible",
        "decision_unavailable",
        "decision_not_found",
    }
)
_DECISION_CLOSED: Final = frozenset({"not_governed", "work_item_cancelled"})


def render_decision_reply(
    outcome: str,
    *,
    reference: str | None,
    current: str | None = None,
    reason: str | None = None,
) -> str:
    """The plain reply to one decision answer; it always names the outcome code."""

    ref = _plain(reference) if reference else "this decision"
    if outcome == "decision_applied":
        headline = (
            f"Decision {ref} recorded: always allowed for this workflow. The run continues."
            if reason == "always"
            else f"Decision {ref} recorded: allowed once. The run continues."
        )
    elif outcome == "decision_already_decided":
        headline = f"Decision {ref} was already decided. Nothing changed."
    elif outcome == "decision_stale":
        latest = f" The current decision is {_plain(current)}." if current else ""
        headline = (
            f"Decision {ref} is out of date, so nothing changed.{latest} Please reply to that one."
        )
    elif outcome == "decision_not_eligible" and reason == "choice_not_offered":
        headline = (
            f"That choice isn't offered for decision {ref}. Please use one of the lines in the "
            "question."
        )
    elif outcome == "decision_not_eligible" and reason in _DECISION_CLOSED:
        headline = f"Decision {ref} can no longer be answered, so nothing changed."
    elif outcome == "decision_not_eligible":
        headline = (
            f"You can't make decision {ref} for this run. Please ask someone with write access to "
            "the repository to answer."
        )
    elif outcome == "decision_unavailable":
        headline = (
            f"Decision {ref} could not be checked right now. "
            "It is still waiting; please reply again later."
        )
    elif outcome == "decision_not_found":
        headline = f"No decision {ref} is waiting in this thread. Please check the reference."
    else:
        headline = _HEADLINES.get(outcome, _FALLBACK_HEADLINE)
    return marked(_headline_mark(outcome), "\n".join([headline, _detail(outcome, reason)]))


# A reply to the run's questions (ADR 0304 decision 3). The API answers it before,
# and instead of, steering.
ANSWER_RECEIVED: Final = "answer_received"
ANSWER_REFUSED: Final = "answer_refused"
ANSWER_OUTCOMES: Final = frozenset({ANSWER_RECEIVED, ANSWER_REFUSED})
_ANSWER_ON_TICKET: Final = "Please answer on the ticket"
_ANSWER_LINK_FIRST: Final = (
    "Please answer on the ticket, or ask your Curie administrator to link your GitHub account"
)
# Why a reply was not used as an answer, and what to do. Nothing started in any
# of them, and the questions still wait, except where the text says otherwise.
_ANSWER_REFUSALS: Final = {
    "sender_unverified": (
        "Your Slack account isn't linked in Curie, so this answer wasn't used.",
        _ANSWER_LINK_FIRST,
    ),
    "code_host_identity_missing": (
        "Your Slack account isn't linked to a GitHub account, so this answer wasn't used.",
        _ANSWER_LINK_FIRST,
    ),
    "code_host_identity_ambiguous": (
        "Your Slack account is linked to more than one GitHub account, so this answer wasn't used.",
        _ANSWER_ON_TICKET,
    ),
    "answer_not_authorized": (
        "This answer wasn't used, because your GitHub account doesn't have write access to the "
        "repository.",
        "Please ask someone with write access to answer here or on the ticket",
    ),
    "ticket_only": (
        "Questions on this ticket can't be answered in Slack.",
        _ANSWER_ON_TICKET,
    ),
    "empty": (
        "This message has no answer in it.",
        "Please mention this app again with your answer in the same message, or answer on the "
        "ticket",
    ),
    "too_long": (
        "This answer is too long to copy to the ticket, so it wasn't used.",
        _ANSWER_ON_TICKET,
    ),
    "not_copied": (
        # The code host can store the copy and still answer with an error.
        "It couldn't be confirmed that your answer was copied to the ticket, so the run hasn't "
        "started again.",
        "Please write your answer as a comment on the ticket, even if a copy of it is already "
        "there",
    ),
    "not_started": (
        "The answer is on the ticket, but the run couldn't start again.",
        "Please add a comment on the ticket to start it",
    ),
    "authority_changed": (
        "The answer is on the ticket, but your access or the ticket changed while it was being "
        "recorded, so the run hasn't started again.",
        "Please see the ticket, or ask someone with write access to answer there",
    ),
    "not_waiting": (
        "This run is no longer waiting for an answer, so nothing new was started.",
        "Please see the ticket for its current state",
    ),
    "ticket_closed": (
        "This ticket is closed, so an answer starts nothing.",
        "Please reopen it first if the work should continue",
    ),
    "trigger_label_absent": (
        "The factory label was removed from this ticket, so an answer starts nothing.",
        "Please add the label again if the work should continue",
    ),
}
_ANSWER_REFUSAL_DEFAULT: Final = (_HEADLINES[ANSWER_REFUSED], _ANSWER_ON_TICKET)


# The refusals of an answer or a restart that linking an account would solve.
_LINK_REASONS: Final = frozenset({"sender_unverified", "code_host_identity_missing"})


def _refusal_mark(reason: str | None) -> str:
    return marks.LINK_ACCOUNT if reason in _LINK_REASONS else marks.NOT_USED


def render_answer_reply(
    outcome: str, *, reason: str | None, replayed: bool, ticket_url: str | None
) -> str:
    """The notice for one reply to the run's questions, with nothing the person wrote.

    ``ticket_url`` is None in a public thread, whose notices carry no link
    (ADR 0291); its root message names the ticket.
    """

    if outcome == ANSWER_RECEIVED:
        if replayed:
            return marked(
                marks.NOTHING_TO_DO,
                "This answer was already received, so there's nothing more you need to do.",
            )
        return marked(_headline_mark(outcome), _HEADLINES[ANSWER_RECEIVED])
    state, ask = _ANSWER_REFUSALS.get(reason or "", _ANSWER_REFUSAL_DEFAULT)
    state = marked(_refusal_mark(reason), state)
    return f"{state}\n{ask}:\n{_plain(ticket_url)}" if ticket_url else f"{state}\n{ask}."


def render_unlinked_answer(*, told: bool, ticket_url: str | None) -> str:
    """The thread's notice for an answer whose sender was offered an account link.

    ``told`` is whether the private message with the next step reached them.
    ``ticket_url`` is as for `render_answer_reply`.
    """

    state = (
        f"{marks.LINK_ACCOUNT} "
        "Your Slack account isn't linked to a GitHub account, so this answer wasn't used. "
        "Nothing was copied to the ticket."
    )
    ask = (
        "Please see the private message in this thread for the next step, or answer on the ticket"
        if told
        else "The private message with the next step couldn't be delivered. Please mention this "
        "app again in a few minutes, or answer on the ticket"
    )
    return f"{state}\n{ask}:\n{_plain(ticket_url)}" if ticket_url else f"{state}\n{ask}."


# A request to start a stopped run again. The API answers it before, and instead of,
# an answer or steering.
RESTART_STARTED: Final = "restart_started"
RESTART_REFUSED: Final = "restart_refused"
RESTART_OUTCOMES: Final = frozenset({RESTART_STARTED, RESTART_REFUSED})
_RESTART_SEE_TICKET: Final = "Please see the ticket for its current state"
_RESTART_ON_TICKET: Final = (
    "Please remove the factory label from the ticket and add it back, or ask your Curie "
    "administrator to link your GitHub account"
)
_RESTART_AGAIN: Final = "Please send this message again if the run should start again."
# Why nothing was started, and what to do. An ask without a final period is about the
# ticket, so its link follows where the message may show one.
_RESTART_REFUSALS: Final = {
    "running": (
        "This run is still working, so nothing new was started.",
        "There's nothing you need to do right now.",
    ),
    "waiting": (
        "This run is already waiting to start, so nothing more was started.",
        "There's nothing more you need to do.",
    ),
    "waiting_for_answer": (
        "This run is waiting for an answer, so it wasn't restarted.",
        "Please answer the question on the ticket, or mention this app in a reply here with your "
        'answer. If your answer is "restart", please write a full sentence.',
    ),
    "waiting_for_decision": (
        "This run is waiting for a decision, so it wasn't restarted.",
        "Please reply to the decision in this thread or on the ticket.",
    ),
    "pull_request_open": (
        "This run has an open pull request, so it wasn't restarted from the beginning.",
        "To change the pull request, please mention this app in a reply and describe the change.",
    ),
    "pull_request_unlinked": (
        "An earlier pull request for this ticket is still open, so nothing was started.",
        "Please continue on that pull request, or open a new ticket if more work is needed.",
    ),
    "pull_request_closed": (
        "This run's pull request is closed, so nothing was started.",
        "Please open a new ticket if more work is needed.",
    ),
    "completed": (
        "This run is complete, so nothing was started.",
        "Please open a new ticket if more work is needed.",
    ),
    "before_stop": (
        "This message was written before the run stopped, so nothing was started.",
        _RESTART_AGAIN,
    ),
    "work_item_cancelled": (
        "This run was canceled, so nothing was started.",
        "Please add the factory label again if the work should continue",
    ),
    "ticket_closed": (
        "This ticket is closed, so nothing was started.",
        "Please reopen it first if the work should continue",
    ),
    "trigger_label_absent": (
        "The factory label was removed from this ticket, so nothing was started.",
        "Please add the label again if the work should continue",
    ),
    "label_conflict": (
        "This ticket has more than one factory label, so nothing was started.",
        "Please keep only the label that started this run, then send this message again.",
    ),
    "sender_unverified": (
        "Your Slack account isn't linked in Curie, so nothing was started.",
        _RESTART_ON_TICKET,
    ),
    "code_host_identity_missing": (
        "Your Slack account isn't linked to a GitHub account, so nothing was started.",
        _RESTART_ON_TICKET,
    ),
    "code_host_identity_ambiguous": (
        "Your Slack account is linked to more than one GitHub account, so nothing was started.",
        "Please ask your Curie administrator for help.",
    ),
    "answer_not_authorized": (
        "Your GitHub account doesn't have write access to the repository, so nothing was started.",
        "Please ask someone with write access to restart it.",
    ),
    "owner_mismatch": (
        "This run uses another person's Claude plan, so nothing was started.",
        "Please ask that person to restart it.",
    ),
    "enrollment_inactive": (
        "Your personal plan isn't connected, so nothing was started.",
        "Please connect it, then send this message again.",
    ),
    "runtime_live": (
        "The previous run is still stopping, so nothing was started yet.",
        "Please send this message again in a few minutes.",
    ),
    "authority_changed": (
        "Your access or the ticket changed while this message was being checked, so nothing was "
        "started.",
        _RESTART_AGAIN,
    ),
    "ticket_only": (
        "Runs for this ticket can't be restarted in Slack.",
        "Please remove the factory label from the ticket and add it back",
    ),
}


def render_restart_reply(
    outcome: str, *, reason: str | None, replayed: bool, ticket_url: str | None
) -> str:
    """The notice for one request to start a stopped run again.

    ``ticket_url`` is None in a public thread, as for `render_answer_reply`.
    """

    if outcome == RESTART_STARTED:
        if replayed:
            return marked(
                marks.NOTHING_TO_DO,
                "This message already restarted the run, so nothing more was started.",
            )
        return marked(_headline_mark(outcome), _HEADLINES[RESTART_STARTED])
    state, ask = _RESTART_REFUSALS.get(
        reason or "", (_HEADLINES[RESTART_REFUSED], _RESTART_SEE_TICKET)
    )
    # A run that works or is about to start needs nothing from the person.
    idle = reason in {"running", "waiting"}
    state = marked(marks.NOTHING_TO_DO if idle else _refusal_mark(reason), state)
    if ask.endswith("."):
        return f"{state}\n{ask}"
    return f"{state}\n{ask}:\n{_plain(ticket_url)}" if ticket_url else f"{state}\n{ask}."


def render_kickoff_reply(outcome: str, *, reason: str | None = None) -> str:
    """The short plain kickoff refusal for one outcome; it always names the outcome code.

    An admitted kickoff has no reply text: the run's progress card is its answer.
    """

    if outcome == ADMITTED:
        raise ValueError("an admitted kickoff is answered by its progress card, not a reply")
    headline = _KICKOFF_HEADLINES.get(outcome, _KICKOFF_FALLBACK_HEADLINE)
    lines = [headline]
    if outcome != KICKOFF_BUDGET_EXPIRED:
        lines.append(_KICKOFF_EARLIER_ATTEMPTS)
    lines.append(_detail(outcome, reason))
    return marked(marks.NOT_USED, "\n".join(lines))


def _refused(outcome: str = EVIDENCE_MISSING) -> SteeringReply:
    return SteeringReply(outcome=outcome, text=render_reply(outcome))


def _kickoff_refused(outcome: str = KICKOFF_EVIDENCE_MISSING) -> SteeringReply:
    return SteeringReply(outcome=outcome, text=render_kickoff_reply(outcome))


def _optional_text(body: dict[str, Any], key: str) -> str | None:
    value = body.get(key)
    if value is None:
        return None
    if not isinstance(value, str):
        raise SteeringUnavailable(f"factory Slack answer field {key} is not a string")
    return value


class FactorySteeringClient:
    """Answers whether a turn steers or starts a factory run, and with what reply."""

    def __init__(
        self,
        *,
        engine: AsyncEngine,
        schema: str,
        redis: AsyncRedis,
        api_base_url: str,
        worker_token: str | None,
        client: httpx.AsyncClient,
        intent_key: Callable[[str], str],
        replies: ReplySink,
    ) -> None:
        """``intent_key`` names the worker's steering-sent marker of a delivery
        (``WorkerConfig.steering_sent_key``), the key ``record_intent`` writes
        in ``redis``. A kickoff answered ``not_factory`` deletes it, so the
        ordinary turn that follows is not read as a possibly admitted one.
        """

        if not _SAFE_SCHEMA.fullmatch(schema):
            raise ValueError("factory steering database schema is invalid")
        self._engine = engine
        self._threads = f'"{schema}".factory_slack_mapped_roots'
        self._requests = f'"{schema}".execution_requests'
        self._channels = f'"{schema}".agent_channels'
        self._redis = redis
        base = api_base_url.rstrip("/")
        self._steer_url = base + STEER_PATH
        self._kickoff_url = base + KICKOFF_PATH
        # No token: a mapped root is still intercepted, then refused locally;
        # an unmapped kickoff candidate takes the ordinary path.
        self._headers = {"X-Curie-Worker-Token": worker_token} if worker_token else None
        self._client = client
        self._intent_key = intent_key
        self._replies = replies

    async def _mapping(
        self, identity: str, channel: str, root_ts: str, kickoff_request: uuid.UUID
    ) -> MappedRoot | None:
        """This Slack root's factory run, and whether ``kickoff_request`` is on it."""

        async with self._engine.connect() as connection:
            row = (
                await connection.execute(
                    text(
                        f"""
                        SELECT t.work_item_id, t.destination_role,
                               EXISTS (
                                   SELECT 1
                                     FROM {self._requests} r
                                    WHERE r.id = :request
                                      AND r.work_item_id = t.work_item_id
                               ) AS kickoff_replay
                          FROM {self._threads} t
                         WHERE t.channel_identity = :identity
                           AND t.channel = :channel
                           AND t.root_ts = :root_ts
                        """
                    ),
                    {
                        "identity": identity,
                        "channel": channel,
                        "root_ts": root_ts,
                        "request": kickoff_request,
                    },
                )
            ).first()
        if row is None:
            return None
        return MappedRoot(
            work_item_id=uuid.UUID(str(row.work_item_id)),
            kickoff_replay=bool(row.kickoff_replay),
            destination_role=str(row.destination_role),
        )

    async def _factory_agent(self, identity: str, channel: str) -> bool:
        """Whether an agent bound here as ``identity`` also holds a GitHub surface.

        The GitHub surface is the data fact that makes an agent serve a
        repository for the factory (ADR 0214 decision 1). The API decides which
        binding and repository the kickoff names; this only selects candidates.
        """

        async with self._engine.connect() as connection:
            found = (
                await connection.execute(
                    text(
                        f"""
                        SELECT EXISTS (
                            SELECT 1
                              FROM {self._channels} s
                             WHERE s.kind = 'slack'
                               AND s.address = :channel
                               AND CAST(s.adapter AS text) = :identity
                               AND EXISTS (
                                   SELECT 1
                                     FROM {self._channels} g
                                    WHERE g.agent_id = s.agent_id
                                      AND g.kind = 'github'
                               )
                        )
                        """
                    ),
                    {"identity": identity, "channel": channel},
                )
            ).scalar_one()
        return bool(found)

    async def steer(
        self,
        qevent: QueuedTurn,
        *,
        budget_s: float | None,
        record_intent: Callable[[], Awaitable[None]],
    ) -> SteeringReply | None:
        """None for an ordinary turn; otherwise the reply that settles it.

        ``budget_s`` is the delivery's remaining budget, None when unbounded.
        ``record_intent`` durably records, before the request is sent, that
        this delivery may have admitted; a request whose record fails is never
        sent.
        Raises ``SteeringUnavailable`` when the decision cannot be read, so the
        delivery stays pending rather than falling back to ordinary chat.
        """

        loop = asyncio.get_running_loop()
        deadline = None if budget_s is None else loop.time() + budget_s
        handle = qevent.reply_handle
        if qevent.source is not TurnSource.SLACK or handle is None or handle.kind != _SLACK_KIND:
            return None
        root_ts = qevent.conversation_id
        if not root_ts:
            return None
        try:
            identity = route_identity(_SLACK_KIND, binding_adapter_for_handle(handle))
        except ValueError:
            # An invalid selector is refused on the ordinary path by name.
            return None
        if identity is None:
            return None
        turn = _Turn(qevent, handle, identity, root_ts)
        request = kickoff_request_id(identity, qevent.event_id)
        try:
            mapping = await self._mapping(identity, handle.channel, root_ts, request)
        except _READ_ERRORS as exc:
            # Unknown, so possibly a mapped root: never ordinary chat.
            raise SteeringUnavailable("factory run mapping could not be read") from exc
        if mapping is None:
            return await self._unmapped(turn, deadline=deadline, record_intent=record_intent)
        if mapping.kickoff_replay:
            # This delivery's own kickoff admitted this run: replay it, never steer.
            return await self._kickoff(
                turn, mapped=True, deadline=deadline, record_intent=record_intent
            )
        try:
            answer = await self._steer(
                turn,
                deadline=deadline,
                record_intent=record_intent,
                public=mapping.destination_role == "public",
            )
        except SteeringUnavailable as exc:
            if mapping.destination_role == "public":
                raise SteeringUnavailable("factory public steering is unavailable") from exc
            raise
        from .factory_slack_voice import VoiceSteeringReply

        if mapping.destination_role != "public" or isinstance(answer, VoiceSteeringReply):
            return answer
        await self._public_ack(turn, answer, deadline)
        return replace(answer, text="", progress_card=True, delivered=True)

    async def _public_ack(
        self,
        turn: _Turn,
        answer: SteeringReply,
        deadline: float | None,
    ) -> None:
        if answer.outcome in {"queued", "applied"}:
            if not turn.handle.placeholder:
                return
            status = "received"
            body = marked(marks.WORKING, "Received.")
        elif answer.decision:
            # The API's own answer (a decision, an answer, a missing account
            # link): its text is public-safe.
            status = answer.outcome
            body = answer.text
        else:
            status = answer.outcome if answer.outcome in _HEADLINES else "admission_refused"
            body = marked(_headline_mark(status), f"{_HEADLINES[status]}\nOutcome: {status}")
        delivery = str(
            uuid.uuid5(
                uuid.NAMESPACE_URL,
                f"factory-public-decision:{status}:{turn.identity}:{turn.qevent.event_id}",
            )
        )
        message = OutboundMessage(version=MESSAGE_VERSION, text=body)
        target = ReplyTarget(
            kind=_SLACK_KIND,
            address=turn.handle.channel,
            conversation_id=turn.root_ts,
            reply_ref=turn.handle.placeholder,
        )
        event: ReplyPost | ReplyUpdate
        if turn.handle.placeholder:
            event = ReplyUpdate(
                version=SCOPED_REPLY_WIRE_VERSION,
                event="reply.update",
                target=target,
                message_mode="replace",
                message=message,
                delivery_id=delivery,
            )
        else:
            event = ReplyPost(
                version="1.1",
                event="reply.post",
                target=target,
                message=message,
                delivery_id=delivery,
                requested_by="",
            )
        try:
            async with asyncio.timeout_at(deadline):
                await self._replies.emit(
                    event,
                    route=TargetRoute(adapter=turn.identity, factory_public=True),
                    best_effort_unreachable=False,
                )
        except Exception as exc:
            raise SteeringUnavailable("factory public acknowledgement is unavailable") from exc

    async def _private_post(
        self,
        turn: _Turn,
        receipt: SlackMentionReceipt,
        message: OutboundMessage,
        deadline: float | None,
    ) -> str | None:
        """Show ``message`` in the thread to the receipt's verified sender alone."""

        async with asyncio.timeout_at(deadline):
            ack = await self._replies.emit(
                ReplyPost(
                    version=SCOPED_REPLY_WIRE_VERSION,
                    event="reply.post",
                    target=ReplyTarget(
                        kind=_SLACK_KIND,
                        address=turn.handle.channel,
                        conversation_id=turn.root_ts,
                        reply_ref=None,
                    ),
                    audience_user=receipt.user_id,
                    message=message,
                    requested_by="",
                    delivery_id=str(
                        uuid.uuid5(uuid.NAMESPACE_URL, f"curie-connect:{turn.qevent.event_id}")
                    ),
                ),
                route=TargetRoute(adapter=turn.identity),
                best_effort_unreachable=False,
            )
        return ack.ref

    async def _account_link_notice(
        self,
        turn: _Turn,
        receipt: SlackMentionReceipt,
        link: dict[str, Any],
        deadline: float | None,
    ) -> bool:
        """Tell the sender privately how to link; False when Slack did not take it.

        The refusal is already final, so a failed notice is not retried: a retry
        would find the link just issued and could not send it again.
        """

        url = link.get("url")
        missing = link.get("missing")
        names = [str(name) for name in missing] if isinstance(missing, list) else []
        message = OutboundMessage(
            version=MESSAGE_VERSION,
            text=_LINK_NOTICES[link["state"]].format(missing=_plain(", ".join(names))),
            links=[MessageLink(label=_LINK_BUTTON, url=url)] if isinstance(url, str) else [],
        )
        try:
            async with asyncio.timeout(_LINK_NOTICE_S):
                await self._private_post(turn, receipt, message, deadline)
        except Exception as exc:  # noqa: BLE001 - the thread reply says it was not delivered
            logger.warning(
                "factory account link notice %s not delivered: %s",
                turn.qevent.event_id,
                type(exc).__name__,
            )
            return False
        return True

    async def _steer(
        self,
        turn: _Turn,
        *,
        deadline: float | None,
        record_intent: Callable[[], Awaitable[None]],
        public: bool = False,
    ) -> SteeringReply:
        """A turn in a mapped root that is not its own kickoff's replay."""

        qevent = turn.qevent
        refusal = self._precheck(qevent, deadline, BUDGET_EXPIRED, UNCONFIGURED)
        if refusal is not None:
            return _refused(refusal)
        # Mapped: this turn never enters ordinary chat. Native Socket Mode
        # evidence is the only evidence; an HTTP selected turn is refused
        # before any local link is consulted (plan R1.3).
        if _http_selected():
            logger.info("factory steering refused %s: HTTP identity carry", qevent.event_id)
            return _refused()
        if qevent.event_id.startswith(_ACTION_EVENT_PREFIX):
            logger.info("factory steering refused %s: block action", qevent.event_id)
            return _refused()
        try:
            receipt = await read_receipt(self._redis, qevent.event_id)
        except MalformedMentionReceiptError:
            logger.warning("factory steering refused %s: malformed receipt", qevent.event_id)
            return _refused()
        except RedisError as exc:
            raise SteeringUnavailable("mention receipt could not be read") from exc
        from .factory_slack_voice import decide_voice_receipt, matches_voice_receipt, voice_refused

        if matches_voice_receipt(receipt, turn):
            if qevent.text != FACTORY_VOICE_TURN or qevent.attachments:
                return voice_refused("invalid_source")
            return await decide_voice_receipt(
                self, turn, receipt, deadline=deadline, record_intent=record_intent
            )
        if receipt is None or not self._matches(receipt, turn):
            logger.info("factory steering refused %s: no matching receipt", qevent.event_id)
            return _refused()

        body = await self._decide(
            turn,
            receipt,
            url=self._steer_url,
            deadline=deadline,
            record_intent=record_intent,
            pending_text=UNCONFIRMED_TEXT,
        )
        outcome, reason, request_id, replayed = _decision(body, UNCONFIRMED_TEXT)
        link = body.get("account_link")
        if isinstance(link, dict) and link.get("state") in _LINK_NOTICES:
            logger.info(
                "factory steering %s outcome=%s account_link=%s",
                qevent.event_id,
                outcome,
                link["state"],
            )
            told = await self._account_link_notice(turn, receipt, link, deadline)
            if outcome == ANSWER_REFUSED:
                url = None if public else body.get("ticket_url")
                thread_text = render_unlinked_answer(
                    told=told, ticket_url=url if isinstance(url, str) else None
                )
            else:
                thread_text = _LINK_THREAD_TEXT if told else _LINK_UNDELIVERED_TEXT
                thread_text += f"\n{_detail(outcome, None)}"
            return SteeringReply(outcome=outcome, text=thread_text, decision=True)
        if outcome != NOT_MAPPED and (
            outcome in DECISION_OUTCOMES or body.get("decision_reference") is not None
        ):
            # A decision reply: the API answered it instead of steering.
            logger.info("factory decision reply %s outcome=%s", qevent.event_id, outcome)
            try:
                reference = _optional_text(body, "decision_reference")
                current = _optional_text(body, "current_decision_reference")
            except SteeringUnavailable as exc:
                raise SteeringUnavailable(str(exc), pending_text=UNCONFIRMED_TEXT) from exc
            return SteeringReply(
                outcome=outcome,
                text=render_decision_reply(
                    outcome, reference=reference, current=current, reason=reason
                ),
                decision=True,
            )
        if outcome in ANSWER_OUTCOMES or outcome in RESTART_OUTCOMES:
            # A reply to the run's questions or a restart request: answered instead of steering.
            logger.info(
                "factory thread reply %s outcome=%s reason=%s", qevent.event_id, outcome, reason
            )
            render = render_answer_reply if outcome in ANSWER_OUTCOMES else render_restart_reply
            try:
                ticket_url = None if public else _optional_text(body, "ticket_url")
            except SteeringUnavailable as exc:
                raise SteeringUnavailable(str(exc), pending_text=UNCONFIRMED_TEXT) from exc
            return SteeringReply(
                outcome=outcome,
                text=render(outcome, reason=reason, replayed=replayed, ticket_url=ticket_url),
                decision=True,
            )
        url = None
        if outcome == ADMITTED and not public:
            url = _optional_text(body, "pull_request_url")
        if outcome == NOT_MAPPED:
            # The local read said mapped. A disagreement is never ordinary chat.
            logger.warning("factory steering %s: API reports an unmapped root", qevent.event_id)
            return _refused()
        logger.info("factory steering %s outcome=%s", qevent.event_id, outcome)
        return SteeringReply(
            outcome=outcome,
            text=render_reply(
                outcome,
                reason=reason,
                request_id=request_id,
                pull_request_url=url,
                replayed=replayed,
            ),
            request_id=request_id,
            pull_request_url=url,
        )

    async def _unmapped(
        self,
        turn: _Turn,
        *,
        deadline: float | None,
        record_intent: Callable[[], Awaitable[None]],
    ) -> SteeringReply | None:
        """A turn in an unmapped root: None unless it is a kickoff candidate."""

        qevent = turn.qevent
        if qevent.event_id.startswith(_ACTION_EVENT_PREFIX):
            return None
        if not _KICKOFF_CHANNEL.fullmatch(turn.handle.channel):
            return None
        if not find_issue_links(qevent.text):
            return None
        try:
            factory = await self._factory_agent(turn.identity, turn.handle.channel)
        except _READ_ERRORS as exc:
            # Unknown, so possibly a kickoff: never ordinary chat.
            raise SteeringUnavailable("factory agent binding could not be read") from exc
        if not factory:
            return None
        if self._headers is None:
            # Only the API knows whether this installation runs the factory,
            # so a worker that cannot ask leaves the turn to ordinary chat.
            logger.info("factory kickoff skipped %s: no internal worker token", qevent.event_id)
            return None
        return await self._kickoff(
            turn, mapped=False, deadline=deadline, record_intent=record_intent
        )

    async def _kickoff(
        self,
        turn: _Turn,
        *,
        mapped: bool,
        deadline: float | None,
        record_intent: Callable[[], Awaitable[None]],
    ) -> SteeringReply | None:
        """Ask the kickoff route; ``mapped`` is a replay of this delivery's own kickoff."""

        qevent = turn.qevent
        if mapped:
            refusal = self._precheck(qevent, deadline, KICKOFF_BUDGET_EXPIRED, KICKOFF_UNCONFIGURED)
            if refusal is not None:
                return _kickoff_refused(refusal)
        if _http_selected():
            logger.info("factory kickoff refused %s: HTTP identity carry", qevent.event_id)
            return _kickoff_refused()
        try:
            receipt = await read_receipt(self._redis, qevent.event_id)
        except MalformedMentionReceiptError:
            logger.warning("factory kickoff refused %s: malformed receipt", qevent.event_id)
            return _kickoff_refused()
        except RedisError as exc:
            raise SteeringUnavailable("mention receipt could not be read") from exc
        if receipt is None or not self._kickoff_matches(receipt, turn):
            logger.info("factory kickoff refused %s: no matching receipt", qevent.event_id)
            return _kickoff_refused()
        if not mapped:
            if not find_issue_links(receipt.body):
                # The link came only from quoted thread context.
                return None
            refusal = self._precheck(qevent, deadline, KICKOFF_BUDGET_EXPIRED, None)
            if refusal is not None:
                return _kickoff_refused(refusal)

        body = await self._decide(
            turn,
            receipt,
            url=self._kickoff_url,
            deadline=deadline,
            record_intent=record_intent,
            pending_text=KICKOFF_UNCONFIRMED_TEXT,
            # Only the kickoff route takes the placeholder (the steer route's
            # input forbids extra fields); None when the dispatcher posted none.
            extra={"placeholder_ts": turn.handle.placeholder},
        )
        outcome, reason, request_id, _replayed = _decision(body, KICKOFF_UNCONFIRMED_TEXT)
        if outcome == NOT_FACTORY:
            if mapped:
                # This delivery's kickoff request is on this run, so it did
                # admit: a disagreement is never ordinary chat, and the
                # intent stays recorded.
                logger.warning("factory kickoff %s: API reports no factory", qevent.event_id)
                return _kickoff_refused()
            # Nothing was admitted for this delivery (a committed request would
            # have replayed first), so the recorded intent is withdrawn before
            # the ordinary path runs.
            try:
                await self._redis.delete(self._intent_key(qevent.event_id))
            except RedisError as exc:
                raise SteeringUnavailable("kickoff intent could not be cleared") from exc
            logger.info("factory kickoff %s: not a factory turn", qevent.event_id)
            return None
        logger.info("factory kickoff %s outcome=%s", qevent.event_id, outcome)
        if outcome == ADMITTED:
            # The placeholder the dispatcher posted (its ts went with the
            # request) is now the run's progress card: no reply text.
            return SteeringReply(
                outcome=outcome, text="", request_id=request_id, progress_card=True
            )
        if outcome in {"sender_unverified", "enrollment_inactive"}:
            url = _optional_text(
                body, "connect_url" if outcome == "sender_unverified" else "plan_url"
            )
            private = (
                "Your Slack account isn't connected yet. Please connect it to your Claude plan, "
                "then mention this app again."
                if outcome == "sender_unverified"
                else (
                    "Your Claude plan isn't connected. Please connect it, then send this message "
                    "again."
                )
            )
            if url is None:
                private = render_kickoff_reply(outcome, reason=reason)
                private = (
                    private.rsplit("\n", 1)[0]
                    + " Please ask your Curie administrator to help connect your account."
                )
            try:
                sent = await self._private_post(
                    turn,
                    receipt,
                    OutboundMessage(
                        version=MESSAGE_VERSION,
                        text=private,
                        links=[MessageLink(label="Connect your Claude plan", url=url)]
                        if url
                        else [],
                        footer=f"Code: {outcome}",
                    ),
                    deadline,
                )
            except Exception as exc:
                raise SteeringUnavailable("private plan refusal could not be delivered") from exc
            logger.info(
                "factory kickoff private post delivery=%s outcome=%s message_ts=%s",
                qevent.event_id,
                outcome,
                sent,
            )
            return SteeringReply(
                outcome=outcome,
                text=(
                    "This run didn't start. Please see the private message in this thread for the "
                    "next step."
                ),
            )
        return SteeringReply(
            outcome=outcome,
            text=render_kickoff_reply(outcome, reason=reason),
            request_id=request_id,
        )

    def _precheck(
        self,
        qevent: QueuedTurn,
        deadline: float | None,
        expired: str,
        unconfigured: str | None,
    ) -> str | None:
        """The local refusal for a spent budget or, when named, a missing token."""

        if (
            deadline is not None
            and deadline - asyncio.get_running_loop().time()
            <= kernel_constants._MIN_ATTEMPT_BUDGET_S
        ):
            # Too little budget is left to decide; never ordinary chat.
            logger.warning("factory Slack decision refused %s: budget expired", qevent.event_id)
            return expired
        if unconfigured is not None and self._headers is None:
            # This worker cannot ask the API: refused, never ordinary chat.
            logger.warning("factory Slack decision refused %s: no worker token", qevent.event_id)
            return unconfigured
        return None

    async def _decide(
        self,
        turn: _Turn,
        receipt: SlackMentionReceipt,
        *,
        url: str,
        deadline: float | None,
        record_intent: Callable[[], Awaitable[None]],
        pending_text: str,
        extra: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        """Record the intent, then ask ``url``; the answer body, or raise.

        ``extra`` adds route-specific fields to the request body.
        """

        headers = self._headers
        if headers is None:
            raise SteeringUnavailable("factory Slack decision has no worker token")
        try:
            await record_intent()
        except Exception as exc:  # noqa: BLE001 - unrecorded intent never sends
            raise SteeringUnavailable(
                f"steering intent could not be recorded: {type(exc).__name__}"
            ) from exc
        payload: dict[str, Any] = {
            "delivery_id": turn.qevent.event_id,
            "channel_identity": turn.identity,
            "channel": turn.handle.channel,
            "root_ts": turn.root_ts,
            "author": turn.qevent.author,
            "receipt": receipt.model_dump(mode="json"),
        }
        if extra:
            payload.update(extra)
        try:
            return await self._ask(
                url,
                payload,
                headers=headers,
                deadline=deadline,
            )
        except SteeringUnavailable as exc:
            # Sent, so the admission may have committed with its answer lost.
            raise SteeringUnavailable(str(exc), pending_text=pending_text) from exc

    @staticmethod
    def _matches(receipt: SlackMentionReceipt, turn: _Turn) -> bool:
        """A person's thread reply receipt for exactly this steering turn.

        Version 2 (a declared test driver) and root receipts never steer.
        """

        return (
            receipt.version == 1
            and receipt.delivery_id == turn.qevent.event_id
            and receipt.channel_identity == turn.identity
            and receipt.channel == turn.handle.channel
            and receipt.root_ts == turn.root_ts
            and receipt.message_ts != turn.root_ts
            and bool(receipt.user_id)
            and receipt.user_id == turn.qevent.author
        )

    @staticmethod
    def _kickoff_matches(receipt: SlackMentionReceipt, turn: _Turn) -> bool:
        """A receipt (a person's, or a declared driver's) for exactly this kickoff turn.

        At root or in a thread: the API rechecks the root rule and the driver
        declaration.
        """

        return (
            receipt.delivery_id == turn.qevent.event_id
            and receipt.channel_identity == turn.identity
            and receipt.channel == turn.handle.channel
            and receipt.root_ts == turn.root_ts
            and bool(receipt.user_id)
            and receipt.user_id == turn.qevent.author
        )

    async def _ask(
        self,
        url: str,
        payload: dict[str, Any],
        *,
        headers: dict[str, str],
        deadline: float | None,
    ) -> dict[str, Any]:
        try:
            async with asyncio.timeout_at(deadline):
                response = await self._client.post(url, json=payload, headers=headers)
        except TimeoutError as exc:
            raise SteeringUnavailable("factory Slack request outlived its budget") from exc
        except httpx.HTTPError as exc:
            raise SteeringUnavailable(
                f"factory Slack request failed: {type(exc).__name__}"
            ) from exc
        if response.status_code != 200:
            raise SteeringUnavailable(
                f"factory Slack decision answered HTTP {response.status_code}"
            )
        try:
            body = response.json()
        except ValueError as exc:
            raise SteeringUnavailable("factory Slack answer is not JSON") from exc
        if not isinstance(body, dict):
            raise SteeringUnavailable("factory Slack answer is not an object")
        return body


def _http_selected() -> bool:
    carry = HTTP_TURN_CARRY.get()
    return carry is not None and carry.context is not None


def _decision(body: dict[str, Any], pending_text: str) -> tuple[str, str | None, str | None, bool]:
    """The outcome, reason, request id and replay flag of a sent decision's answer."""

    try:
        outcome = body.get("outcome")
        if not isinstance(outcome, str) or not outcome:
            raise SteeringUnavailable("factory Slack answer has no outcome")
        reason = _optional_text(body, "reason")
        request_id = _optional_text(body, "request_id")
    except SteeringUnavailable as exc:
        raise SteeringUnavailable(str(exc), pending_text=pending_text) from exc
    return outcome, reason, request_id, body.get("replayed") is True


__all__ = [
    "BUDGET_EXPIRED",
    "EVIDENCE_MISSING",
    "KICKOFF_BUDGET_EXPIRED",
    "KICKOFF_EVIDENCE_MISSING",
    "KICKOFF_PATH",
    "KICKOFF_UNCONFIGURED",
    "KICKOFF_UNCONFIRMED_TEXT",
    "FactorySteeringClient",
    "DECISION_OUTCOMES",
    "MappedRoot",
    "STEER_PATH",
    "SteeringReply",
    "SteeringUnavailable",
    "UNCONFIRMED_TEXT",
    "UNCONFIGURED",
    "render_decision_reply",
    "render_kickoff_reply",
    "render_reply",
]
