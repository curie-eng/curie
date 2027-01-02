"""Keep the one live status comment of each factory execution request (#3077).

The status row is inserted with the request at admission; the terminus stages
its cause and detail on it. This module creates the comment, edits it in place
whenever its rendered body changes, finalizes it once the result is shown, and
moves the ``curie-factory:*`` state labels on the WorkItem's issue. There is no
separate final comment. A refused write never rewrites the execution request.

An issue-originated request comments on its issue. A revision asked for from
pull request review feedback (#2798) answers on the pull request: a review
comment gets a reply in its thread, other feedback a linked PR comment, and a
thread reply GitHub refuses with 422 falls back to that linked PR comment.

GitHub issue comments:
https://docs.github.com/en/rest/issues/comments#create-an-issue-comment
https://docs.github.com/en/rest/issues/comments#list-issue-comments
https://docs.github.com/en/rest/issues/comments#update-an-issue-comment
Pull request review comments:
https://docs.github.com/en/rest/pulls/comments#create-a-reply-for-a-review-comment
https://docs.github.com/en/rest/pulls/comments#list-review-comments-on-a-pull-request
https://docs.github.com/en/rest/pulls/comments#update-a-review-comment-for-a-pull-request
State labels move through the tracker port's ``set_state_label``.
"""

from __future__ import annotations

import asyncio
import hashlib
import logging
import re
import time
import uuid
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Any

import httpx
from curie_internal.budget_stop import budget_stop
from curie_internal.factory_cause import SETTLED_NO_CHANGE
from curie_internal.factory_cause import cause_text as cause_text
from curie_internal.factory_draft import REVIEW_NOT_APPROVED, UNAPPROVED_DRAFT_LINE
from curie_internal.factory_phase_view import WAIT_CI_PHASE, PhaseView, phase_view
from sqlalchemy import and_, case, exists, func, literal, or_, select, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from sqlalchemy.orm import aliased
from starlette.concurrency import run_in_threadpool

from . import factory_decisions
from .code_host_trust import code_host_verify
from .config import Settings
from .factory_comment_text import (
    append_github_ask_line,
    marker_for,
    redact_factory_comment,
    status_marker,
)
from .factory_progress import (
    VERIFICATION_PREFLIGHT_PHASE,
    PullRequestOutcome,
    pill_for,
    read_verification_observations,
)
from .factory_questions import (
    ANSWER_RECEIVED_LINE,
    OUTSTANDING,
    QUESTIONS_ASKED,
    QUESTIONS_LABEL,
    QUESTIONS_UNRECORDED_LINE,
    ROUND_LIMIT,
    asked_round,
    question_unrecorded,
)
from .factory_questions import answer_started as _answer_started
from .factory_reply_target import stored_reply_target
from .factory_retry_policy import condition_text
from .factory_run_handoff import (
    RunHandoff,
    agent_no_change_answer,
    fallback_summary,
    format_handoff,
    safe_tracker_line,
    successful_summary,
)
from .factory_tracker_attention import live_lines
from .factory_usage import format_usd, request_usage, usage_line
from .forges.capabilities import Operation, Support
from .forges.errors import ForgeError, NotFound, Unauthorized
from .forges.github.comments import static_token
from .forges.github.marked_comments import (
    GitHubCalls,
    GitHubCommentClient,
    deliver,
    github_calls,
    patch_comment,
    subject_title,
)
from .forges.github.transport import github_headers, repository_identity_matches
from .forges.hosts import factory_credentials, factory_tracker
from .forges.ports import CodeHost, Tracker, comments_for
from .forges.registry import forges_registry
from .forges.trackers import code_host_for_repository, tracker_for_work_item
from .forges.types import GITHUB, PullRequestRef, ReplyTarget, RepositoryRef, TrackerIssueRef
from .github_app import GitHubAppError, GitHubInstallationRefused
from .github_review_truth import VerifiedRepository
from .models import (
    ExecutionRequest,
    ExecutionRequestPhaseReport,
    FactoryBaseTransition,
    FactoryCiObservation,
    FactoryMaintenanceEvent,
    FactoryQuestionRound,
    FactoryStatusComment,
    FactoryWorkItemDecision,
    Publication,
    ThreadPublicationLineage,
    WorkItem,
)
from .publication_truth import conversation_pr_lineage_id
from .repo_full_name import repo_url_path
from .workitems.lifecycle import AUTOMATIC_RETRY_LIMIT, automatic_successor_of

logger = logging.getLogger(__name__)


# Cause sentences live in curie_internal.factory_cause. cause_text is
# re-exported above so existing callers keep importing it from this module.

# The detail of these causes is text returned by the model service; every other
# cause that prints a detail labels it "Details".
_PROVIDER_MESSAGE_CAUSES = frozenset(
    {
        "model_credit_exhausted",
        "model_usage_limited",
        "model_credential_rejected",
        "model_rate_limited",
        "model_error",
        "model_unreachable",
    }
)
# Publication refusals can quote caller-supplied paths (#3617), so their
# detail is rendered as one inert line.
_PUBLICATION_REFUSAL_CAUSES = frozenset(
    {"approval_create_failed", "publication_refused", "publication_recovery_refused"}
)
# A run that ended without publishing carries the agent's own last message
# (#3128). Quote each line and neutralize HTML, image syntax and mentions.
_AGENT_MESSAGE_CAUSES = frozenset(
    {"early_stop", "no_pull_request", "revision_unchanged", "ci_fix_unpublished"}
)
# Wire classification a text-only consumer reads off the status comment (#3401).
# Same tokens as the channel reply's ``curie-turn-failure:`` line. Causes with
# no entry stay unlabeled rather than inventing a class.
_FAILURE_CLASS_BY_CAUSE = {
    "unclassified": "unclassified",
    "max_turns": "max-turns",
    "history_capacity": "history-persistence-error",
    "model_credit_exhausted": "model-credit-exhausted",
    "model_usage_limited": "model-usage-limited",
    "model_credential_rejected": "model-credential-rejected",
    "model_rate_limited": "rate-limit",
    "model_error": "server-error",
    "model_unreachable": "model-unreachable",
    "budget_exceeded": "budget-exceeded",
    "runner_timeout": "runner-timeout",
    "sandbox_terminated": "sandbox-terminated",
    # A diagnosed sandbox exhaustion or node disruption is still a sandbox
    # termination by class (#5427); the cause names which.
    "sandbox_memory_exhausted": "sandbox-terminated",
    "sandbox_storage_exhausted": "sandbox-terminated",
    "sandbox_scratch_exhausted": "sandbox-terminated",
    "sandbox_node_disrupted": "sandbox-terminated",
    "workspace_error": "workspace-error",
    "runner_error": "runner-error",
    "authentication_required": "authentication-required",
}
_BACKTICK_RUN = re.compile(r"`+")
# How to go on after a budget stop, and how to raise the limit that caused it. The
# status comment shows both above its details (``status_body``).
_BUDGET_LABEL_AGAIN = (
    "remove the factory label and add it again; the new run starts from the beginning."
)
_BUDGET_ASK_ON_PULL_REQUEST = "ask for the rest in a comment on the pull request."
_BUDGET_NEW_TICKET = "open a new ticket for the rest, since this pull request is no longer open."
_RAISE_COST_LIMIT = (
    "To raise the cost limit, run `curie cluster budget <agent> --limit <usd>`. Then "
)
_RAISE_OUTPUT_TOKEN_LIMIT = (
    "To raise the output token limit, run "
    "`curie cluster budget <agent> --output-tokens <tokens>`. Then "
)
_BUDGET_REMEDIES = tuple(
    raise_limit + go_on
    for raise_limit in (_RAISE_COST_LIMIT, _RAISE_OUTPUT_TOKEN_LIMIT)
    for go_on in (_BUDGET_LABEL_AGAIN, _BUDGET_ASK_ON_PULL_REQUEST, _BUDGET_NEW_TICKET)
)
# Horizontal space only: a label must not cross into the next publisher line
# and swallow ``Cause:``. Quotes accept JSON escapes so an inner \" does not
# end the value early. Emphasis or backticks may wrap the label, as in
# ``**key_id**:`` or `` `workspace`: ``.
# ``_`` is a word character, so ``\b`` misses ``_key_id_``. Bound the label
# on letters and digits instead, then allow emphasis on either side.
# The name phrase stays case sensitive so lowercase diagnostic prose
# (``failed to prepare the repository``) is not a workspace name. A capitalized
# phrase (``Acme Research Team``) is. A slug still matches in any case.
# ``workspace=acme`` is an assignment, not diagnostic prose, so the value may
# be a plain word. The colon form stays on ``_PROVIDER_WORKSPACE``.


# The ``start_failed`` sentence of a request an answer started whose pull
# request merged or closed before it could start (#5786).
ANSWER_PULL_REQUEST_ENDED_SENTENCE = (
    "this ticket's pull request was merged or closed before the factory could act on "
    "the answer, so no new run started."
)


def start_failed_sentence(attempts: int, reason: str) -> str:
    """The ``start_failed`` sentence naming the attempt count and last reason (#4170)."""

    return f"the sandbox did not start after {attempts} attempts. Last reason: {reason}."


FINAL_MARKER = "<!-- curie-status:final -->"


def _fence_for(text: str, *, minimum: int = 1) -> str:
    """A backtick fence longer than any backtick run in ``text``."""

    longest = max((len(run) for run in _BACKTICK_RUN.findall(text)), default=0)
    return "`" * max(minimum, longest + 1)


def code_span(value: str) -> str:
    """``value`` as one Markdown code span, whatever backticks it carries."""

    fence = _fence_for(value)
    # A value carrying backticks is padded so its edge backticks stay literal.
    padded = f" {value} " if len(fence) > 1 else value
    return f"{fence}{padded}{fence}"


def render_base_line(
    work_item: WorkItem, transition: FactoryBaseTransition | None = None
) -> str | None:
    """The status comment's ``Base:`` line (ADR 0186), or None on a legacy row."""

    if work_item.base_branch is None:
        return None
    if work_item.base_source == "label":
        line = (
            f"Base: {code_span(work_item.base_branch)} "
            f"(from label {code_span('base:' + work_item.base_branch)})"
        )
    else:
        line = f"Base: {code_span(work_item.base_branch)} (deployment default)"
    if transition is not None and transition.phase != "applied":
        line += f" Requested base: {code_span(transition.target_base_ref)}; "
        if transition.phase in {"conflict", "refused"}:
            line += f"base change refused ({transition.error_code or transition.phase})."
            if (
                work_item.base_requested_branch is not None
                and work_item.base_requested_branch != transition.target_base_ref
            ):
                line += (
                    f" Current requested base: {code_span(work_item.base_requested_branch)}; "
                    "apply the factory label again to retry."
                )
        else:
            line += f"base change pending ({transition.phase})."
    elif (
        work_item.base_requested_branch is not None
        and work_item.base_requested_branch != work_item.base_branch
    ):
        line += (
            f" Requested base: {code_span(work_item.base_requested_branch)}; "
            "waiting for a fresh execution on the requested base."
        )
    return line


async def mark_status_comment_stale(session: AsyncSession, work_item_id: uuid.UUID) -> None:
    """Let the reconciler edit the latest status comment once more.

    A base or publication change must reach a comment that was already
    finalized. A sync holding the lease is flagged so its writeback leaves the
    row due. The comment re-finalizes after the edit.
    """

    latest = (
        select(ExecutionRequest.id)
        .where(ExecutionRequest.work_item_id == work_item_id)
        .order_by(ExecutionRequest.sequence.desc())
        .limit(1)
        .scalar_subquery()
    )
    await session.execute(
        update(FactoryStatusComment)
        .where(
            FactoryStatusComment.work_item_id == work_item_id,
            FactoryStatusComment.execution_request_id == latest,
            or_(
                FactoryStatusComment.finalized_at.is_not(None),
                FactoryStatusComment.sync_owner.is_not(None),
            ),
            FactoryStatusComment.refused_at.is_(None),
        )
        .values(
            finalized_at=None,
            sync_invalidated=FactoryStatusComment.sync_owner.is_not(None),
        )
    )


async def mark_lineage_status_comment_stale(session: AsyncSession, lineage_id: uuid.UUID) -> None:
    found = (
        await session.execute(
            select(WorkItem.id, ThreadPublicationLineage.status)
            .join(ThreadPublicationLineage, ThreadPublicationLineage.id == lineage_id)
            .where(WorkItem.publication_lineage_id == lineage_id)
        )
    ).one_or_none()
    if found is None:
        return
    work_item_id, lineage_status = found
    await mark_status_comment_stale(session, work_item_id)
    if lineage_status == "merged":
        await _mark_ticket_status_comment_stale(session, work_item_id)


async def _mark_ticket_status_comment_stale(session: AsyncSession, work_item_id: uuid.UUID) -> None:
    """Reopen the ticket's own status comment once its pull request merged.

    A pull request revision is the newest request but answers on the pull
    request, so the stale mark on the newest request never reaches the comment
    on the ticket. The ticket's comment is the newest request that replies on
    the issue; it gains the merge notice only when it completed.
    """

    ticket_request = (
        await session.execute(
            select(ExecutionRequest.id, ExecutionRequest.status)
            .where(
                ExecutionRequest.work_item_id == work_item_id,
                ExecutionRequest.reply_target_kind == "issue",
            )
            .order_by(ExecutionRequest.sequence.desc())
            .limit(1)
        )
    ).one_or_none()
    if ticket_request is None or ticket_request.status != "completed":
        return
    await session.execute(
        update(FactoryStatusComment)
        .where(
            FactoryStatusComment.execution_request_id == ticket_request.id,
            or_(
                FactoryStatusComment.finalized_at.is_not(None),
                FactoryStatusComment.sync_owner.is_not(None),
            ),
            FactoryStatusComment.refused_at.is_(None),
        )
        .values(
            finalized_at=None,
            sync_invalidated=FactoryStatusComment.sync_owner.is_not(None),
        )
    )


# The state labels the pass owns (#3077, #3221; questions since #5785). A
# closed set, never a prefix match: human labels, including other ``curie:``
# labels, are never touched.
STATE_LABELS = (
    "curie-factory:queued",
    "curie-factory:running",
    "curie-factory:pr-open",
    "curie-factory:needs-human",
    QUESTIONS_LABEL,
)
LEGACY_STATE_LABELS = ("curie:queued", "curie:running", "curie:pr-open", "curie:needs-human")
_DESIRED_LABEL = {
    "queued": "curie-factory:queued",
    "waiting": "curie-factory:queued",
    "running": "curie-factory:running",
    "cancellation_requested": "curie-factory:running",
    "completed": "curie-factory:pr-open",
    "failed": "curie-factory:needs-human",
    "expired": "curie-factory:needs-human",
    # Cancelled clears the current labels and the legacy four; '' records that nothing is applied.
    "cancelled": "",
}
_PUBLISHING_STATUSES = ("pending", "approved", "launching", "running")
# The label a release without question rounds gives a question ending.
_OLDER_QUESTIONS_LABEL = _DESIRED_LABEL["completed"]
_WAITING_FOR_PROGRESS = "_Waiting for the agent to report progress._"
# The first line of a live implementation run's status comment on its ticket
# (#5785 decision 13): posted at admission, before any model progress.
INVESTIGATING_LINE = (
    "Investigating this ticket. The factory will open a pull request or post its questions here."
)
_READING_PULL_REQUEST = "Reading the pull request and its Decisions"
# A running pull request follow-up hides its checklist until a phase other than
# these is reported. verification_preflight is the platform's own check, not
# the agent entering the revision pipeline.
_EARLY_FOLLOW_UP_PHASES = frozenset({VERIFICATION_PREFLIGHT_PHASE, "read_issue"})
_MARKDOWN_SPECIAL = set("\\`*_[]()#<>!|")
# #3127 AC2: queued work isn't stuck, it's waiting out an upgrade.
_PAUSED_FOR_UPGRADE_LINE = (
    "Paused: this Curie installation is paused for an upgrade. "
    "Queued work starts when the upgrade finishes."
)


def public_result_detail(cause: str, *, unchanged: bool, detail: str | None) -> str | None:
    """Keep an issue's free-form agent final out of its recorded result."""

    if cause == SETTLED_NO_CHANGE:
        return detail
    return None if cause in _AGENT_MESSAGE_CAUSES or unchanged else detail


def desired_label(
    status: str,
    *,
    cause: str | None = None,
    pr_state: str | None = None,
    work_item_cancelled: bool = False,
) -> str:
    """The state label for a request status; '' means none of the state labels.

    A request that ended with the question ending (completed, cause
    ``questions_asked``, #5785) shows questions; every other mapping is
    unchanged.
    """

    # A merged pull request ends the ticket's time with the factory, whatever
    # the run's own status: the label is removed (ADR decision 15).
    if status in {"completed", "failed", "expired"} and pr_state == "merged":
        return ""
    if status == "completed" and cause == QUESTIONS_ASKED:
        # A cancelled WorkItem takes no answer, so the ticket stops asking.
        return "" if work_item_cancelled else QUESTIONS_LABEL
    if status == "completed" and cause == SETTLED_NO_CHANGE:
        # The ticket is settled and a person closes it; no state label applies.
        return ""
    return _DESIRED_LABEL.get(status, "")


def result_section(
    cause: str,
    *,
    pr_url: str | None,
    feedback_url: str | None = None,
    commit_sha: str | None = None,
    detail: str | None = None,
    unchanged: bool = False,
    superseded: bool = False,
    successor: RetrySuccessor | None = None,
    retries_used: int = 0,
    blocked_on: str | None = None,
    run_cost_usd: Decimal | None = None,
    run_cost_complete: bool = False,
    pr_state: str | None = None,
    question_round: int | None = None,
    work_item_cancelled: bool = False,
    waiting_on_answers: bool = True,
    decision: DecisionLine | None = None,
) -> str:
    """The terminal result lines of a status comment, without any marker.

    ``successor`` is the automatic retry this request's settlement admitted
    (ADR 0269); with one, the result is a ``Retrying:`` notice naming its
    state instead of a failure. ``retries_used`` is the WorkItem's used
    allowance, rendered after the cause sentence when the caller passes it for
    a failed or expired request with no successor. ``blocked_on`` is the
    condition a ``retry_condition_expired`` request was still blocked on.
    ``run_cost_usd`` is this request's recorded estimate, not the WorkItem total,
    and ``run_cost_complete`` whether every reported model had a price.
    ``pr_state`` is the state of this ticket's own pull request, if it has one.
    ``question_round`` is the round a ``questions_asked`` request posted.
    ``work_item_cancelled`` replaces the answer instruction once the WorkItem
    is cancelled. ``waiting_on_answers`` keeps that instruction only while
    this request's round is still outstanding. Once the round is answered,
    the result names the questions and does not ask again. ``decision`` is
    the factory decision a ``questions_asked`` request asked (ADR 0299): its
    line names the decision and its reply forms instead of the plain comment
    answer line, and drops them once the decision is answered.
    """

    if successor is not None:
        return _retrying_section(cause, successor, feedback_url=feedback_url, detail=detail)

    if cause == "completed":
        if unchanged:
            if feedback_url is not None:
                text = "No changes needed: this pull request is unchanged.\n"
            elif isinstance(pr_url, str) and pr_url.strip():
                text = (
                    "No changes needed: the open pull request already covers this request: "
                    f"{pr_url.strip()}\n"
                )
            else:
                raise ValueError("a completed issue notice requires its pull request URL")
            if detail is not None and detail.strip():
                text += _agent_message_block(detail.strip())
        elif feedback_url is not None:
            sha = commit_sha.strip() if isinstance(commit_sha, str) else ""
            if sha:
                text = (
                    "The requested revision is pushed to this pull request as "
                    f"{code_span(sha[:7])} ({sha}).\n"
                )
            else:
                text = "The requested revision is pushed to this pull request.\n"
            if detail is not None and detail.strip():
                text += f"Note: {detail.strip()}\n"
        elif isinstance(pr_url, str) and pr_url.strip():
            text = f"Completed: {pr_url.strip()}\n"
            if detail is not None and detail.strip():
                # The CI gate's no-CI note (#3097).
                text += f"Note: {detail.strip()}\n"
        else:
            raise ValueError("a completed issue notice requires its pull request URL")
    elif cause == QUESTIONS_ASKED and decision is not None:
        text = decision.result_text(
            work_item_cancelled=work_item_cancelled, waiting=waiting_on_answers
        )
    elif cause == QUESTIONS_ASKED:
        # The question ending (#5785): its own outcome, never a failure line.
        of_rounds = (
            f" (round {question_round} of {ROUND_LIMIT})" if question_round is not None else ""
        )
        if work_item_cancelled:
            text = (
                f"Questions asked{of_rounds}. The factory label was removed, "
                "so an answer starts nothing.\n"
            )
        elif waiting_on_answers:
            text = (
                f"Questions asked{of_rounds}. Please answer in a plain comment on this ticket.\n"
            )
        else:
            text = f"Questions asked{of_rounds}.\n"
    elif cause == SETTLED_NO_CHANGE:
        # A person's answer on the ticket settled it with no code change (#6456):
        # its own neutral completed outcome, never a failure line.
        answer = agent_no_change_answer(detail)
        lines = ["Nothing needs to change."]
        if answer:
            lines.append(f"Settled by the answer: {answer}")
        lines.append("Please close the ticket if that is right.")
        lines.append(f"Cause: {cause}")
        text = "\n".join(lines) + "\n"
    elif cause == "issue_cancelled" and superseded:
        text = (
            f"Stopped: the label was added again, so a new run replaced this one.\nCause: {cause}\n"
        )
    elif cause == "issue_cancelled":
        text = (
            "Stopped: this run was canceled because the factory label was removed "
            "or the issue was closed. Please add the label again to start a new run.\n"
            # tools/factory-e2e reads the cause from this line.
            f"Cause: {cause}\n"
        )
    elif cause == REVIEW_NOT_APPROVED and isinstance(pr_url, str) and pr_url.strip():
        text = (
            "Review did not approve this change, so it was opened as a draft pull request: "
            f"{pr_url.strip()}\n"
            "The open findings are at the top of its description. Please fix them there, ask for "
            "the fix in a comment on the pull request, or close it.\n"
            f"Cause: {cause}\n"
        )
    elif cause == "lineage_closed":
        text = (
            "Could not start this revision because its pull request closed "
            "while the earlier run was finishing.\n"
            f"Cause: {cause}\n"
        )
    else:
        sentence = cause_text(cause)
        prefix = "Could not complete: "
        if (
            cause == "approval_create_failed"
            and detail is not None
            and detail.startswith("publication snapshot could not be read")
        ):
            sentence = (
                "Curie could not read the finished changes from the sandbox, so no pull request "
                "was opened. This was an infrastructure failure, not a refusal of the change; "
                "retry the run."
            )
        elif cause == "retry_condition_expired" and blocked_on:
            sentence = (
                "the automatic retry was still waiting for "
                f"{condition_text(blocked_on)} (condition {code_span(blocked_on)}) "
                "when its wait expired."
            )
        elif cause == "budget_exceeded":
            stop = budget_stop(detail)
            # An open pull request keeps its work: a comment there asks for the rest.
            # After it closed, neither a comment nor the label can publish more.
            if pr_state in {"merged", "closed"}:
                go_on = _BUDGET_NEW_TICKET
            elif pr_state == "open" or feedback_url is not None:
                go_on = _BUDGET_ASK_ON_PULL_REQUEST
            else:
                go_on = _BUDGET_LABEL_AGAIN
            if stop is None:
                sentence = (
                    "the run reached a budget limit before it finished, but Curie "
                    "cannot identify which limit from the reported detail. "
                    f"Please check the agent's budget. Then {go_on}"
                )
            elif stop.limit == "output_tokens":
                sentence = (
                    f"the run reached its limit of {stop.amount()} output tokens per run "
                    f"before it finished. {_RAISE_OUTPUT_TOKEN_LIMIT}{go_on}"
                )
            else:
                sentence = (
                    f"the run reached its cost limit of {stop.amount()} per run "
                    "before it finished. "
                )
                # Only a complete record can say that the SDK's prices are the higher ones.
                if (
                    run_cost_usd is not None
                    and run_cost_complete
                    and run_cost_usd < Decimal(stop.value)
                ):
                    sentence += (
                        "The limit counts the agent SDK's own estimate, which prices the models "
                        "of this run above their provider's price: Curie's recorded estimate for "
                        f"this run is {format_usd(run_cost_usd)}. "
                    )
                sentence += f"{_RAISE_COST_LIMIT}{go_on}"
                # One name for the limit, whichever runner version wrote the detail.
                detail = f"USD budget exceeded (max_usd_per_run={stop.value})"
        if cause == "start_failed" and detail is not None and detail.strip():
            # Curie writes this sentence (#4170), but it quotes the worker's
            # deferral reason: one line, and no HTML comment opener.
            sentence = _inert_line(detail)
        text = f"{prefix}{sentence}\n"
        if retries_used > 0:
            text += f"{retries_used} of {AUTOMATIC_RETRY_LIMIT} automatic retries used.\n"
        if cause in _AGENT_MESSAGE_CAUSES and detail is not None and detail.strip():
            # The source is retained on the notice row, but the tracker gets
            # only a bounded, neutralized excerpt. A model's final prose is
            # never parsed into findings or verification facts.
            excerpt = detail.strip()
            if len(excerpt) > 1000:
                excerpt = excerpt[:997].rstrip() + "..."
            text += _agent_message_block(excerpt)
        elif cause in _PUBLICATION_REFUSAL_CAUSES and detail is not None and detail.strip():
            # The API refusal can quote caller-supplied paths (#3617): one line,
            # so it cannot add a ``Cause:`` line, and no HTML comment opener.
            text += f"Details: {_inert_line(detail)}\n"
        elif (
            cause not in {"history_capacity", "start_failed", "pull_request_not_adopted"}
            and detail is not None
            and detail.strip()
        ):
            label = "Provider message" if cause in _PROVIDER_MESSAGE_CAUSES else "Details"
            text += f"{label}: {detail.strip()}\n"
        text += f"Cause: {cause}\n"
        if cause == "pull_request_not_adopted" and isinstance(pr_url, str) and pr_url.strip():
            text += f"Pull request: {pr_url.strip()}\n"
        failure_class = _FAILURE_CLASS_BY_CAUSE.get(cause)
        if failure_class is not None:
            text += f"Failure class: {failure_class}\n"
    if feedback_url is not None:
        text += f"In response to {feedback_url}\n"
    return text


@dataclass(frozen=True)
class RetrySuccessor:
    """The automatic retry a failed request's settlement admitted (ADR 0269).

    ``slot`` is which of the WorkItem's automatic retries it spent, counted at
    its own admission, so the sentence does not drift as later retries land.
    """

    owner_loss: bool
    slot: int
    dispatch_not_before: datetime
    blocked_on: str | None
    # A publication recovery (#5429) publishes the retained candidate it names
    # with no model run.
    publication_recovery: bool
    candidate_id: uuid.UUID | None


def utc_text(value: datetime) -> str:
    """A stored timestamp as an operator reads it on a tracker comment."""

    return value.astimezone(UTC).strftime("%Y-%m-%d %H:%M:%S UTC")


def retry_state_line(*, dispatch_not_before: datetime, blocked_on: str | None) -> str:
    """Whether an automatic retry is scheduled or blocked, and until when.

    For a blocked retry the caller passes its waiting deadline, which
    ``retry_state_time`` picks.
    """

    if blocked_on:
        return (
            f"Blocked: the automatic retry waits for {condition_text(blocked_on)} "
            f"(condition {code_span(blocked_on)}). If that does not happen by "
            f"{utc_text(dispatch_not_before)}, the retry expires."
        )
    return f"Scheduled: the automatic retry starts at or after {utc_text(dispatch_not_before)}."


def retry_state_time(row: ExecutionRequest) -> datetime:
    """The time a retry's state line names: its waiting deadline when blocked.

    An ungated blocked retry stores that deadline as its dispatch time, but a
    resource gated one is offered every probe interval (#5427), so its
    dispatch time is the next probe, not when the wait ends.
    """

    if row.blocked_on is not None and row.wait_deadline is not None:
        return row.wait_deadline
    return row.dispatch_due


def _retrying_section(
    cause: str,
    successor: RetrySuccessor,
    *,
    feedback_url: str | None,
    detail: str | None = None,
) -> str:
    retry = f"automatic retry {successor.slot} of {AUTOMATIC_RETRY_LIMIT}"
    if successor.owner_loss:
        # ADR 0206: the teardown is proven, the absence of earlier effects is not.
        text = (
            "Retrying: the worker running this request stopped responding. Curie observed "
            f"the sandbox teardown and admitted {retry} as a new run. Work the lost run "
            "already did is not ruled out.\n"
        )
    elif successor.publication_recovery:
        text = (
            "Recovering publication: this run's finished change is retained as candidate "
            f"{code_span(str(successor.candidate_id))}, so Curie admitted publication recovery "
            f"{successor.slot} of {AUTOMATIC_RETRY_LIMIT} to verify and publish it without "
            "another model run.\n"
        )
    else:
        text = f"Retrying: this run failed with no side effects, so Curie admitted {retry}.\n"
    state = retry_state_line(
        dispatch_not_before=successor.dispatch_not_before, blocked_on=successor.blocked_on
    )
    text += f"{state}\n"
    if cause == "publication_failed" and detail is not None and detail.strip():
        text += f"Details: {_inert_line(detail)}\n"
    text += f"Cause: {cause}\n"
    failure_class = _FAILURE_CLASS_BY_CAUSE.get(cause)
    if failure_class is not None:
        text += f"Failure class: {failure_class}\n"
    if feedback_url is not None:
        text += f"In response to {feedback_url}\n"
    return text


async def retry_successor(
    session: AsyncSession, request: ExecutionRequest
) -> RetrySuccessor | None:
    """The automatic successor of a failed ``request``, with the slot it spent."""

    if request.status != "failed":
        return None
    successor = await automatic_successor_of(session, request)
    if successor is None:
        return None
    slot = await session.scalar(
        select(func.count(ExecutionRequest.id)).where(
            ExecutionRequest.work_item_id == successor.work_item_id,
            ExecutionRequest.retry_of_request_id.is_not(None),
            ExecutionRequest.sequence <= successor.sequence,
        )
    )
    return RetrySuccessor(
        owner_loss=successor.owner_lost_retry,
        slot=int(slot or 0),
        dispatch_not_before=retry_state_time(successor),
        blocked_on=successor.blocked_on,
        publication_recovery=successor.execution_kind == "publication_recovery",
        candidate_id=successor.recovery_candidate_id,
    )


def _break_html_comments(text: str) -> str:
    return text.replace("<!--", "<\u200b!--")


def _inert_line(text: str) -> str:
    return _break_html_comments(" ".join(text.split()))


def _agent_message_block(message: str) -> str:
    """The agent's last message as a neutralized Markdown blockquote.

    Normalize CRLF and lone CR to LF before quoting every line, so the message
    cannot spoof a top-level ``Cause:`` line. Escape ``&`` before breaking HTML
    comment openers for the raw marker scan. Double backslashes before escaping
    ``[`` and ``://``; code retains these escapes. Escape ``<`` and
    insert U+200B after every ``@`` to neutralize HTML and literal or
    entity-encoded mentions. A blank line separates the quote from
    Curie's following lines.
    """

    message = message.replace("\r\n", "\n").replace("\r", "\n")
    if len(message) > 1000:
        message = message[:997].rstrip() + "..."
    message = redact_factory_comment(message)
    message = message.replace("&", "&amp;")
    message = _break_html_comments(message)
    message = (
        message.replace("\\", "\\\\")
        .replace("<", "&lt;")
        .replace("[", "\\[")
        .replace("://", "\\://")
        .replace("@", "@\u200b")
    )
    quoted = "\n".join(f"> {line}" if line else ">" for line in message.split("\n"))
    return f"Agent's last message:\n{quoted}\n\n"


def escape_markdown(value: str) -> str:
    return "".join(f"\\{char}" if char in _MARKDOWN_SPECIAL else char for char in value)


def _checklist(view: PhaseView, *, final: bool) -> list[str]:
    lines: list[str] = []
    for slot in view.phases:
        label = escape_markdown(slot.label)
        if slot.state == "done":
            lines.append(f"- [x] {label}")
        elif slot.state == "current":
            detail = "stopped here" if final else "in progress"
            if not final and slot.round_label is not None and slot.round_label.startswith("round "):
                detail += f", {slot.round_label}"
            lines.append(f"- [ ] **{label}** ({detail})")
        elif slot.state == "redo":
            lines.append(f"- [ ] {label} (redo after review)")
        else:
            lines.append(f"- [ ] {label}")
    return lines


def status_body(
    *,
    request_id: uuid.UUID,
    card_url: str | None,
    pill_label: str,
    phase_view: PhaseView | None,
    result: str | None,
    final: bool,
    pr_url: str | None,
    awaiting_answer: bool,
    paused_for_upgrade: bool = False,
    waiting_line: str | None = None,
    base_line: str | None = None,
    progress_line: str | None = None,
    live_summary: str | None = None,
    lead_line: str | None = None,
    context_line: str | None = None,
    answer_text: str | None = None,
    pr_outcome: PullRequestOutcome | None = None,
    opened_unapproved: bool = False,
    settled_no_change: bool = False,
) -> str:
    """Render a status comment with a concise first line and preserved details.

    Live progress notes stay on the card; a final budget result includes its
    last nonempty note as one inert line. A final result can also include the
    agent's last message as a neutralized Markdown quote. With a card, the checklist
    and waiting placeholder are left out; without one the checklist is the
    fallback (#3125). A ``progress_line`` replaces both the card and the checklist.
    A ``lead_line`` opens a non-final body, before the card, checklist or
    waiting placeholder; a final body carries none. A ``pr_outcome`` puts the
    state of ``pr_url`` on the first line; the run's own result stays in the
    details. ``opened_unapproved`` says that an earlier run opened ``pr_url`` as a
    draft that review did not approve; only a person marks it ready (ADR 0321).
    """

    displayed_result = result
    visible: list[str] = []
    if final and pr_url and pr_outcome == "merged":
        first_line = f"Curie · PR merged: {pr_url}"
    elif final and pr_url:
        first_line = f"Curie · ready for review: {pr_url}"
        if pr_outcome == "checks_passed":
            first_line += " (checks passed after the run ended)"
        if opened_unapproved:
            visible.append(
                "Review approved this revision. If the pull request is still a draft, please "
                "mark it as ready for review."
            )
    elif final:
        before, separator, recorded = (result or "").partition("\n### Recorded result\n")
        text = recorded if separator else before
        sentence = re.split(r"(?<=[.!?])\s+|\n", text.strip(), maxsplit=1)[0]
        settled = settled_no_change or bool(
            result and re.search(r"(?m)^Cause: settled_no_change$", result)
        )
        first_line = (
            f"Curie · settled: {sentence}" if settled else f"Curie · stopped: {sentence}"
        )
        if sentence and result and re.search(r"(?m)^Cause: history_capacity$", result):
            displayed_result = (
                before + separator + recorded.replace(sentence, "", 1)
                if separator else before.replace(sentence, "", 1)
            )
        if result and re.search(r"(?m)^Cause: budget_exceeded$", result):
            remedy = next(
                (text for text in _BUDGET_REMEDIES if text in (displayed_result or "")), None
            )
            if remedy:
                visible.append(remedy)
                displayed_result = (displayed_result or "").replace(remedy, "", 1)
    elif awaiting_answer:
        first_line = "Curie · needs an answer"
    else:
        stages = phase_view.stages if phase_view is not None else ()
        current = next(
            ((i, stage) for i, stage in enumerate(stages, 1) if stage.state == "current"), None
        )
        first_line = (
            f"Curie · {safe_tracker_line(current[1].label)} ({current[0]} of {len(stages)})"
            if current else "Curie · starting"
        )
    parts: list[str] = [context_line] if context_line else []
    awaiting_ask = awaiting_answer and not final
    ask_source = result if result is not None else answer_text
    if awaiting_ask and ask_source is not None:
        ask, _, rest = ask_source.rstrip("\n").partition("\n")
        visible.append(ask)
        if rest:
            parts.append(rest)
    if result is not None:
        if not awaiting_ask:
            parts.append((displayed_result or "").strip())
    elif lead_line:
        parts.append(lead_line)
    if result is None and live_summary is not None:
        parts.append(live_summary)
    if progress_line:
        parts.append(progress_line)
    elif card_url:
        parts.append(f"![Curie status]({card_url})")
    elif phase_view is not None and phase_view.phases:
        parts.append("\n".join(_checklist(phase_view, final=result is not None)))
    elif result is None:
        parts.append(_WAITING_FOR_PROGRESS)
    parts.append(f"Status: {pill_label}")
    if waiting_line is not None:
        parts.append(waiting_line)
    if paused_for_upgrade and pill_label == "QUEUED":
        parts.append(_PAUSED_FOR_UPGRADE_LINE)
    if base_line is not None:
        parts.append(base_line)
    block = "<details><summary>Details</summary>\n\n" + "\n\n".join(parts) + "\n\n</details>"
    output = [first_line, *visible, block]
    if result is not None:
        output.append(FINAL_MARKER)
    output.append(marker_for(request_id))
    return redact_factory_comment("\n\n".join(output) + "\n")


def lease_available(owner: Any, expires_at: Any) -> Any:
    return or_(owner.is_(None), expires_at <= func.clock_timestamp())


def body_digest(body: str) -> str:
    return hashlib.sha256(body.encode()).hexdigest()


def completed_proof() -> Any:
    """SQL predicate shared by status selection and item projections."""

    return exists().where(
        FactoryCiObservation.request_id == ExecutionRequest.id,
        FactoryCiObservation.status == "completed",
        FactoryCiObservation.lineage_id == WorkItem.publication_lineage_id,
        FactoryCiObservation.head_sha == ThreadPublicationLineage.head_sha,
        ThreadPublicationLineage.status == "open",
        WorkItem.cancelled_at.is_(None),
    )


def questions_asked_completion(status: str, terminal_cause: str | None) -> bool:
    """A run that finished by posting questions, whatever happened to the round."""

    return status == "completed" and terminal_cause == QUESTIONS_ASKED


def is_waiting_on_answers(
    status: str,
    terminal_cause: str | None,
    cancelled_at: datetime | None,
    *,
    round_outstanding: bool,
) -> bool:
    """A questions run whose own round is still outstanding on an open issue."""

    return (
        questions_asked_completion(status, terminal_cause)
        and cancelled_at is None
        and round_outstanding
    )


async def outstanding_question_rounds(
    session: AsyncSession,
    requests: Sequence[tuple[uuid.UUID, uuid.UUID]],
) -> set[uuid.UUID]:
    """Return the subset of ``work_item_id``s whose paired ``request_id`` is
    either the work item's current outstanding round or asked a factory
    decision that still waits for its answer (ADR 0299)."""

    if not requests:
        return set()
    by_item = dict(requests)
    found = (
        await session.execute(
            select(
                FactoryQuestionRound.work_item_id,
                FactoryQuestionRound.asking_request_id,
            ).where(
                FactoryQuestionRound.work_item_id.in_(by_item),
                FactoryQuestionRound.state == OUTSTANDING,
            )
        )
    ).all()
    outstanding_items = {
        work_item_id
        for work_item_id, asking_request_id in found
        if by_item.get(work_item_id) == asking_request_id
    }
    remaining = [
        (work_item_id, request_id)
        for work_item_id, request_id in requests
        if work_item_id not in outstanding_items
    ]
    if not remaining:
        return outstanding_items
    decision_requests = await factory_decisions.outstanding_decisions_asked_by(
        session, [request_id for _, request_id in remaining]
    )
    outstanding_items.update(
        work_item_id for work_item_id, request_id in remaining if request_id in decision_requests
    )
    return outstanding_items


async def question_round_outstanding(
    session: AsyncSession, work_item_id: uuid.UUID, request_id: uuid.UUID
) -> bool:
    """Whether ``request_id`` is the work item's current outstanding round, or
    asked a factory decision that still waits for its answer (ADR 0299)."""

    return work_item_id in await outstanding_question_rounds(session, [(work_item_id, request_id)])


@dataclass(frozen=True)
class DecisionLine:
    """The factory decision a request asked (ADR 0299), as its status comment
    names it. The category and evidence are never rendered here: the
    tracking issue may be public."""

    reference: str
    level: str
    offered_always: bool
    outstanding: bool
    choice: str | None
    binding_removed: bool

    def result_text(self, *, work_item_cancelled: bool, waiting: bool) -> str:
        reference = self.reference
        if work_item_cancelled:
            return (
                f"Decision {reference} asked. The factory label was removed, "
                "so an answer starts nothing.\n"
            )
        if self.binding_removed:
            return f"Decision {reference} closed because its repository binding was removed.\n"
        if self.outstanding and waiting:
            forms = code_span(f"allow once {reference} level {self.level}")
            if self.offered_always:
                forms += " or " + code_span(f"always allow {reference} level {self.level}")
            return (
                f"Decision {reference} needed before this run continues. Reply to the "
                f"decision comment on this ticket, in Slack or in the console with {forms}. "
                "A plain comment does not answer it.\n"
            )
        if self.choice == "always":
            return f"Decision {reference} answered: always allowed.\n"
        if self.choice == "once":
            return f"Decision {reference} answered: allowed once.\n"
        return f"Decision {reference} asked.\n"


async def asked_decision(session: AsyncSession, request_id: uuid.UUID) -> DecisionLine | None:
    """The decision ``request_id`` asked, as its status line shows it, or None."""

    row = await session.scalar(
        select(FactoryWorkItemDecision)
        .where(FactoryWorkItemDecision.asking_request_id == request_id)
        .execution_options(populate_existing=True)
    )
    if row is None:
        return None
    return DecisionLine(
        reference=factory_decisions.reference_for(row.id, row.question_version),
        level="unknown" if row.required_level is None else str(row.required_level),
        offered_always=row.offered_always,
        outstanding=row.state == factory_decisions.OUTSTANDING,
        choice=row.choice,
        binding_removed=row.state == factory_decisions.BINDING_REMOVED,
    )


def _questions_comment_due() -> Any:
    """A finalized questions comment whose waiting pill is no longer true.

    The comment finalizes when it is first posted. An answer updates the
    round, and cancellation deletes it. Either one is newer than
    ``finalized_at`` exactly once, so the comment is rewritten once and then
    left alone.
    """

    this_round_outstanding = exists().where(
        FactoryQuestionRound.work_item_id == WorkItem.id,
        FactoryQuestionRound.asking_request_id == ExecutionRequest.id,
        FactoryQuestionRound.state == OUTSTANDING,
    )
    # A decision this request asked (ADR 0299) waits like a round, and any
    # change to it (answered, re-offered at a new version) rewrites the
    # comment once, so its reply instruction never outlives the decision.
    this_decision_outstanding = exists().where(
        FactoryWorkItemDecision.asking_request_id == ExecutionRequest.id,
        FactoryWorkItemDecision.state == factory_decisions.OUTSTANDING,
    )
    decision_moved = exists().where(
        FactoryWorkItemDecision.asking_request_id == ExecutionRequest.id,
        FactoryWorkItemDecision.updated_at > FactoryStatusComment.finalized_at,
    )
    still_waiting = and_(
        or_(this_round_outstanding, this_decision_outstanding), WorkItem.cancelled_at.is_(None)
    )
    # Only while this request is still the row's asker. A later round reuses
    # the row, and rewriting this comment then would drop its round number.
    round_moved = exists().where(
        FactoryQuestionRound.work_item_id == WorkItem.id,
        FactoryQuestionRound.asking_request_id == ExecutionRequest.id,
        FactoryQuestionRound.state != OUTSTANDING,
        FactoryQuestionRound.updated_at > FactoryStatusComment.finalized_at,
    )
    round_gone = and_(
        ~exists().where(FactoryQuestionRound.work_item_id == WorkItem.id),
        WorkItem.cancelled_at.is_not(None),
        WorkItem.cancelled_at > FactoryStatusComment.finalized_at,
    )
    return and_(
        ExecutionRequest.status == "completed",
        ExecutionRequest.terminal_cause == QUESTIONS_ASKED,
        FactoryStatusComment.finalized_at.is_not(None),
        or_(and_(~still_waiting, or_(round_moved, round_gone)), decision_moved),
    )


def _admitted_before_merge_sql() -> Any:
    """Whether the request was admitted before its WorkItem's pull request merged.

    The merge is the lineage's last write (``mark_publication_lineage_terminal``
    stamps ``updated_at``). A run admitted after it (the label added again)
    keeps the lineage on its WorkItem but is a fresh run of its own, so the
    merge notice and its label removal are not its.
    """

    return ExecutionRequest.created_at <= ThreadPublicationLineage.updated_at


async def pull_request_outcome(
    session: AsyncSession, request_id: uuid.UUID
) -> PullRequestOutcome | None:
    """What the WorkItem's own pull request says about a finished run.

    ``merged`` and ``checks_passed`` take over the first line and the pill;
    None keeps the run's own ending. A merge never speaks for a run admitted
    after it, nor for one that ended before this WorkItem had published to the
    pull request. A person closing the ticket later does not undo a merge here.
    """

    # With no succeeded publication on record, only the newest run is linked.
    sibling = aliased(ExecutionRequest)
    newest = (
        select(func.max(sibling.sequence))
        .where(sibling.work_item_id == WorkItem.id)
        .correlate(WorkItem)
        .scalar_subquery()
    )
    publisher = aliased(ExecutionRequest)
    first_published = (
        select(func.min(publisher.sequence))
        .join(Publication, Publication.execution_request_id == publisher.id)
        .where(
            publisher.work_item_id == WorkItem.id,
            Publication.lineage_id == WorkItem.publication_lineage_id,
            Publication.status == "succeeded",
        )
        .correlate(WorkItem)
        .scalar_subquery()
    )
    stopped = ExecutionRequest.status.in_(("failed", "expired"))
    merged = and_(
        ThreadPublicationLineage.status == "merged",
        _admitted_before_merge_sql(),
        func.coalesce(first_published, newest) <= ExecutionRequest.sequence,
        or_(
            stopped,
            and_(
                ExecutionRequest.status == "completed",
                ExecutionRequest.terminal_cause == "completed",
            ),
        ),
    )
    outcome: PullRequestOutcome | None = await session.scalar(
        select(
            case(
                (merged, literal("merged")),
                (and_(stopped, completed_proof()), literal("checks_passed")),
            )
        )
        .select_from(ExecutionRequest)
        .join(WorkItem, WorkItem.id == ExecutionRequest.work_item_id)
        .join(
            ThreadPublicationLineage,
            ThreadPublicationLineage.id == WorkItem.publication_lineage_id,
        )
        # Without a link the first line has nothing to point at.
        .where(
            ExecutionRequest.id == request_id,
            ThreadPublicationLineage.pr_url.regexp_match(r"\S"),
        )
    )
    return outcome


def _desired_label_sql() -> Any:
    return case(
        (
            and_(
                ExecutionRequest.status.in_(("completed", "failed", "expired")),
                ThreadPublicationLineage.status == "merged",
                _admitted_before_merge_sql(),
                ThreadPublicationLineage.pr_number.is_not(None),
                ThreadPublicationLineage.pr_url.is_not(None),
            ),
            literal(""),
        ),
        (
            and_(
                ExecutionRequest.status == "completed",
                ExecutionRequest.terminal_cause == QUESTIONS_ASKED,
                WorkItem.cancelled_at.is_not(None),
            ),
            literal(""),
        ),
        (
            and_(
                ExecutionRequest.status == "completed",
                ExecutionRequest.terminal_cause == QUESTIONS_ASKED,
            ),
            literal(QUESTIONS_LABEL),
        ),
        (completed_proof(), literal("curie-factory:pr-open")),
        *[
            (ExecutionRequest.status == status, literal(label))
            for status, label in _DESIRED_LABEL.items()
        ],
        else_=literal(""),
    )


async def sync_status_comments(
    sessionmaker: async_sessionmaker[AsyncSession],
    settings: Settings,
    *,
    owner: str,
    limit: int = 20,
    paused_for_upgrade: bool = False,
    request_ids: set[uuid.UUID] | None = None,
    verified_repository: VerifiedRepository | None = None,
) -> int:
    """Claim, render, release the session, call GitHub, then persist under the lease.

    Returns the number of GitHub writes. A crashed claimer's lease expires;
    marker recovery finds a comment whose create response was lost. Poll callers
    may reuse their verified repository credential for matching claims.
    """

    writes = 0
    attempted_ids: set[uuid.UUID] = set()
    async with httpx.AsyncClient(
        timeout=settings.github_app_timeout_seconds, verify=code_host_verify(settings)
    ) as client:
        for _ in range(limit):
            claim = None
            try:
                async with sessionmaker() as session:
                    claim = await _claim_next(
                        session,
                        settings,
                        owner=owner,
                        attempted_ids=attempted_ids,
                        paused_for_upgrade=paused_for_upgrade,
                        request_ids=request_ids,
                    )
                    await session.commit()
                if claim is None:
                    break
                attempted_ids.add(claim.row.execution_request_id)
                calls = GitHubCalls()
                token = github_calls.set(calls)
                started = time.monotonic()
                try:
                    writes += await _sync_one(client, settings, claim, verified_repository)
                    claim.row.attempts += 1
                    async with sessionmaker() as session:
                        await _write_back(session, claim, owner=owner)
                        await session.commit()
                finally:
                    github_calls.reset(token)
                    elapsed_ms = (time.monotonic() - started) * 1000
                    logger.info(
                        "factory status sync calls=%d elapsed_ms=%.1f",
                        calls.count,
                        elapsed_ms,
                        extra={"call_count": calls.count, "elapsed_ms": elapsed_ms},
                    )
            except asyncio.CancelledError:
                if claim is not None:
                    cleanup = asyncio.create_task(
                        _release_sync_claim(
                            sessionmaker, claim.row.execution_request_id, owner=owner
                        )
                    )
                    try:
                        while not cleanup.done():
                            try:
                                await asyncio.shield(cleanup)
                            except asyncio.CancelledError:
                                continue
                        cleanup.result()
                    except BaseException:
                        logger.exception("factory status sync claim release failed")
                raise
    return writes


@dataclass(frozen=True)
class _StatusClaim:
    row: FactoryStatusComment
    repository_path: str
    repository: RepositoryRef
    code_host_installation_id: int | None
    tracker_issue: TrackerIssueRef
    # The pull request this request opened on the lineage, linked back to the
    # ticket from this request's comment only (#4358 plan D6); None otherwise.
    opened_pr: int | None
    work_item_id: uuid.UUID
    status: str
    pr_state: str | None
    target: ReplyTarget
    body: str
    latest: bool
    now: datetime
    work_item_cancelled: bool = False
    cause: str | None = None


async def _claim_next(
    session: AsyncSession,
    settings: Settings,
    *,
    owner: str,
    attempted_ids: set[uuid.UUID],
    paused_for_upgrade: bool,
    request_ids: set[uuid.UUID] | None = None,
) -> _StatusClaim | None:
    later = aliased(ExecutionRequest)
    is_latest = and_(
        ExecutionRequest.status != "queued",
        or_(
            ExecutionRequest.status != "cancelled",
            ExecutionRequest.wait_deadline.is_not(None),
        ),
        ~exists().where(
            later.work_item_id == ExecutionRequest.work_item_id,
            later.sequence > ExecutionRequest.sequence,
            later.status != "queued",
            or_(later.status != "cancelled", later.wait_deadline.is_not(None)),
        ),
    )
    label_due = and_(
        is_latest,
        FactoryStatusComment.applied_label.is_distinct_from(""),
        FactoryStatusComment.applied_label.is_distinct_from(_desired_label_sql()),
    )
    selected = (
        await session.execute(
            select(
                FactoryStatusComment,
                WorkItem,
                ExecutionRequest,
                ThreadPublicationLineage.pr_url,
                ThreadPublicationLineage.pr_number,
                ThreadPublicationLineage.status,
                is_latest.label("is_latest"),
                _desired_label_sql().label("desired_label"),
                _admitted_before_merge_sql().label("admitted_before_merge"),
            )
            .join(WorkItem, WorkItem.id == FactoryStatusComment.work_item_id)
            .join(
                ExecutionRequest,
                ExecutionRequest.id == FactoryStatusComment.execution_request_id,
            )
            .outerjoin(
                ThreadPublicationLineage,
                ThreadPublicationLineage.id == WorkItem.publication_lineage_id,
            )
            .where(
                FactoryStatusComment.refused_at.is_(None),
                *(
                    ()
                    if request_ids is None
                    else (FactoryStatusComment.execution_request_id.in_(request_ids),)
                ),
                ExecutionRequest.objective.is_not(None),
                or_(
                    FactoryStatusComment.finalized_at.is_(None),
                    label_due,
                    _questions_comment_due(),
                ),
                lease_available(
                    FactoryStatusComment.sync_owner, FactoryStatusComment.sync_lease_expires_at
                ),
                FactoryStatusComment.execution_request_id.not_in(attempted_ids),
            )
            .order_by(
                FactoryStatusComment.attempts,
                FactoryStatusComment.created_at,
            )
            .limit(1)
            .with_for_update(skip_locked=True, of=FactoryStatusComment)
        )
    ).one_or_none()
    if selected is None:
        return None
    (
        row,
        work_item,
        request,
        pr_url,
        pr_number,
        pr_state,
        latest,
        label,
        admitted_before_merge,
    ) = selected
    if pr_number is None or not pr_url:
        pr_state = None
    if pr_state == "merged" and admitted_before_merge is False:
        # A fresh run after the merge: the merged pull request is not its own.
        pr_state = None
    if pr_state == "merged" and request.status in {"completed", "failed", "expired"}:
        row.finalized_at = None
    if (
        request.status == "completed"
        and request.terminal_cause == QUESTIONS_ASKED
        and row.applied_label == _OLDER_QUESTIONS_LABEL
    ):
        # An API replica built before the question rounds (#5785) finalized
        # this comment during a rolling upgrade: it renders the unknown cause
        # as a failure and labels a completed request pr-open, which this
        # version never applies to a question ending. Write the body again.
        row.finalized_at = None
    round_outstanding = await question_round_outstanding(session, work_item.id, request.id)
    if (
        request.status == "completed"
        and request.terminal_cause == QUESTIONS_ASKED
        and row.finalized_at is not None
        and not (round_outstanding and work_item.cancelled_at is None)
    ):
        # The stored body still says this request is waiting. The round is
        # answered or the issue is closed, so write the body again.
        row.finalized_at = None
    if (
        request.status == "completed"
        and request.terminal_cause == QUESTIONS_ASKED
        and row.finalized_at is not None
        and await session.scalar(
            select(FactoryWorkItemDecision.id).where(
                FactoryWorkItemDecision.asking_request_id == request.id,
                FactoryWorkItemDecision.updated_at > row.finalized_at,
            )
        )
        is not None
    ):
        # The decision this request asked changed since the body was written
        # (re-offered at a new version, or answered): write it again.
        row.finalized_at = None
    now = await _clock(session)
    await session.execute(
        update(FactoryStatusComment)
        .where(FactoryStatusComment.execution_request_id == row.execution_request_id)
        .values(
            sync_owner=owner,
            sync_lease_expires_at=func.clock_timestamp() + timedelta(seconds=300),
            sync_invalidated=False,
        )
        .execution_options(synchronize_session=False)
    )
    target = stored_reply_target(request, work_item)
    # The pull request belongs to the lineage's first succeeded publication: a
    # failed attempt never pushed, so it cannot have opened it (#4744).
    opened_pr = (
        pr_number
        if pr_number is not None
        and work_item.publication_lineage_id is not None
        and await session.scalar(
            select(Publication.execution_request_id)
            .where(
                Publication.lineage_id == work_item.publication_lineage_id,
                Publication.status == "succeeded",
            )
            .order_by(Publication.created_at, Publication.id)
            .limit(1)
        )
        == request.id
        else None
    )
    body = await _render(
        session,
        settings,
        row,
        work_item,
        request,
        target,
        pr_url=pr_url,
        pr_state=pr_state,
        paused_for_upgrade=paused_for_upgrade,
    )
    claim = _StatusClaim(
        row=row,
        repository_path=work_item.repository_path,
        repository=work_item.repository,
        code_host_installation_id=work_item.code_host_installation_id,
        tracker_issue=work_item.tracker_issue,
        opened_pr=opened_pr,
        work_item_id=work_item.id,
        status="completed" if label == "curie-factory:pr-open" else request.status,
        pr_state=pr_state,
        target=target,
        body=body,
        latest=bool(latest),
        now=now,
        work_item_cancelled=work_item.cancelled_at is not None,
        cause=request.terminal_cause,
    )
    session.expunge(row)
    return claim


async def _write_back(session: AsyncSession, claim: _StatusClaim, *, owner: str) -> bool:
    row = claim.row
    written = await session.scalar(
        update(FactoryStatusComment)
        .where(
            FactoryStatusComment.execution_request_id == row.execution_request_id,
            FactoryStatusComment.sync_owner == owner,
        )
        .values(
            comment_id=row.comment_id,
            comment_list=row.comment_list,
            posted_at=row.posted_at,
            rendered_digest=row.rendered_digest,
            scan_page=row.scan_page,
            subject_title=row.subject_title,
            refusal=row.refusal,
            refused_at=row.refused_at,
            # An invalidation that landed during the claim keeps the row due.
            finalized_at=case(
                (FactoryStatusComment.sync_invalidated, None),
                else_=literal(row.finalized_at, FactoryStatusComment.finalized_at.type),
            ),
            applied_label=row.applied_label,
            attempts=row.attempts,
            sync_owner=None,
            sync_lease_expires_at=None,
            sync_invalidated=False,
        )
        .returning(FactoryStatusComment.execution_request_id)
    )
    if written is None:
        logger.info("factory status sync dropped stale owner writeback")
        return False
    return True


async def _release_sync_claim(
    sessionmaker: async_sessionmaker[AsyncSession], request_id: uuid.UUID, *, owner: str
) -> None:
    async with sessionmaker() as session:
        await session.execute(
            update(FactoryStatusComment)
            .where(
                FactoryStatusComment.execution_request_id == request_id,
                FactoryStatusComment.sync_owner == owner,
            )
            .values(sync_owner=None, sync_lease_expires_at=None)
        )
        await session.commit()


def _skip_missing_comment(row: FactoryStatusComment, now: datetime) -> None:
    row.applied_label = ""
    if row.posted_at is not None:
        row.finalized_at = now
    else:
        row.refusal = (
            "issue_deleted" if row.terminal_cause == "issue_deleted" else "recipient_missing"
        )
        row.refused_at = now


async def _sync_one(
    client: httpx.AsyncClient,
    settings: Settings,
    claim: _StatusClaim,
    verified_repository: VerifiedRepository | None,
) -> int:
    row = claim.row
    if row.terminal_cause == "issue_deleted":
        _skip_missing_comment(row, claim.now)
        return 0
    if claim.tracker_issue.kind != GITHUB:
        return await _sync_through_ports(client, settings, claim)
    if claim.code_host_installation_id is None:
        return 0
    registry = forges_registry(settings)
    try:
        intake = factory_tracker(registry)
        if verified_repository is None:
            token = await run_in_threadpool(
                factory_credentials(registry).token_for_verified_installation,
                claim.repository_path,
                claim.code_host_installation_id,
            )
        else:
            if (
                verified_repository.api != intake.config.api_url.rstrip("/")
                or verified_repository.installation_id != claim.code_host_installation_id
                or not repository_identity_matches(
                    verified_repository.repository,
                    repository_id=int(claim.tracker_issue.scope_id),
                    repo_full_name=claim.repository_path,
                )
            ):
                return 0
            token = verified_repository.token
    except (ForgeError, GitHubInstallationRefused, GitHubAppError, ValueError):
        return 0
    github = GitHubCommentClient(
        client=client,
        api=intake.config.api_url.rstrip("/"),
        repo_path=f"/repos/{repo_url_path(claim.repository_path)}",
        headers=github_headers(token),
    )
    writes = 0
    if row.finalized_at is None:
        writes += await _sync_comment(github, claim)
    if claim.latest and row.refused_at is None:
        tracker = intake.for_repository(
            client,
            repo_full_name=claim.repository_path,
            repository_id=int(claim.tracker_issue.scope_id),
            token=static_token(token),
        )
        writes += await _sync_labels(tracker, claim)
    return writes


async def _sync_through_ports(
    client: httpx.AsyncClient, settings: Settings, claim: _StatusClaim
) -> int:
    """A non-GitHub tracker's status comment and state label, through the ports
    (#4358 plan D6).

    The tracker and code host are the WorkItem's own: its tracker kind and its
    stored code host entry, never the install's GitHub accessor.
    """

    row = claim.row
    registry = forges_registry(settings)
    installation = claim.code_host_installation_id
    try:
        tracker = tracker_for_work_item(
            registry, client, claim.tracker_issue, claim.repository, installation
        )
        code_host = code_host_for_repository(
            registry,
            client,
            claim.repository,
            installations=None if installation is None else {claim.repository.path: installation},
        )
    except ForgeError:
        return 0
    writes = 0
    if row.finalized_at is None:
        writes += await _sync_port_comment(tracker, code_host, claim)
    if claim.latest and row.refused_at is None:
        writes += await _sync_labels(tracker, claim)
    return writes


async def _sync_port_comment(tracker: Tracker, code_host: CodeHost, claim: _StatusClaim) -> int:
    """Upsert the request's marked comment, then link its pull request once.

    An unchanged rendered body is skipped. The request that opened the
    lineage's pull request links it back to the ticket after its comment is
    current, once, when the tracker supports it; ``rendered_digest`` then
    records the linked number after the body digest, so a later body edit does
    not link again. A failed link leaves the digest unset, so the next pass
    retries both. A refused write is recorded as the row's refusal.
    """

    row, target, body, now = claim.row, claim.target, claim.body, claim.now
    digest = body_digest(body)
    pr = claim.opened_pr
    link = pr is not None and (
        tracker.capabilities.get(Operation.LINK_PULL_REQUEST) == Support.SUPPORTED
    )
    linked = f"{digest}:{pr}"
    stored = row.rendered_digest
    if stored == (linked if link else digest):
        if FINAL_MARKER in body:
            row.finalized_at = now
        return 0
    already = link and stored is not None and stored.endswith(f":{pr}")
    try:
        result = await comments_for(target, tracker, code_host).upsert_marked(
            target, status_marker(row.execution_request_id), body
        )
    except NotFound:
        _skip_missing_comment(row, now)
        return 0
    except Unauthorized:
        row.comment_id = None
        row.posted_at = None
        row.rendered_digest = None
        row.refusal = "comment_refused"
        row.refused_at = now
        return 0
    except ForgeError:
        return 0
    if row.comment_id is None:
        row.posted_at = now
    row.comment_id = int(result.comment.id)
    row.rendered_digest = None
    if link and not already:
        assert pr is not None
        try:
            pull_request = await code_host.read_pull_request(
                PullRequestRef(claim.repository, str(pr))
            )
            await tracker.link_pull_request(claim.tracker_issue, pull_request)
        except ForgeError:
            return int(result.written)
    row.rendered_digest = linked if link else digest
    if FINAL_MARKER in body:
        row.finalized_at = now
    return int(result.written)


async def _sync_comment(
    github: GitHubCommentClient,
    claim: _StatusClaim,
) -> int:
    row, target, body, now = claim.row, claim.target, claim.body, claim.now
    if row.subject_title is None:
        row.subject_title = await subject_title(github, int(claim.tracker_issue.issue_id), target)
    terminal = FINAL_MARKER in body
    writes = 0
    if row.comment_id is None:
        outcome = await deliver(github, int(claim.tracker_issue.issue_id), row, target, body)
        if outcome is None:
            return 0
        if outcome[0] == "refused":
            row.refusal = outcome[1]
            row.refused_at = now
            return 0
        _kind, comment_id, comment_list, created = outcome
        row.comment_id = comment_id
        row.comment_list = comment_list
        row.posted_at = now
        # A comment found by its marker carries an unknown body: edit it below.
        row.rendered_digest = body_digest(body) if created else None
        writes += int(created)
    if row.rendered_digest != body_digest(body):
        edited = await patch_comment(github, row, body)
        if edited == "edited":
            row.rendered_digest = body_digest(body)
            writes += 1
        elif edited == "gone":
            # A person deleted the comment: re-create it next pass, marker scan first.
            row.comment_id = None
            row.comment_list = None
            row.posted_at = None
            row.rendered_digest = None
            row.scan_page = 1
            return writes
        elif edited is not None:
            # The one-outcome check keeps a refused row uncreated.
            row.comment_id = None
            row.comment_list = None
            row.posted_at = None
            row.rendered_digest = None
            row.refusal = edited
            row.refused_at = now
            return writes
        else:
            return writes
    if terminal:
        row.finalized_at = now
    return writes


def _lineage_pr_link(
    settings: Settings,
    repo_full_name: str,
    pr_number: int,
    stored_url: str | None,
    code_host_kind: str | None,
) -> str | None:
    """The web link of a lineage's pull request.

    A GitHub lineage (or one recorded before typed code hosts) is linked under
    the install's HTML base. Any other code host's link is the one the lineage
    stored, which its advance verified against that code host's own answer.
    """

    if code_host_kind is None or code_host_kind == GITHUB:
        return f"{settings.github_html_base}/{repo_url_path(repo_full_name)}/pull/{pr_number}"
    return stored_url


async def _delivered_line(
    session: AsyncSession,
    work_item: WorkItem,
    request: ExecutionRequest,
    *,
    unchanged: bool,
    target_kind: str,
    pr_url: str | None,
) -> str:
    """The lead sentence naming what a successful run delivered, and where.

    The classification is the lineage's own (#5832 decision 1): a request that
    owns the lineage's first succeeded publication opened the pull request, a
    later one pushed a revision to it, and an unchanged continuation pushed
    nothing. The reply target never decides this; an issue-targeted
    continuation can carry revisions with no reply target at all.
    """

    url = pr_url.strip() if isinstance(pr_url, str) and pr_url.strip() else None
    pr_number = (
        await session.scalar(
            select(ThreadPublicationLineage.pr_number).where(
                ThreadPublicationLineage.id == work_item.publication_lineage_id
            )
        )
        if work_item.publication_lineage_id is not None
        else None
    )
    if url is not None and pr_number is not None:
        link = f"[{work_item.repository_path}#{pr_number}]({url})"
    elif url is not None:
        link = f"[pull request]({url})"
    else:
        link = "the pull request"
    if unchanged:
        if target_kind == "issue":
            return f"no change — the existing pull request {link} already covers this request"
        return "no change — this pull request is unchanged"
    first = (
        await session.scalar(
            select(Publication.execution_request_id)
            .where(
                Publication.lineage_id == work_item.publication_lineage_id,
                Publication.status == "succeeded",
            )
            .order_by(Publication.created_at, Publication.id)
            .limit(1)
        )
        if work_item.publication_lineage_id is not None
        else None
    )
    if first == request.id:
        return f"a new pull request — {link}"
    return f"a revision pushed to the existing pull request — {link}"


async def _recorded_checks_line(
    session: AsyncSession, request: ExecutionRequest, ci_observation: FactoryCiObservation | None
) -> str:
    """The platform's own CI state of a successful run, as the lead shows it.

    A normal success records its CI settlement (`ci_settlement`); the bounded
    recovery observation covers a run whose checks were still watched after it
    ended. Neither existing means exactly that: not recorded. Only the
    request's own work item's settlement counts: an event recorded under
    another work item — a successor on the same lineage citing this request —
    is that item's proof, never this comment's.
    """

    observed = await session.scalar(
        select(FactoryMaintenanceEvent)
        .where(
            FactoryMaintenanceEvent.source_request_id == request.id,
            FactoryMaintenanceEvent.work_item_id == request.work_item_id,
            FactoryMaintenanceEvent.reason == "ci_settlement",
        )
        .order_by(FactoryMaintenanceEvent.id.desc())
        .limit(1)
    )
    if observed is not None:
        if observed.outcome == "green":
            return (
                f"passed on head {code_span(observed.head_sha[:7])} "
                "(platform recorded CI settlement)"
            )
        return "none on this pull request (platform recorded CI settlement)"
    if ci_observation is not None:
        if ci_observation.status == "completed":
            if ci_observation.observed_at is not None:
                when = utc_text(ci_observation.observed_at)
                return (
                    f"passed on head {code_span(ci_observation.head_sha)}, "
                    f"observed {when} after the run ended (platform observed CI)"
                )
        elif ci_observation.status == "observing":
            return (
                f"still being watched until {utc_text(ci_observation.expires_at)} "
                "(platform observed CI)"
            )
        elif ci_observation.status == "expired":
            return "not verified within 24 hours (platform observed CI)"
        return (
            f"not verified: {code_span(ci_observation.reason or 'invalidated')} "
            "(platform observed CI)"
        )
    return "not recorded by the platform"


def github_status_mention(settings: Settings, tracker_kind: str) -> str | None:
    """The GitHub tracker's mention, or None for every other tracker kind.

    Status comments append the GitHub ask line only when this returns a mention.
    """

    if tracker_kind != GITHUB:
        return None
    tracker = forges_registry(settings).github_tracker()
    if tracker is None:
        return None
    mention = tracker.config.mention
    if not isinstance(mention, str) or not mention.strip():
        return None
    return mention


async def _render(
    session: AsyncSession,
    settings: Settings,
    row: FactoryStatusComment,
    work_item: WorkItem,
    request: ExecutionRequest,
    target: ReplyTarget,
    *,
    pr_url: str | None,
    pr_state: str | None = None,
    paused_for_upgrade: bool = False,
) -> str:
    """The status comment body."""

    cause = row.terminal_cause or request.terminal_cause
    linked_pr_url = pr_url
    result: str | None = None
    retrying = False
    unchanged = False
    if request.terminal_at is not None and cause:
        cause = cause.strip()
        if cause == "pull_request_not_adopted":
            selected_pr = (
                await session.execute(
                    select(
                        ThreadPublicationLineage.repo_full_name,
                        ThreadPublicationLineage.pr_number,
                        ThreadPublicationLineage.pr_url,
                        ThreadPublicationLineage.code_host_kind,
                    ).where(
                        ThreadPublicationLineage.id
                        == conversation_pr_lineage_id(
                            agent_id=work_item.agent_id,
                            conversation_id=work_item.conversation_id,
                            repo_full_name=work_item.repository_path,
                        ).scalar_subquery()
                    )
                )
            ).one_or_none()
            pr_url = None
            if selected_pr is not None:
                lineage_repo, pr_number, stored_url, code_host_kind = selected_pr
                if pr_number is not None and pr_number > 0:
                    pr_url = _lineage_pr_link(
                        settings, lineage_repo, pr_number, stored_url, code_host_kind
                    )
        # A completed issue run waits for its PR link before it is final.
        if not (
            cause == "completed"
            and target.kind == "issue"
            and (not isinstance(pr_url, str) or not pr_url.strip())
        ):
            successor = await retry_successor(session, request)
            retrying = successor is not None
            retries_used = (
                work_item.automatic_retries_used
                if successor is None and request.status in {"failed", "expired"}
                else 0
            )
            unchanged = (
                request.status == "completed"
                and (
                    await session.scalar(
                        select(Publication.id)
                        .where(
                            Publication.execution_request_id == request.id,
                            Publication.status == "succeeded",
                        )
                        .limit(1)
                    )
                )
                is None
            )
            usage = await request_usage(session, request.id)
            commit_sha = None
            if request.reply_target_url and work_item.publication_lineage_id is not None:
                commit_sha = await session.scalar(
                    select(ThreadPublicationLineage.head_sha).where(
                        ThreadPublicationLineage.id == work_item.publication_lineage_id
                    )
                )
            result = result_section(
                cause,
                pr_url=pr_url,
                feedback_url=request.reply_target_url,
                commit_sha=commit_sha,
                # Issue summaries use only attributed, bounded agent facts.
                # PR replies retain their bounded, inert final-message quote.
                detail=(
                    public_result_detail(cause, unchanged=unchanged, detail=row.detail)
                    if target.kind == "issue"
                    else row.detail
                ),
                unchanged=unchanged,
                superseded=cause == "issue_cancelled"
                and await _superseded(session, work_item, request),
                successor=successor,
                retries_used=retries_used,
                blocked_on=request.blocked_on,
                run_cost_usd=usage.estimated_cost_usd,
                run_cost_complete=usage.cost_complete,
                pr_state=pr_state,
                question_round=(
                    await asked_round(session, work_item.id, request.id)
                    if cause == QUESTIONS_ASKED
                    else None
                ),
                work_item_cancelled=work_item.cancelled_at is not None,
                decision=(
                    await asked_decision(session, request.id) if cause == QUESTIONS_ASKED else None
                ),
                waiting_on_answers=(
                    is_waiting_on_answers(
                        request.status,
                        cause,
                        work_item.cancelled_at,
                        round_outstanding=await question_round_outstanding(
                            session, work_item.id, request.id
                        ),
                    )
                    if cause == QUESTIONS_ASKED
                    else True
                ),
            )
            if cause != QUESTIONS_ASKED and await question_unrecorded(
                session, work_item.id, request.id
            ):
                result += QUESTIONS_UNRECORDED_LINE
            if (
                request.status in {"failed", "expired", "cancelled"}
                and pr_url
                and pr_state in {"open", "merged", "closed"}
            ):
                state = "closed without merging" if pr_state == "closed" else pr_state
                result += f"Pull request: {pr_url} ({state})\n"
            # This request's usage follows the Cause line.
            line = usage_line(usage)
            if line is not None:
                separator = "\n\n" if result.endswith("\n\n") else "\n"
                result = result.rstrip("\n") + separator + line + "\n"
            if request.status == "completed" and pr_url and pr_state == "merged":
                # The factory sends no workflow status transition; this last
                # line is how a Jira or GitLab ticket learns the pull request
                # merged.
                result += f"Pull request merged: {pr_url}\n"
    publishing = (
        await session.scalar(
            select(Publication.id)
            .where(
                Publication.execution_request_id == request.id,
                Publication.status.in_(_PUBLISHING_STATUSES),
            )
            .limit(1)
        )
    ) is not None
    view: PhaseView | None = None
    follow_up_running = (
        result is None
        and request.status == "running"
        and target.kind in {"pull_request", "review_thread"}
    )
    reports: list[ExecutionRequestPhaseReport] = []
    if (
        row.declaration is not None
        or (result is not None and cause == "budget_exceeded")
        or follow_up_running
        or result is None
    ):
        reports = list(
            await session.scalars(
                select(ExecutionRequestPhaseReport)
                .where(ExecutionRequestPhaseReport.execution_request_id == request.id)
                .order_by(ExecutionRequestPhaseReport.id)
            )
        )
        if row.declaration is not None:
            view = phase_view(row.declaration, reports, request.status, cause)
        if result is not None and cause == "budget_exceeded":
            latest_note = next(
                (
                    report
                    for report in reversed(reports)
                    if report.phase != VERIFICATION_PREFLIGHT_PHASE
                    and report.note
                    and report.note.strip()
                ),
                None,
            )
            if latest_note is not None:
                labels = (
                    {phase.id: phase.label for phase in view.phases} if view is not None else {}
                )
                label = labels.get(latest_note.phase, latest_note.phase)
                progress = _inert_line(f"Last progress note: {label}: {latest_note.note}")[:300]
                result += progress + "\n"
    # An unchanged completion answered a question, or a ticket answer settled
    # with no code change: the checklist would show steps that did not run.
    # The card image stays.
    answered = unchanged and request.status == "completed" and cause == "completed"
    if answered or (request.status == "completed" and cause == SETTLED_NO_CHANGE):
        view = None
    progress_line: str | None = None
    if follow_up_running and not any(
        report.phase not in _EARLY_FOLLOW_UP_PHASES for report in reports
    ):
        progress_line = _READING_PULL_REQUEST
    round_outstanding = await question_round_outstanding(session, work_item.id, request.id)
    waiting_on_answers = is_waiting_on_answers(
        request.status,
        cause,
        work_item.cancelled_at,
        round_outstanding=round_outstanding,
    )
    pr_outcome = await pull_request_outcome(session, request.id) if result is not None else None
    pill_label, _color, _live = pill_for(
        request.status,
        publishing,
        retrying=retrying,
        answered=answered,
        waiting_on_answers=waiting_on_answers,
        questions_asked=questions_asked_completion(request.status, cause),
        settled_no_change=request.status == "completed" and cause == SETTLED_NO_CHANGE,
        pr_outcome=pr_outcome,
    )
    pending_count = await session.scalar(
        select(func.count(ExecutionRequest.id)).where(
            ExecutionRequest.work_item_id == work_item.id,
            ExecutionRequest.status == "queued",
        )
    )
    waiting_lines: list[str] = []
    if request.status == "queued":
        waiting_lines.append(
            "This revision is waiting on the current run. It will start when that run finishes."
        )
    elif request.status == "waiting" and request.retry_of_request_id is not None:
        waiting_lines.append(
            retry_state_line(
                dispatch_not_before=retry_state_time(request), blocked_on=request.blocked_on
            )
        )
    if request.status in {"waiting", "running", "cancellation_requested"} and pending_count:
        word = "revision" if pending_count == 1 else "revisions"
        waiting_lines.append(f"{pending_count} {word} waiting on this run.")
    waiting_line = " ".join(waiting_lines) or None
    transition = await session.scalar(
        select(FactoryBaseTransition)
        .where(
            FactoryBaseTransition.work_item_id == work_item.id,
        )
        .order_by(FactoryBaseTransition.committer_time.desc())
        .limit(1)
    )
    base = forges_registry(settings).card_base_url
    card_url = (
        None if progress_line or not base else f"{base}/v1/factory/cards/{row.card_token}.svg"
    )
    live_summary: str | None = None
    if result is None:
        current_view = view or phase_view(
            {"phases": [], "loops": []}, reports, request.status, cause
        )
        latest_live_note = next(
            (
                report
                for report in reversed(reports)
                if report.phase != VERIFICATION_PREFLIGHT_PHASE
                and report.note
                and report.note.strip()
            ),
            None,
        )
        state_line, update_line = live_lines(
            status=request.status,
            publishing=publishing,
            retrying=retrying,
            view=current_view,
            note=latest_live_note.note if latest_live_note is not None else None,
            note_at=latest_live_note.reported_at if latest_live_note is not None else None,
            wait_at=(
                next((r.reported_at for r in reversed(reports) if r.phase == WAIT_CI_PHASE), None)
            ),
            pr_open=bool(pr_url and pr_state == "open"),
        )
        live_summary = (
            f"**{safe_tracker_line(state_line[:120])}**  \n{safe_tracker_line(update_line[:200])}"
        )
    ci_observation = await session.get(FactoryCiObservation, request.id)
    # A successful run (#5832): the comment opens with what was delivered,
    # where to inspect it, the recorded publication and CI state, and the
    # attributed owner and action, before any supporting detail.
    success = result is not None and request.status == "completed" and cause == "completed"
    if result is not None:
        platform_checks: list[tuple[str, str | None, str, str]] = []
        try:
            observations = await read_verification_observations(session, request.id)
        except ValueError:
            observations = []
            platform_checks.append(
                ("Stored preflight evidence", None, "unverified", "platform observed preflight")
            )
        for preflight_observation in observations:
            check = preflight_observation.check or "Declared checks"
            if preflight_observation.delegated_to:
                check += f" (delegated to {preflight_observation.delegated_to})"
            state = {
                "passed": "passed",
                "failed": "failed",
                "unavailable": "unverified",
                "not_declared": "not run",
            }[preflight_observation.outcome]
            platform_checks.append(
                (check, preflight_observation.command, state, "platform observed preflight")
            )
        if ci_observation is not None:
            ci_state = "passed" if ci_observation.status == "completed" else "unverified"
            platform_checks.append(("CI after the run", None, ci_state, "platform observed CI"))
        run_handoff = None
        if row.run_handoff is not None:
            try:
                run_handoff = RunHandoff.model_validate(row.run_handoff)
            except ValueError:
                logger.warning("invalid stored run handoff request=%s", request.id)
        # Only a valid handoff can attribute an answer; without one the lead
        # names the owner and action unknown and no agent text joins it.
        agent_answer = (
            agent_no_change_answer(row.detail)
            if target.kind == "issue"
            and unchanged
            and cause != SETTLED_NO_CHANGE
            and run_handoff is not None
            else None
        )
        if success:
            summary = successful_summary(
                delivered=await _delivered_line(
                    session,
                    work_item,
                    request,
                    unchanged=unchanged,
                    target_kind=target.kind,
                    pr_url=pr_url,
                ),
                publication=(
                    "none recorded for this request"
                    if unchanged
                    else "recorded as succeeded by the platform"
                ),
                checks=await _recorded_checks_line(session, request, ci_observation),
                handoff=run_handoff,
                platform_checks=platform_checks,
                agent_answer=agent_answer,
            )
            result = summary + "\n### Recorded result\n" + result
        elif run_handoff is not None:
            summary = format_handoff(
                run_handoff,
                no_pull_request=cause == "no_pull_request" and target.kind == "issue",
                platform_checks=platform_checks,
            )
            if agent_answer is not None:
                summary += f"**Agent-reported answer:** {agent_answer}\n"
            result = summary + "\n### Recorded result\n" + result
        else:
            summary = fallback_summary(
                platform_checks=platform_checks,
                agent_detail=row.detail if cause in _AGENT_MESSAGE_CAUSES else None,
                agent_answer=agent_answer,
            )
            result = result.rstrip("\n") + ("\n\n" + summary if summary else "")
    # A follow-up on an existing pull request cannot ask (pull_request_open),
    # so it carries the continuing line instead of the investigating line.
    admitted = aliased(ExecutionRequest)
    continuing = bool(
        request.status in {"queued", "waiting", "running", "cancellation_requested"}
        and work_item.publication_lineage_id is not None
        and pr_url
        and await session.scalar(
            select(Publication.id)
            .join(ExecutionRequest, ExecutionRequest.id == Publication.execution_request_id)
            .join(ThreadPublicationLineage, ThreadPublicationLineage.id == Publication.lineage_id)
            .where(
                # A run admitted after the pull request merged is not continuing it.
                or_(
                    ThreadPublicationLineage.status != "merged",
                    ThreadPublicationLineage.updated_at
                    >= select(admitted.created_at)
                    .where(admitted.id == request.id)
                    .scalar_subquery(),
                ),
                Publication.lineage_id == work_item.publication_lineage_id,
                ExecutionRequest.work_item_id == work_item.id,
                ExecutionRequest.sequence < request.sequence,
            )
            .limit(1)
        )
        is not None
    )
    # An answer-started request says the answer was received (#5786), first,
    # even when it continues on an existing pull request or has already
    # settled by its first status sync.
    answer_started = False
    lead_line: str | None = None
    if target.kind == "issue" and request.execution_kind != "publication_recovery":
        answer_started = await _answer_started(session, work_item.id, request.id)
        if request.terminal_at is None and not continuing:
            lead_line = ANSWER_RECEIVED_LINE if answer_started else INVESTIGATING_LINE
    context_lines = []
    if (
        answer_started
        and cause != SETTLED_NO_CHANGE
        and (continuing or lead_line is None or result is not None)
    ):
        context_lines.append(ANSWER_RECEIVED_LINE)
    if continuing:
        context_lines.append(f"Continuing on the existing pull request: {pr_url}")
    awaiting_answer = round_outstanding and work_item.cancelled_at is None
    answer_text: str | None = None
    if awaiting_answer and result is None:
        pending_decision = await asked_decision(session, request.id)
        if pending_decision is not None:
            answer_text = pending_decision.result_text(work_item_cancelled=False, waiting=True)
        else:
            answer_text = result_section(
                QUESTIONS_ASKED,
                pr_url=None,
                question_round=await asked_round(session, work_item.id, request.id),
            )
    first_line_pr_url = None
    if pr_outcome is not None:
        first_line_pr_url = linked_pr_url
    elif cause == "completed" and request.status == "completed" and not unchanged:
        first_line_pr_url = pr_url
    opened_unapproved = (
        success
        and not unchanged
        and pr_state == "open"
        and await session.scalar(
            select(Publication.id)
            .where(
                Publication.lineage_id == work_item.publication_lineage_id,
                Publication.status == "succeeded",
                Publication.body.startswith(UNAPPROVED_DRAFT_LINE, autoescape=True),
            )
            .limit(1)
        )
        is not None
    )
    body = status_body(
        request_id=row.execution_request_id,
        card_url=card_url,
        pill_label=pill_label,
        phase_view=view,
        result=result,
        final=result is not None
        and (cause != QUESTIONS_ASKED or work_item.cancelled_at is not None),
        pr_url=first_line_pr_url,
        awaiting_answer=awaiting_answer,
        paused_for_upgrade=paused_for_upgrade,
        waiting_line=waiting_line,
        base_line=render_base_line(work_item, transition),
        progress_line=progress_line,
        live_summary=live_summary,
        lead_line=lead_line,
        context_line="\n\n".join(context_lines) or None,
        answer_text=answer_text,
        pr_outcome=pr_outcome,
        opened_unapproved=opened_unapproved,
        settled_no_change=request.status == "completed" and cause == SETTLED_NO_CHANGE,
    )
    if ci_observation is not None and not success:
        until = ci_observation.expires_at.astimezone(UTC).strftime("%Y-%m-%d %H:%M:%S UTC")
        if ci_observation.status == "observing":
            line = f"Checks are still being watched until {until}."
        elif ci_observation.status == "completed" and ci_observation.observed_at is not None:
            when = ci_observation.observed_at.astimezone(UTC).strftime("%Y-%m-%d %H:%M:%S UTC")
            line = (
                f"Checks passed on head {code_span(ci_observation.head_sha)}, "
                f"observed at {when} after the run ended."
            )
        elif ci_observation.status == "expired":
            line = "Checks were not verified within 24 hours."
        else:
            line = f"Checks were not verified: {code_span(ci_observation.reason or 'invalidated')}."
        before, separator, after = body.rpartition("\n\n</details>")
        body = f"{before}\n\n{line}{separator}{after}"
    mention = github_status_mention(settings, work_item.tracker_kind)
    if mention is not None and target.kind == "issue":
        body = append_github_ask_line(body, mention, "issue")
    elif mention is not None and target.kind in {"pull_request", "review_thread"}:
        body = append_github_ask_line(body, mention, "pull_request")
    return body


async def _superseded(
    session: AsyncSession, work_item: WorkItem, request: ExecutionRequest
) -> bool:
    """A relabel replaced this run: a later request exists or is pending."""

    if work_item.readmit_request_id is not None:
        return True
    later = await session.scalar(
        select(ExecutionRequest.id)
        .where(
            ExecutionRequest.work_item_id == work_item.id,
            ExecutionRequest.sequence > request.sequence,
        )
        .limit(1)
    )
    return later is not None


async def _sync_labels(tracker: Tracker, claim: _StatusClaim) -> int:
    """Add the desired state label and remove the others, on the issue.

    Only the state labels are ever written. Legacy deletes stay
    unconditional: a new request starts with applied_label NULL, and the issue
    may still carry a legacy name. A refused write is logged and given up; any
    other failure is retried next pass.
    """

    row = claim.row
    if row.applied_label == "":
        return 0
    desired = desired_label(
        claim.status,
        cause=claim.cause,
        pr_state=claim.pr_state,
        work_item_cancelled=claim.work_item_cancelled,
    )
    if row.applied_label == desired:
        return 0
    issue = claim.tracker_issue
    remove = [name for name in (*STATE_LABELS, *LEGACY_STATE_LABELS) if name != desired]
    try:
        await tracker.set_state_label(issue, add=desired or None, remove=remove)
    except ForgeError:
        return 0
    row.applied_label = desired
    return 1


async def _clock(session: AsyncSession) -> Any:
    return await session.scalar(select(func.clock_timestamp()))
