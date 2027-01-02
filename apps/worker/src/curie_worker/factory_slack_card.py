"""The one live progress card of a factory WorkItem's Slack thread (#5715).

A pure renderer: the progress lane reads the records, this module turns them
into the channel neutral message the reply wire 1.3 replace edit carries. The
Slack sink renders that message as Block Kit: the header, one section for the
body (the issue, who started it, the checklist and the outcome sentence), a
link button and a context line with the elapsed time. The message ``text`` is
both that body and the notification fallback, because the 1.3 message has one
text field.

Steps are the bundle's declared stages through ``phase_view``, the same view
the GitHub status comment renders. Every untrusted value (titles, notes,
logins) is escaped so it can neither mention anyone nor add a link.
"""

from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime
from typing import Final, Literal

from channel_protocol import MESSAGE_VERSION, MessageLink, OutboundMessage
from curie_internal.factory_cause import (
    NOTICE_HEADLINES,
    NOTICE_PULL_REQUEST_ASKS,
    NOTICE_TICKET_ASKS,
    PERSONAL_RESUME_STEPS,
    RESTART_CAUSES,
    cause_text,
    notice_cause_text,
    stop_cause,
)
from curie_internal.factory_draft import REVIEW_NOT_APPROVED
from curie_internal.factory_phase_view import WAIT_CI_PHASE, PhaseView, phase_view

from . import factory_slack_marks as marks
from .factory_slack_marks import marked

CardState = Literal[
    "starting", "working", "needs a person", "finished", "stopped", "waiting on answers"
]

# What the card's header starts with in each state.
_STATE_MARKS: Final[dict[CardState, str]] = {
    "starting": marks.STARTED,
    "working": marks.WORKING,
    "needs a person": marks.ACT,
    "finished": marks.DONE,
    "stopped": marks.CANCELED,
    "waiting on answers": marks.QUESTION,
}

_TEXT_MAX: Final = 2000
_NOTE_MAX: Final = 100
_TITLE_MAX: Final = 200
_LINK_LABEL_MAX: Final = 75
# What a thread shows of a question round. A phone shows it without much scrolling.
_QUESTIONS_SHOWN: Final = 3
_QUESTION_MAX: Final = 500
_QUESTION_LINES: Final = 8
# Where a sentence starts that names the choice the run recommends.
_RECOMMENDS: Final = re.compile(
    r"(?:^|(?<=[.?!;] ))(?=[^.?!;\n]*\b[Rr]ecommend)", re.MULTILINE
)
_MARKS: Final[dict[str, str]] = {
    "done": ":white_check_mark:",
    "current": ":arrows_counterclockwise:",
    "pending": ":white_circle:",
    "blocked": ":warning:",
    "redo": ":repeat:",
}
# A Slack user id as the dispatcher verified it; anything else is not mentioned.
_SLACK_USER: Final = re.compile(r"^[UW][A-Z0-9]{2,}$")
# Control characters, and the invisible ones that reorder or hide the text around them.
_HIDDEN: Final = re.compile(
    r"[\x00-\x1f\x7f-\x9f\u034f\u061c\u115f\u1160\u200b\u200e\u200f\u202a-\u202e"
    r"\u2060-\u2069\u3164\ufeff\uffa0\U000e0000-\U000e01ef]"
)
# What Slack turns into a mention, a channel link or a web link by itself: "@name",
# "#name", "scheme://" and "name.tld". A "mrkdwn" text object does so unless its
# ``verbatim`` is true, and the gateway sends the default, false.
# https://docs.slack.dev/reference/block-kit/composition-objects/text-object
# The last two branches keep the gateway from reading "**" as Markdown bold, which
# would rewrite a path such as "**/*.py", and "```" as the start of a code block.
_AUTO_LINKED: Final = re.compile(r"[@#](?=\w)|:(?=//)|(?<=\w)\.(?=[^\W\d_])|\*(?=\*)|`(?=``)")
_ZERO_WIDTH_SPACE: Final = "\u200b"
_NEEDS_HELP: Final = "This run needs your help to continue."
_SEE_TICKET: Final = "Please see the ticket for the details and a suggested next step"
_NEEDS_A_PERSON: Final = frozenset({"failed", "expired"})


def escaped(value: object, *, limit: int = _TEXT_MAX) -> str:
    """``value`` with nothing live in Slack mrkdwn: no mention, link or markup link.

    Slack's three control characters are escaped, and ``](`` is broken so the
    sink's Markdown conversion cannot turn ``[text](url)`` into a link.
    """

    raw = " ".join(str(value).split())
    bounded = raw if len(raw) <= limit else raw[: limit - 3] + "..."
    return (
        bounded.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;").replace("](", "] (")
    )


def inert_title(title: str) -> str:
    """An untrusted issue title as one bounded line with no live mention or link.

    ``escaped`` keeps the title from using Slack's own markup. A zero width
    space after each character that starts an automatic mention or link keeps
    Slack from adding one by itself.
    """

    return _inert(_visible_line(title), limit=_TITLE_MAX)


def _visible_line(value: str) -> str:
    """``value`` as one line without hidden characters.

    The link break is made here, before any cut, so the space it adds counts.
    """

    return _HIDDEN.sub("", " ".join(value.split())).replace("](", "] (")


def _inert(line: str, *, limit: int = _TEXT_MAX) -> str:
    return _AUTO_LINKED.sub(
        lambda found: found.group() + _ZERO_WIDTH_SPACE, escaped(line, limit=limit)
    )


def _shortened(question: str) -> list[str]:
    """``question`` in few lines of at most `_QUESTION_MAX` characters in all.

    Its longest lines are cut first, so every choice on a line of its own still
    shows. A recommendation inside one long line gets a line for the same reason.
    """

    lines = question.split("\n")
    if len(lines) > _QUESTION_LINES:
        lines = [*lines[: _QUESTION_LINES - 1], "..."]
    if len(question) > _QUESTION_MAX and len(lines) == 1:
        start = max((found.start() for found in _RECOMMENDS.finditer(question)), default=0)
        lines = [line for line in (question[:start].rstrip(), question[start:]) if line]
    room = _QUESTION_MAX - (len(lines) - 1)
    limit = next(n for n in range(room, 0, -1) if sum(min(len(x), n) for x in lines) <= room)
    return [x if len(x) <= limit else x[: limit - 3].rstrip() + "..." for x in lines]


def _question_list(questions: Sequence[str]) -> str:
    """The first questions of a round as a numbered list, short enough for a phone.

    They are untrusted text, so each line is inert like `inert_title`. A
    question keeps its own lines, which may be its choices.
    """

    lines = []
    for number, question in enumerate(questions[:_QUESTIONS_SHOWN], start=1):
        visible = "\n".join(filter(None, map(_visible_line, question.splitlines())))
        first, *rest = _shortened(visible)
        lines.append(f"{number}. {_inert(first)}")
        lines.extend(f"   {_inert(line)}" for line in rest)
    more = len(questions) - _QUESTIONS_SHOWN
    if more == 1:
        lines.append("There's 1 more question on the ticket.")
    elif more > 1:
        lines.append(f"There are {more} more questions on the ticket.")
    return "\n".join(lines)


def mention(user: str | None) -> str | None:
    """``<@user>`` for a well formed Slack user id, else None."""

    if user and _SLACK_USER.fullmatch(user):
        return f"<@{user}>"
    return None


def _http(url: str | None) -> str | None:
    if url and (url.startswith("https://") or url.startswith("http://")):
        return url
    return None


def _sentence(value: str) -> str:
    return value[:1].upper() + value[1:] if value else value


@dataclass(frozen=True)
class CardReport:
    """One phase report of the shown request, in report id order."""

    id: int | None
    phase: str
    loop_round: int | None
    note: str | None


@dataclass(frozen=True)
class CardSubject:
    """The WorkItem facts that do not change between requests."""

    repository: str
    issue_label: str
    issue_title: str | None
    issue_url: str | None
    requester_slack_user: str | None
    requester_login: str | None


@dataclass(frozen=True)
class CardRequest:
    """The shown request: the latest one at or after the thread's first sequence.

    ``pr_number``, ``pr_url``, ``pr_title`` and ``published_at`` are set only
    when a publication of this request succeeded, so a later request on the
    same pull request is not finished by its predecessor's publication.
    """

    status: str
    terminal_cause: str | None
    first: bool
    declaration: dict[str, object] | None
    reports: tuple[CardReport, ...]
    started_at: datetime
    terminal_at: datetime | None
    published_at: datetime | None
    pr_number: int | None
    pr_url: str | None
    pr_title: str | None
    # Whether this personal run's enrollment is still active at its generation.
    # The card sentence follows the recorded terminal cause, not this flag.
    plan_still_connected: bool = False
    personal: bool = False
    # The work item was cancelled after a questions run. The card then stops
    # instead of saying the run is waiting on an answer.
    work_item_cancelled: bool = False
    # Whether this thread takes the answers too, and not only the ticket.
    answer_here: bool = False
    # Whether a mention in this thread starts a stopped run again.
    restart_here: bool = False
    # The recorded failure text. It only tells which budget limit was reached.
    detail: str | None = None


def _view(request: CardRequest) -> PhaseView | None:
    if request.declaration is None:
        return None
    return phase_view(request.declaration, request.reports, request.status, request.terminal_cause)


def _completed_state(terminal_cause: str | None, work_item_cancelled: bool) -> CardState:
    if terminal_cause == "questions_asked":
        return "stopped" if work_item_cancelled else "waiting on answers"
    return "finished"


def card_state(request: CardRequest, view: PhaseView | None) -> CardState:
    """The header word for the shown request."""

    if request.status == "cancelled":
        return "stopped"
    if request.status in _NEEDS_A_PERSON:
        return "needs a person"
    if request.status == "completed":
        return _completed_state(request.terminal_cause, request.work_item_cancelled)
    published = request.pr_url is not None
    if published and (view is None or view.current == WAIT_CI_PHASE):
        return "finished"
    if request.status in ("queued", "waiting") and request.first and not request.reports:
        return "starting"
    return "working"


def _ci(view: PhaseView | None) -> str:
    if view is None:
        return "CI is still running."
    stage = next(
        (slot for slot in view.stages if WAIT_CI_PHASE in slot.phase_ids),
        None,
    )
    if stage is None or stage.state == "done":
        return "CI passed."
    if stage.state in ("blocked", "redo"):
        return "CI failed."
    return "CI is still running."


def _checklist(request: CardRequest, view: PhaseView) -> list[str]:
    lines = []
    for stage in view.stages:
        notes = [
            report.note
            for report in sorted(request.reports, key=lambda report: report.id or 0)
            if report.phase in stage.phase_ids and report.note
        ]
        detail_parts = []
        if notes:
            detail_parts.append(escaped(notes[-1], limit=_NOTE_MAX))
        rounds = [
            loop.round for loop in view.loops if loop.stage_review == stage.id and loop.round > 1
        ]
        if rounds:
            detail_parts.append(f"round {max(rounds)}")
        line = f"{_MARKS[stage.state]} {escaped(stage.label, limit=_TITLE_MAX)}"
        if detail_parts:
            line += f" _{' · '.join(detail_parts)}_"
        lines.append(line)
    return lines


def _clock(seconds: float) -> str:
    whole = max(0, int(seconds))
    return f"{whole // 60}m {whole % 60:02d}s"


def _footer(state: CardState, request: CardRequest, now: datetime) -> str:
    if state == "finished":
        end = request.published_at or request.terminal_at or now
        return f"Finished in {_clock((end - request.started_at).total_seconds())}"
    if state == "waiting on answers":
        end = request.terminal_at or now
        return f"Waiting on answers after {_clock((end - request.started_at).total_seconds())}"
    if state in ("stopped", "needs a person"):
        end = request.terminal_at or now
        return f"Stopped after {_clock((end - request.started_at).total_seconds())}"
    minutes = max(0, int((now - request.started_at).total_seconds()) // 60)
    return f"Running for {minutes} min"


def _issue_line(subject: CardSubject) -> str:
    title = escaped(subject.issue_title, limit=_TITLE_MAX) if subject.issue_title else ""
    label = escaped(subject.issue_label, limit=_TITLE_MAX)
    shown = f"{label} {title}".strip()
    url = _http(subject.issue_url)
    if url is None:
        return shown
    return f"<{escaped(url).replace('|', '%7C')}|{shown}>"


def _started_by(subject: CardSubject) -> str:
    who = mention(subject.requester_slack_user)
    if who is None and subject.requester_login:
        who = escaped(subject.requester_login, limit=_TITLE_MAX)
    repository = escaped(subject.repository, limit=_TITLE_MAX).replace("`", "'")
    line = f"`{repository}`"
    if who:
        line += f" · Started by {who}"
    return line


@dataclass(frozen=True)
class CardRender:
    """One render of the card: its message, state, and digest.

    ``final`` is a state that is always sent at once: finished, stopped or
    needs a person. A live render waits for the edit spacing.
    """

    message: OutboundMessage
    state: CardState
    digest: str

    @property
    def final(self) -> bool:
        return self.state not in ("starting", "working")


def render_card(subject: CardSubject, request: CardRequest, *, now: datetime) -> CardRender:
    """The card for the shown request at ``now``."""

    view = _view(request)
    state = card_state(request, view)
    body = [_issue_line(subject), _started_by(subject)]
    if view is not None and view.stages:
        body.append("")
        body.extend(_checklist(request, view))
    links: list[MessageLink] = []
    if state == "finished" and request.pr_url is not None:
        number = f"#{request.pr_number}" if request.pr_number is not None else ""
        title = escaped(request.pr_title, limit=_TITLE_MAX) if request.pr_title else ""
        opened = f"Opened pull request {number}".rstrip()
        summary = f"{opened}: {title}." if title else f"{opened}."
        body.extend(["", f"*Done.* {summary} {_ci(view)}"])
        url = _http(request.pr_url)
        if url is not None:
            label = f"View pull request {number}".rstrip()
            links.append(MessageLink(label=label[:_LINK_LABEL_MAX], url=url))
    elif state == "needs a person":
        # A recorded personal provider rejection stays the rejection sentence
        # after the owner reconnects. A recorded enrollment fence stays the
        # fence sentence. Service mode keeps the shared cause sentence.
        # The notify reply keeps the shared cause sentence (#5720).
        if request.terminal_cause == "authentication_required" and request.personal:
            sentence = f"Your Claude plan was rejected. {PERSONAL_RESUME_STEPS}"
        else:
            cause = stop_cause(request.terminal_cause, request.detail)
            sentence = _sentence(cause_text(str(cause or "")))
        body.extend(["", f"*Needs a person.* {escaped(sentence)}"])
        if request.restart_here and request.terminal_cause in RESTART_CAUSES:
            body.append(_RESTART_HERE)
        draft_url = _http(request.pr_url)
        if request.terminal_cause == REVIEW_NOT_APPROVED and draft_url is not None:
            label = f"View draft pull request #{request.pr_number}"
            links.append(MessageLink(label=label[:_LINK_LABEL_MAX], url=draft_url))
        url = _http(subject.issue_url)
        if url is not None:
            label = f"View issue {subject.issue_label}"
            links.append(MessageLink(label=label[:_LINK_LABEL_MAX], url=url))
    elif state == "waiting on answers":
        where = "Please reply on the ticket to continue."
        if request.answer_here:
            where = f"{where} {_ANSWER_HERE}"
        body.extend(["", f"*Waiting for an answer.* {where}"])
        url = _http(subject.issue_url)
        if url is not None:
            label = f"View issue {subject.issue_label}"
            links.append(MessageLink(label=label[:_LINK_LABEL_MAX], url=url))
    elif state == "stopped" and request.terminal_cause == "questions_asked":
        body.extend(
            [
                "",
                "Questions were asked. The factory label was removed, so an answer starts nothing.",
            ]
        )
    message = OutboundMessage(
        version=MESSAGE_VERSION,
        header=marked(_STATE_MARKS[state], f"Factory run: {state}"),
        text="\n".join(body),
        links=links,
        footer=_footer(state, request, now),
    )
    canonical = json.dumps(message.model_dump(mode="json"), sort_keys=True)
    return CardRender(message, state, hashlib.sha256(canonical.encode()).hexdigest())


def starting_text(subject: CardSubject) -> str:
    """The card's first post, before the first edit renders the blocks."""

    title = escaped(subject.issue_title, limit=_TITLE_MAX) if subject.issue_title else ""
    started = f"Factory run starting: {escaped(subject.issue_label)} {title}".strip()
    return marked(marks.STARTED, started)


# How to answer in the thread. It says that the reply leaves Slack, since the
# ticket can have other readers than the channel.
_ANSWER_HERE: Final = (
    "You can also answer here. Please mention this app in a reply with your answer, "
    "and it will be copied to the ticket."
)

# How to restart a stopped run in the thread, after a text that explains the label.
_RESTART_HERE: Final = (
    "You can also restart here, without changing the label. Please mention this app in a reply "
    'with only the word "restart".'
)


_ANSWER_THERE: Final = "Please answer it there, and the work will continue"


def _ask(line: str, url: str) -> str:
    """A request, with its link on the next line when the message may show one."""

    return f"{line}:\n{escaped(url)}" if url else f"{line}."


def _stop_notice(
    cause: str,
    *,
    where: str = "",
    issue_url: str = "",
    pull_url: str = "",
    restart_here: bool = False,
) -> str:
    """What happened to a stopped run, what to do, and the link to do it.

    ``restart_here`` adds how to restart in the thread, only where that works and
    only to a text that asks for the label again.
    """

    happened = notice_cause_text(cause)
    # A cause that only ends a run with a pull request already says where it stopped.
    general = cause not in NOTICE_HEADLINES and (
        cause not in NOTICE_PULL_REQUEST_ASKS or cause in NOTICE_TICKET_ASKS
    )
    if general and where:
        if cause == "no_pull_request" and not pull_url:
            happened = f"It stopped {where}, so there's no pull request yet."
        elif cause == "no_pull_request":
            happened = f"It stopped {where}."
        else:
            happened = f"It stopped {where}. {happened}"
    lines = [NOTICE_HEADLINES.get(cause, _NEEDS_HELP), escaped(happened)]
    if pull_url and cause in NOTICE_PULL_REQUEST_ASKS:
        lines.append(_ask(NOTICE_PULL_REQUEST_ASKS[cause], pull_url))
        return "\n".join(lines)
    if pull_url:
        lines.append(f"The pull request is still open: {escaped(pull_url)}")
    lines.append(_ask(NOTICE_TICKET_ASKS.get(cause, _SEE_TICKET), issue_url))
    if restart_here and cause in RESTART_CAUSES:
        lines.append(_RESTART_HERE)
    return "\n".join(lines)


def needs_person_text(user: str | None, cause: str | None, *, restart_here: bool = False) -> str:
    """The one notify reply for a request that needs a person."""

    notice = _stop_notice(str(cause or ""), restart_here=restart_here)
    return marked(marks.ACT, notice, to=mention(user))


def public_stop_text(
    phase: str | None,
    loop_round: int | None,
    cause: str | None,
    *,
    issue_url: str,
    pull_url: str,
    restart_here: bool = False,
    user: str | None = None,
) -> str:
    """Why a public run stopped, from its last reported step and its recorded cause only.

    ``issue_url`` and ``pull_url`` are set only for a repository the API verified
    as shareable. Without them the message names no repository and carries no URL.
    """

    _, where = _PUBLIC_STAGES.get(phase or "", ("", ""))
    if where and loop_round is not None:
        where += f" (round {loop_round})"
    notice = _stop_notice(
        str(cause or ""),
        where=where,
        issue_url=issue_url,
        pull_url=pull_url,
        restart_here=restart_here,
    )
    return marked(marks.ACT, notice, to=mention(user))


def question_text(user: str | None, issue_url: str = "", *, answer_here: bool = False) -> str:
    """The one notify reply for a request that asked questions on its ticket.

    ``answer_here`` adds how to answer in the thread, only where that works.
    """

    notice = f"There's a question for you on this ticket.\n{_ask(_ANSWER_THERE, issue_url)}"
    if answer_here:
        notice = f"{notice}\n{_ANSWER_HERE}"
    return marked(marks.QUESTION, notice, to=mention(user))


def with_questions(posted: str, issue_url: str, questions: Sequence[str]) -> str:
    """A posted `question_text` that also shows the questions.

    Only for a repository the API verified as public. The posted sentences stay
    as they are; the ticket's link is added when the first message had none.
    """

    opening, _, ask = posted.partition("\n")
    ask = ask.replace(f"{_ANSWER_THERE}.", _ask(_ANSWER_THERE, issue_url), 1)
    return f"{opening}\n\n{_question_list(questions)}\n\n{ask}"


_READY: Final = "The pull request is ready for you to review"


def ready_text(user: str | None, url: str) -> str:
    """The one notify reply for a request whose pull request is open."""

    return marked(marks.DONE, _ask(_READY, url), to=mention(user))


# Why a run that asked for a person needs nobody any more, by its recorded state.
HELP_OVER_WORKING: Final = "working"
HELP_OVER_ANSWERED: Final = "answered"
HELP_OVER_CHECKS_PASSED: Final = "checks_passed"
HELP_OVER_MERGED: Final = "merged"
HELP_OVER_CLOSED: Final = "closed"
HELP_OVER_CANCELLED: Final = "cancelled"
_NO_LONGER: Final = "This run no longer needs your help."
_HELP_OVER_TEXT: Final[dict[str, str]] = {
    HELP_OVER_WORKING: (
        f"{_NO_LONGER} It's working again, and you'll get a message here when the pull request is "
        "ready."
    ),
    HELP_OVER_ANSWERED: (
        "The question on this ticket has been answered. The work is continuing, and there's "
        "nothing you need to do right now."
    ),
    HELP_OVER_MERGED: f"{_NO_LONGER} The pull request was merged successfully. {marks.DONE}",
    HELP_OVER_CLOSED: (f"{_NO_LONGER} The pull request was closed, so there's nothing left to do."),
    HELP_OVER_CANCELLED: (
        f"{_NO_LONGER} The ticket was closed or its factory label was removed, so there's nothing "
        "left to do."
    ),
}


def help_over_text(state: str, pull_url: str) -> str:
    """The one reply after a call for help that nobody has to answer any more.

    It mentions no one, because there is nothing to do. ``pull_url`` is empty
    where the message may not show it.
    """

    if state == HELP_OVER_CHECKS_PASSED:
        over = (
            "This run no longer needs your help to continue. The pull request's checks have passed."
        )
        return f"{marked(marks.NOTHING_TO_DO, over)}\n{ready_text(None, pull_url)}"
    return marked(marks.NOTHING_TO_DO, _HELP_OVER_TEXT[state])


# The latest status of a run, which the first message of its thread ends with.
ROOT_WORKING: Final = "working"
ROOT_NEEDS_HELP: Final = "needs_help"
ROOT_QUESTION: Final = "question"
ROOT_READY: Final = "ready"
ROOT_MERGED: Final = "merged"
ROOT_CLOSED: Final = "closed"
ROOT_CANCELED: Final = "canceled"
_SEE_THREAD: Final = "Please see this thread for details."
_ROOT_STATUS_TEXT: Final[dict[str, str]] = {
    ROOT_WORKING: f"{marks.WORKING} In progress",
    ROOT_NEEDS_HELP: f"{marks.ACT} Needs help\n{_SEE_THREAD}",
    ROOT_QUESTION: f"{marks.QUESTION} Waiting for an answer\n{_SEE_THREAD}",
    ROOT_READY: f"{marks.DONE} Ready for review",
    ROOT_MERGED: f"{marks.NOTHING_TO_DO} Merged",
    ROOT_CLOSED: f"{marks.NOTHING_TO_DO} Closed without merging",
    ROOT_CANCELED: f"{marks.CANCELED} Canceled",
}


def with_latest_status(root: str, status: str | None) -> str:
    """The first message of a thread, ending with the run's latest status.

    ``status`` is None for a message an earlier release posted, which has no such line.
    """

    if status is None:
        return root
    return f"{root}\nLatest Status: {_ROOT_STATUS_TEXT[status]}"


def card_reports(rows: Sequence[dict[str, object]]) -> tuple[CardReport, ...]:
    """Phase report rows as the card reads them."""

    reports = []
    for row in rows:
        raw_id = row.get("id")
        raw_round = row.get("loop_round")
        note = row.get("note")
        reports.append(
            CardReport(
                id=int(str(raw_id)) if raw_id is not None else None,
                phase=str(row.get("phase") or ""),
                loop_round=int(str(raw_round)) if raw_round is not None else None,
                note=str(note) if note is not None else None,
            )
        )
    return tuple(reports)


# Each phase twice: to follow "In progress:", and to follow "It stopped".
_PUBLIC_STAGES = {
    "read_issue": ("reading the ticket", "while reading the ticket"),
    "investigate": ("investigating the problem", "while investigating the problem"),
    "pin_criteria": ("planning", "during planning"),
    "plan_review": ("reviewing the plan", "during the plan review"),
    "failing_test": ("writing a test", "while writing a test"),
    "plan": ("planning", "during planning"),
    "implement": ("writing the change", "while writing the change"),
    "review_diff": ("reviewing the change", "during review"),
    "test": ("testing", "during testing"),
    "publish": ("opening the pull request", "while opening the pull request"),
    "wait_ci": ("waiting for the checks", "while waiting for the checks"),
}
PUBLIC_STARTING_TEXT: Final = (
    f"{marks.STARTED} "
    "Work on this ticket has started. You'll get a message here when the pull request is ready, "
    "or if your help is needed."
)
_PUBLIC_LINES: dict[str, str] = {
    "starting": PUBLIC_STARTING_TEXT,
    "working": f"{marks.WORKING} In progress.",
    "needs a person": f"{marks.PAUSED} Paused. Please see the message below.",
    "finished": f"{marks.DONE} Finished.",
    "stopped": f"{marks.CANCELED} This run was canceled. There's nothing you need to do.",
    # A question notice follows only when the asked person is linked in Slack.
    "waiting on answers": (
        f"{marks.QUESTION} There's a question for you on this ticket. Please answer it there, and "
        "the work will continue."
    ),
}
_PUBLIC_STATES: dict[str, CardState] = {
    "queued": "starting",
    "waiting": "starting",
    "running": "working",
    "failed": "needs a person",
    "expired": "needs a person",
    "cancelled": "stopped",
    "cancellation_requested": "stopped",
}


def render_public_card(
    status: str,
    phase: str | None,
    publication: str,
    *,
    terminal_cause: str | None,
    work_item_cancelled: bool,
    answer_here: bool = False,
) -> CardRender:
    state = (
        _completed_state(terminal_cause, work_item_cancelled)
        if status == "completed"
        else _PUBLIC_STATES.get(status, "working")
    )
    doing, _ = _PUBLIC_STAGES.get(phase or "", ("", ""))
    working = state == "working" and doing
    lines = [f"{marks.WORKING} In progress: {doing}." if working else _PUBLIC_LINES[state]]
    if terminal_cause == "maintenance_refused":
        lines.append(_sentence(cause_text(terminal_cause)))
    if state == "waiting on answers" and answer_here:
        lines.append(_ANSWER_HERE)
    if publication:
        lines.append(publication)
    message = OutboundMessage(version=MESSAGE_VERSION, text="\n".join(lines))
    return CardRender(message, state, hashlib.sha256(message.text.encode()).hexdigest())


__all__ = [
    "HELP_OVER_ANSWERED",
    "HELP_OVER_CANCELLED",
    "HELP_OVER_CHECKS_PASSED",
    "HELP_OVER_CLOSED",
    "HELP_OVER_MERGED",
    "HELP_OVER_WORKING",
    "PUBLIC_STARTING_TEXT",
    "ROOT_CANCELED",
    "ROOT_CLOSED",
    "ROOT_MERGED",
    "ROOT_NEEDS_HELP",
    "ROOT_QUESTION",
    "ROOT_READY",
    "ROOT_WORKING",
    "CardRender",
    "CardReport",
    "CardRequest",
    "CardState",
    "CardSubject",
    "card_reports",
    "card_state",
    "escaped",
    "help_over_text",
    "inert_title",
    "mention",
    "needs_person_text",
    "public_stop_text",
    "question_text",
    "ready_text",
    "render_card",
    "render_public_card",
    "starting_text",
    "with_latest_status",
    "with_questions",
]
