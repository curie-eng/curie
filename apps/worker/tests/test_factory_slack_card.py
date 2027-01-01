"""Pure renders of terminal factory Slack cards."""

from dataclasses import replace
from datetime import UTC, datetime

import pytest
from curie_internal.factory_cause import RESTART_CAUSES, SETTLED_NO_CHANGE
from curie_worker.factory_slack_card import (
    CardReport,
    CardRequest,
    CardSubject,
    card_state,
    inert_title,
    needs_person_text,
    public_stop_text,
    question_text,
    render_card,
    render_public_card,
    with_questions,
)

_NOW = datetime(2026, 11, 23, 12, 0, tzinfo=UTC)


def _subject() -> CardSubject:
    return CardSubject(
        repository="acme/widgets",
        issue_label="#7",
        issue_title="Fix the greeting",
        issue_url="https://github.com/acme/widgets/issues/7",
        requester_slack_user=None,
        requester_login=None,
    )


def _request(
    *,
    terminal_cause: str = "questions_asked",
    work_item_cancelled: bool = False,
    declaration: dict[str, object] | None = None,
    reports: tuple[CardReport, ...] | None = None,
    pr_number: int | None = None,
    pr_url: str | None = None,
    pr_title: str | None = None,
    published_at: datetime | None = None,
) -> CardRequest:
    if declaration is None and terminal_cause == "questions_asked":
        declaration = {
            "phases": [
                {"id": "investigate", "label": "Investigate"},
                {"id": "implement", "label": "Implement"},
                {"id": "publish", "label": "Publish PR"},
                {"id": "wait_ci", "label": "Wait for CI"},
            ],
            "loops": [],
        }
    if reports is None and terminal_cause == "questions_asked":
        reports = (CardReport(id=1, phase="investigate", loop_round=None, note=None),)
    return CardRequest(
        status="completed",
        terminal_cause=terminal_cause,
        first=True,
        declaration=declaration,
        reports=reports or (),
        started_at=_NOW,
        terminal_at=_NOW,
        published_at=published_at,
        pr_number=pr_number,
        pr_url=pr_url,
        pr_title=pr_title,
        work_item_cancelled=work_item_cancelled,
    )


def test_a_questions_only_card_waits_on_answers_and_ticks_only_reported_phases() -> None:
    request = _request()
    rendered = render_card(_subject(), request, now=_NOW)
    assert card_state(request, None) == "waiting on answers"
    assert rendered.state == "waiting on answers"
    assert rendered.message.header == "Factory run: waiting on answers"
    text = rendered.message.text
    assert "Waiting for an answer" in text
    assert "finished" not in rendered.message.header
    assert "Done." not in text
    assert "CI passed" not in text
    assert ":white_check_mark: Investigate" in text
    assert ":white_circle: Implement" in text
    assert ":white_check_mark: Implement" not in text
    assert ":white_check_mark: Publish PR" not in text
    assert ":white_check_mark: Wait for CI" not in text


def test_a_cancelled_questions_card_is_stopped() -> None:
    request = _request(work_item_cancelled=True)
    rendered = render_card(_subject(), request, now=_NOW)
    assert rendered.state == "stopped"
    assert rendered.message.header == "Factory run: stopped"
    text = rendered.message.text
    assert "Waiting for an answer" not in text
    assert "finished" not in rendered.message.header
    assert "Done." not in text
    assert "CI passed" not in text
    assert "The factory label was removed" in text


def test_a_published_completion_stays_finished() -> None:
    request = _request(
        terminal_cause="completed",
        pr_number=12,
        pr_url="https://github.com/acme/widgets/pull/12",
        pr_title="Fix the greeting",
        published_at=_NOW,
    )
    rendered = render_card(_subject(), request, now=_NOW)
    assert rendered.state == "finished"
    assert rendered.message.header == "Factory run: finished"
    assert "Done." in rendered.message.text
    assert "Waiting for an answer" not in rendered.message.text


def test_a_refused_maintenance_card_names_the_failure() -> None:
    request = replace(_request(terminal_cause="maintenance_refused"), status="failed")

    rendered = render_card(_subject(), request, now=_NOW)

    assert rendered.state == "needs a person"
    assert "Maintenance repair was refused before it started." in rendered.message.text


def test_a_public_stop_names_the_review_round() -> None:
    message = public_stop_text("review_diff", 5, "no_pull_request", issue_url="", pull_url="")

    assert message == (
        "This run needs your help to continue.\n"
        "It stopped during review (round 5), so there's no pull request yet.\n"
        "Please see the ticket for the details and a suggested next step."
    )


def test_a_public_stop_never_repeats_an_unknown_phase_or_cause() -> None:
    message = public_stop_text("private-phase", 2, "private-cause", issue_url="", pull_url="")

    assert message.startswith(
        "This run needs your help to continue.\n"
        "Reason: the run stopped for a reason Curie did not recognize."
    )
    assert "private" not in message


_ISSUE = "https://github.com/acme/widgets/issues/8"
_PULL = "https://github.com/acme/widgets/pull/12"


def test_a_checks_stop_asks_for_a_look_at_the_pull_request() -> None:
    message = public_stop_text("wait_ci", None, "ci_failed", issue_url=_ISSUE, pull_url=_PULL)

    assert message == (
        "This run needs your help to continue.\n"
        "The pull request is open, but some checks still fail after 3 rounds of fixes.\n"
        f"Please take a look at the pull request:\n{_PULL}"
    )


def test_a_checks_stop_without_a_shareable_link_points_to_the_ticket() -> None:
    message = public_stop_text("wait_ci", None, "ci_failed", issue_url="", pull_url="")

    assert message.endswith("Please see the ticket for the details and a suggested next step.")
    assert "http" not in message


def test_a_stopped_revision_never_says_there_is_no_pull_request() -> None:
    message = public_stop_text(
        "review_diff", 2, "no_pull_request", issue_url=_ISSUE, pull_url=_PULL
    )

    assert "no pull request yet" not in message
    assert f"The pull request is still open: {_PULL}" in message
    assert message.endswith(_ISSUE)


def test_a_question_names_the_place_to_answer() -> None:
    assert question_text("U0EXAMPLE1", _ISSUE) == (
        "<@U0EXAMPLE1> There's a question for you on this ticket.\n"
        f"Please answer it there, and the work will continue:\n{_ISSUE}"
    )


def test_an_unapproved_draft_asks_for_a_person_and_links_the_draft() -> None:
    message = public_stop_text(
        "publish", None, "review_not_approved", issue_url=_ISSUE, pull_url=_PULL
    )

    assert message == (
        "This run needs your help to continue.\n"
        "A draft pull request is open, but review did not approve it. The open findings are at "
        "the top of its description.\n"
        "Please fix them there, ask for the fix in a comment on the pull request, or close it:\n"
        f"{_PULL}"
    )

    request = replace(
        _request(terminal_cause="review_not_approved", pr_number=12, pr_url=_PULL),
        status="failed",
    )
    rendered = render_card(_subject(), request, now=_NOW)
    assert rendered.state == "needs a person"
    assert "Review did not approve the change" in rendered.message.text
    assert [link.url for link in rendered.message.links] == [
        _PULL,
        "https://github.com/acme/widgets/issues/7",
    ]


@pytest.mark.parametrize(
    ("title", "shown"),
    [
        ("Fix the greeting", "Fix the greeting"),
        ("Prepare v0.18.7 (#42) for A & B", "Prepare v0.18.7 (#\u200b42) for A &amp; B"),
        ("Match **/*.py", "Match *\u200b*/*.py"),
        ("Rename main.py", "Rename main.\u200bpy"),
        ("Two\r\nlines\tand\u2028more", "Two lines and more"),
        ("<!channel> @here", "&lt;!channel&gt; @\u200bhere"),
        ("[a](https://b.example)", "[a] (https:\u200b//b.\u200bexample)"),
        # The hidden character must not shield the Markdown link from the escape.
        ("[a]\u200b(b)", "[a] (b)"),
        ("\u202egnp.exe", "gnp.\u200bexe"),
        (" \u200b\u202e ", ""),
        ("x" * 256, "x" * 197 + "..."),
        ("](" * 100, "] (" * 65 + "] ..."),
    ],
)
def test_an_untrusted_title_is_one_line_with_nothing_live(title: str, shown: str) -> None:
    assert inert_title(title) == shown


def test_a_question_says_how_to_answer_here_only_where_that_works() -> None:
    here = (
        "You can also answer here. Please mention this app in a reply with your answer, "
        "and it will be copied to the ticket."
    )
    assert question_text(None, _ISSUE, answer_here=True) == (
        "There's a question for you on this ticket.\n"
        f"Please answer it there, and the work will continue:\n{_ISSUE}\n{here}"
    )
    waiting = render_public_card(
        "completed",
        None,
        "",
        terminal_cause="questions_asked",
        work_item_cancelled=False,
        answer_here=True,
    )
    assert waiting.message.text.endswith(f"and the work will continue.\n{here}")
    card = render_card(_subject(), replace(_request(), answer_here=True), now=_NOW)
    assert f"reply on the ticket to continue. {here}" in card.message.text
    assert here not in render_card(_subject(), _request(), now=_NOW).message.text
    # A cancelled run asks nothing any more.
    stopped = render_public_card(
        "completed",
        None,
        "",
        terminal_cause="questions_asked",
        work_item_cancelled=True,
        answer_here=True,
    )
    assert here not in stopped.message.text


@pytest.mark.parametrize(
    ("question", "shown"),
    [
        (
            "One?\nT\u034fwo\u2028Thr\U000e0100ee\n \u200b \nFour",
            "1. One?\n   Two\n   Three\n   Four",
        ),
        ("x" * 500, "1. " + "x" * 500),
        ("x" * 501, "1. " + "x" * 497 + "..."),
        # The longest lines are cut first, so every choice still shows.
        (
            "Which one? " + "x" * 600 + "\nA (recommended): the first. " + "y" * 300 + "\nB: other",
            "1. Which one? "
            + "x" * 231
            + "...\n   A (recommended): the first. "
            + "y" * 214
            + "...\n   B: other",
        ),
        # A recommendation inside one long line gets its own.
        (
            "x" * 600 + "? My recommendation is B.",
            "1. " + "x" * 473 + "...\n   My recommendation is B.",
        ),
        (
            "Which do you recommend for " + "x" * 510 + "? I recommend B.",
            "1. Which do you recommend for " + "x" * 455 + "...\n   I recommend B.",
        ),
        ("Recommended: " + "y" * 600, "1. Recommended: " + "y" * 484 + "..."),
        ("\n".join("abcdefghij"), "1. a\n" + "\n".join(f"   {c}" for c in "bcdefg") + "\n   ..."),
    ],
)
def test_a_shown_question_is_bounded(question: str, shown: str) -> None:
    # Every posted sentence stays, and a missing link is added.
    for link in ("", _ISSUE):
        assert with_questions(question_text(None, link), _ISSUE, [question]) == (
            f"There's a question for you on this ticket.\n\n{shown}\n\n"
            f"Please answer it there, and the work will continue:\n{_ISSUE}"
        )


def test_questions_past_the_third_are_counted() -> None:
    four = with_questions(question_text(None, _ISSUE), _ISSUE, ["A?", "B?", "C?", "D?"])
    assert "3. C?\nThere's 1 more question on the ticket.\n\nPlease" in four
    assert "D?" not in four


@pytest.mark.parametrize("cause", sorted(RESTART_CAUSES))
def test_a_stop_that_asks_for_the_label_says_how_to_restart_here(cause: str) -> None:
    here = (
        "You can also restart here, without changing the label. Please mention this app in a "
        'reply with only the word "restart".'
    )
    assert "label" in needs_person_text(None, cause)
    assert needs_person_text(None, cause, restart_here=True).endswith(f"\n{here}")
    public = public_stop_text(None, None, cause, issue_url=_ISSUE, pull_url="", restart_here=True)
    assert public.endswith(f"{_ISSUE}\n{here}")
    stopped = replace(_request(terminal_cause=cause), status="failed")
    card = render_card(_subject(), replace(stopped, restart_here=True), now=_NOW)
    assert card.message.text.endswith(here)
    # Never where a mention can't restart the run.
    assert here not in needs_person_text(None, cause)
    assert here not in render_card(_subject(), stopped, now=_NOW).message.text


def test_a_stop_that_asks_for_something_else_does_not_offer_a_restart() -> None:
    assert "restart" not in needs_person_text(None, "no_pull_request", restart_here=True)


def test_a_settled_no_change_card_is_neutral_and_names_the_answer() -> None:
    request = replace(
        _request(terminal_cause=SETTLED_NO_CHANGE),
        detail="No changes needed: Nothing needs to change here; the report was already settled.",
    )

    rendered = render_card(_subject(), request, now=_NOW)

    assert rendered.state == "finished"
    assert rendered.message.header == "Factory run: finished"
    text = rendered.message.text
    assert "Settled." in text
    assert "Nothing needs to change." in text
    assert "The answer: Nothing needs to change here; the report was already settled." in text
    assert "already settled.." not in text
    assert "Please close the ticket if that's right." in text
    assert "needs a person" not in text.lower()
    assert "Needs a person" not in text
    assert "Could not complete" not in text
    assert [link.url for link in rendered.message.links] == ["https://github.com/acme/widgets/issues/7"]


def test_a_settled_public_card_is_neutral() -> None:
    rendered = render_public_card(
        "completed",
        None,
        "",
        terminal_cause=SETTLED_NO_CHANGE,
        work_item_cancelled=False,
    )

    assert rendered.state == "finished"
    assert "Nothing needs to change." in rendered.message.text
    assert "Please close the ticket if that's right." in rendered.message.text
    assert "needs a person" not in rendered.message.text.lower()


def test_a_settled_stop_notice_does_not_ask_for_help_or_a_restart() -> None:
    notice = needs_person_text(None, SETTLED_NO_CHANGE, restart_here=True)

    assert "This ticket is settled." in notice
    assert "Nothing needs to change" in notice
    assert "close the ticket" in notice.lower()
    assert "needs your help" not in notice.lower()
    assert "restart" not in notice.lower()
