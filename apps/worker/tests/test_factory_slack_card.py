"""Pure renders of terminal factory Slack cards."""

from dataclasses import replace
from datetime import UTC, datetime

from curie_worker.factory_slack_card import (
    CardReport,
    CardRequest,
    CardSubject,
    card_state,
    public_stop_text,
    render_card,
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
    assert "Waiting on answers" in text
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
    assert "Waiting on answers" not in text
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
    assert "Waiting on answers" not in rendered.message.text


def test_a_refused_maintenance_card_names_the_failure() -> None:
    request = replace(_request(terminal_cause="maintenance_refused"), status="failed")

    rendered = render_card(_subject(), request, now=_NOW)

    assert rendered.state == "needs a person"
    assert "Maintenance repair was refused before it started." in rendered.message.text


def test_a_public_stop_names_the_review_round() -> None:
    message = public_stop_text("review_diff", 5, "no_pull_request", issue_url="", pull="")

    assert message == (
        "Hi! I got stuck while I was reviewing my change (round 5), and I could use your help.\n"
        "I couldn't finish it, so there's no pull request yet.\n"
        "The details and a next step are on the ticket.\n"
        "Thank you! :pray:"
    )


def test_a_public_stop_never_repeats_an_unknown_phase_or_cause() -> None:
    message = public_stop_text("private-phase", 2, "private-cause", issue_url="", pull="")

    assert message.startswith(
        "Hi! I got stuck, and I could use your help.\n"
        "This is what happened: the run stopped for a reason Curie did not recognize."
    )
    assert "private" not in message
