"""A ticket settled by a person's answer with no code change (#6456).

An authorized answer to the current question round queues a ticket revision.
When that revision ends with the declared ``No changes needed:`` reply it
completes with ``settled_no_change``: neutral notices, no needs-human label,
and a suggestion to close the ticket. A self-decided no-change or a run
without that answered-round linkage still fails ``no_pull_request``.
"""

# ruff: noqa: F811  (the shared fixtures are imported, then requested)

from __future__ import annotations

import sys
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent))

import factory_run_support as tr
from curie_api.factory_card import CardInput, render_card
from curie_api.factory_notices import cause_text, desired_label, result_section
from curie_internal.factory_cause import SETTLED_NO_CHANGE
from curie_internal.factory_phase_view import phase_view
from forge_fakes.github_comments import admitted, comments  # noqa: F401  (fixtures)
from test_factory_answer_admission import _answer
from test_factory_publication_recovery import api  # noqa: F401  (fixture)
from test_factory_question_ending import (
    _asked,
    _card_svg,
    _queue_revision,
    _request,
    _round_row,
    _running,
    _state_labels,
    _status_body,
    _take_over,
    _view,
)
from test_factory_terminus import _finish_unpublished, _reconcile

NO_CHANGE_DETAIL = (
    "No changes needed: Nothing needs to change here; the report was already settled."
)


def _answer_job(admitted: Any, monkeypatch: pytest.MonkeyPatch, number: int) -> tr._Run:
    job = _asked(admitted, monkeypatch, number)
    tr._finish(job, "failed", "no_pull_request")
    _comment_id, result = _answer(job)
    assert result.outcome == "admitted" and result.request_id is not None
    return _take_over(job, result.request_id)


def test_an_answer_settled_no_change_completes_with_its_own_outcome(
    admitted: Any, monkeypatch: pytest.MonkeyPatch, auth_headers: dict[str, str]
) -> None:
    _client, _github, sink = admitted
    answer = _answer_job(admitted, monkeypatch, 9601)
    assert _view(answer)["answer_started"] is True

    finished = _finish_unpublished(
        answer.client,
        answer.request_id,
        cause="no_pull_request",
        detail=NO_CHANGE_DETAIL,
    )

    assert finished.status_code == 200, finished.text
    assert _request(answer.request_id) == {
        "status": "completed",
        "terminal_cause": SETTLED_NO_CHANGE,
    }
    row = _round_row(answer.work_item_id)
    assert row is not None and row["state"] == "cleared"
    _reconcile()
    assert _state_labels(sink, 9601) == set()

    body = _status_body(sink, answer.request_id)
    assert body.splitlines()[0] == "Curie · settled: Nothing needs to change."
    assert "Nothing needs to change." in body
    assert (
        "Settled by the answer: Nothing needs to change here; the report was already settled"
        in body
    )
    assert "Please close the ticket if that is right." in body
    assert "Cause: settled_no_change" in body
    assert "Status: SETTLED" in body
    assert "NEEDS HUMAN" not in body
    assert "Could not complete" not in body
    assert "working on this ticket again" not in body
    assert "Agent's last message:" not in body

    svg = _card_svg(answer.client, answer.request_id)
    assert "SETTLED" in svg
    assert "Settled · nothing needs to change" in svg
    assert "Nothing needs to change." in svg
    assert "Close the ticket." in svg
    assert "NEEDS HUMAN" not in svg

    outcome = answer.client.get(f"/work-items/{answer.work_item_id}", headers=auth_headers)
    assert outcome.status_code == 200, outcome.text
    rendered = outcome.json()
    assert rendered["state"] == "completed_unpublished"
    assert rendered["actionable_cause"].startswith("settled: nothing needs to change")
    assert "the report was already settled" in rendered["actionable_cause"]
    assert "already settled.." not in rendered["actionable_cause"]
    assert "close the ticket" in rendered["actionable_cause"].lower()
    assert rendered["requests"][-1]["terminal_cause"] == SETTLED_NO_CHANGE


def test_a_self_decided_no_change_still_ends_no_pull_request(
    admitted: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    client, _github, sink = admitted
    # A first run has no answer to the current question round.
    job = _running(admitted, monkeypatch, 9602)
    assert _view(job)["answer_started"] is False
    finished = _finish_unpublished(
        client, job.request_id, cause="no_pull_request", detail=NO_CHANGE_DETAIL
    )
    assert finished.status_code == 200, finished.text
    assert _request(job.request_id) == {
        "status": "failed",
        "terminal_cause": "no_pull_request",
    }
    _reconcile()
    assert _state_labels(sink, 9602) == {"curie-factory:needs-human"}
    body = _status_body(sink, job.request_id)
    assert body.startswith("Curie · stopped: Could not complete:")
    assert "Status: NEEDS HUMAN" in body
    assert "settled_no_change" not in body


def test_a_revision_without_an_authorized_answer_stays_no_pull_request(
    admitted: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    _client, _github, sink = admitted
    job = _asked(admitted, monkeypatch, 9603)
    revision_id = _queue_revision(job)
    tr._finish(job, "failed", "no_pull_request")
    revision = _take_over(job, revision_id)

    finished = _finish_unpublished(
        revision.client,
        revision.request_id,
        cause="no_pull_request",
        detail=NO_CHANGE_DETAIL,
    )

    assert finished.status_code == 200, finished.text
    assert _request(revision.request_id) == {
        "status": "failed",
        "terminal_cause": "no_pull_request",
    }
    _reconcile()
    assert _state_labels(sink, 9603) == {"curie-factory:needs-human"}


@pytest.mark.parametrize(
    "detail",
    [
        "The report was already settled.\n\nNo changes needed: already settled.",
        "> No changes needed: already settled.",
        "**No changes needed:** already settled.",
        "Could not complete: the report could not be reproduced.\n"
        "No changes needed: already settled.",
        "No changes needed:",
        "No changes needed:   ",
        "   \n",
    ],
)
def test_a_non_opening_or_empty_no_change_reply_stays_no_pull_request(
    admitted: Any, monkeypatch: pytest.MonkeyPatch, detail: str
) -> None:
    _client, _github, sink = admitted
    answer = _answer_job(admitted, monkeypatch, 9605)

    finished = _finish_unpublished(
        answer.client,
        answer.request_id,
        cause="no_pull_request",
        detail=detail,
    )

    assert finished.status_code == 200, finished.text
    assert _request(answer.request_id) == {
        "status": "failed",
        "terminal_cause": "no_pull_request",
    }
    _reconcile()
    assert _state_labels(sink, 9605) == {"curie-factory:needs-human"}
    assert _status_body(sink, answer.request_id).startswith(
        "Curie · stopped: Could not complete:"
    )


@pytest.mark.parametrize(
    ("cause", "detail"),
    [
        ("budget_exceeded", NO_CHANGE_DETAIL),
        ("no_pull_request", "Could not complete: the report could not be reproduced."),
    ],
)
def test_another_stop_reason_keeps_its_failure(
    admitted: Any,
    monkeypatch: pytest.MonkeyPatch,
    cause: str,
    detail: str,
) -> None:
    _client, _github, sink = admitted
    answer = _answer_job(admitted, monkeypatch, 9604)

    finished = _finish_unpublished(
        answer.client, answer.request_id, cause=cause, detail=detail
    )

    assert finished.status_code == 200, finished.text
    assert _request(answer.request_id) == {"status": "failed", "terminal_cause": cause}
    _reconcile()
    assert _state_labels(sink, 9604) == {"curie-factory:needs-human"}
    assert "Status: NEEDS HUMAN" in _status_body(sink, answer.request_id)


def test_result_section_names_the_answer_and_suggests_closing_the_ticket() -> None:
    body = result_section(SETTLED_NO_CHANGE, pr_url=None, detail=NO_CHANGE_DETAIL)

    assert "Could not complete" not in body
    assert "Nothing needs to change." in body
    assert "Settled by the answer: Nothing needs to change here" in body
    assert "Please close the ticket if that is right." in body
    assert f"Cause: {SETTLED_NO_CHANGE}" in body
    assert "nothing needs to change" in cause_text(SETTLED_NO_CHANGE)
    assert "close the ticket" in cause_text(SETTLED_NO_CHANGE).lower()


def test_desired_label_never_marks_a_settled_ticket_needs_human() -> None:
    assert desired_label("completed", cause=SETTLED_NO_CHANGE) == ""
    assert desired_label("failed", cause="no_pull_request") == "curie-factory:needs-human"


def test_a_settled_card_is_neutral_and_names_the_answer() -> None:
    view = phase_view(
        {"phases": [{"id": "read_issue", "label": "Read the issue"}], "loops": []},
        [],
        "completed",
        SETTLED_NO_CHANGE,
    )
    svg = render_card(
        CardInput(
            repo="acme-corp/acme-bot",
            issue_number=42,
            title="Settled ticket",
            revision_pr=None,
            status="completed",
            publishing=False,
            started_at=None,
            terminal_at=None,
            now=datetime(2026, 9, 24, 12, 0, tzinfo=UTC),
            activity=None,
            note=None,
            phase_view=view,
            cause_text="Nothing needs to change. Nothing needs to change here. Close the ticket.",
            settled_no_change=True,
        )
    )

    assert "SETTLED" in svg
    assert "Settled · nothing needs to change" in svg
    assert "Nothing needs to change here." in svg
    assert "Close the ticket." in svg
    assert "NEEDS HUMAN" not in svg
    assert "SUCCEEDED" not in svg
