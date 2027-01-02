"""status_body renders the card or the checklist, never both (#3125)."""

from __future__ import annotations

import asyncio
import json
import uuid
import xml.etree.ElementTree as ET
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace

import httpx
import pytest
from curie_api.factory_card import HEIGHT, CardInput, render_card
from curie_api.factory_comment_text import github_ask_line, marker_for
from curie_api.factory_notices import FINAL_MARKER, result_section, status_body
from curie_api.factory_progress import PullRequestOutcome, pill_for
from curie_api.factory_reply_target import is_issue_follow_up, is_relabel_objective
from curie_api.forges.github.comments import GitHubMarkedComments, static_token
from curie_api.forges.github.marked_comments import (
    GitHubCommentClient,
    deliver,
    patch_comment,
)
from curie_api.forges.types import (
    GITHUB,
    JIRA_CLOUD,
    LINEAR,
    PullRequestRef,
    ReplyTarget,
    RepositoryRef,
    TrackerIssueRef,
)
from curie_api.models import ExecutionRequestPhaseReport, FactoryStatusComment
from curie_internal.factory_phase_view import PhaseSlot, PhaseView, StageSlot, phase_view

REQUEST = uuid.UUID("00000000-0000-0000-0000-000000003125")
CARD = "https://curie.example.com/v1/factory/cards/abc.svg"
WAITING = "_Waiting for the agent to report progress._"


@pytest.mark.parametrize(
    ("final", "pr_url", "awaiting", "view", "result", "first"),
    [
        (True, "https://example.com/pull/1", True, None, "Done.",
         "Curie · ready for review: https://example.com/pull/1"),
        (True, None, True, None, "Cancelled. More detail.", "Curie · stopped: Cancelled."),
        (True, None, False, None,
         "## Run outcome\n\n### Recorded result\nCould not complete: Missing input. More detail.",
         "Curie · stopped: Could not complete: Missing input."),
        (False, None, True, None, "Answer this question.", "Curie · needs an answer"),
        (False, None, False, "stage", "Questions answered.", "Curie · Plan (2 of 3)"),
        (False, None, False, None, None, "Curie · starting"),
    ],
)
def test_status_first_line_and_details(
    final: bool, pr_url: str | None, awaiting: bool, view: str | None,
    result: str | None, first: str,
) -> None:
    body = status_body(
        request_id=REQUEST,
        card_url=None,
        pill_label="RUNNING",
        phase_view=_view() if view == "stage" else None,
        result=result,
        final=final,
        pr_url=pr_url,
        awaiting_answer=awaiting,
    )
    assert body.splitlines()[0] == first
    before, details = body.split("<details><summary>Details</summary>", 1)
    inside, after = details.split("</details>", 1)
    assert "Status: RUNNING" in inside
    assert marker_for(REQUEST) in after
    assert (FINAL_MARKER in after) == (result is not None)
    if result is not None:
        assert result in (before if awaiting and not final else inside)


@pytest.mark.parametrize(
    ("outcome", "first"),
    [
        ("merged", "Curie · PR merged: https://example.com/pull/1"),
        (
            "checks_passed",
            "Curie · ready for review: https://example.com/pull/1 "
            "(checks passed after the run ended)",
        ),
    ],
)
@pytest.mark.parametrize("cause", ["ci_unverified", "history_capacity", "budget_exceeded"])
def test_the_pull_request_outcome_replaces_the_stopped_line_and_keeps_the_cause_in_details(
    outcome: PullRequestOutcome, first: str, cause: str
) -> None:
    result = result_section(cause, pr_url=None)
    sentence = result.splitlines()[0]
    body = status_body(
        request_id=REQUEST,
        card_url=None,
        pill_label=pill_for("failed", False, pr_outcome=outcome)[0],
        phase_view=None,
        result=result,
        final=True,
        pr_url="https://example.com/pull/1",
        awaiting_answer=False,
        pr_outcome=outcome,
    )
    before, details = body.split("<details><summary>Details</summary>", 1)
    assert before.strip() == first
    inside, after = details.split("</details>", 1)
    assert sentence in inside
    assert f"Cause: {cause}" in inside
    assert f"Status: {'MERGED' if outcome == 'merged' else 'SUCCEEDED'}" in inside
    assert FINAL_MARKER in after


def test_the_pull_request_outcome_selects_the_pill_of_a_finished_run() -> None:
    for status in ("completed", "failed", "expired"):
        assert pill_for(status, False, pr_outcome="merged") == ("MERGED", "#8250df", False)
    assert pill_for("completed", False, answered=True, pr_outcome="merged")[0] == "MERGED"
    for status in ("failed", "expired"):
        assert pill_for(status, False, pr_outcome="checks_passed") == pill_for("completed", False)
        assert pill_for(status, False)[0] == "NEEDS HUMAN"


def test_awaiting_answer_keeps_only_the_ask_line_above_the_fold() -> None:
    ask = "Questions asked (round 1 of 3). Please answer in a plain comment on this ticket."
    usage = "Usage: 12 turns, 3 minutes."
    evidence = "### Additional run evidence\n\nPlatform verification observations: none."
    result = f"{ask}\n{usage}\n\n{evidence}\n"
    body = status_body(
        request_id=REQUEST,
        card_url=None,
        pill_label="WAITING ON ANSWERS",
        phase_view=None,
        result=result,
        final=False,
        pr_url=None,
        awaiting_answer=True,
    )
    before, details = body.split("<details><summary>Details</summary>", 1)
    inside = details.split("</details>", 1)[0]
    assert before.strip() == f"Curie · needs an answer\n\n{ask}"
    assert usage not in before
    assert "Additional run evidence" not in before
    assert usage in inside
    assert evidence in inside
    assert "Status: WAITING ON ANSWERS" in inside


@pytest.mark.parametrize("awaiting", [True, False])
def test_the_ticket_total_is_visible_unless_a_question_is_open(awaiting: bool) -> None:
    line = "This ticket so far: $2.43 in 2 runs."
    body = status_body(
        request_id=REQUEST,
        card_url=None,
        pill_label="WAITING ON ANSWERS",
        phase_view=None,
        result="Questions asked (round 1 of 3).\n",
        final=False,
        pr_url=None,
        awaiting_answer=awaiting,
        ticket_cost=line,
    )
    before, details = body.split("<details><summary>Details</summary>", 1)
    assert (line in before.splitlines()) is not awaiting
    assert (line in details.splitlines()) is awaiting


def test_awaiting_answer_text_keeps_only_its_first_line_above_the_fold() -> None:
    answer = "Which branch should this target?\nThe second line of the ask.\nThird line."
    body = status_body(
        request_id=REQUEST,
        card_url=None,
        pill_label="WAITING ON ANSWERS",
        phase_view=None,
        result=None,
        final=False,
        pr_url=None,
        awaiting_answer=True,
        answer_text=answer,
    )
    before, details = body.split("<details><summary>Details</summary>", 1)
    inside = details.split("</details>", 1)[0]
    assert before.strip() == "Curie · needs an answer\n\nWhich branch should this target?"
    assert "The second line of the ask." in inside
    assert "Third line." in inside
    assert "Status: WAITING ON ANSWERS" in inside


def _view(round_label: str | None = "round 1 of 3") -> PhaseView:
    return PhaseView(
        phases=(
            PhaseSlot(id="read_issue", label="Read issue", state="done", round_label=None),
            PhaseSlot(id="plan", label="Plan", state="current", round_label=round_label),
            PhaseSlot(id="ci", label="Wait for CI", state="pending", round_label=None),
        ),
        loops=(),
        current="plan",
        stages=(
            StageSlot(
                id="read_issue",
                label="Read issue",
                phase_ids=("read_issue",),
                state="done",
                round_label=None,
            ),
            StageSlot(
                id="plan",
                label="Plan",
                phase_ids=("plan",),
                state="current",
                round_label=round_label,
            ),
            StageSlot(
                id="ci",
                label="Wait for CI",
                phase_ids=("ci",),
                state="pending",
                round_label=None,
            ),
        ),
        reviewer_model=None,
        staged=False,
    )


def test_stage_headline_stays_one_inert_line() -> None:
    view = _view()
    current = replace(view.stages[1], label="Plan\n@reviewers")
    view = replace(view, stages=(view.stages[0], current, view.stages[2]))
    body = status_body(
        request_id=REQUEST, card_url=None, pill_label="RUNNING", phase_view=view,
        result=None, final=False, pr_url=None, awaiting_answer=False,
    )
    assert body.splitlines()[0] == "Curie · Plan @\u200breviewers (2 of 3)"
    assert "@reviewers" not in body


@pytest.mark.parametrize(
    ("detail", "field", "value", "command"),
    [
        ("output token budget exceeded (max_output_tokens_per_run=64000)",
         "output tokens per run", "64,000",
         "curie cluster budget <agent> --output-tokens <tokens>"),
        ("USD budget exceeded (max_usd_per_run=6.5)",
         "cost limit", "$6.50 per run", "curie cluster budget <agent> --limit <usd>"),
    ],
)
def test_budget_stop_shows_one_remedy_outside_details(
    detail: str, field: str, value: str, command: str,
) -> None:
    body = status_body(
        request_id=REQUEST, card_url=None, pill_label="NEEDS HUMAN", phase_view=None,
        result=result_section("budget_exceeded", pr_url=None, detail=detail),
        final=True, pr_url=None, awaiting_answer=False,
    )
    visible, details = body.split("<details>", 1)
    assert field in visible.splitlines()[0] and value in visible.splitlines()[0]
    assert f"`{command}`" in visible
    assert body.count(f"`{command}`") == 1
    assert "Cause: budget_exceeded" in details


def test_history_capacity_stop_explains_retry_without_repeating_the_cause() -> None:
    body = status_body(
        request_id=REQUEST, card_url=None, pill_label="NEEDS HUMAN", phase_view=None,
        result=result_section(
            "history_capacity", pr_url=None, detail="conversation history capacity exceeded"
        ),
        final=True, pr_url=None, awaiting_answer=False,
    )
    assert body.lower().count("history capacity exceeded") == 1
    assert "retry" in body.lower()
    assert "Cause: history_capacity" in body


def test_questions_only_status_says_waiting_on_answers() -> None:
    label, color, live = pill_for("completed", False, waiting_on_answers=True)
    assert (label, color, live) == ("WAITING ON ANSWERS", "#0969da", False)
    asked, asked_color, asked_live = pill_for("completed", False, questions_asked=True)
    assert (asked, asked_color, asked_live) == ("QUESTIONS ASKED", "#0969da", False)
    assert pill_for("completed", False)[0] == "SUCCEEDED"
    declaration = {
        "phases": [
            {"id": "investigate", "label": "Investigate"},
            {"id": "implement", "label": "Implement"},
            {"id": "publish", "label": "Publish PR"},
            {"id": "wait_ci", "label": "Wait for CI"},
        ],
        "loops": [],
    }
    view = phase_view(
        declaration,
        [SimpleNamespace(id=1, phase="investigate", loop_round=None)],
        "completed",
        "questions_asked",
    )
    body = status_body(
        final=True, pr_url=None, awaiting_answer=False,
        request_id=REQUEST,
        card_url=None,
        pill_label=label,
        phase_view=view,
        result="Questions asked (round 1 of 3). Please answer in a plain comment on this ticket.\n",
    )
    assert "Status: WAITING ON ANSWERS" in body
    assert "Status: SUCCEEDED" not in body
    assert "- [x] Investigate" in body
    assert "- [ ] Implement" in body
    assert "- [ ] Publish PR" in body
    assert "- [ ] Wait for CI" in body
    assert "- [x] Implement" not in body


def test_an_answered_questions_result_does_not_ask_for_an_answer() -> None:
    waiting = result_section(
        "questions_asked", pr_url=None, question_round=1, waiting_on_answers=True
    )
    answered = result_section(
        "questions_asked", pr_url=None, question_round=1, waiting_on_answers=False
    )
    assert waiting == (
        "Questions asked (round 1 of 3). Please answer in a plain comment on this ticket.\n"
    )
    assert answered == "Questions asked (round 1 of 3).\n"
    assert "answer in a plain comment" not in answered


def test_github_issue_ask_line_says_comment_on_this_issue() -> None:
    issue = github_ask_line("curie", "issue")
    pull = github_ask_line("curie", "pull_request")
    assert issue == "Ask the factory: comment on this issue and mention @curie."
    assert "first 10 revisions" not in issue
    assert pull == (
        "Ask the factory: comment on this pull request. "
        "The first 10 revisions need no mention; after that, mention @curie."
    )
    assert "pull request" not in issue


def test_revision_result_names_the_short_commit_sha() -> None:
    full = "c281fb1f" + "ab" * 16
    feedback = "https://github.com/acme-corp/acme-bot/pull/77#issuecomment-88121"
    body = result_section(
        "completed",
        pr_url="https://github.com/acme-corp/acme-bot/pull/77",
        feedback_url=feedback,
        commit_sha=full,
    )
    assert body.startswith(
        f"The requested revision is pushed to this pull request as `c281fb1` ({full}).\n"
    )
    assert full in body
    assert f"In response to {feedback}\n" in body


def test_a_card_url_emits_no_checklist_while_running() -> None:
    body = status_body(
        final=False, pr_url=None, awaiting_answer=False,
        request_id=REQUEST, card_url=CARD, pill_label="RUNNING", phase_view=_view(), result=None
    )
    assert body == (
        "Curie · Plan (2 of 3)\n\n<details><summary>Details</summary>\n\n"
        f"![Curie status]({CARD})\n\nStatus: RUNNING\n\n</details>\n\n{marker_for(REQUEST)}\n"
    )


def test_a_card_url_emits_no_waiting_placeholder() -> None:
    body = status_body(
        final=False, pr_url=None, awaiting_answer=False,
        request_id=REQUEST, card_url=CARD, pill_label="QUEUED", phase_view=None, result=None
    )
    assert WAITING not in body
    assert body == (
        "Curie · starting\n\n<details><summary>Details</summary>\n\n"
        f"![Curie status]({CARD})\n\nStatus: QUEUED\n\n</details>\n\n{marker_for(REQUEST)}\n"
    )


def test_a_card_url_final_body_keeps_the_result_and_card_only() -> None:
    body = status_body(
        final=True,
        pr_url="https://github.com/acme/fixture/pull/7",
        awaiting_answer=False,
        request_id=REQUEST,
        card_url=CARD,
        pill_label="PR OPEN",
        phase_view=_view(),
        result="Opened https://github.com/acme/fixture/pull/7\n",
    )
    assert body == (
        "Curie · ready for review: https://github.com/acme/fixture/pull/7\n\n"
        "<details><summary>Details</summary>\n\nOpened https://github.com/acme/fixture/pull/7\n\n"
        f"![Curie status]({CARD})\n\nStatus: PR OPEN\n\n</details>\n\n"
        f"{FINAL_MARKER}\n\n{marker_for(REQUEST)}\n"
    )


def test_without_a_card_url_the_checklist_is_the_fallback() -> None:
    body = status_body(
        final=False, pr_url=None, awaiting_answer=False,
        request_id=REQUEST, card_url=None, pill_label="RUNNING", phase_view=_view(), result=None
    )
    assert body == (
        "Curie · Plan (2 of 3)\n\n<details><summary>Details</summary>\n\n"
        "- [x] Read issue\n- [ ] **Plan** (in progress, round 1 of 3)\n- [ ] Wait for CI\n\n"
        f"Status: RUNNING\n\n</details>\n\n{marker_for(REQUEST)}\n"
    )


@pytest.mark.parametrize("round_label", [None, "round 2 of 3"])
def test_a_live_phase_keeps_its_progress_and_round_label(round_label: str | None) -> None:
    body = status_body(
        final=False, pr_url=None, awaiting_answer=False,
        request_id=REQUEST,
        card_url=None,
        pill_label="RUNNING",
        phase_view=_view(round_label),
        result=None,
    )

    expected = "in progress, round 2 of 3" if round_label else "in progress"
    assert f"- [ ] **Plan** ({expected})" in body
    assert "stopped here" not in body
    assert FINAL_MARKER not in body


@pytest.mark.parametrize("round_label", [None, "round 2 of 3"])
@pytest.mark.parametrize("cause", ["early_stop", "no_pull_request", "model_error"])
def test_a_final_phase_shows_where_the_run_stopped(cause: str, round_label: str | None) -> None:
    view = _view(round_label)
    body = status_body(
        final=True, pr_url=None, awaiting_answer=False,
        request_id=REQUEST,
        card_url=None,
        pill_label="FAILED",
        phase_view=view,
        result=result_section(cause, pr_url=None, detail="The maintainer must choose a parser."),
    )

    assert "- [ ] **Plan** (stopped here)" in body
    assert "(in progress" not in body
    assert "- [x] Read issue" in body
    assert "- [ ] Wait for CI" in body
    assert body.count(FINAL_MARKER) == 1
    assert body.count(marker_for(REQUEST)) == 1
    live = status_body(
        final=False, pr_url=None, awaiting_answer=False,
        request_id=REQUEST,
        card_url=None,
        pill_label="RUNNING",
        phase_view=view,
        result=None,
    )
    assert "**Plan** (in progress" in live
    if round_label:
        assert round_label in live


def test_without_a_card_url_the_waiting_placeholder_stays() -> None:
    body = status_body(
        final=False, pr_url=None, awaiting_answer=False,
        request_id=REQUEST, card_url=None, pill_label="QUEUED", phase_view=None, result=None
    )
    assert body == (f"Curie · starting\n\n<details><summary>Details</summary>\n\n"
                    f"{WAITING}\n\nStatus: QUEUED\n\n</details>\n\n{marker_for(REQUEST)}\n")


_WORKSPACE = "acme-provider-workspace"
_KEY_ID = "acme_fake_provider_key_id_3936"
_KEY = "sk-or-v1-" + "0123456789abcdef" * 4
_KEY_URL = f"https://openrouter.ai/settings/keys/{_KEY_ID}?workspace={_WORKSPACE}"
_PR_URL = "https://github.com/acme-corp/acme-bot/pull/7"
# The 402 sentence is grounded in the SDK observation recorded in
# runner/tests/test_translate.py. Workspace and key metadata are synthetic
# additions, not claims about OpenRouter's response fields.
_PROVIDER_DETAIL = (
    "API Error: 402 This request requires more credits, or fewer max_tokens. "
    "You requested up to 32000 tokens, but can only afford 1200. "
    f'Manage your key at {_KEY_URL}. Key ID: {_KEY_ID}; workspace "{_WORKSPACE}". '
    f"key={_KEY}"
)


def _assert_redacted(body: str) -> None:
    assert "API Error: 402 This request requires more credits" in body
    assert _WORKSPACE not in body
    assert _KEY_ID not in body
    assert _KEY not in body
    assert "https://openrouter.ai/settings/keys" not in body
    assert "[REDACTED" in body
    assert marker_for(REQUEST) in body
    assert _PR_URL in body


@pytest.mark.parametrize("cause", ["early_stop", "no_pull_request", "model_credit_exhausted"])
def test_final_status_redacts_provider_metadata_in_quotes_and_cause_lines(cause: str) -> None:
    result = result_section(cause, pr_url=None, detail=_PROVIDER_DETAIL)
    result += f"Cause: key_id={_KEY_ID}; workspace: {_WORKSPACE}\n{_PR_URL}\n"
    body = status_body(
        final=True, pr_url=None, awaiting_answer=False,
        request_id=REQUEST,
        card_url=CARD,
        pill_label="FAILED",
        phase_view=None,
        result=result,
    )
    _assert_redacted(body)
    assert f"Cause: {cause}" in body
    assert body.count(FINAL_MARKER) == 1
    if cause in {"early_stop", "no_pull_request"}:
        assert "Agent's last message:\n> " in body
        assert "```text" not in body


def test_running_status_redacts_metadata_outside_the_terminal_result() -> None:
    body = status_body(
        final=False, pr_url=None, awaiting_answer=False,
        request_id=REQUEST,
        card_url=None,
        pill_label="RUNNING",
        phase_view=None,
        result=None,
        waiting_line=_PROVIDER_DETAIL,
        base_line=f"{_PR_URL}\nworkspace_name={_WORKSPACE}",
    )
    _assert_redacted(body)
    assert FINAL_MARKER not in body


@pytest.mark.parametrize(
    "metadata",
    [
        f"workspace '{_WORKSPACE}'; key identifier '{_KEY_ID}'",
        f'{{"workspace": "{_WORKSPACE}", "key_id": "{_KEY_ID}"}}',
        f"workspace: {_WORKSPACE}; key hash={_KEY_ID}",
        f"workspace '[REDACTED:foo]{_WORKSPACE}'; key id '[REDACTED:foo]{_KEY_ID}'",
        f"workspace: [REDACTED:provider_workspace]{_WORKSPACE}; "
        f"key id=[REDACTED:provider_key_id]{_KEY_ID}",
    ],
)
def test_status_redacts_contextual_names_without_removing_workspace_failure_text(
    metadata: str,
) -> None:
    result = result_section(
        "workspace_error",
        pr_url=None,
        detail=f"The repository workspace could not be prepared. {metadata}",
    )
    body = status_body(
        final=True, pr_url=None, awaiting_answer=False,
        request_id=REQUEST,
        card_url=None,
        pill_label="FAILED",
        phase_view=None,
        result=result,
    )
    assert _WORKSPACE not in body
    assert _KEY_ID not in body
    assert "The repository workspace could not be prepared." in body
    assert "Cause: workspace_error" in body
    assert "Failure class: workspace-error" in body


def test_backtick_labels_and_escaped_json_values_are_redacted() -> None:
    escaped = 'acme \\"Research\\" Team'
    result = result_section(
        "model_error",
        pr_url=None,
        detail=(
            f'`key_id`: "{_KEY_ID}"; `workspace`: "{_WORKSPACE}"\n'
            f'{{"workspace": "{escaped}", "key_id": "{_KEY_ID}"}}'
        ),
    )
    body = status_body(
        final=True, pr_url=None, awaiting_answer=False,
        request_id=REQUEST,
        card_url=None,
        pill_label="FAILED",
        phase_view=None,
        result=result,
    )
    assert _KEY_ID not in body
    assert _WORKSPACE not in body
    assert "Research" not in body
    assert "Cause: model_error" in body


def test_an_empty_key_label_does_not_consume_the_cause_line() -> None:
    result = result_section("model_error", pr_url=None, detail="Key ID:")
    body = status_body(
        final=True, pr_url=None, awaiting_answer=False,
        request_id=REQUEST,
        card_url=None,
        pill_label="FAILED",
        phase_view=None,
        result=result,
    )
    assert "Cause: model_error" in body
    assert "Failure class: server-error" in body


def test_bold_labels_and_capitalized_workspace_names_are_redacted() -> None:
    team = "Acme Research Team"
    escaped_key = 'acme \\"Research\\" key'
    result = result_section(
        "model_error",
        pr_url=None,
        detail=(
            f'**key_id**: "{_KEY_ID}"; **workspace name**: {team}\n{{"key_id": "{escaped_key}"}}'
        ),
    )
    body = status_body(
        final=True, pr_url=None, awaiting_answer=False,
        request_id=REQUEST,
        card_url=None,
        pill_label="FAILED",
        phase_view=None,
        result=result,
    )
    assert _KEY_ID not in body
    assert "Acme" not in body
    assert "Research" not in body
    assert "Cause: model_error" in body


def test_underscore_emphasis_labels_are_redacted() -> None:
    team = "Acme Research Team"
    result = result_section(
        "model_error",
        pr_url=None,
        detail=(f'_key_id_: "{_KEY_ID}"; _workspace_: "{team}"\n__key_id__: "{_KEY_ID}"'),
    )
    body = status_body(
        final=True, pr_url=None, awaiting_answer=False,
        request_id=REQUEST,
        card_url=None,
        pill_label="FAILED",
        phase_view=None,
        result=result,
    )
    assert _KEY_ID not in body
    assert "Acme" not in body
    assert "Research" not in body
    assert "Cause: model_error" in body


def test_equals_assignment_redacts_a_lowercase_workspace_name() -> None:
    name = "zephyrworkspace"
    result = result_section(
        "model_error",
        pr_url=None,
        detail=f"workspace={name}; workspace_name={name}",
    )
    body = status_body(
        final=True, pr_url=None, awaiting_answer=False,
        request_id=REQUEST,
        card_url=None,
        pill_label="FAILED",
        phase_view=None,
        result=result,
    )
    assert name not in body
    assert "Cause: model_error" in body


def test_workspace_diagnostic_prose_stays_while_a_slug_is_redacted() -> None:
    prose = "workspace: failed to prepare the repository"
    result = result_section(
        "workspace_error",
        pr_url=None,
        detail=f"{prose}. workspace: {_WORKSPACE}",
    )
    body = status_body(
        final=True, pr_url=None, awaiting_answer=False,
        request_id=REQUEST,
        card_url=None,
        pill_label="FAILED",
        phase_view=None,
        result=result,
    )
    assert prose in body
    assert _WORKSPACE not in body
    assert "Cause: workspace_error" in body


def test_provider_key_url_with_pull_request_path_is_still_redacted() -> None:
    body = status_body(
        final=False, pr_url=None, awaiting_answer=False,
        request_id=REQUEST,
        card_url=None,
        pill_label="RUNNING",
        phase_view=None,
        result=None,
        waiting_line=f"{_PROVIDER_DETAIL}\n{_KEY_URL.split('?')[0]}/pull/7\n{_PR_URL}",
    )
    _assert_redacted(body)
    assert "openrouter.ai" not in body


def test_github_pull_request_in_a_keys_repository_stays_usable() -> None:
    pr_url = "https://github.com/acme-corp/keys/pull/7#issuecomment-3936"
    result = result_section("completed", pr_url=pr_url)
    body = status_body(
        final=True, pr_url=None, awaiting_answer=False,
        request_id=REQUEST,
        card_url=None,
        pill_label="PR OPEN",
        phase_view=None,
        result=result,
    )
    assert f"Completed: {pr_url}" in body
    assert marker_for(REQUEST) in body
    assert FINAL_MARKER in body


@pytest.mark.parametrize("target_kind", ["issue", "pr", "thread", "thread_fallback"])
def test_every_factory_comment_creation_redacts_at_the_http_boundary(target_kind: str) -> None:
    async def exercise() -> None:
        posted: list[tuple[str, str]] = []

        def github(request: httpx.Request) -> httpx.Response:
            if request.method == "GET":
                return httpx.Response(200, json=[])
            assert request.method == "POST"
            posted.append((request.url.path, json.loads(request.content)["body"]))
            if target_kind == "thread_fallback" and request.url.path.endswith("/replies"):
                return httpx.Response(422, json={"message": "Validation Failed"})
            return httpx.Response(201, json={"id": 3936})

        repository = RepositoryRef(GITHUB, "github.com", "4401", "acme-corp/acme-bot")
        pull = PullRequestRef(repository, "7")
        if target_kind in {"thread", "thread_fallback"}:
            target = ReplyTarget.on_thread(pull, "33")
            expected = ["/repos/acme-corp/acme-bot/pulls/7/comments/33/replies"]
            if target_kind == "thread_fallback":
                expected.append("/repos/acme-corp/acme-bot/issues/7/comments")
        elif target_kind == "pr":
            target = ReplyTarget.on_pull_request(pull)
            expected = ["/repos/acme-corp/acme-bot/issues/7/comments"]
        else:
            target = ReplyTarget.on_issue(TrackerIssueRef(GITHUB, "github.com", "4401", "3936"))
            expected = ["/repos/acme-corp/acme-bot/issues/3936/comments"]

        async with httpx.AsyncClient(transport=httpx.MockTransport(github)) as client:
            outcome = await deliver(
                GitHubCommentClient(
                    client, "https://api.github.com", "/repos/acme-corp/acme-bot", {}
                ),
                3936,
                FactoryStatusComment(execution_request_id=REQUEST, scan_page=1),
                target,
                f"{_PROVIDER_DETAIL}\n{_PR_URL}\n{marker_for(REQUEST)}\n",
            )
        assert outcome is not None and outcome[0] == "posted"
        assert [path for path, _ in posted] == expected
        for _, body in posted:
            _assert_redacted(body)
            assert FINAL_MARKER not in body

    asyncio.run(exercise())


@pytest.mark.parametrize("comment_list", ["issue", "review"])
def test_every_factory_comment_update_redacts_at_the_http_boundary(comment_list: str) -> None:
    async def exercise() -> None:
        patched: list[tuple[str, str]] = []

        def github(request: httpx.Request) -> httpx.Response:
            assert request.method == "PATCH"
            patched.append((request.url.path, json.loads(request.content)["body"]))
            return httpx.Response(200, json={"id": 3936})

        async with httpx.AsyncClient(transport=httpx.MockTransport(github)) as client:
            outcome = await patch_comment(
                GitHubCommentClient(
                    client, "https://api.github.com", "/repos/acme-corp/acme-bot", {}
                ),
                FactoryStatusComment(comment_id=3936, comment_list=comment_list),
                f"{_PROVIDER_DETAIL}\n{_PR_URL}\n{marker_for(REQUEST)}\n{FINAL_MARKER}\n",
            )
        assert outcome == "edited"
        kind = "pulls" if comment_list == "review" else "issues"
        assert len(patched) == 1
        assert patched[0][0] == f"/repos/acme-corp/acme-bot/{kind}/comments/3936"
        _assert_redacted(patched[0][1])
        assert patched[0][1].count(FINAL_MARKER) == 1

    asyncio.run(exercise())


@pytest.mark.parametrize("existing", [False, True])
def test_marked_notice_create_update_and_unchanged_use_the_redacted_body(existing: bool) -> None:
    async def exercise() -> None:
        stored = f"Old notice\n{marker_for(REQUEST)}\n" if existing else None
        writes: list[tuple[str, str]] = []

        def github(request: httpx.Request) -> httpx.Response:
            nonlocal stored
            if request.method == "GET":
                comments = (
                    [{"id": 3936, "body": stored, "performed_via_github_app": {"id": 42}}]
                    if stored is not None
                    else []
                )
                return httpx.Response(200, json=comments)
            assert request.method in {"POST", "PATCH"}
            stored = json.loads(request.content)["body"]
            assert isinstance(stored, str)
            writes.append((request.method, stored))
            return httpx.Response(200 if request.method == "PATCH" else 201, json={"id": 3936})

        target = ReplyTarget.on_issue(TrackerIssueRef(GITHUB, "github.com", "4401", "3936"))
        async with httpx.AsyncClient(transport=httpx.MockTransport(github)) as client:
            comments = GitHubMarkedComments(
                client,
                api="https://api.github.com",
                host="github.com",
                repo_full_name="acme-corp/acme-bot",
                repository_id=4401,
                token=static_token("fixture-installation-token"),
                app_id="42",
            )
            for expected_outcome in ["written", "unchanged"]:
                upserted = await comments.upsert_marked(
                    target,
                    f"curie-execution-request:{REQUEST}",
                    f"{_PROVIDER_DETAIL}\n{_PR_URL}",
                )
                outcome = "written" if upserted.written else "unchanged"
                assert outcome == expected_outcome
        assert len(writes) == 1
        assert writes[0][0] == ("PATCH" if existing else "POST")
        _assert_redacted(writes[0][1])

    asyncio.run(exercise())


_RELABEL_URL = "https://github.com/acme-corp/acme-bot/issues/7"
_GITHUB_PREFIX = "#issuecomment-"
_JIRA_URL = "https://acme.atlassian.example/browse/PROJ-7"
_JIRA_PREFIX = "?focusedCommentId="
_LINEAR_URL = "https://linear.example/acme/issue/ENG-7"
_LINEAR_COMMENT = "3f1c9a52-6b7d-4e0a-9c21-5d8e7f6a4b30"


@pytest.mark.parametrize(
    "objective", [_RELABEL_URL, f"{_RELABEL_URL}\n\nRelabelled by a maintainer."]
)
def test_a_relabel_objective_is_the_bare_issue_url(objective: str) -> None:
    """#4345 AC6: the first line is exactly the issue link."""

    assert is_relabel_objective(objective, issue_link=_RELABEL_URL, comment_prefix=_GITHUB_PREFIX)


@pytest.mark.parametrize(
    "objective",
    [
        f"{_RELABEL_URL}#issuecomment-1",
        "https://github.com/acme-corp/acme-bot/pull/7",
        "https://github.com/acme-corp/acme-bot/issues/8",
        "https://github.com/acme-corp/other-bot/issues/7",
        f"{_RELABEL_URL}/x",
        f"{_RELABEL_URL}/",
        f"{_RELABEL_URL}0",
        f"Relabelled.\n{_RELABEL_URL}",
        None,
        "",
    ],
)
def test_anything_but_the_bare_issue_url_is_not_a_relabel_objective(
    objective: str | None,
) -> None:
    """#4345 AC6: fragments, PR URLs, other issues or repos, and trailing paths refuse."""

    assert not is_relabel_objective(
        objective, issue_link=_RELABEL_URL, comment_prefix=_GITHUB_PREFIX
    )


# --- Tracker-neutral recognition (#4358 plan S2.12) ---------------------------------


@pytest.mark.parametrize(
    ("link", "prefix", "kind"),
    [(_RELABEL_URL, _GITHUB_PREFIX, GITHUB), (_JIRA_URL, _JIRA_PREFIX, JIRA_CLOUD)],
    ids=["github", "jira_cloud"],
)
def test_a_follow_up_is_the_issue_link_with_a_comment_id(link: str, prefix: str, kind: str) -> None:
    def follow_up(objective: str) -> bool:
        return is_issue_follow_up(objective, issue_link=link, comment_prefix=prefix, kind=kind)

    assert follow_up(f"{link}{prefix}10100")
    assert follow_up(f"{link}{prefix}10100\n\nA maintainer asked again.")
    # The bare link is a relabel, not a follow-up, on every tracker.
    assert not follow_up(link)
    assert not follow_up(f"{link}{prefix}{_LINEAR_COMMENT}")
    assert is_relabel_objective(link, issue_link=link, comment_prefix=prefix)
    assert not is_relabel_objective(f"{link}{prefix}10100", issue_link=link, comment_prefix=prefix)


@pytest.mark.parametrize(
    "objective",
    [
        f"{_JIRA_URL}?focusedCommentId=0",
        f"{_JIRA_URL}?focusedCommentId=99999999999999999999",
        f"{_JIRA_URL}#issuecomment-10100",
        "https://acme.atlassian.example/browse/PROJ-8?focusedCommentId=10100",
        f"{_JIRA_URL}?focusedCommentId=10100x",
        None,
    ],
)
def test_a_jira_follow_up_names_this_issue_and_a_valid_comment_id(objective: str | None) -> None:
    assert not is_issue_follow_up(
        objective, issue_link=_JIRA_URL, comment_prefix=_JIRA_PREFIX, kind=JIRA_CLOUD
    )


@pytest.mark.parametrize(
    ("objective", "expected"),
    [
        (f"{_LINEAR_URL}{_JIRA_PREFIX}{_LINEAR_COMMENT}", True),
        (f"{_LINEAR_URL}{_JIRA_PREFIX}{_LINEAR_COMMENT}\n\nAsked again.", True),
        (f"{_LINEAR_URL}{_JIRA_PREFIX}10100", False),
        (f"{_LINEAR_URL}{_JIRA_PREFIX}{_LINEAR_COMMENT}x", False),
        (f"{_LINEAR_URL}{_JIRA_PREFIX}{_LINEAR_COMMENT.upper()}", False),
        (f"{_LINEAR_URL}#issuecomment-{_LINEAR_COMMENT}", False),
        (_LINEAR_URL, False),
    ],
)
def test_a_linear_follow_up_names_this_issue_and_a_uuid_comment_id(
    objective: str, expected: bool
) -> None:
    assert (
        is_issue_follow_up(
            objective, issue_link=_LINEAR_URL, comment_prefix=_JIRA_PREFIX, kind=LINEAR
        )
        is expected
    )


def test_github_follow_up_recognition_is_unchanged() -> None:
    assert is_issue_follow_up(
        f"{_RELABEL_URL}#issuecomment-{2**63 - 1}",
        issue_link=_RELABEL_URL,
        comment_prefix=_GITHUB_PREFIX,
        kind=GITHUB,
    )
    assert not is_issue_follow_up(
        f"{_RELABEL_URL}#issuecomment-{2**63}",
        issue_link=_RELABEL_URL,
        comment_prefix=_GITHUB_PREFIX,
        kind=GITHUB,
    )


def test_admission_wait_expiry_result_uses_neutral_wording() -> None:
    body = result_section("capacity_wait_expired", pr_url=None)
    assert body.splitlines()[0] == (
        "Could not complete: sandbox admission did not complete before the wait expired."
    )
    assert "Cause: capacity_wait_expired" in body
    assert "no runner capacity" not in body


BUNDLE_PHASES = (
    Path(__file__).resolve().parents[3] / "examples" / "dark-factory" / "progress" / "phases.json"
)
SVG_NS = "{http://www.w3.org/2000/svg}"
BUNDLE_STAGES = [
    ("read_issue", "Reading the issue"),
    ("investigate", "Investigating the ticket"),
    ("plan", "Planning the change"),
    ("plan_review", "Reviewing the plan"),
    ("implement", "Writing the change"),
    ("review_diff", "Reviewing the diff"),
    ("publish", "Opening the pull request"),
    ("wait_ci", "Waiting for CI"),
]
_FULL_RUN = (
    "read_issue",
    "investigate",
    "pin_criteria",
    "plan",
    "plan_review",
    "failing_test",
    "implement",
    "review_diff",
    "publish",
    "wait_ci",
)


def _bundle_card(status: str, phases: tuple[str, ...]) -> tuple[PhaseView, str]:
    declaration = json.loads(BUNDLE_PHASES.read_text())
    reports = [
        ExecutionRequestPhaseReport(
            id=index + 1, execution_request_id=REQUEST, phase=phase, loop_round=None
        )
        for index, phase in enumerate(phases)
    ]
    terminal = None if status == "running" else status
    view = phase_view(declaration, reports, status, terminal)
    now = datetime(2026, 11, 16, 12, 30, 5, tzinfo=UTC)
    svg = render_card(
        CardInput(
            repo="acme-corp/acme-bot",
            issue_number=42,
            title="Add Kelvin to the unit converter",
            revision_pr=None,
            status=status,
            publishing=False,
            started_at=now - timedelta(minutes=12),
            terminal_at=None if terminal is None else now,
            now=now,
            activity=None,
            note=None,
            phase_view=view,
            cause_text=None,
        )
    )
    return view, svg


def test_a_questions_only_card_says_waiting_on_answers() -> None:
    declaration = json.loads(BUNDLE_PHASES.read_text())
    reports = [
        ExecutionRequestPhaseReport(
            id=1, execution_request_id=REQUEST, phase="investigate", loop_round=None
        )
    ]
    view = phase_view(declaration, reports, "completed", "questions_asked")
    now = datetime(2026, 11, 16, 12, 30, 5, tzinfo=UTC)
    svg = render_card(
        CardInput(
            repo="acme-corp/acme-bot",
            issue_number=42,
            title="Add Kelvin to the unit converter",
            revision_pr=None,
            status="completed",
            publishing=False,
            started_at=now - timedelta(minutes=12),
            terminal_at=now,
            now=now,
            activity=None,
            note=None,
            phase_view=view,
            cause_text=None,
            waiting_on_answers=True,
        )
    )
    assert "WAITING ON ANSWERS" in svg
    assert "Waiting on answers" in svg
    assert "SUCCEEDED" not in svg


def test_a_questions_only_card_does_not_say_succeeded_once_the_round_ends() -> None:
    declaration = json.loads(BUNDLE_PHASES.read_text())
    reports = [
        ExecutionRequestPhaseReport(
            id=1, execution_request_id=REQUEST, phase="investigate", loop_round=None
        )
    ]
    view = phase_view(declaration, reports, "completed", "questions_asked")
    now = datetime(2026, 11, 16, 12, 30, 5, tzinfo=UTC)
    svg = render_card(
        CardInput(
            repo="acme-corp/acme-bot",
            issue_number=42,
            title="Add Kelvin to the unit converter",
            revision_pr=None,
            status="completed",
            publishing=False,
            started_at=now - timedelta(minutes=12),
            terminal_at=now,
            now=now,
            activity=None,
            note=None,
            phase_view=view,
            cause_text=None,
            questions_asked=True,
        )
    )
    assert "QUESTIONS ASKED" in svg
    assert "Questions asked" in svg
    assert "WAITING ON ANSWERS" not in svg
    assert "Waiting on answers" not in svg
    assert "SUCCEEDED" not in svg
    assert "Completed" not in svg
    assert "#0969da" in svg
    root = ET.fromstring(svg)
    states = {
        group.get("data-stage"): (group.get("class") or "").split()[-1]
        for group in root.iter(f"{SVG_NS}g")
        if group.get("data-stage")
    }
    assert states["investigate"] == "done"
    assert states["implement"] == "pending"
    assert states["publish"] == "pending"
    assert states["wait_ci"] == "pending"


@pytest.mark.parametrize(
    ("status", "phases", "pill", "states"),
    [
        (
            "running",
            (*_FULL_RUN, "implement"),
            "RUNNING",
            ["done", "done", "done", "done", "current", "done", "pending", "redo"],
        ),
        ("completed", _FULL_RUN, "SUCCEEDED", ["done"] * 8),
    ],
)
def test_status_body_embeds_the_card_of_the_eight_bundle_stages(
    status: str, phases: tuple[str, ...], pill: str, states: list[str]
) -> None:
    view, svg = _bundle_card(status, phases)
    result = (
        None if status == "running" else "Opened https://github.com/acme-corp/acme-bot/pull/7\n"
    )
    body = status_body(
        final=True, pr_url=None, awaiting_answer=False,
        request_id=REQUEST, card_url=CARD, pill_label=pill, phase_view=view, result=result
    )
    assert f"![Curie status]({CARD})" in body
    assert f"Status: {pill}" in body

    root = ET.fromstring(svg)
    groups = [g for g in root.iter(f"{SVG_NS}g") if g.get("data-stage")]
    assert [g.get("data-stage") for g in groups] == [stage for stage, _label in BUNDLE_STAGES]
    labels = []
    for group in groups:
        (label,) = [e for e in group if "label" in (e.get("class") or "").split()]
        labels.append(" ".join(part.strip() for part in label.itertext() if part.strip()))
    assert labels == [label for _stage, label in BUNDLE_STAGES]
    assert [(g.get("class") or "").split()[-1] for g in groups] == states
    # Wrapped labels and round labels stay above the footer line.
    footer_y = HEIGHT - 16
    for group in groups:
        for element in group.iter():
            if element.get("y") is not None and element.tag != f"{SVG_NS}circle":
                assert float(element.get("y") or "0") <= footer_y - 15, element.attrib
