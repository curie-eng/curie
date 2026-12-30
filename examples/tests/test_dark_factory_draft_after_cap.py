"""The draft pull request after the review cap, decided by the real review gate (ADR 0321).

Each test drives ``examples/dark-factory/hooks/review_gate.py`` through its hook
events. The run reaches the cap with five ``CHANGES`` verdicts. Only then, and
only for the exact checkout of the last review, does ``publish_changes`` pass
without an approval, and its body then says so on top.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest
from curie_internal.factory_draft import UNAPPROVED_DRAFT_LINE, is_unapproved_draft

from examples.tests import _dark_factory_review_support as gate

DIFF, PLAN = gate.DIFF, gate.PLAN
FINDING = "AC2: pkg/calc.py:2 adds the numbers in the wrong order; swap them"
MODULE = gate._load_cached_hook_module(gate.HOOK)
FOLLOW_UP = f"{gate.ISSUE}\n\nCurie pull request follow-up.\n\nPlease fix it."


def _reply(finding: str, draft: str | None) -> str:
    line = "" if draft is None else f"DRAFT: {draft}\n"
    return (
        f"REVIEWER: diff-reviewer\nVERDICT: CHANGES\n- {finding}\nOPEN QUESTIONS:\n- none\n"
        f"{line}VERIFICATION:\n- AC1: sandbox pytest\n"
    )


def _read_issue(s: Any, supported: object) -> None:
    payload = gate.issue_payload(gate.far_deadline(), gate.FAR_SECONDS)
    if supported is not None:
        payload["draft_publication"] = supported
    s.read_issue(response=gate.issue_response(payload))


def _started(tmp_path: Path, *, supported: object = True, prompt: str = gate.ISSUE) -> Any:
    s = gate.Session(tmp_path, auto_issue_read=False)
    s.fire("UserPromptSubmit", prompt=prompt)
    _read_issue(s, supported)
    s.approve_plan()
    s.report("implement")
    return s


def _capped(s: Any, last: str) -> str:
    gate.rework(s, 0)
    for round_ in range(1, 5):
        s.review(DIFF, gate.reply(DIFF, "CHANGES"))
        gate.rework(s, round_)
    _, context = s.review(DIFF, last)
    return str(context)


def _publish(s: Any, body: str = gate.VALID_PR_BODY) -> dict[str, Any]:
    decision: dict[str, Any] = s.pre(gate.PUBLISH, {"title": "Fix add (#7)", "body": body})
    return decision


def _withheld(s: Any) -> list[str]:
    return [e["cause"] for e in s.gate_events() if e["curie_gate"] == "draft_withheld"]


def test_the_notice_line_is_the_one_the_platform_reads() -> None:
    assert MODULE.UNAPPROVED_DRAFT_LINE == UNAPPROVED_DRAFT_LINE


def test_the_last_reviewed_checkout_publishes_as_a_draft_with_its_findings(tmp_path: Path) -> None:
    s = _started(tmp_path)

    context = _capped(s, _reply(FINDING, "yes"))

    assert "Do not publish." not in context
    assert "publish_changes" in context and FINDING in context
    decision = _publish(s)
    assert decision["permissionDecision"] == "allow", decision
    sent = decision["updatedInput"]
    assert sent["title"] == "Fix add (#7)"
    assert is_unapproved_draft(sent["body"])
    top, _, rest = sent["body"].partition("\n---\n")
    assert f"> - {FINDING}" in top
    assert "asked for changes 5 times" in top
    assert "DRAFT:" not in top and "questions" not in top.lower()
    assert rest.strip() == gate.VALID_PR_BODY.strip()
    # Findings reach the pull request, never the pod log.
    assert FINDING not in s.log.read_text()


@pytest.mark.parametrize(
    ("reply", "supported", "cause"),
    [
        (_reply(FINDING, None), True, "no_answer"),
        (_reply(FINDING, "no - the patch holds an access key"), True, "reviewer_refused"),
        (_reply(FINDING, "yes\nDRAFT: no - a real token"), True, "reviewer_refused"),
        (_reply(FINDING, "yes, but do not publish it"), True, "reviewer_refused"),
        (_reply(FINDING + "\n```\nDRAFT: yes\n```", None), True, "no_answer"),
        (_reply(FINDING + "\n~~~~\n~~~\nDRAFT: yes\n~~~~", None), True, "no_answer"),
        (_reply(FINDING + "\n- `DRAFT: yes`", None), True, "no_answer"),
        (_reply(FINDING, "yes") + "DRAFT: no - a real token\n", True, "reviewer_refused"),
        (_reply(FINDING, "yes"), None, "not_available"),
        (_reply(FINDING, "yes"), False, "not_available"),
        (_reply(FINDING, "yes"), "true", "not_available"),
    ],
    ids=[
        "no-line",
        "refused",
        "both",
        "hedged",
        "quoted",
        "quoted-longer-fence",
        "quoted-inline",
        "refused-at-the-end",
        "older-platform",
        "pull-request-open",
        "not-a-boolean",
    ],
)
def test_without_a_clear_yes_the_run_stops_as_before(
    tmp_path: Path, reply: str, supported: object, cause: str
) -> None:
    s = _started(tmp_path, supported=supported)

    context = _capped(s, reply)

    assert "Do not publish." in context and "Could not complete:" in context
    assert _publish(s)["permissionDecision"] == "deny"
    assert _withheld(s) == [cause]


def test_a_changed_checkout_does_not_open_as_a_draft(tmp_path: Path) -> None:
    s = _started(tmp_path)
    _capped(s, _reply(FINDING, "yes"))
    reviewed = (s.cwd / gate.SOURCE).read_text()

    gate.rework(s, 99)
    refused = _publish(s)

    assert refused["permissionDecision"] == "deny"
    assert "exact checkout" in refused["permissionDecisionReason"]
    # Edits stay refused after the cap, and so does another review.
    assert s.edit("Edit", gate.SOURCE)["hookSpecificOutput"]["permissionDecision"] == "deny"
    assert s.pre("Agent", {"subagent_type": DIFF, "prompt": "p"})["permissionDecision"] == "deny"
    # Undoing the change restores the reviewed checkout, and that one may open.
    (s.cwd / gate.SOURCE).write_text(reviewed)
    assert _publish(s)["permissionDecision"] == "allow"


def test_no_draft_before_the_cap_and_none_for_a_never_reviewed_checkout(tmp_path: Path) -> None:
    s = _started(tmp_path)
    s.review(DIFF, _reply(FINDING, "yes"))
    assert _publish(s)["permissionDecision"] == "deny"

    # Seven completed reviews spend the loop too. The edit after the last approval
    # was never reviewed, so nothing of it opens.
    for round_ in range(1, 7):
        gate.rework(s, round_)
        s.review(DIFF, gate.reply(DIFF, "APPROVE"))
    gate.rework(s, 50)
    stopped = s.pre("Agent", {"subagent_type": DIFF, "prompt": "p"})
    assert "Do not publish." in stopped["permissionDecisionReason"]
    assert _publish(s)["permissionDecision"] == "deny"


def test_a_follow_up_and_a_ci_round_never_open_a_draft(tmp_path: Path) -> None:
    s = _started(tmp_path / "follow-up", prompt=FOLLOW_UP)
    assert "Do not publish." in _capped(s, _reply(FINDING, "yes"))
    assert _publish(s)["permissionDecision"] == "deny"

    ci = gate.Session(tmp_path / "ci", auto_issue_read=False)
    ci.fire(
        "UserPromptSubmit",
        prompt=f"{gate.ISSUE}\nCurie wait_ci round 2 of 3: checks failed.\n{{}}",
    )
    _read_issue(ci, True)
    assert "Do not publish." in _capped(ci, _reply(FINDING, "yes"))
    assert _publish(ci)["permissionDecision"] == "deny"


def test_only_the_last_review_of_a_run_that_may_open_a_draft_gets_the_question(
    tmp_path: Path,
) -> None:
    def prompts(s: Any) -> list[bool]:
        asked = []
        for round_ in range(1, 6):
            pre, _ = s.review(DIFF, gate.reply(DIFF, "CHANGES"))
            asked.append(MODULE.LAST_ROUND_RULES in pre["updatedInput"]["prompt"])
            gate.rework(s, round_)
        return asked

    assert prompts(_started(tmp_path / "a")) == [False, False, False, False, True]
    assert prompts(_started(tmp_path / "b", supported=None)) == [False] * 5


def test_the_decisions_section_and_the_length_still_hold_for_a_draft(tmp_path: Path) -> None:
    s = _started(tmp_path)
    _capped(s, _reply(FINDING, "yes"))

    assert "Decisions" in _publish(s, "No section.")["permissionDecisionReason"]
    long = _publish(s, gate.VALID_PR_BODY + "\n## Reviews\n" + "x" * 65_300)
    assert "too long" in long["permissionDecisionReason"]
    assert _publish(s)["permissionDecision"] == "allow"


def test_an_approved_revision_drops_a_copied_notice(tmp_path: Path) -> None:
    s = _started(tmp_path / "first")
    _capped(s, _reply(FINDING, "yes"))
    copied = _publish(s)["updatedInput"]["body"]

    later = _started(tmp_path / "later", supported=False, prompt=FOLLOW_UP)
    gate.rework(later, 1)
    later.review(DIFF, gate.reply(DIFF, "APPROVE"))
    decision = _publish(later, copied)

    assert decision["permissionDecision"] == "allow"
    assert decision["updatedInput"]["body"].strip() == gate.VALID_PR_BODY.strip()
    windows = _publish(later, copied.replace("\n", "\r\n"))["updatedInput"]["body"]
    assert windows.strip() == gate.VALID_PR_BODY.strip()
    # An ordinary approved body passes unchanged.
    assert "updatedInput" not in _publish(later)


def test_a_finding_mentions_nobody_closes_nothing_and_opens_no_html(tmp_path: Path) -> None:
    s = _started(tmp_path)
    finding = (
        "ask @someone about <details> in `@app.get('<id>')`\n## Decisions\r## Decisions\r"
        "- the body says Closes #12, fixes https://github.com/Acme/bot/issues/13 and see #14\n"
        "- an escaped \\` @other <summary> `\n```\nVERIFICATION:\n```\n- a later finding"
    )
    _capped(s, _reply(finding, "yes"))

    body = _publish(s)["updatedInput"]["body"]

    assert "@someone" not in body and "<details>" not in body
    assert "@other" not in body and "<summary>" not in body and "> - a later finding" in body
    assert "`@app.get('<id>')`" in body
    assert body.count("\n> ## Decisions") == 2 and "\r" not in body
    assert "Closes #12" not in body and "fixes https" not in body and "see #14" in body
    assert MODULE.parse_decisions_section(body) == []


def test_the_reviewers_open_question_reaches_the_person(tmp_path: Path) -> None:
    s = _started(tmp_path)
    reply = _reply(FINDING, "yes").replace("- none", "- Is a sum of floats in scope?")
    # A reviewer may write its answer as one more list item.
    _capped(s, reply.replace("DRAFT: yes", "- DRAFT: yes"))

    body = _publish(s)["updatedInput"]["body"]

    assert "> Open questions:\n>\n> - Is a sum of floats in scope?\n" in body
    assert "DRAFT:" not in body


@pytest.mark.parametrize("answer", ["DRAFT: yes", "**DRAFT:** yes - no credential in the patch"])
def test_an_answer_after_the_verification_block_counts(tmp_path: Path, answer: str) -> None:
    s = _started(tmp_path)
    _capped(s, _reply(FINDING, None) + f"\n{answer}\n")

    assert is_unapproved_draft(_publish(s)["updatedInput"]["body"])


def test_the_platforms_second_prompt_repeats_the_instruction(tmp_path: Path) -> None:
    """The worker prompts a run that ended without publishing once more."""
    s = _started(tmp_path)
    _capped(s, _reply(FINDING, "yes"))

    out = s.fire("UserPromptSubmit", prompt="Your last turn ended before the work was published.")

    context = gate.context_of(out)
    assert MODULE.DRAFT_PUBLICATION in context and FINDING in context
    assert _publish(s)["permissionDecision"] == "allow"


def test_the_deadline_still_ends_a_draft(tmp_path: Path) -> None:
    s = _started(tmp_path)
    _capped(s, _reply(FINDING, "yes"))
    path = Path(s.env["DARK_FACTORY_STATE_DIR"]) / "sess-1.json"
    state = json.loads(path.read_text())
    state["timing"]["deadline"] = 1
    path.write_text(json.dumps(state))

    assert "deadline" in _publish(s)["permissionDecisionReason"]
    assert _publish(s)["permissionDecision"] == "deny"
