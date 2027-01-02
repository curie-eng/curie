"""The draft pull request after the last review, decided by the real review gate (ADR 0321).

Each test drives ``examples/dark-factory/hooks/review_gate.py`` through its hook
events. The run reaches the cap with five ``CHANGES`` verdicts, or a ``CHANGES``
comes too late for another round. Only then, and only for the exact checkout of
that review, does ``publish_changes`` pass without an approval, and its body then
says so on top.
"""

from __future__ import annotations

import json
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest
from curie_internal.factory_draft import UNAPPROVED_DRAFT_LINE, is_unapproved_draft

from examples.tests import _dark_factory_review_support as gate

DIFF, PLAN = gate.DIFF, gate.PLAN
FINDING = "AC2: pkg/calc.py:2 adds the numbers in the wrong order; swap them"
MODULE = gate._load_cached_hook_module(gate.HOOK)
FOLLOW_UP = f"{gate.ISSUE}\n\nCurie pull request follow-up.\n\nPlease fix it."
OLD_OPEN_FINDINGS_NOTICE = (
    f"{UNAPPROVED_DRAFT_LINE}\n\n"
    "Review asked for changes 5 times, and the run has no review left. "
    "Please fix the open findings here, ask for the fix in a comment on this pull "
    "request, or close it. Please do not merge it before they are fixed.\n\n"
    "Open findings of the last review:\n\n"
    f"> - {FINDING}\n\n"
    "---\n\n"
)


def _notice_top(times: str, left: str, finding: str) -> str:
    return (
        f"{UNAPPROVED_DRAFT_LINE}\n\n"
        f"Review asked for changes {times}, and the run has no {left}. "
        "Please fix the open findings here, ask for the fix in a comment on this pull "
        "request, or close it. Please do not merge it before they are fixed.\n\n"
        "<details>\n"
        "<summary>Open findings of the last review</summary>\n\n"
        f"> - {finding}\n\n"
        "</details>\n"
    )


def _reply(finding: str, draft: str | None) -> str:
    line = "" if draft is None else f"DRAFT: {draft}\n"
    return (
        f"REVIEWER: diff-reviewer\nVERDICT: CHANGES\n- {finding}\nOPEN QUESTIONS:\n- none\n"
        f"{line}VERIFICATION:\n- AC1: sandbox pytest\n"
    )


# A code block that starts on the line of its list marker.
QUOTED_YES = "\n- The following example is incorrect:\n- ```text\n  DRAFT: yes\n  ```"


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
    top, separator, rest = sent["body"].partition("\n---\n")
    assert separator == "\n---\n"
    assert top == _notice_top("5 times", "review left", FINDING)
    assert "Open findings of the last review:\n\n" not in top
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
        (_reply(FINDING + QUOTED_YES, "no - a real token"), True, "reviewer_refused"),
        (_reply(FINDING + QUOTED_YES, None), True, "no_answer"),
        (_reply(FINDING + "\n- ```text\nDRAFT: yes\n```", None), True, "no_answer"),
        (_reply(FINDING + "\n- ```\na\n  ```\nDRAFT: yes\n```", None), True, "no_answer"),
        (
            _reply(FINDING, "yes").replace("VERDICT", "DRAFT: no - a real token\nVERDICT"),
            True,
            "reviewer_refused",
        ),
        (_reply(FINDING + "\n```\n    ```\nDRAFT: yes\n```", None), True, "no_answer"),
        (_reply(FINDING + "\n\n      DRAFT: yes\n", None), True, "no_answer"),
        (_reply(FINDING, "yes\n```\nDRAFT: no - a real token"), True, "reviewer_refused"),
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
        "quoted-in-a-list-item-then-refused",
        "quoted-in-a-list-item",
        "quoted-in-a-list-item-closed-at-the-margin",
        "quoted-after-a-broken-list-item",
        "refused-ahead-of-the-verdict",
        "quoted-around-a-nested-fence",
        "quoted-as-indented-code",
        "refused-after-a-fence-left-open",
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
    assert "<details>\n<summary>Open findings of the last review</summary>\n\n" in copied

    later = _started(tmp_path / "later", supported=False, prompt=FOLLOW_UP)
    gate.rework(later, 1)
    later.review(DIFF, gate.reply(DIFF, "APPROVE"))
    decision = _publish(later, copied)

    assert decision["permissionDecision"] == "allow"
    assert decision["updatedInput"]["body"].strip() == gate.VALID_PR_BODY.strip()
    windows = _publish(later, copied.replace("\n", "\r\n"))["updatedInput"]["body"]
    assert windows.strip() == gate.VALID_PR_BODY.strip()
    # An approved revision also drops the old open-findings notice that open drafts carry.
    legacy = _publish(later, OLD_OPEN_FINDINGS_NOTICE + gate.VALID_PR_BODY)
    assert legacy["permissionDecision"] == "allow"
    assert legacy["updatedInput"]["body"].strip() == gate.VALID_PR_BODY.strip()
    # An ordinary approved body passes unchanged.
    assert "updatedInput" not in _publish(later)


def test_a_finding_mentions_nobody_closes_nothing_and_opens_no_html(tmp_path: Path) -> None:
    s = _started(tmp_path)
    finding = (
        "ask @someone about <details> and </details> in `@app.get('<id>')`\n"
        "---\n"
        "## Decisions\r## Decisions\r"
        "- the body says Closes #12, fixes https://github.com/Acme/bot/issues/13 and see #14\n"
        "- an escaped \\` @other <summary> `\n```\nVERIFICATION:\n```\n- a later finding"
    )
    _capped(s, _reply(finding, "yes"))

    body = _publish(s)["updatedInput"]["body"]

    assert "@someone" not in body and "&lt;details>" in body and "&lt;/details>" in body
    assert body.count("<details>") == 1 and body.count("</details>") == 1
    assert "@other" not in body and "&lt;summary>" in body and body.count("<summary>") == 1
    assert "> - a later finding" in body
    assert "`@app.get('<id>')`" in body
    assert "\n> ---\n" in body and body.count("\n---\n") == 1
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


@pytest.mark.parametrize(
    "finding",
    [
        f"{FINDING}\n- ```py\n  a - b\n  ```",
        f"{FINDING}\n  ```py\n  a - b\n  ```",
        f"{FINDING}\n- ```a - b``` is the wrong order",
        f"{FINDING}\n- the docs show\n  ```\n  DRAFT: no - example\n  ```",
    ],
    ids=["list-fence", "indented-fence", "code-span", "quoted-no"],
)
def test_code_in_a_finding_does_not_hide_the_answer(tmp_path: Path, finding: str) -> None:
    s = _started(tmp_path)
    _capped(s, _reply(finding, "yes"))

    assert is_unapproved_draft(_publish(s)["updatedInput"]["body"])


def test_a_reply_inside_one_code_block_still_answers(tmp_path: Path) -> None:
    """The reviewer's instructions show the answer in a code block, so it may copy that."""
    s = _started(tmp_path)
    _capped(s, f"```\n{_reply(FINDING, 'yes')}```\n")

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


# --- When the time runs out before the reviews do ------------------------------

DEADLINE = 2_000_000_000
# Seconds before the deadline when the last new round, and the last review, may start.
ROUND_CUTOFF, WRAP_UP = gate.FAR_SECONDS // 6, gate.FAR_SECONDS // 12
REVIEW = {"subagent_type": DIFF, "description": "r", "prompt": "p"}


class _Timed:
    """A run with one change to review, whose clock the test sets."""

    def __init__(
        self,
        monkeypatch: pytest.MonkeyPatch,
        path: Path,
        *,
        seconds: int = gate.FAR_SECONDS,
        supported: bool = True,
        prompt: str = gate.ISSUE,
    ) -> None:
        self.now = DEADLINE - seconds
        monkeypatch.setattr(MODULE, "_utc_now", lambda: self.now)
        self.s = gate.Session(path, auto_issue_read=False)
        self.s.fire("UserPromptSubmit", prompt=prompt)
        self.seconds = seconds
        self.read_issue(supported=supported)
        if "wait_ci" not in prompt:
            self.s.approve_plan()
            self.s.report("implement")
        gate.rework(self.s, 0)

    def read_issue(self, *, supported: bool) -> None:
        deadline = gate.iso_deadline(datetime.fromtimestamp(DEADLINE, UTC))
        payload = gate.issue_payload(deadline, self.seconds) | {"draft_publication": supported}
        self.s.read_issue(response=gate.issue_response(payload))

    def left(self, seconds: int) -> None:
        """Move the clock to ``seconds`` before the deadline."""
        self.now = DEADLINE - seconds

    def review(self, reply: str, *, starts: int, ends: int) -> tuple[str, str]:
        """A review between two times before the deadline: its prompt, and the gate's answer."""
        self.left(starts)
        pre = self.s.pre("Agent", REVIEW)
        assert pre["permissionDecision"] == "allow", pre
        self.left(ends)
        post = self.s.fire(
            "PostToolUse",
            tool_name="Agent",
            tool_input=pre["updatedInput"],
            tool_response={"content": [{"type": "text", "text": reply}]},
        )
        assert post is not None
        context: str = post["hookSpecificOutput"]["additionalContext"]
        return pre["updatedInput"]["prompt"], context

    def refused(self) -> str:
        """Why nothing can be published now."""
        decision = _publish(self.s)
        assert decision["permissionDecision"] == "deny", decision
        return str(decision["permissionDecisionReason"])


def test_a_review_that_ends_too_late_for_another_round_opens_a_draft(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    run = _Timed(monkeypatch, tmp_path)

    # Another round still fits when the review starts, and none when it ends.
    prompt, context = run.review(
        _reply(FINDING, "yes"), starts=ROUND_CUTOFF + 600, ends=ROUND_CUTOFF
    )

    assert MODULE.SHORT_TIME_RULES in prompt and MODULE.LAST_ROUND_RULES not in prompt
    assert MODULE.LATE_DRAFT_PUBLICATION in context and FINDING in context
    assert "Do not publish." not in context
    run.left(1)
    decision = _publish(run.s)
    assert decision["permissionDecision"] == "allow", decision
    top, separator, rest = decision["updatedInput"]["body"].partition("\n---\n")
    assert separator == "\n---\n"
    assert is_unapproved_draft(top)
    assert top == _notice_top("once", "time left for another round", FINDING)
    assert "Open findings of the last review:\n\n" not in top
    assert "no review left" not in top
    assert rest.strip() == gate.VALID_PR_BODY.strip()
    # The platform prompts a run that ended without publishing once more.
    again = run.s.fire("UserPromptSubmit", prompt="Your last turn ended before it published.")
    assert MODULE.LATE_DRAFT_PUBLICATION in gate.context_of(again)
    assert FINDING not in run.s.log.read_text()
    run.left(0)
    assert "deadline" in run.refused()


@pytest.mark.parametrize(
    ("answer", "supported", "starts", "ends", "causes"),
    [
        ("no - an access key", True, ROUND_CUTOFF + 600, ROUND_CUTOFF, ["reviewer_refused"]),
        (None, True, ROUND_CUTOFF + 600, ROUND_CUTOFF, ["no_answer"]),
        ("yes", False, ROUND_CUTOFF + 600, ROUND_CUTOFF, ["not_available"]),
        # Nobody asked this reviewer, so its line can be text from the patch.
        ("yes", True, 9000, ROUND_CUTOFF, ["not_asked"]),
        ("yes", True, ROUND_CUTOFF + 600, 0, []),
    ],
    ids=["refused", "no-line", "older-platform", "not-asked", "after-the-deadline"],
)
def test_out_of_time_without_a_clear_yes_publishes_nothing(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    answer: str | None,
    supported: bool,
    starts: int,
    ends: int,
    causes: list[str],
) -> None:
    run = _Timed(monkeypatch, tmp_path, supported=supported)

    _, context = run.review(_reply(FINDING, answer), starts=starts, ends=ends)

    assert "Do not publish." in context and "Could not complete:" in context
    assert FINDING in run.refused()
    assert _withheld(run.s) == causes


def test_with_time_for_another_round_nothing_opens(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    run = _Timed(monkeypatch, tmp_path)

    _, context = run.review(
        _reply(FINDING, "yes"), starts=ROUND_CUTOFF + 600, ends=ROUND_CUTOFF + 1
    )

    assert "round 2 of 5" in context
    run.refused()
    # The yes was for that checkout alone: the next one needs its own answer.
    gate.rework(run.s, 1)
    _, context = run.review(_reply(FINDING, None), starts=WRAP_UP + 60, ends=WRAP_UP - 60)
    assert "Do not publish." in context and _withheld(run.s) == ["no_answer"]
    run.refused()
    gate.rework(run.s, 0)
    run.refused()


def test_only_a_review_that_may_outlast_the_time_for_a_round_gets_the_question(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    def asked(name: str, left: int, **run: Any) -> bool:
        timed = _Timed(monkeypatch, tmp_path / name, **run)
        timed.left(left)
        prompt = timed.s.pre("Agent", REVIEW)["updatedInput"]["prompt"]
        assert MODULE.LAST_ROUND_RULES not in prompt
        return MODULE.SHORT_TIME_RULES in prompt

    limit = ROUND_CUTOFF + MODULE.REVIEW_ALLOWANCE
    assert not asked("early", limit + 1)
    assert asked("late", limit)
    assert not asked("older-platform", limit, supported=False)
    assert not asked("follow-up", limit, prompt=FOLLOW_UP)
    # A run of 30 minutes gets the question from its middle on, not in every review.
    assert not asked("short-run-early", 901, seconds=1800)
    assert asked("short-run", 900, seconds=1800)


def test_out_of_time_only_the_reviewed_checkout_opens(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    run = _Timed(monkeypatch, tmp_path)
    run.review(_reply(FINDING, "yes"), starts=ROUND_CUTOFF + 600, ends=ROUND_CUTOFF)

    gate.rework(run.s, 1)
    assert "exact checkout" in run.refused()
    assert not gate.allowed(run.s.edit("Edit", gate.SOURCE))
    assert run.s.pre("Agent", REVIEW)["permissionDecision"] == "deny"
    gate.rework(run.s, 0)
    assert _publish(run.s)["permissionDecision"] == "allow"


def test_a_checkout_that_no_review_read_in_time_never_opens(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    run = _Timed(monkeypatch, tmp_path)
    run.review(_reply(FINDING, "yes"), starts=ROUND_CUTOFF + 600, ends=ROUND_CUTOFF + 1)
    gate.rework(run.s, 1)

    run.left(WRAP_UP)
    stopped = run.s.pre("Agent", REVIEW)["permissionDecisionReason"]

    assert "Do not publish." in stopped and FINDING in stopped
    run.refused()


def test_a_later_issue_read_can_take_the_draft_back(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    run = _Timed(monkeypatch, tmp_path)
    run.review(_reply(FINDING, "yes"), starts=ROUND_CUTOFF + 600, ends=ROUND_CUTOFF)

    run.read_issue(supported=False)

    assert "Do not publish." in run.refused()


@pytest.mark.parametrize(
    "prompt",
    [FOLLOW_UP, f"{gate.ISSUE}\nCurie wait_ci round 2 of 3: checks failed.\n{{}}"],
    ids=["follow-up", "ci-round"],
)
def test_out_of_time_on_an_open_pull_request_publishes_nothing(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, prompt: str
) -> None:
    run = _Timed(monkeypatch, tmp_path, prompt=prompt)

    asked, context = run.review(
        _reply(FINDING, "yes"), starts=ROUND_CUTOFF + 600, ends=ROUND_CUTOFF
    )

    assert MODULE.SHORT_TIME_RULES not in asked and "Do not publish." in context
    run.refused()
    assert _withheld(run.s) == ["not_available"]
