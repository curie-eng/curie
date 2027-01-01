"""Prompt baseline admission through the shipped hook commands (#4813)."""

from __future__ import annotations

import importlib.util
import json
import os
import re
import shutil
import sqlite3
import subprocess
import sys
from pathlib import Path
from typing import Any

import pytest

_GIT_SHIM = r"""
import os
import signal
import sqlite3
import sys

args = sys.argv[1:]
# A candidate build (the fingerprint) starts with this call, once per build.
capture = args[-2:] == ["rev-parse", "--show-object-format"]
db = sqlite3.connect(os.environ["FACTORY_FINGERPRINT_DB"])
db.execute("INSERT INTO calls (capture) VALUES (?)", (int(capture),))
attempt = db.execute("SELECT count(*) FROM calls WHERE capture = 1").fetchone()[0]
db.commit()
db.close()
case = os.environ["FACTORY_FINGERPRINT_CASE"]
if capture:
    if case == "fail" or (case == "fail_first" and attempt == 1):
        sys.exit(1)
    if case in ("interrupt_first", "kill_first") and attempt == 1:
        os.kill(os.getpid(), signal.SIGTERM if case == "interrupt_first" else signal.SIGKILL)
    if case in ("interrupt_hook", "kill_hook"):
        os.kill(os.getppid(), signal.SIGTERM if case == "interrupt_hook" else signal.SIGKILL)
        sys.exit(1)
os.execv(os.environ["FACTORY_FINGERPRINT_REAL_GIT"], ["git", *args])
"""


class CaptureRun:
    def __init__(self, tmp_path: Path, helpers: Any) -> None:
        self.helpers = helpers
        self.session = helpers.Session(tmp_path)
        self.run = helpers.HooksJsonRuntime(self.session, other_hooks=False)
        self.database = tmp_path / "calls.sqlite3"
        with sqlite3.connect(self.database) as db:
            db.execute("CREATE TABLE calls (capture INTEGER NOT NULL)")
        real_git = shutil.which("git", path=self.session.env.get("PATH"))
        assert real_git is not None, "Git is required for the hook runtime"
        shim_dir = tmp_path / "bin"
        shim_dir.mkdir()
        shim = shim_dir / "git"
        shim.write_text(f"#!{sys.executable}\n" + _GIT_SHIM)
        shim.chmod(0o755)
        self.run.env.update(
            PATH=str(shim_dir) + os.pathsep + self.session.env.get("PATH", ""),
            PYTHONDONTWRITEBYTECODE="1",
            FACTORY_FINGERPRINT_DB=str(self.database),
            FACTORY_FINGERPRINT_REAL_GIT=real_git,
            FACTORY_FINGERPRINT_CASE="healthy",
        )

    def case(self, name: str) -> None:
        self.run.env["FACTORY_FINGERPRINT_CASE"] = name

    def prompt(self) -> str:
        outs = self.run.dispatch("UserPromptSubmit", prompt="Implement the issue")
        assert len(outs) == 1
        return str(self.helpers.context_of(outs[0]))

    def state(self) -> dict[str, Any]:
        # The hook keys its state on the Curie session when the runner sets one.
        key = self.run.env.get("CURIE_SESSION_ID") or "sess-fresh"
        path = Path(self.session.env["DARK_FACTORY_STATE_DIR"]) / f"{key}.json"
        state: dict[str, Any] = json.loads(path.read_text())
        return state

    def calls(self, *, captures_only: bool = False) -> int:
        with sqlite3.connect(self.database) as db:
            query = "SELECT count(*) FROM calls"
            if captures_only:
                query += " WHERE capture = 1"
            return int(db.execute(query).fetchone()[0])

    def plan(self, tool: str = "Agent") -> dict[str, Any]:
        out = self.run.pre(
            tool,
            {
                "subagent_type": self.helpers.PLAN,
                "description": "plan-reviewer",
                "prompt": "Review the plan",
                "model": "sonnet",
                "isolation": "worktree",
                "run_in_background": True,
            },
        )
        assert out is not None
        decision: dict[str, Any] = out["hookSpecificOutput"]
        return decision


@pytest.fixture
def capture_run(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> CaptureRun:
    monkeypatch.setattr(sys, "dont_write_bytecode", True)
    helper_path = (
        Path(__file__).resolve().parents[2] / "examples/tests/test_dark_factory_review_gate.py"
    )
    spec = importlib.util.spec_from_file_location("factory_fingerprint_helpers", helper_path)
    assert spec is not None and spec.loader is not None
    helpers = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(helpers)
    return CaptureRun(tmp_path, helpers)


def test_missing_initial_fingerprint_refuses_review_without_spending_round(
    capture_run: CaptureRun,
) -> None:
    c = capture_run
    c.case("fail")
    context = c.prompt()

    assert context.startswith("STOP.")
    assert "fingerprint" in context.lower()
    assert "new prompt" in context.lower()
    assert c.calls(captures_only=True) == 2
    assert c.state()["fingerprint"] is None

    # Bash may change the checkout, so restored Git access cannot create a baseline now.
    c.case("healthy")
    assert c.run.bash("printf '\nCHANGED = True\n' >> pkg/calc.py") == 0
    calls = c.calls()
    for tool in ("Agent", "Task", "Agent"):
        decision = c.plan(tool)
        assert decision["permissionDecision"] == "deny"
        assert "checkout_unverifiable" in decision["permissionDecisionReason"]
        assert "updatedInput" not in decision
        assert c.state()["plan"] == {"round": 0, "verdict": None}
    assert c.calls() == calls
    assert c.state()["fingerprint"] is None
    assert c.session.phases() == []
    assert c.run.decision(c.helpers.PUBLISH) == "deny"


@pytest.mark.parametrize("case", ["fail_first", "interrupt_first", "kill_first"])
def test_transient_capture_failure_recovers_before_review(
    capture_run: CaptureRun, case: str
) -> None:
    c = capture_run
    c.case(case)
    assert c.helpers.contract() in c.prompt()
    assert c.calls(captures_only=True) == 2
    assert c.state()["fingerprint"] is not None
    assert c.state()["plan"]["round"] == 0
    c.run.read_issue()

    decision = c.plan()
    assert decision["permissionDecision"] == "allow"
    updated = decision["updatedInput"]
    assert updated["run_in_background"] is False
    assert "model" not in updated and "isolation" not in updated
    result = c.run.dispatch(
        "PostToolUse",
        "Agent",
        tool_input=updated,
        tool_response={
            "content": [{"type": "text", "text": c.helpers.reply(c.helpers.PLAN, "APPROVE")}]
        },
    )
    assert result[0] is not None
    assert "APPROVED" in result[0]["hookSpecificOutput"]["additionalContext"]
    assert c.state()["plan"] == {"round": 1, "verdict": "APPROVE"}
    assert c.calls(captures_only=True) == 3


@pytest.mark.parametrize("case", ["interrupt_hook", "kill_hook"])
def test_capture_interruption_saves_reset_and_cannot_capture_later(
    capture_run: CaptureRun, case: str
) -> None:
    c = capture_run
    c.prompt()
    c.run.read_issue()
    assert "APPROVED" in c.run.review(c.helpers.PLAN, "APPROVE")
    assert "APPROVED" in c.run.review(c.helpers.DIFF, "APPROVE")
    c.case(case)
    # A prompt in the same session continues that run and takes no new
    # fingerprint, so the next run is a new Curie session's first prompt.
    c.run.env["CURIE_SESSION_ID"] = "curie-next-run"
    with pytest.raises(subprocess.CalledProcessError):
        c.prompt()

    state = c.state()
    assert state["fingerprint"] is None
    assert state["plan"] == {"round": 0, "verdict": None}
    assert state["diff"] == {"round": 0, "verdict": None}
    assert state["workflow"] is False
    assert state["stage"] is None
    c.case("healthy")
    calls = c.calls()
    assert c.plan()["permissionDecision"] == "deny"
    assert c.run.decision(c.helpers.PUBLISH) == "deny"
    assert c.calls() == calls
    assert c.state()["plan"]["round"] == 0


@pytest.mark.parametrize("mutate", [False, True])
def test_a_fresh_prompt_recovers_round_one_and_still_checks_for_changes(
    capture_run: CaptureRun, mutate: bool
) -> None:
    c = capture_run
    c.case("fail")
    assert c.prompt().startswith("STOP.")
    assert c.plan()["permissionDecision"] == "deny"
    assert c.run.bash("printf '\nREPAIRED = True\n' >> pkg/calc.py") == 0
    c.case("healthy")
    assert c.helpers.contract() in c.prompt()
    assert c.state()["plan"] == {"round": 0, "verdict": None}
    c.run.read_issue()
    if mutate:
        assert c.run.bash("printf '\nLATER = True\n' >> pkg/calc.py") == 0

    context = c.run.review(c.helpers.PLAN, "APPROVE")
    # The recovered run reaches plan review round 1.
    assert c.session.phases() == [("plan_review", 1)]
    if mutate:
        assert context.startswith("STOP.")
        assert "checkout_changed_before_plan_approval" in context
        assert c.state()["plan"]["verdict"] is None
        assert c.run.decision(c.helpers.PUBLISH) == "deny"
    else:
        assert "APPROVED" in context
        assert c.state()["plan"] == {"round": 1, "verdict": "APPROVE"}


def test_task_notification_preserves_the_baseline_without_recapturing(
    capture_run: CaptureRun,
) -> None:
    c = capture_run
    c.prompt()
    c.run.read_issue()
    assert "APPROVED" in c.run.review(c.helpers.PLAN, "APPROVE")
    before, calls = c.state(), c.calls()
    c.case("fail")

    assert c.run.dispatch("UserPromptSubmit", prompt=c.helpers._TASK_NOTIFICATION) == [None]
    assert c.state() == before
    assert c.calls() == calls
    denied = c.run.pre(
        "Agent",
        {
            "subagent_type": c.helpers.DIFF,
            "description": "diff-reviewer",
            "prompt": "Review the diff",
        },
    )
    assert denied is not None
    assert denied["hookSpecificOutput"]["permissionDecision"] == "deny"
    assert c.state() == before
    c.case("healthy")
    assert "APPROVED" in c.run.review(c.helpers.DIFF, "APPROVE")


def test_ci_fix_round_needs_no_initial_fingerprint(capture_run: CaptureRun) -> None:
    c = capture_run
    c.case("fail")
    context = c.run.dispatch("UserPromptSubmit", prompt=c.helpers._ci_prompt(2))

    assert c.helpers.contract() in c.helpers.context_of(context[0])
    # The CI round records its base commit (#5230) but takes no initial fingerprint.
    assert c.calls(captures_only=True) == 0
    assert re.fullmatch(r"[0-9a-f]{40}", c.state()["base"] or "")
    assert c.state()["stage"] == "implement"
    assert c.state()["fingerprint"] is None
    c.run.read_issue()
    assert c.plan()["permissionDecision"] == "deny"
    denied = c.run.pre(
        "Agent",
        {
            "subagent_type": c.helpers.DIFF,
            "description": "diff-reviewer",
            "prompt": "Review the diff",
        },
    )
    assert denied is not None
    assert denied["hookSpecificOutput"]["permissionDecision"] == "deny"
    assert c.state()["diff"]["round"] == 0
    assert c.state()["stopped"] is None
    assert c.state()["fingerprint"] is None
    c.case("healthy")
    assert "APPROVED" in c.run.review(c.helpers.DIFF, "APPROVE")
    assert c.state()["fingerprint"] is None


def test_an_edit_after_a_late_diff_approval_can_be_reviewed_and_published(
    capture_run: CaptureRun,
) -> None:
    """An approval spends no diff round, so a late edit gets a new review (#6483)."""
    c = capture_run
    c.prompt()
    c.run.read_issue()
    c.run.review(c.helpers.PLAN, "APPROVE")
    for n in range(4):
        c.run.review(c.helpers.DIFF, "CHANGES")
        c.helpers.rework(c.session, n)
    assert "round 5: APPROVED" in c.run.review(c.helpers.DIFF, "APPROVE")
    c.helpers.rework(c.session, 4)

    assert "round 5: APPROVED" in c.run.review(c.helpers.DIFF, "APPROVE")

    published = c.run.pre(c.helpers.PUBLISH, {})
    assert published is not None
    assert published["hookSpecificOutput"]["permissionDecision"] == "allow"


def test_initial_fingerprint_tolerates_slow_contended_checkout_within_hook_timeout(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A contended checkout past the old 7s limit still fingerprints within the hook timeout."""
    import curie_runner.workspace_snapshot as ws

    repo_root = Path(__file__).resolve().parents[2]
    bundle = repo_root / "examples" / "dark-factory"
    helper_path = repo_root / "examples/tests/test_dark_factory_review_gate.py"
    helper_spec = importlib.util.spec_from_file_location("factory_fp_budget_helpers", helper_path)
    assert helper_spec is not None and helper_spec.loader is not None
    helpers = importlib.util.module_from_spec(helper_spec)
    helper_spec.loader.exec_module(helpers)

    session = helpers.Session(tmp_path)
    gate_spec = importlib.util.spec_from_file_location(
        "review_gate_budget_test", bundle / "hooks/review_gate.py"
    )
    assert gate_spec is not None and gate_spec.loader is not None
    gate = importlib.util.module_from_spec(gate_spec)
    gate_spec.loader.exec_module(gate)

    clock = [100.0]

    def fake_monotonic() -> float:
        return clock[0]

    real_observe = ws._observe

    def slow_observe(*args: Any, **kwargs: Any) -> Any:
        clock[0] += 4.5
        return real_observe(*args, **kwargs)

    monkeypatch.setattr(gate.time, "monotonic", fake_monotonic)
    monkeypatch.setattr(ws.time, "monotonic", fake_monotonic)
    monkeypatch.setattr(ws, "_observe", slow_observe)

    state: dict[str, Any] = {"workspace": str(session.cwd), "base": None}
    digest = gate._prompt_fingerprint(state)
    assert digest is not None and re.fullmatch(r"[0-9a-f]{64}", digest)
    assert state["base"] is not None

    # Exceeding the raised budget still fails closed (returns None).
    def exhausted_observe(*args: Any, **kwargs: Any) -> Any:
        clock[0] += gate.GIT_BUDGET_SECONDS + 1.0
        return real_observe(*args, **kwargs)

    monkeypatch.setattr(ws, "_observe", exhausted_observe)
    assert gate._prompt_fingerprint({"workspace": str(session.cwd), "base": state["base"]}) is None

    hooks = json.loads((bundle / "hooks/hooks.json").read_text())["hooks"]
    review_timeouts = [
        hook["timeout"]
        for entries in hooks.values()
        for entry in entries
        for hook in entry["hooks"]
        if "review_gate.py" in hook["command"]
    ]
    assert review_timeouts
    assert all(timeout > gate.GIT_BUDGET_SECONDS for timeout in review_timeouts)
