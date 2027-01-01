"""Budget accounting and the per-run output-token halt."""

from typing import Any

import anyio
import pytest
from aci_protocol import Event, SessionStatus, parse_ndjson
from claude_agent_sdk import AssistantMessage, ResultMessage, TextBlock
from curie_runner import BudgetTracker, RunTracer, SideEffectClassifier
from curie_runner.adapter import _SeededSessionStore, build_structured_resume
from curie_runner.budget import BUDGET_CLASSIFICATION
from curie_runner.fake import FakeModelSession
from curie_runner.session import SessionRunner


def test_tracker_sums_per_message_output() -> None:
    tracker = BudgetTracker(ceiling=100)
    tracker.add_increment({"output_tokens": 40})
    assert not tracker.exceeded
    tracker.add_increment({"output_tokens": 90})  # per-message output accumulates
    assert tracker.used == 130
    assert tracker.exceeded


def test_deduplicates_message_ids() -> None:
    # The SDK can repeat one response's id and usage across content blocks:
    # https://code.claude.com/docs/en/agent-sdk/cost-tracking
    tracker = BudgetTracker(ceiling=150)
    for _ in range(3):
        tracker.add_increment({"output_tokens": 100}, message_id="msg_same")
        assert tracker.used == 100
        assert not tracker.exceeded

    tracker.add_increment({"output_tokens": 75}, message_id="msg_new")
    assert tracker.used == 175
    assert tracker.exceeded


@pytest.mark.parametrize("message_id", [None, ""])
def test_counts_usage_without_message_id(message_id: str | None) -> None:
    tracker = BudgetTracker(ceiling=150)
    for _ in range(3):
        tracker.add_increment({"output_tokens": 100}, message_id=message_id)
    assert tracker.used == 300
    assert tracker.exceeded


def test_terminal_total_can_raise_usage() -> None:
    tracker = BudgetTracker(ceiling=150)
    for _ in range(3):
        tracker.add_increment({"output_tokens": 100}, message_id="msg_same")
    tracker.set_total({"output_tokens": 175})
    assert tracker.used == 175
    assert tracker.exceeded


def test_terminal_total_is_not_added() -> None:
    # An 80-token reply reported on both the assistant message and the terminal
    # result must count once, not 160, so it stays under a 100 ceiling.
    tracker = BudgetTracker(ceiling=100)
    tracker.add_increment({"output_tokens": 80})
    tracker.set_total({"output_tokens": 80})
    assert tracker.used == 80
    assert not tracker.exceeded


def test_tracker_uses_terminal_total_when_no_increments() -> None:
    tracker = BudgetTracker(ceiling=100)
    tracker.set_total({"output_tokens": 150})  # usage only on the result
    assert tracker.used == 150
    assert tracker.exceeded


@pytest.mark.parametrize(
    "usage", [None, {}, {"input_tokens": 5}, {"output_tokens": "100"}, {"output_tokens": None}]
)
def test_ignores_invalid_usage(usage: dict[str, object] | None) -> None:
    tracker = BudgetTracker(ceiling=100)
    tracker.add_increment(usage)
    assert tracker.used == 0


def test_zero_ceiling_is_unlimited() -> None:
    tracker = BudgetTracker(ceiling=0)
    tracker.add_increment({"output_tokens": 10_000})
    assert not tracker.exceeded


def test_implementer_and_subagents_are_one_total() -> None:
    tracker = BudgetTracker(ceiling=100)
    tracker.add_increment({"output_tokens": 60}, "msg_main")
    tracker.add_increment({"output_tokens": 40}, "msg_review", subagent=True)
    # The result's total is the implementer's alone, so it adds nothing here.
    tracker.set_total({"output_tokens": 60})
    assert tracker.used == 100
    assert not tracker.exceeded
    tracker.add_increment({"output_tokens": 1}, "msg_review_2", subagent=True)
    assert tracker.exceeded


def test_a_final_count_replaces_the_opening_one() -> None:
    tracker = BudgetTracker(ceiling=100)
    tracker.add_increment({"output_tokens": 1}, "msg_a")
    tracker.add_increment({"output_tokens": 90}, "msg_a")
    tracker.add_increment({"output_tokens": 1}, "msg_a")
    assert tracker.used == 90


def test_a_forked_subagent_repeating_the_implementers_call_adds_nothing() -> None:
    tracker = BudgetTracker(ceiling=100)
    tracker.add_increment({"output_tokens": 90}, "msg_a")
    tracker.add_increment({"output_tokens": 90}, "msg_a", subagent=True)
    assert tracker.used == 90


def test_the_mirror_reports_only_calls_the_subagent_made() -> None:
    """A fork's transcript opens with copies of messages from any earlier turn."""

    def entry(message_id: str, output: int) -> dict[str, Any]:
        usage = {"output_tokens": output}
        return {"type": "assistant", "message": {"id": message_id, "model": "m", "usage": usage}}

    empty: Any = build_structured_resume([], curie_session_id="s", cwd=None).session_store
    main = {**empty._key}
    fork = {**main, "subpath": "subagents/agent-1"}
    # A resumed session starts from the entries of the turns before it.
    store = _SeededSessionStore(main, [entry("msg_resumed", 80)], checkpoint_required=True)

    async def go() -> None:
        await store.append(main, [entry("msg_earlier", 70)])
        copies = [entry("msg_resumed", 80), entry("msg_earlier", 70)]
        await store.append(fork, [*copies, entry("msg_fork", 30)])

    anyio.run(go)
    assert [(c.message_id, c.usage, c.subagent) for c in store.take_subagent_calls()] == [
        ("msg_fork", {"output_tokens": 30}, True)
    ]
    assert store.take_subagent_calls() == []


def _result(text: str | None, *, output: int, subtype: str = "success") -> ResultMessage:
    return ResultMessage(
        subtype=subtype,
        duration_ms=1,
        duration_api_ms=1,
        is_error=subtype != "success",
        num_turns=1,
        session_id="s",
        result=text,
        usage={"output_tokens": output},
    )


def _event() -> Event:
    return Event(type="message", text="hi", user="U1", ts="1.0")


def _run(runner: SessionRunner, event: Event) -> list:
    lines: list[str] = []

    async def go() -> None:
        await runner.start()
        async for line in runner.run_turn(event):
            lines.append(line)

    anyio.run(go)
    return parse_ndjson("".join(lines))


def _runner(script, ceiling: int) -> tuple[SessionRunner, FakeModelSession]:
    fake = FakeModelSession(lambda: script)
    runner = SessionRunner(
        max_usd_per_day=None,
        held_secrets=frozenset(),
        session_factory=lambda: fake,
        ceiling=ceiling,
        tracer=RunTracer(None),
        classifier=SideEffectClassifier(),
        trace_name="t",
    )
    return runner, fake


def test_budget_halt_on_assistant_usage() -> None:
    script = [
        AssistantMessage(
            content=[TextBlock(text="thinking hard")],
            model="fake",
            usage={"output_tokens": 500},
        ),
        AssistantMessage(content=[TextBlock(text="and harder")], model="fake"),
        _result("done", output=500),
    ]
    runner, fake = _runner(script, ceiling=10)
    events = _run(runner, _event())

    assert [e.text.strip() for e in events if e.type == "text_delta"] == ["thinking hard"]
    final = events[-1]
    assert final.type == "final"
    assert final.status == SessionStatus.CLASSIFIED_FAILURE
    assert any(e.type == "error" and e.classification == BUDGET_CLASSIFICATION for e in events)
    # The run was actually halted, not just relabelled.
    assert fake.interrupts >= 1
    assert runner.status == SessionStatus.CLASSIFIED_FAILURE


@pytest.mark.parametrize("counted_on_message", [False, True])
def test_a_finished_turn_over_the_ceiling_keeps_its_result(counted_on_message: bool) -> None:
    script = [
        AssistantMessage(
            content=[TextBlock(text="all done")],
            model="fake",
            usage={"output_tokens": 999} if counted_on_message else None,
        ),
        _result("all done", output=999),
    ]
    runner, fake = _runner(script, ceiling=10)
    events = _run(runner, _event())
    assert events[-1].type == "final"
    assert events[-1].status == SessionStatus.DONE
    assert events[-1].text == "all done"
    assert not any(e.type == "error" for e in events)
    assert fake.interrupts == 0


def test_a_failed_turn_over_the_ceiling_is_a_budget_halt() -> None:
    # The worker never retries a budget halt, so a run that failed past its
    # ceiling must not come back as a retryable failure.
    script = [_result(None, output=999, subtype="error_during_execution")]
    runner, _ = _runner(script, ceiling=10)
    events = _run(runner, _event())
    assert events[-1].status == SessionStatus.CLASSIFIED_FAILURE
    errors = [e.classification for e in events if e.type == "error"]
    assert errors[-1] == BUDGET_CLASSIFICATION


def test_the_cli_writing_its_own_message_is_not_another_model_call() -> None:
    script = [
        AssistantMessage(
            content=[TextBlock(text="all done")], model="fake", usage={"output_tokens": 999}
        ),
        AssistantMessage(content=[TextBlock(text="No response needed.")], model="<synthetic>"),
        _result("all done", output=999),
    ]
    runner, fake = _runner(script, ceiling=10)
    assert _run(runner, _event())[-1].status == SessionStatus.DONE
    assert fake.interrupts == 0


def test_no_false_halt_from_terminal_double_report() -> None:
    # Same 80 tokens reported on the assistant message and the terminal result
    # must not sum to 160 and trip a 100 ceiling.
    script = [
        AssistantMessage(content=[TextBlock(text="hi")], model="fake", usage={"output_tokens": 80}),
        ResultMessage(
            subtype="success",
            duration_ms=1,
            duration_api_ms=1,
            is_error=False,
            num_turns=1,
            session_id="s",
            result="hi",
            usage={"output_tokens": 80},
        ),
    ]
    runner, _ = _runner(script, ceiling=100)
    events = _run(runner, _event())
    assert events[-1].type == "final"
    assert events[-1].status == SessionStatus.DONE


def test_under_budget_completes_done() -> None:
    script = [
        AssistantMessage(content=[TextBlock(text="hello")], model="fake"),
        ResultMessage(
            subtype="success",
            duration_ms=1,
            duration_api_ms=1,
            is_error=False,
            num_turns=1,
            session_id="s",
            result="hello",
            usage={"output_tokens": 5},
        ),
    ]
    runner, _ = _runner(script, ceiling=1000)
    events = _run(runner, _event())
    assert events[-1].type == "final"
    assert events[-1].status == SessionStatus.DONE


@pytest.mark.parametrize("new_response", [False, True])
def test_duplicate_usage_does_not_halt_early(new_response: bool) -> None:
    # Repeated SDK response blocks, as documented in the cost tracking guide:
    # https://code.claude.com/docs/en/agent-sdk/cost-tracking
    script = [
        AssistantMessage(
            content=[TextBlock(text=f"block {i}")],
            model="fake",
            message_id="msg_same",
            usage={"output_tokens": 100},
        )
        for i in range(3)
    ]
    if new_response:
        script.append(
            AssistantMessage(
                content=[TextBlock(text="new response")],
                model="fake",
                message_id="msg_new",
                usage={"output_tokens": 75},
            )
        )
        script.append(AssistantMessage(content=[TextBlock(text="one more")], model="fake"))
    script.append(
        ResultMessage(
            subtype="success",
            duration_ms=1,
            duration_api_ms=1,
            is_error=False,
            num_turns=1,
            session_id="s",
            result="done",
            usage={"output_tokens": 175 if new_response else 100},
        )
    )
    runner, fake = _runner(script, ceiling=150)
    events = _run(runner, _event())
    # All repeated blocks must be delivered before any budget halt. A new
    # response that crosses the ceiling is delivered too; the one after it is not.
    texts = [e.text.strip() for e in events if e.type == "text_delta"]
    assert texts == ["block 0", "block 1", "block 2"] + (["new response"] if new_response else [])
    assert fake.interrupts == int(new_response)
    assert events[-1].type == "final"
    expected = SessionStatus.CLASSIFIED_FAILURE if new_response else SessionStatus.DONE
    assert events[-1].status == expected
    assert (
        any(e.type == "error" and e.classification == BUDGET_CLASSIFICATION for e in events)
        is new_response
    )


def test_deduplication_resets_each_turn() -> None:
    script = []
    runner, fake = _runner(script, ceiling=150)

    async def go() -> None:
        await runner.start()
        try:
            for count, status in [
                (100, SessionStatus.DONE),
                (175, SessionStatus.CLASSIFIED_FAILURE),
            ]:
                script[:] = [
                    AssistantMessage(
                        content=[TextBlock(text="reply")],
                        model="fake",
                        message_id="msg_same",
                        usage={"output_tokens": count},
                    ),
                    AssistantMessage(content=[TextBlock(text="more")], model="fake"),
                    ResultMessage(
                        subtype="success",
                        duration_ms=1,
                        duration_api_ms=1,
                        is_error=False,
                        num_turns=1,
                        session_id="s",
                        result="reply",
                    ),
                ]
                lines = [line async for line in runner.run_turn(_event())]
                assert parse_ndjson("".join(lines))[-1].status == status
        finally:
            await runner.close()

    anyio.run(go)
    assert fake.interrupts == 1
