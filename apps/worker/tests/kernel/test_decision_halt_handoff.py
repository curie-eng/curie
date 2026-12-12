"""The policy stop ending through the worker's completion path (ADR 0299).

A factory turn whose ``propose_repair_scope`` call answered ``decision_pending``
ends through the same runner halt a posted question round uses. The API's
request view then reads ``questions_posted`` true for the asking request, so
the turn is not re-prompted to publish. When that view cannot confirm it (the
status read fails, or an older API omits the field), the closing frame of the
call is the worker's own signal: it carries the structured result the runner
records from the tool's JSON part, ``{"outcome": "decision_pending",
"decision": <reference>}`` (pinned by runner/tests/test_scope_tool.py through
the runner's own result translation). The frames reuse the shape pinned in
``tests/vectors/question-halt-turn.json`` for the question tool.
"""

from __future__ import annotations

import asyncio
from typing import Any

from aci_protocol import OutboundEvent, SideEffectFlag, TextDelta

from .test_question_halt_handoff import VECTOR, _ApiRequestView, _frames
from .test_work_item_early_stop import ISSUE_PROMPT, _done, _run_execute

SCOPE_TOOL = "mcp__curie__propose_repair_scope"
QUESTION_TOOL = "mcp__curie__ask_questions"
PENDING = {"outcome": "decision_pending", "decision": "D-0a1b2c3dv1"}


def _scope_frames(*, result: dict[str, Any] | None, failed: bool) -> list[OutboundEvent]:
    """The pinned halted-turn frames, as the scope tool emits them."""

    frames: list[dict[str, Any]] = []
    for frame in VECTOR["runner_frames"]:
        if frame.get("tool") != QUESTION_TOOL:
            continue
        renamed = {**frame, "tool": SCOPE_TOOL}
        if "text" in frame:
            renamed["text"] = frame["text"].replace(QUESTION_TOOL, SCOPE_TOOL)
        if frame["type"] == "side_effect_flag":
            renamed["call_id"] = "toolu_scope01"
            if frame.get("failed") is False:
                renamed["failed"] = failed
                if result is not None:
                    renamed["result"] = result
        frames.append(renamed)
    parsed = _frames(frames)
    closing = [f for f in parsed if isinstance(f, SideEffectFlag) and f.failed is not None]
    assert len(closing) == 1, "the vector pins one closing frame per call"
    return parsed


def _stopped_then_ended(
    text: str, *, result: dict[str, Any] | None = PENDING, failed: bool = False
) -> list[OutboundEvent]:
    return [*_scope_frames(result=result, failed=failed), TextDelta(text=text), _done(text)]


def _older_api_view() -> dict[str, Any]:
    view = dict(VECTOR["request_view"])
    view.pop("questions_posted")
    return view


def _unconfirmed_views() -> list[_ApiRequestView]:
    return [_ApiRequestView(_older_api_view()), _ApiRequestView({}, status_code=503)]


def test_a_pending_decision_the_api_records_gets_no_continuation(make_harness) -> None:
    """The API reads ``questions_posted`` true for the asking request: one turn."""

    async def exercise() -> None:
        items = _ApiRequestView(VECTOR["request_view"])
        opened, items, _ = await _run_execute(
            make_harness,
            [_stopped_then_ended("A person must decide."), [_done("continued")]],
            work_items=items,
        )

        assert opened == [ISSUE_PROMPT]
        [finish] = items.finishes
        assert finish["detail"] == "A person must decide."

    asyncio.run(exercise())


def test_a_pending_decision_is_not_reprompted_when_the_status_is_unconfirmed(
    make_harness,
) -> None:
    """A failed status read or an older API: the closing frame says a person
    must decide, so the request ends rather than continuing to publish.

    Red without the worker's decision signal: the continuation prompt asks the
    model to publish a change the policy stopped.
    """

    async def exercise() -> None:
        for items in _unconfirmed_views():
            opened, items, _ = await _run_execute(
                make_harness,
                [_stopped_then_ended("A person must decide."), [_done("continued")]],
                work_items=items,
            )

            assert opened == [ISSUE_PROMPT]
            [finish] = items.finishes
            assert finish["detail"] == "A person must decide."

    asyncio.run(exercise())


def _no_decision_api_view() -> dict[str, Any]:
    """An older API replica: it has no decision rows, so the asking request
    reads as running with no question round posted."""

    return {**VECTOR["request_view"], "questions_posted": False}


def test_a_pending_decision_is_not_reprompted_when_an_older_api_reads_no_round(
    make_harness,
) -> None:
    """The runner heard ``decision_pending``; a view saying ``questions_posted``
    false cannot turn that into a request to publish, and the worker does not
    even read it.

    Red with the decision folded into the question signal: the older view
    answers false and the continuation prompt asks the model to publish.
    """

    async def exercise() -> None:
        items = _ApiRequestView(_no_decision_api_view())
        opened, items, _ = await _run_execute(
            make_harness,
            [_stopped_then_ended("A person must decide."), [_done("continued")]],
            work_items=items,
        )

        assert opened == [ISSUE_PROMPT]
        assert items.views == []
        [finish] = items.finishes
        assert finish["detail"] == "A person must decide."

    asyncio.run(exercise())


def test_a_failed_scope_call_is_reprompted_when_an_older_api_reads_no_round(
    make_harness,
) -> None:
    """Liveness: a failed scope call carries no decision signal, so the same
    older view still re-prompts the unpublished turn as before."""

    async def exercise() -> None:
        items = _ApiRequestView(_no_decision_api_view())
        opened, items, _ = await _run_execute(
            make_harness,
            [_stopped_then_ended("Refused.", failed=True), [_done("I could not finish.")]],
            work_items=items,
        )

        assert len(opened) == 2
        assert "publish_changes" in opened[1]
        assert [view.questions_posted for view in items.views] == [False]

    asyncio.run(exercise())


def test_a_scope_that_proceeded_keeps_the_continuation_on_an_unconfirmed_read(
    make_harness,
) -> None:
    """Liveness: ``proceed`` carries no structured result and stops nothing,
    so a turn that ended without publishing is re-prompted as before."""

    async def exercise() -> None:
        for items in _unconfirmed_views():
            opened, items, _ = await _run_execute(
                make_harness,
                [_stopped_then_ended("Proceeding.", result=None), [_done("I could not finish.")]],
                work_items=items,
            )

            assert len(opened) == 2
            assert "publish_changes" in opened[1]

    asyncio.run(exercise())


def test_a_failed_scope_call_keeps_the_continuation_on_an_unconfirmed_read(
    make_harness,
) -> None:
    """Liveness: an error result recorded no decision, whatever its body says."""

    async def exercise() -> None:
        for items in _unconfirmed_views():
            opened, items, _ = await _run_execute(
                make_harness,
                [
                    _stopped_then_ended("Refused.", failed=True),
                    [_done("I could not finish.")],
                ],
                work_items=items,
            )

            assert len(opened) == 2
            assert "publish_changes" in opened[1]

    asyncio.run(exercise())


def test_another_tool_with_the_same_result_shape_is_not_a_decision(make_harness) -> None:
    """Only the platform's own scope tool can signal a pending decision."""

    async def exercise() -> None:
        frames = [
            frame.model_copy(update={"tool": "mcp__connector__propose_repair_scope"})
            if isinstance(frame, SideEffectFlag)
            else frame
            for frame in _stopped_then_ended("Done.")
        ]
        for items in _unconfirmed_views():
            opened, items, _ = await _run_execute(
                make_harness, [frames, [_done("I could not finish.")]], work_items=items
            )

            assert len(opened) == 2
            assert "publish_changes" in opened[1]

    asyncio.run(exercise())


def test_only_the_closing_frame_of_a_pending_decision_is_the_signal() -> None:
    """The frame predicate itself, runnable without the kernel harness."""

    from curie_worker.kernel.attempt import _stopped_for_decision

    def closing(frames: list[OutboundEvent]) -> SideEffectFlag:
        [frame] = [f for f in frames if isinstance(f, SideEffectFlag) and f.failed is not None]
        return frame

    pending = _scope_frames(result=PENDING, failed=False)
    assert [_stopped_for_decision(f) for f in pending if isinstance(f, SideEffectFlag)] == [
        False,
        True,
    ]
    assert not _stopped_for_decision(closing(_scope_frames(result=PENDING, failed=True)))
    assert not _stopped_for_decision(closing(_scope_frames(result=None, failed=False)))
    assert not _stopped_for_decision(
        closing(_scope_frames(result={"outcome": "proceed"}, failed=False))
    )
    assert not _stopped_for_decision(
        closing(pending).model_copy(update={"tool": "mcp__other__propose_repair_scope"})
    )
