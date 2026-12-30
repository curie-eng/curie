"""Valkey-backed kernel tests for Targets 3 and 4 (fresh-claim steer skip and side-effect dedup)."""

from __future__ import annotations

import asyncio
import uuid
from datetime import UTC, datetime
from types import SimpleNamespace
from typing import Any

from aci_protocol import Final, QueuedTurn, ReplyHandle, SessionStatus, SideEffectFlag, TextDelta

DONE = SessionStatus.DONE


def _qevent(text: str, *, thread: str, event_id: str | None = None) -> QueuedTurn:
    return QueuedTurn(
        event_id=event_id or f"ev-{uuid.uuid4().hex[:10]}",
        conversation_id=thread,
        text=text,
        author="U_TEST",
        received_at=datetime.now(UTC).isoformat(),
        reply_handle=ReplyHandle(kind="slack", channel="C0EXAMPLE1", placeholder="p1"),
    )


def test_fresh_claim_skips_steer_while_retained_route_still_steers(make_harness) -> None:
    """Target 3: freshly claimed sandboxes skip guaranteed-409 POST /v1/steer,
    while retained routes still probe steer (both active steer and idle fallback)."""

    class _Hold:
        def __init__(self) -> None:
            self.entered = asyncio.Event()
            self.release = asyncio.Event()

        async def wait(self) -> None:
            self.entered.set()
            await self.release.wait()

    async def go() -> None:
        async with make_harness() as h:
            hold = _Hold()
            h.runner.hold = hold
            h.runner.default_script = []
            h.runner.tail = [Final(text="first done", status=DONE)]

            # 1. Fresh claim: opens a turn directly with 0 steer requests.
            first_task = asyncio.create_task(
                h.kernel.process_event(_qevent("first", thread="t-fresh-vs-retained"))
            )
            await hold.entered.wait()
            assert len(h.runner.steer_headers) == 0
            assert h.runner.opened == ["first"]

            # 2. Follow-up on the retained live route: steers into the running turn.
            await h.kernel.process_event(_qevent("followup", thread="t-fresh-vs-retained"))
            assert len(h.runner.steer_headers) == 1
            assert h.runner.steers == ["followup"]

            hold.release.set()
            await first_task

            # 3. Idle retained route: still probes steer (409) before opening a new turn.
            h.runner.hold = None
            h.runner.default_script = [Final(text="third done", status=DONE)]
            h.runner.tail = []
            await h.kernel.process_event(_qevent("third", thread="t-fresh-vs-retained"))
            assert len(h.runner.steer_headers) == 2
            assert h.runner.opened == ["first", "third"]

    asyncio.run(go())


def test_duplicate_side_effect_flags_write_marker_once_and_record_all_actions(
    make_harness,
) -> None:
    """Target 4: subsequent SideEffectFlag frames skip redundant Valkey mark_side_effect writes
    while still recording every action."""

    class _RecordingActions:
        def __init__(self) -> None:
            self.recorded: list[str] = []

        async def record(self, frame: SideEffectFlag, **_kwargs: Any) -> Any:
            self.recorded.append(str(frame.tool or ""))
            return SimpleNamespace(id=f"act-{len(self.recorded)}")

        async def complete(self, *_args: Any, **_kwargs: Any) -> Any:
            return None

    async def go() -> None:
        actions = _RecordingActions()
        async with make_harness(actions=actions) as h:
            mark_calls: list[str] = []
            real_mark = h.kernel._markers.mark_side_effect

            async def counting_mark(event_id: str) -> None:
                mark_calls.append(event_id)
                await real_mark(event_id)

            h.kernel._markers.mark_side_effect = counting_mark  # type: ignore[method-assign]
            h.runner.default_script = [
                SideEffectFlag(tool="mcp__github__create_issue", call_id="c-1"),
                TextDelta(text="step 1 "),
                SideEffectFlag(tool="mcp__github__add_comment", call_id="c-2"),
                SideEffectFlag(tool="mcp__github__add_label", call_id="c-3"),
                Final(text="all actions done", status=DONE),
            ]
            ev = _qevent("run three tools", event_id="evt-se-dedup-1", thread="t-se-dedup")
            await h.kernel.process_event(ev)

            # Exactly one Valkey mark_side_effect write despite three SideEffectFlag frames.
            assert mark_calls == ["evt-se-dedup-1"]
            assert await h.kernel._markers.saw_side_effect("evt-se-dedup-1") is True
            # All three actions were still recorded.
            assert actions.recorded == [
                "mcp__github__create_issue",
                "mcp__github__add_comment",
                "mcp__github__add_label",
            ]
            assert h.sink.last_text == "all actions done"

    asyncio.run(go())
