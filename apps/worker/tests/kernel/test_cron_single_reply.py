"""A targeted cron turn posts its final reply once, with no booting caption.

Human Slack turns and webhook jobs keep the booting caption and live edits.
The cron proof does not set ``slack_no_edit_streaming``; that flag stays false.
"""

from __future__ import annotations

import asyncio
import logging
import sys
from pathlib import Path
from types import SimpleNamespace

from aci_protocol import (
    ErrorEvent,
    Final,
    SessionStatus,
    TextDelta,
    TurnSource,
)
from curie_worker.kernel import failures

# importlib import mode does not add the test root to sys.path.
sys.path.insert(0, str(Path(__file__).parent.parent))

from queue_fixtures import qevent as _qevent  # noqa: E402

DONE = SessionStatus.DONE

NO_POST_MARKER = "[[no-post]]"


def _cron_event(run, text: str = "nightly check"):
    return _qevent(
        text,
        thread=run.ref.name,
        placeholder=None,
        source=TurnSource.CRON,
        hook_run=run.ref,
    )


def test_targeted_cron_turn_posts_the_final_reply_once(
    make_harness, make_hook_run
) -> None:
    """One post, the final reply, and no booting caption or partial edit."""

    async def go() -> None:
        async with make_hook_run() as run, make_harness(hook_runs=run.recorder()) as h:
            assert h.config.slack_no_edit_streaming is False
            h.runner.default_script = [
                TextDelta(text="one "),
                TextDelta(text="two "),
                Final(text="digest ready", status=DONE),
            ]

            await h.kernel.process_event(
                _qevent(
                    "nightly digest",
                    placeholder=None,
                    source=TurnSource.CRON,
                    hook_run=run.ref,
                )
            )

            booting = h.config.booting_text
            assert len(h.sink.text_posts) == 1, h.sink.text_posts
            assert h.sink.text_posts[0][2] == "digest ready"
            assert all(booting not in text for _, _, text in h.sink.updates)
            assert all(booting not in text for _, _, text in h.sink.text_posts)
            assert len(h.sink.updates) == 1
            assert h.sink.updates[0][1] == h.sink.text_posts[0][1]

    asyncio.run(go())


def test_human_slack_turn_still_shows_booting_text(make_harness) -> None:
    """A person's turn still shows the booting caption, then the terminal answer."""

    async def go() -> None:
        async with make_harness() as h:
            h.runner.default_script = [
                TextDelta(text="one "),
                TextDelta(text="two "),
                Final(text="answer ready", status=DONE),
            ]

            await h.kernel.process_event(_qevent("hi"))

            booting = h.config.booting_text
            texts = [text for _, _, text in h.sink.updates]
            partials = [text for text in texts if text not in {booting, "answer ready"}]
            assert booting in texts
            assert "answer ready" in texts
            assert partials == [], "provisional evidence narration reached the user"
            assert texts.index(booting) < texts.index("answer ready")

    asyncio.run(go())


def test_webhook_job_still_posts_booting_then_edits(make_harness) -> None:
    """A webhook job still posts the deferred booting caption, then edits it."""

    async def go() -> None:
        async with make_harness() as h:
            h.runner.default_script = [
                TextDelta(text="one "),
                TextDelta(text="two "),
                Final(text="hook ready", status=DONE),
            ]

            await h.kernel.process_event(
                _qevent("run the hook", placeholder=None, source=TurnSource.WEBHOOK)
            )

            booting = h.config.booting_text
            texts = [text for _, _, text in h.sink.updates]
            partials = [text for text in texts if text not in {booting, "hook ready"}]
            assert booting in texts
            assert "hook ready" in texts
            assert partials == [], "provisional evidence narration reached the user"
            assert texts.index(booting) < texts.index("hook ready")
            assert len(h.sink.text_posts) == 1, h.sink.text_posts

    asyncio.run(go())


def test_cron_failure_leaves_at_most_one_message(make_harness, make_hook_run) -> None:
    """A cron runner error escalates once and never posts the booting caption."""

    async def go() -> None:
        async with make_hook_run() as run, make_harness(hook_runs=run.recorder()) as h:
            h.runner.default_script = [
                TextDelta(text="partial "),
                ErrorEvent(message="boom", classification="runner-error"),
            ]

            await h.kernel.process_event(
                _qevent(
                    "nightly digest",
                    placeholder=None,
                    source=TurnSource.CRON,
                    hook_run=run.ref,
                )
            )

            booting = h.config.booting_text
            texts = [text for _, _, text in h.sink.updates]
            posts = [text for _, _, text in h.sink.text_posts]
            # The escalation is the one message. Zero would hide the failure,
            # and a second post would be the booting caption or the partial.
            assert len(h.sink.text_posts) == 1, h.sink.text_posts
            assert len(h.sink.updates) == 1, h.sink.updates
            assert h.sink.updates[0][1] == h.sink.text_posts[0][1]
            assert booting not in texts[0]
            assert booting not in posts[0]
            assert "partial " not in texts[0]
            assert "partial " not in posts[0]
            assert "Flagging for a human." in texts[0]

    asyncio.run(go())


def test_cron_no_post_marker_posts_nothing_records_ran_and_logs(
    make_harness, make_hook_run, caplog
) -> None:
    """An exact marker posts nothing, records ran, and logs one line."""

    async def go() -> None:
        async with make_hook_run() as run, make_harness(hook_runs=run.recorder()) as h:
            h.runner.default_script = [Final(text=" \n[[no-post]]\n ", status=DONE)]

            with caplog.at_level(logging.INFO, logger="curie_worker.kernel"):
                await h.kernel.process_event(_cron_event(run))

            assert h.sink.text_posts == [], h.sink.text_posts
            assert h.sink.updates == [], h.sink.updates
            assert h.sink.posts == [], h.sink.posts
            assert not [
                event
                for event, _, _ in h.sink.events
                if event.event in {"reply.update", "reply.post"}
            ]
            state = await run.state()
            assert state is not None
            assert state[0] == "ran", state
            assert state[1] is not None
            lines = [
                record.getMessage()
                for record in caplog.records
                if str(run.agent_id) in record.getMessage()
                and run.ref.name in record.getMessage()
                and "nothing was posted because the agent asked for it"
                in record.getMessage()
            ]
            assert len(lines) == 1, caplog.messages

    asyncio.run(go())


def test_no_post_guard_only_silences_done_scheduled_runs() -> None:
    """The guard silences only a normally finished scheduled marker run."""

    from curie_worker.kernel.completion import _is_silent_cron_no_post

    kernel = SimpleNamespace(_minted_refs=set(), _terminal_reply_attempted=set())

    def silent(
        *,
        text: str | None = NO_POST_MARKER,
        status: SessionStatus = DONE,
        outcome: str = "delivered",
        scheduled: bool = True,
        hook_closed_ran: bool = True,
        notice: str | None = None,
        placeholder: str | None = None,
        event_id: str = "event-1",
        source: TurnSource = TurnSource.CRON,
    ) -> bool:
        qevent = SimpleNamespace(
            source=source,
            event_id=event_id,
            reply_handle=SimpleNamespace(placeholder=placeholder),
        )
        turn = failures.TurnOutcome(
            terminal_ok=True,
            answer=SimpleNamespace(text=text),
            status=status,
        )
        return _is_silent_cron_no_post(
            kernel,
            qevent,
            outcome,
            turn,
            notice=notice,
            scheduled=scheduled,
            hook_closed_ran=hook_closed_ran,
        )

    assert silent() is True
    assert silent(text=" \n[[no-post]]\n ") is True
    assert silent(status=SessionStatus.IDLE_AWAITING_INPUT) is False
    assert silent(text=f"status: {NO_POST_MARKER}") is False
    assert silent(text=f"\t{NO_POST_MARKER}") is False
    assert silent(text="") is False
    assert silent(outcome="escalated") is False
    assert silent(scheduled=False) is False
    assert silent(hook_closed_ran=False) is False
    assert silent(source=TurnSource.SLACK) is False
    assert silent(placeholder="p-1") is False
    assert silent(notice="coverage") is False
    kernel._minted_refs.add("minted")
    assert silent(event_id="minted") is False
    kernel._terminal_reply_attempted.add("attempted")
    assert silent(event_id="attempted") is False


def test_cron_idle_awaiting_input_still_posts_marker(
    make_harness, make_hook_run
) -> None:
    """An interrupted run that ends with the marker still posts it."""

    async def go() -> None:
        async with make_hook_run() as run, make_harness(hook_runs=run.recorder()) as h:
            h.runner.default_script = [
                Final(text=NO_POST_MARKER, status=SessionStatus.IDLE_AWAITING_INPUT)
            ]

            await h.kernel.process_event(_cron_event(run))

            assert [text for _, _, text in h.sink.text_posts] == [NO_POST_MARKER]

    asyncio.run(go())


def test_cron_marker_with_extra_text_is_posted_unchanged(
    make_harness, make_hook_run
) -> None:
    """Anything beside the marker posts unchanged."""

    async def go() -> None:
        async with (
            make_hook_run() as run,
            make_hook_run() as tabbed,
            make_harness(hook_runs=run.recorder()) as h,
        ):
            h.runner.default_script = [Final(text=f"status: {NO_POST_MARKER}", status=DONE)]
            await h.kernel.process_event(_cron_event(run))
            h.runner.default_script = [Final(text=f"\t{NO_POST_MARKER}", status=DONE)]
            await h.kernel.process_event(_cron_event(tabbed))
            assert [text for _, _, text in h.sink.text_posts] == [
                f"status: {NO_POST_MARKER}",
                f"\t{NO_POST_MARKER}",
            ]

    asyncio.run(go())


def test_cron_empty_answer_still_posts_no_response(
    make_harness, make_hook_run
) -> None:
    """An empty answer still posts (no response)."""

    async def go() -> None:
        async with make_hook_run() as run, make_harness(hook_runs=run.recorder()) as h:
            h.runner.default_script = [Final(text="", status=DONE)]
            await h.kernel.process_event(_cron_event(run))
            assert [text for _, _, text in h.sink.text_posts] == ["(no response)"]

    asyncio.run(go())


def test_cron_failed_run_still_posts_marker_text(
    make_harness, make_hook_run
) -> None:
    """A failed run posts its escalation with the marker text, not silence."""

    async def go() -> None:
        async with make_hook_run() as run, make_harness(hook_runs=run.recorder()) as h:
            h.runner.default_script = [
                ErrorEvent(message=NO_POST_MARKER, classification="runner-error"),
                Final(text=NO_POST_MARKER, status=SessionStatus.CLASSIFIED_FAILURE),
            ]
            await h.kernel.process_event(_cron_event(run))
            posts = [text for _, _, text in h.sink.text_posts]
            assert len(posts) == 1, h.sink.text_posts
            assert NO_POST_MARKER in posts[0]
            assert "Flagging for a human." in posts[0]
            state = await run.state()
            assert state is not None
            assert state[0] == "failed", state

    asyncio.run(go())


def test_person_message_still_posts_marker(make_harness) -> None:
    """A person's message posts the marker unchanged."""

    async def go() -> None:
        async with make_harness() as h:
            h.runner.default_script = [Final(text=NO_POST_MARKER, status=DONE)]
            await h.kernel.process_event(_qevent("hi", thread="person-thread"))
            assert h.sink.updates[-1][2] == NO_POST_MARKER

    asyncio.run(go())


def test_manual_hook_fire_still_posts_marker(make_harness, make_hook_run) -> None:
    """An operator-fired hook posts the marker."""

    async def go() -> None:
        async with (
            make_hook_run(source="manual") as manual,
            make_harness(hook_runs=manual.recorder()) as h,
        ):
            h.runner.default_script = [Final(text=NO_POST_MARKER, status=DONE)]
            await h.kernel.process_event(_cron_event(manual))
            assert [text for _, _, text in h.sink.text_posts] == [NO_POST_MARKER]

    asyncio.run(go())
