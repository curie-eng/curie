"""A CI fix turn the worker dead-lettered no longer holds its run (#6545).

Postgres, Valkey, the consumer group and the reconciler are real. A turn is lost
the way the worker loses it: read by the group, written to the graveyard with the
ADR 0039 fields, then acked. GitHub is the scripted fake of the CI wait tests.
"""

# ruff: noqa: F811

from __future__ import annotations

import asyncio
import contextlib
from collections.abc import Iterator
from datetime import UTC, datetime
from typing import Any

import pytest
import redis
import redis.asyncio as aioredis
from aci_protocol import STREAM_PAYLOAD_FIELD
from curie_api.config import WORKER_GROUP_DEFAULT, get_settings
from curie_api.factory_ci_lost import LostCiTurns
from curie_api.workitem_reconciler import WorkItemReconciler
from curie_test_support.valkey import VALKEY_HOST, VALKEY_PORT, VALKEY_PW
from forge_fakes.github_comments import (
    admitted,  # noqa: F401
    ci_failing,
    ci_green,
    ci_pending,
    comments,  # noqa: F401
)
from test_factory_ci_wait import (
    _all,
    _body,
    _ci_key,
    _ci_turns,
    _count_requests,
    _database_now,
    _key_exists,
    _published,
    _racing_pass,
    _reconcile,
    _terminal,
)

pytestmark = pytest.mark.usefixtures("clean_db")


@contextlib.contextmanager
def _valkey() -> Iterator[redis.Redis]:
    client = redis.Redis(
        host=VALKEY_HOST, port=VALKEY_PORT, password=VALKEY_PW or None, decode_responses=True
    )
    try:
        yield client
    finally:
        client.close()


def _group() -> str:
    return get_settings().runs_consumer_group or WORKER_GROUP_DEFAULT


def _entries(request_id: Any, round_: int = 2) -> list[tuple[str, dict[str, str]]]:
    event_id = f'"work-item-{request_id}-ci-{round_}"'
    with _valkey() as client:
        return [
            (entry_id, fields)
            for entry_id, fields in client.xrange(get_settings().runs_stream)
            if event_id in fields.get(STREAM_PAYLOAD_FIELD, "")
        ]


def _deliver() -> None:
    """A worker takes every queued turn, so each one is pending in the group."""

    with _valkey() as client:
        client.xreadgroup(_group(), "test-worker", {get_settings().runs_stream: ">"}, count=1000)


def _bury(entry: tuple[str, dict[str, str]], *, reason: str = "max-delivery-exceeded") -> None:
    """The graveyard row alone, as it is between the worker's XADD and its XACK."""

    entry_id, fields = entry
    row = {
        **fields,
        "dl_original_id": entry_id,
        "dl_delivery_count": "5",
        "dl_reason": reason,
        "dl_dead_lettered_at": datetime.now(UTC).isoformat(),
    }
    with _valkey() as client:
        client.xadd(get_settings().dead_letter_stream_name(), row)  # type: ignore[arg-type]


def _ack(entry: tuple[str, dict[str, str]]) -> None:
    with _valkey() as client:
        assert client.xack(get_settings().runs_stream, _group(), entry[0]) == 1


def _lose_last_turn(request_id: Any, round_: int = 2) -> None:
    _deliver()
    entry = _entries(request_id, round_)[-1]
    _bury(entry)
    _ack(entry)


def _with_queued_fix(admitted: Any, number: int) -> dict[str, Any]:
    client, github, sink = admitted
    sink.ci_script = [ci_failing()]
    published = _published(client, github, sink, number)
    _reconcile()
    assert len(_ci_turns(published["id"])) == 1
    return published


def test_green_checks_complete_a_run_whose_fix_turn_was_lost(admitted: Any) -> None:
    number = 9951
    published = _with_queued_fix(admitted, number)
    _lose_last_turn(published["id"])
    admitted[2].ci_script = [ci_green()]

    _reconcile()

    assert _terminal(number) == ("completed", "completed")
    assert len(_ci_turns(published["id"])) == 1
    assert _count_requests(number) == 1


def test_a_lost_fix_turn_is_queued_once_more_and_a_second_loss_ends_the_run(
    admitted: Any,
) -> None:
    number = 9952
    published = _with_queued_fix(admitted, number)
    _lose_last_turn(published["id"])

    _reconcile()

    turns = _ci_turns(published["id"])
    assert [turn["event_id"] for turn in turns] == [f"work-item-{published['id']}-ci-2"] * 2
    assert _terminal(number) == ("running", None)
    # The new turn holds the round again, and the old row does not release it.
    _reconcile()
    assert len(_ci_turns(published["id"])) == 2

    _lose_last_turn(published["id"])
    _reconcile()

    assert _terminal(number) == ("failed", "ci_fix_not_started")
    assert len(_ci_turns(published["id"])) == 2
    assert _database_now() < _all(number)[0]["execution_deadline"]
    body = _body(admitted[2], published["id"])
    assert "the automatic fix could not be run in two tries" in body
    assert "Cause: ci_fix_not_started" in body
    assert "Failing checks:" in body
    assert published["pr_url"] in body


def test_green_checks_complete_a_run_that_lost_both_fix_turns(admitted: Any) -> None:
    number = 9953
    published = _with_queued_fix(admitted, number)
    _lose_last_turn(published["id"])
    _reconcile()
    _lose_last_turn(published["id"])
    admitted[2].ci_script = [ci_green()]

    _reconcile()

    assert _terminal(number) == ("completed", "completed")


def test_checks_still_running_after_a_loss_are_waited_for(admitted: Any) -> None:
    number = 9954
    published = _with_queued_fix(admitted, number)
    _lose_last_turn(published["id"])
    admitted[2].ci_script = [ci_failing(), ci_pending(), ci_green()]

    _reconcile()
    assert _terminal(number) == ("running", None)
    assert len(_ci_turns(published["id"])) == 1

    _reconcile()
    assert _terminal(number) == ("completed", "completed")


@pytest.mark.parametrize("state", ["queued", "running", "vanished", "not_acked"])
def test_a_turn_that_can_still_run_is_never_queued_again(admitted: Any, state: str) -> None:
    number = {"queued": 9955, "running": 9956, "vanished": 9957, "not_acked": 9958}[state]
    published = _with_queued_fix(admitted, number)
    if state != "queued":
        _deliver()
    entry = _entries(published["id"])[-1]
    if state == "vanished":
        # The owner writes this row for its own live turn, then the entry is acked.
        _bury(entry, reason="broker-entry-vanished")
        _ack(entry)
    elif state == "not_acked":
        _bury(entry)
    observed = list(admitted[2].ci_observations)

    _racing_pass(2)
    _reconcile()

    assert len(_ci_turns(published["id"])) == 1
    assert admitted[2].ci_observations == observed
    assert _terminal(number) == ("running", None)
    if state == "not_acked":
        _ack(entry)
        _reconcile()
        assert len(_ci_turns(published["id"])) == 2


def test_replicas_and_repeated_rows_release_one_lost_turn_once(admitted: Any) -> None:
    number = 9959
    published = _with_queued_fix(admitted, number)
    _deliver()
    entry = _entries(published["id"])[-1]
    # A worker that crashed between the row and the ack writes the row again.
    _bury(entry)
    _bury(entry)
    _ack(entry)

    _racing_pass(3)
    _racing_pass(3)
    _bury(entry)
    _racing_pass(3)

    assert len(_ci_turns(published["id"])) == 2
    assert _terminal(number) == ("running", None)


def test_an_entry_that_is_not_acked_yet_holds_up_no_other_run(
    admitted: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """One reader, as in a running API: it returns to the first turn and skips no row."""

    first = _with_queued_fix(admitted, 9962)
    second = _with_queued_fix(admitted, 9963)
    third = _with_queued_fix(admitted, 9965)
    _deliver()
    entry = _entries(first["id"])[-1]
    other = _entries(third["id"])[-1]
    _bury(entry)
    _bury(other)
    _lose_last_turn(second["id"])

    async def go() -> None:
        settings = get_settings()
        client = aioredis.Redis(host=VALKEY_HOST, port=VALKEY_PORT, password=VALKEY_PW or None)
        reader = LostCiTurns(
            client,
            stream=settings.runs_stream,
            group=_group(),
            dead_letter_stream=settings.dead_letter_stream_name(),
        )
        try:
            await reader.release()
            assert _key_exists(_ci_key(first["id"], 2))
            assert _key_exists(_ci_key(third["id"], 2))
            assert not _key_exists(_ci_key(second["id"], 2))
            _ack(entry)
            _ack(other)
            # A pass that Valkey fails forgets none of the turns it still has to release.
            with monkeypatch.context() as patch:

                async def down(*_args: Any, **_kwargs: Any) -> Any:
                    raise redis.exceptions.ConnectionError("valkey went away")

                patch.setattr(client, "eval", down)
                with pytest.raises(redis.exceptions.ConnectionError):
                    await reader.release()
            await reader.release()
            assert not _key_exists(_ci_key(first["id"], 2))
            assert not _key_exists(_ci_key(third["id"], 2))
        finally:
            await client.aclose()

    asyncio.run(go())


def test_a_reconciler_that_resumes_after_the_second_loss_queues_nothing(
    admitted: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    number = 9964
    published = _with_queued_fix(admitted, number)
    _lose_last_turn(published["id"])
    original = WorkItemReconciler._dispatch_ci_turn
    stalled: list[bool] = []
    resumed: list[bool] = []

    async def stall(self: Any, request: Any, round_: int, text: str) -> bool:
        if not stalled:
            stalled.append(True)
            # Its claim runs out; a peer queues the second turn, which is lost too.
            with _valkey() as client:
                client.delete(_ci_key(published["id"], 2))
            assert await original(self, request, round_, text)
            _lose_last_turn(published["id"])
            await self._lost_ci_turns.release()
        resumed.append(await original(self, request, round_, text))
        return resumed[-1]

    monkeypatch.setattr(WorkItemReconciler, "_dispatch_ci_turn", stall)

    _reconcile()
    assert resumed == [True]
    assert len(_ci_turns(published["id"])) == 2
    assert not _key_exists(_ci_key(published["id"], 2))
    _reconcile()

    assert len(_ci_turns(published["id"])) == 2
    assert _terminal(number) == ("failed", "ci_fix_not_started")


def test_a_crash_after_the_release_still_queues_the_turn_once(
    admitted: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    number = 9960
    published = _with_queued_fix(admitted, number)
    _lose_last_turn(published["id"])
    original = WorkItemReconciler._dispatch_ci_turn

    async def crash(*_args: Any, **_kwargs: Any) -> bool:
        raise asyncio.CancelledError

    monkeypatch.setattr(WorkItemReconciler, "_dispatch_ci_turn", crash)
    with pytest.raises(asyncio.CancelledError):
        _reconcile()
    assert _key_exists(_ci_key(published["id"], 2))
    monkeypatch.setattr(WorkItemReconciler, "_dispatch_ci_turn", original)
    assert len(_ci_turns(published["id"])) == 1
    # The crashed reconciler never released its claim; let its TTL run out.
    with _valkey() as client:
        client.delete(_ci_key(published["id"], 2))

    _reconcile()
    _reconcile()

    assert len(_ci_turns(published["id"])) == 2
    assert _terminal(number) == ("running", None)


def test_a_reconciler_that_resumes_late_does_not_hold_a_lost_round(
    admitted: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Its turn is queued and lost before it can confirm the round's claim."""

    client, github, sink = admitted
    number = 9961
    sink.ci_script = [ci_failing()]
    published = _published(client, github, sink, number)
    original = WorkItemReconciler._dispatch_ci_turn
    slow: list[bool] = []

    async def lost_meanwhile(self: Any, request: Any, round_: int, text: str) -> bool:
        queued = await original(self, request, round_, text)
        if not slow:
            slow.append(True)
            _lose_last_turn(published["id"])
            await self._lost_ci_turns.release()
        return queued

    monkeypatch.setattr(WorkItemReconciler, "_dispatch_ci_turn", lost_meanwhile)

    _reconcile()

    assert slow == [True]
    assert not _key_exists(_ci_key(published["id"], 2))
    _reconcile()
    assert len(_ci_turns(published["id"])) == 2
