"""The conversation-history port: resolution, structured replay, the state-API
store, and the per-turn append that persists a thread's transcript (#20).

The StateApiTranscriptStore is exercised against a tiny in-memory fake of the
#248 log-shaped state endpoints (GET the key, POST .../append), so load/append
round-trip over real HTTP without the API. The write side is exercised by driving
a real turn through the SessionRunner with the fake model.
"""

from __future__ import annotations

import hashlib
import json
from pathlib import Path
from typing import TYPE_CHECKING

import anyio
import pytest
from aiohttp import web
from runner_boot_session import initialized_session_sync
from runner_state_fake import CappedCasState

if TYPE_CHECKING:
    from curie_runner.history import HarnessReplayState, TranscriptStore, TurnRecord

pytestmark = pytest.mark.xdist_independent

_STATE_VALUE_MAX_BYTES = 65_536
_TRANSCRIPT_CAP_HEADERS = {"X-Curie-Transcript-Max-Bytes": str(_STATE_VALUE_MAX_BYTES)}


@pytest.fixture(autouse=True)
def _isolated_boot_declarations(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Keep host image and daemon declarations out of these prompt expectations."""

    from curie_runner import __main__ as boot

    monkeypatch.setattr(boot, "TOOL_MANIFEST_PATH", tmp_path / "tool-manifest.json", raising=False)
    monkeypatch.delenv("DOCKER_HOST", raising=False)
    monkeypatch.delenv("DOCKER_PUBLISHED_HOST", raising=False)


def _assert_digest_marker(value: object, original: str) -> None:
    assert isinstance(value, str)
    assert original not in value
    assert hashlib.sha256(original.encode("utf-8")).hexdigest() in value
    assert str(len(original.encode("utf-8"))) in value


def test_turn_record_round_trip() -> None:
    from curie_runner.history import TurnRecord
    rec = TurnRecord(
        user="what changed?", assistant="the deploy bumped v3", ts="2026-07-14T00:00:00+00:00"
    )
    assert TurnRecord.from_dict(rec.to_dict()) == rec


def test_structured_turn_round_trip_preserves_tools_and_approval_context() -> None:
    from curie_runner.history import (
        ApprovalContext,
        ConversationMessage,
        HarnessReplayState,
        TurnRecord,
    )
    record = TurnRecord(
        user="deploy release",
        assistant="approval required",
        ts="2026-08-30T00:00:00Z",
        status="awaiting_approval",
        messages=(
            ConversationMessage(role="user", content="deploy release"),
            ConversationMessage(
                role="assistant",
                content=[
                    {
                        "type": "tool_use",
                        "id": "call-1",
                        "name": "Bash",
                        "input": {"command": "deploy --release"},
                    }
                ],
            ),
            ConversationMessage(
                role="user",
                content=[
                    {
                        "type": "tool_result",
                        "tool_use_id": "call-1",
                        "content": "permission denied",
                        "is_error": True,
                    }
                ],
            ),
        ),
        approval=ApprovalContext(
            summary="Deploy release",
            route="release-managers",
            gate_kind="permission",
            granted_tool="Bash",
            decision=None,
        ),
        harness_replay=HarnessReplayState(
            harness="claude",
            kind="checkpoint",
            entries=({"type": "user", "uuid": "entry-1"},),
        ),
    )

    loaded = TurnRecord.from_dict(record.to_dict())

    assert loaded == record
    assert [message.role for message in loaded.messages] == ["user", "assistant", "user"]
    assert loaded.messages[1].content[0]["type"] == "tool_use"
    assert loaded.messages[2].content[0]["type"] == "tool_result"
    assert loaded.approval == record.approval


def test_legacy_turn_becomes_structured_user_assistant_messages() -> None:
    from curie_runner.history import ConversationMessage, TurnRecord
    record = TurnRecord.from_dict(
        {"user": "old question", "assistant": "old answer", "ts": "2026-07-14T00:00:00Z"}
    )

    assert record.messages == (
        ConversationMessage(role="user", content="old question"),
        ConversationMessage(role="assistant", content=[{"type": "text", "text": "old answer"}]),
    )


def test_malformed_structured_turn_is_rejected_instead_of_falling_back_to_legacy() -> None:
    from curie_runner.history import HistoryError, TurnRecord
    with pytest.raises(HistoryError, match="structured conversation messages"):
        TurnRecord.from_dict(
            {
                "user": "must not silently survive",
                "assistant": "legacy fallback",
                "messages": [42],
            }
        )


def test_long_history_compacts_once_then_keeps_prefix_stable_until_next_boundary() -> None:
    from curie_runner.history import TurnRecord, build_conversation_replay
    records = [
        TurnRecord(user=f"u{i}", assistant=f"a{i}", ts=f"2026-08-30T00:00:0{i}Z") for i in range(6)
    ]

    replay, summary = build_conversation_replay(records, max_turns=4, max_bytes=None)

    assert summary is not None
    assert summary.source_turns == 4
    assert all(turn.harness_replay is None for turn in summary.tail)
    assert replay.summary_digest == summary.digest
    assert replay.messages[0].role == "user"
    assert "Durable conversation summary" in str(replay.messages[0].content)
    assert replay.messages[-2:] == records[-1].messages

    persisted = [*records, summary]
    with_one_more = [
        *persisted,
        TurnRecord(user="u6", assistant="a6", ts="2026-08-30T00:00:06Z"),
    ]
    replay_after, next_summary = build_conversation_replay(
        with_one_more, max_turns=4, max_bytes=None
    )

    assert next_summary is None
    assert replay_after.messages[: len(replay.messages)] == replay.messages


def test_changed_compacted_prefix_changes_summary_digest() -> None:
    from curie_runner.history import TurnRecord, build_conversation_replay
    records = [TurnRecord(user=f"u{i}", assistant=f"a{i}") for i in range(6)]
    _, original = build_conversation_replay(records, max_turns=4, max_bytes=None)
    changed = list(records)
    changed[0] = TurnRecord(user="changed-u0", assistant="a0")
    _, different = build_conversation_replay(changed, max_turns=4, max_bytes=None)

    assert original is not None
    assert different is not None
    assert different.digest != original.digest


def test_summary_digest_ignores_optional_harness_checkpoint_metadata() -> None:
    from curie_runner.history import HarnessReplayState, TurnRecord, build_conversation_replay
    def records(entry_uuid: str) -> list[TurnRecord]:
        return [
            TurnRecord(
                user=f"u{i}",
                assistant=f"a{i}",
                harness_replay=HarnessReplayState(
                    harness="claude",
                    kind="checkpoint" if i == 0 else "delta",
                    entries=({"uuid": f"{entry_uuid}-{i}"},),
                ),
            )
            for i in range(4)
        ]

    _, first = build_conversation_replay(records("runner-a"), max_turns=2)
    _, second = build_conversation_replay(records("runner-b"), max_turns=2)

    assert first is not None
    assert second is not None
    assert first.digest == second.digest


def test_structured_resume_materializes_ordered_sdk_entries_without_rendering_text(
    tmp_path,
) -> None:
    from curie_runner.adapter import build_structured_resume
    from curie_runner.history import ConversationMessage
    messages = (
        ConversationMessage(role="user", content="run it"),
        ConversationMessage(
            role="assistant",
            content=[
                {
                    "type": "tool_use",
                    "id": "call-1",
                    "name": "Bash",
                    "input": {"command": "echo ok"},
                }
            ],
        ),
        ConversationMessage(
            role="user",
            content=[
                {
                    "type": "tool_result",
                    "tool_use_id": "call-1",
                    "content": "ok",
                }
            ],
        ),
        ConversationMessage(role="assistant", content=[{"type": "text", "text": "done"}]),
    )

    first = build_structured_resume(messages, curie_session_id="curie-thread-1", cwd=str(tmp_path))
    second = build_structured_resume(messages, curie_session_id="curie-thread-1", cwd=str(tmp_path))

    assert first.resume == first.session_id
    assert first.session_id == second.session_id
    assert first.session_store is not None
    entries = anyio.run(first.session_store.load, first.session_key)
    assert entries is not None
    assert [entry["message"]["role"] for entry in entries] == [
        "user",
        "assistant",
        "user",
        "assistant",
    ]
    assert entries[1]["message"]["content"][0]["type"] == "tool_use"
    assert entries[2]["message"]["content"][0]["type"] == "tool_result"
    assert [entry["parentUuid"] for entry in entries][1:] == [
        entry["uuid"] for entry in entries[:-1]
    ]

    fresh = build_structured_resume((), curie_session_id="curie-thread-1", cwd=str(tmp_path))
    assert fresh.resume is None
    assert fresh.session_store is not None
    assert anyio.run(fresh.session_store.load, fresh.session_key) is None
    assert fresh.session_id == first.session_id


def test_claude_native_checkpoint_is_restored_and_then_exports_only_a_delta(tmp_path) -> None:
    from curie_runner.adapter import ClaudeAgentSession, build_options, build_structured_resume
    from curie_runner.history import ConversationMessage, HarnessReplayState
    checkpoint = HarnessReplayState(
        harness="claude",
        kind="checkpoint",
        entries=(
            {
                "type": "user",
                "uuid": "entry-1",
                "timestamp": "1970-01-01T00:00:00.000Z",
                "message": {"role": "user", "content": "prior"},
            },
        ),
    )
    resume = build_structured_resume(
        (ConversationMessage(role="user", content="prior"),),
        curie_session_id="curie-thread-native",
        cwd=str(tmp_path),
        harness_replay=checkpoint,
    )
    assert resume.session_store is not None
    assert anyio.run(resume.session_store.load, resume.session_key) == list(checkpoint.entries)

    options = build_options(
        plugins=[],
        model=None,
        system_prompt=None,
        max_turns=2,
        max_budget_usd=1.0,
        resume=resume.resume,
        session_id=resume.session_id,
        session_store=resume.session_store,
    )
    session = ClaudeAgentSession(options)
    delta_entry = {"type": "assistant", "uuid": "entry-2"}
    anyio.run(resume.session_store.append, resume.session_key, [delta_entry])

    exported = anyio.run(session.export_replay_state)

    assert exported == HarnessReplayState(harness="claude", kind="delta", entries=(delta_entry,))


def _prompt_snapshot(system_prompt: str) -> dict[str, object]:
    """The entry the bundled Claude CLI mirrors for the prompt it will restore.

    Shape observed from claude-agent-sdk 0.2.159 (bundled CLI 2.1.281); the
    real-CLI half of this contract is test_resumed_turn_system_prompt.py.
    """

    return {
        "type": "attachment",
        "uuid": "snapshot-1",
        "timestamp": "1970-01-01T00:00:00.000Z",
        "attachment": {
            "type": "prompt_snapshot",
            "systemPrompt": [system_prompt],
            "reminderFold": False,
        },
    }


def _prior_turn():
    from curie_runner.history import ConversationMessage

    return (
        ConversationMessage(role="user", content="what can you do?"),
        ConversationMessage(role="assistant", content=[{"type": "text", "text": "four things"}]),
    )
_PRIOR_NATIVE_USER = {
    "type": "user",
    "uuid": "entry-1",
    "timestamp": "1970-01-01T00:00:00.000Z",
    "message": {"role": "user", "content": "what can you do?"},
}


def test_native_checkpoint_under_another_system_prompt_replays_the_portable_prefix(
    tmp_path,
) -> None:
    from curie_runner.adapter import build_structured_resume
    from curie_runner.history import HarnessReplayState
    checkpoint = HarnessReplayState(
        harness="claude",
        kind="checkpoint",
        entries=(_PRIOR_NATIVE_USER, _prompt_snapshot("bundle prompt")),
    )

    resume = build_structured_resume(
        _prior_turn(),
        curie_session_id="curie-thread-attachment",
        cwd=str(tmp_path),
        harness_replay=checkpoint,
        system_prompt=(
            "bundle prompt\n\nFiles attached in this conversation are on disk in this sandbox."
        ),
    )

    assert resume.resume == resume.session_id
    assert resume.session_store is not None
    entries = anyio.run(resume.session_store.load, resume.session_key)
    assert entries is not None
    assert [entry["type"] for entry in entries] == ["user", "assistant"]
    assert [entry["message"] for entry in entries] == [m.to_dict() for m in _prior_turn()]


def test_native_checkpoint_under_this_system_prompt_is_restored(tmp_path) -> None:
    from curie_runner.adapter import build_structured_resume
    from curie_runner.history import HarnessReplayState
    checkpoint = HarnessReplayState(
        harness="claude",
        kind="checkpoint",
        # A valid optional cache must include the complete portable conversation;
        # the previous fixture omitted its assistant row (#3628).
        entries=(
            _PRIOR_NATIVE_USER,
            {
                "type": "assistant",
                "uuid": "entry-2",
                "timestamp": "1970-01-01T00:00:00.000Z",
                "message": {"role": "assistant", "content": _prior_turn()[1].content},
            },
            _prompt_snapshot("bundle prompt"),
        ),
    )

    resume = build_structured_resume(
        _prior_turn(),
        curie_session_id="curie-thread-attachment",
        cwd=str(tmp_path),
        harness_replay=checkpoint,
        system_prompt="bundle prompt",
    )

    assert resume.session_store is not None
    assert anyio.run(resume.session_store.load, resume.session_key) == list(checkpoint.entries)


def test_dropped_native_export_requests_a_fresh_adapter_checkpoint(tmp_path) -> None:
    from curie_runner.adapter import ClaudeAgentSession, build_options, build_structured_resume
    from curie_runner.history import (
        ConversationMessage,
        HarnessReplayState,
        TurnRecord,
        bound_turn_record,
    )
    resume = build_structured_resume((), curie_session_id="curie-thread-bounded", cwd=str(tmp_path))
    assert resume.session_store is not None
    options = build_options(
        plugins=[],
        model=None,
        system_prompt=None,
        max_turns=2,
        max_budget_usd=1.0,
        resume=resume.resume,
        session_id=resume.session_id,
        session_store=resume.session_store,
    )
    session = ClaudeAgentSession(options)
    first_entry = {"type": "assistant", "uuid": "entry-1", "payload": "n" * 60_000}
    anyio.run(resume.session_store.append, resume.session_key, [first_entry])
    first_export = anyio.run(session.export_replay_state)
    assert first_export is not None and first_export.kind == "checkpoint"
    record = TurnRecord(
        user="q",
        assistant="answer",
        messages=(
            ConversationMessage(role="user", content="q"),
            ConversationMessage(role="assistant", content=[{"type": "text", "text": "answer"}]),
        ),
        harness_replay=first_export,
    )
    bounded = bound_turn_record(record, max_value_bytes=8_000)
    assert bounded.harness_replay is None

    session.request_full_checkpoint()
    second_entry = {"type": "assistant", "uuid": "entry-2"}
    anyio.run(resume.session_store.append, resume.session_key, [second_entry])
    next_export = anyio.run(session.export_replay_state)
    assert next_export == HarnessReplayState(
        harness="claude", kind="checkpoint", entries=(first_entry, second_entry)
    )


def test_runner_resets_native_export_after_bounded_state_api_write(tmp_path) -> None:
    from aci_protocol import Event, Final, SessionStatus, parse_ndjson_line
    from aiohttp.test_utils import TestServer
    from curie_runner import RunTracer, SideEffectClassifier
    from curie_runner.adapter import ClaudeAgentSession, build_options, build_structured_resume
    from curie_runner.fake import FakeModelSession, default_turn
    from curie_runner.history import HarnessReplayState, StateApiTranscriptStore
    from curie_runner.session import SessionRunner

    resume = build_structured_resume(
        (), curie_session_id="curie-thread-state-write", cwd=str(tmp_path)
    )
    assert resume.session_store is not None
    options = build_options(
        plugins=[],
        model=None,
        system_prompt=None,
        max_turns=2,
        max_budget_usd=1.0,
        resume=resume.resume,
        session_id=resume.session_id,
        session_store=resume.session_store,
    )
    adapter = ClaudeAgentSession(options)

    class AdapterBackedFake(FakeModelSession):
        async def export_replay_state(self) -> HarnessReplayState | None:
            return await adapter.export_replay_state()

        def request_full_checkpoint(self) -> None:
            adapter.request_full_checkpoint()

    first_entry = {"type": "assistant", "uuid": "entry-1", "payload": "n" * 60_000}
    second_entry = {"type": "assistant", "uuid": "entry-2"}
    state = CappedCasState()
    app = state.app()

    async def go() -> None:
        await resume.session_store.append(resume.session_key, [first_entry])
        async with TestServer(app) as server:
            history = StateApiTranscriptStore(
                str(server.make_url("/agents/A/state/transcript/t1")), token=None
            )
            runner = SessionRunner(
                max_usd_per_day=None,
                held_secrets=frozenset(),
                session_factory=lambda: AdapterBackedFake(default_turn),
                ceiling=0,
                tracer=RunTracer(None),
                classifier=SideEffectClassifier(),
                trace_name="bounded-native-reset",
                session_id="session-native-reset",
                history_store=history,
            )
            await runner.start()
            lines = [
                line
                async for line in runner.run_inbound(
                    Event(type="message", text="q", user="U", ts="1")
                )
            ]
            final = parse_ndjson_line(lines[-1])
            assert isinstance(final, Final)
            assert final.status is SessionStatus.DONE
            assert runner.history_durable is True
            assert len(state.value or []) == 1 and state.value[0]["harness_replay"] is None
            assert state.rejections() == []
            await resume.session_store.append(resume.session_key, [second_entry])
            next_export = await adapter.export_replay_state()
            assert next_export == HarnessReplayState(
                harness="claude", kind="checkpoint", entries=(first_entry, second_entry)
            )

    anyio.run(go)


def test_replay_folds_native_checkpoint_and_deltas_but_drops_them_at_compaction() -> None:
    from curie_runner.history import HarnessReplayState, TurnRecord, build_conversation_replay
    turns = [
        TurnRecord(
            user="u0",
            assistant="a0",
            harness_replay=HarnessReplayState(
                harness="claude", kind="checkpoint", entries=({"uuid": "one"},)
            ),
        ),
        TurnRecord(
            user="u1",
            assistant="a1",
            harness_replay=HarnessReplayState(
                harness="claude", kind="delta", entries=({"uuid": "two"},)
            ),
        ),
    ]

    replay, summary = build_conversation_replay(turns, max_turns=4, max_bytes=None)
    assert summary is None
    assert replay.harness_replay == HarnessReplayState(
        harness="claude",
        kind="checkpoint",
        entries=({"uuid": "one"}, {"uuid": "two"}),
    )

    compacted, summary = build_conversation_replay(
        [*turns, TurnRecord(user="u2", assistant="a2")],
        max_turns=2,
        max_bytes=None,
    )
    assert summary is not None
    assert compacted.harness_replay is None


def _over_bound_turn(tag: str, harness_replay: HarnessReplayState | None = None) -> TurnRecord:
    from curie_runner.history import ConversationMessage, TurnRecord
    """One coding-shaped turn whose messages alone exceed the 16 KB replay bound."""

    return TurnRecord(
        user=f"{tag} request",
        assistant=f"{tag} answer",
        ts="2026-09-22T00:00:00Z",
        messages=(
            ConversationMessage(role="user", content=f"{tag} request"),
            ConversationMessage(
                role="assistant",
                content=[
                    {
                        "type": "tool_use",
                        "id": f"{tag}-1",
                        "name": "Read",
                        "input": {"path": "a.py"},
                    }
                ],
            ),
            ConversationMessage(
                role="user",
                content=[
                    {"type": "tool_result", "tool_use_id": f"{tag}-1", "content": "r" * 30_000}
                ],
            ),
            ConversationMessage(
                role="assistant", content=[{"type": "text", "text": f"{tag} answer"}]
            ),
        ),
        harness_replay=harness_replay,
    )


def test_bounded_middle_turn_breaks_native_checkpoint_delta_chain() -> None:
    from curie_runner.history import (
        HarnessReplayState,
        TurnRecord,
        bound_turn_record,
        build_conversation_replay,
    )
    checkpoint = TurnRecord(
        user="checkpoint request",
        assistant="checkpoint answer",
        harness_replay=HarnessReplayState(
            harness="claude", kind="checkpoint", entries=({"uuid": "C1"},)
        ),
    )
    middle = bound_turn_record(
        _over_bound_turn(
            "middle",
            HarnessReplayState(harness="claude", kind="delta", entries=({"uuid": "M2"},)),
        ),
        max_value_bytes=8_000,
    )
    assert middle.harness_replay is None
    latest = TurnRecord(
        user="latest request",
        assistant="latest answer",
        harness_replay=HarnessReplayState(
            harness="claude", kind="delta", entries=({"uuid": "D3"},)
        ),
    )

    replay, summary = build_conversation_replay(
        [checkpoint, middle, latest], max_turns=None, max_bytes=None
    )

    assert summary is None
    assert middle.messages[0] in replay.messages
    assert replay.harness_replay is None

    fresh_checkpoint = TurnRecord(
        user="fresh request",
        assistant="fresh answer",
        harness_replay=HarnessReplayState(
            harness="claude", kind="checkpoint", entries=({"uuid": "C4"},)
        ),
    )
    restored, summary = build_conversation_replay(
        [checkpoint, middle, latest, fresh_checkpoint],
        max_turns=None,
        max_bytes=None,
    )
    assert summary is None
    assert restored.harness_replay == fresh_checkpoint.harness_replay


def test_single_over_bound_turn_replays_plainly_without_a_summary() -> None:
    from curie_runner.history import HarnessReplayState, build_conversation_replay
    """#2927: one turn cannot be compacted, so crossing the bound makes no summary.

    The old path built a SummaryRecord that compacted nothing and re-embedded
    the whole turn in its tail, doubling the stored transcript at boot.
    """

    checkpoint = HarnessReplayState(
        harness="claude", kind="checkpoint", entries=({"uuid": "only"},)
    )
    turn = _over_bound_turn("only", checkpoint)

    replay, summary = build_conversation_replay([turn], max_turns=40, max_bytes=16_000)

    assert summary is None
    assert replay.messages == turn.messages
    assert replay.summary_digest is None
    # No summary boundary, so the turn's native checkpoint stays usable.
    assert replay.harness_replay == checkpoint


def test_prior_summary_plus_one_over_bound_turn_makes_no_new_summary() -> None:
    from curie_runner.history import SummaryRecord, build_conversation_replay
    prior = SummaryRecord(
        content="earlier work summarized",
        digest="d" * 64,
        source_turns=3,
        through_ts="2026-09-21T00:00:00Z",
    )
    turn = _over_bound_turn("after-summary")

    replay, summary = build_conversation_replay([prior, turn], max_turns=40, max_bytes=16_000)

    assert summary is None
    assert replay.messages == prior.messages + turn.messages
    assert replay.summary_digest == prior.digest


def test_summary_with_no_turns_over_the_bound_replays_the_summary_not_nothing() -> None:
    from curie_runner.history import SummaryRecord, build_conversation_replay
    prior = SummaryRecord(
        content="long summary " + ("s" * 20_000),
        digest="e" * 64,
        source_turns=5,
        through_ts="2026-09-21T00:00:00Z",
    )

    replay, summary = build_conversation_replay([prior], max_turns=40, max_bytes=16_000)

    assert summary is None
    assert replay.present is True
    assert replay.messages == prior.messages


def test_resolve_absent_ref_is_null_store() -> None:
    from curie_runner.history import NullTranscriptStore, TurnRecord, resolve_history
    store = resolve_history(None, {})
    assert isinstance(store, NullTranscriptStore)
    assert anyio.run(store.load) == []
    # Append on the null store is a silent no-op.
    anyio.run(store.append, TurnRecord(user="u", assistant="a"))


def test_resolve_http_ref_is_state_store() -> None:
    from curie_runner.history import StateApiTranscriptStore, resolve_history
    store = resolve_history("http://api:8000/agents/A/state/transcript/t1", {})
    assert isinstance(store, StateApiTranscriptStore)


def test_resolve_unsupported_scheme_raises() -> None:
    from curie_runner.history import HistoryError, resolve_history
    # An old SDK-resume id (or any non-http ref) is rejected loudly, not silently
    # dropped, so a misconfigured ref fails visibly at boot.
    with pytest.raises(HistoryError):
        resolve_history("sdk-session-abc123", {})
    with pytest.raises(HistoryError):
        resolve_history("s3://bucket/hist", {})


def test_state_store_load_empty_is_empty() -> None:
    from aiohttp.test_utils import TestServer
    from curie_runner.history import StateApiTranscriptStore
    app = CappedCasState().app()

    async def go() -> None:
        async with TestServer(app) as server:
            url = str(server.make_url("/agents/A/state/transcript/t1"))
            store = StateApiTranscriptStore(url, token=None)
            assert await store.load() == []

    anyio.run(go)


def test_state_store_append_then_load_round_trip() -> None:
    from aiohttp.test_utils import TestServer
    from curie_runner.history import StateApiTranscriptStore, TurnRecord
    state = CappedCasState()
    app = state.app()

    async def go() -> None:
        async with TestServer(app) as server:
            url = str(server.make_url("/agents/A/state/transcript/t1"))
            store = StateApiTranscriptStore(url, token="k")
            assert await store.load() == []
            await store.append(
                TurnRecord(user="q1", assistant="a1", ts="2026-07-14T00:00:00+00:00")
            )
            await store.append(TurnRecord(user="q2", assistant="a2"))
            loaded = await store.load()
            assert loaded == [
                TurnRecord(user="q1", assistant="a1", ts="2026-07-14T00:00:00+00:00"),
                TurnRecord(user="q2", assistant="a2"),
            ]
            assert len(state.value or []) == 2

    anyio.run(go)


@pytest.mark.parametrize(
    ("status", "error_type_name"),
    (
        (413, "HistoryCapacityError"),
        (503, "HistoryAppendError"),
    ),
)
def test_state_store_append_errors_carry_only_the_http_status(
    status: int,
    error_type_name: str,
) -> None:
    from aiohttp.test_utils import TestServer
    from curie_runner import history as history_module
    from curie_runner.history import StateApiTranscriptStore, TurnRecord

    error_type = getattr(history_module, error_type_name)
    sensitive_body = (
        "https://state.example.com/agents/A/state/transcript/private-key "
        "private transcript text token-PLACEHOLDER"
    )
    app = web.Application()

    async def reject_append(_request: web.Request) -> web.Response:
        return web.Response(status=status, text=sensitive_body)

    async def get_key(_request: web.Request) -> web.Response:
        return web.json_response(
            {"detail": "not found"}, status=404, headers=_TRANSCRIPT_CAP_HEADERS
        )

    app.router.add_get("/agents/A/state/transcript/t1", get_key)
    app.router.add_post("/agents/A/state/transcript/t1/append", reject_append)

    async def go() -> None:
        async with TestServer(app) as server:
            store = StateApiTranscriptStore(
                str(server.make_url("/agents/A/state/transcript/t1")), token=None
            )
            assert await store.load() == []
            with pytest.raises(error_type) as caught:
                await store.append(TurnRecord(user="question", assistant="answer"))
            assert caught.value.args == (status,)
            assert caught.value.status == status
            assert sensitive_body not in str(caught.value)

    anyio.run(go)


def test_state_store_load_error_carries_no_response_body() -> None:
    from aiohttp.test_utils import TestServer
    from curie_runner.history import HistoryError, StateApiTranscriptStore
    sensitive_body = (
        "https://state.example.com/agents/A/state/transcript/private-key "
        "private transcript text token-PLACEHOLDER"
    )
    app = web.Application()

    async def reject_load(_request: web.Request) -> web.Response:
        return web.Response(status=503, text=sensitive_body)

    app.router.add_get("/agents/A/state/transcript/t1", reject_load)

    async def go() -> None:
        async with TestServer(app) as server:
            store = StateApiTranscriptStore(
                str(server.make_url("/agents/A/state/transcript/t1")), token=None
            )
            with pytest.raises(HistoryError) as caught:
                await store.load()
            assert caught.value.args == (503,)
            assert sensitive_body not in str(caught.value)

    anyio.run(go)


def test_oversized_first_turn_is_bounded_before_append_and_cold_replays_in_order() -> None:
    from aiohttp.test_utils import TestServer
    from curie_runner.history import (
        HISTORY_APPEND_RESERVE_BYTES,
        ConversationMessage,
        HarnessReplayState,
        StateApiTranscriptStore,
        TurnRecord,
        build_conversation_replay,
    )
    """The live-sized first record must fit before the state API sees it (#2271)."""

    from aci_protocol import Event, Final, SessionStatus, parse_ndjson_line
    from claude_agent_sdk import (
        AssistantMessage,
        ResultMessage,
        TextBlock,
        ToolResultBlock,
        ToolUseBlock,
        UserMessage,
    )
    from curie_runner import RunTracer, SideEffectClassifier
    from curie_runner.fake import FakeModelSession
    from curie_runner.session import SessionRunner

    tool_payload = "tool-output-" + ("x" * 20_000)
    assistant_payload = "assistant-output-" + ("y" * 20_000)
    native_payload = "native-checkpoint-" + ("z" * 42_000)
    harness_replay = HarnessReplayState(
        harness="claude",
        kind="checkpoint",
        entries=({"type": "assistant", "payload": native_payload},),
    )
    raw_record = TurnRecord(
        user="inspect the example workspace",
        assistant=assistant_payload,
        messages=(
            ConversationMessage(role="user", content="inspect the example workspace"),
            ConversationMessage(
                role="assistant",
                content=[
                    {
                        "type": "tool_use",
                        "id": "call-example",
                        "name": "Read",
                        "input": {"path": "example.txt"},
                    }
                ],
            ),
            ConversationMessage(
                role="user",
                content=[
                    {
                        "type": "tool_result",
                        "tool_use_id": "call-example",
                        "content": tool_payload,
                    }
                ],
            ),
            ConversationMessage(
                role="assistant",
                content=[{"type": "text", "text": assistant_payload}],
            ),
        ),
        harness_replay=harness_replay,
    )
    raw_value_size = len(json.dumps([raw_record.to_dict()], separators=(",", ":")).encode("utf-8"))
    raw_without_native = TurnRecord(
        user=raw_record.user,
        assistant=raw_record.assistant,
        messages=raw_record.messages,
    )
    assert raw_value_size > 84 * 1024
    assert (
        len(json.dumps([raw_without_native.to_dict()], separators=(",", ":")).encode("utf-8"))
        > _STATE_VALUE_MAX_BYTES - HISTORY_APPEND_RESERVE_BYTES
    )

    class ReplayExportingFake(FakeModelSession):
        async def export_replay_state(self) -> HarnessReplayState:
            return harness_replay

        def request_full_checkpoint(self) -> None:
            pass

    script = lambda: [  # noqa: E731 - compact fixed SDK transcript fixture
        AssistantMessage(
            content=[
                ToolUseBlock(
                    id="call-example",
                    name="Read",
                    input={"path": "example.txt"},
                )
            ],
            model="fake-model",
        ),
        UserMessage(
            content=[
                ToolResultBlock(
                    tool_use_id="call-example",
                    content=tool_payload,
                    is_error=False,
                )
            ]
        ),
        AssistantMessage(content=[TextBlock(text=assistant_payload)], model="fake-model"),
        ResultMessage(
            subtype="success",
            duration_ms=1,
            duration_api_ms=1,
            is_error=False,
            num_turns=1,
            session_id="fake-session",
            result=assistant_payload,
            usage={"input_tokens": 1, "output_tokens": 1},
        ),
    ]
    state = CappedCasState()
    app = state.app()

    async def go() -> None:
        from curie_runner.history import TurnRecord
        async with TestServer(app) as server:
            key_url = str(server.make_url("/agents/A/state/transcript/t1"))
            session = ReplayExportingFake(script)
            history_store = StateApiTranscriptStore(key_url, token=None)
            assert await history_store.load() == []
            runner = SessionRunner(
                max_usd_per_day=None,
                held_secrets=frozenset(),
                session_factory=lambda: session,
                ceiling=0,
                tracer=RunTracer(None),
                classifier=SideEffectClassifier(),
                trace_name="bounded-history",
                session_id="session-example",
                history_store=history_store,
            )
            await runner.start()
            lines = [
                line
                async for line in runner.run_inbound(
                    Event(
                        type="message",
                        text="inspect the example workspace",
                        user="U",
                        ts="1",
                    )
                )
            ]
            final = parse_ndjson_line(lines[-1])
            assert isinstance(final, Final)
            assert final.status is SessionStatus.DONE
            assert runner.history_durable is True

            # Bounding is pre-append: the API must never reject a raw attempt.
            assert state.rejections() == []
            assert len(state.value or []) == 1
            assert (
                len(json.dumps(state.value, separators=(",", ":")).encode("utf-8"))
                <= _STATE_VALUE_MAX_BYTES
            )

            cold_store = StateApiTranscriptStore(key_url, token=None)
            cold_records = await cold_store.load()
            replay, summary = build_conversation_replay(
                cold_records, max_turns=None, max_bytes=None
            )
            assert summary is None
            assert replay.present is True
            assert [message.role for message in replay.messages] == [
                "user",
                "assistant",
                "user",
                "assistant",
            ]

            bounded = cold_records[0]
            assert isinstance(bounded, TurnRecord)
            assert bounded.harness_replay is None
            assert bounded.user == "inspect the example workspace"
            assert bounded.assistant == assistant_payload
            tool_result = bounded.messages[2].content
            assert isinstance(tool_result, list)
            _assert_digest_marker(tool_result[0]["content"], tool_payload)
            assistant_text = bounded.messages[3].content
            assert isinstance(assistant_text, list)
            assert assistant_text[0]["text"] == assistant_payload

    anyio.run(go)


def test_irreducibly_large_turn_fails_durability_before_store_append(caplog) -> None:
    from curie_runner.history import ConversationMessage, TurnRecord
    """Role/order overhead cannot be dropped merely to manufacture a small record."""

    from aci_protocol import Event, SessionStatus
    from claude_agent_sdk import AssistantMessage, ResultMessage

    empty_assistant_messages = 3_000
    script = lambda: [  # noqa: E731 - compact fixed SDK transcript fixture
        *(
            AssistantMessage(content=[], model="fake-model")
            for _ in range(empty_assistant_messages)
        ),
        ResultMessage(
            subtype="success",
            duration_ms=1,
            duration_api_ms=1,
            is_error=False,
            num_turns=1,
            session_id="fake-session",
            result="answer",
            usage={"input_tokens": 1, "output_tokens": 1},
        ),
    ]
    irreducible = TurnRecord(
        user="q",
        assistant="answer",
        messages=(
            ConversationMessage(role="user", content="q"),
            *(
                ConversationMessage(role="assistant", content=[])
                for _ in range(empty_assistant_messages)
            ),
        ),
    )
    assert (
        len(json.dumps([irreducible.to_dict()], separators=(",", ":")).encode("utf-8"))
        > _STATE_VALUE_MAX_BYTES
    )

    store = _BoundedRecordingStore()
    runner = _recording_runner(store, script=script)
    final = _run_recording_turn(runner, Event(type="message", text="q", user="U", ts="1"))

    assert final.status is SessionStatus.CLASSIFIED_FAILURE
    assert runner.history_durable is False
    assert store.append_attempts == 0
    assert store.turns == []
    assert any(
        "history append failed" in record.getMessage()
        and "HistoryCapacityError" in record.getMessage()
        for record in caplog.records
    )


def test_history_durability_failure_is_sticky_after_later_successful_append() -> None:
    """A later turn cannot make an earlier dropped turn safe to hand off."""

    from aci_protocol import Event, Final, SessionStatus, parse_ndjson_line
    from claude_agent_sdk import AssistantMessage, ResultMessage, TextBlock

    oversized_messages = 3_000
    scripts = iter(
        (
            [
                *(
                    AssistantMessage(content=[], model="fake-model")
                    for _ in range(oversized_messages)
                ),
                ResultMessage(
                    subtype="success",
                    duration_ms=1,
                    duration_api_ms=1,
                    is_error=False,
                    num_turns=1,
                    session_id="fake-session",
                    result="first answer",
                    usage={"input_tokens": 1, "output_tokens": 1},
                ),
            ],
            [
                AssistantMessage(content=[TextBlock(text="small answer")], model="fake-model"),
                ResultMessage(
                    subtype="success",
                    duration_ms=1,
                    duration_api_ms=1,
                    is_error=False,
                    num_turns=1,
                    session_id="fake-session",
                    result="small answer",
                    usage={"input_tokens": 1, "output_tokens": 1},
                ),
            ],
        )
    )
    store = _BoundedRecordingStore()
    runner = _recording_runner(store, script=lambda: next(scripts))

    async def go() -> None:
        await runner.start()
        first_lines = [
            line
            async for line in runner.run_inbound(
                Event(type="message", text="oversized turn", user="U", ts="1")
            )
        ]
        first_final = parse_ndjson_line(first_lines[-1])
        assert isinstance(first_final, Final)
        assert first_final.status is SessionStatus.CLASSIFIED_FAILURE
        assert runner.history_durable is False
        assert store.append_attempts == 0

        second_lines = [
            line
            async for line in runner.run_inbound(
                Event(type="message", text="small turn", user="U", ts="2")
            )
        ]
        second_final = parse_ndjson_line(second_lines[-1])
        assert isinstance(second_final, Final)
        assert second_final.status is SessionStatus.DONE
        assert store.append_attempts == 1
        assert len(store.turns) == 1
        assert store.turns[0].assistant == "small answer"

        # The earlier missing turn still makes replacement unsafe even though
        # this append succeeded.
        assert runner.history_durable is False

    anyio.run(go)


def test_state_store_load_rejects_non_array() -> None:
    from aiohttp.test_utils import TestServer
    from curie_runner.history import HistoryError, StateApiTranscriptStore
    app = web.Application()

    async def get_key(_request: web.Request) -> web.Response:
        return web.json_response(
            {"namespace": "transcript", "key": "t1", "value": {"not": "a list"}, "version": 1},
            headers=_TRANSCRIPT_CAP_HEADERS,
        )

    app.router.add_get("/agents/A/state/transcript/t1", get_key)

    async def go() -> None:
        async with TestServer(app) as server:
            url = str(server.make_url("/agents/A/state/transcript/t1"))
            store = StateApiTranscriptStore(url, token=None)
            with pytest.raises(HistoryError):
                await store.load()

    anyio.run(go)


def test_state_store_load_rejects_malformed_log_entry() -> None:
    from aiohttp.test_utils import TestServer
    from curie_runner.history import HistoryError, StateApiTranscriptStore
    app = web.Application()

    async def get_key(_request: web.Request) -> web.Response:
        return web.json_response(
            {"namespace": "transcript", "key": "t1", "value": [42], "version": 1},
            headers=_TRANSCRIPT_CAP_HEADERS,
        )

    app.router.add_get("/agents/A/state/transcript/t1", get_key)

    async def go() -> None:
        async with TestServer(app) as server:
            url = str(server.make_url("/agents/A/state/transcript/t1"))
            store = StateApiTranscriptStore(url, token=None)
            with pytest.raises(HistoryError, match="invalid transcript record"):
                await store.load()

    anyio.run(go)


def _recording_runner(store: TranscriptStore, *, script=None, ceiling: int = 0):
    """A SessionRunner wired to the fake model and a recording transcript store."""
    from curie_runner import RunTracer, SideEffectClassifier
    from curie_runner.approval import PolicyApprovalLedger
    from curie_runner.fake import FakeModelSession, default_turn
    from curie_runner.session import SessionRunner

    ledger = PolicyApprovalLedger()
    return SessionRunner(
        max_usd_per_day=None,
        held_secrets=frozenset(),
        session_factory=lambda: FakeModelSession(
            script or default_turn, policy_approval_ledger=ledger
        ),
        ceiling=ceiling,
        tracer=RunTracer(None),
        classifier=SideEffectClassifier(),
        trace_name="t",
        session_id="sess-hist",
        history_store=store,
        policy_approval_ledger=ledger,
    )


class _RecordingStore:
    def __init__(self) -> None:
        self.turns: list[TurnRecord] = []

    async def load(self) -> list[TurnRecord]:
        return list(self.turns)

    async def append(self, record: TurnRecord) -> bool:
        self.turns.append(record)
        return record.harness_replay is not None


class _BoundedRecordingStore(_RecordingStore):
    def __init__(self) -> None:
        super().__init__()
        self.append_attempts = 0

    async def append(self, record: TurnRecord) -> bool:
        from curie_runner.history import (
            HISTORY_APPEND_RESERVE_BYTES,
            HistoryCapacityError,
            HistoryError,
            bound_turn_record,
        )
        try:
            bounded = bound_turn_record(
                record,
                max_value_bytes=_STATE_VALUE_MAX_BYTES - HISTORY_APPEND_RESERVE_BYTES,
            )
        except HistoryError:
            raise HistoryCapacityError(413) from None
        self.append_attempts += 1
        await super().append(bounded)
        return bounded.harness_replay is not None


def _run_recording_turn(runner, event):
    """Drive an inbound event through the real runner turn lifecycle."""
    from aci_protocol import Final, parse_ndjson_line

    async def go() -> Final:
        await runner.start()
        lines = [line async for line in runner.run_inbound(event)]
        final = parse_ndjson_line(lines[-1])
        assert isinstance(final, Final)
        return final

    return anyio.run(go)


def test_successful_turn_is_appended_to_the_transcript() -> None:
    from aci_protocol import Event, SessionStatus

    store = _RecordingStore()
    runner = _recording_runner(store)
    final = _run_recording_turn(
        runner, Event(type="message", text="what changed?", user="U", ts="1")
    )

    assert final.status is SessionStatus.DONE
    assert runner.history_durable is True
    # The fully delivered DONE final records its reply once, not once per
    # translated frame or once per store retry.
    assert len(store.turns) == 1
    assert store.turns[0].user == "what changed?"
    # default_turn's terminal result text.
    assert store.turns[0].assistant == "all done"
    assert store.turns[0].ts  # a timestamp was stamped
    assert [message.role for message in store.turns[0].messages] == [
        "user",
        "assistant",
        "assistant",
        "user",
        "assistant",
    ]
    assert any(
        isinstance(message.content, list)
        and any(block.get("type") == "tool_use" for block in message.content)
        for message in store.turns[0].messages
    )
    assert any(
        isinstance(message.content, list)
        and any(block.get("type") == "tool_result" for block in message.content)
        for message in store.turns[0].messages
    )


def test_failed_transcript_append_fails_closed_for_runner_replacement() -> None:
    from aci_protocol import Event, SessionStatus

    class FailingStore(_RecordingStore):
        async def append(self, record: TurnRecord) -> bool:
            from curie_runner.history import HistoryError
            del record
            raise HistoryError("injected append failure")

    runner = _recording_runner(FailingStore())
    final = _run_recording_turn(
        runner, Event(type="message", text="what changed?", user="U", ts="1")
    )

    assert final.status is SessionStatus.DONE
    assert runner.turn_active is False
    assert runner.history_durable is False


def test_accepted_steer_is_persisted_in_ordered_structured_history() -> None:
    from aci_protocol import Event
    from curie_runner.sender_frame import frame_user_turn

    store = _RecordingStore()
    runner = _recording_runner(store)

    async def go() -> None:
        await runner.start()
        stream = runner.run_turn(Event(type="message", text="first request", user="U", ts="1"))
        await stream.__anext__()
        assert await runner.steer("authorized steering state") is True
        async for _ in stream:
            pass

    anyio.run(go)

    assert len(store.turns) == 1
    messages = store.turns[0].messages
    steers = [
        message
        for message in messages
        if message.role == "user"
        and message.content == frame_user_turn("message", "", "authorized steering state", None)
    ]
    assert len(steers) == 1


def test_synthetic_done_after_incomplete_turn_is_not_appended_to_the_transcript() -> None:
    # The runner synthesizes DONE when the SDK ends after streamed text but omits
    # its ResultMessage. That closes the wire stream, not an assistant reply, so
    # it must preserve the incomplete-turn history contract.
    from aci_protocol import Event, SessionStatus
    from claude_agent_sdk import AssistantMessage, TextBlock

    store = _RecordingStore()
    final = _run_recording_turn(
        _recording_runner(
            store,
            script=lambda: [
                AssistantMessage(
                    content=[TextBlock(text="partial streamed answer")], model="fake-model"
                )
            ],
        ),
        Event(type="message", text="q", user="U", ts="1"),
    )

    assert final.status is SessionStatus.DONE
    assert store.turns == []


def test_classified_failure_turn_is_not_appended_to_the_transcript() -> None:
    from aci_protocol import Event, SessionStatus
    from claude_agent_sdk import ResultMessage

    def script():
        return [
            ResultMessage(
                subtype="error_during_execution",
                duration_ms=1,
                duration_api_ms=1,
                is_error=True,
                num_turns=1,
                session_id="fake-session",
                result="model failed",
                usage=None,
            )
        ]

    store = _RecordingStore()
    final = _run_recording_turn(
        _recording_runner(store, script=script),
        Event(type="message", text="q", user="U", ts="1"),
    )

    assert final.status is SessionStatus.CLASSIFIED_FAILURE
    assert store.turns == []


def test_auth_rejection_turn_is_not_appended_to_the_transcript() -> None:
    from aci_protocol import Event, SessionStatus
    from claude_agent_sdk import AssistantMessage

    store = _RecordingStore()
    final = _run_recording_turn(
        _recording_runner(
            store,
            script=lambda: [
                AssistantMessage(content=[], model="fake-model", error="authentication_failed")
            ],
        ),
        Event(type="message", text="q", user="U", ts="1"),
    )

    assert final.status is SessionStatus.CLASSIFIED_FAILURE
    assert store.turns == []


def test_budget_halted_turn_is_not_appended_to_the_transcript() -> None:
    from aci_protocol import Event, SessionStatus
    from claude_agent_sdk import AssistantMessage, TextBlock

    store = _RecordingStore()
    final = _run_recording_turn(
        _recording_runner(
            store,
            ceiling=1,
            script=lambda: [
                AssistantMessage(
                    content=[TextBlock(text="thinking")],
                    model="fake-model",
                    usage={"output_tokens": 2},
                ),
                AssistantMessage(content=[TextBlock(text="more")], model="fake-model"),
            ],
        ),
        Event(type="message", text="q", user="U", ts="1"),
    )

    assert final.status is SessionStatus.CLASSIFIED_FAILURE
    assert store.turns == []


def test_awaiting_approval_turn_is_appended_with_suspend_context() -> None:
    from aci_protocol import Event, SessionStatus
    from curie_runner.fake import approval_turn

    store = _RecordingStore()
    final = _run_recording_turn(
        _recording_runner(store, script=lambda: approval_turn("Approve the action")),
        Event(type="message", text="q", user="U", ts="1"),
    )

    assert final.status is SessionStatus.AWAITING_APPROVAL
    assert len(store.turns) == 1
    assert store.turns[0].status == SessionStatus.AWAITING_APPROVAL.value
    assert store.turns[0].approval is not None
    assert store.turns[0].approval.gate_kind == "policy"
    assert store.turns[0].approval.summary == "Approve the action"


def test_interrupted_turn_is_not_appended_to_the_transcript() -> None:
    # An interrupt reclassifies the terminal result to IDLE_AWAITING_INPUT. Drive
    # that delivered terminal through run_inbound, rather than asserting only the
    # internal state, to pin that it is not a completed assistant reply.
    from aci_protocol import Event, Final, SessionStatus, parse_ndjson_line

    store = _RecordingStore()
    runner = _recording_runner(store)

    async def go() -> Final:
        await runner.start()
        stream = runner.run_inbound(Event(type="message", text="q", user="U", ts="1"))
        await stream.__anext__()  # The first streamed frame makes the turn live.
        await runner.interrupt("user stop")
        lines = [line async for line in stream]
        final = parse_ndjson_line(lines[-1])
        assert isinstance(final, Final)
        return final

    final = anyio.run(go)

    assert final.status is SessionStatus.IDLE_AWAITING_INPUT
    assert store.turns == []


def test_compose_system_prompt_excludes_conversation_history() -> None:
    # ADR-0119: only memory and bundle instructions belong in the system prompt;
    # conversation history crosses as structured messages.
    from curie_runner.__main__ import _compose_system_prompt

    assert _compose_system_prompt("BASE", "MEM", model=None) == "MEM\n\nBASE"
    assert _compose_system_prompt("BASE", None, model=None) == "BASE"
    assert _compose_system_prompt(None, None, model=None) is None


def test_compose_system_prompt_appends_configured_model() -> None:
    from curie_runner.__main__ import _compose_system_prompt

    assert (
        _compose_system_prompt("BASE", "MEM", model="z-ai/glm-5.2")
        == "MEM\n\nBASE\n\nConfigured model: z-ai/glm-5.2"
    )


def test_build_runner_forwards_configured_model_to_session_prompt(tmp_path) -> None:
    from curie_runner import RunnerConfig
    from curie_runner.__main__ import build_runner
    from curie_runner.adapter import ClaudeAgentSession

    plugin_dir = tmp_path / ".claude-plugin"
    plugin_dir.mkdir()
    (plugin_dir / "plugin.json").write_text(
        '{"name": "modelwiring", "version": "0.1.0", "description": "test"}'
    )
    config = RunnerConfig.from_env(
        {
            "CURIE_PLUGIN_DIR": str(tmp_path),
            "CURIE_SESSION_ID": "s-model",
            "CURIE_SANDBOX_ID": "b-model",
            "CURIE_BUDGET": ('{"max_output_tokens_per_run": 1000, "max_usd_per_day": 1.0}'),
            "CURIE_MODEL": "z-ai/glm-5.2",
        }
    )
    runner = build_runner(config, fake_model=False)
    session = initialized_session_sync(runner)
    assert isinstance(session, ClaudeAgentSession)
    options = session._options

    # An ineligible boot preserves the pre-progress prompt surface.
    assert options.system_prompt == "Configured model: z-ai/glm-5.2"


def test_record_turn_swallows_store_failure() -> None:
    # A transient store failure must never fail a turn the user already answered.
    from aci_protocol import Event
    from curie_runner import RunTracer, SideEffectClassifier
    from curie_runner.session import SessionRunner
    from curie_runner.translate import TurnState

    class _BoomStore:
        async def load(self) -> list[TurnRecord]:
            return []

        async def append(self, record: TurnRecord) -> bool:
            from curie_runner.history import HistoryError
            raise HistoryError("state API unavailable")

    runner = SessionRunner(
        max_usd_per_day=None,
        held_secrets=frozenset(),
        session_factory=lambda: None,  # type: ignore[arg-type,return-value]
        ceiling=0,
        tracer=RunTracer(None),
        classifier=SideEffectClassifier(),
        trace_name="t",
        session_id="s",
        history_store=_BoomStore(),
    )
    state = TurnState()
    state.final_text = "answer"
    # Must not raise.
    anyio.run(lambda: runner._record_turn(Event(type="message", text="q", user="U", ts="1"), state))


def test_successful_turn_survives_transcript_store_failure() -> None:
    # A delivered successful answer remains DONE when its best-effort transcript
    # append fails. This drives the full public inbound path so an early return
    # before append cannot make the regression pass.
    from aci_protocol import Event, SessionStatus

    class _BoomStore:
        def __init__(self) -> None:
            self.append_attempts = 0

        async def load(self) -> list[TurnRecord]:
            return []

        async def append(self, record: TurnRecord) -> bool:
            from curie_runner.history import HistoryError
            self.append_attempts += 1
            raise HistoryError("state API unavailable")

    store = _BoomStore()
    final = _run_recording_turn(
        _recording_runner(store),
        Event(type="message", text="what changed?", user="U", ts="1"),
    )

    assert final.status is SessionStatus.DONE
    assert store.append_attempts == 1
