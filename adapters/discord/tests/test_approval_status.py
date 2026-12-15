"""Reply wire 1.6 approval status on Discord (ADR 0309).

Discord renders no status badge. A status-only update is acknowledged with the
pause notice's ref and edits nothing, so it can never replace or clear answer
text. Bodies come from the committed reply-wire corpus, re-addressed to this
adapter's kind.
"""

from __future__ import annotations

import asyncio
import json
from pathlib import Path
from typing import Any

import pytest
from channel_protocol import ReplyEvent
from curie_discord_adapter.egress import DiscordReplyService
from curie_discord_adapter.state import DiscordState
from pydantic import TypeAdapter

_CORPUS = (
    Path(__file__).resolve().parents[3]
    / "packages"
    / "channel-protocol"
    / "schema"
    / "reply-wire.corpus.json"
)
_EVENT: TypeAdapter[ReplyEvent] = TypeAdapter(ReplyEvent)


class FakeDiscord:
    def __init__(self) -> None:
        self.edits: list[tuple[str, str, str]] = []
        self.posts: list[tuple[str, str]] = []
        self.deletes: list[tuple[str, str]] = []

    async def edit_message(self, channel_id: str, message_id: str, text: str) -> None:
        self.edits.append((channel_id, message_id, text))

    async def post_message(self, channel_id: str, text: str) -> str:
        self.posts.append((channel_id, text))
        return f"posted-{len(self.posts)}"

    async def delete_message(self, channel_id: str, message_id: str) -> None:
        self.deletes.append((channel_id, message_id))


_STATUS_ONLY = (
    "status-only-approved",
    "status-only-rejected",
    "status-only-expired-no-ref",
    "status-only-grant-applied",
)


def _event(name: str) -> ReplyEvent:
    corpus = json.loads(_CORPUS.read_text(encoding="utf-8"))
    (entry,) = [item for item in corpus["v1_6"] if item["name"] == name]
    body: dict[str, Any] = json.loads(json.dumps(entry["body"]))
    body["target"] = {**body["target"], "kind": "discord", "address": "111",
                      "conversation_id": "222"}
    return _EVENT.validate_python(body)


@pytest.mark.parametrize("name", _STATUS_ONLY)
def test_a_status_only_update_is_acknowledged_and_edits_nothing(
    tmp_path: Path, name: str
) -> None:
    port = FakeDiscord()
    state = DiscordState(tmp_path / "state.sqlite3")
    event = _event(name)

    ack = asyncio.run(DiscordReplyService(port, state).deliver(event))

    assert ack.ref == event.target.reply_ref
    assert port.edits == [] and port.posts == [] and port.deletes == []
    state.close()
