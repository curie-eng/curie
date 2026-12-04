import json
import os
import time
from pathlib import Path

from curie_discord_adapter.config import DiscordConfig


def test_bindings_are_parsed_from_environment_json(monkeypatch) -> None:
    monkeypatch.setenv(
        "CURIE_DISCORD_BINDINGS",
        json.dumps(
            [
                {
                    "parent_channel_id": "111",
                    "address": "111",
                    "token": "chn_example",
                }
            ]
        ),
    )
    config = DiscordConfig(discord_bot_token="bot", adapter_secret="reply-secret")
    assert config.bindings[0].parent_channel_id == "111"
    assert config.bindings[0].token == "chn_example"


def test_bindings_file_is_reread_for_token_rotation(tmp_path: Path) -> None:
    path = tmp_path / "bindings.json"
    path.write_text(
        json.dumps([{"parent_channel_id": "111", "address": "111", "token": "chn_old"}])
    )
    config = DiscordConfig(
        discord_bot_token="bot",
        adapter_secret="reply-secret",
        bindings_path=path,
    )
    assert config.load_bindings()[0].token == "chn_old"

    path.write_text(
        json.dumps([{"parent_channel_id": "111", "address": "111", "token": "chn_new"}])
    )
    assert config.load_bindings()[0].token == "chn_new"


def test_bindings_file_is_cached_when_settled_and_invalidated_on_change(
    tmp_path: Path, monkeypatch
) -> None:
    path = tmp_path / "bindings.json"
    path.write_text(
        json.dumps([{"parent_channel_id": "111", "address": "111", "token": "chn_v1"}])
    )
    past = time.time() - 2.0
    os.utime(path, (past, past))
    config = DiscordConfig(
        discord_bot_token="bot",
        adapter_secret="reply-secret",
        bindings_path=path,
    )
    reads = 0
    real_read_text = Path.read_text

    def counting_read_text(self: Path, *args, **kwargs) -> str:
        nonlocal reads
        if self == path:
            reads += 1
        return real_read_text(self, *args, **kwargs)

    monkeypatch.setattr(Path, "read_text", counting_read_text)

    first = config.load_bindings()
    second = config.load_bindings()
    assert reads == 1
    assert first == second
    assert first[0].token == "chn_v1"

    # Mutating the returned list must not affect the cached entries.
    first.clear()
    assert config.load_bindings()[0].token == "chn_v1"
    assert reads == 1

    # Updating the file invalidates the cache immediately.
    path.write_text(
        json.dumps([{"parent_channel_id": "111", "address": "111", "token": "chn_v2"}])
    )
    rotated = config.load_bindings()
    assert reads == 2
    assert rotated[0].token == "chn_v2"
