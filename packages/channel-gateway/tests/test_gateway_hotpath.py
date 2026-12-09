"""Focused unit tests for channel-gateway hot-path optimizations."""

from __future__ import annotations

import sqlite3
import uuid
from pathlib import Path
from typing import Any

import httpx
import pytest
from curie_channel_gateway.ports.admission import AdmissionAnswer, AdmissionRequest
from curie_channel_gateway.reply_delivery import ReplyDeliveryStore
from curie_channel_gateway.request_replay import RequestReplayStore
from curie_channel_gateway.slack.admission import IDENTITY_FENCE_KEY, AdmissionGate
from curie_channel_gateway.slack.files import SlackFileClient, SlackFileError
from curie_channel_gateway.slack.relevance import DropReason


def test_sqlite_replay_and_reply_stores_index_expires_at(tmp_path: Path) -> None:
    replay_path = tmp_path / "requests.sqlite3"
    reply_path = tmp_path / "replies.sqlite3"
    replay = RequestReplayStore(replay_path)
    reply = ReplyDeliveryStore(reply_path)
    try:
        with sqlite3.connect(replay_path) as conn:
            indexes = {
                row[0]
                for row in conn.execute(
                    "SELECT name FROM sqlite_master WHERE type = 'index' AND tbl_name = 'requests'"
                )
            }
            assert "idx_requests_expires_at" in indexes
            plan = " ".join(
                str(row[3])
                for row in conn.execute(
                    "EXPLAIN QUERY PLAN DELETE FROM requests WHERE expires_at < ?", (0,)
                )
            )
            assert "idx_requests_expires_at" in plan

        with sqlite3.connect(reply_path) as conn:
            indexes = {
                row[0]
                for row in conn.execute(
                    "SELECT name FROM sqlite_master "
                    "WHERE type = 'index' AND tbl_name = 'gateway_reply_nonces'"
                )
            }
            assert "idx_gateway_reply_nonces_expires_at" in indexes
            plan = " ".join(
                str(row[3])
                for row in conn.execute(
                    "EXPLAIN QUERY PLAN DELETE FROM gateway_reply_nonces WHERE expires_at < ?",
                    (0,),
                )
            )
            assert "idx_gateway_reply_nonces_expires_at" in plan
    finally:
        replay.close()
        reply.close()


class _CountingValkey:
    """In-memory Valkey surface that records command counts for admission tests."""

    def __init__(self) -> None:
        self.data: dict[str, str] = {IDENTITY_FENCE_KEY: f"stable:{uuid.uuid4().hex}"}
        self.gets: list[str] = []
        self.mgets: list[list[str]] = []
        self.pipelines: int = 0

    def get(self, key: str) -> str | None:
        self.gets.append(key)
        return self.data.get(key)

    def set(self, key: str, value: str, *, nx: bool = False, ex: int | None = None) -> bool:
        del ex
        if nx and key in self.data:
            return False
        self.data[key] = value
        return True

    def delete(self, key: str) -> int:
        return 1 if self.data.pop(key, None) is not None else 0

    def mget(self, keys: list[str]) -> list[str | None]:
        self.mgets.append(list(keys))
        return [self.data.get(key) for key in keys]

    def pipeline(self, *, transaction: bool = False) -> _CountingPipeline:
        del transaction
        return _CountingPipeline(self)


class _CountingPipeline:
    def __init__(self, store: _CountingValkey) -> None:
        self._store = store
        self._ops: list[tuple[str, tuple[Any, ...]]] = []

    def delete(self, key: str) -> _CountingPipeline:
        self._ops.append(("delete", (key,)))
        return self

    def set(self, key: str, value: str, *, ex: int | None = None) -> _CountingPipeline:
        self._ops.append(("set", (key, value, ex)))
        return self

    def execute(self) -> list[Any]:
        self._store.pipelines += 1
        results: list[Any] = []
        for op, args in self._ops:
            if op == "delete":
                results.append(self._store.delete(args[0]))
            else:
                results.append(self._store.set(args[0], args[1], ex=args[2]))
        self._ops.clear()
        return results


class _StubAdmissionClient:
    def __init__(self, answer: AdmissionAnswer) -> None:
        self.answer = answer
        self.calls: list[AdmissionRequest] = []

    def ask(self, request: AdmissionRequest) -> AdmissionAnswer:
        self.calls.append(request)
        return self.answer


def test_admission_gate_l1_hits_skip_valkey_and_cold_l1_batches_mget() -> None:
    store = _CountingValkey()
    client = _StubAdmissionClient(
        AdmissionAnswer(allowed=False, restricted=True, install_restricted=True)
    )
    now = [1000.0]
    gate = AdmissionGate(
        client,
        ttl_s=30.0,
        stale_s=300.0,
        redis_client=store,  # type: ignore[arg-type]
        key_prefix="test:admission:",
        clock=lambda: now[0],
    )

    assert (
        gate.refusal(address="C0EXAMPLE1", adapter="default", callers=["U0EXAMPLE1"])
        is DropReason.CALLER_NOT_ALLOWED
    )
    assert len(client.calls) == 1
    assert store.pipelines == 1
    assert len(store.mgets) == 1
    assert len(store.mgets[0]) == 3

    # Warm L1 hit for a restricted caller skips Valkey cache lookups entirely.
    store.gets.clear()
    store.mgets.clear()
    assert (
        gate.refusal(address="C0EXAMPLE1", adapter="default", callers=["U0EXAMPLE1"])
        is DropReason.CALLER_NOT_ALLOWED
    )
    assert len(client.calls) == 1
    assert store.mgets == []
    assert all(key == IDENTITY_FENCE_KEY for key in store.gets)

    # A restarted process with empty L1 resolves from Valkey in one batched MGET.
    restarted = AdmissionGate(
        client,
        ttl_s=30.0,
        stale_s=300.0,
        redis_client=store,  # type: ignore[arg-type]
        key_prefix="test:admission:",
        clock=lambda: now[0],
    )
    store.gets.clear()
    store.mgets.clear()
    assert (
        restarted.refusal(address="C0EXAMPLE1", adapter="default", callers=["U0EXAMPLE1"])
        is DropReason.CALLER_NOT_ALLOWED
    )
    assert len(client.calls) == 1
    assert len(store.mgets) == 1
    assert len(store.mgets[0]) == 3
    assert all(key == IDENTITY_FENCE_KEY for key in store.gets)

    # An unrestricted install hit in L1 avoids Valkey cache lookups on new channels too.
    open_store = _CountingValkey()
    open_client = _StubAdmissionClient(
        AdmissionAnswer(allowed=True, restricted=False, install_restricted=False)
    )
    open_gate = AdmissionGate(
        open_client,
        ttl_s=30.0,
        stale_s=300.0,
        redis_client=open_store,  # type: ignore[arg-type]
        key_prefix="test:open:",
        clock=lambda: now[0],
    )
    assert (
        open_gate.refusal(address="C0EXAMPLE1", adapter="default", callers=["U0EXAMPLE1"]) is None
    )
    open_store.gets.clear()
    open_store.mgets.clear()
    assert (
        open_gate.refusal(address="C0EXAMPLE2", adapter="default", callers=["U0EXAMPLE2"]) is None
    )
    assert len(open_client.calls) == 1
    assert open_store.mgets == []
    assert all(key == IDENTITY_FENCE_KEY for key in open_store.gets)


def test_pooled_slack_file_client_reuses_client_and_refuses_redirects() -> None:
    seen_hosts: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen_hosts.append(request.url.host)
        if request.url.path.endswith("/files.info"):
            file_id = request.url.params["file"]
            return httpx.Response(
                200,
                json={
                    "ok": True,
                    "file": {
                        "url_private_download": f"https://files.slack.com/files-pri/T0EXAMPLE1-{file_id}/doc.txt"
                    },
                },
            )
        if "F0REDIRECT" in request.url.path:
            return httpx.Response(
                302,
                headers={"Location": "https://attacker.example.com/steal"},
            )
        return httpx.Response(200, headers={"content-type": "text/plain"}, content=b"file-bytes")

    # Even when the caller passes a client with follow_redirects=True, the pooled
    # file transport must refuse redirects per-request and keep the client open.
    client = httpx.Client(transport=httpx.MockTransport(handler), follow_redirects=True)
    try:
        files = SlackFileClient(token="provider-only-token", client=client)
        assert b"".join(files.fetch("F0EXAMPLE1")) == b"file-bytes"
        assert not client.is_closed
        assert b"".join(files.fetch("F0EXAMPLE2")) == b"file-bytes"
        assert not client.is_closed
        with pytest.raises(SlackFileError) as exc_info:
            files.fetch("F0REDIRECT")
        assert exc_info.value.status == 302
        assert not client.is_closed
        assert seen_hosts == [
            "slack.com",
            "files.slack.com",
            "slack.com",
            "files.slack.com",
            "slack.com",
            "files.slack.com",
        ]
    finally:
        client.close()
    assert client.is_closed
