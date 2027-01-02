"""Unit tests for shell-supervisor async upload offloading and readiness backoff."""

from __future__ import annotations

import asyncio
import dataclasses
import sys
import threading
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast

import aiohttp
import pytest
from aiohttp import web
from curie_shell_supervisor import server as server_mod
from curie_shell_supervisor.config import SupervisorConfig
from curie_shell_supervisor.protocol import HEALTH_PATH, claim_path
from curie_shell_supervisor.server import Lease, Supervisor, _UploadFile
from curie_test_support.static_shell import CONTROL_TOKEN, claim_archive, free_port

BEARER = "bearer-" + "e" * 40


def _config(tmp_path: Path, *, ready_poll_s: float = 0.2) -> SupervisorConfig:
    scratch = tmp_path / "scratch"
    scratch.mkdir(exist_ok=True)
    base = SupervisorConfig.from_env(
        {
            "CURIE_SUPERVISOR_SLOT": "slot-perf",
            "CURIE_SUPERVISOR_UNISOLATED_FOR_TESTS": "1",
            "CURIE_SUPERVISOR_CONTROL_TOKEN": CONTROL_TOKEN,
            "CURIE_SUPERVISOR_TLS_CERT_FILE": "unused.pem",
            "CURIE_SUPERVISOR_TLS_KEY_FILE": "unused.key",
            "CURIE_SUPERVISOR_STATE_ROOT": str(tmp_path / "state"),
            "CURIE_SUPERVISOR_CHILD_PORT": str(free_port()),
            "CURIE_SUPERVISOR_WORKSPACE_PATH": str(tmp_path / "links" / "workspace"),
            "CURIE_SUPERVISOR_ATTACHMENTS_PATH": str(tmp_path / "links" / "attachments"),
            "CURIE_SUPERVISOR_SCRUB_PATHS": str(scratch),
            "CURIE_SUPERVISOR_RUNNER_COMMAND": (
                f"{sys.executable} -m curie_test_support.fake_shell_runner"
            ),
        }
    )
    return dataclasses.replace(base, ready_poll_s=ready_poll_s)


def test_handle_create_offloads_upload_writes_and_keeps_healthz_responsive(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Slow upload disk writes run off the event loop so /healthz responds concurrently."""

    records = tmp_path / "records"
    records.mkdir()
    config = _config(tmp_path)
    write_entered = threading.Event()
    release_write = threading.Event()
    writer_threads: list[int] = []
    loop_thread = threading.get_ident()
    orig_write = _UploadFile.write_chunk

    def gated_write(self: _UploadFile, digest: Any, chunk: bytes) -> None:
        writer_threads.append(threading.get_ident())
        if not write_entered.is_set():
            write_entered.set()
            assert release_write.wait(5), "test never released gated upload write"
        orig_write(self, digest, chunk)

    monkeypatch.setattr(_UploadFile, "write_chunk", gated_write)

    body = claim_archive(
        "claim-upload",
        1,
        {"CURIE_RUNNER_TOKEN": BEARER, "FAKE_RECORD_DIR": str(records)},
        files={"bundle/payload.bin": b"x" * 128_000},
    )

    async def scenario() -> None:
        supervisor = Supervisor(config)
        runner = web.AppRunner(supervisor.app(), handler_cancellation=True)
        await runner.setup()
        port = free_port()
        await web.TCPSite(runner, "127.0.0.1", port).start()
        base = f"http://127.0.0.1:{port}"
        try:
            async with aiohttp.ClientSession() as client:
                upload_task = asyncio.create_task(
                    client.put(
                        base + claim_path("claim-upload", 1),
                        data=body,
                        headers={
                            "Authorization": f"Bearer {CONTROL_TOKEN}",
                            "Content-Type": "application/x-tar",
                            "Content-Length": str(len(body)),
                        },
                    )
                )
                assert await asyncio.to_thread(write_entered.wait, 5), "upload write never started"
                # While the upload write is blocked in its worker thread, the event loop
                # must still answer /healthz immediately.
                async with client.get(
                    base + HEALTH_PATH, timeout=aiohttp.ClientTimeout(total=2.0)
                ) as health:
                    assert health.status == 200
                    assert await health.json() == {"state": "idle"}
                release_write.set()
                async with await upload_task as resp:
                    assert resp.status == 201
            assert writer_threads
            assert all(tid != loop_thread for tid in writer_threads)
            status, _ = await supervisor.retire("claim-upload", 1, "retire")
            assert status == 200
        finally:
            release_write.set()
            await runner.cleanup()

    asyncio.run(scenario())


def test_handle_create_cleans_up_temp_archive_on_truncated_upload(tmp_path: Path) -> None:
    """A truncated upload returns 400 and leaves no leftover .upload-* file on disk."""

    config = _config(tmp_path)

    async def scenario() -> None:
        supervisor = Supervisor(config)
        runner = web.AppRunner(supervisor.app(), handler_cancellation=True)
        await runner.setup()
        port = free_port()
        await web.TCPSite(runner, "127.0.0.1", port).start()
        try:
            reader, writer = await asyncio.open_connection("127.0.0.1", port)
            request = (
                f"PUT {claim_path('claim-trunc', 1)} HTTP/1.1\r\n"
                f"Host: shell\r\n"
                f"Authorization: Bearer {CONTROL_TOKEN}\r\n"
                f"Content-Length: 1024\r\n\r\n"
                f"short-body"
            ).encode()
            writer.write(request)
            await writer.drain()
            writer.write_eof()
            await reader.read()
            writer.close()
            await writer.wait_closed()
            # Give aiohttp a tick to finish handler teardown.
            await asyncio.sleep(0)
            assert list(config.state_root.glob(".upload-*")) == []
        finally:
            await runner.cleanup()

    asyncio.run(scenario())


@pytest.mark.parametrize(
    ("ready_poll_s", "failures", "expected_delays"),
    [
        (0.2, 5, [0.025, 0.05, 0.1, 0.2, 0.2]),
        (0.01, 2, [0.01, 0.01]),
    ],
    ids=["default-cap-200ms", "small-cap-10ms"],
)
def test_await_ready_backs_off_from_initial_delay_to_configured_cap(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    ready_poll_s: float,
    failures: int,
    expected_delays: list[float],
) -> None:
    """_await_ready starts at 25ms, doubles each poll, and caps at ready_poll_s."""

    config = _config(tmp_path, ready_poll_s=ready_poll_s)
    supervisor = Supervisor(config)
    recorded_delays: list[float] = []

    async def fake_sleep(delay: float) -> None:
        recorded_delays.append(delay)

    monkeypatch.setattr(server_mod.asyncio, "sleep", fake_sleep)

    attempts = 0

    class _FakeResp:
        def __init__(self, status: int) -> None:
            self.status = status

        async def __aenter__(self) -> _FakeResp:
            return self

        async def __aexit__(self, *_exc: object) -> None:
            return None

    class _FakeHttp:
        def get(self, _url: str, **_kwargs: Any) -> _FakeResp:
            nonlocal attempts
            attempts += 1
            return _FakeResp(503 if attempts <= failures else 200)

    class _FakeChild:
        returncode: int | None = None

    supervisor._http = _FakeHttp()  # type: ignore[assignment]
    lease = Lease(
        claim="claim-ready",
        generation=1,
        digest="d",
        bearer=b"b",
        staged=None,  # type: ignore[arg-type]
        child=_FakeChild(),  # type: ignore[arg-type]
        started_at="2026-01-01T00:00:00+00:00",
    )

    asyncio.run(supervisor._await_ready(lease))
    assert lease.ready is True
    assert recorded_delays == expected_delays


@pytest.mark.parametrize(("padding", "settled"), [(0, True), (64 * 1024, False)])
def test_a_status_answer_in_two_parts_is_read_whole_up_to_the_limit(
    tmp_path: Path, padding: int, settled: bool
) -> None:
    """One read of the body returns what has arrived so far, and half an answer quarantines."""

    config = dataclasses.replace(_config(tmp_path), settle_timeout_s=0.5)
    body = b'{"turn_active": false, "history_durable": true}' + b" " * padding

    async def status(request: web.Request) -> web.StreamResponse:
        response = web.StreamResponse()
        await response.prepare(request)
        await response.write(body[:10])
        await asyncio.sleep(0.1)
        await response.write(body[10:])
        return response

    async def scenario() -> bool:
        app = web.Application()
        app.router.add_get("/v1/status", status)
        runner = web.AppRunner(app)
        await runner.setup()
        await web.TCPSite(runner, "127.0.0.1", config.child_port).start()
        supervisor = Supervisor(config)
        lease = Lease(
            claim="claim-status",
            generation=1,
            digest="",
            bearer=BEARER.encode(),
            staged=cast(Any, None),
            child=cast(Any, SimpleNamespace(returncode=None)),
            started_at="",
            ready=True,
        )
        try:
            async with aiohttp.ClientSession() as client:
                supervisor._http = client
                return await supervisor._settled(lease)
        finally:
            await runner.cleanup()

    assert asyncio.run(scenario()) is settled
