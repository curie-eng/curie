"""Socket Mode refresh connection ownership and leak regression tests.

Drives ``SocketModeConnection`` and slack_sdk's real builtin ``SocketModeClient``
and ``Connection`` against a loopback RFC 6455 WebSocket server. No real Slack
endpoints are contacted.
"""

from __future__ import annotations

import base64
import hashlib
import inspect
import json
import logging
import socket
import struct
import threading
import time
from collections.abc import Iterator
from contextlib import contextmanager
from typing import Any

import pytest
from curie_channel_gateway.slack.app import SocketModeConnection
from slack_bolt import App
from slack_bolt.authorization import AuthorizeResult
from slack_sdk.socket_mode.builtin import client as sdk_client
from slack_sdk.socket_mode.interval_runner import IntervalRunner

_WS_GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"
_ONE_RELEASE_PHRASE = "exactly one Curie release may connect to a given Slack app"


def _authorize(**_kwargs: Any) -> AuthorizeResult:
    return AuthorizeResult(
        enterprise_id=None,
        team_id="T1",
        bot_token="xoxb-test",
        bot_id="B1",
        bot_user_id="U0BOT",
    )


def _app() -> App:
    return App(
        signing_secret="unused-in-socket-mode",
        authorize=_authorize,
        token_verification_enabled=False,
    )


def _encode_server_frame(opcode: int, payload: bytes) -> bytes:
    """Encode an unmasked RFC 6455 server-to-client frame."""
    header = bytes([0x80 | opcode])
    length = len(payload)
    if length <= 125:
        header += bytes([length])
    elif length <= 0xFFFF:
        header += struct.pack("!BH", 126, length)
    else:
        header += struct.pack("!BQ", 127, length)
    return header + payload


def _read_exact(conn: socket.socket, count: int) -> bytes:
    buf = bytearray()
    while len(buf) < count:
        chunk = conn.recv(count - len(buf))
        if not chunk:
            return b""
        buf.extend(chunk)
    return bytes(buf)


def _read_client_frame(conn: socket.socket) -> tuple[int, bytes] | None:
    """Read one masked client-to-server WebSocket frame; None on EOF."""
    first_two = _read_exact(conn, 2)
    if len(first_two) < 2:
        return None
    b1, b2 = first_two[0], first_two[1]
    opcode = b1 & 0x0F
    masked = (b2 & 0x80) != 0
    length = b2 & 0x7F
    if length == 126:
        raw_len = _read_exact(conn, 2)
        if len(raw_len) < 2:
            return None
        (length,) = struct.unpack("!H", raw_len)
    elif length == 127:
        raw_len = _read_exact(conn, 8)
        if len(raw_len) < 8:
            return None
        (length,) = struct.unpack("!Q", raw_len)
    mask_key = _read_exact(conn, 4) if masked else b""
    if masked and len(mask_key) < 4:
        return None
    payload = _read_exact(conn, length) if length else b""
    if len(payload) < length:
        return None
    if masked:
        payload = bytes(byte ^ mask_key[i % 4] for i, byte in enumerate(payload))
    return opcode, payload


class _ServerConnection:
    """One accepted WebSocket connection tracked by ``_FakeSocketModeServer``."""

    def __init__(self, conn_id: int, sock: socket.socket) -> None:
        self.conn_id = conn_id
        self.sock = sock
        self._send_lock = threading.Lock()
        self.closed = threading.Event()

    def send_frame(self, opcode: int, payload: bytes) -> None:
        with self._send_lock:
            self.sock.sendall(_encode_server_frame(opcode, payload))

    def send_json(self, body: dict[str, Any]) -> None:
        self.send_frame(0x1, json.dumps(body).encode("utf-8"))

    def close(self) -> None:
        self.closed.set()
        try:
            self.sock.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass
        try:
            self.sock.close()
        except OSError:
            pass


class _FakeSocketModeServer:
    """Loopback RFC 6455 Socket Mode server tracking exact live TCP connections.

    Each accepted connection completes the WebSocket handshake, sends a
    ``hello`` frame carrying the server's current open connection count, answers
    client PINGs with PONGs, and stays counted until the client closes the TCP
    connection or the server shuts down.
    """

    def __init__(self) -> None:
        self._listen_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._listen_sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._listen_sock.bind(("127.0.0.1", 0))
        self._listen_sock.listen(16)
        self._listen_sock.settimeout(0.2)
        self.port: int = self._listen_sock.getsockname()[1]
        self._stop = threading.Event()
        self._cond = threading.Condition()
        self._open: dict[int, _ServerConnection] = {}
        self._accepted_total = 0
        self._handshake_gate_target: int | None = None
        self._handshake_entered = threading.Event()
        self._handshake_release = threading.Event()
        self._handshake_release.set()
        self._threads: list[threading.Thread] = []
        self._accept_thread = threading.Thread(
            target=self._accept_loop, name="fake-slack-ws-accept", daemon=True
        )
        self._accept_thread.start()

    @property
    def url(self) -> str:
        return f"ws://127.0.0.1:{self.port}/link?ticket={self._accepted_total + 1}"

    @property
    def open_count(self) -> int:
        with self._cond:
            return len(self._open)

    @property
    def accepted_total(self) -> int:
        with self._cond:
            return self._accepted_total

    def open_connections(self) -> list[_ServerConnection]:
        with self._cond:
            return [self._open[cid] for cid in sorted(self._open)]

    def pause_handshake(self, connection_number: int) -> tuple[threading.Event, threading.Event]:
        """Pause the Nth (1-based) incoming handshake before sending 101."""
        with self._cond:
            self._handshake_gate_target = connection_number
            self._handshake_entered = threading.Event()
            self._handshake_release = threading.Event()
            return self._handshake_entered, self._handshake_release

    def wait_for(
        self, predicate: Any, *, timeout: float = 5.0, description: str = "condition"
    ) -> None:
        deadline = time.monotonic() + timeout
        with self._cond:
            while not predicate():
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise AssertionError(
                        f"timed out waiting for {description}: "
                        f"open_count={len(self._open)}, accepted_total={self._accepted_total}"
                    )
                self._cond.wait(timeout=min(remaining, 0.1))

    def _accept_loop(self) -> None:
        while not self._stop.is_set():
            try:
                raw_sock, _addr = self._listen_sock.accept()
            except TimeoutError:
                continue
            except OSError:
                break
            raw_sock.settimeout(0.2)
            with self._cond:
                self._accepted_total += 1
                conn_id = self._accepted_total
            thread = threading.Thread(
                target=self._serve_connection,
                args=(conn_id, raw_sock),
                name=f"fake-slack-ws-conn-{conn_id}",
                daemon=True,
            )
            self._threads.append(thread)
            thread.start()

    def _serve_connection(self, conn_id: int, raw_sock: socket.socket) -> None:
        server_conn = _ServerConnection(conn_id, raw_sock)
        try:
            # Read HTTP upgrade request until blank line.
            header_buf = bytearray()
            while b"\r\n\r\n" not in header_buf and not self._stop.is_set():
                try:
                    chunk = raw_sock.recv(1024)
                except TimeoutError:
                    continue
                if not chunk:
                    return
                header_buf.extend(chunk)
            if self._stop.is_set():
                return

            ws_key = ""
            for line in header_buf.decode("utf-8", errors="replace").split("\r\n"):
                if line.lower().startswith("sec-websocket-key:"):
                    ws_key = line.split(":", 1)[1].strip()
                    break

            with self._cond:
                should_gate = self._handshake_gate_target == conn_id
                entered = self._handshake_entered
                release = self._handshake_release
            if should_gate:
                entered.set()
                release.wait(5.0)
                if self._stop.is_set():
                    return

            accept = base64.b64encode(
                hashlib.sha1((ws_key + _WS_GUID).encode("utf-8")).digest()
            ).decode("ascii")
            response = (
                "HTTP/1.1 101 Switching Protocols\r\n"
                "Upgrade: websocket\r\n"
                "Connection: Upgrade\r\n"
                f"Sec-WebSocket-Accept: {accept}\r\n"
                "\r\n"
            )
            raw_sock.sendall(response.encode("utf-8"))

            with self._cond:
                self._open[conn_id] = server_conn
                current_open = len(self._open)
                self._cond.notify_all()

            server_conn.send_json({"type": "hello", "num_connections": current_open})

            while not self._stop.is_set():
                try:
                    frame = _read_client_frame(raw_sock)
                except TimeoutError:
                    continue
                except OSError:
                    break
                if frame is None:
                    break
                opcode, payload = frame
                if opcode == 0x9:  # PING
                    server_conn.send_frame(0xA, payload)
                elif opcode == 0x8:  # CLOSE
                    break
        except OSError:
            pass
        finally:
            server_conn.close()
            with self._cond:
                self._open.pop(conn_id, None)
                self._cond.notify_all()

    def close(self) -> None:
        self._stop.set()
        self._handshake_release.set()
        try:
            self._listen_sock.close()
        except OSError:
            pass
        for conn in self.open_connections():
            conn.close()
        self._accept_thread.join(timeout=2.0)
        for thread in self._threads:
            thread.join(timeout=2.0)


@contextmanager
def _fake_slack_server(
    monkeypatch: pytest.MonkeyPatch,
) -> Iterator[_FakeSocketModeServer]:
    server = _FakeSocketModeServer()
    real_connection = sdk_client.Connection  # type: ignore[attr-defined]

    class _FastReceiveTimeoutConnection(real_connection):  # type: ignore[misc,valid-type]
        def connect(self) -> None:
            super().connect()
            if self.sock is not None:
                self.sock.settimeout(0.1)

    monkeypatch.setattr(sdk_client, "Connection", _FastReceiveTimeoutConnection)
    monkeypatch.setattr(
        sdk_client.SocketModeClient,
        "issue_new_wss_url",
        lambda _self: server.url,
    )
    try:
        yield server
    finally:
        server.close()


def _warning_messages(caplog: pytest.LogCaptureFixture) -> list[str]:
    return [record.getMessage() for record in caplog.records if record.levelno >= logging.WARNING]


def _drive_refresh(server: _FakeSocketModeServer, client: Any) -> None:
    """Send a Slack refresh_requested disconnect on the active server socket
    and wait for the client to complete the replacement."""
    before_total = server.accepted_total
    previous_session = client.current_session
    active = server.open_connections()
    assert active, "no open server connection to deliver disconnect frame"
    active[-1].send_json({"type": "disconnect", "reason": "refresh_requested"})
    server.wait_for(
        lambda: (
            server.accepted_total >= before_total + 1
            and client.current_session is not previous_session
            and client.is_connected()
        ),
        description="refresh replacement connection",
    )


def test_concurrent_refresh_and_reconnect_leaves_one_open_connection_across_n_refreshes(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A reconnect racing an in-flight refresh must not orphan a socket, and N
    subsequent refreshes must keep exactly one live connection open."""
    monkeypatch.setenv("CURIE_RELEASE_IDENTITY", "acme-release")
    logger = logging.getLogger("test-socket-refresh-race")
    with _fake_slack_server(monkeypatch) as server:
        conn = SocketModeConnection(_app(), "xapp-test", logger=logger)
        client = conn._handler.client
        try:
            with caplog.at_level(logging.WARNING, logger=logger.name):
                conn._handler.connect()  # type: ignore[no-untyped-call]
                server.wait_for(lambda: server.open_count == 1, description="initial connect")

                # Pause handshake #2 so a racing connect arrives while refresh #1
                # is still establishing its replacement socket.
                entered, release = server.pause_handshake(2)
                race_errors: list[BaseException] = []

                def _trigger_concurrent_connect() -> None:
                    try:
                        client.connect()
                    except BaseException as exc:  # noqa: BLE001 - assert no error in thread
                        race_errors.append(exc)

                server.open_connections()[0].send_json(
                    {"type": "disconnect", "reason": "refresh_requested"}
                )
                assert entered.wait(5.0), "refresh did not reach handshake #2"

                racer = threading.Thread(
                    target=_trigger_concurrent_connect, name="racing-connect", daemon=True
                )
                racer.start()
                # Release handshake #2 once the racing trigger is running.
                release.set()
                racer.join(timeout=5.0)
                assert not racer.is_alive(), "racing connect thread did not finish"
                assert race_errors == []

                server.wait_for(
                    lambda: server.open_count == 1,
                    timeout=3.0,
                    description="single open connection after racing refresh",
                )

                # Drive N subsequent refreshes and confirm open connections stay 1
                # with no duplicate-client warning.
                for _ in range(5):
                    _drive_refresh(server, client)
                    server.wait_for(
                        lambda: server.open_count == 1,
                        timeout=3.0,
                        description="single open connection after sequential refresh",
                    )

            assert server.open_count == 1
            assert not any(_ONE_RELEASE_PHRASE in msg for msg in _warning_messages(caplog))
        finally:
            conn.close()


def test_force_refresh_does_not_bypass_lock_when_reconnect_exceeds_sdk_timeout(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A forced refresh arriving while another reconnect holds the lock past the
    SDK's 5s timeout must serialize and deduplicate instead of opening a second
    concurrent connection."""
    logger = logging.getLogger("test-socket-force-lock")
    with _fake_slack_server(monkeypatch) as server:
        conn = SocketModeConnection(_app(), "xapp-test", logger=logger)
        client = conn._handler.client

        # Shrink the SDK lock's acquire timeout so the test triggers the exact
        # BaseSocketModeClient.connect_to_new_endpoint(force=True) timeout path
        # without sleeping 5 seconds, and signal deterministically once t2
        # enters the lock after reading current_session.
        real_lock = client.connect_operation_lock
        t2_waiting = threading.Event()
        second_thread_id: list[int | None] = [None]

        class _ShortTimeoutLock:
            def acquire(self, blocking: bool = True, timeout: float = -1) -> bool:
                bounded = min(timeout, 0.02) if timeout > 0 else timeout
                acquired = real_lock.acquire(blocking=blocking, timeout=bounded)
                if not acquired and threading.get_ident() == second_thread_id[0]:
                    t2_waiting.set()
                return acquired

            def release(self) -> None:
                real_lock.release()

            def __enter__(self) -> bool:
                return real_lock.acquire()

            def __exit__(self, *args: object) -> None:
                real_lock.release()

        client.connect_operation_lock = _ShortTimeoutLock()  # type: ignore[assignment]

        real_connect_lock: Any = getattr(conn, "_connect_lock", None)
        if real_connect_lock is not None:
            connect_lock = real_connect_lock

            class _SignalingConnectLock:
                def __enter__(self) -> bool:
                    if threading.get_ident() == second_thread_id[0]:
                        t2_waiting.set()
                    return bool(connect_lock.acquire())

                def __exit__(self, *args: object) -> None:
                    connect_lock.release()

            conn._connect_lock = _SignalingConnectLock()  # type: ignore[assignment]
        try:
            conn._handler.connect()  # type: ignore[no-untyped-call]
            server.wait_for(lambda: server.open_count == 1, description="initial connect")

            entered, release = server.pause_handshake(2)
            errors: list[BaseException] = []

            def _first_reconnect() -> None:
                try:
                    client.connect_to_new_endpoint(force=True)
                except BaseException as exc:  # noqa: BLE001
                    errors.append(exc)

            def _second_forced_refresh() -> None:
                second_thread_id[0] = threading.get_ident()
                try:
                    client.connect_to_new_endpoint(force=True)
                except BaseException as exc:  # noqa: BLE001
                    errors.append(exc)

            t1 = threading.Thread(target=_first_reconnect, daemon=True)
            t1.start()
            assert entered.wait(5.0), "first reconnect did not reach handshake #2"

            t2 = threading.Thread(target=_second_forced_refresh, daemon=True)
            t2.start()

            assert t2_waiting.wait(5.0), "second forced refresh did not reach the connect lock"
            release.set()
            t1.join(timeout=5.0)
            t2.join(timeout=5.0)
            assert not t1.is_alive()
            assert not t2.is_alive()
            assert errors == []

            server.wait_for(
                lambda: server.open_count == 1,
                timeout=3.0,
                description="single open connection after concurrent forced refreshes",
            )
            # Concurrent refresh for the same session was deduplicated: only 2
            # connections total (initial + 1 replacement), never 3.
            assert server.accepted_total == 2
        finally:
            conn.close()


def test_superseded_connection_force_closed_when_close_raises(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """When a superseded connection's close handshake fails, it is still
    force-closed, a warning is logged, and the replacement is adopted."""
    logger = logging.getLogger("test-socket-close-error")
    with _fake_slack_server(monkeypatch) as server:
        conn = SocketModeConnection(_app(), "xapp-test", logger=logger)
        client = conn._handler.client
        try:
            with caplog.at_level(logging.WARNING, logger=logger.name):
                conn._handler.connect()  # type: ignore[no-untyped-call]
                server.wait_for(lambda: server.open_count == 1, description="initial connect")

                old_session = client.current_session
                assert old_session is not None

                def _failing_close() -> None:
                    raise OSError("close handshake failed")

                monkeypatch.setattr(old_session, "close", _failing_close)

                _drive_refresh(server, client)
                server.wait_for(
                    lambda: server.open_count == 1,
                    timeout=3.0,
                    description="superseded connection force-closed after close error",
                )

            assert client.current_session is not old_session
            assert not old_session.is_active()
            assert client.is_connected()
            warnings = _warning_messages(caplog)
            assert any("force-closed" in msg for msg in warnings), warnings
        finally:
            conn.close()


def test_superseded_connection_force_closed_when_close_times_out(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """When a superseded connection's close handshake hangs past its deadline,
    the underlying socket is force-closed and a warning is logged."""
    logger = logging.getLogger("test-socket-close-timeout")
    with _fake_slack_server(monkeypatch) as server:
        conn = SocketModeConnection(
            _app(),
            "xapp-test",
            logger=logger,
            superseded_close_timeout_s=0.05,
        )
        client = conn._handler.client
        unblock_close = threading.Event()
        try:
            with caplog.at_level(logging.WARNING, logger=logger.name):
                conn._handler.connect()  # type: ignore[no-untyped-call]
                server.wait_for(lambda: server.open_count == 1, description="initial connect")

                old_session = client.current_session
                assert old_session is not None

                def _hanging_close() -> None:
                    unblock_close.wait(5.0)

                monkeypatch.setattr(old_session, "close", _hanging_close)

                _drive_refresh(server, client)
                server.wait_for(
                    lambda: server.open_count == 1,
                    timeout=3.0,
                    description="superseded connection force-closed after close timeout",
                )

            assert client.current_session is not old_session
            assert not old_session.is_active()
            assert client.is_connected()
            warnings = _warning_messages(caplog)
            assert any("force-closed" in msg for msg in warnings), warnings
        finally:
            unblock_close.set()
            conn.close()


def test_concurrent_disconnect_race_adopts_replacement_without_leak(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """When another thread closes the old session concurrently (the slack_sdk
    Connection.disconnect AttributeError race), refresh still adopts the
    replacement and leaves one live connection without false warnings."""
    logger = logging.getLogger("test-socket-disconnect-race")
    with _fake_slack_server(monkeypatch) as server:
        conn = SocketModeConnection(_app(), "xapp-test", logger=logger)
        client = conn._handler.client
        try:
            with caplog.at_level(logging.WARNING, logger=logger.name):
                conn._handler.connect()  # type: ignore[no-untyped-call]
                server.wait_for(lambda: server.open_count == 1, description="initial connect")

                old_session = client.current_session
                assert old_session is not None
                real_close = old_session.close

                def _raced_close() -> None:
                    # Simulate another thread closing the socket between the
                    # unlocked ``if self.sock is not None`` check and the
                    # ``self.sock.close()`` call inside slack_sdk's disconnect.
                    real_close()
                    raise AttributeError("'NoneType' object has no attribute 'close'")

                monkeypatch.setattr(old_session, "close", _raced_close)

                _drive_refresh(server, client)
                server.wait_for(
                    lambda: server.open_count == 1,
                    timeout=3.0,
                    description="single open connection after raced disconnect",
                )

            assert client.current_session is not old_session
            assert not old_session.is_active()
            assert client.is_connected()
            assert _warning_messages(caplog) == []
        finally:
            conn.close()


def test_slack_sdk_connection_and_interval_runner_coupling(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fail loudly if a slack_sdk upgrade changes Connection.__init__ keywords
    or stops IntervalRunner._run from re-reading self.target on each loop."""
    real_connection = sdk_client.Connection  # type: ignore[attr-defined]
    sdk_params = set(inspect.signature(real_connection.__init__).parameters) - {"self"}
    deliberately_defaulted = {"receive_timeout", "connection_type_name"}
    assert deliberately_defaulted <= sdk_params

    forwarded_kwargs: list[set[str]] = []

    class _CapturingConnection:
        def __init__(self, **kwargs: Any) -> None:
            forwarded_kwargs.append(set(kwargs))
            self.session_id = "captured"
            self._open = False

        def connect(self) -> None:
            self._open = True

        def is_active(self) -> bool:
            return self._open

        def close(self) -> None:
            self._open = False

        def check_state(self) -> None:
            return None

        def run_until_completion(self, state: Any) -> None:
            while self._open and not state.terminated:
                state.terminated = True

    monkeypatch.setattr(sdk_client, "Connection", _CapturingConnection)
    monkeypatch.setattr(
        sdk_client.SocketModeClient,
        "issue_new_wss_url",
        lambda _self: "ws://127.0.0.1:1/link",
    )

    conn = SocketModeConnection(_app(), "xapp-test")
    client = conn._handler.client
    try:
        assert client.current_session_runner.target is not client._run_current_session
        assert client.current_session_runner.target.__name__ == "run_current_session"

        conn._handler.connect()  # type: ignore[no-untyped-call]
        assert len(forwarded_kwargs) == 1
        assert forwarded_kwargs[0] == sdk_params - deliberately_defaulted
    finally:
        conn.close()

    first_ran = threading.Event()
    second_ran = threading.Event()

    def _first() -> None:
        first_ran.set()

    def _second() -> None:
        second_ran.set()

    runner = IntervalRunner(_first, interval_seconds=0.01).start()
    try:
        assert first_ran.wait(5.0), "IntervalRunner did not invoke its initial target"
        runner.target = _second
        assert second_ran.wait(5.0), "IntervalRunner._run did not re-read self.target"
    finally:
        runner.shutdown()  # type: ignore[no-untyped-call]
