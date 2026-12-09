"""Construction of the runtime pieces: Valkey client, Web client, Bolt app, and
the Socket Mode connection the supervisor drives.

These are thin factories so the interesting logic (handlers, supervisor) stays
testable in isolation. ``build_app`` accepts an optional ``authorize`` callback:
in production the Bolt app authorizes with the real bot token; tests pass a stub
authorize to keep the dispatch path offline.
"""

import json
import logging
import socket
import threading
import time
from collections import deque
from collections.abc import Callable, Mapping
from typing import Any

import redis
from curie_telemetry import record_metric
from slack_bolt import App
from slack_bolt.adapter.socket_mode import SocketModeHandler
from slack_sdk.socket_mode.builtin import client as sdk_builtin_client
from slack_sdk.socket_mode.builtin.client import SocketModeClient
from slack_sdk.socket_mode.builtin.connection import ConnectionState
from slack_sdk.web import WebClient

from curie_channel_gateway.slack.admission import AdmissionGate

from .config import DispatcherConfig, release_identity
from .handlers import Clock, register_handlers
from .http_receiver import HttpReceiverRuntime
from .identities import SlackIdentityCredentials, default_identity_credentials
from .identity import IdentityResolver
from .socket_presence import SocketPresence
from .supervisor import Connection

# The Socket Mode frame types ``curie.slack.socket.envelopes`` names; any
# other type, and a frame that is not a JSON object, counts as ``other``.
_ENVELOPE_TYPES = frozenset({"hello", "disconnect", "events_api", "interactive", "slash_commands"})

# In Socket Mode the signing secret is never used to verify requests (they arrive
# over the authenticated websocket, not HTTP), but Bolt's App still wants one at
# construction. A placeholder is therefore harmless.
_SOCKET_MODE_SIGNING_PLACEHOLDER = "unused-in-socket-mode"

# How long any one phase of a Slack Web API call may take (#1077). slack_sdk
# defaults this to 30 seconds (measured on slack_sdk 3.43.0,
# ``slack_sdk.web.base_client.BaseClient.__init__``), an order of magnitude past
# Slack's three second interaction deadline, so a single slow call could hold one
# of Bolt's five shared listener-executor workers for most of a minute.
#
# What two seconds buys is that bounded hold, and nothing stronger. It is NOT a
# two second ceiling on a call: slack_sdk's default ``retry_handlers`` include a
# ``ConnectionErrorRetryHandler(max_retry_count=1)``, and urllib raises a
# connect/send-phase timeout as a ``URLError``, which that handler retries once
# after a jittered backoff. The worst case for such a call is therefore about
# 2 + 0.5 + 2 = 4.5s, past the three second deadline. (A read-phase timeout
# surfaces as ``TimeoutError``, which the handler does not match, so that phase
# is not retried.) Do not read this constant as making a Web API call safe to put
# back on a pre-ack path -- nothing on the ack path may call Slack at all.
_SLACK_API_TIMEOUT_SECONDS = 2


def build_web_client(
    config: DispatcherConfig, identity: SlackIdentityCredentials | None = None
) -> WebClient:
    """One identity's own Web API client, authenticated with its bot token.

    ``default``, from the ``SLACK_*`` settings, when no identity is given.
    """
    credentials = identity if identity is not None else default_identity_credentials(config)
    return WebClient(token=credentials.bot_token, timeout=_SLACK_API_TIMEOUT_SECONDS)


def build_app(
    config: DispatcherConfig,
    *,
    web_client: WebClient,
    redis_client: redis.Redis,
    identity: SlackIdentityCredentials | None = None,
    clock: Clock | None = None,
    authorize: Callable[..., Any] | None = None,
    logger: logging.Logger | None = None,
    resolver: Any | None = None,
    identity_bots: Mapping[str, str] | None = None,
    admission: AdmissionGate | None = None,
    identity_client: IdentityResolver | None = None,
    http_receiver: HttpReceiverRuntime | None = None,
) -> App:
    """Build one identity's Bolt App with the dispatcher's handlers registered.

    ``identity`` is ``default`` when omitted, built from the ``SLACK_*``
    settings exactly as a stock install always built it. Its name is what every
    turn this app mints carries (ADR-0168 decision 2). ``identity_bots`` is
    every identity's bot id and bot user id (ADR-0168 decision 6); None admits
    no sibling.

    ``admission`` is the caller-list gate (ADR 0175). ``run`` passes one gate
    shared by every identity; None builds one for this app from config.

    ``identity_client`` is the log-only principal lookup (#2910); None builds
    the production one from config in ``register_handlers``.
    """
    credentials = identity if identity is not None else default_identity_credentials(config)
    # @spec HTTP-INVOCATION-EXECUTION-19: qualify the actual configured connection.
    if http_receiver is not None:
        if type(http_receiver) is not HttpReceiverRuntime:
            raise ValueError("invalid_http_receiver_runtime")
        http_receiver.validate_connection(credentials.name, web_client)
    signing = credentials.signing_secret or _SOCKET_MODE_SIGNING_PLACEHOLDER
    app_kwargs: dict[str, Any] = {}
    app_kwargs["signing_secret"] = signing
    if authorize is not None:
        app_kwargs["authorize"] = authorize
    else:
        app_kwargs["token"] = credentials.bot_token
        # Defer token validation to connect time: a bare token otherwise makes
        # Bolt call auth.test eagerly at construction, which would require network
        # to build the app and fail startup on a transient Slack blip. Socket Mode
        # connects via the app token and the supervisor owns reconnect, so the
        # connection is the source of truth for token validity.
        app_kwargs["token_verification_enabled"] = False

    app = App(process_before_response=False, **app_kwargs)
    register_kwargs: dict[str, Any] = {
        "web_client": web_client,
        "redis_client": redis_client,
        "config": config,
        "logger": logger,
        "slack_identity": credentials.name,
    }
    if clock is not None:
        register_kwargs["clock"] = clock
    if resolver is not None:
        # The approvals API client (#246), injectable so tests keep the
        # click-to-resolve path offline.
        register_kwargs["resolver"] = resolver
    if identity_bots is not None:
        register_kwargs["identity_bots"] = identity_bots
    if admission is not None:
        register_kwargs["admission"] = admission
    if identity_client is not None:
        register_kwargs["identity_client"] = identity_client
    if http_receiver is not None:
        register_kwargs["http_receiver"] = http_receiver
    register_handlers(app, **register_kwargs)
    return app


# How long closing a connection waits for the builtin client's session runner
# to finish its current pass. A pass is bounded by the socket's receive timeout
# (slack_sdk's builtin ``Connection`` defaults it to 3 seconds) or a 0.2 second
# idle sleep; past this, the daemon thread is left rather than hanging shutdown.
_SESSION_RUNNER_JOIN_S = 5.0
_SUPERSEDED_CLOSE_TIMEOUT_S = 5.0
_SESSION_FAILURE_LIMIT = 3
_SESSION_FAILURE_WINDOW_S = 300


def _force_close_session(session: Any) -> None:
    """Tear down a superseded websocket session when graceful close failed or timed out."""
    sock = getattr(session, "sock", None)
    if sock is not None:
        shutdown = getattr(sock, "shutdown", None)
        if callable(shutdown):
            try:
                shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
        try:
            sock.close()
        except Exception:  # noqa: BLE001 - best-effort forced socket teardown
            pass
        try:
            session.sock = None
        except Exception:  # noqa: BLE001 - best-effort attribute clear
            pass
    is_active = getattr(session, "is_active", None)
    if callable(is_active) and is_active():
        force_close = getattr(session, "force_close", None)
        if callable(force_close):
            try:
                force_close()
            except Exception:  # noqa: BLE001 - best-effort forced transport teardown
                pass
    if callable(is_active) and is_active():
        disconnect = getattr(session, "disconnect", None)
        if callable(disconnect):
            try:
                disconnect()
            except Exception:  # noqa: BLE001 - best-effort fallback teardown
                pass


def _stop_session_runner(client: Any) -> None:
    """Stop the session runner thread the builtin Socket Mode client leaves up.

    Observed on slack_sdk 3.44.1, probing a ``SocketModeHandler`` built over a
    token-verification-free Bolt ``App``:

    - ``close()`` stops the app monitor, the message processor and the worker
      pool, but ``client.current_session_runner.is_alive()`` is still True
      afterwards, so each connection built leaves one thread behind.
    - With a session installed (a socketpair standing in for the websocket),
      ``close()`` then setting the runner's event and joining it for 3 s
      leaves it alive: the pass in ``run_until_completion`` loops while its
      session state is not terminated, sleeping while the socket is gone.
      Marking ``current_session_state.terminated`` first let the join finish
      in under a second.

    Every attribute is slack_sdk internals, so each is looked up guardedly.
    """
    state = getattr(client, "current_session_state", None)
    if state is not None:
        state.terminated = True
    runner = getattr(client, "current_session_runner", None)
    event = getattr(runner, "event", None)
    if isinstance(event, threading.Event):
        event.set()
    thread = getattr(runner, "thread", None)
    if isinstance(thread, threading.Thread) and thread.is_alive():
        thread.join(_SESSION_RUNNER_JOIN_S)


class SocketSessionsFailing(RuntimeError):
    """Repeated SDK session replacements require a fresh supervised connection."""


class SocketModeConnection(Connection):
    """Adapts Bolt's SocketModeHandler to the supervisor's Connection protocol.

    ``run`` connects and then blocks on an internal event; the builtin client
    reconnects transient websocket drops itself. Repeated replacements raise
    ``SocketSessionsFailing`` so the supervisor builds a fresh connection with
    backoff. An initial ``connect`` failure propagates unchanged.

    ``slack_identity`` names the identity this connection serves when several
    run in one process (ADR-0168 decision 2). Without it, its log lines are
    unchanged.
    With a ``presence``, the connection reports its socket to the
    ``curie.slack.socket.identities`` gauge, and ``run``'s otherwise idle wait
    takes that gauge's samples.

    ``identity_name`` names the identity on its delivery signals (#4960) even
    when ``slack_identity`` is left off its log lines; it falls back to
    ``slack_identity``, then ``default``. Each frame Slack hands the client is
    counted on ``curie.slack.socket.envelopes`` as the SDK enqueues it, and the
    client logs to ``<logger>.slack_socket.<identity_name>``, so slack_sdk's
    INFO session lifecycle reaches the service logger's handlers.
    """

    def __init__(
        self,
        app: App,
        app_token: str,
        *,
        logger: logging.Logger | None = None,
        slack_identity: str | None = None,
        identity_name: str | None = None,
        presence: SocketPresence | None = None,
        clock: Callable[[], float] = time.monotonic,
        superseded_close_timeout_s: float = _SUPERSEDED_CLOSE_TIMEOUT_S,
    ) -> None:
        self._logger = logger or logging.getLogger(__name__)
        self._slack_identity = slack_identity
        self._identity_name = identity_name or slack_identity or "default"
        # Bolt otherwise hands the client its own ``slack_bolt.App`` logger,
        # which only the root WARNING backstop handles.
        self._handler = SocketModeHandler(
            app,
            app_token=app_token,
            logger=self._logger.getChild(f"slack_socket.{self._identity_name}"),
        )
        self._presence = presence
        self._clock = clock
        self._superseded_close_timeout_s = superseded_close_timeout_s
        self._closed = threading.Event()
        self._wakeup = threading.Event()
        self._connect_lock = threading.RLock()
        self._session_condition = threading.Condition()
        self._has_connected = False
        self._session_failures: deque[float] = deque()
        self._sessions_failing = False
        self._connects_in_flight = 0
        self._connect_finished_after_close = False
        # How many of this client's own sockets the current connection counts.
        self._own_sockets = 1
        self._hello_own_sockets: dict[int, int] = {}
        self._hello_own_sockets_lock = threading.Lock()
        self._track_own_sockets_for_hello()
        self._handler.client.message_listeners.append(self._on_socket_message)

    def _close_superseded_session(
        self,
        session: Any,
        state: Any,
        *,
        reason: str,
    ) -> None:
        """Close a superseded session with a bounded wait and force-close fallback."""
        if state is not None:
            state.terminated = True
        if session is None:
            return
        is_active = getattr(session, "is_active", None)
        session_active = callable(is_active) and bool(is_active())
        if not session_active and getattr(session, "sock", None) is None:
            return

        session_id = getattr(session, "session_id", "unknown")
        close_error: list[BaseException] = []

        def _graceful_close() -> None:
            try:
                session.close()
            except BaseException as exc:  # noqa: BLE001 - report close failure to caller
                close_error.append(exc)

        closer = threading.Thread(
            target=_graceful_close,
            name=f"socket-close-{self._identity_name}",
            daemon=True,
        )
        closer.start()
        closer.join(timeout=self._superseded_close_timeout_s)

        timed_out = closer.is_alive()
        error = close_error[0] if close_error else None
        still_active = (callable(is_active) and bool(is_active())) or getattr(
            session, "sock", None
        ) is not None

        if (
            not timed_out
            and error is not None
            and isinstance(error, AttributeError)
            and not still_active
        ):
            # slack_sdk's Connection.disconnect checks self.sock outside its
            # locks and can raise AttributeError if another thread closed the
            # same socket concurrently. The socket is already gone.
            return

        if not timed_out and error is None and not still_active:
            return

        _force_close_session(session)
        if timed_out:
            closer.join(timeout=0.5)
            detail = f"close timed out after {self._superseded_close_timeout_s:.2f}s"
        elif error is not None:
            detail = f"close raised {type(error).__name__}: {error}"
        else:
            detail = "connection remained active after close"

        self._logger.warning(
            "socket mode superseded connection force-closed identity=%s slack_identity=%s "
            "session_id=%s reason=%s detail=%s",
            release_identity(),
            self._identity_name,
            session_id,
            reason,
            detail,
        )

    def _connect_builtin_client(self, client: SocketModeClient) -> None:
        """Open a replacement session and close the superseded one atomically.

        Replaces slack_sdk's ``SocketModeClient.connect`` body so:
        1. Concurrent refreshes and reconnects serialize on ``self._connect_lock``.
        2. Any superseded session is closed (or force-closed on error/timeout)
           before adopting the replacement, so a close failure cannot orphan
           either the old or the new socket.
        3. The fresh ``ConnectionState`` is installed before ``current_session``
           so ``current_session_runner`` never runs the new socket under the
           previous session's state.
        """
        with self._connect_lock:
            if self._closed.is_set():
                return
            old_session = client.current_session
            old_state = client.current_session_state

            if client.wss_uri is None:
                client.wss_uri = client.issue_new_wss_url()

            connection_cls: Any = sdk_builtin_client.Connection  # type: ignore[attr-defined]
            new_session = connection_cls(
                url=client.wss_uri,
                logger=client.logger,
                ping_interval=client.ping_interval,
                trace_enabled=client.trace_enabled,
                all_message_trace_enabled=client.all_message_trace_enabled,
                ping_pong_trace_enabled=client.ping_pong_trace_enabled,
                receive_buffer_size=client.receive_buffer_size,
                proxy=client.proxy,
                proxy_headers=client.proxy_headers,
                on_message_listener=client._on_message,
                on_error_listener=client._on_error,
                on_close_listener=client._on_close,
                ssl_context=client.web_client.ssl,
            )
            try:
                new_session.connect()
            except BaseException:
                self._close_superseded_session(new_session, None, reason="failed_connect")
                raise

            if self._closed.is_set():
                self._close_superseded_session(old_session, old_state, reason="connection_closed")
                self._close_superseded_session(new_session, None, reason="connection_closed")
                return

            with client.connect_operation_lock:
                if self._closed.is_set():
                    self._close_superseded_session(
                        old_session, old_state, reason="connection_closed"
                    )
                    self._close_superseded_session(new_session, None, reason="connection_closed")
                    return
                if old_session is not None:
                    self._close_superseded_session(old_session, old_state, reason="refresh")
                elif old_state is not None:
                    old_state.terminated = True

                client.current_session_state = ConnectionState()  # type: ignore[no-untyped-call]
                client.current_session = new_session
                client.auto_reconnect_enabled = client.default_auto_reconnect_enabled

            if not client.current_app_monitor_started:
                client.current_app_monitor_started = True
                client.current_app_monitor.start()

            client.logger.info(
                "A new session has been established (session id: %s)", client.session_id()
            )

    def _track_own_sockets_for_hello(self) -> None:
        """Bind each hello to the number of our sockets when the SDK receives it.

        Slack's hello counts every socket open at its handshake. When Slack asks
        for a refresh with a ``disconnect`` frame, slack_sdk opens the
        replacement and closes the previous socket only once the new one is up
        (``SocketModeClient.connect``, slack_sdk 3.44.1), so that hello counts
        two sockets of this one client. Listener work runs on a thread pool, so
        preserve the count when the SDK enqueues each hello; a later reconnect
        must not change the count used for an already queued message.
        """
        client = self._handler.client
        sdk_connect = client.connect
        sdk_enqueue_message = getattr(client, "enqueue_message", None)

        def connect() -> None:
            with self._connect_lock:
                with self._session_condition:
                    if self._closed.is_set():
                        return
                    if self._has_connected:
                        now = self._clock()
                        cutoff = now - _SESSION_FAILURE_WINDOW_S
                        while self._session_failures and self._session_failures[0] < cutoff:
                            self._session_failures.popleft()
                        self._session_failures.append(now)
                        if len(self._session_failures) >= _SESSION_FAILURE_LIMIT:
                            self._sessions_failing = True
                            self._wakeup.set()
                    self._connects_in_flight += 1
                try:
                    self._own_sockets = 2 if client.is_connected() else 1
                    if isinstance(client, SocketModeClient):
                        self._connect_builtin_client(client)
                    else:
                        sdk_connect()
                    with self._session_condition:
                        self._has_connected = True
                finally:
                    with self._session_condition:
                        self._connects_in_flight -= 1
                        if self._closed.is_set():
                            self._connect_finished_after_close = True
                        self._session_condition.notify_all()

        def enqueue_message(raw_message: str) -> None:
            assert sdk_enqueue_message is not None
            try:
                message = (
                    json.loads(raw_message)
                    if isinstance(raw_message, str) and raw_message.startswith("{")
                    else None
                )
            except ValueError:
                message = None
            kind = message.get("type") if isinstance(message, dict) else None
            record_metric(
                "curie.slack.socket.envelopes",
                attributes={
                    "service.name": "curie-dispatcher",
                    "slack_identity": self._identity_name,
                    "type": kind if isinstance(kind, str) and kind in _ENVELOPE_TYPES else "other",
                },
            )
            if kind == "hello":
                with self._hello_own_sockets_lock:
                    self._hello_own_sockets[id(raw_message)] = self._own_sockets
            try:
                sdk_enqueue_message(raw_message)
            except BaseException:
                with self._hello_own_sockets_lock:
                    self._hello_own_sockets.pop(id(raw_message), None)
                raise

        client.connect = connect  # type: ignore[method-assign]
        if isinstance(client, SocketModeClient):

            def connect_to_new_endpoint(force: bool = False) -> None:
                if self._closed.is_set():
                    return
                seen_session = client.current_session
                with self._connect_lock:
                    if self._closed.is_set():
                        return
                    if not force and client.is_connected():
                        return
                    if (
                        force
                        and seen_session is not None
                        and client.current_session is not seen_session
                        and client.is_connected()
                    ):
                        return
                    client.logger.info("Connecting to a new endpoint...")
                    client.wss_uri = client.issue_new_wss_url()
                    client.connect()
                    client.logger.info("Connected to a new endpoint...")

            client.connect_to_new_endpoint = connect_to_new_endpoint  # type: ignore[method-assign]

            def run_current_session() -> None:
                if self._closed.is_set() or client.closed:
                    return
                with client.connect_operation_lock:
                    if self._closed.is_set() or client.closed:
                        return
                    session = client.current_session
                    state = client.current_session_state
                    if session is None or not session.is_active():
                        return
                    state.terminated = False
                session_id = session.session_id
                try:
                    client.logger.info(
                        "Starting to receive messages from a new connection (session id: %s)",
                        session_id,
                    )
                    session.run_until_completion(state)
                    client.logger.info(
                        "Stopped receiving messages from a connection (session id: %s)",
                        session_id,
                    )
                except Exception as exc:  # noqa: BLE001 - matches slack_sdk runner loop
                    error_message = (
                        f"Failed to start or stop the current session "
                        f"(session id: {session_id}, error: {exc})"
                    )
                    if client.trace_enabled:
                        client.logger.exception(error_message)
                    else:
                        client.logger.error(error_message)

            client.current_session_runner.target = run_current_session
        if sdk_enqueue_message is not None:
            client.enqueue_message = enqueue_message  # type: ignore[assignment]

    def _on_socket_message(
        self, client: Any, message: dict[str, Any], raw_message: Any
    ) -> None:
        """Warn when Slack reports more Socket Mode connections than this client holds.

        Hello ``num_connections`` is the only runtime competition signal. Warn
        and keep the connection: this ticket detects overlap, it does not refuse
        connect or post to Slack.
        """
        del client
        if message.get("type") != "hello":
            return
        with self._hello_own_sockets_lock:
            own_sockets = self._hello_own_sockets.pop(
                id(raw_message), self._own_sockets
            )
        raw = message.get("num_connections")
        if not isinstance(raw, (int, str)):
            return
        try:
            num_connections = int(raw)
        except ValueError:
            return
        if num_connections <= own_sockets:
            return
        if self._slack_identity is None:
            self._logger.warning(
                "%s: exactly one Curie release may connect to a given Slack app; "
                "disconnect extra clients (Slack reports %d connections, "
                "%d of them this client's)",
                release_identity(),
                num_connections,
                own_sockets,
            )
        else:
            self._logger.warning(
                "%s: exactly one Curie release may connect to a given Slack app; "
                "disconnect extra clients of Slack identity %s "
                "(Slack reports %d connections, %d of them this client's)",
                release_identity(),
                self._slack_identity,
                num_connections,
                own_sockets,
            )

    def is_connected(self) -> bool:
        """Whether the SDK holds an open socket for this app right now."""
        return self._handler.client.is_connected()

    def run(self) -> None:
        # The supervisor never reuses a connection, so a close that landed
        # before run is final: honour it rather than clearing it.
        if self._closed.is_set():
            return
        presence = self._presence
        if presence is not None:
            presence.attach(self)
        try:
            self._handler.connect()  # type: ignore[no-untyped-call]
        except BaseException:
            # The handler started its client's threads at construction; a
            # connect that fails would otherwise leave them running, one set
            # per reconnect attempt.
            self.close()
            raise
        if self._closed.is_set():
            # A close landed while connect was in flight and tore down a
            # handler connect then brought back up; close what it opened.
            with self._session_condition:
                self._session_condition.wait_for(lambda: self._connects_in_flight == 0)
            self.close()
            return
        if self._slack_identity is None:
            self._logger.info("socket mode connected identity=%s", release_identity())
        else:
            self._logger.info(
                "socket mode connected identity=%s slack_identity=%s",
                release_identity(),
                self._slack_identity,
            )
        if presence is not None:
            presence.record()
        while not self._wakeup.wait(None if presence is None else presence.sample_interval_s):
            if presence is not None:
                presence.record()
        # SDK close joins its message workers. Let their connect calls finish
        # before closing here, and prevent another from reopening the session.
        with self._session_condition:
            self._session_condition.wait_for(lambda: self._connects_in_flight == 0)
            failing = self._sessions_failing and not self._closed.is_set()
            close_again = self._connect_finished_after_close
            if failing:
                self._closed.set()
        if failing:
            self._logger.warning(
                "socket mode sessions failing identity=%s slack_identity=%s "
                "failures=%d window_s=%d",
                release_identity(),
                self._slack_identity if self._slack_identity is not None else "absent",
                _SESSION_FAILURE_LIMIT,
                _SESSION_FAILURE_WINDOW_S,
            )
        if failing or close_again:
            self.close()
        if failing:
            raise SocketSessionsFailing(
                f"Socket Mode sessions failed {_SESSION_FAILURE_LIMIT} times "
                f"within {_SESSION_FAILURE_WINDOW_S} seconds"
            )

    def close(self) -> None:
        self._closed.set()
        self._wakeup.set()
        client = self._handler.client
        if isinstance(client, SocketModeClient):
            with client.connect_operation_lock:
                client.closed = True
                client.auto_reconnect_enabled = False
                client.current_session_state.terminated = True
        try:
            self._handler.close()  # type: ignore[no-untyped-call]
        except Exception:  # pragma: no cover - best-effort teardown
            self._logger.exception("error closing socket mode handler")
        current_session = getattr(client, "current_session", None)
        if current_session is not None:
            _force_close_session(current_session)
        try:
            _stop_session_runner(client)
        except Exception:  # pragma: no cover - best-effort teardown
            self._logger.exception("error stopping the socket mode session runner")
        if self._presence is not None:
            self._presence.detach(self)
