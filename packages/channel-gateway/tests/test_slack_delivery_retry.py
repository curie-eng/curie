"""Durable Valkey-backed retry tests for Slack admission and receiver outages.

Covers AC 1-4: bounded retry over ~3 minutes persisted in Valkey across intake
process restarts, event_id deduplication, placeholder preservation until give-up,
and bot identity + channel logging without message bodies. Synthetic edges only.
"""

from __future__ import annotations

import hashlib
import json
import logging
import threading
import time
import uuid
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any
from unittest.mock import MagicMock

import httpx
import pytest
import redis
from curie_channel_gateway.slack import http_receiver as http_receiver_mod
from curie_channel_gateway.slack.app import build_app
from curie_channel_gateway.slack.config import DispatcherConfig
from curie_channel_gateway.slack.handlers import SELECTED_UNAVAILABLE_TEXT
from curie_channel_gateway.slack.identities import SlackIdentityCredentials
from curie_test_support.valkey import (
    VALKEY_HOST,
    VALKEY_PORT,
    VALKEY_PW,
    connect_or_skip,
)
from slack_bolt.adapter.socket_mode import SocketModeHandler
from slack_bolt.authorization import AuthorizeResult
from slack_sdk.socket_mode.request import SocketModeRequest
from slack_sdk.web import WebClient

RECEIVER_ID = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa"
IDENTITY_ID = "11111111-1111-4111-8111-111111111111"
INSTALLATION_ID = "22222222-2222-4222-8222-222222222222"
BINDING_ID = "33333333-3333-4333-8333-333333333333"
NAMESPACE_ID = "44444444-4444-4444-8444-444444444444"
SIGNING_KEY = bytes(range(32))
CHANNEL_CREDENTIAL = "chn.SyntheticReceiverCredential"
IDENTITY_NAME = "synthetic-retry-bot"
CHANNEL_ID = "C0EXAMPLE1"
BOT_USER_ID = "U0BOT0001"
APP_ID = "A0EXAMPLE1"
SENDER_ID = "U0EXAMPLE1"
PLACEHOLDER_TS = "555.000"


def _authorize(**_kwargs: Any) -> AuthorizeResult:
    return AuthorizeResult(
        enterprise_id=None,
        team_id="T1",
        bot_token="xoxb-test",
        bot_id="B1",
        bot_user_id=BOT_USER_ID,
    )


class _FakeSocketClient:
    def __init__(self) -> None:
        self.logger = logging.getLogger("fake-retry-socket")
        self.acked_envelope_ids: list[str] = []

    def send_socket_mode_response(self, response: Any) -> None:
        self.acked_envelope_ids.append(response.envelope_id)


def _drain_bolt(app: Any, *, shutdown: bool = False) -> None:
    executor = app.listener_runner.listener_executor
    executor.shutdown(wait=True)
    if not shutdown:
        app.listener_runner.listener_executor = ThreadPoolExecutor(max_workers=5)


def _web_client_mock() -> Any:
    web: Any = WebClient(token="xoxb-synthetic-retry")
    web.auth_test = MagicMock(
        return_value={
            "ok": True,
            "team_id": "T1",
            "user_id": BOT_USER_ID,
            "bot_id": "B1",
            "is_enterprise_install": False,
        }
    )
    for method in (
        "chat_postMessage",
        "chat_update",
        "chat_delete",
        "chat_postEphemeral",
        "conversations_replies",
        "assistant_threads_setStatus",
    ):
        setattr(web, method, MagicMock(return_value={"ok": True, "ts": PLACEHOLDER_TS}))
    return web


def _stop_workers(prefix: str) -> None:
    try:
        from curie_channel_gateway.slack.delivery_retry import stop_delivery_retry_workers
    except ModuleNotFoundError:
        return
    stop_delivery_retry_workers(prefix=prefix)


def _wait_retries(app: Any) -> None:
    worker = getattr(app, "_curie_delivery_retry_worker", None)
    if worker is not None:
        assert worker.wait_until_empty(timeout=5.0)


def _mention_payload(
    *,
    event_id: str,
    text: str = f"<@{BOT_USER_ID}> hello retry",
    channel: str = CHANNEL_ID,
) -> dict[str, Any]:
    return {
        "type": "event_callback",
        "event_id": event_id,
        "team_id": "T1",
        "api_app_id": APP_ID,
        "authorizations": [
            {
                "enterprise_id": None,
                "team_id": "T1",
                "user_id": BOT_USER_ID,
                "is_bot": True,
                "is_enterprise_install": False,
            }
        ],
        "is_ext_shared_channel": False,
        "event": {
            "type": "app_mention",
            "channel": channel,
            "user": SENDER_ID,
            "text": text,
            "ts": "1700.0002",
            "thread_ts": "1700.0001",
            "user_team": "T1",
        },
    }


@dataclass
class _ScriptedReceiverRig:
    mode: str = "unavailable_authority"
    attempts: list[dict[str, Any]] = field(default_factory=list)
    accepted_bodies: list[dict[str, Any]] = field(default_factory=list)

    def runtime(
        self,
        *,
        web_client: WebClient,
        config: DispatcherConfig,
    ) -> http_receiver_mod.HttpReceiverRuntime:
        scope = http_receiver_mod.HttpReceiverScopeV1.model_validate(
            {
                "schema_version": 1,
                "receiver_id": RECEIVER_ID,
                "receiver_generation": 2,
                "channel_identity_id": IDENTITY_ID,
                "channel_identity_name": IDENTITY_NAME,
                "provider_installation_id": INSTALLATION_ID,
                "namespace": {
                    "id": NAMESPACE_ID,
                    "authority": "",
                    "kind": "slack_workspace",
                    "key": "T1",
                },
                "installation_account": "T1",
                "bot_user_id": BOT_USER_ID,
            }
        )
        binding = http_receiver_mod.HttpReceiverBindingV1.model_validate(
            {
                "schema_version": 1,
                "native_channel_id": CHANNEL_ID,
                "binding_id": BINDING_ID,
                "binding_generation": 7,
                "channel_credential": CHANNEL_CREDENTIAL,
            }
        )

        async def handle(request: httpx.Request) -> httpx.Response:
            body = json.loads(request.content)
            self.attempts.append(body)
            if self.mode == "unavailable_authority":
                return httpx.Response(503, json={"detail": "identity_authority_unavailable"})
            if self.mode == "busy":
                return httpx.Response(503, json={"detail": "identity_admission_unavailable"})
            if self.mode == "refused":
                return httpx.Response(403, json={"detail": "caller_not_allowed"})
            delivery_id = str(body["delivery_id"])
            duplicate = any(
                item["delivery_id"] == delivery_id for item in self.accepted_bodies
            )
            if not duplicate:
                self.accepted_bodies.append(body)
            return httpx.Response(
                200,
                json={
                    "event_id": "chn-synthetic-event",
                    "stream_id": "1700000000000-0",
                    "duplicate": duplicate,
                    "reply_ref": body.get("reply_ref"),
                },
            )

        def client_factory() -> httpx.AsyncClient:
            return httpx.AsyncClient(
                transport=httpx.MockTransport(handle),
                timeout=None,
            )

        return http_receiver_mod.build_http_receiver_runtime(
            scope,
            (binding,),
            receiver_key=SIGNING_KEY,
            web_client=web_client,
            api_base_url="https://core.example.test",
            http_client_factory=client_factory,
            config=config,
        )


@dataclass
class _AdmissionState:
    url: str = ""
    down: bool = False
    denied_callers: set[str] = field(default_factory=set)
    requests: list[dict[str, Any]] = field(default_factory=list)


@pytest.fixture
def admission_server() -> Iterator[_AdmissionState]:
    state = _AdmissionState()

    class Handler(BaseHTTPRequestHandler):
        def do_POST(self) -> None:  # noqa: N802
            length = int(self.headers.get("Content-Length") or 0)
            body = json.loads(self.rfile.read(length) or b"{}")
            state.requests.append(body)
            if state.down:
                self.send_response(503)
                self.end_headers()
                return
            callers = set(body.get("callers", []))
            allowed = not bool(callers & state.denied_callers)
            payload = json.dumps(
                {"allowed": allowed, "restricted": not allowed, "install_restricted": False}
            ).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)

        def log_message(self, _format: str, *args: object) -> None:
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    host, port = server.server_address[:2]
    state.url = f"http://{host!s}:{port}"
    try:
        yield state
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=1)


@pytest.fixture
def valkey_client() -> Iterator[redis.Redis]:
    client = connect_or_skip(decode_responses=True)
    yield client
    client.close()


@pytest.fixture
def retry_config(
    valkey_client: redis.Redis,
    admission_server: _AdmissionState,
    monkeypatch: pytest.MonkeyPatch,
) -> Iterator[DispatcherConfig]:
    monkeypatch.setenv(
        "CURIE_APPROVAL_CHAT_ATTESTER_SECRET", "dispatcher-attester-test-secret"
    )
    token = uuid.uuid4().hex
    retry_fields: dict[str, Any] = {
        k: v
        for k, v in {
            "delivery_retry_prefix": f"test:curie:delivery-retry:{token}:",
            "delivery_retry_window_s": 3.0,
            "delivery_retry_initial_s": 0.02,
            "delivery_retry_max_s": 0.05,
        }.items()
        if k in DispatcherConfig.model_fields
    }
    cfg = DispatcherConfig(
        slack_app_token="xapp-test",
        slack_bot_token="xoxb-test",
        valkey_host=VALKEY_HOST,
        valkey_port=VALKEY_PORT,
        valkey_password=VALKEY_PW,
        stream=f"test:curie:runs:{token}",
        dedupe_prefix=f"test:curie:dedupe:{token}:",
        dedupe_ttl_seconds=60,
        admission_cache_prefix=f"test:curie:admission:{token}:",
        thread_context_cache_prefix=f"test:curie:thread-context:{token}:",
        placeholder_text="Working on it.",
        approval_chat_attester_secret="dispatcher-attester-test-secret",
        api_base_url=admission_server.url,
        **retry_fields,
    )
    yield cfg
    _stop_workers(f"test:curie:delivery-retry:{token}:")
    keys = list(valkey_client.scan_iter(f"test:curie:dedupe:{token}:*"))
    keys.extend(valkey_client.scan_iter(f"test:curie:admission:{token}:*"))
    keys.extend(valkey_client.scan_iter(f"test:curie:thread-context:{token}:*"))
    keys.extend(valkey_client.scan_iter(f"test:curie:delivery-retry:{token}:*"))
    keys.append(cfg.stream)
    if keys:
        valkey_client.delete(*keys)


def test_delivery_survives_admission_outage_and_deduplicates_retries(
    retry_config: DispatcherConfig,
    valkey_client: redis.Redis,
    admission_server: _AdmissionState,
) -> None:
    """Fix pin: admission unavailable -> recovers -> duplicate event_id delivered once."""
    rig = _ScriptedReceiverRig(mode="unavailable_authority")
    web_selected = _web_client_mock()
    runtime = rig.runtime(web_client=web_selected, config=retry_config)
    selected_app = build_app(
        retry_config,
        web_client=web_selected,
        redis_client=valkey_client,
        identity=SlackIdentityCredentials(
            name=IDENTITY_NAME, app_token="xapp-test", bot_token="xoxb-test",
        ),
        authorize=_authorize,
        http_receiver=runtime,
    )
    sock: Any = _FakeSocketClient()
    selected_payload = _mention_payload(event_id="EvSelectedRetry1")
    try:
        SocketModeHandler(selected_app, app_token="xapp-test").handle(
            sock,
            SocketModeRequest(
                type="events_api", envelope_id="env-sel-1", payload=selected_payload,
            ),
        )
        _drain_bolt(selected_app)
        # Duplicate Slack retry for the exact same event_id during outage.
        SocketModeHandler(selected_app, app_token="xapp-test").handle(
            sock,
            SocketModeRequest(
                type="events_api", envelope_id="env-sel-2", payload=selected_payload,
            ),
        )
        _drain_bolt(selected_app)

        # Placeholder stayed as-is; unavailable text was NOT shown while retrying.
        assert len(rig.accepted_bodies) == 0
        web_selected.chat_postMessage.assert_called_once_with(
            channel=CHANNEL_ID, thread_ts="1700.0001", text=retry_config.placeholder_text,
        )
        web_selected.chat_update.assert_not_called()
        web_selected.chat_postEphemeral.assert_not_called()

        rig.mode = "ok"
        _wait_retries(selected_app)
        assert len(rig.accepted_bodies) == 1
        assert rig.accepted_bodies[0]["delivery_id"] == "EvSelectedRetry1"
        assert rig.accepted_bodies[0]["reply_ref"] == PLACEHOLDER_TS
        web_selected.chat_update.assert_not_called()
        web_selected.chat_postEphemeral.assert_not_called()
    finally:
        _stop_workers(getattr(retry_config, "delivery_retry_prefix", ""))
        _drain_bolt(selected_app, shutdown=True)

    # Socket Mode admission outage -> duplicate Slack retry -> recovery -> once in stream.
    admission_server.down = True
    legacy_identity = "synthetic-legacy-bot"
    web_legacy = _web_client_mock()
    legacy_app = build_app(
        retry_config,
        web_client=web_legacy,
        redis_client=valkey_client,
        identity=SlackIdentityCredentials(
            name=legacy_identity, app_token="xapp-test", bot_token="xoxb-test",
        ),
        authorize=_authorize,
        identity_client=None,
    )
    legacy_payload = _mention_payload(event_id="EvLegacyRetry1")
    try:
        SocketModeHandler(legacy_app, app_token="xapp-test").handle(
            sock,
            SocketModeRequest(
                type="events_api", envelope_id="env-leg-1", payload=legacy_payload,
            ),
        )
        _drain_bolt(legacy_app)
        SocketModeHandler(legacy_app, app_token="xapp-test").handle(
            sock,
            SocketModeRequest(
                type="events_api", envelope_id="env-leg-2", payload=legacy_payload,
            ),
        )
        _drain_bolt(legacy_app)
        assert valkey_client.xlen(retry_config.stream) == 0

        admission_server.down = False
        _wait_retries(legacy_app)
        assert valkey_client.xlen(retry_config.stream) == 1
        entries = valkey_client.xrange(retry_config.stream)
        assert entries is not None and len(entries) == 1
    finally:
        _stop_workers(getattr(retry_config, "delivery_retry_prefix", ""))
        _drain_bolt(legacy_app, shutdown=True)


def test_placeholder_stays_until_give_up_and_only_give_up_shows_unavailable_notice(
    retry_config: DispatcherConfig,
    valkey_client: redis.Redis,
) -> None:
    cfg = retry_config.model_copy(update={"delivery_retry_window_s": 0.08})
    rig = _ScriptedReceiverRig(mode="unavailable_authority")
    web = _web_client_mock()
    runtime = rig.runtime(web_client=web, config=cfg)
    app = build_app(
        cfg,
        web_client=web,
        redis_client=valkey_client,
        identity=SlackIdentityCredentials(
            name=IDENTITY_NAME, app_token="xapp-test", bot_token="xoxb-test",
        ),
        authorize=_authorize,
        http_receiver=runtime,
    )
    try:
        sock: Any = _FakeSocketClient()
        SocketModeHandler(app, app_token="xapp-test").handle(
            sock,
            SocketModeRequest(
                type="events_api",
                envelope_id="env-giveup",
                payload=_mention_payload(event_id="EvGiveUp1"),
            ),
        )
        _drain_bolt(app)
        # Immediately after initial refusal, placeholder remains untouched.
        web.chat_update.assert_not_called()
        web.chat_postEphemeral.assert_not_called()

        _wait_retries(app)
        web.chat_update.assert_called_once_with(
            channel=CHANNEL_ID, ts=PLACEHOLDER_TS, text=SELECTED_UNAVAILABLE_TEXT,
        )
        web.chat_postEphemeral.assert_not_called()
    finally:
        _stop_workers(cfg.delivery_retry_prefix)
        _drain_bolt(app, shutdown=True)


@pytest.mark.parametrize("mode", ["busy", "refused"])
def test_non_outage_refusals_do_not_retry(
    retry_config: DispatcherConfig,
    valkey_client: redis.Redis,
    mode: str,
) -> None:
    from curie_channel_gateway.slack.handlers import delivery_retry_worker

    rig = _ScriptedReceiverRig(mode=mode)
    web = _web_client_mock()
    runtime = rig.runtime(web_client=web, config=retry_config)
    app = build_app(
        retry_config,
        web_client=web,
        redis_client=valkey_client,
        identity=SlackIdentityCredentials(
            name=IDENTITY_NAME, app_token="xapp-test", bot_token="xoxb-test",
        ),
        authorize=_authorize,
        http_receiver=runtime,
    )
    try:
        sock: Any = _FakeSocketClient()
        SocketModeHandler(app, app_token="xapp-test").handle(
            sock,
            SocketModeRequest(
                type="events_api",
                envelope_id=f"env-{mode}",
                payload=_mention_payload(event_id=f"EvNonOutage-{mode}"),
            ),
        )
        _drain_bolt(app)
        worker = delivery_retry_worker(app)
        assert worker is not None
        assert not worker.store.has_pending((IDENTITY_NAME,))
        assert len(rig.attempts) == 1
    finally:
        _stop_workers(retry_config.delivery_retry_prefix)
        _drain_bolt(app, shutdown=True)


def test_persisted_retry_survives_intake_restart_without_duplicate(
    retry_config: DispatcherConfig,
    valkey_client: redis.Redis,
) -> None:
    """Persisted Valkey entry survives restarting the Slack intake process."""
    from curie_channel_gateway.slack.delivery_retry import DeliveryRetryWorker

    rig = _ScriptedReceiverRig(mode="unavailable_authority")
    web1 = _web_client_mock()
    runtime1 = rig.runtime(web_client=web1, config=retry_config)
    worker1 = DeliveryRetryWorker(
        redis_client=valkey_client,
        config=retry_config,
        auto_start_on_enqueue=False,
    )
    app1 = build_app(
        retry_config,
        web_client=web1,
        redis_client=valkey_client,
        identity=SlackIdentityCredentials(
            name=IDENTITY_NAME, app_token="xapp-test", bot_token="xoxb-test",
        ),
        authorize=_authorize,
        http_receiver=runtime1,
        retry_worker=worker1,
    )
    sock: Any = _FakeSocketClient()
    try:
        SocketModeHandler(app1, app_token="xapp-test").handle(
            sock,
            SocketModeRequest(
                type="events_api",
                envelope_id="env-restart-1",
                payload=_mention_payload(event_id="EvRestart1"),
            ),
        )
        _drain_bolt(app1)
        expected_key = hashlib.sha256(
            f"{IDENTITY_NAME}:EvRestart1".encode()
        ).hexdigest()[:24]
        assert expected_key
        assert worker1.store.has_pending((IDENTITY_NAME,))
        assert len(rig.accepted_bodies) == 0
    finally:
        worker1.stop()
        _drain_bolt(app1, shutdown=True)

    # Intake restarts with a fresh worker & app pointed at the same Valkey prefix.
    rig.mode = "ok"
    web2 = _web_client_mock()
    runtime2 = rig.runtime(web_client=web2, config=retry_config)
    worker2 = DeliveryRetryWorker(
        redis_client=valkey_client,
        config=retry_config,
        auto_start_on_enqueue=False,
    )
    app2 = build_app(
        retry_config,
        web_client=web2,
        redis_client=valkey_client,
        identity=SlackIdentityCredentials(
            name=IDENTITY_NAME, app_token="xapp-test", bot_token="xoxb-test",
        ),
        authorize=_authorize,
        http_receiver=runtime2,
        retry_worker=worker2,
    )
    try:
        assert app2 is not None
        worker2.start()
        assert worker2.wait_until_empty(timeout=5.0)
        assert len(rig.accepted_bodies) == 1
        assert rig.accepted_bodies[0]["delivery_id"] == "EvRestart1"
        assert rig.accepted_bodies[0]["reply_ref"] == PLACEHOLDER_TS
    finally:
        worker2.stop()
        _drain_bolt(app2, shutdown=True)


def test_drop_and_give_up_logs_carry_bot_identity_and_channel_without_message_text(
    retry_config: DispatcherConfig,
    valkey_client: redis.Redis,
    caplog: pytest.LogCaptureFixture,
) -> None:
    cfg = retry_config.model_copy(update={"delivery_retry_window_s": 0.08})
    sentinel_text = "SENSITIVE_SLACK_BODY_NEVER_LOG"
    rig = _ScriptedReceiverRig(mode="unavailable_authority")
    web = _web_client_mock()
    runtime = rig.runtime(web_client=web, config=cfg)
    log = logging.getLogger(f"test.retry.{uuid.uuid4().hex}")
    app = build_app(
        cfg,
        web_client=web,
        redis_client=valkey_client,
        identity=SlackIdentityCredentials(
            name=IDENTITY_NAME, app_token="xapp-test", bot_token="xoxb-test",
        ),
        authorize=_authorize,
        logger=log,
        http_receiver=runtime,
    )
    with caplog.at_level(logging.INFO, logger=log.name):
        try:
            sock: Any = _FakeSocketClient()
            SocketModeHandler(app, app_token="xapp-test").handle(
                sock,
                SocketModeRequest(
                    type="events_api",
                    envelope_id="env-log",
                    payload=_mention_payload(
                        event_id="EvLogAudit1",
                        text=f"<@{BOT_USER_ID}> {sentinel_text}",
                    ),
                ),
            )
            _drain_bolt(app)
            _wait_retries(app)
        finally:
            _stop_workers(cfg.delivery_retry_prefix)
            _drain_bolt(app, shutdown=True)

    drop_records = [
        r.getMessage() for r in caplog.records if "dropped inbound slack delivery" in r.getMessage()
    ]
    give_up_records = [
        r.getMessage()
        for r in caplog.records
        if "gave up retrying inbound slack delivery" in r.getMessage()
    ]
    assert len(drop_records) == 1
    assert len(give_up_records) == 1
    for record in (drop_records[0], give_up_records[0]):
        assert CHANNEL_ID in record
        assert BOT_USER_ID in record
        assert APP_ID in record
        assert IDENTITY_NAME in record
        assert sentinel_text not in record


def test_default_retry_window_and_backoff_stay_bounded() -> None:
    from curie_channel_gateway.slack.delivery_retry import DeliveryRetryWorker

    cfg = DispatcherConfig(
        slack_app_token="xapp-test",
        slack_bot_token="xoxb-test",
        approval_chat_attester_secret="dispatcher-attester-test-secret",
    )
    assert cfg.delivery_retry_window_s == 180.0
    assert cfg.delivery_retry_initial_s == 2.0
    assert cfg.delivery_retry_max_s == 30.0
    worker = DeliveryRetryWorker(
        redis_client=MagicMock(),
        config=cfg,
        clock=time.time,
    )
    try:
        delays = [worker._delay_for(attempt) for attempt in range(10)]
        assert delays == [2.0, 4.0, 8.0, 16.0, 30.0, 30.0, 30.0, 30.0, 30.0, 30.0]
        assert sum(delays[:8]) < cfg.delivery_retry_window_s
    finally:
        worker.stop()
