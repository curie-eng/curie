"""A definite unavailable answer settles the selected placeholder.

@spec HTTP-INVOCATION-EXECUTION-32. Actual Bolt listeners with real Valkey,
recorded Slack doubles and a stand-in API; synthetic identifiers only.
"""

from __future__ import annotations

import asyncio
import threading
from typing import Any
from unittest.mock import call

import httpx
import pytest
import redis
from curie_channel_gateway.slack.config import DispatcherConfig
from curie_channel_gateway.slack.delivery_retry import DeliveryRetryWorker
from slack_bolt.adapter.socket_mode import SocketModeHandler
from slack_sdk.socket_mode.request import SocketModeRequest

from .conftest import FakeSocketClient
from .test_http_receiver import CHANNEL, SENDER, HttpRig, api, receipt
from .test_http_receiver import native as channel_native
from .test_http_receiver_direct_messages import DM_CHANNEL, dm_bindings, dm_native
from .test_http_receiver_dispatch import (
    PLACEHOLDER_TS,
    REFUSED_TEXT,
    UNAVAILABLE_TEXT,
    _answering,
    _deliver_selected,
    _finish_owned_listeners,
    _selected,
    _short_retry_config,
)

DEFINITE = "identity_authority_unavailable"
ADMISSION = "identity_admission_unavailable"
BUSY_TEXT = "The system is busy right now, so nothing was queued. Please try again."


def _ambiguous_then(status: int, detail: str) -> Any:
    """A lost first response, then a complete answer to the identical retry."""
    attempts = 0

    async def handler(request: httpx.Request) -> httpx.Response:
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            raise httpx.ReadTimeout("SyntheticAmbiguousFailure", request=request)
        return httpx.Response(status, json={"detail": detail})

    return handler


def test_receiver_marks_only_a_first_attempt_definite_unavailable_as_nothing_queued() -> None:
    """@spec HTTP-INVOCATION-EXECUTION-32."""
    module = api()
    definite = HttpRig(_answering(503, DEFINITE))
    result = definite.submit(definite.runtime(module))
    assert result.status == "unavailable" and result.nothing_queued is True
    for handler in (
        _answering(503),
        _answering(500, DEFINITE),
        _answering(429, DEFINITE),
        _ambiguous_then(503, DEFINITE),
    ):
        rig = HttpRig(handler)
        other = rig.submit(rig.runtime(module))
        assert other.status == "unavailable" and other.nothing_queued is False
    accepted = HttpRig(lambda _request: _ok())
    assert accepted.submit(accepted.runtime(module)).nothing_queued is False


async def _ok() -> httpx.Response:
    return httpx.Response(200, json=receipt())


def test_channel_mention_placeholder_becomes_the_unavailable_sentence(
    config: DispatcherConfig, redis_client: redis.Redis
) -> None:
    """@spec HTTP-INVOCATION-EXECUTION-32: no ephemeral, no second message, no delete."""
    api()
    rig = HttpRig(_answering(503, DEFINITE))
    body, _event = channel_native()
    cfg = _short_retry_config(config)
    web = _deliver_selected(cfg, redis_client, rig, body, wait_retries=True)
    web.chat_postMessage.assert_called_once_with(
        channel=CHANNEL, thread_ts="1700.0001", text=cfg.placeholder_text,
    )
    web.chat_update.assert_called_once_with(
        channel=CHANNEL, ts=PLACEHOLDER_TS, text=UNAVAILABLE_TEXT,
    )
    web.chat_postEphemeral.assert_not_called()
    web.chat_delete.assert_not_called()
    rig.closed()


def test_direct_message_placeholder_becomes_the_unavailable_sentence(
    config: DispatcherConfig, redis_client: redis.Redis
) -> None:
    """@spec HTTP-INVOCATION-EXECUTION-32."""
    module = api()
    rig = HttpRig(_answering(503, DEFINITE))
    body, _event = dm_native()
    cfg = _short_retry_config(config)
    web = _deliver_selected(
        cfg, redis_client, rig, body, bindings=dm_bindings(module), wait_retries=True,
    )
    assert web.chat_postMessage.call_args_list == [
        call(channel=DM_CHANNEL, thread_ts="1700.0004", text=cfg.placeholder_text),
    ]
    web.chat_update.assert_called_once_with(
        channel=DM_CHANNEL, ts=PLACEHOLDER_TS, text=UNAVAILABLE_TEXT,
    )
    web.chat_postEphemeral.assert_not_called()
    web.chat_delete.assert_not_called()
    rig.closed()


@pytest.mark.parametrize(
    "handler",
    [
        _answering(503),
        _answering(500, DEFINITE),
        _ambiguous_then(503, DEFINITE),
    ],
    ids=["other-detail", "server-error", "after-ambiguous-attempt"],
)
def test_any_other_unavailable_keeps_criterion_27(
    config: DispatcherConfig, redis_client: redis.Redis, handler: Any
) -> None:
    """@spec HTTP-INVOCATION-EXECUTION-27/32: the placeholder stays and the sender is told."""
    api()
    rig = HttpRig(handler)
    body, _event = channel_native()
    cfg = _short_retry_config(config)
    web = _deliver_selected(cfg, redis_client, rig, body, wait_retries=True)
    web.chat_update.assert_not_called()
    web.chat_delete.assert_not_called()
    web.chat_postEphemeral.assert_called_once_with(
        channel=CHANNEL, user=SENDER, thread_ts="1700.0001", text=UNAVAILABLE_TEXT,
    )
    rig.closed()


def test_a_failed_edit_falls_back_to_criterion_27s_notice(
    config: DispatcherConfig, redis_client: redis.Redis
) -> None:
    """@spec HTTP-INVOCATION-EXECUTION-32: the sender is still told when the edit fails."""
    api()
    answer = _answering(503, DEFINITE)

    async def handler(request: httpx.Request) -> httpx.Response:
        # The listener's Slack doubles exist by now; make its edit fail.
        rig.web.chat_update.side_effect = RuntimeError("synthetic edit failure")
        return await answer(request)

    rig = HttpRig(handler)
    body, _event = channel_native()
    cfg = _short_retry_config(config)
    web = _deliver_selected(cfg, redis_client, rig, body, wait_retries=True)
    web.chat_update.assert_called_once()
    web.chat_postEphemeral.assert_called_once_with(
        channel=CHANNEL, user=SENDER, thread_ts="1700.0001", text=UNAVAILABLE_TEXT,
    )
    web.chat_delete.assert_not_called()
    rig.closed()


def test_a_redelivered_event_deletes_its_own_placeholder_instead_of_a_second_notice(
    config: DispatcherConfig, redis_client: redis.Redis
) -> None:
    """@spec HTTP-INVOCATION-EXECUTION-32: one notice per native event_id."""
    api()
    answer = _answering(503, DEFINITE)
    first_in_http = threading.Event()
    second_checked_queue = threading.Event()
    http_lock = threading.Lock()

    async def handler(request: httpx.Request) -> httpx.Response:
        with http_lock:
            pause_first = not first_in_http.is_set()
            if pause_first:
                first_in_http.set()
        if pause_first:
            await asyncio.to_thread(second_checked_queue.wait, 5.0)
        return await answer(request)

    rig = HttpRig(handler)
    first, _event = channel_native()
    again, _event = channel_native()
    cfg = _short_retry_config(config)
    worker = DeliveryRetryWorker(
        redis_client=redis_client,
        config=cfg,
        auto_start_on_enqueue=False,
    )
    real_is_queued = worker.is_queued
    first_tid: list[int] = []
    tid_lock = threading.Lock()

    def observe_is_queued(slack_identity: str, delivery_id: str) -> bool:
        tid = threading.get_ident()
        with tid_lock:
            if not first_tid:
                first_tid.append(tid)
            is_second = tid != first_tid[0]
        queued = real_is_queued(slack_identity, delivery_id)
        if is_second:
            second_checked_queue.set()
        return queued

    worker.is_queued = observe_is_queued  # type: ignore[method-assign]
    app, legacy = _selected(cfg, redis_client, rig, retry_worker=worker)
    rig.web.chat_postMessage.side_effect = [
        {"ok": True, "ts": PLACEHOLDER_TS},
        {"ok": True, "ts": "556.000"},
    ]
    sock = FakeSocketClient()
    try:
        try:
            SocketModeHandler(app, app_token="xapp-test").handle(
                sock,
                SocketModeRequest(type="events_api", envelope_id="env-notice-0", payload=first),
            )
            assert first_in_http.wait(timeout=5.0)
            SocketModeHandler(app, app_token="xapp-test").handle(
                sock,
                SocketModeRequest(type="events_api", envelope_id="env-notice-1", payload=again),
            )
            assert second_checked_queue.wait(timeout=5.0)
        finally:
            second_checked_queue.set()
            _finish_owned_listeners(app)
        worker.start()
        assert worker.wait_until_empty(timeout=5.0)
    finally:
        worker.stop()
    web = rig.web
    assert sock.acked_envelope_ids == ["env-notice-0", "env-notice-1"]
    assert legacy.calls == [] and redis_client.xlen(cfg.stream) == 0
    # The redelivered retry is deduplicated before posting a second placeholder,
    # and the single queued entry gives up once into its placeholder.
    assert web.chat_postMessage.call_args_list == [
        call(channel=CHANNEL, thread_ts="1700.0001", text=cfg.placeholder_text),
    ]
    web.chat_update.assert_called_once_with(
        channel=CHANNEL, ts=PLACEHOLDER_TS, text=UNAVAILABLE_TEXT,
    )
    web.chat_delete.assert_not_called()
    web.chat_postEphemeral.assert_not_called()
    rig.closed()


def test_admission_bound_uses_the_busy_placeholder_and_does_not_enqueue(
    config: DispatcherConfig, redis_client: redis.Redis
) -> None:
    """A capacity refusal is not an access claim, and the turn was not queued."""
    api()
    rig = HttpRig(_answering(503, ADMISSION))
    body, _event = channel_native()
    web = _deliver_selected(config, redis_client, rig, body)
    web.chat_update.assert_called_once_with(
        channel=CHANNEL, ts=PLACEHOLDER_TS, text=BUSY_TEXT,
    )
    assert "access" not in BUSY_TEXT.lower()
    assert "verify" not in BUSY_TEXT.lower()
    assert redis_client.xlen(config.stream) == 0
    rig.closed()


def test_real_identity_denial_keeps_the_access_message(
    config: DispatcherConfig, redis_client: redis.Redis
) -> None:
    """Authority failure still says access could not be checked. A caller denial stays refused."""
    api()
    unavailable = HttpRig(_answering(503, DEFINITE))
    body, _event = channel_native()
    web = _deliver_selected(
        _short_retry_config(config), redis_client, unavailable, body, wait_retries=True,
    )
    web.chat_update.assert_called_once_with(
        channel=CHANNEL, ts=PLACEHOLDER_TS, text=UNAVAILABLE_TEXT,
    )
    unavailable.closed()
    denied = HttpRig(_answering(403, "caller_not_allowed"))
    body, _event = channel_native()
    web = _deliver_selected(config, redis_client, denied, body)
    updated = [call.kwargs.get("text") for call in web.chat_update.call_args_list]
    posted = [call.kwargs.get("text") for call in web.chat_postEphemeral.call_args_list]
    assert UNAVAILABLE_TEXT not in updated
    assert REFUSED_TEXT in posted
    denied.closed()
