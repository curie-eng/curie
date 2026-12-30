"""Actual Bolt Socket Mode ingress with real Valkey and synthetic Slack/API edges.

@spec HTTP-INVOCATION-EXECUTION-3 HTTP-INVOCATION-EXECUTION-19 HTTP-INVOCATION-EXECUTION-27.
These tests do not qualify an actual Slack installation or protected key mounts.
"""

from __future__ import annotations

import asyncio
import json
import logging
import threading
from typing import Any
from unittest.mock import MagicMock, call

import httpx
import pytest
import redis
from curie_channel_gateway.slack.app import build_app
from curie_channel_gateway.slack.approval_actions import APPROVE_ACTION_ID, APPROVE_NOTE_ACTION_ID
from curie_channel_gateway.slack.config import DispatcherConfig
from curie_channel_gateway.slack.handlers import delivery_retry_worker
from curie_channel_gateway.slack.identities import SlackIdentityCredentials
from curie_channel_gateway.slack.preflight import PreflightedIdentity
from curie_internal.turn_queue import from_stream_fields
from slack_bolt.adapter.socket_mode import SocketModeHandler
from slack_sdk.socket_mode.request import SocketModeRequest

from .conftest import FakeSocketClient, _authorize
from .test_approval_note_dialog import _note_submit
from .test_dispatch import (
    _block_action_request,
    _build,
    _drain,
    _events_api_request,
    _mention_event,
)
from .test_http_receiver import (
    BOT,
    CHANNEL,
    INSTALLATION,
    NAME,
    SENDER,
    HttpRig,
    api,
    binding_body,
    native,
    receipt,
    receiving,
    scope_body,
)
from .test_test_actions import DRIVER

APPROVAL = "55555555-5555-4555-8555-555555555555"
# @spec HTTP-INVOCATION-EXECUTION-19: the two fixed person-facing notices.
REFUSED_TEXT = "Sorry, I can't help with this request."
UNAVAILABLE_TEXT = "I couldn't verify your access right now. Please try again in a few minutes."
DM_CHANNEL = "D0EXAMPLEDIRECT"
DM_BINDING = "66666666-6666-4666-8666-666666666666"
# @spec HTTP-INVOCATION-EXECUTION-27: the selected lane's courtesy placeholder.
PLACEHOLDER_TS = "555.000"
_SLACK_METHODS = (
    "chat_postMessage",
    "chat_update",
    "chat_delete",
    "chat_postEphemeral",
    "conversations_replies",
    "views_open",
    "assistant_threads_setStatus",
)


class ForbiddenBoundary:
    """@spec HTTP-INVOCATION-EXECUTION-19: record attempted external legacy API calls."""

    def __init__(self) -> None:
        self.calls: list[str] = []

    def __getattr__(self, name: str) -> Any:
        def forbidden(*_args: Any, **_kwargs: Any) -> Any:
            self.calls.append(name)
            raise AssertionError("selected receiver entered an unsupported legacy API boundary")

        return forbidden


def _identity() -> SlackIdentityCredentials:
    """@spec HTTP-INVOCATION-EXECUTION-19."""
    return SlackIdentityCredentials(name=NAME, app_token="xapp-test", bot_token="xoxb-test")


def _selected(
    config: DispatcherConfig,
    redis_client: redis.Redis,
    rig: HttpRig,
    *,
    bindings: Any = None,
    receiver_config: DispatcherConfig | None = None,
    retry_worker: Any = None,
) -> tuple[Any, Any]:
    """@spec HTTP-INVOCATION-EXECUTION-19: actual constructor and listener registration."""
    module = api()
    runtime = rig.runtime(module, bindings=bindings, config=receiver_config)
    legacy = ForbiddenBoundary()
    for method in _SLACK_METHODS:
        setattr(rig.web, method, MagicMock(return_value={"ok": True, "ts": PLACEHOLDER_TS}))
    app = build_app(
        config,
        web_client=rig.web,
        redis_client=redis_client,
        identity=_identity(),
        authorize=_authorize,
        http_receiver=runtime,
        admission=legacy,
        identity_client=legacy,
        resolver=legacy,
        retry_worker=retry_worker,
    )
    return app, legacy


def _request(envelope: str = "env-http") -> SocketModeRequest:
    """@spec HTTP-INVOCATION-EXECUTION-19: native envelope from the same event object."""
    body, _event = native()
    return SocketModeRequest(type="events_api", envelope_id=envelope, payload=body)


def _owned_keys(redis_client: redis.Redis, config: DispatcherConfig) -> set[str]:
    """@spec HTTP-INVOCATION-EXECUTION-19: read only this fixture's state, no datastore fake."""
    keys = set()
    for prefix in (
        config.dedupe_prefix,
        config.admission_cache_prefix,
        config.thread_context_cache_prefix,
    ):
        keys.update(redis_client.scan_iter(match=prefix + "*"))
    if redis_client.exists(config.stream):
        keys.add(config.stream)
    return keys


def _finish_owned_listeners(app: Any) -> None:
    """@spec HTTP-INVOCATION-EXECUTION-19: join this process's optional observer work too."""
    from curie_channel_gateway.slack import identity
    _drain(app)
    pool = identity._pool
    identity.shutdown_identity_lookups()
    if pool is not None:
        pool.shutdown(wait=True)


def _no_legacy_effects(
    redis_client: redis.Redis,
    config: DispatcherConfig,
    rig: HttpRig,
    legacy: ForbiddenBoundary,
    *,
    placeholder: bool = False,
) -> None:
    """@spec HTTP-INVOCATION-EXECUTION-19/27: only the selected placeholder may be posted."""
    assert legacy.calls == []
    assert _owned_keys(redis_client, config) == set()
    assert redis_client.xlen(config.stream) == 0
    for method in _SLACK_METHODS:
        if placeholder and method == "chat_postMessage":
            rig.web.chat_postMessage.assert_called_once_with(
                channel=CHANNEL, thread_ts="1700.0001", text=config.placeholder_text,
            )
            continue
        getattr(rig.web, method).assert_not_called()


def test_selected_real_socket_ack_does_not_wait_for_api_and_has_zero_legacy_effects(
    config: DispatcherConfig,
    redis_client: redis.Redis,
) -> None:
    """@spec HTTP-INVOCATION-EXECUTION-3/19: actual Bolt owner, not a direct submit unit."""
    api()
    release = threading.Event()
    arrived = threading.Event()

    async def handler(_request: httpx.Request) -> httpx.Response:
        arrived.set()
        await asyncio.to_thread(release.wait, 3)
        return httpx.Response(200, json=receipt())

    rig = HttpRig(handler)
    app, legacy = _selected(config, redis_client, rig)
    sock = FakeSocketClient()
    try:
        SocketModeHandler(app, app_token="xapp-test").handle(sock, _request())
        assert sock.acked_envelope_ids == ["env-http"]
        assert arrived.wait(2), "selected receiver never reached the synthetic API"
    finally:
        release.set()
        _finish_owned_listeners(app)
    assert len(rig.requests) == 1
    # @spec HTTP-INVOCATION-EXECUTION-27: the placeholder's ts is the submitted slot.
    assert json.loads(rig.requests[0].content)["reply_ref"] == PLACEHOLDER_TS
    _no_legacy_effects(redis_client, config, rig, legacy, placeholder=True)
    rig.closed()


def _short_retry_config(config: DispatcherConfig) -> DispatcherConfig:
    return config.model_copy(
        update={
            "delivery_retry_window_s": 0.05,
            "delivery_retry_initial_s": 0.01,
            "delivery_retry_max_s": 0.02,
        }
    )


@pytest.mark.parametrize("status", [403, 404, 503])
def test_selected_complete_denial_or_route_miss_never_enters_legacy_fallback(
    config: DispatcherConfig,
    redis_client: redis.Redis,
    status: int,
) -> None:
    """@spec HTTP-INVOCATION-EXECUTION-3/19: even old-API404 has no compatibility grant."""
    api()
    cfg = _short_retry_config(config) if status != 403 else config

    async def handler(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(status, json={"detail": "Not Found" if status == 404 else "refused"})

    rig = HttpRig(handler)
    app, legacy = _selected(cfg, redis_client, rig)
    sock = FakeSocketClient()
    try:
        SocketModeHandler(app, app_token="xapp-test").handle(sock, _request())
    finally:
        _finish_owned_listeners(app)
        if status != 403:
            assert delivery_retry_worker(app).wait_until_empty(timeout=5.0)
    assert sock.acked_envelope_ids == ["env-http"]
    if status == 403:
        assert len(rig.requests) == 1
    else:
        assert len(rig.requests) >= 1
    # @spec HTTP-INVOCATION-EXECUTION-19/27: the placeholder and one notice are the only
    # Slack effects; a refusal deletes the placeholder and tells only the sender.
    if status == 403:
        rig.web.chat_delete.assert_called_once_with(channel=CHANNEL, ts=PLACEHOLDER_TS)
        rig.web.chat_delete.reset_mock()
        rig.web.chat_postEphemeral.assert_called_once_with(
            channel=CHANNEL, user=SENDER, thread_ts="1700.0001", text=REFUSED_TEXT,
        )
        rig.web.chat_postEphemeral.reset_mock()
    else:
        rig.web.chat_postEphemeral.assert_called_once_with(
            channel=CHANNEL, user=SENDER, thread_ts="1700.0001", text=UNAVAILABLE_TEXT,
        )
        rig.web.chat_postEphemeral.reset_mock()
    _no_legacy_effects(redis_client, cfg, rig, legacy, placeholder=True)
    rig.closed()


def _deliver_selected(
    config: DispatcherConfig,
    redis_client: redis.Redis,
    rig: HttpRig,
    *events: dict[str, Any],
    bindings: Any = None,
    placeholders: tuple[str, ...] = (),
    wait_retries: bool = False,
) -> Any:
    """@spec HTTP-INVOCATION-EXECUTION-19: deliver native mentions through the actual Bolt owner."""
    app, legacy = _selected(config, redis_client, rig, bindings=bindings)
    if placeholders:
        rig.web.chat_postMessage.side_effect = [{"ok": True, "ts": ts} for ts in placeholders]
    sock = FakeSocketClient()
    try:
        for index, body in enumerate(events):
            request = SocketModeRequest(
                type="events_api", envelope_id=f"env-notice-{index}", payload=body,
            )
            SocketModeHandler(app, app_token="xapp-test").handle(sock, request)
    finally:
        _finish_owned_listeners(app)
        if wait_retries:
            assert delivery_retry_worker(app).wait_until_empty(timeout=5.0)
    assert sock.acked_envelope_ids == [f"env-notice-{index}" for index in range(len(events))]
    assert legacy.calls == [] and redis_client.xlen(config.stream) == 0
    return rig.web


def _answering(status: int, detail: str = "caller_not_allowed") -> Any:
    """@spec HTTP-INVOCATION-EXECUTION-19: a complete API answer carrying revealing detail."""

    async def handler(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(status, json={
            "detail": detail, "policy": "synthetic-finance-policy",
            "group": "synthetic-approvers-group", "provider": "okta",
        })

    return handler


_LEAKS = ("caller_not_allowed", "policy", "group", "okta", "provider", "403", "503", "allowed")


def _posted_texts(web: Any) -> list[str]:
    """@spec HTTP-INVOCATION-EXECUTION-19: every text this identity tried to show anyone."""
    return [
        str(call.kwargs.get("text"))
        for method in ("chat_postEphemeral", "chat_postMessage", "chat_update")
        for call in getattr(web, method).call_args_list
    ]


def _notice_texts(web: Any, config: DispatcherConfig) -> list[str]:
    """@spec HTTP-INVOCATION-EXECUTION-27: every shown text except the courtesy placeholder."""
    return [text for text in _posted_texts(web) if text != config.placeholder_text]


@pytest.mark.parametrize(
    ("status", "text"),
    [
        (401, REFUSED_TEXT),
        (403, REFUSED_TEXT),
        (409, REFUSED_TEXT),
        (413, REFUSED_TEXT),
        (422, REFUSED_TEXT),
        (404, UNAVAILABLE_TEXT),
        (429, UNAVAILABLE_TEXT),
        (500, UNAVAILABLE_TEXT),
        (503, UNAVAILABLE_TEXT),
    ],
)
def test_selected_refused_or_unavailable_mention_tells_only_the_sender_in_a_channel(
    config: DispatcherConfig, redis_client: redis.Redis, status: int, text: str
) -> None:
    """@spec HTTP-INVOCATION-EXECUTION-19/27: one fixed notice per outcome class, no reason.

    A refusal deletes this attempt's placeholder; unavailable keeps it. Either
    way only the sender sees the notice, so the channel never learns who was
    refused.
    """
    api()
    cfg = _short_retry_config(config) if text == UNAVAILABLE_TEXT else config
    rig = HttpRig(_answering(status))
    body, _event = native()
    web = _deliver_selected(
        cfg, redis_client, rig, body, wait_retries=(text == UNAVAILABLE_TEXT),
    )
    web.chat_postMessage.assert_called_once_with(
        channel=CHANNEL, thread_ts="1700.0001", text=config.placeholder_text,
    )
    web.chat_postEphemeral.assert_called_once_with(
        channel=CHANNEL, user=SENDER, thread_ts="1700.0001", text=text,
    )
    web.chat_update.assert_not_called()
    if text == REFUSED_TEXT:
        web.chat_delete.assert_called_once_with(channel=CHANNEL, ts=PLACEHOLDER_TS)
    else:
        web.chat_delete.assert_not_called()
    for posted in _posted_texts(web):
        assert not any(leak in posted.lower() for leak in _LEAKS), posted
    rig.closed()


def test_selected_mention_whose_api_is_unreachable_gets_the_retry_notice(
    config: DispatcherConfig, redis_client: redis.Redis
) -> None:
    """@spec HTTP-INVOCATION-EXECUTION-19/27: a transport failure is unavailable, not refused."""
    api()

    async def handler(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("synthetic refused connection", request=request)

    rig = HttpRig(handler)
    body, _event = native()
    web = _deliver_selected(_short_retry_config(config), redis_client, rig, body, wait_retries=True)
    web.chat_postEphemeral.assert_called_once_with(
        channel=CHANNEL, user=SENDER, thread_ts="1700.0001", text=UNAVAILABLE_TEXT,
    )
    web.chat_postMessage.assert_called_once()
    web.chat_delete.assert_not_called()
    web.chat_update.assert_not_called()


@pytest.mark.parametrize(("status", "text"), [(403, REFUSED_TEXT), (503, UNAVAILABLE_TEXT)])
def test_selected_top_level_mention_notice_is_not_threaded(
    config: DispatcherConfig, redis_client: redis.Redis, status: int, text: str
) -> None:
    """@spec HTTP-INVOCATION-EXECUTION-19/27: a channel-level mention gets a channel ephemeral."""
    api()
    rig = HttpRig(_answering(status))
    body, event = native()
    event.pop("thread_ts")
    cfg = _short_retry_config(config) if text == UNAVAILABLE_TEXT else config
    web = _deliver_selected(
        cfg, redis_client, rig, body, wait_retries=(text == UNAVAILABLE_TEXT),
    )
    web.chat_postMessage.assert_called_once_with(
        channel=CHANNEL, thread_ts="1700.0002", text=cfg.placeholder_text,
    )
    web.chat_postEphemeral.assert_called_once_with(channel=CHANNEL, user=SENDER, text=text)
    web.chat_update.assert_not_called()


@pytest.mark.parametrize(("status", "text"), [(403, REFUSED_TEXT), (503, UNAVAILABLE_TEXT)])
def test_selected_direct_message_notice_is_an_ordinary_thread_reply(
    config: DispatcherConfig, redis_client: redis.Redis, status: int, text: str
) -> None:
    """@spec HTTP-INVOCATION-EXECUTION-19/27: a DM has no audience to hide the notice from."""
    module = api()
    rig = HttpRig(_answering(status))
    bindings = (
        module.HttpReceiverBindingV1.model_validate(binding_body()),
        module.HttpReceiverBindingV1.model_validate(
            binding_body(native_channel_id=DM_CHANNEL, binding_id=DM_BINDING),
        ),
    )
    body, event = native()
    event["channel"] = DM_CHANNEL
    cfg = _short_retry_config(config) if text == UNAVAILABLE_TEXT else config
    web = _deliver_selected(
        cfg, redis_client, rig, body, bindings=bindings, wait_retries=(text == UNAVAILABLE_TEXT),
    )
    placeholder = call(channel=DM_CHANNEL, thread_ts="1700.0001", text=cfg.placeholder_text)
    if status == 403:
        assert len(rig.requests) == 1
        assert web.chat_postMessage.call_args_list == [placeholder]
        web.chat_update.assert_called_once_with(channel=DM_CHANNEL, ts=PLACEHOLDER_TS, text=text)
    else:
        assert len(rig.requests) >= 1
        assert web.chat_postMessage.call_args_list == [
            placeholder, call(channel=DM_CHANNEL, thread_ts="1700.0001", text=text),
        ]
        web.chat_update.assert_not_called()
    web.chat_postEphemeral.assert_not_called()


def test_selected_mention_in_an_unbound_channel_gets_the_same_refusal(
    config: DispatcherConfig, redis_client: redis.Redis
) -> None:
    """@spec HTTP-INVOCATION-EXECUTION-19/27: a local refusal posts no placeholder."""
    api()
    rig = HttpRig()
    body, event = native()
    event["channel"] = "C0EXAMPLEUNBOUND"
    web = _deliver_selected(config, redis_client, rig, body)
    assert rig.requests == []
    web.chat_postMessage.assert_not_called()
    web.chat_postEphemeral.assert_called_once_with(
        channel="C0EXAMPLEUNBOUND", user=SENDER, thread_ts="1700.0001", text=REFUSED_TEXT,
    )


@pytest.mark.parametrize("sender", ["bot", "self", "subtype", "no_user"])
def test_selected_bot_self_or_senderless_mention_never_gets_a_notice(
    config: DispatcherConfig, redis_client: redis.Redis, sender: str
) -> None:
    """@spec HTTP-INVOCATION-EXECUTION-19: no notice can answer a bot or start a loop."""
    api()
    rig = HttpRig(_answering(403))
    body, event = native()
    if sender == "bot":
        event["bot_id"] = "B0EXAMPLEOTHER"
    elif sender == "self":
        event["user"] = BOT
    elif sender == "subtype":
        event["subtype"] = "message_changed"
    else:
        event.pop("user")
    web = _deliver_selected(config, redis_client, rig, body)
    assert rig.requests == []
    assert _posted_texts(web) == []
    web.chat_postEphemeral.assert_not_called()
    web.chat_postMessage.assert_not_called()


LISTED_APP = "A0EXAMPLESENDER"
RECEIVER_APP = "A0EXAMPLERECEIVER"
_ACCEPTED_APP_CASES = {"listed", "listed_with_bot_user", "profile_app_only", "event_app_only"}


def _deliver_with_env_allowlist(
    config: DispatcherConfig, redis_client: redis.Redis, rig: HttpRig, body: dict[str, Any],
) -> Any:
    """Deliver one envelope through the real Socket Mode entry, reading the allowlist fresh."""
    app, legacy = _selected(
        config, redis_client, rig, receiver_config=DispatcherConfig(
            **config.model_dump(exclude={"slack_app_mention_allowlist"}),
        ),
    )
    socket = FakeSocketClient()
    request = SocketModeRequest(type="events_api", envelope_id="env-app", payload=body)
    try:
        SocketModeHandler(app, app_token="xapp-test").handle(socket, request)
    finally:
        _finish_owned_listeners(app)
    assert socket.acked_envelope_ids == ["env-app"]
    assert legacy.calls == [] and redis_client.xlen(config.stream) == 0
    return rig.web


def _assert_api_refusal(web: Any, config: DispatcherConfig) -> None:
    """@spec HTTP-INVOCATION-EXECUTION-19/27: the 403 outcome a refused human mention gets."""
    web.chat_postMessage.assert_called_once_with(
        channel=CHANNEL, thread_ts="1700.0001", text=config.placeholder_text,
    )
    web.chat_postEphemeral.assert_called_once_with(
        channel=CHANNEL, user=SENDER, thread_ts="1700.0001", text=REFUSED_TEXT,
    )
    web.chat_delete.assert_called_once_with(channel=CHANNEL, ts=PLACEHOLDER_TS)
    web.chat_update.assert_not_called()


@pytest.mark.parametrize(
    "case",
    [
        "listed", "listed_with_bot_user", "profile_app_only", "event_app_only",
        "api_refused", "default", "unlisted", "wrong_installation", "own_bot", "own_app",
        "own_user", "bot_user", "own_bot_user", "malformed_bot_user", "non_string_bot_user",
        "null_bot_user", "empty_bot_user", "other_receiver",
        "missing_user", "missing_app", "conflicting_app", "malformed_app", "conflicting_bot",
        "missing_bot_id", "missing_profile", "app_id_only", "no_receiving_app",
        "bad_receiving_app", "marked_driver", "bot_subtype", "plain_reply",
    ],
)
def test_app_authored_mentions_require_installation_opt_in(
    config: DispatcherConfig, redis_client: redis.Redis, monkeypatch: pytest.MonkeyPatch, case: str,
) -> None:
    """An allowlisted app's mention on behalf of a person, in its native provider shape.

    The base event is an authenticated Socket Mode events_api delivery of an
    app_mention posted through a listed app on behalf of a person: event and
    profile app IDs equal, event and profile bot IDs equal, no
    bot_profile.user_id, and api_app_id naming the receiving app. The older
    bot-token-post shape in test_factory_slack_kickoff_receipt carries
    bot_profile.user_id; ``listed_with_bot_user`` covers it.
    """
    sender_bot = "B0EXAMPLESENDER"
    sender_bot_user = "U0EXAMPLEAPPBOT"
    monkeypatch.delenv("CURIE_SLACK_APP_MENTION_ALLOWLIST", raising=False)
    if case != "default":
        monkeypatch.setenv("CURIE_SLACK_APP_MENTION_ALLOWLIST", json.dumps([{
            "provider_installation_id": (
                "55555555-5555-4555-8555-555555555555"
                if case == "wrong_installation" else INSTALLATION
            ),
            "app_id": (
                "A0EXAMPLEOTHER" if case == "unlisted"
                else RECEIVER_APP if case == "own_app" else LISTED_APP
            ),
        }]))
    body, event = native()
    body["api_app_id"] = RECEIVER_APP
    profile: dict[str, Any] = {"id": sender_bot, "app_id": LISTED_APP}
    event.update(bot_id=sender_bot, app_id=LISTED_APP, bot_profile=profile)
    if case == "listed_with_bot_user":
        profile["user_id"] = sender_bot_user
    elif case == "profile_app_only":
        del event["app_id"]
    elif case == "event_app_only":
        del profile["app_id"]
    elif case == "own_bot":
        event["bot_id"] = profile["id"] = "B1"
    elif case == "own_app":
        event["app_id"] = profile["app_id"] = RECEIVER_APP
    elif case == "own_user":
        event["user"] = BOT
    elif case == "bot_user":
        event["user"] = profile["user_id"] = sender_bot_user
    elif case == "own_bot_user":
        profile["user_id"] = BOT
    elif case == "malformed_bot_user":
        profile["user_id"] = "not-a-user"
    elif case == "non_string_bot_user":
        profile["user_id"] = 7
    elif case == "null_bot_user":
        # A supplied but empty value is malformed, unlike an absent field.
        profile["user_id"] = None
    elif case == "empty_bot_user":
        profile["user_id"] = ""
    elif case == "other_receiver":
        # Only the envelope's authorization names the app that received it.
        body["authorizations"] = receiving("U0EXAMPLEOTHERBOT")
    elif case == "missing_user":
        del event["user"]
    elif case == "missing_app":
        del event["app_id"]
        del profile["app_id"]
    elif case == "conflicting_app":
        profile["app_id"] = "A0EXAMPLEOTHER"
    elif case == "malformed_app":
        profile["app_id"] = 7
    elif case == "conflicting_bot":
        profile["id"] = "B0EXAMPLEOTHER"
    elif case == "missing_bot_id":
        del event["bot_id"]
    elif case == "missing_profile":
        del event["bot_profile"]
    elif case == "app_id_only":
        # A person-looking event with partial app metadata gains nothing from the allowlist.
        del event["bot_id"]
        del event["bot_profile"]
    elif case == "no_receiving_app":
        del body["api_app_id"]
    elif case == "bad_receiving_app":
        body["api_app_id"] = "A0EXAMPLEOTHER"
    elif case == "marked_driver":
        event["text"] = f"<@{BOT}> [test action] approve"
    elif case == "bot_subtype":
        event["subtype"] = "bot_message"
    elif case == "plain_reply":
        event["type"] = "message"

    rig = HttpRig(_answering(403) if case == "api_refused" else None, auth={
        "ok": True, "team_id": "T1", "user_id": BOT, "bot_id": "B1",
        "is_enterprise_install": False,
        **({"app_id": RECEIVER_APP} if case == "bad_receiving_app" else {}),
    })
    web = _deliver_with_env_allowlist(config, redis_client, rig, body)
    if case in _ACCEPTED_APP_CASES:
        (submitted,) = rig.requests
        assert json.loads(submitted.content)["author"] == SENDER
        web.chat_postMessage.assert_called_once()
        web.chat_postEphemeral.assert_not_called()
    elif case == "api_refused":
        # The allowlist only lifts the local app-authored refusal; the API still
        # authorizes the person. A refused app-authored event owes no notice, so
        # its placeholder is removed and nothing else is posted.
        (submitted,) = rig.requests
        assert json.loads(submitted.content)["author"] == SENDER
        web.chat_postMessage.assert_called_once_with(
            channel=CHANNEL, thread_ts="1700.0001", text=config.placeholder_text,
        )
        web.chat_delete.assert_called_once_with(channel=CHANNEL, ts=PLACEHOLDER_TS)
        web.chat_postEphemeral.assert_not_called()
        web.chat_update.assert_not_called()
    elif case in {"missing_bot_id", "app_id_only"}:
        # Without a bot ID the event looks like a person's, so the local refusal
        # gets the person's ordinary notice and never reaches the API.
        assert rig.requests == []
        web.chat_postMessage.assert_not_called()
        web.chat_postEphemeral.assert_called_once_with(
            channel=CHANNEL, user=SENDER, thread_ts="1700.0001", text=REFUSED_TEXT,
        )
    else:
        assert rig.requests == []
        web.chat_postMessage.assert_not_called()
        web.chat_postEphemeral.assert_not_called()


@pytest.mark.parametrize("refused", [False, True], ids=["accepted", "api_refused"])
@pytest.mark.parametrize("allowlisted", [False, True], ids=["no_allowlist", "allowlist"])
def test_human_mention_without_app_metadata_ignores_the_app_allowlist(
    config: DispatcherConfig, redis_client: redis.Redis, monkeypatch: pytest.MonkeyPatch,
    allowlisted: bool, refused: bool,
) -> None:
    """A person's mention with no app metadata takes the ordinary path either way.

    Listing an app on this installation neither admits nor refuses it locally:
    it is submitted with the person as author, and the API's answer decides.
    """
    monkeypatch.delenv("CURIE_SLACK_APP_MENTION_ALLOWLIST", raising=False)
    if allowlisted:
        monkeypatch.setenv("CURIE_SLACK_APP_MENTION_ALLOWLIST", json.dumps([{
            "provider_installation_id": INSTALLATION, "app_id": LISTED_APP,
        }]))
    body, event = native()
    assert not {"bot_id", "app_id", "bot_profile", "subtype"}.intersection(event)
    rig = HttpRig(_answering(403) if refused else None)
    web = _deliver_with_env_allowlist(config, redis_client, rig, body)
    (submitted,) = rig.requests
    assert json.loads(submitted.content)["author"] == SENDER
    if refused:
        _assert_api_refusal(web, config)
    else:
        web.chat_postMessage.assert_called_once_with(
            channel=CHANNEL, thread_ts="1700.0001", text=config.placeholder_text,
        )
        assert _notice_texts(web, config) == []
        web.chat_delete.assert_not_called()


def test_selected_repeated_refused_delivery_posts_one_notice(
    config: DispatcherConfig, redis_client: redis.Redis
) -> None:
    """@spec HTTP-INVOCATION-EXECUTION-19/27: a redelivery never re-notifies or strays."""
    api()
    rig = HttpRig(_answering(403))
    first, _event = native()
    again, _event = native()
    web = _deliver_selected(
        config, redis_client, rig, first, again, placeholders=(PLACEHOLDER_TS, "556.000"),
    )
    assert len(rig.requests) == 2
    # Bolt's listener pool may run the two deliveries in either order: both
    # placeholders are deleted and only the first tells the sender, privately.
    assert sorted(
        (deleted.kwargs["channel"], deleted.kwargs["ts"])
        for deleted in web.chat_delete.call_args_list
    ) == [(CHANNEL, PLACEHOLDER_TS), (CHANNEL, "556.000")]
    web.chat_postEphemeral.assert_called_once_with(
        channel=CHANNEL, user=SENDER, thread_ts="1700.0001", text=REFUSED_TEXT,
    )
    web.chat_update.assert_not_called()


def test_selected_pending_or_accepted_mention_posts_no_notice(
    config: DispatcherConfig, redis_client: redis.Redis
) -> None:
    """@spec HTTP-INVOCATION-EXECUTION-19/27: an admitted turn keeps its placeholder."""
    api()
    answers = iter([receipt(), receipt(pending=True)])

    async def handler(_request: httpx.Request) -> httpx.Response:
        value = next(answers)
        return httpx.Response(202 if value["duplicate"] else 200, json=value)

    rig = HttpRig(handler)
    first, _event = native()
    again, _event = native()
    web = _deliver_selected(config, redis_client, rig, first, again)
    assert len(rig.requests) == 2
    assert _notice_texts(web, config) == []
    assert web.chat_postMessage.call_count == 2
    web.chat_delete.assert_not_called()


@pytest.mark.parametrize(
    ("slot", "deleted"),
    [("555.000", False), ("554.000", True), (None, False)],
    ids=["own_slot", "other_slot", "no_slot"],
)
def test_selected_duplicate_deletes_only_a_placeholder_another_slot_owns(
    config: DispatcherConfig, redis_client: redis.Redis, slot: str | None, deleted: bool
) -> None:
    """@spec HTTP-INVOCATION-EXECUTION-27: never delete without proof of another owner."""
    api()
    answer = receipt(duplicate=True)
    if slot is not None:
        answer["reply_ref"] = slot

    async def handler(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json=answer)

    rig = HttpRig(handler)
    body, _event = native()
    web = _deliver_selected(config, redis_client, rig, body)
    assert json.loads(rig.requests[0].content)["reply_ref"] == PLACEHOLDER_TS
    if deleted:
        web.chat_delete.assert_called_once_with(channel=CHANNEL, ts=PLACEHOLDER_TS)
    else:
        web.chat_delete.assert_not_called()
    web.chat_update.assert_not_called()
    assert _notice_texts(web, config) == []


def test_selected_failed_placeholder_submits_an_empty_slot(
    config: DispatcherConfig, redis_client: redis.Redis
) -> None:
    """@spec HTTP-INVOCATION-EXECUTION-27: no ts obtained means the fresh-reply path."""
    api()
    rig = HttpRig()
    app, _legacy = _selected(config, redis_client, rig)
    rig.web.chat_postMessage.side_effect = RuntimeError("synthetic placeholder failure")
    sock = FakeSocketClient()
    try:
        SocketModeHandler(app, app_token="xapp-test").handle(sock, _request())
    finally:
        _finish_owned_listeners(app)
    assert json.loads(rig.requests[0].content)["reply_ref"] == ""
    rig.web.chat_delete.assert_not_called()


@pytest.mark.parametrize(
    ("failing", "answer"),
    [("chat_postEphemeral", "unavailable"), ("chat_delete", "duplicate"),
     ("chat_delete", "refused")],
)
def test_selected_failed_notice_is_logged_by_class_and_never_raises(
    config: DispatcherConfig,
    redis_client: redis.Redis,
    caplog: pytest.LogCaptureFixture,
    failing: str,
    answer: str,
) -> None:
    """@spec HTTP-INVOCATION-EXECUTION-19/27: a lost notice or deletion changes no outcome.

    A refused mention whose placeholder survives a failed delete still tells
    only the sender: the notice never becomes public.
    """
    api()
    if answer == "duplicate":
        rig = HttpRig(_duplicate_of("554.000"))
    else:
        rig = HttpRig(_answering(403 if answer == "refused" else 503))
    body, _event = native()
    cfg = _short_retry_config(config) if answer == "unavailable" else config
    app, _legacy = _selected(cfg, redis_client, rig)
    getattr(rig.web, failing).side_effect = RuntimeError("synthetic " + SENDER + " failure")
    errors: list[BaseException] = []

    @app.error
    def _collect(error: BaseException) -> None:
        errors.append(error)

    sock = FakeSocketClient()
    with caplog.at_level(logging.DEBUG):
        try:
            SocketModeHandler(app, app_token="xapp-test").handle(
                sock, SocketModeRequest(type="events_api", envelope_id="env-fail", payload=body),
            )
        finally:
            _finish_owned_listeners(app)
            if answer == "unavailable":
                assert delivery_retry_worker(app).wait_until_empty(timeout=5.0)
    assert errors == [] and sock.acked_envelope_ids == ["env-fail"]
    getattr(rig.web, failing).assert_called_once()
    if answer == "refused":
        rig.web.chat_postEphemeral.assert_called_once_with(
            channel=CHANNEL, user=SENDER, thread_ts="1700.0001", text=REFUSED_TEXT,
        )
        rig.web.chat_update.assert_not_called()
        assert [
            sent.kwargs["text"] for sent in rig.web.chat_postMessage.call_args_list
        ] == [config.placeholder_text]
    assert "RuntimeError" in caplog.text
    assert "synthetic " + SENDER + " failure" not in caplog.text


def _duplicate_of(slot: str) -> Any:
    """@spec HTTP-INVOCATION-EXECUTION-27: a duplicate receipt naming another accepted slot."""

    async def handler(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json=receipt(duplicate=True, reply_ref=slot))

    return handler


# Approval clicks, note dialogs and their submissions are the qualified answer
# lanes (HTTP-APPROVAL-CONTINUITY-7), covered in test_http_receiver_answers.py.
@pytest.mark.parametrize("lane", ["im", "action", "driver"])
def test_selected_unsupported_turn_and_approval_lanes_refuse_before_legacy_work(
    config: DispatcherConfig,
    redis_client: redis.Redis,
    lane: str,
) -> None:
    """@spec HTTP-INVOCATION-EXECUTION-19: cover dedicated and generic Bolt listeners."""
    api()
    cfg = config.model_copy(
        update={"test_installation_enabled": True, "test_installation_drivers": (DRIVER,)}
    )
    rig = HttpRig()
    app, legacy = _selected(cfg, redis_client, rig)
    if lane == "im":
        # A plain one-to-one DM is criterion 26's source; a group DM stays
        # unsupported and silent. @spec HTTP-INVOCATION-EXECUTION-26.
        event = {
            "type": "message",
            "channel_type": "mpim",
            "channel": "G0EXAMPLE1",
            "user": "U123",
            "text": "Synthetic unsupported group IM",
            "ts": "1700.0001",
        }
        request = _events_api_request("env-unsupported", "EvUnsupportedIM", event)
    elif lane in {"action", "approve", "approve_note"}:
        action_id = {
            "action": "synthetic-turn-action",
            "approve": APPROVE_ACTION_ID,
            "approve_note": APPROVE_NOTE_ACTION_ID,
        }[lane]
        request = _block_action_request(
            "env-unsupported",
            action_id=action_id,
            value=APPROVAL if lane != "action" else "Synthetic command",
        )
    elif lane == "modal":
        request = _note_submit("env-unsupported", note="Synthetic note")
    else:
        body, event = native()
        event.update(bot_id=DRIVER.bot_id, text="<@U0BOT> [test action] approve " + APPROVAL)
        request = SocketModeRequest(type="events_api", envelope_id="env-unsupported", payload=body)
    sock = FakeSocketClient()
    try:
        SocketModeHandler(app, app_token="xapp-test").handle(sock, request)
    finally:
        _finish_owned_listeners(app)
    assert sock.acked_envelope_ids == ["env-unsupported"]
    assert rig.requests == [] and rig.clients == []
    _no_legacy_effects(redis_client, cfg, rig, legacy)


def test_selected_canary_retains_read_only_short_circuit(
    config: DispatcherConfig, redis_client: redis.Redis
) -> None:
    """@spec HTTP-INVOCATION-EXECUTION-19: selected mode cannot turn a canary into work."""
    api()
    cfg = config.model_copy(update={"slack_delivery_canary_channels": (CHANNEL,)})
    rig = HttpRig()
    app, legacy = _selected(cfg, redis_client, rig)
    sock = FakeSocketClient()
    try:
        SocketModeHandler(app, app_token="xapp-test").handle(sock, _request())
    finally:
        _finish_owned_listeners(app)
    assert sock.acked_envelope_ids == ["env-http"] and rig.requests == []
    _no_legacy_effects(redis_client, cfg, rig, legacy)


def test_unselected_existing_socket_lane_keeps_claim_placeholder_and_xadd_order(
    config: DispatcherConfig,
    redis_client: redis.Redis,
) -> None:
    """@spec HTTP-INVOCATION-EXECUTION-3/19: unchanged real-Valkey sibling control."""
    app, web = _build(config, redis_client)
    sock = FakeSocketClient()
    try:
        SocketModeHandler(app, app_token="xapp-test").handle(
            sock,
            _events_api_request("env-legacy", "EvLegacyHTTPControl", _mention_event()),
        )
    finally:
        _finish_owned_listeners(app)
    assert sock.acked_envelope_ids == ["env-legacy"]
    web.chat_postMessage.assert_called_once()
    entries = redis_client.xrange(config.stream)
    assert len(entries) == 1 and redis_client.exists(config.dedupe_key("EvLegacyHTTPControl"))
    turn = from_stream_fields(entries[0][1])
    assert turn.reply_handle.placeholder == "555.000"


def test_supervisor_constructor_passes_selected_runtime_to_its_actual_bolt_connection(
    config: DispatcherConfig,
    redis_client: redis.Redis,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """@spec HTTP-INVOCATION-EXECUTION-19: exercise the full existing constructor chain."""
    module = api()
    from curie_channel_gateway.slack import run

    rig = HttpRig()
    runtime = rig.runtime(module)
    # @spec HTTP-INVOCATION-EXECUTION-27: the selected placeholder stays inside the synthetic edge.
    rig.web.chat_postMessage = MagicMock(  # type: ignore[method-assign]
        return_value={"ok": True, "ts": PLACEHOLDER_TS},
    )
    real_build = run.build_app

    def authorized_build(*args: Any, **kwargs: Any) -> Any:
        return real_build(*args, authorize=_authorize, **kwargs)

    monkeypatch.setattr(run, "build_web_client", lambda *_args: rig.web)
    monkeypatch.setattr(run, "build_redis", lambda _config: redis_client)
    monkeypatch.setattr(run, "build_app", authorized_build)
    group = run.build_supervisor(
        config,
        logger=logging.getLogger("synthetic-http-receiver"),
        identities=(PreflightedIdentity(_identity(), None),),
        http_receivers=(runtime,),
    )
    (connection,) = group.identity_connections
    sock = FakeSocketClient()
    try:
        SocketModeHandler(connection.app, app_token="xapp-test").handle(sock, _request())
    finally:
        _finish_owned_listeners(connection.app)
    assert connection.name == NAME and sock.acked_envelope_ids == ["env-http"]
    assert len(rig.requests) == 1 and redis_client.xlen(config.stream) == 0
    rig.closed()


@pytest.mark.parametrize("selection", ["duplicate", "unknown"])
def test_startup_rejects_duplicate_or_unknown_receiver_identity_selection(
    config: DispatcherConfig,
    redis_client: redis.Redis,
    selection: str,
) -> None:
    """@spec HTTP-INVOCATION-EXECUTION-19: unknown receiver selections refuse."""
    module = api()
    from curie_channel_gateway.slack import run

    rig = HttpRig()
    runtime = rig.runtime(
        module,
        scope=module.HttpReceiverScopeV1.model_validate(
            scope_body(
                channel_identity_name=NAME if selection == "duplicate" else "synthetic-unknown"
            ),
        ),
    )
    with pytest.raises(ValueError):
        run.build_identity_connections(
            config,
            (PreflightedIdentity(_identity(), None),),
            redis_client=redis_client,
            logger=logging.getLogger("synthetic-http-selection"),
            http_receivers=(runtime, runtime) if selection == "duplicate" else (runtime,),
        )
    assert rig.requests == []
