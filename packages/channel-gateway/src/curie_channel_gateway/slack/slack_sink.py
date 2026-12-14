"""The Slack ADAPTER of the neutral reply wire: edit the placeholder in place.

The dispatcher already posted a placeholder message and put its ``ts`` on the
queue. As the runner streams, the kernel emits ``reply.update`` events and this
adapter turns each into a ``chat.update`` on that same message (a throttled live
edit), then writes the final text. This is the one external service the kernel
tests mock; everything else runs for real.

Everything Slack-shaped lives below ``emit``: the Web API method names, Block Kit
rendering, the assistant-thread "shimmer" caption, and the #530 transport
fallback. The kernel above it knows only ``ReplyEvent`` + ``ReplyRoute``.

**A per-turn endpoint is honored only at the CONFIGURED Slack origin** (D4.4).
Before ADR-0096 phase 2 this class built ``AsyncWebClient(token=self._token,
base_url=<whatever the turn named>)``, so a turn carrying an attacker's endpoint
captured the platform bot token. An endpoint whose origin differs from
``slack_api_base_url`` (or from real Slack when that is unset) is now refused
with ``UntrustedSlackEndpointError`` before any request leaves the process.

The dev/CLI stub, whose host and port the single ``slack_api_base_url`` cannot
also name, is admitted by an EXPLICITLY CONFIGURED operator override
(``CURIE_SLACK_TRUSTED_ORIGINS``), never by a wire-supplied origin: config the
operator typed is trusted, a URL a turn carried is not.
"""

from __future__ import annotations

import asyncio
import hashlib
import logging
import re
import uuid
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import replace
from typing import Any, TypeVar, cast
from urllib.parse import urlsplit

import aiohttp
from aci_protocol.turn import DEFAULT_IDENTITY, slack_speaking_identity
from channel_protocol import ConfirmIntent, OutboundMessage, ProgressCard, ProgressMilestone
from channel_protocol.reply import (
    NavAffordance,
    PlainNotice,
    ReplyAck,
    ReplyEvent,
    ReplyPost,
    ReplyUpdate,
    SettledOutcome,
    TurnCompleted,
    TurnStatus,
)
from curie_telemetry import record_metric
from slack_sdk.errors import SlackApiError
from slack_sdk.web.async_client import AsyncWebClient
from slack_sdk.web.async_slack_response import AsyncSlackResponse

from ..reply_errors import (
    InvalidReplyTargetError,
    PublicChannelUnverifiedError,
    UnconfiguredSlackIdentityError,
    UntrustedSlackEndpointError,
)
from ..reply_route import ReplyRoute
from ..reply_transport import redacted_endpoint
from .approval_actions import parse_decision_time
from .blocks import (
    _reply_from_message,
    _slack_escaped,
    approval_card,
    chunk,
    expired_approval_card,
    parse_reply,
    progress_card,
    progress_milestone,
    render,
    resolved_approval_card,
    to_blocks,
    withdrawn_approval_card,
)
from .navigation import ReplyNavigation
from .slack_text import split_answer, split_verbatim_answer, verbatim_rich_text


def _plain_payload(text: str) -> tuple[str, list[dict[str, Any]]]:
    escaped = _slack_escaped(text)
    parts = split_verbatim_answer(text, max_bytes=500)
    if len(parts) > 50:
        raise ValueError("plain reply exceeds Slack block limit")
    return escaped, [
        {
            "type": "section",
            "text": {"type": "plain_text", "text": _slack_escaped(part.content), "emoji": False},
        }
        for part in parts
    ]


def _notice_blocks(notice: PlainNotice) -> list[dict[str, Any]]:
    if notice.user_id is None:
        return _plain_payload(notice.text())[1]
    return [
        {
            "type": "rich_text",
            "elements": [
                {
                    "type": "rich_text_section",
                    "elements": [
                        {"type": "text", "text": _slack_escaped(notice.before)},
                        {"type": "user", "user_id": notice.user_id},
                        {"type": "text", "text": _slack_escaped(notice.after)},
                    ],
                }
            ],
        }
    ]


logger = logging.getLogger(__name__)

_T = TypeVar("_T")

_reply_sleep = asyncio.sleep

# Resend budget for a part Slack refused with msg_too_long. The stored form can
# grow past the bytes sent (`&` stored as `&amp;` is 5 bytes for 1), and 5 x 800 = 4,000.
_MSG_TOO_LONG_RESEND_BYTES = 800
# Sent in place of a smaller part Slack also refused, so the reply still completes.
MSG_TOO_LONG_NOTICE = (
    "Slack refused part of this reply as too long (msg_too_long), so that part is not shown here."
)


async def _rate_limited_call[T](call: Callable[[], Awaitable[T]], operation: str) -> T:
    # A 429 is a rejected request, unlike an ambiguous network response. Retry
    # the same operation/key at most twice, honoring Slack's Retry-After:
    # https://docs.slack.dev/apis/web-api/rate-limits/
    for attempt in range(3):
        try:
            return await call()
        except SlackApiError as exc:
            if _slack_retry_class(exc) != "rate-limit" or attempt == 2:
                raise
            response = exc.response
            headers = getattr(response, "headers", None)
            if headers is None and isinstance(response, Mapping):
                headers = response.get("headers", {})
            retry_after = next(
                (value for key, value in (headers or {}).items() if key.lower() == "retry-after"),
                "1",
            )
            try:
                delay = max(1.0, float(retry_after))
            except (TypeError, ValueError):
                raise exc from None
            if not 1.0 <= delay <= 30.0:
                # Keep the durable completion owed instead of holding a worker
                # indefinitely on an unbounded or malformed provider delay.
                raise
            _record_reply_retry(operation, "rate-limit")
            await _reply_sleep(delay)
    raise AssertionError("unreachable retry budget")


def _record_reply_retry(operation: str, retry_class: str) -> None:
    record_metric(
        "curie.reply.retry",
        attributes={
            "service.name": "curie-worker",
            "operation": operation,
            "role": "client",
            "retry_class": retry_class,
        },
    )


def _slack_error_code(exc: SlackApiError) -> object | None:
    """The ``error`` field Slack answered with, or None when it named none."""

    response = getattr(exc, "response", None)
    if isinstance(response, Mapping):
        return response.get("error")
    if response is not None:
        try:
            error: object | None = response.get("error")
        except (AttributeError, TypeError):
            return None
        return error
    return None


def _slack_retry_class(exc: SlackApiError) -> str:
    """Classify the one retry this adapter actually performs after rejection."""

    response = getattr(exc, "response", None)
    status_code = getattr(response, "status_code", None)
    if isinstance(response, Mapping):
        status_code = response.get("status_code", status_code)
    error = _slack_error_code(exc)
    return (
        "rate-limit"
        if status_code == 429 or error in {"ratelimited", "rate_limited"}
        else "block-fallback"
    )


# The SDK's own default base URL, which is the trusted origin when the worker
# configures none. Kept as a literal so the trust check has a concrete origin to
# compare against rather than "whatever the SDK happens to pick".
REAL_SLACK_BASE_URL = "https://slack.com/api/"

_DEFAULT_PORTS = {"http": 80, "https": 443}

# A trusted origin: scheme, host, and either a port that must match exactly or
# ``None``, which matches ANY port on that scheme+host (the dev/CLI stub's
# ephemeral port, see ``_configured_origins``).
_TrustedOrigin = tuple[str, str, int | None]


# Slack names a thread by its parent message's timestamp: `<seconds>.<micros>`.
_SLACK_TS = re.compile(r"^\d+\.\d+$")

# A Slack user id (``U...``, or ``W...`` on Enterprise Grid). Posting a card to
# one opens the user's App Home DM, which is how the worker delivers an approver
# DM card (ADR 0272 decision 2); it is the only top-level approval card whose
# address is a user id.
_SLACK_USER_ID = re.compile(r"^[UW][A-Z0-9]{8,}$")


def _thread_ts(conversation_id: str | None) -> str | None:
    """The Slack thread this conversation id names, or None when it names none.

    ``ReplyTarget.conversation_id`` is "in the channel's own terms"
    (``channel_protocol.reply``), and for a Slack-ingress turn those terms are the
    parent message's ts -- which is why it used to be passed straight through as
    ``thread_ts``.

    A TRIGGERED turn's conversation id is not a ts. ``POST /hooks/{agent}/{name}``
    mints ``hook:<agent>:<name>``, deliberately disjoint from Slack thread ids so a
    hook can never land inside a human conversation. Sent as ``thread_ts`` that
    string makes Slack refuse the entire delivery with ``invalid_thread_ts``, and it
    does so AFTER the turn has run: the work is done, the money is spent, and the
    answer is dropped on the floor.

    So anything that is not a timestamp names no thread. The reply then posts at
    channel level and the ts it mints becomes the ``reply_ref`` the rest of the turn
    edits, which is the placeholder-less path ADR-0079 already describes.
    """

    if conversation_id is None or not _SLACK_TS.match(conversation_id):
        return None
    return conversation_id






def _missing_token(identity: str) -> str:
    return (
        f"no Slack bot token is configured on this worker for identity {identity!r}; "
        "refusing to reply as another bot"
    )


def _origin(url: str) -> tuple[str, str, int]:
    """Scheme + host + port, so two URLs at different PATHS compare equal."""
    parts = urlsplit(url)
    scheme = parts.scheme.lower()
    port = parts.port or _DEFAULT_PORTS.get(scheme, 0)
    return scheme, (parts.hostname or "").lower(), port


def _configured_origins(origins: Sequence[str]) -> set[_TrustedOrigin]:
    """Configured dev origins as (scheme, host, port-or-None) triples.

    An entry that names a PORT keeps it and is matched exactly. An entry that
    omits the port (``http://host.docker.internal``) carries ``None``, which
    trusts any port on that scheme and host. The CLI stub uses an EPHEMERAL
    callback port by default for ``cluster message``, so an operator must use a
    portless origin such as ``http://10.0.0.7`` for a LAN or kind callback host
    to admit the kernel assigned port. This is dev only because it trusts every
    port on that exact host. Leave the override empty in production.
    """
    configured: set[_TrustedOrigin] = set()
    for raw in origins:
        if not raw:
            continue
        parts = urlsplit(raw)
        configured.add((parts.scheme.lower(), (parts.hostname or "").lower(), parts.port))
    return configured


def _nav_pack(nav: NavAffordance | None) -> ReplyNavigation | None:
    """The wire affordance in the renderer's own vocabulary.

    ``blocks.render`` (and ``ensure_hub_button`` under it) is the platform-owned
    append policy and speaks ``ReplyNavigation``; the wire owns ``NavAffordance`` because
    ``behaviorpacks`` cannot cross into ``channel_protocol`` (finding 16). The
    map is here, at the render call, so the disabled form stays "absent on the
    wire" rather than "a pack with a false flag".
    """
    if nav is None:
        return None
    return ReplyNavigation(enabled=True, hub_label=nav.label, hub_command=nav.command)


def _adopt_posted_ts(response: Mapping[str, Any] | AsyncSlackResponse | None) -> str | None:
    """The ts of the message a ``chat.postMessage`` answered with, or None.

    Every create reads its answer here. On 2026-09-29, exact candidate
    ``0b26aa3e3bd5d0663267e4393030200d88ece156`` ran
    ``test_live_slack_client_msg_id_dedupes_an_ambiguous_retry`` against real
    Slack: the second ``chat.postMessage`` carrying the accepted
    ``client_msg_id`` answered ``ok: true`` with the first message's ``ts``.
    The thread contained one card and one fresh-key milestone. The redacted
    durable record is above that test. An error still never reaches here,
    because the SDK raises ``SlackApiError`` out of
    ``_post_with_block_fallback`` and the delivery is retried under the same
    key.

    ``None`` is the best-effort swallow (#708): nothing was delivered, so there
    is no ts to adopt.
    """
    if response is None:
        return None
    ts = response.get("ts")
    return str(ts) if ts else None


def _posted_channel(response: Mapping[str, Any] | AsyncSlackResponse | None) -> str | None:
    """The conversation a top-level ``chat.postMessage`` landed in, or None.

    Provider contract: https://docs.slack.dev/reference/methods/chat.postMessage/
    A post whose ``channel`` is a user id begins a conversation in that user's
    App Home, and the response's ``channel`` names that DM (``D...``), not the
    user id posted to (ADR 0272 decision 2). Read for every top-level post; a
    caller that needs a DM id checks its shape itself.
    """
    if response is None:
        return None
    channel = response.get("channel")
    return channel if isinstance(channel, str) and channel else None


async def _post_with_block_fallback(
    client: AsyncWebClient,
    *,
    channel: str,
    text: str,
    blocks: list[dict[str, Any]] | None,
    thread_ts: str | None,
    client_msg_id: str | None = None,
    allow_block_fallback: bool = True,
) -> AsyncSlackResponse:
    try:
        if blocks is not None:
            return await client.chat_postMessage(
                channel=channel,
                text=text,
                blocks=blocks,
                thread_ts=thread_ts,
                client_msg_id=client_msg_id,
            )
        return await client.chat_postMessage(
            channel=channel,
            text=text,
            thread_ts=thread_ts,
            client_msg_id=client_msg_id,
        )
    except SlackApiError as exc:
        if _slack_retry_class(exc) == "rate-limit":
            raise
        if blocks is None or not allow_block_fallback:
            raise
        logger.warning("chat_postMessage with blocks rejected; retrying text-only")
        return await client.chat_postMessage(
            channel=channel,
            text=text,
            thread_ts=thread_ts,
            client_msg_id=client_msg_id,
        )


# "Unreachable" reply-endpoint errors (#530): the endpoint's HOST did not answer
# -- a dead CLI stub whose process exited, a wrong port, a network drop. These are
# aiohttp transport errors and asyncio timeouts, NOT SlackApiError: a SlackApiError
# means the endpoint IS reachable and answered with an error (auth/channel), which
# must keep its own text-only fallback and must NOT trigger a transport fallback.
UNREACHABLE_REPLY_ERRORS: tuple[type[BaseException], ...] = (
    aiohttp.ClientError,
    asyncio.TimeoutError,
)


class _PublicLookupUnavailable(aiohttp.ClientConnectionError):
    """The transport failed before Slack received a provider write."""


async def _verify_public_channel(client: AsyncWebClient, channel: str) -> None:
    try:
        auth = await _rate_limited_call(client.auth_test, "auth.test")
        info = await _rate_limited_call(
            lambda: client.conversations_info(channel=channel), "conversations.info"
        )
    except UNREACHABLE_REPLY_ERRORS:
        raise _PublicLookupUnavailable("factory_public_lookup_unavailable") from None
    except SlackApiError:
        raise PublicChannelUnverifiedError("factory_public_channel_unverified") from None
    team = auth.get("team_id")
    facts = info.get("channel")
    if (
        auth.get("ok") is not True
        or info.get("ok") is not True
        or not isinstance(team, str)
        or not team
        or not isinstance(facts, dict)
        or facts.get("id") != channel
        or facts.get("context_team_id") != team
        or facts.get("is_channel") is not True
        or any(
            facts.get(flag) is not False
            for flag in (
                "is_private",
                "is_group",
                "is_im",
                "is_mpim",
                "is_shared",
                "is_org_shared",
                "is_ext_shared",
                "is_pending_ext_shared",
                "is_archived",
            )
        )
    ):
        raise PublicChannelUnverifiedError("factory_public_channel_unverified")


class SlackReplyAdapter:
    """A ``ReplySink`` backed by the Slack Web API (chat.update).

    The constructor ``base_url`` is the worker's DEFAULT reply endpoint AND the
    only trusted Slack origin: unset leaves the SDK default (real Slack); set
    points the default at an explicitly configured dev stub. A turn may override
    the PATH within that origin (issue #19), so replies route back to the ingress
    that enqueued the turn instead of a single worker-global endpoint, but an
    endpoint at any other origin is refused (D4.4). One ``AsyncWebClient`` is
    built and cached per distinct ``(identity, base URL)`` pair (ADR-0168
    decision 5), since the SDK binds both the token and the endpoint at client
    construction.
    """

    def __init__(
        self,
        token: str,
        *,
        identity_tokens: Mapping[str, str] | None = None,
        base_url: str | None = None,
        trusted_origins: Sequence[str] = (),
    ) -> None:
        # The positional token is ``default``'s, so every existing caller keeps
        # its meaning; the map adds the named identities (``slack_tokens``).
        self._tokens: dict[str, str] = {**(identity_tokens or {}), DEFAULT_IDENTITY: token}
        # Normalize "" to None so the default and an explicit-empty override map to
        # the same (real-Slack) client.
        self._default_base_url = base_url or None
        # The configured Slack origin is always trusted. ``trusted_origins`` adds
        # the OPERATOR-CONFIGURED dev origins (``CURIE_SLACK_TRUSTED_ORIGINS``):
        # the CLI's throwaway stub is reached on a host and port the worker's
        # single ``slack_api_base_url`` cannot also name (``local message``
        # advertises ``host.docker.internal``, ``cluster message`` a routable
        # host), so without this the dev/CLI loop is refused. It is a WORKER
        # CONFIG value and never wire-supplied, which is the whole distinction
        # D4.4 rests on: an origin an operator typed, not one a turn named.
        # The configured default is ALWAYS matched exactly, port included: it is
        # a full base URL, and reading it as "any port on slack.com" would widen
        # the production origin.
        trusted: set[_TrustedOrigin] = {_origin(self._default_base_url or REAL_SLACK_BASE_URL)}
        trusted.update(_configured_origins(trusted_origins))
        self._trusted_origins = frozenset(trusted)
        self._clients: dict[tuple[str, str | None], AsyncWebClient] = {}

    def undeliverable_reason(self, kind: str, route: ReplyRoute) -> str | None:
        """Why this adapter cannot speak on ``route``, or None when it can."""

        identity = slack_speaking_identity("slack", route.adapter, route.endpoint)
        return None if identity in self._tokens else _missing_token(identity)

    def edits_in_place(self, kind: str, route: ReplyRoute) -> bool:
        """Slack's update edits a message its reader already sees (ADR-0168 decision 6)."""

        return True

    async def emit(
        self,
        event: ReplyEvent,
        *,
        route: ReplyRoute,
        best_effort_unreachable: bool = False,
    ) -> ReplyAck:
        """Render one neutral event as the Slack call that expresses it.

        ``turn.completed`` has no Slack expression and deliberately sends
        nothing: on Slack the edited message IS the delivery, so a completion
        signal would be a second, contentless message in the thread. The event
        exists for channels (email) whose reply is only sent at the end.

        A reply wire 1.3 replace edit and a 1.3 audience post are checked
        before progress. A body carrying ``progress`` (reply wire 1.1) is
        ADR-0130's Slack adapter path, checked before the answer and the
        approval card; the worker README's "How the Slack adapter renders
        progress" is its contract. A create carrying a ``delivery_id``
        passes it as ``client_msg_id``.
        """
        endpoint = route.endpoint
        identity = slack_speaking_identity("slack", route.adapter, endpoint)
        target = event.target
        if getattr(route, "factory_public", False):
            return await self._public_reply(event, endpoint=endpoint, identity=identity)
        if isinstance(event, TurnStatus):
            await self._set_status(
                channel=target.address,
                thread_ts=_thread_ts(target.conversation_id) or "",
                status=event.status,
                endpoint=endpoint,
                identity=identity,
            )
            return ReplyAck(ref=None)
        if isinstance(event, ReplyUpdate):
            if event.message_mode == "replace":
                # A 1.3 replace edit. Checked before progress and before the
                # approval settle path: it rewrites target.reply_ref with the
                # generic message blocks and never an approval card.
                reply_ref = target.reply_ref
                message = event.message
                if reply_ref is None or message is None:
                    raise ValueError(
                        "reply wire 1.3 replace edit needs the posted message's reply_ref"
                    )
                await self._replace_message(
                    channel=target.address,
                    ts=reply_ref,
                    message=message,
                    endpoint=endpoint,
                    best_effort_unreachable=best_effort_unreachable,
                    identity=identity,
                )
                return ReplyAck(ref=reply_ref)
            if event.progress is not None:
                # A card edit (ADR-0130). Checked before everything else: it
                # carries no text or message, so the answer path would blank the
                # card, and it is never an approval card being settled.
                if target.reply_ref is None:
                    raise ValueError(
                        "reply.update carrying progress needs the progress card's "
                        "reply_ref to edit; got none"
                    )
                await self._update_progress(
                    channel=target.address,
                    ts=target.reply_ref,
                    card=event.progress,
                    endpoint=endpoint,
                    best_effort_unreachable=best_effort_unreachable,
                    identity=identity,
                )
                return ReplyAck(ref=target.reply_ref)
            if event.message is not None:
                # Settling an ALREADY-POSTED platform message (an approval card).
                # Its ref is the card's own ts, minted by the earlier reply.post,
                # so a null here is a caller bug rather than a placeholder-less
                # turn -- there is no message to settle. Say so instead of sending
                # chat.update with an empty ts, which Slack rejects with an error
                # naming neither the card nor the turn.
                if target.reply_ref is None:
                    raise ValueError(
                        "reply.update carrying a message needs the posted message's "
                        "reply_ref to settle; got none"
                    )
                await self._update_message(
                    channel=target.address,
                    ts=target.reply_ref,
                    message=event.message,
                    endpoint=endpoint,
                    settled=event.settled,
                    identity=identity,
                )
                return ReplyAck(ref=target.reply_ref)
            ref = await self._deliver_answer(
                event,
                endpoint=endpoint,
                identity=identity,
                best_effort_unreachable=best_effort_unreachable,
            )
            return ReplyAck(ref=ref)
        if isinstance(event, ReplyPost):
            if event.audience_user is not None:
                # A 1.3 private post. Checked before progress and before the
                # approval card post. Only audience_user sees it.
                ref = await self._post_audience(
                    channel=target.address,
                    user=event.audience_user,
                    thread_ts=_thread_ts(target.conversation_id),
                    message=event.message,
                    endpoint=endpoint,
                    best_effort_unreachable=best_effort_unreachable,
                    identity=identity,
                )
                return ReplyAck(ref=ref)
            if event.progress is not None:
                # A card's first revision or a milestone (ADR-0130): its own
                # Block Kit, never the approval card, keyed by its delivery_id.
                ref = await self._post_progress(
                    channel=target.address,
                    progress=event.progress,
                    thread_ts=_thread_ts(target.conversation_id),
                    client_msg_id=event.delivery_id,
                    endpoint=endpoint,
                    best_effort_unreachable=best_effort_unreachable,
                    identity=identity,
                )
                return ReplyAck(ref=ref)
            return await self._post(
                channel=target.address,
                message=event.message,
                requested_by=event.requested_by,
                plain_text=event.text_mode == "plain",
                thread_ts=_thread_ts(target.conversation_id),
                endpoint=endpoint,
                identity=identity,
                delivery_id=event.delivery_id,
            )
        if isinstance(event, TurnCompleted):
            return ReplyAck(ref=None)
        raise AssertionError(f"unmodelled reply event {event!r}")

    def _is_trusted(self, endpoint: str) -> bool:
        """Is this endpoint's ORIGIN one the operator configured as trusted?

        Two lookups because a configured entry that named no port is stored with
        ``None`` and trusts every port on its scheme+host.
        """
        scheme, host, port = _origin(endpoint)
        return (scheme, host, port) in self._trusted_origins or (
            scheme,
            host,
            None,
        ) in self._trusted_origins

    async def verify_public_channel(self, identity: str, channel: str) -> bool:
        try:
            await _verify_public_channel(self._client_for(None, identity), channel)
        except PublicChannelUnverifiedError:
            return False
        return True

    async def _public_reply(
        self, event: ReplyEvent, *, endpoint: str | None, identity: str
    ) -> ReplyAck:
        target = event.target
        message: OutboundMessage | None
        edit_ref: str | None = None
        if isinstance(event, ReplyPost) and event.audience_user is None and event.progress is None:
            message = event.message
        elif (
            isinstance(event, ReplyUpdate) and event.message_mode == "replace" and target.reply_ref
        ):
            message = event.message
            edit_ref = target.reply_ref
        else:
            raise InvalidReplyTargetError("invalid_public_reply")
        if message is None:
            raise InvalidReplyTargetError("invalid_public_reply")
        channel = target.address
        blocks = to_blocks(_reply_from_message(message))

        async def send(client: AsyncWebClient) -> str | None:
            await _verify_public_channel(client, channel)
            if edit_ref is not None:
                await client.chat_update(
                    channel=channel, ts=edit_ref, text=message.text, blocks=blocks
                )
                return edit_ref
            sent = await client.chat_postMessage(
                channel=channel,
                thread_ts=_thread_ts(target.conversation_id),
                text=message.text,
                blocks=blocks,
                client_msg_id=event.delivery_id if isinstance(event, ReplyPost) else None,
            )
            return _adopt_posted_ts(sent)

        try:
            ref = await self._with_transport_fallback(
                endpoint,
                send,
                describe="factory_public_reply",
                operation="update" if edit_ref is not None else "post",
                identity=identity,
            )
        except _PublicLookupUnavailable:
            raise PublicChannelUnverifiedError("factory_public_channel_unverified") from None
        return ReplyAck(ref=ref)

    def _client_for(self, endpoint: str | None, identity: str = DEFAULT_IDENTITY) -> AsyncWebClient:
        """The cached client for this turn's endpoint, or the worker default.

        A per-turn ``endpoint`` overrides the default; ``None`` (or empty) uses the
        default. Clients are cached per ``(identity, base URL)`` because the SDK
        binds both the token and the endpoint at construction, so this never
        rebuilds a client for a repeat identity and endpoint.

        An endpoint outside the configured Slack origin raises here, which is the
        single choke point every Slack call passes through -- so the refusal lands
        before the transport fallback, before any retry, and before any request
        leaves the process with the platform bot token attached (D4.4).

        ``identity`` picks the bot token (ADR-0168 decision 5), and one this
        worker holds none for raises before any request.
        """
        if endpoint and not self._is_trusted(endpoint):
            raise UntrustedSlackEndpointError(
                f"refusing to send the Slack bot token to {redacted_endpoint(endpoint)}: its "
                f"origin is neither the configured Slack origin "
                f"{redacted_endpoint(self._default_base_url or REAL_SLACK_BASE_URL)} "
                "nor a configured "
                "trusted dev origin (CURIE_SLACK_TRUSTED_ORIGINS)"
            )
        token = self._tokens.get(identity)
        if token is None:
            raise UnconfiguredSlackIdentityError(_missing_token(identity))
        base_url = endpoint or self._default_base_url
        key = (identity, base_url)
        client = self._clients.get(key)
        if client is None:
            # ``retry_handlers=[]`` disables the SDK's own connection-error
            # retry, because THIS class already owns the retry policy for an
            # unreachable endpoint: ``_with_transport_fallback`` re-sends on the
            # configured default (#530). Leaving the SDK's handler in place
            # re-dials the target we have just learned is dead before our
            # fallback gets a turn, so every dead-stub reply pays a doubled
            # attempt and the fallback lands one round trip later. A transient
            # blip against a reachable Slack still reclaims and retries at the
            # delivery layer, loudly and bounded (ADR-0039).
            client = (
                AsyncWebClient(token=token, base_url=base_url, retry_handlers=[])
                if base_url
                else AsyncWebClient(token=token, retry_handlers=[])
            )
            self._clients[key] = client
        return client

    async def _with_transport_fallback(
        self,
        endpoint: str | None,
        op: Callable[[AsyncWebClient], Awaitable[_T]],
        *,
        describe: str,
        operation: str,
        best_effort_unreachable: bool = False,
        identity: str = DEFAULT_IDENTITY,
    ) -> _T:
        """Run ``op`` against this turn's endpoint, falling back to the worker
        DEFAULT transport when that endpoint is UNREACHABLE (#530).

        The motivating case: an approval turn resumed long after the original
        ``local``/``cluster message`` command exited finalizes against the reply
        endpoint persisted on the durable ``Approval`` -- the CLI's throwaway stub,
        now dead. Rather than let the connection error propagate (and dead-letter
        the resume, losing the reply), retry the same call on the default transport.

        Guarded so a reply is never misdirected: the fallback fires only when the
        failing target was a real per-turn ``endpoint`` AND a default is configured
        AND it differs from that endpoint. A ``SlackApiError`` (endpoint reachable,
        call rejected) is not an unreachability and is never caught here.

        ``best_effort_unreachable`` (#708) covers the pure-offline case: on a
        resume turn (kernel gates it via ``_is_approval_resume``) whose reply
        endpoint is dead and where there is genuinely NO default configured at all
        (``self._default_base_url is None`` -- the pure-offline local loop), log
        and RETURN instead of re-raising, so the resolved approval's
        already-executed turn ACKs instead of dead-lettering. The reply is still
        durably captured in the transcript, so it is not lost. When a default IS
        configured, the swallow never fires: a per-turn endpoint takes the #530
        default fallback above, and a reply already targeting the configured
        default that is unreachable is a genuine outage that stays LOUD.

        Best-effort delivery intentionally covers BOTH resume flavors -- the
        ``[approval resolved]`` resolve path and the ``[approval expired]`` expiry
        path -- because both carry the same ``approval-<id>-resolved`` event_id the
        kernel matches with ``_is_approval_resume``. That shared coverage is
        deliberate and plan-ratified, not an oversight.
        """
        primary = self._client_for(endpoint, identity)
        resolved = endpoint or self._default_base_url
        has_distinct_default = bool(
            endpoint and self._default_base_url and resolved != self._default_base_url
        )
        try:
            return await _rate_limited_call(lambda: op(primary), operation)
        except UNREACHABLE_REPLY_ERRORS as exc:
            if has_distinct_default:
                _record_reply_retry(operation, "transport-fallback")
                logger.warning(
                    "%s: reply endpoint %s is unreachable (%s); falling back to the "
                    "default Slack transport",
                    describe,
                    redacted_endpoint(endpoint),
                    exc,
                )
                return await _rate_limited_call(
                    lambda: op(self._client_for(None, identity)), operation
                )
            # The best-effort swallow (#708) fires ONLY in the pure-offline case
            # where there is genuinely NO configured default transport at all
            # (``self._default_base_url is None``). It must NOT key off
            # ``not has_distinct_default``: that is also False when the reply is
            # going over a CONFIGURED default (``endpoint`` is None or equals the
            # default), where the target is a real, reachable-in-principle Slack.
            # An unreachable-class error there is a genuine transient OUTAGE that
            # must stay LOUD (raise -> reclaim -> retry per ADR-0039), never be
            # silently swallowed and acked. A resumed turn that then hits ANOTHER
            # approval gate or fails posts via ``_pause_for_approval``/``_escalate``
            # with ``best_effort_unreachable=False`` and therefore stays loud
            # (dead-letters) even in this offline loop -- a second approval card or
            # an escalation must never be silently dropped; surfacing via
            # dead-letter is correct, and completing those offline is out of scope
            # for #708.
            if best_effort_unreachable and self._default_base_url is None:
                logger.warning(
                    "%s: reply endpoint %s is unreachable (%s) with no default "
                    "transport; completing the resume turn best-effort without "
                    "delivering the reply",
                    describe,
                    redacted_endpoint(endpoint),
                    exc,
                )
                return cast(_T, None)
            raise

    async def _deliver_answer(
        self,
        event: ReplyUpdate,
        *,
        endpoint: str | None,
        identity: str,
        best_effort_unreachable: bool,
    ) -> str | None:
        """Ack only after sequential delivery; retries keep the same create keys."""
        target = event.target
        notice = event.plain_notice
        plain_text = event.text_mode == "plain" and notice is None
        verbatim = event.text_mode == "verbatim"
        if notice is not None:
            source = event.text or ""
            base = source[: -len(notice.text())]
            if base.endswith("\n\n"):
                base = base[:-2]
            rendered, blocks = render(base, _nav_pack(event.nav)) if base else ("", None)
            parts = split_answer(rendered)
            structured = parse_reply(base) if base else None
        elif verbatim or plain_text:
            rendered = event.text or ""
            blocks = None
            parts = (
                split_verbatim_answer(rendered, max_bytes=500)
                if plain_text
                else split_verbatim_answer(rendered)
            )
            structured = None
        else:
            rendered, blocks = render(event.text or "", _nav_pack(event.nav))
            parts = split_answer(rendered)
            structured = parse_reply(event.text or "")
        ref = target.reply_ref
        thread = _thread_ts(target.conversation_id) or ref
        digest = hashlib.sha256(rendered.encode()).hexdigest()
        # A wire 1.0 placeholder-less create retains its historical unkeyed
        # behavior. Wire 1.1 uses the event's stable turn delivery identity.
        seed = event.delivery_id or ref
        posted_any = False

        def create_key(
            index: int, sub_index: int | None = None, *, notice: bool = False
        ) -> str | None:
            if seed is None:
                return None
            name = f"curie-answer:{identity}:{target.address}:{seed}:{digest}:{index}"
            if sub_index is not None:
                name += f":{sub_index}"
            if notice:
                name += ":notice"
            return str(uuid.uuid5(uuid.NAMESPACE_URL, name))

        async def send(
            payload: tuple[str, list[dict[str, Any]] | None],
            *,
            index: int,
            key: str | None,
            slot: bool,
        ) -> bool:
            """Edit the placeholder or create one message; False is the best-effort swallow."""
            nonlocal ref, thread, posted_any
            if slot and index == 0 and target.reply_ref is not None:
                await self._update(
                    channel=target.address,
                    ts=target.reply_ref,
                    text="",
                    payload=payload,
                    endpoint=endpoint,
                    identity=identity,
                    best_effort_unreachable=best_effort_unreachable,
                    allow_block_fallback=not (verbatim or plain_text or notice is not None),
                )
                return True
            if posted_any:
                # Slack generally admits one message per second per channel.
                await _reply_sleep(1.0)
            posted_any = True
            posted = await self._post_text(
                channel=target.address,
                thread_ts=thread,
                text="",
                payload=payload,
                endpoint=endpoint,
                identity=identity,
                best_effort_unreachable=best_effort_unreachable,
                client_msg_id=key,
                allow_block_fallback=not (verbatim or plain_text or notice is not None),
            )
            if posted is None:
                return False
            if slot and index == 0:
                ref = posted
                if thread is None:
                    thread = posted
            return True

        def text_payload(text: str) -> tuple[str, list[dict[str, Any]] | None]:
            if plain_text:
                return _plain_payload(text)
            return (text, [verbatim_rich_text(text)]) if verbatim else (text, None)

        for index, part in enumerate(parts):
            payload = (part.text, blocks if len(parts) == 1 else None)
            if plain_text:
                payload = _plain_payload(part.content)
            elif verbatim:
                # ADR 0250: an ordinary rich text section keeps every character
                # and line break without drawing the answer as a code box.
                payload = (part.content, [verbatim_rich_text(part.content)])
            if structured is not None and len(parts) > 1:
                last = index == len(parts) - 1
                payload = (
                    part.text,
                    to_blocks(
                        replace(
                            structured,
                            text=part.text,
                            status=structured.status if index == 0 else None,
                            header=structured.header if index == 0 else None,
                            fields=structured.fields if index == 0 else [],
                            footer=structured.footer if last else None,
                            buttons=structured.buttons if last else [],
                            links=structured.links if last else [],
                            action_prompt=structured.action_prompt if last else None,
                        ),
                        _nav_pack(event.nav) if last else None,
                    ),
                )
            if notice is not None and index == len(parts) - 1:
                body_text, body_blocks = payload
                if body_blocks is None:
                    body_blocks = [
                        {"type": "section", "text": {"type": "mrkdwn", "text": piece}}
                        for piece in chunk(body_text)
                    ]
                notice_blocks = _notice_blocks(notice)
                if len(body_blocks) + len(notice_blocks) > 50:
                    raise ValueError("approval reply exceeds Slack block limit")
                notice_text = (
                    _slack_escaped(notice.before)
                    + (f"<@{notice.user_id}>" if notice.user_id else "")
                    + _slack_escaped(notice.after)
                )
                fallback = f"{body_text}\n\n{notice_text}" if body_text else notice_text
                payload = (fallback, [*body_blocks, *notice_blocks])
            key = event.delivery_id if index == 0 else create_key(index)
            try:
                if not await send(payload, index=index, key=key, slot=True):
                    return ref  # The existing approval-resume best-effort exception.
                continue
            except SlackApiError as exc:
                if notice is not None or _slack_error_code(exc) != "msg_too_long":
                    raise
            # Slack documents msg_too_long for both chat.update and
            # chat.postMessage. Resend this part losslessly as smaller parts:
            # the first keeps the refused part's slot, the rest are keyed creates.
            smaller = (
                split_verbatim_answer(part.content, max_bytes=_MSG_TOO_LONG_RESEND_BYTES)
                if verbatim or plain_text
                else split_answer(part.text, max_bytes=_MSG_TOO_LONG_RESEND_BYTES)
            )
            placeholder_update = index == 0 and target.reply_ref is not None
            for sub_index, sub in enumerate(smaller):
                # Every smaller post, piece 0 included, gets its own key. Slack
                # dedupes chat.postMessage on client_msg_id and answers ok with the
                # first message's ts even when the text differs, so reusing the
                # refused part's key would let a retry's full-part post dedupe onto
                # an already accepted piece 0 and skip the remaining pieces.
                sub_key = (
                    key if placeholder_update and sub_index == 0 else create_key(index, sub_index)
                )
                sub_slot = sub_index == 0
                try:
                    delivered = await send(
                        text_payload(sub.content if (verbatim or plain_text) else sub.text),
                        index=index,
                        key=sub_key,
                        slot=sub_slot,
                    )
                except SlackApiError as exc:
                    if _slack_error_code(exc) != "msg_too_long":
                        raise
                    logger.warning(
                        "Slack refused a smaller part of answer part %d as msg_too_long "
                        "for delivery %s; sending a notice in its place",
                        index,
                        event.delivery_id,
                    )
                    if not await send(
                        text_payload(MSG_TOO_LONG_NOTICE),
                        index=index,
                        # Own key: on retry the piece is refused again and its post
                        # must not dedupe onto a stored notice and look delivered.
                        key=create_key(index, sub_index, notice=True),
                        slot=sub_slot,
                    ):
                        return ref
                    break
                if not delivered:
                    return ref
        return ref

    async def _update(
        self,
        *,
        channel: str,
        ts: str,
        text: str,
        nav: NavAffordance | None = None,
        endpoint: str | None = None,
        best_effort_unreachable: bool = False,
        identity: str = DEFAULT_IDENTITY,
        payload: tuple[str, list[dict[str, Any]] | None] | None = None,
        allow_block_fallback: bool = True,
    ) -> None:
        # The runner emits Markdown; Slack renders mrkdwn. ``render`` converts to
        # mrkdwn and, if the reply carries a complete ``curie-reply`` block,
        # returns Block Kit to render instead -- keeping this dialect/structure
        # knowledge at the real-Slack seam, out of the kernel. A half-streamed or
        # malformed block falls back to text, so partials never show raw JSON.
        # ``nav`` (the agent's hub-button pack, threaded from the kernel) appends
        # the no-dead-ends hub button to a structured reply; None leaves it be.
        rendered_text, blocks = payload if payload is not None else render(text, _nav_pack(nav))

        async def op(client: AsyncWebClient) -> None:
            if blocks is not None:
                if not allow_block_fallback:
                    await client.chat_update(
                        channel=channel, ts=ts, text=rendered_text, blocks=blocks
                    )
                    return
                # Slack rejects the whole message if a block exceeds a limit we did
                # not clamp; fall back to a text-only update (on the SAME reachable
                # client) so the turn still completes and the stream entry is acked
                # instead of re-enqueuing the paid model turn.
                try:
                    await client.chat_update(
                        channel=channel, ts=ts, text=rendered_text, blocks=blocks
                    )
                except SlackApiError as exc:
                    if _slack_retry_class(exc) == "rate-limit":
                        raise
                    _record_reply_retry("update", _slack_retry_class(exc))
                    logger.warning(
                        "chat_update with blocks rejected for %s; retrying text-only", ts
                    )
                    await client.chat_update(channel=channel, ts=ts, text=rendered_text)
            else:
                await client.chat_update(channel=channel, ts=ts, text=rendered_text)

        await self._with_transport_fallback(
            endpoint,
            op,
            describe="chat_update",
            operation="update",
            best_effort_unreachable=best_effort_unreachable,
            identity=identity,
        )

    async def _post_text(
        self,
        *,
        channel: str,
        thread_ts: str | None,
        text: str,
        nav: NavAffordance | None = None,
        endpoint: str | None = None,
        best_effort_unreachable: bool = False,
        identity: str = DEFAULT_IDENTITY,
        client_msg_id: str | None = None,
        payload: tuple[str, list[dict[str, Any]] | None] | None = None,
        allow_block_fallback: bool = True,
    ) -> str | None:
        """Post this turn's reply as a NEW message and return its ts.

        The placeholder-less counterpart of :meth:`_update` (ADR-0079). A turn
        whose ingress preposted nothing has no message to edit, so the first
        reply has to create one; the ts handed back becomes the ``reply_ref``
        every later event in the same turn edits, which is what keeps a streamed
        job from posting one message per delta.

        Rendering is deliberately identical to ``_update`` -- same ``render``,
        same nav pack, same blocks-rejected text fallback -- so a job's reply and
        a mention's reply are the same message to a reader. Only the Slack verb
        differs.

        Args:
            channel: The Slack channel id.
            thread_ts: The thread to post into, or None for a channel-level post.
            text: The reply text, in the Markdown the runner emits.
            nav: The agent's hub-button pack, or None for no hub button.
            endpoint: Per-turn Slack API base URL override, or None for the default.
            best_effort_unreachable: Swallow an unreachable transport instead of raising.
            identity: The Slack identity whose token the call carries.
            client_msg_id: The body's reply wire 1.1 ``delivery_id`` (ADR-0130),
                or None for a 1.0 body, which keeps posting with no key.

        Returns:
            The ts of the posted message, or None when nothing was delivered.
        """
        rendered_text, blocks = payload if payload is not None else render(text, _nav_pack(nav))

        response = await self._with_transport_fallback(
            endpoint,
            lambda client: _post_with_block_fallback(
                client,
                channel=channel,
                text=rendered_text,
                blocks=blocks,
                thread_ts=thread_ts,
                client_msg_id=client_msg_id,
                allow_block_fallback=allow_block_fallback,
            ),
            describe="chat_postMessage",
            operation="post",
            best_effort_unreachable=best_effort_unreachable,
            identity=identity,
        )
        # The best-effort swallow returns None instead of a response when the
        # transport was unreachable and the caller opted into swallowing it. There
        # is no ts to adopt then, which is correct: nothing was delivered, so the
        # next event in this turn should post rather than edit a message that does
        # not exist.
        return _adopt_posted_ts(response)

    async def _post(
        self,
        *,
        channel: str,
        message: OutboundMessage,
        requested_by: str,
        plain_text: bool = False,
        thread_ts: str | None = None,
        endpoint: str | None = None,
        identity: str = DEFAULT_IDENTITY,
        delivery_id: str | None = None,
    ) -> ReplyAck:
        # Render the channel-neutral message into Block Kit HERE, below the seam
        # (ADR-0020): the kernel emits a Confirm intent, the Slack adapter turns it
        # into the approval card's Approve/Reject buttons. A message with no
        # interaction degrades to a plain text post (the mandatory text fallback).
        intent = message.interaction
        # A reply wire 1.1 delivery_id keys any other create (ADR-0130 d4).
        client_msg_id: str | None = delivery_id
        # Approval cards always have blocks. A plain post has them only when
        # the message carries links, so the type stays optional (#5720).
        text: str
        blocks: list[dict[str, Any]] | None
        if isinstance(intent, ConfirmIntent):
            # A 1.0 approval has no delivery_id, so it keeps its historical
            # approval UUID key. On 1.1, ADR-0130 d4 makes delivery_id the
            # externally visible operation's key; the approval UUID remains in
            # the structured action value where the CLI stub reads it.
            client_msg_id = delivery_id or intent.id
            text, blocks = approval_card(
                approval_id=intent.id,
                summary=message.text,
                requested_by=requested_by,
                # ADR-0020's semantic field, rendered by this adapter into the
                # note-dialog buttons (#1053). Reading it here rather than in the
                # kernel keeps the widget decision below the seam.
                allow_free_text=intent.allow_free_text,
                # ADR 0297: the acknowledgement control for a flagged preparation.
                source_revision=intent.source_revision,
            )
        elif plain_text:
            text, blocks = _plain_payload(message.text)
        else:
            # A plain post stays text-only. Links become URL buttons, which is
            # how a grant notice carries "Reconnect your Claude plan" (#5720).
            text = message.text
            blocks = to_blocks(_reply_from_message(message)) if message.links else None

        # A rejected Block Kit payload falls back to text-only, mirroring
        # ``update``: the card is the resolve UI, but a plain-text notice still
        # beats losing the message (the API resolve path works regardless).
        # Not for an approver DM card (ADR 0272 decision 2): a top-level approval
        # card addressed to a user id. Its buttons are the only way the selected
        # approver answers, and the worker registers the DM a post answers with,
        # so a buttonless DM would bind the approval to a card nobody can click.
        # The error propagates instead and the worker records a DM delivery
        # failure, including for an ambiguous ``internal_error``.
        dm_card = (
            isinstance(intent, ConfirmIntent)
            and thread_ts is None
            and _SLACK_USER_ID.fullmatch(channel) is not None
        )
        response = await self._with_transport_fallback(
            endpoint,
            lambda client: _post_with_block_fallback(
                client,
                channel=channel,
                text=text,
                blocks=blocks,
                thread_ts=thread_ts,
                client_msg_id=client_msg_id,
                allow_block_fallback=not (dm_card or plain_text),
            ),
            describe="chat_postMessage",
            operation="post",
            identity=identity,
        )
        return ReplyAck(
            ref=_adopt_posted_ts(response),
            channel=None if thread_ts else _posted_channel(response),
        )

    async def _post_progress(
        self,
        *,
        channel: str,
        progress: ProgressCard | ProgressMilestone,
        thread_ts: str | None,
        client_msg_id: str | None,
        endpoint: str | None = None,
        best_effort_unreachable: bool = False,
        identity: str = DEFAULT_IDENTITY,
    ) -> str | None:
        """Post a card's first revision or a milestone and return its ts.

        @spec ADR-0130 d4. ``client_msg_id`` is the body's ``delivery_id``, which
        the coordinator never re-mints for a retry, so Slack sees one key for
        every attempt at this post, the text-only fallback included.
        """
        if isinstance(progress, ProgressCard):
            text, blocks = progress_card(progress)
        else:
            text, blocks = progress_milestone(progress)
        response = await self._with_transport_fallback(
            endpoint,
            lambda client: _post_with_block_fallback(
                client,
                channel=channel,
                text=text,
                blocks=blocks,
                thread_ts=thread_ts,
                client_msg_id=client_msg_id,
            ),
            describe="chat_postMessage(progress)",
            operation="post",
            best_effort_unreachable=best_effort_unreachable,
            identity=identity,
        )
        return _adopt_posted_ts(response)

    async def _update_progress(
        self,
        *,
        channel: str,
        ts: str,
        card: ProgressCard,
        endpoint: str | None = None,
        best_effort_unreachable: bool = False,
        identity: str = DEFAULT_IDENTITY,
    ) -> None:
        """Rewrite the progress card at ``ts`` to this revision.

        @spec ADR-0130 d2, d5. The text-only fallback sends ``blocks=[]``:
        ``chat.update`` keeps a message's previous blocks when the call omits
        them, so omitting them would leave the stale card on screen.
        """
        text, blocks = progress_card(card)

        async def op(client: AsyncWebClient) -> None:
            try:
                await client.chat_update(channel=channel, ts=ts, text=text, blocks=blocks)
            except SlackApiError as exc:
                if _slack_retry_class(exc) == "rate-limit":
                    raise
                _record_reply_retry("update", _slack_retry_class(exc))
                logger.warning(
                    "progress card chat_update with blocks rejected for %s; retrying text-only",
                    ts,
                )
                await client.chat_update(channel=channel, ts=ts, text=text, blocks=[])

        await self._with_transport_fallback(
            endpoint,
            op,
            describe="chat_update(progress)",
            operation="update",
            best_effort_unreachable=best_effort_unreachable,
            identity=identity,
        )

    async def _replace_message(
        self,
        *,
        channel: str,
        ts: str,
        message: OutboundMessage,
        endpoint: str | None = None,
        best_effort_unreachable: bool = False,
        identity: str = DEFAULT_IDENTITY,
    ) -> None:
        """Replace one posted message with generic blocks.

        Provider contract: https://docs.slack.dev/reference/methods/chat.update/
        ``text`` is the plain ``message.text`` fallback, not mrkdwn. A Block Kit
        rejection retries once with ``blocks=[]``. ``chat.update`` keeps the
        previous blocks when the call omits them, so an empty list is what
        clears the old card. A rate limit still raises.
        """
        text = message.text
        blocks = to_blocks(_reply_from_message(message))

        async def op(client: AsyncWebClient) -> None:
            try:
                await client.chat_update(channel=channel, ts=ts, text=text, blocks=blocks)
            except SlackApiError as exc:
                if _slack_retry_class(exc) == "rate-limit":
                    raise
                _record_reply_retry("update", _slack_retry_class(exc))
                logger.warning("chat_update with blocks rejected for %s; retrying text-only", ts)
                await client.chat_update(channel=channel, ts=ts, text=text, blocks=[])

        await self._with_transport_fallback(
            endpoint,
            op,
            describe="chat_update",
            operation="update",
            best_effort_unreachable=best_effort_unreachable,
            identity=identity,
        )

    async def _post_audience(
        self,
        *,
        channel: str,
        user: str,
        thread_ts: str | None,
        message: OutboundMessage,
        endpoint: str | None = None,
        best_effort_unreachable: bool = False,
        identity: str = DEFAULT_IDENTITY,
    ) -> str | None:
        """Post one message only ``user`` can see, and return Slack's ``message_ts``.

        Provider contract: https://docs.slack.dev/reference/methods/chat.postEphemeral/
        ``thread_ts`` is ``_thread_ts`` of the target conversation id, so a
        non-timestamp id such as ``hook:<agent>:<name>`` posts at channel level
        instead of failing with ``invalid_thread_ts``. The ack is ``message_ts``,
        not ``ts``.
        """
        text = message.text
        blocks = to_blocks(_reply_from_message(message))

        async def op(client: AsyncWebClient) -> AsyncSlackResponse:
            kwargs: dict[str, Any] = {"channel": channel, "user": user, "text": text}
            if thread_ts is not None:
                kwargs["thread_ts"] = thread_ts
            try:
                return await client.chat_postEphemeral(**kwargs, blocks=blocks)
            except SlackApiError as exc:
                if _slack_retry_class(exc) == "rate-limit":
                    raise
                _record_reply_retry("post", _slack_retry_class(exc))
                logger.warning("chat_postEphemeral with blocks rejected; retrying text-only")
                return await client.chat_postEphemeral(**kwargs)

        response = await self._with_transport_fallback(
            endpoint,
            op,
            describe="chat_postEphemeral",
            operation="post",
            best_effort_unreachable=best_effort_unreachable,
            identity=identity,
        )
        if response is None:
            return None
        message_ts = response.get("message_ts")
        return str(message_ts) if message_ts else None

    async def _update_message(
        self,
        *,
        channel: str,
        ts: str,
        message: OutboundMessage,
        endpoint: str | None = None,
        settled: SettledOutcome | None = None,
        identity: str = DEFAULT_IDENTITY,
    ) -> None:
        # Render the settled approval card HERE, below the seam (ADR-0020): the
        # kernel hands the channel-neutral summary plus the semantic outcome, and
        # the adapter picks the Slack form. No decision means nobody made one,
        # which is the expiry form (#419); a decision means the resolved form
        # (#1084), rendered by the SAME function the dispatcher's click path is
        # pinned against, so an API resolve and a click settle a card alike. The
        # decision time rides the message's ``Decided`` field (ADR-0179).
        if settled is None or settled.decision is None:
            text, blocks = expired_approval_card(
                summary=message.text,
                requested_by=settled.requested_by if settled is not None else "",
            )
        elif settled.decision == "withdrawn":
            # The requester withdrew it (#6310): no resolver and no decision time.
            text, blocks = withdrawn_approval_card(
                summary=message.text, requested_by=settled.requested_by,
            )
        else:
            text, blocks = resolved_approval_card(
                summary=message.text,
                requested_by=settled.requested_by,
                decision=settled.decision,
                resolver=settled.resolver or "",
                note=settled.note,
                resolved_at=next(
                    (
                        parse_decision_time(item.value)
                        for item in message.fields if item.label == "Decided"
                    ),
                    None,
                ),
            )

        # A rejected Block Kit payload falls back to text-only, mirroring
        # ``post``/``update``: disabling the card is best-effort, but a plain-text
        # expiry notice still beats leaving live-looking buttons.
        async def op(client: AsyncWebClient) -> None:
            try:
                await client.chat_update(channel=channel, ts=ts, text=text, blocks=blocks)
            except SlackApiError as exc:
                if _slack_retry_class(exc) == "rate-limit":
                    raise
                logger.warning(
                    "card chat_update with blocks rejected for %s; retrying text-only",
                    ts,
                )
                await client.chat_update(channel=channel, ts=ts, text=text)

        await self._with_transport_fallback(
            endpoint, op, describe="chat_update(card)", operation="update", identity=identity
        )

    async def _set_status(
        self,
        *,
        channel: str,
        thread_ts: str,
        status: str,
        endpoint: str | None = None,
        identity: str = DEFAULT_IDENTITY,
    ) -> None:
        # Best-effort: a workspace without the assistant feature, or any transient
        # error, must never fail the turn.
        try:
            await self._client_for(endpoint, identity).assistant_threads_setStatus(
                channel_id=channel, thread_ts=thread_ts, status=status
            )
        except Exception as exc:  # noqa: BLE001 -- status set is best-effort
            logger.debug("assistant set_status skipped for %s: %s", thread_ts, exc)
