"""Selected native Slack intake. @spec HTTP-INVOCATION-EXECUTION-1/2/3/19/26."""

from __future__ import annotations

import asyncio
import hashlib
import json
import re
import uuid
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from types import MappingProxyType
from typing import Annotated, Any, ClassVar, Literal, Never, Self, SupportsIndex
from urllib.parse import urlsplit

import httpx
from curie_internal import identity_approval as approval_wire
from curie_internal import identity_context as codec
from curie_internal.driver_declaration import DeclaredDriver
from pydantic import BaseModel, BeforeValidator, ConfigDict, Field, model_validator
from redis import Redis
from slack_sdk.web import WebClient

from curie_channel_gateway.slack.approval_actions import ResolveOutcome, parse_decision_time
from curie_channel_gateway.slack.approval_principal import mint_chat_principal

from .config import SLACK_APP_ID_PATTERN, DispatcherConfig
from .identities import SlackBotIds, bot_ids_from_auth_test, delivery_key
from .identity import slack_evidence
from .inbound_attachments import derive_attachments
from .inbound_text import derive_text, strip_self_mention
from .installation_report import auth_test_report
from .marked_actions import MARK, REFUSAL, declared_driver, reserve_turn
from .relevance import NON_CONTENT_SUBTYPES

DIRECT_MESSAGE_CHANNEL_TYPE = "im"


def is_supported_direct_message(event: Any) -> bool:
    """A human one-to-one DM with plain text or usable file references."""
    if type(event) is not dict:
        return False
    user = event.get("user")
    if (
        event.get("type") != "message"
        or event.get("channel_type") != DIRECT_MESSAGE_CHANNEL_TYPE
        or "bot_id" in event
        or type(user) is not str
        or not user
    ):
        return False
    return "subtype" not in event or (
        event["subtype"] == "file_share" and bool(derive_attachments(event))
    )


class _Frozen(BaseModel):
    """@spec HTTP-INVOCATION-EXECUTION-19."""

    model_config = ConfigDict(
        strict=True, frozen=True, extra="forbid", revalidate_instances="always",
    )

    def __bool__(self) -> Never:
        """@spec HTTP-INVOCATION-EXECUTION-19."""
        raise TypeError("receiver_state_is_not_permission")


def _credential(value: object) -> str:
    """@spec HTTP-INVOCATION-EXECUTION-19."""
    if type(value) is not str or not 1 <= len(value) <= 16_384:
        raise ValueError("invalid_receiver_credential")
    value.encode("ascii")
    return value


class HttpReceiverScopeV1(_Frozen):
    """@spec HTTP-INVOCATION-EXECUTION-19."""

    schema_version: codec.Version
    receiver_id: codec.CanonicalUUID
    receiver_generation: codec.Generation
    channel_identity_id: codec.CanonicalUUID
    channel_identity_name: codec.Identifier
    provider_installation_id: codec.CanonicalUUID
    namespace: codec.ContextNamespaceV1
    installation_account: codec.Identifier
    bot_user_id: codec.Identifier

    @property
    def grid(self) -> bool:
        """A workspace installation inside an Enterprise Grid organisation (ADR 0252).

        @spec HTTP-INVOCATION-EXECUTION-21.
        """
        return self.namespace.kind == "slack_enterprise"

    @model_validator(mode="after")
    def ordinary_workspace(self) -> Self:
        """@spec HTTP-INVOCATION-EXECUTION-19/21."""
        namespace, account = self.namespace, self.installation_account
        ordinary = namespace.kind == "slack_workspace" and namespace.key == account
        grid = namespace.kind == "slack_enterprise" and namespace.key != account
        if namespace.authority != "" or not (ordinary or grid):
            raise ValueError("invalid_http_receiver_scope")
        return self


class HttpReceiverBindingV1(_Frozen):
    """@spec HTTP-INVOCATION-EXECUTION-19."""

    schema_version: codec.Version
    native_channel_id: codec.Identifier
    binding_id: codec.CanonicalUUID
    binding_generation: codec.ChannelGeneration
    channel_credential: Annotated[str, BeforeValidator(_credential)] = Field(repr=False)


class ReceiverSubmission(_Frozen):
    """@spec HTTP-INVOCATION-EXECUTION-19.

    ``duplicate`` and ``reply_ref`` describe an accepted answer: whether another
    attempt enqueued the turn, and the reply slot its receipt names, if any.
    @spec HTTP-INVOCATION-EXECUTION-27.

    ``nothing_queued`` marks an unavailable answer that proves no turn was
    queued for this attempt. @spec HTTP-INVOCATION-EXECUTION-32.

    ``notice`` is set only for a capacity refusal. It is a status, not copy:
    ``admission_unavailable`` means the lookup slot bound was exceeded and
    nothing was queued. A real identity denial leaves it unset.
    """

    status: Literal["accepted", "pending", "refused", "unavailable"]
    stream_id: codec.Identifier | None
    duplicate: bool = False
    reply_ref: str | None = None
    nothing_queued: bool = False
    notice: Literal["admission_unavailable"] | None = None


# A Slack message timestamp, the only reply slot. @spec HTTP-INVOCATION-EXECUTION-27.
_REPLY_SLOT = re.compile(r"[0-9]{1,20}\.[0-9]{1,20}")


def is_reply_slot(value: object) -> bool:
    """@spec HTTP-INVOCATION-EXECUTION-27."""
    return type(value) is str and _REPLY_SLOT.fullmatch(value) is not None


def _slot(value: object) -> str:
    """@spec HTTP-INVOCATION-EXECUTION-27."""
    if not is_reply_slot(value):
        raise ValueError("invalid_receiver_receipt")
    assert type(value) is str
    return value


class _TurnAccepted(_Frozen):
    """The existing API receipt, not a second turn. @spec HTTP-INVOCATION-EXECUTION-19/27."""

    event_id: codec.Identifier
    stream_id: codec.Identifier | None
    duplicate: bool
    # Absent when the API names no slot; present, it must be a valid slot.
    reply_ref: Annotated[str, BeforeValidator(_slot)] | None = None
    # HTTP identity echo on the receipt. Display only; the receiver does not use it.
    tenant_id: str | None = None
    subject: str | None = None
    principal_id: str | None = None

    @model_validator(mode="before")
    @classmethod
    def present_slot_is_not_null(cls, value: Any) -> Any:
        """@spec HTTP-INVOCATION-EXECUTION-27: an explicit null is not an absent slot."""
        if type(value) is dict and "reply_ref" in value and value["reply_ref"] is None:
            raise ValueError("invalid_receiver_receipt")
        return value


class PreparedSubmission:
    """One locally checked mention, before its reply slot exists.

    Opaque, redacted and nonserializable: it holds the pinned channel credential.
    @spec HTTP-INVOCATION-EXECUTION-27.
    """

    __slots__ = (
        "_content", "_proof", "_credential", "_driver", "_driver_admitted",
        "_root", "channel", "thread_ts",
    )
    _content: dict[str, Any]
    _proof: dict[str, Any]
    _credential: str
    _driver: DeclaredDriver | None
    _driver_admitted: bool
    _root: bool
    channel: str
    thread_ts: str

    def __new__(cls, *args: object, **kwargs: object) -> Self:
        """@spec HTTP-INVOCATION-EXECUTION-27."""
        raise TypeError("prepared_submission_not_public")

    def __setattr__(self, name: str, value: object) -> None:
        """@spec HTTP-INVOCATION-EXECUTION-27."""
        raise AttributeError("immutable_prepared_submission")

    def __reduce_ex__(self, protocol: SupportsIndex) -> Never:
        """@spec HTTP-INVOCATION-EXECUTION-27."""
        raise TypeError("prepared_submission_not_serializable")

    def __getstate__(self) -> Never:
        """@spec HTTP-INVOCATION-EXECUTION-27."""
        raise TypeError("prepared_submission_not_serializable")

    def __repr__(self) -> str:
        """@spec HTTP-INVOCATION-EXECUTION-27."""
        return "PreparedSubmission()"

    def __bool__(self) -> Never:
        """@spec HTTP-INVOCATION-EXECUTION-27."""
        raise TypeError("prepared_submission_is_not_permission")


_REFUSED = ReceiverSubmission(status="refused", stream_id=None)
_UNAVAILABLE = ReceiverSubmission(status="unavailable", stream_id=None)
# @spec HTTP-INVOCATION-EXECUTION-32: the API refused before, or atomically with,
# the guarded enqueue.
_NOTHING_QUEUED = ReceiverSubmission(status="unavailable", stream_id=None, nothing_queued=True)
_NOTHING_QUEUED_DETAIL = "identity_authority_unavailable"
_ADMISSION_UNAVAILABLE_DETAIL = "identity_admission_unavailable"
_ADMISSION_UNAVAILABLE = ReceiverSubmission(
    status="unavailable", stream_id=None, nothing_queued=True, notice="admission_unavailable",
)
_AMBIGUOUS = (
    httpx.ReadTimeout, httpx.ReadError, httpx.WriteTimeout, httpx.WriteError,
    httpx.RemoteProtocolError,
)


def _qualified(scope: HttpReceiverScopeV1, client: WebClient) -> SlackBotIds:
    """@spec HTTP-INVOCATION-EXECUTION-2/19/21."""
    if not isinstance(client, WebClient):
        raise ValueError("invalid_http_receiver_runtime")
    observed = client.auth_test()
    report = auth_test_report(scope.channel_identity_name, observed)
    ids = bot_ids_from_auth_test(observed)
    # A Grid workspace install reports its organisation; an ordinary one none.
    organisation = scope.namespace.key if scope.grid else None
    if (
        report is None or ids is None or report["team_id"] != scope.installation_account
        or ids.bot_user_id != scope.bot_user_id or report["enterprise_id"] != organisation
        or report["is_enterprise_install"] is not False
    ):
        raise ValueError("invalid_http_receiver_runtime")
    return ids


def _received_by(body: dict[str, Any], bot_user_id: str) -> bool:
    """The envelope's own authorization names this receiver's bot user.

    Bolt's bot context comes from the configured bot token, so it cannot reveal
    an app token paired with another app's bot token; the authorization is set
    by the app whose connection received the delivery. @spec HTTP-INVOCATION-EXECUTION-19.
    """
    authorizations = body.get("authorizations")
    if type(authorizations) is not list or not authorizations:
        return False
    first = authorizations[0]
    return (
        type(first) is dict and first.get("is_bot") is True
        and first.get("user_id") == bot_user_id
    )

def _pairs(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    """@spec HTTP-INVOCATION-EXECUTION-19."""
    result: dict[str, Any] = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("invalid_receiver_receipt")
        result[key] = value
    return result


def _constant(value: str) -> Never:
    """@spec HTTP-INVOCATION-EXECUTION-19."""
    raise ValueError("invalid_receiver_receipt")


async def _receipt(response: httpx.Response) -> ReceiverSubmission:
    """@spec HTTP-INVOCATION-EXECUTION-19."""
    if response.status_code in {401, 403, 409, 413, 422}:
        return _REFUSED
    if response.status_code not in {200, 202, 503}:
        return _UNAVAILABLE
    chunks, length = [], 0
    async for chunk in response.aiter_bytes():
        length += len(chunk)
        if length > 65_536:
            return _UNAVAILABLE
        chunks.append(chunk)
    try:
        value = json.loads(
            b"".join(chunks).decode("utf-8"), object_pairs_hook=_pairs, parse_constant=_constant,
        )
        if response.status_code == 503:
            # @spec HTTP-INVOCATION-EXECUTION-32.
            detail = value.get("detail") if type(value) is dict else None
            if detail == _ADMISSION_UNAVAILABLE_DETAIL:
                return _ADMISSION_UNAVAILABLE
            return _NOTHING_QUEUED if detail == _NOTHING_QUEUED_DETAIL else _UNAVAILABLE
        receipt = _TurnAccepted.model_validate(value)
        if response.status_code == 202:
            return (
                ReceiverSubmission(status="pending", stream_id=None, duplicate=True)
                if receipt.stream_id is None and receipt.duplicate is True
                and receipt.reply_ref is None else _UNAVAILABLE
            )
        if receipt.stream_id is None or re.fullmatch(r"[0-9]+-[0-9]+", receipt.stream_id) is None:
            return _UNAVAILABLE
        # @spec HTTP-INVOCATION-EXECUTION-27: only a duplicate names the accepted slot.
        if receipt.reply_ref is not None and receipt.duplicate is not True:
            return _UNAVAILABLE
        return ReceiverSubmission(
            status="accepted", stream_id=receipt.stream_id, duplicate=receipt.duplicate,
            reply_ref=receipt.reply_ref,
        )
    except (ValueError, TypeError, RecursionError):
        return _UNAVAILABLE


# A refused answer sends nothing; an unknown one is never retried or resolved
# another way. Both render as the existing generic failure.
_ANSWER_REFUSED = ResolveOutcome(status_code=401)
_ANSWER_UNKNOWN = ResolveOutcome(status_code=0)
_INTERACTIONS = frozenset({"block_actions", "view_submission"})
# The API's fixed refusal codes, worded for the person who clicked. A code
# outside this table renders the legacy class-neutral refusal, never itself.
# @spec HTTP-APPROVAL-CONTINUITY-7.
_REFUSAL_WORDING = {
    (403, "caller_not_allowed"): "You are not allowed to answer this approval.",
    (403, "unsupported_approval"): "This approval can't be answered here.",
    # ADR 0297: a flagged approval needs the card's acknowledgement checked.
    (403, "source_ack_required"): (
        "Check \u201cVerified against the source document\u201d on the card after "
        "comparing it with the source, then approve again."
    ),
    (503, "authority_unavailable"): (
        "Couldn't confirm your permission right now. Try again in a moment."
    ),
    (503, "identity_admission_unavailable"): (
        "The system is busy right now, so nothing was queued. Please try again."
    ),
}


async def _answer_outcome(response: httpx.Response) -> ResolveOutcome:
    """The bounded resolve verdict, strictly decoded. @spec HTTP-APPROVAL-CONTINUITY-7."""
    chunks, length = [], 0
    async for chunk in response.aiter_bytes():
        length += len(chunk)
        if length > 65_536:
            return _ANSWER_UNKNOWN
        chunks.append(chunk)
    try:
        value = json.loads(
            b"".join(chunks).decode("utf-8"), object_pairs_hook=_pairs, parse_constant=_constant,
        )
    except (ValueError, TypeError, RecursionError):
        value = None
    if type(value) is not dict:
        return _ANSWER_UNKNOWN if response.status_code == 200 else ResolveOutcome(
            status_code=response.status_code,
        )
    detail, resolved_by, status = value.get("detail"), value.get("resolved_by"), value.get("status")
    if response.status_code in {403, 503}:
        detail = _REFUSAL_WORDING.get((response.status_code, str(detail)), "")
    if response.status_code == 200 and status not in {"approved", "rejected"}:
        return _ANSWER_UNKNOWN
    return ResolveOutcome(
        status_code=response.status_code,
        detail=detail if type(detail) is str else "",
        resolved_by=resolved_by if type(resolved_by) is str and resolved_by else None,
        decision=status if type(status) is str else None,
        resolved_at=parse_decision_time(value.get("resolved_at")),
    )


class HttpReceiverRuntime:
    """Opaque operator initialization. @spec HTTP-INVOCATION-EXECUTION-1/19."""

    __slots__ = (
        "_scope", "_bindings", "_keys", "_url", "_api_base", "_client_factory",
        "_config", "_redis", "_web", "_bot_ids", "_app_mention_ids",
    )
    _config: DispatcherConfig | None
    _redis: Redis | None
    _web: WebClient
    _bot_ids: SlackBotIds
    _app_mention_ids: frozenset[str]
    _scope: HttpReceiverScopeV1
    _bindings: Mapping[str, HttpReceiverBindingV1]
    _keys: codec.IdentityKeyring
    _url: str
    _api_base: str
    _client_factory: Callable[[], httpx.AsyncClient]

    def __new__(cls, *args: object, **kwargs: object) -> Self:
        """@spec HTTP-INVOCATION-EXECUTION-19."""
        raise TypeError("http_receiver_runtime_not_public")

    def __setattr__(self, name: str, value: object) -> None:
        """@spec HTTP-INVOCATION-EXECUTION-19."""
        raise AttributeError("immutable_http_receiver_runtime")

    def __delattr__(self, name: str) -> None:
        """@spec HTTP-INVOCATION-EXECUTION-19."""
        raise AttributeError("immutable_http_receiver_runtime")

    def __reduce_ex__(self, protocol: SupportsIndex) -> Never:
        """@spec HTTP-INVOCATION-EXECUTION-19."""
        raise TypeError("http_receiver_runtime_not_serializable")

    def __getstate__(self) -> Never:
        """@spec HTTP-INVOCATION-EXECUTION-19."""
        raise TypeError("http_receiver_runtime_not_serializable")

    def __repr__(self) -> str:
        """@spec HTTP-INVOCATION-EXECUTION-19."""
        return "HttpReceiverRuntime()"

    def __bool__(self) -> Never:
        """@spec HTTP-INVOCATION-EXECUTION-19."""
        raise TypeError("http_receiver_runtime_is_not_permission")

    @property
    def identity_name(self) -> str:
        """@spec HTTP-INVOCATION-EXECUTION-19."""
        return self._scope.channel_identity_name

    def validate_connection(self, identity_name: str, web_client: WebClient) -> None:
        """The app's identity and client match this runtime; Slack is not asked again.

        @spec HTTP-INVOCATION-EXECUTION-19/25: ``build_http_receiver_runtime`` already
        qualified this receiver once, so app construction repeats no network call.
        """
        try:
            if identity_name != self.identity_name or not isinstance(web_client, WebClient):
                raise ValueError
        except Exception:  # noqa: BLE001 - startup errors exclude provider and secret bytes.
            raise ValueError("invalid_http_receiver_runtime") from None

    def submit(
        self, *, body: dict[str, Any], event: dict[str, Any], slack_identity: str,
        bot_user_id: str | None,
    ) -> ReceiverSubmission:
        """Prepare and send with no reply slot. @spec HTTP-INVOCATION-EXECUTION-2/3/19/26/27."""
        prepared = self.prepare(
            body=body, event=event, slack_identity=slack_identity, bot_user_id=bot_user_id,
        )
        if prepared is None:
            return _REFUSED
        return self.send(prepared, reply_ref="")

    def _allows_app_mention(self, body: dict[str, Any], event: dict[str, Any]) -> bool:
        if not self._app_mention_ids or "subtype" in event:
            return False
        receiving_app = body.get("api_app_id")
        if (
            type(receiving_app) is not str
            or not re.fullmatch(SLACK_APP_ID_PATTERN, receiving_app)
            or (self._bot_ids.app_id is not None and receiving_app != self._bot_ids.app_id)
        ):
            return False
        bot_id, profile = event.get("bot_id"), event.get("bot_profile")
        if (
            type(bot_id) is not str or not re.fullmatch(r"B[A-Z0-9]+", bot_id)
            or not self._bot_ids.bot_id or bot_id == self._bot_ids.bot_id
            or type(profile) is not dict or profile.get("id") != bot_id
        ):
            return False
        # A native delivery may omit the posting bot's user ID; checked when present.
        user = event.get("user")
        users = (user, profile["user_id"]) if "user_id" in profile else (user,)
        if (
            any(type(value) is not str or not re.fullmatch(r"[UW][A-Z0-9]+", value)
                for value in users)
            or user in users[1:] or self._scope.bot_user_id in users
        ):
            return False
        app_ids = tuple(source["app_id"] for source in (event, profile) if "app_id" in source)
        return bool(
            app_ids
            and type(app_ids[0]) is str
            and app_ids[0] in self._app_mention_ids
            and app_ids[0] != receiving_app
            and all(value == app_ids[0] for value in app_ids)
        )

    def prepare(
        self, *, body: dict[str, Any], event: dict[str, Any], slack_identity: str,
        bot_user_id: str | None, dm_continuity: Callable[[str], str] | None = None,
    ) -> PreparedSubmission | None:
        """Every local check, before any placeholder; None is a local refusal.

        ``dm_continuity``, when passed, amends the derived text before signing.
        Its failure keeps that text and does not refuse the turn.
        @spec HTTP-INVOCATION-EXECUTION-2/3/19/26/27.
        """
        scope = self._scope
        try:
            if (
                type(body) is not dict or type(event) is not dict
                or body.get("event") != event or body.get("type") != "event_callback"
                or body.get("team_id") != scope.installation_account
                or not (event.get("type") == "app_mention" or is_supported_direct_message(event))
                or event.get("subtype") in NON_CONTENT_SUBTYPES
                or slack_identity != scope.channel_identity_name or bot_user_id != scope.bot_user_id
                or not _received_by(body, scope.bot_user_id)
            ):
                return None
            channel = event.get("channel")
            if type(channel) is not str or channel not in self._bindings:
                return None
            binding = self._bindings[channel]
            text = strip_self_mention(derive_text(event), bot_user_id)
            driver = None
            if event.get("bot_id") and self._config is not None and text.startswith(MARK):
                candidate = declared_driver(self._config, event)
                if (
                    self._config.test_installation_enabled
                    and candidate is not None and candidate.channel_id == channel
                    and event.get("bot_id") != self._bot_ids.bot_id
                    and event.get("user") != self._bot_ids.bot_user_id
                    and candidate.bot_user_id != self._bot_ids.bot_user_id
                    and not (self._bot_ids.app_id and event.get("app_id") == self._bot_ids.app_id)
                ):
                    command = text[len(MARK):].strip().split()
                    if command and command[0].lower() in {"approve", "reject"}:
                        return None
                    driver = candidate
            if (
                event.get("type") == "app_mention"
                and {"bot_id", "app_id", "bot_profile"}.intersection(event)
                and driver is None
                and (text.startswith(MARK) or not self._allows_app_mention(body, event))
            ):
                return None
            timestamp = event.get("thread_ts") or event.get("ts")
            sender = driver.bot_user_id if driver is not None else event.get("user")
            if type(timestamp) is not str or not timestamp or type(sender) is not str or not sender:
                return None
            delivery = body.get("event_id")
            if type(delivery) is not str or not delivery:
                return None
            evidence = slack_evidence(
                {**body, "event": {**event, "user": sender}} if driver is not None else body,
            )
            if evidence is None:
                return None
            evidence = {
                "delivery": None, "user_id": None, "event_user_team": None, "event_team": None,
                "interaction_user_team_id": None, "is_ext_shared_channel": None,
                **evidence,
            }
            evidence["enterprise_ids"] = tuple(evidence.get("enterprise_ids", ()))
            # The shared copier is unchanged; only this receiver states the
            # conversation type, and only for a DM. @spec HTTP-INVOCATION-EXECUTION-26.
            if event.get("type") == "message":
                evidence["channel_type"] = DIRECT_MESSAGE_CHANNEL_TYPE
            conversation = timestamp
            # The except below treats ValueError, TypeError, AttributeError and
            # RecursionError as a refusal. Continuity is optional context, so its
            # failure has to be swallowed here or a history problem refuses the turn.
            if dm_continuity is not None:
                try:
                    continued = dm_continuity(text)
                except Exception:  # noqa: BLE001 - history is optional; still sign the turn
                    continued = text
                if isinstance(continued, str):
                    text = continued
            content = {
                "kind": "slack", "address": channel, "adapter": scope.channel_identity_name,
                "delivery_id": delivery, "conversation_id": conversation, "author": sender,
                "text": text, "reply_ref": "",
                "attachments": [item.model_dump(mode="json") for item in derive_attachments(event)],
            }
            proof = {
                "schema_version": 1, "receiver_id": scope.receiver_id,
                "receiver_generation": scope.receiver_generation,
                "channel_identity_id": scope.channel_identity_id,
                "provider_installation_id": scope.provider_installation_id,
                "binding_id": binding.binding_id,
                "binding_generation": binding.binding_generation,
                "delivery_id": delivery, "native_channel_id": channel,
                "conversation_id": conversation,
                "slack": codec.ReceiverSlackEvidenceV1.model_validate(evidence),
            }
            # Every local check, signing included, passes before a placeholder exists.
            self._signed(content, proof, "")
        except (ValueError, TypeError, AttributeError, RecursionError):
            return None
        prepared = object.__new__(PreparedSubmission)
        object.__setattr__(prepared, "_content", content)
        object.__setattr__(prepared, "_proof", proof)
        object.__setattr__(prepared, "_credential", binding.channel_credential)
        object.__setattr__(prepared, "_driver", driver)
        object.__setattr__(prepared, "_driver_admitted", False)
        object.__setattr__(prepared, "_root", not bool(event.get("thread_ts")))
        object.__setattr__(prepared, "channel", channel)
        object.__setattr__(prepared, "thread_ts", conversation)
        return prepared

    def admit_test_driver(self, prepared: PreparedSubmission) -> ReceiverSubmission | None:
        """Check normal identity before the shared ADR 0202 claim, ping and turn budget."""
        from curie_internal.turn_queue import claim_event

        driver = prepared._driver
        if driver is None or prepared._driver_admitted:
            return None
        config, store = self._config, self._redis
        if config is None or store is None:
            return _REFUSED
        payload, proof = self._signed(prepared._content, prepared._proof, "")
        verdict = asyncio.run(self._driver_admission(payload, proof, prepared._credential))
        if verdict is not None:
            return verdict
        try:
            if not claim_event(store, config, delivery_key(
                prepared._content["delivery_id"], self.identity_name,
            )):
                return ReceiverSubmission(status="accepted", stream_id=None, duplicate=True)
            is_ping = prepared._content["text"] == f"{MARK} ping"
            if is_ping and prepared._root:
                self._web.chat_postMessage(
                    channel=prepared.channel, thread_ts=prepared.thread_ts,
                    text=f"This installation accepts test actions from <@{driver.bot_user_id}>.",
                )
                return ReceiverSubmission(status="accepted", stream_id=None)
            if is_ping or not reserve_turn(
                store, config, identity=self.identity_name,
                channel=prepared.channel, thread=prepared.thread_ts,
            ):
                self._web.chat_postMessage(
                    channel=prepared.channel, thread_ts=prepared.thread_ts, text=REFUSAL,
                )
                return _REFUSED
            object.__setattr__(prepared, "_driver_admitted", True)
        except Exception:  # noqa: BLE001 - failed admission never starts a turn
            return _UNAVAILABLE
        return None

    async def _driver_admission(
        self, payload: bytes, proof: str, credential: str,
    ) -> ReceiverSubmission | None:
        try:
            async with asyncio.timeout(5):
                async with self._client_factory() as client:
                    request = httpx.Request(
                        "POST", self._url + "/admission", content=payload, headers={
                            "Content-Type": "application/json", "X-API-Key": credential,
                            "X-Curie-Receiver-Proof": proof,
                        },
                    )
                    response = await client.send(
                        request, stream=True, auth=None, follow_redirects=False,
                    )
                    try:
                        if response.status_code == 204:
                            return None
                        return _REFUSED if response.status_code in {401, 403, 409, 413, 422} else (
                            _UNAVAILABLE
                        )
                    finally:
                        await response.aclose()
        except Exception:  # noqa: BLE001 - failed identity admission fails closed
            return _UNAVAILABLE

    def _signed(
        self, content: dict[str, Any], proof: dict[str, Any], reply_ref: str,
    ) -> tuple[bytes, str]:
        """Serialize the complete TurnIn once and sign its exact bytes.

        @spec HTTP-INVOCATION-EXECUTION-19/27.
        """
        payload = json.dumps(
            {**content, "reply_ref": reply_ref}, ensure_ascii=False, separators=(",", ":"),
        ).encode("utf-8")
        signed = codec.ReceiverProofV1(
            **proof, body_sha256=hashlib.sha256(payload).hexdigest(),
        )
        return payload, codec.sign_receiver_proof(signed, self._keys)

    def send(self, prepared: PreparedSubmission, *, reply_ref: str) -> ReceiverSubmission:
        """Sign the prepared delivery with its reply slot and submit it once.

        ``reply_ref`` is the placeholder's ts, or the empty string when none was
        obtained. @spec HTTP-INVOCATION-EXECUTION-3/19/27.
        """
        try:
            if type(prepared) is not PreparedSubmission or (
                reply_ref != "" and not is_reply_slot(reply_ref)
            ):
                return _REFUSED
            verdict = self.admit_test_driver(prepared)
            if verdict is not None:
                return verdict
            payload, token = self._signed(prepared._content, prepared._proof, reply_ref)
        except (ValueError, TypeError, AttributeError, RecursionError):
            return _REFUSED
        return asyncio.run(self._submit(payload, token, prepared._credential))


    def submit_answer(
        self, *, approval_id: str, decision: str, note: str | None, user: str, channel: str | None,
        slack: dict[str, Any] | None, attester_secret: str,
        source_revision_sha256: str | None = None,
    ) -> ResolveOutcome:
        """One bounded, proved answer from the authenticated Bolt listener.

        The decision and note are serialized once; the existing chat attestation
        and a receiver-signed proof bind those exact bytes. Called only after the
        listener acked. @spec HTTP-APPROVAL-CONTINUITY-7.
        """
        scope = self._scope
        try:
            if (
                type(approval_id) is not str or str(uuid.UUID(approval_id)) != approval_id
                or decision not in {"approved", "rejected"} or type(slack) is not dict
                or slack.get("delivery") not in _INTERACTIONS or slack.get("user_id") != user
                or type(slack.get("interaction_user_team_id")) is not str
                or not slack["interaction_user_team_id"]
                or type(channel) is not str or not channel
                or (note is not None and type(note) is not str)
                or (
                    source_revision_sha256 is not None
                    and (type(source_revision_sha256) is not str
                         or re.fullmatch(r"[0-9a-f]{64}", source_revision_sha256) is None)
                )
            ):
                return _ANSWER_REFUSED
            content: dict[str, str] = {"decision": decision}
            if note:
                content["note"] = note
            if source_revision_sha256 is not None:
                # ADR 0297: the checked acknowledgement, inside the proved bytes.
                content["source_revision_sha256"] = source_revision_sha256
            body = json.dumps(content, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
            attestation = mint_chat_principal(
                attester_secret, subject=user, actor_channel=channel, approval_id=approval_id,
                slack=slack,
            )
            evidence = {
                "delivery": None, "user_id": None, "event_user_team": None, "event_team": None,
                "interaction_user_team_id": None, "is_ext_shared_channel": None,
                **slack,
            }
            enterprise_ids = evidence.get("enterprise_ids", ())
            if enterprise_ids is None:
                raise TypeError("enterprise_ids")
            evidence["enterprise_ids"] = tuple(enterprise_ids)
            proof = approval_wire.ApprovalAnswerProofV1(
                schema_version=1, purpose="approval_answer", operation="resolve",
                receiver_id=scope.receiver_id, receiver_generation=scope.receiver_generation,
                channel_identity_id=scope.channel_identity_id,
                provider_installation_id=scope.provider_installation_id,
                approval_id=approval_id, body_sha256=hashlib.sha256(body).hexdigest(),
                attestation_sha256=hashlib.sha256(attestation.encode("ascii")).hexdigest(),
                native_channel_id=channel,
                slack=codec.ReceiverSlackEvidenceV1.model_validate(evidence),
            )
            token = approval_wire.sign_approval_answer_proof(proof, self._keys)
        except (ValueError, TypeError, AttributeError, RecursionError):
            return _ANSWER_REFUSED
        return asyncio.run(self._answer(approval_id, body, attestation, token))

    async def _answer(
        self, approval_id: str, body: bytes, attestation: str, proof: str,
    ) -> ResolveOutcome:
        """Fresh owned client, five seconds total, one attempt. @spec HTTP-APPROVAL-CONTINUITY-7."""
        try:
            async with asyncio.timeout(5):
                async with self._client_factory() as client:
                    request = httpx.Request(
                        "POST", f"{self._api_base}/approvals/{approval_id}/resolve",
                        content=body, headers={
                            "Content-Type": "application/json",
                            "X-Curie-Approval-Principal": attestation,
                            "X-Curie-Approval-Receiver-Proof": proof,
                        },
                    )
                    response = await client.send(
                        request, stream=True, auth=None, follow_redirects=False,
                    )
                    try:
                        return await _answer_outcome(response)
                    finally:
                        await response.aclose()
        except Exception:  # noqa: BLE001 - an unknown outcome is never a decision.
            return _ANSWER_UNKNOWN

    async def _submit(self, payload: bytes, proof: str, credential: str) -> ReceiverSubmission:
        """@spec HTTP-INVOCATION-EXECUTION-3/19."""
        try:
            async with asyncio.timeout(5):
                async with self._client_factory() as client:
                    for attempt in range(2):
                        request = httpx.Request("POST", self._url, content=payload, headers={
                            "Content-Type": "application/json", "X-API-Key": credential,
                            "X-Curie-Receiver-Proof": proof,
                        })
                        complete = False
                        try:
                            response = await client.send(
                                request, stream=True, auth=None, follow_redirects=False,
                            )
                            try:
                                result = await _receipt(response)
                                complete = True
                                # @spec HTTP-INVOCATION-EXECUTION-32: after an ambiguous
                                # attempt an earlier request may own the placeholder.
                                return _UNAVAILABLE if attempt and result.nothing_queued else (
                                    result
                                )
                            finally:
                                await response.aclose()
                        except _AMBIGUOUS:
                            if attempt or complete:
                                return _UNAVAILABLE
                    return _UNAVAILABLE
        except Exception:  # noqa: BLE001 - ordinary transport/cleanup errors expose no inputs.
            return _UNAVAILABLE


@dataclass(frozen=True)
class ReceiverTurn:
    prepared: PreparedSubmission
    reply_ref: str


class SlackTurnSubmission:
    kind: ClassVar[str] = "slack"

    def __init__(self, runtime: HttpReceiverRuntime) -> None:
        self._runtime = runtime

    def submit(self, turn: ReceiverTurn) -> ReceiverSubmission:
        return self._runtime.send(turn.prepared, reply_ref=turn.reply_ref)


class SelectedApprovalAnswers:
    """The resolver the approval listeners use on a selected receiver.

    It never reaches the legacy client: every answer is the runtime's bounded,
    proved submission. Declared test drivers are not a supported answer source.
    @spec HTTP-APPROVAL-CONTINUITY-7.
    """

    def __init__(self, runtime: HttpReceiverRuntime, attester_secret: str) -> None:
        """@spec HTTP-APPROVAL-CONTINUITY-7."""
        self._runtime = runtime
        self._attester_secret = attester_secret

    def resolve(
        self, approval_id: str, *, decision: str, actor: str, actor_channel: str | None,
        note: str | None = None, test_driver: bool = False,
        evidence: Mapping[str, object] | None = None,
        source_revision_sha256: str | None = None,
    ) -> ResolveOutcome:
        """@spec HTTP-APPROVAL-CONTINUITY-7."""
        if test_driver:
            return _ANSWER_REFUSED
        return self._runtime.submit_answer(
            approval_id=approval_id, decision=decision, note=note, user=actor,
            channel=actor_channel, slack=dict(evidence) if evidence is not None else None,
            attester_secret=self._attester_secret,
            source_revision_sha256=source_revision_sha256,
        )


def build_http_receiver_runtime(
    scope: HttpReceiverScopeV1, bindings: tuple[HttpReceiverBindingV1, ...], *,
    receiver_key: bytes, web_client: WebClient, api_base_url: str,
    http_client_factory: Callable[[], httpx.AsyncClient] | None = None,
    on_stage: Callable[[Literal["auth_test", "runtime"]], None] | None = None,
    config: DispatcherConfig | None = None, redis_client: Redis | None = None,
) -> HttpReceiverRuntime:
    """@spec HTTP-INVOCATION-EXECUTION-1/2/19/25.

    ``on_stage`` is told ``auth_test`` just before the one Slack call and ``runtime`` once it
    has been qualified, so a caller's failure boundary can name the stage that failed.
    """
    try:
        if type(scope) is not HttpReceiverScopeV1 or type(bindings) is not tuple:
            raise ValueError
        scope = HttpReceiverScopeV1.model_validate(scope.model_dump())
        if not 1 <= len(bindings) <= 256 or type(receiver_key) is not bytes:
            raise ValueError
        by_channel: dict[str, HttpReceiverBindingV1] = {}
        ids: set[str] = set()
        for supplied in bindings:
            if type(supplied) is not HttpReceiverBindingV1:
                raise ValueError
            binding = HttpReceiverBindingV1.model_validate(supplied.model_dump())
            if binding.native_channel_id in by_channel or binding.binding_id in ids:
                raise ValueError
            by_channel[binding.native_channel_id] = binding
            ids.add(binding.binding_id)
        keys = codec.build_identity_keyring(
            "receiver", ((scope.receiver_id, scope.receiver_generation, receiver_key),),
        )
        if type(api_base_url) is not str or api_base_url != api_base_url.strip():
            raise ValueError
        url = urlsplit(api_base_url)
        if (
            url.scheme not in {"http", "https"} or not url.hostname or url.username is not None
            or url.password is not None or url.query or url.fragment
        ):
            raise ValueError
        _ = url.port
        if http_client_factory is not None and not callable(http_client_factory):
            raise ValueError
        if on_stage is not None:
            on_stage("auth_test")
        bot_ids = _qualified(scope, web_client)
        if config is not None and config.test_installation_enabled:
            if redis_client is None or not bot_ids.bot_id:
                raise ValueError("invalid_test_driver_runtime")
        if on_stage is not None:
            on_stage("runtime")
        runtime = object.__new__(HttpReceiverRuntime)
        object.__setattr__(runtime, "_config", config)
        object.__setattr__(runtime, "_redis", redis_client)
        object.__setattr__(runtime, "_web", web_client)
        object.__setattr__(runtime, "_bot_ids", bot_ids)
        object.__setattr__(runtime, "_app_mention_ids", frozenset(
            entry.app_id for entry in (() if config is None else config.slack_app_mention_allowlist)
            if entry.provider_installation_id == scope.provider_installation_id
        ))
        object.__setattr__(runtime, "_scope", scope)
        object.__setattr__(runtime, "_bindings", MappingProxyType(by_channel))
        object.__setattr__(runtime, "_keys", keys)
        object.__setattr__(runtime, "_url", api_base_url.rstrip("/") + "/channels/turns")
        object.__setattr__(runtime, "_api_base", api_base_url.rstrip("/"))
        object.__setattr__(runtime, "_client_factory", http_client_factory or httpx.AsyncClient)
        return runtime
    except Exception:  # noqa: BLE001 - initializer failures never expose supplied material.
        raise ValueError("invalid_http_receiver_runtime") from None
