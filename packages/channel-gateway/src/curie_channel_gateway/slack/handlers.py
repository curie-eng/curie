"""Slack event handling: the fast-ack path that posts a placeholder and enqueues.

The Socket Mode transport acks the envelope in under three seconds on its own
(the handler sends the ack before dispatching to these listeners). These handlers
own the rest of the lifecycle step: dedupe the delivery, post an in-thread
placeholder reply, and enqueue the normalized job for the worker.

Two event types feed the same processing path, with lane-specific admission
(#2006). Every refusal these listeners make is an enumerated
``relevance.DropReason`` emitted through ``relevance.drop`` -- no drop of ours is
silent, which is the defect that ticket closes.

  - ``app_mention``: the bot was @-mentioned. A human mention is always
    processed, at root or in a thread. A *bot*-authored mention is processed
    at root; one carrying ``thread_ts`` requires an exact sender/channel pair
    in ``CURIE_SLACK_THREADED_BOT_ALLOWLIST`` or is refused as
    ``BOT_AUTHORED_THREAD_REPLY``, unless it comes from another of this
    installation's own identities, whose bot ids preflight's ``auth.test``
    reported (ADR-0168 decision 6), because Curie's own replies are always
    threaded and two installations in one workspace could otherwise mention-loop
    each other -- a case Bolt's self filter cannot see, since the two bot
    identities differ.
  - ``message``: only the direct-message lane (``channel_type == "im"``) is
    processed. That is envelope validation, not a relevance judgement:
    ``apps/dispatcher/slack-app-manifest.yaml`` subscribes to ``app_mention``
    and ``message.im`` only, so any other channel type is outside the declared
    subscription surface and is refused as ``UNSUBSCRIBED_LANE``. Bot authorship
    is NOT consulted on this lane -- incoming webhooks, Workflow Builder posts
    and other apps all reach us as bot-authored ``message.im`` events, and our
    own posts are already gone: Bolt's ``IgnoringSelfEvents`` middleware drops
    self-authored events before any listener here runs.

On both lanes the only content filter is the closed ``NON_CONTENT_SUBTYPES``
denylist; unknown and future subtypes are actionable.

After those filters, and before the idempotency claim, every turn-starting lane
(mentions, direct messages and non-approval button clicks) asks the platform
whether the caller may talk to the bot through this binding (ADR 0175,
``admission.AdmissionGate``). A refused caller gets no placeholder and no
reply; the refusal is logged as ``CALLER_NOT_ALLOWED`` or, when the API could
not answer and nothing was cached, ``ADMISSION_UNAVAILABLE``, and counted on
``curie.turn.refused``. A selected HTTP receiver's mention lane instead tells a
refused or unavailable human sender once (HTTP-INVOCATION-EXECUTION-19).
Approval-card clicks never start a turn (ADR-0106) and
are not asked. Refusals made *above*
these listeners by Bolt's own middleware (self events, authorization, listener
matching) are documented in ``docs/interfaces/channel-ingress/INTERFACE.md``
rather than re-implemented here.

Each identity's Bolt app is registered with that identity's own ``WebClient``
(built from its bot token) rather than Bolt's per-request injected client, so the
Web API surface is a single, mockable seam per identity, and every placeholder,
card stamp and ephemeral is made by the app the delivery arrived on (ADR-0168
decision 2). Routing, retries, and run orchestration are the worker's job (F1),
not the dispatcher's.
"""

import hashlib
import json
import logging
import math
import re
import threading
import time
from collections import OrderedDict
from collections.abc import Callable, Iterator, Mapping
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import UTC, datetime
from queue import Full, Queue
from typing import TYPE_CHECKING, Any, Literal

import httpx
from aci_protocol import Attachment, QueuedTurn, ReplyHandle, TurnSource
from aci_protocol.turn import DEFAULT_IDENTITY
from curie_internal.driver_declaration import DeclaredDriver
from curie_internal.issue_links import find_issue_links
from curie_internal.slack_mention_receipt import (
    FACTORY_VOICE_TURN,
    SlackMentionReceipt,
    receipt_key,
    voice_reply_text,
    write_receipt,
)
from curie_internal.turn_queue import claim_event, enqueue, to_stream_fields
from curie_telemetry import inject_trace_context, operation_span, record_metric
from opentelemetry.trace import SpanKind, StatusCode
from pydantic import ValidationError
from slack_bolt import App
from slack_bolt.response import BoltResponse
from slack_sdk.errors import SlackApiError
from slack_sdk.web import WebClient

from curie_channel_gateway.ports.intake import TurnSubmission
from curie_channel_gateway.slack.admission import AdmissionGate, build_admission
from curie_channel_gateway.slack.approval_actions import (
    APPROVE_ACTION_ID,
    APPROVE_NOTE_ACTION_ID,
    NOTE_MODAL_CALLBACK_ID,
    REJECT_ACTION_ID,
    REJECT_NOTE_ACTION_ID,
    SOURCE_ACK_ACTION_ID,
    ApprovalResolveClient,
    build_resolver,
    decline_unowned_envelope,
    is_approval_action,
    is_release_ownership_miss,
    notify_refusal,
    open_note_dialog,
    render_approval_action,
    render_note_submission,
    resolve_approval_action,
    resolve_driver_reply,
    resolve_note_submission,
    this_release_owns_action,
)

from .config import DispatcherConfig, release_identity
from .delivery_retry import (
    DeliveryRetryStore,
    DeliveryRetryWorker,
    PendingRetryRecord,
    RetryAttemptResult,
    RetryOutcome,
    SlackBotIdentity,
    slack_bot_identity,
)
from .dm_continuity import SlackDmContinuity
from .http_receiver import (
    HttpReceiverRuntime,
    ReceiverSubmission,
    ReceiverTurn,
    SelectedApprovalAnswers,
    SlackTurnSubmission,
    is_reply_slot,
    is_supported_direct_message,
)
from .identities import delivery_key, minted_adapter
from .identity import (
    IdentityResolver,
    build_identity_client,
    driver_evidence,
    principal_observer_middleware,
    slack_evidence,
)
from .inbound_attachments import derive_attachments, has_native_voice_clip, hosted_voice_clip_id
from .inbound_text import derive_text
from .inbound_text import strip_self_mention as _strip_self_mention
from .marked_actions import MARK, REFUSAL, declared_driver, reserve_turn
from .relevance import (
    NON_CONTENT_SUBTYPES,
    DropReason,
    Lane,
    classify,
    drop,
    missing_envelope_fields,
)
from .thread_context import SlackThreadContext

if TYPE_CHECKING:
    from redis import Redis

Clock = Callable[[], str]


CONNECT_ACCOUNT_ACTION_ID = "curie_connect_account"


def _utc_now_iso() -> str:
    return datetime.now(UTC).isoformat()


def _is_unambiguous_rejection(error: SlackApiError) -> bool:
    """True when Slack itself answered this call with an error code.

    That answer is the only evidence we get that NOTHING was posted: Slack
    received the request, refused it by name (``ratelimited``,
    ``channel_not_found``, ``invalid_auth``, ...) and did not deliver a message.
    A transport failure carries no such answer -- the request may well have been
    accepted before the connection died.

    ``fatal_error`` is excluded on Slack's own word: ``chat.postMessage``
    documents that when it is returned "some aspect of the operation succeeded
    before the error was raised", so it is an ambiguous outcome wearing an error
    code, not a refusal.
    """
    response = getattr(error, "response", None)
    code = getattr(response, "get", lambda _key: None)("error") if response is not None else None
    return isinstance(code, str) and bool(code) and code != "fatal_error"


def _post_placeholder(
    *,
    web_client: WebClient,
    config: DispatcherConfig,
    log: logging.Logger,
    slack_event_id: str,
    channel: str,
    thread_ts: str,
) -> str | None:
    """Post the in-thread placeholder and return its ts, or None if that failed.

    THE PLACEHOLDER IS A COURTESY, THE REQUEST IS NOT. A failed placeholder must
    never cost the person their request. ``claim_event`` runs before this call,
    and Bolt acks an Events API envelope before running the listener body, so
    Slack has already been told "received" and will not normally redeliver. A
    raising post used to abort the turn there: #2006 then released the claim on
    an unambiguous refusal so a redelivery *could* retry, but no redelivery
    normally comes, so the request was still lost with no reply. A burst test
    lost 7 of 100 mentions that way when Slack refused connections.

    So every failure returns None and the caller enqueues the turn with no
    placeholder: the worker then posts the answer, or its failure notice, as a
    fresh reply in the thread. The claim is never released here, because the
    turn is about to be queued and a redelivery must be refused as a duplicate.

    Whether the post may have landed still matters, but only for the log.
    A ``SlackApiError`` with Slack's own error code (other than ``fatal_error``)
    means Slack answered and refused, so no placeholder exists. Anything else (a
    dropped connection, a timeout, ``fatal_error``, an unrecognised exception)
    may have failed after Slack accepted the post, so a placeholder may already
    be in the thread and the answer will arrive as a separate reply below it.
    That stale "On it" is the accepted cost of never losing the request.

    A response that carries no ``ts`` is treated the same way: the post landed
    but there is nothing to edit, so the reply is posted fresh.

    Returns:
        The placeholder's ts, or None when the post failed or returned no ts.
    """
    try:
        response = web_client.chat_postMessage(
            channel=channel,
            thread_ts=thread_ts,
            text=config.placeholder_text,
        )
        ts = response.get("ts")
    except Exception as error:  # noqa: BLE001 - no failure may cost the request
        if isinstance(error, SlackApiError) and _is_unambiguous_rejection(error):
            outcome = "Slack refused it, so no placeholder was posted"
        else:
            outcome = "the outcome is ambiguous, so a placeholder may already be in the thread"
        response_obj = getattr(error, "response", None)
        code = response_obj.get("error") if response_obj is not None else None
        log.warning(
            "placeholder for slack delivery %r failed (%s%s); %s. Enqueuing the turn without "
            "a placeholder so the reply is posted fresh, and keeping the idempotency claim",
            slack_event_id,
            type(error).__name__,
            f" {code}" if code else "",
            outcome,
            exc_info=True,
        )
        return None
    if not isinstance(ts, str) or not ts:
        log.warning(
            "placeholder for slack delivery %r returned no ts; enqueuing the turn without "
            "a placeholder so the reply is posted fresh",
            slack_event_id,
        )
        return None
    return ts


def _event_callers(event: dict[str, Any]) -> list[str]:
    """Every id Slack reports for who sent this event (ADR 0175 decision 2).

    The sender's user id, plus the bot id when a bot sent it: a bot-sent
    message may carry both, and any one of them on the binding's list admits.
    Read from the event's own identity fields, never the message text, which
    any sender fully controls.
    """
    return [str(value) for value in (event.get("user"), event.get("bot_id")) if value]


def _refused_caller(
    *,
    admission: AdmissionGate,
    log: logging.Logger,
    event_id: str,
    channel: str,
    slack_identity: str,
    callers: list[str],
    lane: str,
    body: dict[str, Any],
    web_client: WebClient,
    bot_user_id: object = None,
    honor_backoff: bool = True,
    log_unavailable: bool = True,
) -> DropReason | None:
    """Ask the platform whether this caller may start a turn; drop them if not.

    The one admission call site for every turn-starting lane, so the three
    lanes cannot drift apart on what they ask or how a refusal is recorded. It
    runs after the lane's own filters and BEFORE ``claim_event``: a refused
    caller claims nothing and gets no public reply. Only a fresh API connect
    URL can produce a private account-connect prompt (ADR 0220), and a
    later delivery of the same event after the list changes is judged afresh.

    Returns:
        The DropReason when the caller was refused and the delivery dropped, else None.
    """
    evidence = slack_evidence(body)

    def offer_connect(url: str) -> None:
        user = evidence.get("user_id") if evidence is not None else None
        if not isinstance(user, str) or not user:
            return
        try:
            web_client.chat_postEphemeral(
                channel=channel,
                user=user,
                text="Connect your account, then ask again.",
                blocks=[
                    {
                        "type": "section",
                        "text": {"type": "mrkdwn", "text": "Connect your account, then ask again."},
                    },
                    {
                        "type": "actions",
                        "elements": [
                            {
                                "type": "button",
                                "action_id": CONNECT_ACCOUNT_ACTION_ID,
                                "text": {"type": "plain_text", "text": "Connect account"},
                                "url": url,
                            }
                        ],
                    },
                ],
            )
        except Exception as error:  # noqa: BLE001 - a failed private prompt still refuses the turn
            log.warning("private connect prompt failed error=%s", type(error).__name__)

    reason = admission.refusal(
        address=channel,
        adapter=minted_adapter(slack_identity),
        callers=callers,
        slack=evidence,
        on_connect=offer_connect,
        honor_backoff=honor_backoff,
    )
    if reason is None:
        return None
    if reason is DropReason.ADMISSION_UNAVAILABLE and not log_unavailable:
        return reason
    # A refused caller in a channel is logged at DEBUG: in a busy shared
    # channel most people may be unlisted, and one INFO line per message would
    # drown the log. A direct message is one person addressing the agent, so
    # its refusal stays at INFO, where an operator can see why it went
    # unanswered. The counter below still counts every refusal. An unavailable
    # API is an outage signal and stays at INFO.
    quiet = reason is DropReason.CALLER_NOT_ALLOWED and lane != "im"
    drop(
        log,
        reason,
        event_id=event_id,
        level=logging.DEBUG if quiet else logging.INFO,
        lane=lane,
        channel=channel,
        **slack_bot_identity(body=body, bot_user_id=bot_user_id, slack_identity=slack_identity),
    )
    record_metric(
        "curie.turn.refused",
        attributes={"service.name": "curie-dispatcher", "reason": reason.value},
    )
    return reason



# @spec HTTP-INVOCATION-EXECUTION-19: the same words for every refusal reason,
# and separate retry words when access could not be checked at all.
SELECTED_REFUSED_TEXT = "Sorry, I can't help with this request."
SELECTED_UNAVAILABLE_TEXT = (
    "I couldn't verify your access right now. Please try again in a few minutes."
)
# Capacity only. This is not an access or verification claim.
SELECTED_ADMISSION_BUSY_TEXT = (
    "The system is busy right now, so nothing was queued. Please try again."
)


class _SelectedNotices:
    """Tell a person once why a selected mention or direct message was not taken.

    Bounded per listener: a Slack redelivery reuses its native event_id, so a
    remembered id posts no second notice. @spec HTTP-INVOCATION-EXECUTION-19/26.
    """

    _LIMIT = 1024

    def __init__(self, web_client: WebClient, log: logging.Logger) -> None:
        self._web = web_client
        self._log = log
        self._lock = threading.Lock()
        self._seen: OrderedDict[str, None] = OrderedDict()

    def _first(self, event_id: str) -> bool:
        with self._lock:
            if event_id in self._seen:
                return False
            self._seen[event_id] = None
            while len(self._seen) > self._LIMIT:
                self._seen.popitem(last=False)
            return True

    def send(
        self, *, status: str, body: dict[str, Any], event: dict[str, Any], bot_user_id: Any,
        notice: str | None = None,
    ) -> None:
        """Post the fixed notice to a human sender only; never raises."""
        if status not in {"refused", "unavailable"}:
            return
        user, channel = event.get("user"), event.get("channel")
        event_id, ts, thread_ts = body.get("event_id"), event.get("ts"), event.get("thread_ts")
        if (
            event.get("bot_id") or event.get("subtype") in NON_CONTENT_SUBTYPES
            or type(user) is not str or not user or user == bot_user_id
            or type(channel) is not str or not channel
            or type(event_id) is not str or not event_id
            or type(ts) is not str or not ts
            or (thread_ts is not None and (type(thread_ts) is not str or not thread_ts))
            or not self._first(event_id)
        ):
            return
        self._post(status=status, event=event, channel=channel, user=user, ts=ts,
                   thread_ts=thread_ts, notice=notice)

    def _post(
        self, *, status: str, event: dict[str, Any], channel: str, user: str, ts: str,
        thread_ts: str | None, notice: str | None = None,
    ) -> None:
        """Post criterion 19's notice for one first-seen delivery; never raises."""
        if notice == "admission_unavailable":
            text = SELECTED_ADMISSION_BUSY_TEXT
        elif status == "refused":
            text = SELECTED_REFUSED_TEXT
        else:
            text = SELECTED_UNAVAILABLE_TEXT
        try:
            if channel.startswith("D") or is_supported_direct_message(event):
                # A direct message has no audience to hide the notice from.
                # @spec HTTP-INVOCATION-EXECUTION-19/26.
                self._web.chat_postMessage(channel=channel, thread_ts=thread_ts or ts, text=text)
            elif thread_ts:
                self._web.chat_postEphemeral(
                    channel=channel, user=user, thread_ts=thread_ts, text=text,
                )
            else:
                self._web.chat_postEphemeral(channel=channel, user=user, text=text)
        except Exception as error:  # noqa: BLE001 - a lost notice changes no outcome
            self._log.warning("selected mention notice failed error=%s", type(error).__name__)

    def settle_unavailable(
        self, *, body: dict[str, Any], event: dict[str, Any], bot_user_id: Any,
        channel: str, placeholder: str, notice: str | None = None,
    ) -> None:
        """Edit a nothing-queued attempt's placeholder into the unavailable notice; never raises.

        A repeated native event_id, or a sender owed no notice, gets its
        placeholder deleted instead. A failed edit posts criterion 27's notice so
        the sender is still told. @spec HTTP-INVOCATION-EXECUTION-32.
        """
        user, ts, thread_ts = event.get("user"), event.get("ts"), event.get("thread_ts")
        event_id = body.get("event_id")
        owed = not (
            event.get("bot_id") or event.get("subtype") in NON_CONTENT_SUBTYPES
            or type(user) is not str or not user or user == bot_user_id
            or type(ts) is not str or not ts
            or (thread_ts is not None and (type(thread_ts) is not str or not thread_ts))
            or type(event_id) is not str or not event_id
        )
        if not (owed and type(event_id) is str and self._first(event_id)):
            _delete_placeholder(self._web, self._log, channel=channel, ts=placeholder)
            return
        text = (
            SELECTED_ADMISSION_BUSY_TEXT
            if notice == "admission_unavailable"
            else SELECTED_UNAVAILABLE_TEXT
        )
        try:
            self._web.chat_update(channel=channel, ts=placeholder, text=text)
            return
        except Exception as error:  # noqa: BLE001 - the fallback below still tells the sender
            self._log.warning("selected placeholder notice failed error=%s", type(error).__name__)
        self._post(
            status="unavailable", event=event, channel=channel, user=str(user), ts=str(ts),
            thread_ts=thread_ts if type(thread_ts) is str else None, notice=notice,
        )

    def replace(
        self, *, body: dict[str, Any], event: dict[str, Any], bot_user_id: Any,
        channel: str, placeholder: str,
    ) -> None:
        """Turn a direct message attempt's placeholder into the fixed refusal; never raises.

        A repeated native event_id, or a sender owed no notice, gets its
        placeholder deleted instead. @spec HTTP-INVOCATION-EXECUTION-27.
        """
        user, event_id = event.get("user"), body.get("event_id")
        owed = not (
            event.get("bot_id") or event.get("subtype") in NON_CONTENT_SUBTYPES
            or type(user) is not str or not user or user == bot_user_id
            or type(event_id) is not str or not event_id
        )
        if owed and type(event_id) is str and self._first(event_id):
            try:
                self._web.chat_update(channel=channel, ts=placeholder, text=SELECTED_REFUSED_TEXT)
            except Exception as error:  # noqa: BLE001 - a lost notice changes no outcome
                self._log.warning(
                    "selected mention notice failed error=%s", type(error).__name__,
                )
            return
        _delete_placeholder(self._web, self._log, channel=channel, ts=placeholder)


def _delete_placeholder(
    web_client: WebClient, log: logging.Logger, *, channel: str, ts: str
) -> None:
    """Delete one placeholder this attempt posted; a failure is logged by class only.

    @spec HTTP-INVOCATION-EXECUTION-27.
    """
    try:
        web_client.chat_delete(channel=channel, ts=ts)
    except Exception as error:  # noqa: BLE001 - a stray placeholder changes no outcome
        log.warning("selected placeholder delete failed error=%s", type(error).__name__)


class SelectedMention:
    """What one selected mention or direct message submission ended with.

    ``placeholder`` is this attempt's placeholder ts while it still stands: None
    when none was posted or it was deleted. @spec HTTP-INVOCATION-EXECUTION-27.
    """

    __slots__ = ("result", "placeholder", "placeholder_attempted", "resolved_dm_text")

    def __init__(
        self,
        result: ReceiverSubmission,
        placeholder: str | None,
        *,
        placeholder_attempted: bool = True,
        resolved_dm_text: str | None = None,
    ) -> None:
        self.result = result
        self.placeholder = placeholder
        self.placeholder_attempted = placeholder_attempted
        self.resolved_dm_text = resolved_dm_text


def submit_selected_mention(
    runtime: HttpReceiverRuntime,
    *,
    web_client: WebClient,
    config: DispatcherConfig,
    log: logging.Logger,
    body: dict[str, Any],
    event: dict[str, Any],
    slack_identity: str,
    bot_user_id: str | None,
) -> SelectedMention:
    """Prepare, post the legacy placeholder, submit its slot, settle the placeholder.

    Serves the selected mention and plain direct message lanes alike
    (criterion 26); ``prepare`` decides which events are submitted.

    The placeholder is posted only for a submission that passed every local
    check, and is deleted only on proof that another slot owns the turn: a
    duplicate answer naming a different slot. A duplicate naming this slot or
    none, an accepted new turn, pending, unavailable and refused all keep it;
    the listener turns a refused one into the notice.
    @spec HTTP-INVOCATION-EXECUTION-27.
    """
    # HTTP prepare has the bot user and not the bot id. History rows for this
    # path set user to that bot user, so the user match is enough.
    reader = SlackDmContinuity(web_client, config, logger=log)
    resolved_dm_text: str | None = None

    def with_dm_history(turn_text: str) -> str:
        nonlocal resolved_dm_text
        resolved = reader.resolve(event, bot_user_id, None, turn_text, body=body)
        resolved_dm_text = resolved
        return resolved

    prepared = runtime.prepare(
        body=body, event=event, slack_identity=slack_identity, bot_user_id=bot_user_id,
        dm_continuity=with_dm_history,
    )
    if prepared is None:
        return SelectedMention(
            ReceiverSubmission(status="refused", stream_id=None),
            None,
            placeholder_attempted=False,
        )
    verdict = runtime.admit_test_driver(prepared)
    if verdict is not None:
        return SelectedMention(
            verdict,
            None,
            placeholder_attempted=False,
            resolved_dm_text=resolved_dm_text,
        )
    placeholder = _post_placeholder(
        web_client=web_client,
        config=config,
        log=log,
        slack_event_id=str(body.get("event_id") or ""),
        channel=prepared.channel,
        thread_ts=prepared.thread_ts,
    )
    # A ts outside the slot grammar is kept but never submitted as a slot.
    submission: TurnSubmission[ReceiverTurn, ReceiverSubmission] = SlackTurnSubmission(runtime)
    result = submission.submit(ReceiverTurn(
        prepared,
        placeholder if placeholder is not None and is_reply_slot(placeholder) else "",
    ))
    if (
        placeholder is not None and result.status == "accepted" and result.duplicate
        and result.reply_ref is not None and result.reply_ref != placeholder
    ):
        _delete_placeholder(web_client, log, channel=prepared.channel, ts=placeholder)
        placeholder = None
    return SelectedMention(
        result,
        placeholder,
        placeholder_attempted=True,
        resolved_dm_text=resolved_dm_text,
    )


def _mint_turn(
    *,
    web_client: WebClient,
    redis_client: "Redis",
    config: DispatcherConfig,
    log: logging.Logger,
    clock: Clock,
    slack_event_id: str,
    delivery_kind: str,
    author: str,
    text: str,
    attachments: list[Attachment],
    channel: str,
    thread_ts: str,
    slack_identity: str,
    commit_retrying_claim: bool = False,
    retry_lease_token: str | None = None,
    lane: str | None = None,
    bot_identity: SlackBotIdentity | None = None,
    retry_outcome: list[RetryOutcome] | None = None,
) -> str | None:
    """Post the placeholder, enqueue the turn, and return its Stream id.

    THE SHARED TAIL OF BOTH MINT SITES, held in one place so they cannot drift.
    ``process_event`` and ``process_action`` differ in how they validate an
    envelope, judge relevance, take the dedupe claim and derive their text; from
    the placeholder onward they owe the queue an identical ``QueuedTurn``.
    Fixing one mint site and not its twin is this repo's dominant drift shape,
    so the invariants below (#1312's ordering rule, ADR-0096 D4.4's literal
    ``kind`` and explicit ``adapter``) are asserted here once rather than once
    per lane, and a field added at the next protocol bump has one site to touch.

    The caller MUST have taken the dedupe claim already. ``_post_placeholder`` is
    called from here and never raises, so the claim -> placeholder -> ``XADD``
    ordering, and the rule that a failed placeholder still queues the turn, are
    the same on both lanes by construction.

    ``delivery_kind`` names what arrived ("slack event", "block action") for the
    enqueue log line -- the one thing that still differs downstream of here.

    ``attachments`` is a required parameter with no default even though the model
    defaults it to the empty list (#2567): a lane that carries no files says so
    at the call site, for the same reason ``source`` and ``adapter`` are stated
    rather than defaulted. A silent default here is how the next lane to grow
    files would quietly keep dropping them.

    ``slack_identity`` is the identity whose app this delivery arrived on,
    stated by the caller for the same reason. It is never read from the
    delivery.
    """
    placeholder_ts: str | None
    if commit_retrying_claim:
        if retry_lease_token and not _holds_retry_lease(
            redis_client=redis_client,
            config=config,
            delivery_id=slack_event_id,
            lease_token=retry_lease_token,
        ):
            log.warning(
                "delivery retry lease lost for %r before placeholder: "
                "channel=%r slack_identity=%r",
                slack_event_id,
                channel,
                slack_identity,
            )
            if retry_outcome is not None:
                retry_outcome.append("unavailable")
            return None
        current_claim = _decode_optional_str(
            redis_client.get(config.dedupe_key(slack_event_id))
        )
        if current_claim == "1":
            identity_extra = bot_identity if bot_identity is not None else SlackBotIdentity()
            drop(
                log,
                DropReason.DUPLICATE_DELIVERY,
                event_id=slack_event_id,
                lane=lane or delivery_kind,
                channel=channel,
                **identity_extra,
            )
            if retry_outcome is not None:
                retry_outcome.append("delivered")
            return None
        if current_claim != _retry_claim_marker(slack_event_id):
            log.warning(
                "delivery retry claim missing for %r before placeholder: "
                "channel=%r slack_identity=%r",
                slack_event_id,
                channel,
                slack_identity,
            )
            if retry_outcome is not None:
                retry_outcome.append("unavailable")
            return None
        placeholder_key = _retry_placeholder_key(config, slack_event_id)
        recorded_placeholder = _decode_optional_str(redis_client.get(placeholder_key))
        if recorded_placeholder:
            placeholder_ts = recorded_placeholder
        else:
            # None when the post failed: the turn is still queued, and the worker
            # posts a fresh reply because there is no placeholder to edit.
            placeholder_ts = _post_placeholder(
                web_client=web_client,
                config=config,
                log=log,
                slack_event_id=slack_event_id,
                channel=channel,
                thread_ts=thread_ts,
            )
            if isinstance(placeholder_ts, str) and placeholder_ts:
                ttl_s = max(config.dedupe_ttl_seconds, _retry_ttl_seconds(config))
                redis_client.set(placeholder_key, placeholder_ts, ex=ttl_s)
    else:
        # None when the post failed: the turn is still queued, and the worker
        # posts a fresh reply because there is no placeholder to edit.
        placeholder_ts = _post_placeholder(
            web_client=web_client,
            config=config,
            log=log,
            slack_event_id=slack_event_id,
            channel=channel,
            thread_ts=thread_ts,
        )

    # Nothing else goes between the placeholder and the XADD below. The Slack
    # assistant-thread status ("shimmer") used to sit right here, and it was the
    # wrong side of the durable write (#1312): a best-effort cosmetic call, whose
    # own failures are swallowed at debug, gating the only moment this turn
    # becomes recoverable. slack_sdk's retry handler puts the worst case near
    # 4.5s (see app.py's timeout constant), and Bolt has five shared listener
    # workers, so a handful of slow status calls could stall ingestion with no
    # visible explanation. The worker raises and lowers the shimmer now, which
    # also puts set and clear in one process instead of racing across two.
    queued = QueuedTurn(
        event_id=slack_event_id,
        conversation_id=thread_ts,
        author=author,
        text=text,
        # A person spoke, or a person clicked a button -- still a person, still
        # steerable -- so this turn MAY steer a live one. Stated rather than
        # left to the model default for the same reason `kind` is: a producer
        # that does not say what it is produces turns nobody can audit.
        source=TurnSource.SLACK,
        # The literal "slack" is this dispatcher stating what it is; it never
        # comes from config, because a Slack Socket Mode dispatcher that could
        # claim another kind is a misrouting vector. `adapter` is the identity
        # whose app the delivery arrived on, never a field of the delivery
        # (ADR-0168 decisions 2 and 3). Same rule, same reason, on both lanes.
        reply_handle=ReplyHandle(
            kind="slack",
            channel=channel,
            placeholder=placeholder_ts,
            adapter=minted_adapter(slack_identity),
        ),
        received_at=clock(),
        # Refs only, and derived BESIDE the text rather than folded into it: see
        # `inbound_attachments`. The empty list means "this delivery reported no
        # files I can reference", never "attachments are unsupported here".
        attachments=attachments,
    )
    if commit_retrying_claim:
        enqueue_result = _atomic_retry_enqueue(
            redis_client=redis_client,
            config=config,
            delivery_id=slack_event_id,
            turn=queued,
            lease_token=retry_lease_token,
        )
        if enqueue_result.status == "lease_lost":
            log.warning(
                "delivery retry lease lost for %r before enqueue: "
                "channel=%r slack_identity=%r",
                slack_event_id,
                channel,
                slack_identity,
            )
            if retry_outcome is not None:
                retry_outcome.append("unavailable")
            return None
        if enqueue_result.status == "duplicate":
            identity_extra = bot_identity if bot_identity is not None else SlackBotIdentity()
            drop(
                log,
                DropReason.DUPLICATE_DELIVERY,
                event_id=slack_event_id,
                lane=lane or delivery_kind,
                channel=channel,
                **identity_extra,
            )
            if retry_outcome is not None:
                retry_outcome.append("delivered")
            return None
        assert enqueue_result.stream_id is not None
        stream_id = enqueue_result.stream_id
    else:
        stream_id = enqueue(redis_client, config, queued)
    log.info(
        "enqueued %s %s as stream entry %s identity=%s slack_identity=%s",
        delivery_kind,
        slack_event_id,
        stream_id,
        release_identity(),
        slack_identity,
    )
    if retry_outcome is not None:
        retry_outcome.append("delivered")
    return stream_id


def _delivery_canary(
    *, lane: Lane, channel: str, slack_event_id: str, config: DispatcherConfig,
    slack_identity: str, log: logging.Logger,
) -> bool:
    """Shared read-only short circuit. @spec HTTP-INVOCATION-EXECUTION-19."""
    # A delivery canary proves Slack still delivers to this identity and
    # nothing more (#4960): count it and stop before relevance and admission,
    # so it never asks the API, posts a placeholder or mints a turn.
    if lane == "mention" and channel in config.slack_delivery_canary_channels:
        record_metric(
            "curie.slack.delivery_canary",
            attributes={"service.name": "curie-dispatcher", "slack_identity": slack_identity},
        )
        drop(
            log,
            DropReason.DELIVERY_CANARY,
            event_id=slack_event_id,
            level=logging.DEBUG,
            channel=channel,
        )
        return True

    return False


def _verified_voice_receiver(
    body: dict[str, Any], bot_user_id: str | None, authorized_team_id: str | None
) -> bool:
    authorizations = body.get("authorizations")
    if (
        not authorized_team_id
        or body.get("team_id") != authorized_team_id
        or not isinstance(authorizations, list)
        or len(authorizations) != 1
        or not isinstance(authorizations[0], dict)
    ):
        return False
    receiver = authorizations[0]
    return (
        receiver.get("is_bot") is True
        and receiver.get("user_id") == bot_user_id
        and receiver.get("team_id") == authorized_team_id
    )


def _voice_mention_receipt(
    *,
    body: dict[str, Any],
    event: dict[str, Any],
    delivery_id: str,
    channel_identity: str,
    bot_user_id: str | None,
    authorized_team_id: str | None,
    native_clip: bool,
    raw_text: object,
) -> SlackMentionReceipt | None:
    if (
        body.get("type") != "event_callback"
        or not bot_user_id
        or not isinstance(raw_text, str)
        or not _verified_voice_receiver(body, bot_user_id, authorized_team_id)
    ):
        return None
    evidence = slack_evidence(body)
    if evidence is None:
        return None
    try:
        if native_clip:
            file_id = hosted_voice_clip_id(event)
            if (
                file_id is None
                or ("subtype" in event and event["subtype"] != "file_share")
                or re.search(rf"<@{re.escape(bot_user_id)}(?:\|[^>]*)?>", raw_text) is None
            ):
                return None
            fields = {
                "version": 3,
                "body": "",
                "voice_file_id": file_id,
                "content_sha256": hashlib.sha256(raw_text.encode("utf-8")).hexdigest(),
            }
        else:
            if event.get("subtype") or ("files" in event and event["files"] != []):
                return None
            fields = {"version": 1, "body": raw_text, "bot_user_id": bot_user_id}
        return SlackMentionReceipt.model_validate(
            {
                **fields,
                "delivery_id": delivery_id,
                "channel_identity": channel_identity,
                "channel": event.get("channel"),
                "root_ts": event.get("thread_ts"),
                "message_ts": event.get("ts"),
                "user_id": event.get("user"),
                "evidence": evidence,
                "api_app_id": body.get("api_app_id"),
                "team_id": authorized_team_id,
            }
        )
    except (ValidationError, UnicodeEncodeError):
        return None


def _mapped_voice_root(
    config: DispatcherConfig, channel_identity: str, channel: str, root_ts: str
) -> bool | None:
    headers = {"X-API-Key": config.api_key, "Accept-Encoding": "identity"}
    inject_trace_context(headers)
    try:
        with httpx.stream(
            "POST",
            f"{config.api_base_url.rstrip('/')}/channels/factory-slack/mapped-root",
            json={"channel_identity": channel_identity, "channel": channel, "root_ts": root_ts},
            headers=headers,
            timeout=httpx.Timeout(connect=0.5, read=1.5, write=0.5, pool=0.5),
        ) as response:
            if response.status_code != 200:
                return None
            payload = bytearray()
            for chunk in response.iter_raw():
                if len(payload) + len(chunk) > 16:
                    return None
                payload.extend(chunk)
            mapped = json.loads(payload)
    except (httpx.HTTPError, httpx.InvalidURL, ValueError):
        return None
    return mapped if isinstance(mapped, bool) else None


def _stage_voice_mention(
    *,
    redis_client: "Redis",
    config: DispatcherConfig,
    body: dict[str, Any],
    event: dict[str, Any],
    lane: Lane,
    delivery_id: str,
    channel: str,
    slack_identity: str,
    bot_user_id: str | None,
    authorized_team_id: str | None,
) -> bool | DropReason:
    """Reserve an eligible mapped mention and write its receipt before the turn claim."""
    root_ts = event.get("thread_ts")
    message_ts = event.get("ts")
    if (
        not config.factory_voice_enabled
        or lane != "mention"
        or event.get("type") != "app_mention"
        or not isinstance(root_ts, str)
        or not root_ts
        or not isinstance(message_ts, str)
        or not message_ts
        or root_ts == message_ts
        or not isinstance(event.get("channel"), str)
        or not channel.startswith(("C", "G"))
        or event.get("channel_type") not in (None, "channel", "group")
        or event.get("subtype") not in (None, "file_share")
        or any(key in event for key in ("bot_id", "bot_profile", "app_id"))
    ):
        return False
    native_clip = has_native_voice_clip(event)
    raw_text = event.get("text")
    if not native_clip and not (
        bot_user_id and isinstance(raw_text, str) and voice_reply_text(raw_text, bot_user_id)
    ):
        return False
    channel_identity = minted_adapter(slack_identity)
    mapped = _mapped_voice_root(config, channel_identity, channel, root_ts)
    if mapped is None:
        return DropReason.VOICE_MAPPING_UNAVAILABLE
    if not mapped:
        return False
    receipt = _voice_mention_receipt(
        body=body,
        event=event,
        delivery_id=delivery_id,
        channel_identity=channel_identity,
        bot_user_id=bot_user_id,
        authorized_team_id=authorized_team_id,
        native_clip=native_clip,
        raw_text=raw_text,
    )
    if receipt is None:
        return DropReason.INVALID_VOICE_MENTION
    if write_receipt(redis_client, receipt, ttl_s=config.mention_receipt_ttl_seconds):
        return True
    # A listener can stop after storing the receipt and before the turn claim.
    # Resume only the delivery whose exact receipt was already stored.
    stored = redis_client.get(receipt_key(delivery_id))
    if isinstance(stored, (bytes, str)):
        try:
            if SlackMentionReceipt.model_validate_json(stored) == receipt:
                return True
        except ValidationError:
            pass
    return DropReason.INVALID_VOICE_MENTION


def _write_mention_receipt(
    *,
    redis_client: "Redis",
    config: DispatcherConfig,
    body: dict[str, Any],
    event: dict[str, Any],
    lane: Lane,
    driver: DeclaredDriver | None,
    delivery_id: str,
    channel: str,
    slack_identity: str,
    text: str,
) -> None:
    """Record the receipt a factory steering or kickoff decision reads (#5414, #5380).

    Only the native Socket Mode mention lane writes receipts. Text receipts
    cover three cases:

    1. A person replying in a channel thread: version 1, as before.
    2. A person's top-level channel mention whose text links an issue:
       version 1 with ``root_ts == message_ts``. A top-level mention without
       one writes none, since nothing would read it.
    3. A declared ADR 0202 driver's marked action, on a test installation and
       in the driver's own channel, at root or in a thread: version 2 naming
       the declared bot user and bot id. The event's ``user`` and its text are
       never read as identity.

    Every other bot (undeclared, a sibling identity, an allowlisted pair, or a
    declared driver off its installation or channel) writes none. A person who
    types the mark is a person.
    """

    if lane != "mention" or event.get("channel_type") == "im":
        return
    if event.get("subtype"):
        return
    thread_ts = event.get("thread_ts")
    message_ts = event.get("ts")
    if not isinstance(message_ts, str) or not message_ts:
        return
    if thread_ts is not None and (not isinstance(thread_ts, str) or not thread_ts):
        return
    # Slack echoes thread_ts equal to ts on a thread's parent message.
    root_ts = thread_ts if thread_ts is not None and thread_ts != message_ts else message_ts
    sender_bot = event.get("bot_id")
    if sender_bot:
        if (
            driver is None
            or not config.test_installation_enabled
            or driver.bot_id != sender_bot
            or driver.channel_id != channel
        ):
            return
        version: Literal[1, 2] = 2
        user_id = driver.bot_user_id
        driver_bot_id: str | None = driver.bot_id
        evidence = driver_evidence(body, driver.bot_user_id)
    else:
        user = event.get("user")
        if not isinstance(user, str) or not user:
            return
        if root_ts == message_ts and not find_issue_links(text):
            return
        version, user_id, driver_bot_id = 1, user, None
        evidence = slack_evidence(body)
    if evidence is None:
        return
    receipt = SlackMentionReceipt(
        version=version,
        delivery_id=delivery_id,
        channel_identity=minted_adapter(slack_identity),
        channel=channel,
        root_ts=root_ts,
        message_ts=message_ts,
        user_id=user_id,
        body=text,
        evidence=evidence,
        driver_bot_id=driver_bot_id,
    )
    write_receipt(redis_client, receipt, ttl_s=config.mention_receipt_ttl_seconds)


def delivery_retry_worker(app: object) -> DeliveryRetryWorker | None:
    """Return the DeliveryRetryWorker attached to ``app``, if any."""
    worker = getattr(app, "_curie_delivery_retry_worker", None)
    return worker if isinstance(worker, DeliveryRetryWorker) else None


def _retry_ttl_seconds(config: DispatcherConfig) -> int:
    return max(60, math.ceil(config.delivery_retry_window_s) + 300)


_ATOMIC_RETRY_ENQUEUE_LUA = """
local dedupe_key = KEYS[1]
local stream_key = KEYS[2]
local placeholder_key = KEYS[3]
local lease_key = KEYS[4]
local expected_marker = ARGV[1]
local dedupe_ttl_s = tonumber(ARGV[2])
local lease_token = ARGV[3]

if lease_token ~= "" and redis.call("GET", lease_key) ~= lease_token then
    return {"err", "lease_lost"}
end
local current_claim = redis.call("GET", dedupe_key)
if current_claim == "1" then
    return {"err", "duplicate"}
end
if current_claim ~= expected_marker then
    return {"err", "lease_lost"}
end

local xadd_args = {}
for i = 4, #ARGV do
    xadd_args[#xadd_args + 1] = ARGV[i]
end
local stream_id = redis.call("XADD", stream_key, "*", unpack(xadd_args))
if redis.call("TTL", dedupe_key) > 0 then
    redis.call("SET", dedupe_key, "1", "KEEPTTL")
else
    redis.call("SET", dedupe_key, "1", "EX", dedupe_ttl_s)
end
redis.call("DEL", placeholder_key)
return {"ok", stream_id}
"""

_COMMIT_CLAIM_LUA = """
if redis.call("TTL", KEYS[1]) > 0 then
    redis.call("SET", KEYS[1], "1", "KEEPTTL")
else
    redis.call("SET", KEYS[1], "1", "EX", tonumber(ARGV[1]))
end
redis.call("DEL", KEYS[2])
return 1
"""

_RELEASE_RETRY_CLAIM_LUA = """
if redis.call("GET", KEYS[1]) == ARGV[1] then
    redis.call("DEL", KEYS[1])
end
redis.call("DEL", KEYS[2])
return 1
"""


@dataclass(frozen=True)
class _RetryEnqueueResult:
    status: Literal["enqueued", "duplicate", "lease_lost"]
    stream_id: str | None = None


def _decode_optional_str(value: Any) -> str | None:
    if value is None:
        return None
    if isinstance(value, bytes):
        return value.decode("utf-8", errors="replace")
    return str(value)


def _retry_claim_marker(delivery_id: str) -> str:
    return f"retry:{delivery_id}"


def _retry_placeholder_key(config: DispatcherConfig, delivery_id: str) -> str:
    return f"{config.delivery_retry_prefix}placeholder:{delivery_id}"


def _retry_lease_key(config: DispatcherConfig, delivery_id: str) -> str:
    return f"{config.delivery_retry_prefix}lease:{delivery_id}"


def _holds_retry_lease(
    *,
    redis_client: "Redis",
    config: DispatcherConfig,
    delivery_id: str,
    lease_token: str,
) -> bool:
    return (
        _decode_optional_str(redis_client.get(_retry_lease_key(config, delivery_id)))
        == lease_token
    )


def _claim_for_delivery(
    *,
    redis_client: "Redis",
    config: DispatcherConfig,
    delivery_id: str,
    retrying: bool,
    lease_token: str | None = None,
) -> Literal["claimed", "duplicate", "lease_lost"]:
    if not retrying:
        return "claimed" if claim_event(redis_client, config, delivery_id) else "duplicate"
    if lease_token and not _holds_retry_lease(
        redis_client=redis_client,
        config=config,
        delivery_id=delivery_id,
        lease_token=lease_token,
    ):
        return "lease_lost"
    marker = _retry_claim_marker(delivery_id)
    key = config.dedupe_key(delivery_id)
    if redis_client.set(key, marker, nx=True, ex=config.dedupe_ttl_seconds):
        return "claimed"
    existing = _decode_optional_str(redis_client.get(key))
    if existing == marker:
        return "claimed"
    return "duplicate"


def _atomic_retry_enqueue(
    *,
    redis_client: "Redis",
    config: DispatcherConfig,
    delivery_id: str,
    turn: QueuedTurn,
    lease_token: str | None,
) -> _RetryEnqueueResult:
    attributes = {"service.name": "curie-dispatcher", "source": "dispatcher"}
    error: Exception | None = None
    outcome = "failure"
    result: _RetryEnqueueResult | None = None
    with operation_span(
        "curie.queue.enqueue",
        kind=SpanKind.PRODUCER,
        attributes=attributes,
    ) as span:
        try:
            fields = to_stream_fields(turn)
            flat_fields: list[str] = []
            for field_key, field_val in fields.items():
                flat_fields.append(field_key)
                flat_fields.append(field_val)
            raw = redis_client.eval(
                _ATOMIC_RETRY_ENQUEUE_LUA,
                4,
                config.dedupe_key(delivery_id),
                config.stream,
                _retry_placeholder_key(config, delivery_id),
                _retry_lease_key(config, delivery_id),
                _retry_claim_marker(delivery_id),
                str(config.dedupe_ttl_seconds),
                lease_token or "",
                *flat_fields,
            )
            if not isinstance(raw, list) or len(raw) < 2:
                raise RuntimeError("unexpected retry enqueue response")
            kind = _decode_optional_str(raw[0])
            detail = _decode_optional_str(raw[1])
            if kind == "ok" and detail is not None:
                outcome = "success"
                span.add_event("queue.enqueued", {"outcome": "success"})
                result = _RetryEnqueueResult(status="enqueued", stream_id=detail)
            elif kind == "err" and detail == "duplicate":
                result = _RetryEnqueueResult(status="duplicate")
            elif kind == "err" and detail == "lease_lost":
                result = _RetryEnqueueResult(status="lease_lost")
            else:
                raise RuntimeError(f"unexpected retry enqueue result: {kind}:{detail}")
        except Exception as exc:  # noqa: BLE001 - preserve enqueue exception semantics
            error = exc
            span.set_status(StatusCode.ERROR)
            span.add_event("queue.enqueue.failed", {"outcome": "failure"})
    if error is not None or (result is not None and result.status == "enqueued"):
        record_metric("curie.queue.enqueue", attributes={**attributes, "outcome": outcome})
    if error is not None:
        raise error
    assert result is not None
    if result.status == "enqueued":
        record_metric(
            "curie.turn.accepted",
            attributes={
                "service.name": "curie-dispatcher",
                "source": "dispatcher",
                "outcome": "accepted",
            },
        )
    return result


def _commit_delivery_claim(
    *,
    redis_client: "Redis",
    config: DispatcherConfig,
    delivery_id: str,
) -> None:
    redis_client.eval(
        _COMMIT_CLAIM_LUA,
        2,
        config.dedupe_key(delivery_id),
        _retry_placeholder_key(config, delivery_id),
        str(config.dedupe_ttl_seconds),
    )


def _release_uncommitted_retry_claim(
    *,
    redis_client: "Redis",
    config: DispatcherConfig,
    delivery_id: str,
) -> None:
    redis_client.eval(
        _RELEASE_RETRY_CLAIM_LUA,
        2,
        config.dedupe_key(delivery_id),
        _retry_placeholder_key(config, delivery_id),
        _retry_claim_marker(delivery_id),
    )


def _sanitized_action_body(body: Mapping[str, Any]) -> dict[str, Any]:
    """Keep only minimal non-secret fields required to replay ``process_action``."""
    sanitized: dict[str, Any] = {}
    for key in (
        "trigger_id",
        "type",
        "api_app_id",
        "enterprise_id",
        "context_enterprise_id",
        "is_enterprise_install",
    ):
        if key in body:
            sanitized[key] = body[key]

    channel = body.get("channel")
    if isinstance(channel, Mapping) and "id" in channel:
        sanitized["channel"] = {"id": channel["id"]}

    message = body.get("message")
    if isinstance(message, Mapping):
        sanitized_message = {
            key: message[key] for key in ("ts", "thread_ts") if key in message
        }
        if sanitized_message:
            sanitized["message"] = sanitized_message

    user = body.get("user")
    if isinstance(user, Mapping):
        sanitized_user = {
            key: user[key] for key in ("id", "team_id", "enterprise_id") if key in user
        }
        if sanitized_user:
            sanitized["user"] = sanitized_user

    actions = body.get("actions")
    if isinstance(actions, list) and actions and isinstance(actions[0], Mapping):
        first_action = actions[0]
        sanitized_action = {
            key: first_action[key]
            for key in ("action_id", "value", "action_ts")
            if key in first_action
        }
        if sanitized_action:
            sanitized["actions"] = [sanitized_action]

    enterprise = body.get("enterprise")
    if isinstance(enterprise, Mapping) and "id" in enterprise:
        sanitized["enterprise"] = {"id": enterprise["id"]}

    team = body.get("team")
    if isinstance(team, Mapping) and "enterprise_id" in team:
        sanitized["team"] = {"enterprise_id": team["enterprise_id"]}

    authorizations = body.get("authorizations")
    if isinstance(authorizations, list):
        sanitized_auths = [
            {
                key: auth[key]
                for key in ("user_id", "enterprise_id", "is_enterprise_install")
                if key in auth
            }
            for auth in authorizations
            if isinstance(auth, Mapping)
        ]
        if sanitized_auths:
            sanitized["authorizations"] = sanitized_auths

    return sanitized


def _persist_retry(
    *,
    retry_worker: DeliveryRetryWorker | None,
    redis_client: "Redis",
    config: DispatcherConfig,
    record: PendingRetryRecord,
) -> bool:
    if retry_worker is not None:
        return retry_worker.enqueue(record)
    store = DeliveryRetryStore(redis_client, prefix=config.delivery_retry_prefix)
    next_at = min(record.expires_at, record.created_at + config.delivery_retry_initial_s)
    return store.enqueue(record, next_attempt_at=next_at, ttl_s=_retry_ttl_seconds(config))


def process_event(
    *,
    body: dict[str, Any],
    event: dict[str, Any],
    lane: Lane,
    web_client: WebClient,
    redis_client: "Redis",
    config: DispatcherConfig,
    slack_identity: str,
    admission: AdmissionGate,
    bot_user_id: str | None = None,
    bot_id: str | None = None,
    authorized_team_id: str | None = None,
    identity_bots: Mapping[str, str] | None = None,
    approval_resolver: ApprovalResolveClient | None = None,
    clock: Clock = _utc_now_iso,
    logger: logging.Logger | None = None,
    _retry_worker: DeliveryRetryWorker | None = None,
    _retrying: bool = False,
    _retry_outcome: list[RetryOutcome] | None = None,
    _retry_lease_token: str | None = None,
) -> str | None:
    """Dedupe, post the placeholder, and enqueue one Slack event.

    ``lane`` says which subscribed lane the delivery arrived on; the
    bot-authorship rule is lane-specific (see ``relevance.classify``) and cannot
    be inferred from the event body alone.

    ``slack_identity`` is the identity whose app this delivery arrived on. It
    is fixed when the listener is registered, and nothing in ``body`` or
    ``event`` can change it. It has no default, so a lane that forgets to pass
    it fails instead of minting ``default``'s turn.

    ``identity_bots`` maps the bot id of each identity this installation connects
    to its bot user id, from preflight's ``auth.test`` (ADR-0168 decision 6). A
    delivery from one of those bots is admitted in a thread, and its author is
    that bot user, never the event's ``user``, so the worker's sibling limit can
    recognise it. That bot user is what an approval this turn raises later
    shows as "Requested by", and what the agent sees as the turn's ``user``.

    ``admission`` is the caller-list check (ADR 0175). It has no default, so
    no lane can start a turn without asking.

    ``bot_user_id`` and ``bot_id`` are Bolt's authorized identity for this
    request. Besides stripping the self-mention, they prove whether a thread's
    root is this bot's own post, which a reply then quotes as untrusted context
    (``thread_context``, spec slack-alert-followup-context).

    Returns the Valkey Stream id when a job was enqueued, or None when the event
    was refused. Every refusal is logged with its enumerated ``DropReason``.
    """
    log = logger or logging.getLogger(__name__)

    # ENVELOPE VALIDATION FIRST, AND BEFORE THE CLAIM (#2006). Everything the
    # mint site needs is read with `.get` and checked here, because indexing it
    # later is the silent-loss shape this ticket closes: `body["event_id"]`
    # raised before any claim (Bolt acked, swallowed the exception, message
    # gone), and `event["ts"]`/`event["channel"]` raised *after* `claim_event`
    # succeeded -- so the claim outlived a turn that never existed and Slack's
    # redelivery was refused as an already-seen delivery. Refusing through the
    # normal `drop` path leaves the key free and the refusal visible.
    #
    # Reply in-thread: for a root message the thread key is its own ts.
    slack_event_id = str(body.get("event_id") or "")
    channel = str(event.get("channel") or "")
    thread_ts = str(event.get("thread_ts") or event.get("ts") or "")
    bot_identity = slack_bot_identity(
        body=body, bot_user_id=bot_user_id, slack_identity=slack_identity,
    )
    missing = missing_envelope_fields(
        {"event_id": slack_event_id, "channel": channel, "thread_ts_or_ts": thread_ts}
    )
    if missing:
        drop(
            log,
            DropReason.MALFORMED_ENVELOPE,
            event_id=slack_event_id,
            lane=lane,
            channel=channel,
            missing=missing,
            **bot_identity,
        )
        if _retry_outcome is not None:
            _retry_outcome.append("refused")
        return None

    if _delivery_canary(
        lane=lane, channel=channel, slack_event_id=slack_event_id, config=config,
        slack_identity=slack_identity, log=log,
    ):
        if _retry_outcome is not None:
            _retry_outcome.append("refused")
        return None

    bots = identity_bots or {}
    # Derive the full Block Kit/attachment body before reading the mark; a
    # non-empty top-level text remains byte-identical (#2006). The raw body
    # feeds only the factory steering receipt; every other use is normalized.
    raw_text = derive_text(event)
    text = _strip_self_mention(raw_text, bot_user_id)
    marked = lane == "mention" and bool(event.get("bot_id")) and text.startswith(MARK)
    driver = declared_driver(config, event) if marked else None
    reason = classify(
        event,
        lane=lane,
        threaded_bot_allowlist=config.slack_threaded_bot_allowlist,
        identity_bot_ids=bots.keys(),
        marked_test_action=marked,
    )
    if reason is not None:
        drop(
            log,
            reason,
            event_id=slack_event_id,
            lane=lane,
            channel=channel,
            **bot_identity,
        )
        if _retry_outcome is not None:
            _retry_outcome.append("refused")
        return None

    with operation_span(
        "curie.turn.ingress",
        kind=SpanKind.CONSUMER,
        attributes={"service.name": "curie-dispatcher", "source": "dispatcher"},
    ):
        sender_bot = event.get("bot_id")
        author = (
            driver.bot_user_id
            if driver is not None
            else (bots.get(sender_bot, "") if isinstance(sender_bot, str) else "")
            or str(event.get("user") or "")
        )
        delivery_id = delivery_key(slack_event_id, slack_identity)
        if not _retrying:
            retry_store = (
                _retry_worker.store
                if _retry_worker is not None
                else DeliveryRetryStore(redis_client, prefix=config.delivery_retry_prefix)
            )
            if retry_store.is_queued(slack_identity, delivery_id):
                drop(
                    log,
                    DropReason.DUPLICATE_DELIVERY,
                    event_id=delivery_id,
                    lane=lane,
                    channel=channel,
                    **bot_identity,
                )
                return None
        refusal = _refused_caller(
            admission=admission,
            log=log,
            event_id=delivery_id,
            channel=channel,
            slack_identity=slack_identity,
            # The turn's author as well: for a sibling identity's bot that is
            # its bot user id (ADR-0168 decision 6), which an operator may
            # have listed instead of the bot id.
            callers=list(
                dict.fromkeys(
                    [author, str(sender_bot)]
                    if driver is not None
                    else [author, *_event_callers(event)]
                )
            ),
            lane=lane,
            body=body,
            web_client=web_client,
            bot_user_id=bot_user_id,
            honor_backoff=not _retrying,
            log_unavailable=not _retrying,
        )
        if refusal is not None:
            if refusal is DropReason.ADMISSION_UNAVAILABLE:
                if not _retrying:
                    now = time.time()
                    _persist_retry(
                        retry_worker=_retry_worker,
                        redis_client=redis_client,
                        config=config,
                        record=PendingRetryRecord(
                            mode="event",
                            slack_identity=slack_identity,
                            lane=lane,
                            delivery_id=delivery_id,
                            event_id=slack_event_id,
                            channel=channel,
                            bot_user_id=bot_user_id,
                            api_app_id=bot_identity.get("api_app_id")
                            if isinstance(bot_identity.get("api_app_id"), str)
                            else None,
                            bot_id=bot_id,
                            authorized_team_id=authorized_team_id,
                            body=body,
                            event=event,
                            placeholder=None,
                            placeholder_attempted=False,
                            may_have_queued=False,
                            resolved_dm_text=None,
                            created_at=now,
                            expires_at=now + config.delivery_retry_window_s,
                        ),
                    )
                elif _retry_outcome is not None:
                    _retry_outcome.append("unavailable")
            elif _retry_outcome is not None:
                _retry_outcome.append("refused")
            return None
        voice_turn = _stage_voice_mention(
            redis_client=redis_client,
            config=config,
            body=body,
            event=event,
            lane=lane,
            delivery_id=delivery_id,
            channel=channel,
            slack_identity=slack_identity,
            bot_user_id=bot_user_id,
            authorized_team_id=authorized_team_id,
        )
        if isinstance(voice_turn, DropReason):
            drop(
                log,
                voice_turn,
                event_id=delivery_id,
                lane=lane,
                channel=channel,
                **bot_identity,
            )
            if _retry_outcome is not None:
                _retry_outcome.append(
                    "unavailable"
                    if voice_turn is DropReason.VOICE_MAPPING_UNAVAILABLE
                    else "refused"
                )
            return None
        # Factory steering and kickoff evidence (#5414, #5380): a person's
        # thread reply or issue-linking top-level mention, or a declared
        # driver's marked action, records what was said, and who said it, under
        # the delivery id. Before the claim, so a crash between the two leaves a
        # redelivery that still finds it; NX, so a redelivery never rewrites
        # it. The body is the derived event text exactly as Slack delivered it,
        # before the self-mention strip and any thread context or DM continuity
        # rewrite. A Valkey failure here raises like the claim's.
        if not voice_turn:
            _write_mention_receipt(
                redis_client=redis_client,
                config=config,
                body=body,
                event=event,
                lane=lane,
                driver=driver,
                delivery_id=delivery_id,
                channel=channel,
                slack_identity=slack_identity,
                text=raw_text,
            )
        claim_status = _claim_for_delivery(
            redis_client=redis_client,
            config=config,
            delivery_id=delivery_id,
            retrying=_retrying,
            lease_token=_retry_lease_token,
        )
        if claim_status == "lease_lost":
            log.warning(
                "delivery retry lease lost for %r before claim: channel=%r slack_identity=%r",
                delivery_id,
                channel,
                slack_identity,
            )
            if _retry_outcome is not None:
                _retry_outcome.append("unavailable")
            return None
        if claim_status == "duplicate":
            drop(
                log,
                DropReason.DUPLICATE_DELIVERY,
                event_id=delivery_id,
                lane=lane,
                channel=channel,
                **bot_identity,
            )
            if _retry_outcome is not None:
                _retry_outcome.append("delivered")
            return None

        if marked:
            admitted = (
                config.test_installation_enabled
                and driver is not None
                and driver.channel_id == channel
            )
            # Reserved approval verbs always terminate here, including malformed
            # forms: they never become a turn or consume the thread turn budget.
            command = text[len(MARK) :].strip().split()
            if command and command[0] in ("approve", "reject"):
                handled = (
                    admitted
                    and len(command) == 2
                    and bool(event.get("thread_ts"))
                    and approval_resolver is not None
                    and resolve_driver_reply(
                        approval_id=command[1],
                        decision="approved" if command[0] == "approve" else "rejected",
                        subject=author,
                        channel=channel,
                        thread_ts=thread_ts,
                        bot_user_id=bot_user_id,
                        bot_id=bot_id,
                        web_client=web_client,
                        resolver=approval_resolver,
                        log=log,
                    )
                )
                if not handled:
                    drop(
                        log,
                        DropReason.TEST_ACTION_REFUSED,
                        event_id=delivery_id,
                        lane=lane,
                        channel=channel,
                        **bot_identity,
                    )
                    web_client.chat_postMessage(channel=channel, thread_ts=thread_ts, text=REFUSAL)
                    if _retry_outcome is not None:
                        _retry_outcome.append("refused")
                else:
                    if _retrying:
                        _commit_delivery_claim(
                            redis_client=redis_client,
                            config=config,
                            delivery_id=delivery_id,
                        )
                    if _retry_outcome is not None:
                        _retry_outcome.append("delivered")
                return None
            is_ping = text == f"{MARK} ping"
            ping = is_ping and not event.get("thread_ts")
            if admitted and ping:
                assert driver is not None
                web_client.chat_postMessage(
                    channel=channel,
                    thread_ts=thread_ts,
                    text=f"This installation accepts test actions from <@{driver.bot_user_id}>.",
                )
                if _retrying:
                    _commit_delivery_claim(
                        redis_client=redis_client,
                        config=config,
                        delivery_id=delivery_id,
                    )
                if _retry_outcome is not None:
                    _retry_outcome.append("delivered")
                return None
            if (
                not admitted
                or (is_ping and not ping)
                or not reserve_turn(
                    redis_client, config, identity=slack_identity, channel=channel, thread=thread_ts
                )
            ):
                drop(
                    log,
                    DropReason.TEST_ACTION_REFUSED,
                    event_id=delivery_id,
                    lane=lane,
                    channel=channel,
                    **bot_identity,
                )
                web_client.chat_postMessage(channel=channel, thread_ts=thread_ts, text=REFUSAL)
                if _retry_outcome is not None:
                    _retry_outcome.append("refused")
                return None

        if voice_turn:
            text = FACTORY_VOICE_TURN
            attachments = []
        else:
            text = SlackThreadContext(redis_client, web_client, config, logger=log).resolve(
                event=event, lane=lane, bot_user_id=bot_user_id, bot_id=bot_id, text=text,
            )
            text = SlackDmContinuity(web_client, config, logger=log).resolve(
                event, bot_user_id, bot_id, text, body=body,
            )
            attachments = derive_attachments(event)

        stream_id = _mint_turn(
            web_client=web_client,
            redis_client=redis_client,
            config=config,
            log=log,
            clock=clock,
            slack_event_id=delivery_id,
            delivery_kind="slack event",
            author=author,
            text=text,
            attachments=attachments,
            channel=channel,
            thread_ts=thread_ts,
            slack_identity=slack_identity,
            commit_retrying_claim=_retrying,
            retry_lease_token=_retry_lease_token,
            lane=lane,
            bot_identity=bot_identity,
            retry_outcome=_retry_outcome,
        )
        return stream_id


def action_command(action: dict[str, Any]) -> str:
    """The command a clicked Block Kit action carries: its ``value`` if set, else
    its ``action_id`` (the ss-template convention where a button's id is the
    command it runs)."""
    value = action.get("value")
    return str(value) if value else str(action.get("action_id", ""))


def _action_approval_id(body: dict[str, Any]) -> str:
    actions = body.get("actions") or []
    return str(actions[0].get("value") or "") if actions else ""


def _action_channel_id(body: dict[str, Any]) -> str:
    return str((body.get("channel") or {}).get("id") or "")


def _action_user_id(body: dict[str, Any]) -> str:
    return str((body.get("user") or {}).get("id") or "")


def process_action(
    *,
    body: dict[str, Any],
    web_client: WebClient,
    redis_client: "Redis",
    config: DispatcherConfig,
    slack_identity: str,
    admission: AdmissionGate,
    bot_user_id: str | None = None,
    clock: Clock = _utc_now_iso,
    logger: logging.Logger | None = None,
    _retry_worker: DeliveryRetryWorker | None = None,
    _retrying: bool = False,
    _retry_outcome: list[RetryOutcome] | None = None,
    _retry_lease_token: str | None = None,
) -> str | None:
    """Normalize a Block Kit button click into a turn: dedupe, post an in-thread
    placeholder, and enqueue a ``QueuedTurn`` whose text is the button's
    command. The worker answers it exactly as if the user had typed that command.

    Same four steps as ``process_event`` (ack is Bolt's, before this runs); no
    decision about *how* the turn is answered lives here -- that is the worker's.
    ``slack_identity`` and ``admission`` are required for the same reasons as
    on ``process_event``: the clicking user is the caller the list judges.
    """
    log = logger or logging.getLogger(__name__)
    bot_identity = slack_bot_identity(
        body=body, bot_user_id=bot_user_id, slack_identity=slack_identity,
    )
    raw_channel = str((body.get("channel") or {}).get("id") or "")

    # A click carries no Slack event_id; the trigger_id is the interaction's own
    # identity and is what the synthesized dedupe key below is built from, so it
    # is the useful thing to name in a pre-claim drop.
    interaction_id = str(body.get("trigger_id") or "")

    actions = body.get("actions") or []
    if not actions:
        drop(
            log,
            DropReason.NO_ACTION_IN_PAYLOAD,
            event_id=interaction_id,
            lane="action",
            channel=raw_channel,
            **bot_identity,
        )
        if _retry_outcome is not None:
            _retry_outcome.append("refused")
        return None
    # Approval-card buttons (#246) resolve through the API, never become a
    # turn. Bolt runs every matching listener, so this catch-all sees the
    # click too and must yield to the dedicated approval listener.
    action_id = str(actions[0].get("action_id", ""))
    if (
        is_approval_action(action_id)
        or action_id in (CONNECT_ACCOUNT_ACTION_ID, SOURCE_ACK_ACTION_ID)
    ):
        # URL buttons open a browser; confirming one must not replay a turn.
        # Toggling a card's source acknowledgement (ADR 0297) resolves nothing.
        if _retry_outcome is not None:
            _retry_outcome.append("refused")
        return None
    command = action_command(actions[0])
    if not command:
        drop(
            log,
            DropReason.EMPTY_ACTION_COMMAND,
            event_id=interaction_id,
            lane="action",
            channel=raw_channel,
            **bot_identity,
        )
        if _retry_outcome is not None:
            _retry_outcome.append("refused")
        return None

    # The catch-all matcher fires on *every* block action, including ones from an
    # App Home tab or a modal, which carry no channel and no message. We can only
    # turn a click into an in-thread reply when both are present. Bail here --
    # before the idempotency claim -- so a channel-less click neither KeyErrors on
    # body["channel"]["id"], nor burns the dedupe key (which would drop the Slack
    # redelivery too), nor posts an un-threaded placeholder against a thread_ts of
    # "" (a lock key shared across all such clicks in the kernel).
    channel = (body.get("channel") or {}).get("id")
    message = body.get("message") or {}
    # Reply in the clicked message's thread (its thread_ts, or its own ts if root).
    thread_ts = message.get("thread_ts") or message.get("ts")
    if not channel or not thread_ts:
        drop(
            log,
            DropReason.UNADDRESSABLE_ACTION,
            event_id=interaction_id,
            lane="action",
            channel=str(channel or ""),
            **bot_identity,
        )
        if _retry_outcome is not None:
            _retry_outcome.append("refused")
        return None

    # A click carries no Slack event_id, so synthesize a stable idempotency key
    # from the interaction; a re-delivered click cannot enqueue (or post a second
    # placeholder) twice, same as the event dedupe.
    interaction = interaction_id or (
        f"{actions[0].get('action_ts', '')}-{actions[0].get('action_id', '')}"
    )
    # The same pre-claim envelope validation `process_event` does, for the one
    # field this mint site requires and has not already checked: the identity
    # the dedupe key is built from. `strip("-")` collapses the synthesized
    # "<action_ts>-<action_id>" to "" when the payload carried neither, and
    # claiming `action--` would burn ONE key shared by every such click --
    # refusing the first and every later one as an already-seen delivery.
    missing = missing_envelope_fields({"trigger_id_or_action_ts": interaction.strip("-")})
    if missing:
        drop(
            log,
            DropReason.MALFORMED_ENVELOPE,
            event_id=interaction_id,
            lane="action",
            channel=channel,
            missing=missing,
            **bot_identity,
        )
        if _retry_outcome is not None:
            _retry_outcome.append("refused")
        return None
    slack_event_id = delivery_key(f"action-{interaction}", slack_identity)
    with operation_span(
        "curie.turn.ingress",
        kind=SpanKind.CONSUMER,
        attributes={"service.name": "curie-dispatcher", "source": "dispatcher"},
    ):
        user = (body.get("user") or {}).get("id", "")
        if not _retrying:
            retry_store = (
                _retry_worker.store
                if _retry_worker is not None
                else DeliveryRetryStore(redis_client, prefix=config.delivery_retry_prefix)
            )
            if retry_store.is_queued(slack_identity, slack_event_id):
                drop(
                    log,
                    DropReason.DUPLICATE_DELIVERY,
                    event_id=slack_event_id,
                    lane="action",
                    channel=channel,
                    **bot_identity,
                )
                return None
        refusal = _refused_caller(
            admission=admission,
            log=log,
            event_id=slack_event_id,
            channel=channel,
            slack_identity=slack_identity,
            callers=[str(user)] if user else [],
            lane="action",
            body=body,
            web_client=web_client,
            bot_user_id=bot_user_id,
            honor_backoff=not _retrying,
            log_unavailable=not _retrying,
        )
        if refusal is not None:
            if refusal is DropReason.ADMISSION_UNAVAILABLE:
                if not _retrying:
                    now = time.time()
                    _persist_retry(
                        retry_worker=_retry_worker,
                        redis_client=redis_client,
                        config=config,
                        record=PendingRetryRecord(
                            mode="action",
                            slack_identity=slack_identity,
                            lane="action",
                            delivery_id=slack_event_id,
                            event_id=interaction,
                            channel=channel,
                            bot_user_id=bot_user_id,
                            api_app_id=bot_identity.get("api_app_id")
                            if isinstance(bot_identity.get("api_app_id"), str)
                            else None,
                            bot_id=None,
                            authorized_team_id=None,
                            body=_sanitized_action_body(body),
                            event=None,
                            placeholder=None,
                            placeholder_attempted=False,
                            may_have_queued=False,
                            resolved_dm_text=None,
                            created_at=now,
                            expires_at=now + config.delivery_retry_window_s,
                        ),
                    )
                elif _retry_outcome is not None:
                    _retry_outcome.append("unavailable")
            elif _retry_outcome is not None:
                _retry_outcome.append("refused")
            return None
        claim_status = _claim_for_delivery(
            redis_client=redis_client,
            config=config,
            delivery_id=slack_event_id,
            retrying=_retrying,
            lease_token=_retry_lease_token,
        )
        if claim_status == "lease_lost":
            log.warning(
                "delivery retry lease lost for %r before claim: channel=%r slack_identity=%r",
                slack_event_id,
                channel,
                slack_identity,
            )
            if _retry_outcome is not None:
                _retry_outcome.append("unavailable")
            return None
        if claim_status == "duplicate":
            drop(
                log,
                DropReason.DUPLICATE_DELIVERY,
                event_id=slack_event_id,
                lane="action",
                channel=channel,
                **bot_identity,
            )
            if _retry_outcome is not None:
                _retry_outcome.append("delivered")
            return None

        # The shared tail: same claim -> placeholder -> XADD ordering as
        # `process_event`, because it IS `process_event`'s, so the same release rule
        # and the same `QueuedTurn` shape apply on this lane by construction.
        stream_id = _mint_turn(
            web_client=web_client,
            redis_client=redis_client,
            config=config,
            log=log,
            clock=clock,
            slack_event_id=slack_event_id,
            delivery_kind="block action",
            author=user,
            text=command,
            # A Block Kit click carries no upload: its payload has a `message`
            # and an `actions` array, never a `files` array. Stated as empty
            # rather than left to the model default, so this lane's answer is
            # visible at the call site (ADR-0096 D4.4's rule for `adapter`).
            attachments=[],
            channel=channel,
            thread_ts=thread_ts,
            slack_identity=slack_identity,
            commit_retrying_claim=_retrying,
            retry_lease_token=_retry_lease_token,
            lane="action",
            bot_identity=bot_identity,
            retry_outcome=_retry_outcome,
        )
        return stream_id


class _DriverApprovalProbe:
    """One read-only worker, no backlog, and a bounded per-envelope result wait.

    Only the requesting middleware can continue a delivery. A late worker may
    refresh the ordinary admission cache but cannot acknowledge, claim, mint,
    or resolve anything. A stuck read holds this lane closed until it recovers
    or the process restarts; it cannot grow more workers or queued requests.
    """

    def __init__(self) -> None:
        self._busy = threading.Lock()
        self._started = False
        self._work: Queue[tuple[Callable[[], int | None], threading.Event, list[int | None]]] = (
            Queue(maxsize=1)
        )

    def _run(self) -> None:
        while True:
            call, done, result = self._work.get()
            try:
                result.append(call())
            except Exception as exc:  # noqa: BLE001 - worker boundary must fail closed
                logging.getLogger(__name__).warning(
                    "test driver ownership check failed: %s", type(exc).__name__
                )
                result.append(503)
            finally:
                # Keep the slot until the actual read-only task exits. Results
                # are local to this envelope and published before signalling.
                self._busy.release()
                done.set()
                self._work.task_done()

    def check(self, call: Callable[[], int | None], *, wait_s: float = 1.0) -> int | None:
        deadline = time.monotonic() + wait_s
        if not self._busy.acquire(blocking=False):
            return 503
        done = threading.Event()
        result: list[int | None] = []
        try:
            if not self._started:
                threading.Thread(
                    target=self._run, daemon=True, name="driver-approval-probe"
                ).start()
                self._started = True
            self._work.put_nowait((call, done, result))
        except (RuntimeError, Full):
            self._busy.release()
            return 503
        if not done.wait(max(0.0, deadline - time.monotonic())):
            return 503
        # Completion racing the deadline never authorizes a late delivery.
        if time.monotonic() >= deadline:
            return 503
        return result[0]


def register_handlers(
    app: App,
    *,
    web_client: WebClient,
    redis_client: "Redis",
    config: DispatcherConfig,
    clock: Clock = _utc_now_iso,
    logger: logging.Logger | None = None,
    resolver: ApprovalResolveClient | None = None,
    slack_identity: str = DEFAULT_IDENTITY,
    identity_bots: Mapping[str, str] | None = None,
    admission: AdmissionGate | None = None,
    identity_client: IdentityResolver | None = None,
    http_receiver: HttpReceiverRuntime | None = None,
    retry_worker: DeliveryRetryWorker | None = None,
) -> None:
    """Wire the app_mention, (direct-message) message, block-action, and
    approval-card listeners. ``resolver`` (the approvals API client) is
    injectable for tests; None builds the production client from config.
    ``slack_identity`` is the identity this app is; every turn either lane
    mints carries it. ``identity_bots`` is passed to both lanes' ``process_event``.
    ``admission`` is the caller-list gate (ADR 0175); None builds the production
    one from config, and ``run`` passes one shared gate to every identity's app
    so they share one cache. ``identity_client`` is the log-only principal
    lookup (#2910); None builds the production one from config, and a build
    that yields None registers no lookup at all."""

    # @spec HTTP-INVOCATION-EXECUTION-19: selection is explicit and cannot fall back.
    if http_receiver is not None and (
        type(http_receiver) is not HttpReceiverRuntime
        or http_receiver.identity_name != slack_identity
    ):
        raise ValueError("invalid_http_receiver_runtime")
    approval_resolver = resolver if resolver is not None else build_resolver(config)
    # @spec HTTP-APPROVAL-CONTINUITY-7: the only caller of the selected answer path.
    selected_answers = (
        None if http_receiver is None
        else SelectedApprovalAnswers(http_receiver, config.approval_chat_attester_secret)
    )

    def _answer_selected(body: dict[str, Any], decision: str) -> None:
        """@spec HTTP-APPROVAL-CONTINUITY-7: post-ack answer and render, never raising."""
        assert selected_answers is not None
        try:
            click = resolve_approval_action(
                body=body, decision=decision, resolver=selected_answers, logger=logger,
            )
            if click is not None:
                render_approval_action(click, web_client=web_client, logger=logger)
        except Exception as exc:  # noqa: BLE001 - a raise past the ack eats the ack
            log.warning("selected approval answer failed: %s", type(exc).__name__)
    admission_gate = admission if admission is not None else build_admission(config, redis_client)
    # Looked up as a module global so tests can keep the lookup offline.
    lookup: IdentityResolver | None = (
        None if http_receiver is not None else (
            identity_client if identity_client is not None else build_identity_client(config)
        )
    )
    if lookup is not None:
        # Registered first among this app's own middleware: it only submits to a
        # background pool, so it adds nothing to the ack path (#1053/#1077).
        observe = principal_observer_middleware(lookup, identity_name=slack_identity)

        def _observe_non_canary(body: dict[str, Any], next_: Callable[[], None]) -> None:
            event = body.get("event")
            if (
                isinstance(event, dict)
                and event.get("type") == "app_mention"
                and str(event.get("channel") or "") in config.slack_delivery_canary_channels
            ):
                # Leave envelope validation, counting and refusal to process_event.
                # Even the log-only lookup would violate the no-API canary path.
                next_()
                return
            observe(body, next_)

        app.use(_observe_non_canary)
    # Resolved once here rather than per listener: the lane filter below drops
    # outside `process_event`, so it needs a logger of its own, and the injected
    # one is the single logger every drop must land on.
    log = logger or logging.getLogger(__name__)

    driver_approval_probe = _DriverApprovalProbe()
    # @spec HTTP-INVOCATION-EXECUTION-19/26: only the selected mention and DM lanes notify.
    selected_notices = None if http_receiver is None else _SelectedNotices(web_client, log)
    selected_inflight_lock = threading.Lock()
    selected_inflight_locks: dict[str, tuple[threading.Lock, int]] = {}

    @contextmanager
    def _selected_delivery_lock(delivery_id: str) -> Iterator[None]:
        if not delivery_id:
            yield
            return
        with selected_inflight_lock:
            entry = selected_inflight_locks.get(delivery_id)
            if entry is None:
                lock = threading.Lock()
                selected_inflight_locks[delivery_id] = (lock, 1)
            else:
                lock, count = entry
                selected_inflight_locks[delivery_id] = (lock, count + 1)
        acquired = False
        try:
            lock.acquire()
            acquired = True
            yield
        finally:
            if acquired:
                lock.release()
            with selected_inflight_lock:
                current_lock, count = selected_inflight_locks[delivery_id]
                if count <= 1:
                    del selected_inflight_locks[delivery_id]
                else:
                    selected_inflight_locks[delivery_id] = (current_lock, count - 1)

    worker = (
        retry_worker
        if retry_worker is not None
        else DeliveryRetryWorker(redis_client=redis_client, config=config, logger=log)
    )
    app._curie_delivery_retry_worker = worker  # type: ignore[attr-defined]

    def _settle_selected_refusal(
        *,
        body: dict[str, Any],
        event: dict[str, Any],
        bot_user_id: object,
        channel: str,
        placeholder: str | None,
    ) -> None:
        assert selected_notices is not None
        if placeholder is not None:
            if channel.startswith("D") or is_supported_direct_message(event):
                # @spec HTTP-INVOCATION-EXECUTION-26/27: only the sender is in a
                # direct message, so its placeholder becomes the notice.
                selected_notices.replace(
                    body=body, event=event, bot_user_id=bot_user_id,
                    channel=channel, placeholder=placeholder,
                )
                return
            # @spec HTTP-INVOCATION-EXECUTION-27: a channel never sees who was
            # refused. The placeholder goes, even if its delete fails, and the
            # notice below stays ephemeral to the sender.
            _delete_placeholder(web_client, log, channel=channel, ts=placeholder)
        selected_notices.send(
            status="refused", body=body, event=event,
            bot_user_id=bot_user_id, notice=None,
        )

    def _settle_selected_unavailable(
        *,
        body: dict[str, Any],
        event: dict[str, Any],
        bot_user_id: object,
        channel: str,
        placeholder: str | None,
        nothing_queued: bool,
        notice: str | None,
    ) -> None:
        assert selected_notices is not None
        if nothing_queued and placeholder is not None:
            # @spec HTTP-INVOCATION-EXECUTION-32: nothing will ever edit this
            # placeholder, so it becomes the retry notice itself.
            selected_notices.settle_unavailable(
                body=body, event=event, bot_user_id=bot_user_id,
                channel=channel, placeholder=placeholder, notice=notice,
            )
            return
        selected_notices.send(
            status="unavailable", body=body, event=event,
            bot_user_id=bot_user_id, notice=notice,
        )

    def _retry_selected(record: PendingRetryRecord) -> RetryAttemptResult:
        assert http_receiver is not None and selected_notices is not None
        body = record.body
        event = record.event or {}
        bot_user_id = record.bot_user_id
        channel = record.channel
        bot_identity = slack_bot_identity(
            body=body, bot_user_id=bot_user_id, slack_identity=slack_identity,
        )
        reader = SlackDmContinuity(web_client, config, logger=log)

        def dm_text_provider(turn_text: str) -> str:
            if record.resolved_dm_text is not None:
                return record.resolved_dm_text
            return reader.resolve(event, bot_user_id, None, turn_text, body=body)

        prepared = http_receiver.prepare(
            body=body,
            event=event,
            slack_identity=slack_identity,
            bot_user_id=bot_user_id,
            dm_continuity=dm_text_provider,
        )
        if prepared is None:
            drop(
                log,
                DropReason.CALLER_NOT_ALLOWED,
                lane=record.lane,
                event_id=record.event_id,
                channel=channel,
                **bot_identity,
            )
            _settle_selected_refusal(
                body=body,
                event=event,
                bot_user_id=bot_user_id,
                channel=channel,
                placeholder=record.placeholder,
            )
            return RetryAttemptResult(outcome="refused")

        placeholder = record.placeholder
        placeholder_attempted = record.placeholder_attempted
        if not placeholder_attempted:
            verdict = http_receiver.admit_test_driver(prepared)
            if verdict is not None:
                if verdict.status == "unavailable":
                    return RetryAttemptResult(
                        outcome="unavailable",
                        may_have_queued=not verdict.nothing_queued,
                    )
                if verdict.status == "refused":
                    drop(
                        log,
                        DropReason.CALLER_NOT_ALLOWED,
                        lane=record.lane,
                        event_id=record.event_id,
                        channel=channel,
                        **bot_identity,
                    )
                    _settle_selected_refusal(
                        body=body,
                        event=event,
                        bot_user_id=bot_user_id,
                        channel=channel,
                        placeholder=None,
                    )
                    return RetryAttemptResult(outcome="refused")
                return RetryAttemptResult(outcome="delivered")
            placeholder = _post_placeholder(
                web_client=web_client,
                config=config,
                log=log,
                slack_event_id=record.event_id,
                channel=prepared.channel,
                thread_ts=prepared.thread_ts,
            )
            placeholder_attempted = True

        submission: TurnSubmission[ReceiverTurn, ReceiverSubmission] = SlackTurnSubmission(
            http_receiver
        )
        result = submission.submit(
            ReceiverTurn(
                prepared,
                placeholder if placeholder is not None and is_reply_slot(placeholder) else "",
            )
        )
        if result.status in {"accepted", "pending"}:
            if (
                placeholder is not None
                and result.status == "accepted"
                and result.duplicate
                and result.reply_ref is not None
                and result.reply_ref != placeholder
            ):
                _delete_placeholder(web_client, log, channel=prepared.channel, ts=placeholder)
            return RetryAttemptResult(outcome="delivered")
        if result.status == "refused":
            drop(
                log,
                DropReason.CALLER_NOT_ALLOWED,
                lane=record.lane,
                event_id=record.event_id,
                channel=channel,
                **bot_identity,
            )
            _settle_selected_refusal(
                body=body,
                event=event,
                bot_user_id=bot_user_id,
                channel=channel,
                placeholder=placeholder,
            )
            return RetryAttemptResult(outcome="refused")
        if result.notice == "admission_unavailable":
            drop(
                log,
                DropReason.ADMISSION_UNAVAILABLE,
                lane=record.lane,
                event_id=record.event_id,
                channel=channel,
                **bot_identity,
            )
            _settle_selected_unavailable(
                body=body,
                event=event,
                bot_user_id=bot_user_id,
                channel=channel,
                placeholder=placeholder,
                nothing_queued=result.nothing_queued,
                notice=result.notice,
            )
            return RetryAttemptResult(outcome="busy")
        return RetryAttemptResult(
            outcome="unavailable",
            may_have_queued=not result.nothing_queued,
            placeholder=placeholder,
            placeholder_attempted=placeholder_attempted,
        )

    def _give_up_selected(record: PendingRetryRecord) -> None:
        body = record.body
        event = record.event or {}
        _settle_selected_unavailable(
            body=body,
            event=event,
            bot_user_id=record.bot_user_id,
            channel=record.channel,
            placeholder=record.placeholder,
            nothing_queued=not record.may_have_queued,
            notice=None,
        )

    def _retry_legacy(record: PendingRetryRecord) -> RetryAttemptResult:
        outcomes: list[RetryOutcome] = []
        lease_token = worker.current_lease_token(record.delivery_id)
        if record.mode == "action":
            process_action(
                body=record.body,
                web_client=web_client,
                redis_client=redis_client,
                config=config,
                slack_identity=slack_identity,
                admission=admission_gate,
                bot_user_id=record.bot_user_id,
                clock=clock,
                logger=logger,
                _retry_worker=worker,
                _retrying=True,
                _retry_outcome=outcomes,
                _retry_lease_token=lease_token,
            )
        else:
            retry_lane: Literal["mention", "im"] = "im" if record.lane == "im" else "mention"
            process_event(
                body=record.body,
                event=record.event or {},
                lane=retry_lane,
                approval_resolver=approval_resolver,
                web_client=web_client,
                redis_client=redis_client,
                config=config,
                slack_identity=slack_identity,
                admission=admission_gate,
                bot_user_id=record.bot_user_id,
                bot_id=record.bot_id,
                authorized_team_id=record.authorized_team_id,
                identity_bots=identity_bots,
                clock=clock,
                logger=logger,
                _retry_worker=worker,
                _retrying=True,
                _retry_outcome=outcomes,
                _retry_lease_token=lease_token,
            )
        return RetryAttemptResult(outcome=outcomes[0] if outcomes else "refused")

    def _give_up_legacy(record: PendingRetryRecord) -> None:
        _release_uncommitted_retry_claim(
            redis_client=redis_client,
            config=config,
            delivery_id=record.delivery_id,
        )

    worker.register_identity(
        slack_identity,
        retry_selected=_retry_selected if http_receiver is not None else None,
        give_up_selected=_give_up_selected if http_receiver is not None else None,
        retry_legacy=_retry_legacy,
        give_up_legacy=_give_up_legacy,
    )

    def _driver_approval_owner(
        body: dict[str, Any],
        event: dict[str, Any],
        context: dict[str, Any],
        next: Callable[[], BoltResponse],
    ) -> BoltResponse:
        """Check release affinity before Events API's automatic acknowledgement.

        Bolt event listeners auto-ack before their body runs (slack_bolt 1.30.0
        App.event / ThreadListenerRunner.run). Supported listener middleware
        runs first. One second bounds the aggregate local result wait, including
        admission, cache/dedupe reads and ownership. Unknown or late answers
        decline with 503 for retry; exact row misses retain 404. Never call
        Slack here, and ask caller admission before dedupe and ownership.
        """
        # @spec HTTP-INVOCATION-EXECUTION-19: selected intake precedes every legacy probe.
        if http_receiver is not None:
            return next()
        if str(event.get("channel") or "") in config.slack_delivery_canary_channels:
            return next()
        text = _strip_self_mention(derive_text(event), context.get("bot_user_id"))
        driver = declared_driver(config, event)
        command = text[len(MARK) :].strip().split() if text.startswith(MARK) else []
        event_id = str(body.get("event_id") or "")
        channel = str(event.get("channel") or "")
        if (
            not config.test_installation_enabled
            or driver is None
            or not event.get("bot_id")
            or driver.channel_id != channel
            or len(command) != 2
            or command[0] not in ("approve", "reject")
            or not event_id
            or not channel
            or not event.get("thread_ts")
            or not event.get("ts")
        ):
            return next()
        delivery_id = delivery_key(event_id, slack_identity)

        def read_owner() -> int | None:
            refusal = admission_gate.refusal(
                address=channel,
                adapter=minted_adapter(slack_identity),
                callers=list(dict.fromkeys([driver.bot_user_id, driver.bot_id])),
                slack=slack_evidence(body),
            )
            if refusal is not None:
                drop(
                    log,
                    refusal,
                    event_id=delivery_id,
                    lane="mention",
                    channel=channel,
                    **slack_bot_identity(
                        body=body,
                        bot_user_id=context.get("bot_user_id"),
                        slack_identity=slack_identity,
                    ),
                )
                return 503 if refusal is DropReason.ADMISSION_UNAVAILABLE else 200
            if redis_client.exists(config.dedupe_key(delivery_id)):
                return None
            owned = approval_resolver.exists(command[1])
            if owned is False:
                log.warning("test driver approval was not found in this release")
                return 404
            return None if owned is True else 503

        status = driver_approval_probe.check(read_owner)
        if status is not None:
            return BoltResponse(status=status, body="")
        return next()

    def _selected_delivery(
        runtime: HttpReceiverRuntime, body: dict[str, Any], event: dict[str, Any],
        context: dict[str, Any], *, lane: str,
    ) -> None:
        """Submit one selected mention or direct message and settle its placeholder.

        @spec HTTP-INVOCATION-EXECUTION-19/26/27.
        """
        raw_event_id = str(body.get("event_id") or "")
        delivery_id = delivery_key(raw_event_id, slack_identity) if raw_event_id else ""
        channel = str(event.get("channel") or "")
        bot_user_id = context.get("bot_user_id")
        bot_identity = slack_bot_identity(
            body=body, bot_user_id=bot_user_id, slack_identity=slack_identity,
        )
        if delivery_id and worker.is_queued(slack_identity, delivery_id):
            drop(
                log,
                DropReason.DUPLICATE_DELIVERY,
                lane=lane,
                event_id=delivery_id,
                channel=channel,
                **bot_identity,
            )
            return
        with _selected_delivery_lock(delivery_id):
            if delivery_id and worker.is_queued(slack_identity, delivery_id):
                drop(
                    log,
                    DropReason.DUPLICATE_DELIVERY,
                    lane=lane,
                    event_id=delivery_id,
                    channel=channel,
                    **bot_identity,
                )
                return
            delivery = submit_selected_mention(
                runtime,
                web_client=web_client,
                config=config,
                log=log,
                body=body,
                event=event,
                slack_identity=slack_identity,
                bot_user_id=bot_user_id,
            )
            result = delivery.result
            if result.status not in {"refused", "unavailable"}:
                return
            if result.status == "unavailable" and result.notice is None:
                now = time.time()
                api_app_id = bot_identity.get("api_app_id")
                record = PendingRetryRecord(
                    mode="selected",
                    slack_identity=slack_identity,
                    lane=lane,
                    delivery_id=delivery_id or raw_event_id,
                    event_id=raw_event_id,
                    channel=channel,
                    bot_user_id=bot_user_id if isinstance(bot_user_id, str) else None,
                    api_app_id=api_app_id if isinstance(api_app_id, str) else None,
                    bot_id=None,
                    authorized_team_id=None,
                    body=body,
                    event=event,
                    placeholder=delivery.placeholder,
                    placeholder_attempted=delivery.placeholder_attempted,
                    may_have_queued=not result.nothing_queued,
                    resolved_dm_text=delivery.resolved_dm_text,
                    created_at=now,
                    expires_at=now + config.delivery_retry_window_s,
                )
                if delivery_id and not worker.enqueue(record):
                    if delivery.placeholder is not None:
                        _delete_placeholder(
                            web_client,
                            log,
                            channel=channel,
                            ts=delivery.placeholder,
                        )
                    drop(
                        log,
                        DropReason.DUPLICATE_DELIVERY,
                        lane=lane,
                        event_id=delivery_id,
                        channel=channel,
                        **bot_identity,
                    )
                    return
                drop(
                    log,
                    DropReason.ADMISSION_UNAVAILABLE,
                    lane=lane,
                    event_id=raw_event_id,
                    channel=channel,
                    **bot_identity,
                )
                return
        drop(
            log, DropReason.CALLER_NOT_ALLOWED if result.status == "refused"
            else DropReason.ADMISSION_UNAVAILABLE, lane=lane,
            event_id=raw_event_id,
            channel=channel,
            **bot_identity,
        )
        assert selected_notices is not None
        if result.nothing_queued and delivery.placeholder is not None:
            # @spec HTTP-INVOCATION-EXECUTION-32: nothing will ever edit this
            # placeholder, so it becomes the retry notice itself.
            selected_notices.settle_unavailable(
                body=body, event=event, bot_user_id=bot_user_id,
                channel=channel, placeholder=delivery.placeholder, notice=result.notice,
            )
            return
        if result.status == "refused" and delivery.placeholder is not None:
            if channel.startswith("D") or is_supported_direct_message(event):
                # @spec HTTP-INVOCATION-EXECUTION-26/27: only the sender is in a
                # direct message, so its placeholder becomes the notice.
                selected_notices.replace(
                    body=body, event=event, bot_user_id=bot_user_id,
                    channel=channel, placeholder=delivery.placeholder,
                )
                return
            # @spec HTTP-INVOCATION-EXECUTION-27: a channel never sees who was
            # refused. The placeholder goes, even if its delete fails, and the
            # notice below stays ephemeral to the sender.
            _delete_placeholder(web_client, log, channel=channel, ts=delivery.placeholder)
        selected_notices.send(
            status=result.status, body=body, event=event,
            bot_user_id=bot_user_id, notice=result.notice,
        )

    @app.event("app_mention", middleware=[_driver_approval_owner])
    def _on_app_mention(
        body: dict[str, Any], event: dict[str, Any], context: dict[str, Any]
    ) -> None:
        # @spec HTTP-INVOCATION-EXECUTION-19: Bolt has already acknowledged this event.
        if http_receiver is not None:
            if _delivery_canary(
                lane="mention", channel=str(event.get("channel") or ""),
                slack_event_id=str(body.get("event_id") or ""), config=config,
                slack_identity=slack_identity, log=log,
            ):
                return
            _selected_delivery(http_receiver, body, event, context, lane="mention")
            return
        process_event(
            body=body,
            event=event,
            lane="mention",
            approval_resolver=approval_resolver,
            web_client=web_client,
            redis_client=redis_client,
            config=config,
            slack_identity=slack_identity,
            admission=admission_gate,
            bot_user_id=context.get("bot_user_id"),
            bot_id=context.get("bot_id"),
            authorized_team_id=getattr(context.get("authorize_result"), "team_id", None),
            identity_bots=identity_bots,
            clock=clock,
            logger=logger,
            _retry_worker=worker,
        )

    @app.event("message")
    def _on_message(body: dict[str, Any], event: dict[str, Any], context: dict[str, Any]) -> None:
        # @spec HTTP-INVOCATION-EXECUTION-19/26.
        if http_receiver is not None:
            if not is_supported_direct_message(event):
                # Every other message event stays silent.
                drop(log, DropReason.UNSUBSCRIBED_LANE, event_id="", lane="im")
                return
            # @spec HTTP-INVOCATION-EXECUTION-27: the same placeholder and slot flow.
            _selected_delivery(http_receiver, body, event, context, lane="im")
            return
        # ENVELOPE VALIDATION, not a relevance decision (#2006). The manifest at
        # `apps/dispatcher/slack-app-manifest.yaml` subscribes bot_events to
        # exactly `app_mention` and `message.im`, so a message on any other
        # channel type cannot legitimately arrive in production -- a burst on
        # this reason means the installed app is subscribed to something the
        # manifest does not declare. It also cannot move to the routing seam even
        # in principle: `QueuedTurn` carries no lane and no subtype, and
        # `BindingResolver.resolve` sees only (kind, adapter, address).
        channel_type = event.get("channel_type")
        if channel_type != "im":
            drop(
                log,
                DropReason.UNSUBSCRIBED_LANE,
                event_id=str(body.get("event_id", "")),
                channel_type=channel_type,
            )
            return
        process_event(
            body=body,
            event=event,
            lane="im",
            web_client=web_client,
            redis_client=redis_client,
            config=config,
            slack_identity=slack_identity,
            admission=admission_gate,
            bot_user_id=context.get("bot_user_id"),
            bot_id=context.get("bot_id"),
            identity_bots=identity_bots,
            clock=clock,
            logger=logger,
            _retry_worker=worker,
        )

    # Approval-card clicks (#246): resolve through the API (which enforces the
    # authorizer server-side) and render the verdict; never enqueue a turn.
    #
    # MIGRATION-ONLY as of #1059 (#1076). The kernel now emits every approval
    # Confirm intent with `allow_free_text`, so every card this worker posts
    # carries the note-collecting pair below. This pair is still registered
    # because a card posted by a PRE-#1059 worker can still be pending and
    # clickable, and dropping the listener would answer that click with nothing.
    #
    # Removal condition, and it is not a clock: an approval with no SLA never
    # expires (`crud.create_approval` leaves `expires_at` NULL when the request
    # named no `expires_in_seconds`, and the sweeper only selects rows where it
    # is NOT NULL), so pre-#1059 cards do not all drain on their own. This pair
    # can go once `curie <tier> approvals <AGENT> --list` shows no pending
    # approval created before the deploy that introduced the note variants --
    # checked per install, not assumed after some interval.
    @app.action(APPROVE_ACTION_ID)
    def _on_approve(ack: Callable[..., Any], body: dict[str, Any]) -> None:
        # @spec HTTP-APPROVAL-CONTINUITY-7: ack, then one proved bounded answer.
        if selected_answers is not None:
            ack()
            _answer_selected(body, "approved")
            return
        click = resolve_approval_action(
            body=body,
            decision="approved",
            resolver=approval_resolver,
            logger=logger,
        )
        if click is None:
            ack()
            return
        if is_release_ownership_miss(click.outcome):
            decline_unowned_envelope(
                ack,
                approval_id=click.approval_id,
                log=log,
                web_client=web_client,
                channel=click.channel,
                user=click.user,
            )
            return
        ack()
        render_approval_action(click, web_client=web_client, logger=logger)

    @app.action(REJECT_ACTION_ID)
    def _on_reject(ack: Callable[..., Any], body: dict[str, Any]) -> None:
        # @spec HTTP-APPROVAL-CONTINUITY-7: ack, then one proved bounded answer.
        if selected_answers is not None:
            ack()
            _answer_selected(body, "rejected")
            return
        click = resolve_approval_action(
            body=body,
            decision="rejected",
            resolver=approval_resolver,
            logger=logger,
        )
        if click is None:
            ack()
            return
        if is_release_ownership_miss(click.outcome):
            decline_unowned_envelope(
                ack,
                approval_id=click.approval_id,
                log=log,
                web_client=web_client,
                channel=click.channel,
                user=click.user,
            )
            return
        ack()
        render_approval_action(click, web_client=web_client, logger=logger)

    # The note-collecting variants (#1053): a click OPENS a dialog and resolves
    # nothing; the submission below does the resolving. This is the pair EVERY
    # card posted by this worker carries -- the kernel sets `allow_free_text`
    # unconditionally, a decision recorded there and in docs/approvals.md
    # (#1076). The pair above is the migration entry point for older cards, not
    # a second live behavior; the earlier wording claimed otherwise.
    @app.action(APPROVE_NOTE_ACTION_ID)
    def _on_approve_with_note(ack: Callable[..., Any], body: dict[str, Any]) -> None:
        # @spec HTTP-APPROVAL-CONTINUITY-7: the dialog's fall-forward answers
        # through the selected submission too, never the legacy client.
        if selected_answers is not None:
            ack()
            open_note_dialog(
                body=body, decision="approved", web_client=web_client,
                resolver=selected_answers, logger=logger,
            )
            return
        if this_release_owns_action(body, approval_resolver) is False:
            decline_unowned_envelope(
                ack,
                approval_id=_action_approval_id(body),
                log=log,
                web_client=web_client,
                channel=_action_channel_id(body),
                user=_action_user_id(body),
            )
            return
        ack()
        open_note_dialog(
            body=body,
            decision="approved",
            web_client=web_client,
            resolver=approval_resolver,
            logger=logger,
        )

    @app.action(REJECT_NOTE_ACTION_ID)
    def _on_reject_with_note(ack: Callable[..., Any], body: dict[str, Any]) -> None:
        # @spec HTTP-APPROVAL-CONTINUITY-7: the dialog's fall-forward answers
        # through the selected submission too, never the legacy client.
        if selected_answers is not None:
            ack()
            open_note_dialog(
                body=body, decision="rejected", web_client=web_client,
                resolver=selected_answers, logger=logger,
            )
            return
        if this_release_owns_action(body, approval_resolver) is False:
            decline_unowned_envelope(
                ack,
                approval_id=_action_approval_id(body),
                log=log,
                web_client=web_client,
                channel=_action_channel_id(body),
                user=_action_user_id(body),
            )
            return
        ack()
        open_note_dialog(
            body=body,
            decision="rejected",
            web_client=web_client,
            resolver=approval_resolver,
            logger=logger,
        )

    # The dialog's submit. Unlike an action ack, a view ack CARRIES the response:
    # ack() closes the dialog, ack(response_action="errors", ...) keeps it open
    # with the refusal attached to the note field. That is the only surface a
    # loser of the claim race can actually see, since an ephemeral posts behind
    # the open modal.
    @app.view(NOTE_MODAL_CALLBACK_ID)
    def _on_note_submitted(ack: Callable[..., Any], body: dict[str, Any]) -> None:
        # @spec HTTP-APPROVAL-CONTINUITY-7: ACK precedes the bounded HTTP answer,
        # so a refusal is shown as an ephemeral once the dialog has closed.
        if selected_answers is not None:
            ack()
            selected = resolve_note_submission(
                body=body, resolver=selected_answers, logger=logger,
            )
            if selected is not None:
                render_note_submission(selected, web_client=web_client, logger=logger)
                if selected.outcome.status_code != 200:
                    notify_refusal(
                        web_client, outcome=selected.outcome, channel=selected.channel,
                        user=selected.user, log=log,
                    )
            return
        # Decide first, with no Slack round trip in the way: Slack allows three
        # seconds for the ack and the resolve POST is the only network hop the
        # decision needs (#1077).
        submission = resolve_note_submission(
            body=body,
            resolver=approval_resolver,
            logger=logger,
        )
        if submission is None:
            # Unusable private_metadata: nothing resolved, nothing to render.
            ack()
            return
        if is_release_ownership_miss(submission.outcome):
            decline_unowned_envelope(
                ack,
                approval_id=submission.approval_id,
                log=log,
                web_client=web_client,
                channel=submission.channel,
                user=submission.user,
            )
            return
        response = submission.response_action
        if response is None:
            ack()
        else:
            ack(response_action=response["response_action"], errors=response["errors"])

        # Continue inline. Bolt returns the ack the moment ack() sets its
        # response and keeps running the listener body on its own executor, so
        # the card stamp needs no extra thread pool and no shutdown story of its
        # own -- the same arrangement _on_action below already relies on.
        render_note_submission(submission, web_client=web_client, logger=logger)

    # Any other Block Kit button click (a reply's action) becomes a turn. The
    # catch-all matcher fires on every action_id, including the approval ids
    # above; process_action still skips those, and this listener must not ack
    # them -- the dedicated approval listeners own ack-or-decline so a
    # non-owning release can leave the envelope for Slack to retry (#2248).
    @app.action(re.compile(r".+"))
    def _on_action(
        ack: Callable[..., None], body: dict[str, Any], context: dict[str, Any]
    ) -> None:
        actions = body.get("actions") or []
        action_id = str(actions[0].get("action_id", "")) if actions else ""
        # @spec HTTP-INVOCATION-EXECUTION-19 HTTP-APPROVAL-CONTINUITY-7: the
        # dedicated approval listeners own their ack on a selected receiver too.
        if http_receiver is not None:
            if is_approval_action(action_id):
                return
            ack()
            drop(log, DropReason.UNSUBSCRIBED_LANE, event_id="")
            return
        if is_approval_action(action_id):
            # The dedicated approval listeners own ack-or-decline. Acking here
            # would consume an envelope the non-owning release must leave for
            # Slack to retry (#2248).
            return
        ack()
        process_action(
            body=body,
            web_client=web_client,
            redis_client=redis_client,
            config=config,
            slack_identity=slack_identity,
            admission=admission_gate,
            bot_user_id=context.get("bot_user_id"),
            clock=clock,
            logger=logger,
            _retry_worker=worker,
        )
