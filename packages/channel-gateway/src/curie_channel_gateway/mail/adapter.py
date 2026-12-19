"""The neutral email adapter: mail ingress and egress over one durable local store.

Everything here is independent of the mail service. The service sits behind
the mail provider interface (``provider.py``, ADR 0228); AgentMail is the
built-in provider (``agentmail.AgentMailProvider``).
"""

from __future__ import annotations

import email.utils
import hashlib
import hmac
import json
import logging
import re
import secrets
import threading
import time
import urllib.parse
from collections import OrderedDict
from collections.abc import Iterable, Mapping, Sequence
from contextlib import nullcontext
from datetime import UTC, datetime
from typing import Any, ClassVar, Literal, cast

from channel_protocol import SettledOutcome
from curie_internal import identity_approval, identity_context
from curie_internal.operator_file import decode_key_material

from curie_channel_gateway.ports.intake import ApprovalResolution, TurnSubmission

from .agentmail import AgentMailClient, AgentMailProvider, HttpResult, request
from .config import MailAdapterConfig
from .credential_rotation import CredentialRotation, claims, expiry
from .provider import AttachmentProvider, Failure, MailProvider, Message, MessageSummary
from .state import MailState
from .turn import (
    MAX_FILE_BYTES,
    MAX_TEXT_BYTES,
    attachment_refs,
    fit_turn,
    message_text,
    turn_bytes,
)

logger = logging.getLogger(__name__)

CHANNEL_KIND = "email"
EVENT_MARKER = "X-Curie-Event:"
# ADR 0260: the signed sender of a turn, beside the channel token.
RECEIVER_PROOF_HEADER = "X-Curie-Receiver-Proof"
EMPTY_REPLY_TEXT = "Curie processed your message but produced no text"

SEEN_MAX = 5000
BODY_ATTEMPT_MAX = 5
PRIME_LIMIT = 50
POLL_LIMIT = 20
POLL_MAX_PAGES = 5
BACKOFF_STEP_SECONDS = 5.0
BACKOFF_MAX_SECONDS = 60.0
# Status 0 is a transport failure and every 4xx is a provider refusal. Neither
# can recover because the adapter repeats the same request at normal cadence, so
# both use the bounded discovery backoff. A 5xx deliberately retains its prior
# semantics: it neither arms nor clears an already armed delay.
CAUSE_MAX_CHARS = 120
# Refusal reasons the inbound gate records (ADR 0228 decision 3). Each leaves
# the same id-only ``rejected`` receipt.
AUTHENTICATION_UNVERIFIABLE = "authentication_unverifiable"
AUTHENTICATION_FAILED = "authentication_failed"
AUTHENTICATION_MISALIGNED = "authentication_domain_mismatch"
SENDER_NOT_ALLOWED = "sender_not_allowed"
SENDER_NOT_SINGLE = "sender_not_single_mailbox"

# What a discovery pass reports for each neutral failure kind. The poll loop's
# backoff and readiness rules were written for HTTP statuses: a transport
# failure (0) and a refusal (4xx) arm the bounded backoff, and a 5xx neither
# arms nor clears it. Each kind keeps the behavior it had as a status.
_DISCOVERY_STATUS: dict[str, int] = {
    "unreachable": 0,
    "egress_refused": 0,
    "too_large": 0,
    "rate_limited": 429,
    "refused": 400,
    "server_error": 500,
}

# What one channel port POST settled: admitted, refused for good by the
# binding's caller list (403, ADR 0175), or left pending for another attempt.
IngressOutcome = Literal["accepted", "refused", "retry"]

# The exact `detail` the channel port puts on a caller-list refusal. Only a 403
# carrying it is final: a 403 from a proxy or firewall in front of the platform,
# or from any other check, is an infrastructure fault and must stay retryable,
# or real mail would be dropped for good. Frozen with the platform side in
# `tests/vectors/channel-port-refusal.json`.
CALLER_NOT_ALLOWED_DETAIL = "caller_not_allowed"


def _is_caller_refusal(status: int, body: Any) -> bool:
    """Whether a channel port answer is the caller-list refusal and nothing else."""
    return (
        status == 403
        and isinstance(body, dict)
        and body.get("detail") == CALLER_NOT_ALLOWED_DETAIL
    )


# -- approvals by email (ADR-0177) ---------------------------------------------
#
# A random single-use reference links a reply to the approval it answers. It is
# not proof of identity: every reply quotes it, and anyone copied can see it.
# Current AgentMail messages cannot establish a sender authentication verdict
# Curie can verify, so the inbound gate refuses them before approval handling.
# The platform's caller and approver checks remain additional authorization.
APPROVAL_REF_PATTERN = re.compile(r"curie-approval-[A-Za-z0-9_-]{24}")
# The ReplyAck ref of a rendered card, so the worker can settle this card later.
APPROVAL_CARD_REF_PREFIX = "approval-card:"
APPROVAL_INSTRUCTIONS = (
    "To answer, reply to this email with APPROVE or REJECT on the first line. "
    "Anything after it is your note. Only an approver listed for this request can answer."
)
APPROVAL_REF_LABEL = "Approval reference:"
# The card field the worker names each of the route's listed approver addresses
# with (ADR-0177 amendment A5; ``APPROVER_FIELD_LABEL`` in
# ``curie_worker.approvals``). Read only to word the emails: who may answer is
# still the platform's decision.
APPROVER_FIELD_LABEL = "Approver"
NOT_AN_APPROVER = "You are not an approver for this request."
APPROVAL_NOTE_MAX_CHARS = 4000
DECISIONS = {"APPROVE": "approved", "REJECT": "rejected"}
APPROVAL_ACTOR_HEADER = "X-Curie-Approval-Actor"
ADAPTER_PRINCIPAL_HEADER = "X-Curie-Adapter-Principal"
# The email approval answer proof (ADR 0267), the API's existing answer header.
APPROVAL_PROOF_HEADER = "X-Curie-Approval-Receiver-Proof"
# RFC 3834 section 5 (Auto-Submitted), plus the de facto markers vacation
# responders and list managers set. Header names compare case-insensitively.
_AUTO_PRECEDENCE = frozenset({"bulk", "junk", "list", "auto_reply"})
_AUTO_REPLY_HEADERS = ("x-autoreply", "x-autorespond", "x-auto-response")
_BOUNCE_LOCAL_PARTS = frozenset({"mailer-daemon", "postmaster"})

AnswerOutcome = Literal["resolved", "not_an_answer", "retry"]


def _poll_should_back_off(status: int) -> bool:
    return status == 0 or 400 <= status < 500


class ProviderThreadDeletedError(RuntimeError):
    """The provider definitively rejected the thread lookup with HTTP 404."""


class ProviderEgressRefusedError(RuntimeError):
    """The outbound provider connection was refused before an answer."""


class MailAdapter:
    """One mail provider's inbox bridged to one Curie channel binding."""

    def __init__(
        self,
        config: MailAdapterConfig,
        client: AgentMailClient | None = None,
        *,
        provider: MailProvider | None = None,
    ) -> None:
        """Build the adapter over one provider.

        Args:
            config: the neutral adapter settings.
            client: an AgentMail client for the built-in provider; ignored when
                ``provider`` is given.
            provider: the mail provider; defaults to AgentMail over ``client``.

        Raises:
            RuntimeError: the state file belongs to another provider, or
                exclusive WAL found another process already holding it.
        """
        self.config = config
        self.turn_submission: TurnSubmission[dict[str, Any], IngressOutcome] = (
            MailTurnSubmission(self)
        )
        self.approval_resolution: ApprovalResolution[HttpResult | None] = (
            MailApprovalResolution(self)
        )
        # The email receiver this adapter signs for (ADR 0260), or None to post
        # unsigned exactly as before. The config already refused a partial set.
        self.receiver_keys: identity_context.IdentityKeyring | None = None
        if config.receiver_id:
            self.receiver_keys = identity_context.build_identity_keyring(
                "receiver",
                (
                    (
                        config.receiver_id,
                        int(config.receiver_generation or 0),
                        decode_key_material(config.receiver_key),
                    ),
                ),
            )
        self.provider: MailProvider = (
            provider if provider is not None else AgentMailProvider(config, client)
        )
        self.attachment_provider = (
            self.provider
            if self.provider.interface_version == (1, 1)
            and isinstance(self.provider, AttachmentProvider)
            else None
        )
        self.state = MailState(
            config.state_path,
            max_pending=config.max_pending_deliveries,
            max_bytes=config.max_state_bytes,
            exclusive_wal=config.exclusive_wal,
        )
        try:
            self.state.bind_provider(self.provider.name)
            self.credentials = CredentialRotation(
                config, provider=self.provider.name, inbox=self.provider.inbox_address
            )
        except BaseException:
            self.state.close()
            raise
        self.shutdown = threading.Event()
        self.ready = threading.Event()
        self.lock = self.state.lock
        self.owner = secrets.token_hex(16)
        self.last_ingress_status: int | None = None
        self.channel_token_rejected = False
        self._rejected_channel_token: bytes | None = None
        self.seen: OrderedDict[str, bool] = OrderedDict()
        for message_id in self.state.known_message_ids():
            self._mark_seen(message_id)
        # Opaque pagination is a discovery hint only. Durable pending ids, never
        # this cursor, are the source of truth across a restart.
        self.page_cursor: str | None = None
        # Discovery health (#2731): the monotonic start of the current failure
        # run and its length. A run older than the configured threshold makes
        # /readyz report 503 while /healthz stays 200. State is judged as of the
        # latest recorded pass, so it only moves when the poll loop observes.
        self.discovery_failing_since: float | None = None
        self.discovery_failures = 0
        self.discovery_last_failure_at = 0.0
        self.discovery_unreachable_logged = False

    @property
    def inbox_address(self) -> str:
        """The provider's inbox: every turn's address and the reply wire's target."""
        return self.provider.inbox_address

    def status(self) -> dict[str, Any]:
        """Report diagnostic claims only; the adapter cannot verify the signature."""
        token = self.credentials.channel_token
        exp = _token_expiry(token)
        with self.lock:
            rejected = self.channel_token_rejected and hmac.compare_digest(
                self._rejected_channel_token or b"", token.encode()
            )
            last_status = self.last_ingress_status
            discovery = self._discovery_snapshot()
        now = time.time()
        state = "ok"
        if not self.config.ingress_enabled:
            state = "disabled"
        elif not token:
            state = "missing"
        elif exp is None:
            state = "invalid"
        elif exp <= now:
            state = "expired"
        elif rejected:
            state = "rejected"
        elif exp <= now + 300:
            state = "expiring"
        result = {
            "status": "ready" if self.ready.is_set() else "starting",
            "channel_token": {"present": bool(token), "exp": exp, "state": state},
            "last_ingress_status": last_status,
            "discovery": discovery,
        }
        if self.config.self_rotate:
            result["self_rotation"] = self.credentials.status()
        return result

    def _discovery_snapshot(self) -> dict[str, Any]:
        since = self.discovery_failing_since
        if since is None:
            return {"state": "ok", "consecutive_failures": 0, "failing_for_seconds": 0.0}
        failing_for = max(0.0, self.discovery_last_failure_at - since)
        unreachable = failing_for >= self.config.discovery_unready_after_seconds
        return {
            "state": "unreachable" if unreachable else "failing",
            "consecutive_failures": self.discovery_failures,
            "failing_for_seconds": failing_for,
        }

    def record_discovery(self, status: int, now: float | None = None) -> None:
        """Fold one discovery pass status into readiness; only 200 clears a failure run."""
        at = time.monotonic() if now is None else now
        with self.lock:
            if status == 200:
                recovered = self.discovery_unreachable_logged
                failures = self.discovery_failures
                self.discovery_failing_since = None
                self.discovery_failures = 0
                self.discovery_unreachable_logged = False
                if recovered:
                    logger.info("discovery recovered after %s consecutive failures", failures)
                return
            if self.discovery_failing_since is None:
                self.discovery_failing_since = at
            self.discovery_failures += 1
            self.discovery_last_failure_at = at
            snapshot = self._discovery_snapshot()
            if snapshot["state"] == "unreachable" and not self.discovery_unreachable_logged:
                self.discovery_unreachable_logged = True
                logger.error(
                    "discovery unreachable: %s consecutive failures over %.1fs, last status=%s; "
                    "readiness now reports 503",
                    snapshot["consecutive_failures"],
                    snapshot["failing_for_seconds"],
                    status,
                )

    # -- startup and ingress ------------------------------------------------

    def startup(self) -> None:
        """Complete the one-time prime or restart confirmation, then become ready."""
        self.credentials.start(self.shutdown)
        self.prime()
        if not self.shutdown.is_set():
            self.ready.set()

    def prime(self) -> None:
        """Prime only a new store; a restart confirms and resumes instead."""
        if self.state.is_primed():
            self._confirm_restart()
            return

        backoff = 0.0
        while not self.shutdown.is_set():
            page_token: str | None = None
            staged: list[MessageSummary] = []
            succeeded = True
            seen_tokens: set[str] = set()
            while not self.shutdown.is_set():
                page = self.provider.list_messages(page_token, PRIME_LIMIT)
                if isinstance(page, Failure):
                    succeeded = False
                    logger.warning(
                        "prime: list failed with status=%s", _discovery_status(page)
                    )
                    break
                staged.extend(page.messages)
                next_token = page.next_cursor
                if next_token is None:
                    break
                if next_token in seen_tokens:
                    succeeded = False
                    logger.warning("prime: provider repeated a pagination token")
                    break
                seen_tokens.add(next_token)
                page_token = next_token
            if succeeded:
                for summary in staged:
                    if summary.sent_by_inbox:
                        continue
                    message_id = summary.message_id
                    if not message_id:
                        logger.warning("prime: ignoring provider item without a message id")
                        continue
                    # Mail already in the inbox at first boot never becomes a
                    # turn. What the gate would refuse is recorded as refused.
                    rejection = self._listing_rejection(summary)
                    admission = self.state.record_terminal(
                        message_id, "rejected" if rejection is not None else "primed"
                    )
                    if admission == "full":
                        succeeded = False
                        logger.error("prime: durable state capacity reached before completion")
                        break
                    self._mark_seen(message_id)
                    if admission == "admitted" and rejection is not None:
                        self._log_listing_rejection(message_id, rejection)
            if succeeded:
                self.state.finish_prime()
                logger.info("prime: %d pre-existing message(s) recorded", len(staged))
                return
            backoff = min(backoff * 2 + BACKOFF_STEP_SECONDS, BACKOFF_MAX_SECONDS)
            logger.warning("prime: retrying in %ss; readiness remains false", backoff)
            self.shutdown.wait(backoff)

    def _confirm_restart(self) -> None:
        """Make one successful provider pass before declaring a replacement ready."""
        backoff = 0.0
        while not self.shutdown.is_set():
            status = self.poll_once()
            self.record_discovery(status)
            if status == 200:
                return
            backoff = min(backoff * 2 + BACKOFF_STEP_SECONDS, BACKOFF_MAX_SECONDS)
            logger.warning("restart confirmation -> %s; retrying in %ss", status, backoff)
            self.shutdown.wait(backoff)

    def poll_loop(self) -> None:
        self.startup()
        backoff = 0.0
        while not self.shutdown.is_set():
            self.shutdown.wait(self.config.poll_interval_seconds + backoff)
            if self.shutdown.is_set():
                return
            status = self.poll_once()
            self.record_discovery(status)
            if _poll_should_back_off(status):
                backoff = min(backoff * 2 + BACKOFF_STEP_SECONDS, BACKOFF_MAX_SECONDS)
                logger.warning(
                    "poll: status=%s, backing off %ss before the next discovery pass",
                    status,
                    backoff,
                )
            # Only a successful listing proves the provider recovered, so it is the
            # only thing that clears the delay. A 5xx does not arm the backoff -
            # that stays deliberately out of this issue's scope - but it must not be
            # able to un-arm one either: an outage is rarely one failure mode end to
            # end, and letting a mid-outage 500 reset the delay puts the poller back
            # on its normal cadence in the middle of the outage, which is the exact
            # warning burst this backoff exists to stop.
            elif status == 200:
                backoff = 0.0

    def poll_once(self) -> int:
        """Retry durable work, then perform one bounded discovery pass."""
        self._retry_pending()
        status = 200
        pending: list[MessageSummary] = []
        page_token = self.page_cursor
        for _ in range(POLL_MAX_PAGES):
            page = self.provider.list_messages(page_token, POLL_LIMIT)
            if isinstance(page, Failure):
                status = _discovery_status(page)
                logger.warning(
                    "poll: list failed with status=%s cause=%s",
                    status,
                    self._bounded_cause(page.cause),
                )
                self.page_cursor = None
                return status
            pending.extend(page.messages)
            page_token = page.next_cursor
            if page_token is None or any(item.message_id in self.seen for item in page.messages):
                page_token = None
                break
        else:
            logger.warning("poll: page budget reached; the next pass resumes discovery")
        self.page_cursor = page_token

        for summary in reversed(pending):
            if summary.sent_by_inbox:
                continue
            message_id = summary.message_id
            if not message_id or message_id in self.seen:
                continue
            rejection = self._listing_rejection(summary)
            if rejection is not None:
                admission = self.state.record_terminal(message_id, "rejected")
                if admission == "full":
                    logger.warning(
                        "back-pressure: refusing correlation=%s before acceptance or mark-seen",
                        _correlation(message_id),
                    )
                    continue
                self._mark_seen(message_id)
                if admission == "admitted":
                    self._log_listing_rejection(message_id, rejection)
                continue
            admission = self.state.admit(
                {"message_id": message_id, "thread_id": summary.thread_id}
            )
            if admission == "full":
                logger.warning(
                    "back-pressure: refusing correlation=%s before acceptance or mark-seen",
                    _correlation(message_id),
                )
                continue
            self._mark_seen(message_id)
            if admission == "known":
                # Already claimed: the pending retry owns it from here.
                continue
            try:
                self._fetch_and_admit(message_id, summary.thread_id)
            except Exception:  # noqa: BLE001 - one message must not stop the pass
                logger.error(
                    "poll: handling correlation=%s failed unexpectedly",
                    _correlation(message_id),
                )
        return status

    def _bounded_cause(self, cause: str) -> str:
        """Render a provider failure's cause as a bounded, credential-free string.

        A provider owes a cause that is bounded and carries no credential and no
        mail content (ADR 0228 decision 2), and the built-in one reduces every
        body it did not write itself to a status token. This pass is defence in
        depth against a provider that does not: it removes the adapter's own
        credentials and enforces the budget. The budget is a fixed constant
        rather than a config knob because the size of a log line must not be
        something a hostile or broken provider can grow.
        """
        cause = " ".join(str(cause or "").split()) or "unavailable"
        for credential in (
            self.config.agentmail_api_key,
            self.config.channel_token,
            self.config.adapter_principal,
            self.credentials.channel_token,
            self.config.egress_secret,
            self.credentials.adapter_principal,
        ):
            if credential:
                cause = cause.replace(credential, "[redacted]")
        if len(cause) > CAUSE_MAX_CHARS:
            cause = cause[:CAUSE_MAX_CHARS] + "..."
        return cause

    def _retry_pending(self) -> None:
        """Retry durable intake: re-read an unread body, or re-post a stored turn.

        The same gate applies. A provider that does not verify senders refuses
        every pending row from its id alone, so a row left pending from before
        never posts a turn.
        """
        for pending in self.state.pending():
            message_id = pending["message_id"]
            try:
                if not self.provider.verifies_senders:
                    self._refuse_inbound(message_id, (AUTHENTICATION_UNVERIFIABLE, ""))
                elif pending["state"] == "body_pending":
                    self._fetch_and_admit(message_id, str(pending["conversation_id"]))
                elif pending["turn"] is not None:
                    self._deliver_turn(message_id, pending["turn"])
            except Exception:  # noqa: BLE001 - existing broad catch retained
                logger.error(
                    "poll: retrying correlation=%s failed unexpectedly",
                    _correlation(message_id),
                )

    def handle_inbound(self, summary: MessageSummary) -> bool:
        """Gate one listed message, then fetch, admit and deliver what passes.

        Returns:
            True when the message is settled or delivered, False when it stays
            pending for a later pass.
        """
        rejection = self._listing_rejection(summary)
        if rejection is not None:
            return self._refuse_inbound(summary.message_id, rejection)
        return self._fetch_and_admit(summary.message_id, summary.thread_id)

    def _listing_rejection(self, summary: MessageSummary) -> tuple[str, str] | None:
        """The gate's checks before any fetch (ADR 0228 decision 3, steps 1 and 2).

        A provider that does not verify senders refuses every message from the
        listing alone. Otherwise the listed From must be exactly one mailbox
        that passes ``CURIE_MAIL_ALLOWED_SENDERS``: a cheap filter, never
        authentication.
        """
        if not self.provider.verifies_senders:
            return (AUTHENTICATION_UNVERIFIABLE, "")
        if len(summary.senders) != 1:
            return (SENDER_NOT_SINGLE, "")
        if not self.sender_allowed(summary.senders[0]):
            return (SENDER_NOT_ALLOWED, "")
        return None

    def _message_rejection(self, message: Message) -> tuple[str, str] | None:
        """The gate's check after the fetch (ADR 0228 decision 3, step 3).

        Exactly one From mailbox, that address passes the sender filter, the
        verdict is ``verified``, and the verdict's domain equals the From
        address's domain: the same name, compared case-insensitively, with no
        organizational-domain rule, so a parent domain or a subdomain is not
        equal.
        """
        if len(message.senders) != 1:
            return (SENDER_NOT_SINGLE, "")
        sender = message.senders[0]
        if not self.sender_allowed(sender):
            return (SENDER_NOT_ALLOWED, "")
        verdict = message.verdict
        if verdict.outcome == "failed":
            return (AUTHENTICATION_FAILED, "")
        if verdict.outcome != "verified":
            return (AUTHENTICATION_UNVERIFIABLE, "")
        domain = _bare_address(sender).rpartition("@")[2]
        if not domain or verdict.domain.strip().lower() != domain:
            return (AUTHENTICATION_MISALIGNED, "")
        return None

    def _log_listing_rejection(
        self, message_id: str, rejection: tuple[str, str]
    ) -> None:
        reason, _ = rejection
        logger.warning(
            "rejected correlation=%s: reason=%s",
            _correlation(message_id),
            reason,
        )

    def _refuse_inbound(self, message_id: str, rejection: tuple[str, str]) -> bool:
        """Settle unstarted intake while preserving work already admitted."""
        known = self.state.delivery(message_id)
        if known is None:
            if self.state.record_terminal(message_id, "rejected") == "full":
                return False
        elif known["state"] != "accepted":
            turn = known["turn"]
            if turn is not None:
                self.state.finish_reply(str(turn["conversation_id"]), str(turn["reply_ref"]))
            self.state.settle_without_turn(message_id, "rejected")
        # An accepted delivery may still owe egress. Its stored reply ownership
        # survives, but it never posts another turn.
        self._log_listing_rejection(message_id, rejection)
        return True

    def _fetch_and_admit(self, message_id: str, conversation_id: str) -> bool:
        """The intake path: fetch, gate, answer an approval or build and post a turn.

        Returns:
            True when the message is settled or delivered, False when it stays
            pending for a later pass.
        """
        message = self.provider.get_message(message_id)
        if isinstance(message, Failure):
            if message.kind == "too_large":
                self.state.settle_without_turn(message_id, "oversize")
                logger.warning(
                    "body correlation=%s exceeds CURIE_MAIL_MAX_BODY_BYTES",
                    _correlation(message_id),
                )
                return True
            backing_off = self.state.body_failed(message_id, abandon_after=BODY_ATTEMPT_MAX)
            logger.warning(
                "body fetch correlation=%s failed with status=%s; %s",
                _correlation(message_id),
                _discovery_status(message),
                "backing off while pending" if backing_off else "leaving pending",
            )
            return backing_off
        rejection = self._message_rejection(message)
        if rejection is not None:
            return self._refuse_inbound(message_id, rejection)
        sender = message.senders[0]
        if self.credentials.adapter_principal:
            handled = self._handle_approval_reply(message_id, conversation_id, sender, message)
            if handled is not None:
                return handled
        text = message_text(message)
        if len(text.encode()) > self.config.max_body_bytes:
            self.state.settle_without_turn(message_id, "oversize")
            logger.warning(
                "body correlation=%s exceeds CURIE_MAIL_MAX_BODY_BYTES",
                _correlation(message_id),
            )
            return True
        turn: dict[str, Any] = {
            "kind": CHANNEL_KIND,
            "address": self.inbox_address,
            "delivery_id": message_id,
            "conversation_id": conversation_id,
            "author": _bare_address(sender) or "unknown@unknown",
            "text": text,
            "reply_ref": message_id,
        }
        origins: dict[str, str] = {}
        notice = ""
        if self.attachment_provider is not None:
            refs, origins, notice = attachment_refs(self.attachment_provider, message_id)
            if refs:
                turn["attachments"] = refs
        fitted = fit_turn(turn, signed=self.receiver_keys is not None, file_notice=notice)
        if fitted is None:
            self.state.settle_without_turn(message_id, "oversize")
            logger.warning(
                "ingress correlation=%s: fixed turn envelope exceeds byte budget",
                _correlation(message_id),
            )
            return True
        self.state.store_turn(
            message_id, fitted, attachment_ids=origins, binding=self._binding_id()
        )
        logger.info("inbound admitted correlation=%s", _correlation(message_id))
        return self._deliver_turn(message_id, fitted)

    def _binding_id(self) -> str:
        return str(_token_claims(self.credentials.channel_token).get("channel_id") or "")

    def fetch_attachment(self, handle: str) -> bytes | Failure | None:
        if self.attachment_provider is None:
            return None
        source = self.state.attachment_source(handle, self.inbox_address, self._binding_id())
        if source is None:
            return None
        result = self.attachment_provider.fetch_attachment(*source, max_bytes=MAX_FILE_BYTES)
        if isinstance(result, bytes) and len(result) > MAX_FILE_BYTES:
            return Failure("too_large")
        return result

    def _deliver_turn(self, message_id: str, turn: dict[str, Any]) -> bool:
        """Post a stored turn; settle it on a caller-list refusal, defer it otherwise."""
        outcome = self.turn_submission.submit(turn)
        if outcome == "accepted":
            self.state.accept_ingress(message_id)
            return True
        if outcome == "refused":
            # ADR 0175: the binding's caller list does not admit this sender.
            # Final, like the adapter's own sender gate: the message is settled
            # without a turn and never retried, and the reply slot store_turn
            # opened is closed first, so a crash between the two steps leaves a
            # delivery that is retried (and refused again) rather than a live
            # reply slot for a turn that will never exist.
            self.state.finish_reply(str(turn["conversation_id"]), str(turn["reply_ref"]))
            self.state.settle_without_turn(message_id, "rejected")
            return True
        self.state.defer_ingress(message_id, 0.0)
        return False

    def sender_allowed(self, from_header: str) -> bool:
        address = _bare_address(from_header)
        domain = address.rpartition("@")[2]
        for entry in self.config.allowed_senders:
            candidate = entry.strip().lower()
            if candidate == "*" and self.config.allow_all_senders:
                return True
            if candidate == address:
                return True
            if "@" not in candidate and candidate and candidate == domain:
                return True
        return False

    def post_turn(self, turn: dict[str, Any]) -> IngressOutcome:
        """Post one turn to the channel port and classify the platform's answer.

        Returns:
            ``"accepted"`` only for the platform's terminal 200 admission;
            ``"refused"`` for a 403 whose ``detail`` is ``caller_not_allowed``,
            which the channel port answers when the binding's caller list does
            not admit the sender (ADR 0175) and which is final for every
            adapter; ``"retry"`` for everything else, any other 403 included,
            which leaves the delivery pending under the same stable id.
        """
        url = f"{self.config.api_base_url.rstrip('/')}/channels/turns"
        headers: dict[str, str] = {}
        body = turn_bytes(turn, signed=self.receiver_keys is not None)
        if len(body) > MAX_TEXT_BYTES:
            # Pending turns written before the wire budget still need to fit on replay.
            fitted = fit_turn(turn, signed=self.receiver_keys is not None)
            if fitted is None:
                logger.warning(
                    "ingress correlation=%s: fixed turn envelope exceeds byte budget",
                    _correlation(str(turn["delivery_id"])),
                )
                return "refused"
            if fitted is not turn:
                body = turn_bytes(fitted, signed=self.receiver_keys is not None)
        if self.receiver_keys is not None:
            signed = self._signed_turn(turn, body, self.receiver_keys)
            if signed is None:
                logger.warning(
                    "ingress refused correlation=%s: the turn cannot be signed for the "
                    "configured email receiver; settling the message without a turn",
                    _correlation(str(turn["delivery_id"])),
                )
                return "refused"
            headers[RECEIVER_PROOF_HEADER] = signed
        for attempt in range(1, self.config.ingress_attempts + 1):
            # Mint revokes the old token at the API commit. Finish each wire
            # attempt before swapping; retry delays must leave renewal runnable.
            with self.credentials.lock if self.config.self_rotate else nullcontext():
                headers["X-API-Key"] = self.credentials.channel_token
                result = request(
                    "POST",
                    url,
                    body,
                    headers,
                    max_response_bytes=self.config.max_body_bytes,
                )
                with self.lock:
                    self.last_ingress_status = result.status
                    sent_token = headers["X-API-Key"].encode()
                    was_rejected = self.channel_token_rejected and hmac.compare_digest(
                        self._rejected_channel_token or b"", sent_token
                    )
                    if result.status == 401:
                        self.channel_token_rejected = True
                        self._rejected_channel_token = sent_token
                        self.credentials.channel_rejected()
                    elif result.status == 200:
                        self.channel_token_rejected = False
                        self._rejected_channel_token = None
            if result.status == 401 and not was_rejected:
                exp = _token_expiry(headers["X-API-Key"])
                expires = datetime.fromtimestamp(exp, UTC).isoformat() if exp else "unknown"
                if self.config.self_rotate:
                    logger.error(
                        "channel token rejected by the platform (exp %s); "
                        "self-rotation is retrying; inspect credential renewal failures",
                        expires,
                    )
                else:
                    logger.warning(
                        "channel token rejected by the platform (exp %s); re-mint with "
                        "POST /channels/token using the platform X-API-Key and install the "
                        "replacement CURIE_CHANNEL_TOKEN, then restart the adapter",
                        expires,
                    )
            if result.status == 0:
                logger.warning("ingress transport failure on attempt=%d", attempt)
                if attempt < self.config.ingress_attempts:
                    time.sleep(self.config.ingress_retry_delay_seconds)
                continue
            logger.info(
                "ingress status=%s correlation=%s",
                result.status,
                _correlation(str(turn["delivery_id"])),
            )
            if result.status == 200:
                return "accepted"
            if _is_caller_refusal(result.status, result.body):
                logger.warning(
                    "ingress refused correlation=%s: the binding's caller list does not "
                    "admit this sender; settling the message without a turn",
                    _correlation(str(turn["delivery_id"])),
                )
                return "refused"
            if result.status == 429:
                retry_after = _retry_after_seconds(result.headers)
                if retry_after > 0:
                    self.shutdown.wait(retry_after)
            return "retry"
        logger.warning(
            "ingress unreachable; correlation=%s remains pending",
            _correlation(str(turn["delivery_id"])),
        )
        return "retry"

    def _signed_turn(
        self, turn: dict[str, Any], payload: bytes, keys: identity_context.IdentityKeyring
    ) -> str | None:
        """Sign the exact bytes to post and return their email receiver proof, or None.

        Compact JSON with sorted keys, so a stored turn re-posted after a
        restart has the same bytes and the same proof, and the platform sees a
        duplicate rather than a conflicting intent. The proof is the shared
        signer's, over those bytes; this adapter has no canonical form of its
        own. @spec HTTP-INVOCATION-EXECUTION-30.
        """
        binding = _token_claims(self.credentials.channel_token).get("channel_id")
        if not isinstance(binding, str):
            return None
        try:
            proof = identity_context.EmailReceiverProofV1(
                schema_version=1,
                receiver_id=self.config.receiver_id,
                receiver_generation=int(self.config.receiver_generation or 0),
                binding_id=binding,
                sender=str(turn["author"]).lower(),
                delivery_id=str(turn["delivery_id"]),
                body_sha256=hashlib.sha256(payload).hexdigest(),
            )
            return identity_context.sign_email_receiver_proof(proof, keys)
        except (ValueError, TypeError, KeyError):
            return None

    def _signed_answer(
        self,
        approval_id: str,
        actor: str,
        body: dict[str, Any],
        keys: identity_context.IdentityKeyring,
    ) -> tuple[bytes, str] | None:
        """The exact resolve bytes and their email approval answer proof, or None.

        Compact JSON with sorted keys, like a turn, so a retried answer posts the
        same bytes. The proof is the shared signer's, over those bytes, and names
        the same lowercased sender the actor header carries.
        @spec HTTP-APPROVAL-CONTINUITY-15.
        """
        payload = json.dumps(body, sort_keys=True, separators=(",", ":")).encode()
        binding = _token_claims(self.credentials.channel_token).get("channel_id")
        if not isinstance(binding, str):
            return None
        try:
            proof = identity_approval.EmailApprovalAnswerProofV1(
                schema_version=1,
                purpose="approval_answer",
                operation="resolve",
                receiver_id=self.config.receiver_id,
                receiver_generation=int(self.config.receiver_generation or 0),
                binding_id=binding,
                approval_id=approval_id,
                sender=actor,
                body_sha256=hashlib.sha256(payload).hexdigest(),
            )
            return payload, identity_approval.sign_email_approval_answer_proof(proof, keys)
        except (ValueError, TypeError):
            return None

    # -- approvals by email (ADR-0177) ---------------------------------------

    def _handle_approval_reply(
        self,
        message_id: str,
        conversation_id: str,
        sender: str,
        full: Message,
    ) -> bool | None:
        """Handle a message in a thread this adapter rendered an approval in.

        Returns None when the message is an ordinary turn: the thread has no
        live approval and the message names no reference. Otherwise the message
        is never a turn (ADR-0106): it is an answer, or it gets the instructions
        back, and the return value is ``handle_inbound``'s.

        Only the intake path reaches this interpreter, after the inbound gate:
        the sender is the one From mailbox, it passes the sender filter, and the
        provider's verdict is ``verified`` for its domain (ADR 0228 decision 3).
        An AgentMail install never gets here, because AgentMail cannot verify a
        sender. The remaining checks require a reference issued in this thread,
        still live, the message was not sent automatically, and the first line
        of its new text is one decision word. Who may answer is not decided
        here: the verified sender is carried to the platform, which checks the
        binding's ``allowed_callers`` and the route's approver emails.
        """
        refs = self.state.approval_refs_in(conversation_id)
        if not refs:
            return None
        named = set(
            APPROVAL_REF_PATTERN.findall(
                " ".join(part or "" for part in (full.new_text, full.text))
            )
        )
        matched = [ref for ref in refs if ref["reference"] in named]
        live = [ref for ref in refs if ref["state"] == "live"]
        if not matched and not live:
            # Every approval in this thread is over: the conversation goes on.
            return None
        correlation = _correlation(message_id)
        if _sent_automatically(full.headers, sender):
            # Never answer an auto-reply, an out-of-office or a bounce: a
            # response invites a mail loop, and its words are nobody's decision.
            logger.info("approval reply correlation=%s ignored: sent automatically", correlation)
            self.state.settle_without_turn(message_id, "answered")
            return True
        ref = matched[-1] if matched else live[-1]
        decision, note = _parse_decision(full.new_text) if matched else (None, None)
        copies_in = decision is None and _brings_in_an_approver(ref, sender, full)
        if ref["state"] == "live" and copies_in:
            # ADR-0177 amendment A5: the requester did what the request email
            # asked, replying all with a listed approver copied in. That
            # approver now has the request; answering the requester back with
            # the instructions would only suggest they got it wrong.
            logger.info("approval reply correlation=%s copied in an approver", correlation)
        elif not matched:
            self._notify(message_id, APPROVAL_INSTRUCTIONS, correlation)
        elif ref["state"] != "live":
            self._notify(message_id, "This approval has already been answered.", correlation)
        elif decision is None:
            self._notify(message_id, APPROVAL_INSTRUCTIONS, correlation)
        else:
            # The bare address the inbound gate verified, lowercased, never the
            # display name from the From header: that is the only part of it
            # anyone vouched for, and the form the platform's lists are in.
            outcome = self._carry_answer(
                ref, _bare_address(sender), decision, note, message_id, full
            )
            if outcome == "retry":
                # The platform could not be asked. Keep the message pending so
                # the next pass carries the same answer again; resolve is
                # resolve-once, so a repeat cannot decide twice.
                return self.state.body_failed(message_id, abandon_after=BODY_ATTEMPT_MAX)
        self.state.settle_without_turn(message_id, "answered")
        return True

    def _carry_answer(
        self,
        ref: dict[str, Any],
        actor: str,
        decision: str,
        note: str | None,
        message_id: str,
        full: Message,
    ) -> AnswerOutcome:
        """Resolve the approval with the adapter's credential and the sender as actor.

        The platform decides. A win reopens the asking message's reply owner so
        the resumed turn can answer on it, and remembers this message and who is
        on it: the follow-up, sent when the card is settled whatever ended the
        approval, goes to everyone on the winning answer (ADR-0177 amendment A5).
        """
        correlation = _correlation(message_id)
        result = self.approval_resolution.resolve(
            str(ref["approval_id"]),
            decision=cast(Literal["approved", "rejected"], decision),
            actor=actor,
            actor_channel=ref["conversation_id"],
            note=note,
            evidence={"correlation": correlation},
        )
        if result is None:
            self._notify(
                message_id, "Your answer could not be accepted for this approval.", correlation,
            )
            return "not_an_answer"
        logger.info("approval answer correlation=%s status=%s", correlation, result.status)
        if result.status == 200:
            self.state.record_approval_answer(
                ref["reference"], message_id, sorted(self._participants(full))
            )
            self.state.set_approval_ref_state(ref["reference"], "answered")
            self.state.reopen_reply(ref["conversation_id"], ref["reply_ref"])
            return "resolved"
        if result.status == 0 or result.status == 401 or result.status >= 500:
            # 401 is this adapter's own credential lapsing: an operator re-mints
            # it, and the pending answer then goes through, like CURIE_CHANNEL_TOKEN.
            return "retry"
        if result.status in (409, 410):
            # Over, but not spent: the card's settlement still owes the one
            # follow-up and must reopen the asking reply for the resumed turn.
            # A lost 200 retried into a 409 lands here too, so a 409 records
            # this message as the answer when none is recorded yet.
            if result.status == 409:
                self.state.record_approval_answer(
                    ref["reference"], message_id, sorted(self._participants(full))
                )
            self.state.set_approval_ref_state(ref["reference"], "answered")
            text = (
                "This approval has already been answered."
                if result.status == 409
                else "This approval expired before it was answered."
            )
        elif _is_caller_refusal(result.status, result.body):
            # The binding's allowed_callers do not admit this sender (ADR 0175
            # decision 3): a refused caller gets nothing back, on an answer
            # exactly as on a turn.
            logger.info("approval answer correlation=%s refused: caller not allowed", correlation)
            return "not_an_answer"
        elif result.status == 403:
            text = NOT_AN_APPROVER
            if ref["approvers"]:
                text += " " + _who_can_approve(ref["approvers"])
        else:
            text = "Your answer could not be accepted for this approval."
        self._notify(message_id, text, correlation)
        return "not_an_answer"

    def _notify(self, message_id: str, text: str, correlation: str) -> None:
        """Send one short reply to ``message_id``, best effort.

        These are notices about an answer, not an agent's reply: a lost one is
        a smaller wrong than a duplicate, so there is no durable retry.
        """
        sent = self.provider.send_reply(message_id, text, False)
        if isinstance(sent, Failure):
            logger.warning(
                "approval notice correlation=%s not sent: status=%s",
                correlation,
                _discovery_status(sent),
            )

    def record_approval_card(
        self,
        conversation_id: str,
        approval_id: str,
        text: str,
        *,
        reply_ref: str | None = None,
        requester: str = "",
        approvers: Sequence[str] = (),
    ) -> tuple[int, str | None]:
        """Render an approval card into the pending reply, with a fresh reference.

        The request says who can approve (ADR-0177 amendment A5): the route's
        listed addresses, and whether any of them is on the thread already (the
        requester, or the To or Cc of the asking message). When none is, it asks
        the requester to reply all and copy one or more of them in. The request
        is mailed reply all, so a listed approver copied on the asking message
        receives it. Nobody off the thread is mailed.

        Args:
            conversation_id: the thread the card belongs to.
            approval_id: the platform's approval id.
            text: the card's text.
            requester: the ``requested_by`` of the card, the asking sender.
            approvers: the card's ``Approver`` fields; empty from a worker that
                sends none, which keeps the generic instructions.

        Returns:
            The ack status and the card ref the worker keeps to settle this
            card. Without an adapter principal the card is recorded as plain
            text, exactly as before, and no ref is returned: nothing here could
            carry an answer, so nothing invites one.
        """
        if not self.credentials.adapter_principal:
            return self.record_text(conversation_id, reply_ref, text, append=True), None
        if not reply_ref:
            refs = self.state.live_reply_refs(conversation_id)
            if len(refs) != 1:
                logger.info(
                    "approval card deferred: correlation=%s has %d live reply refs",
                    _correlation(conversation_id),
                    len(refs),
                )
                return 503, None
            reply_ref = refs[0]
        listed = _listed_addresses(approvers)
        requester = _bare_address(requester)
        reference = self.state.issue_approval_ref(
            approval_id,
            conversation_id,
            reply_ref,
            f"curie-approval-{secrets.token_urlsafe(18)}",
            requester=requester,
            approvers=listed,
        )
        instructions = APPROVAL_INSTRUCTIONS
        if listed:
            on_thread = self._on_thread(reply_ref, requester, listed)
            instructions = _request_instructions(listed, on_thread)
        card = f"{text}\n\n{instructions}\n{APPROVAL_REF_LABEL} {reference}"
        status = self.record_text(conversation_id, reply_ref, card, append=True)
        if status != 200:
            return status, None
        return 200, f"{APPROVAL_CARD_REF_PREFIX}{approval_id}"

    def send_approval_reminder(self, conversation_id: str, card_ref: str, text: str) -> int:
        ref = self.state.approval_ref_for(card_ref[len(APPROVAL_CARD_REF_PREFIX) :])
        if ref is None:
            logger.info("approval reminder skipped: missing card reference")
            return 200
        if ref["conversation_id"] != conversation_id:
            return 422
        if ref["state"] != "live":
            return 200
        sent = self.provider.send_reply(ref["reply_ref"], text, True)
        if isinstance(sent, Failure):
            return 424 if sent.kind == "egress_refused" else 502
        return 200

    def settle_approval_card(self, card_ref: str, settled: SettledOutcome) -> int:
        """Send the one follow-up for a settled card and spend its reference.

        A sent email cannot be edited, so settling is a short reply in the
        thread (ADR-0177 decision 6). The asking message's reply owner is
        reopened first, so the resumed turn's answer can follow it.
        """
        approval_id = card_ref[len(APPROVAL_CARD_REF_PREFIX) :]
        ref = self.state.approval_ref_for(approval_id)
        if ref is None or not self.state.claim_approval_settlement(ref["reference"]):
            # Unknown, already spent, or another delivery holds the send.
            return 200
        self.state.reopen_reply(ref["conversation_id"], ref["reply_ref"])
        # Read again under the claim: a send counted by an earlier settlement
        # that failed part way is not made twice.
        ref = self.state.approval_ref_for(approval_id) or ref
        if settled.decision is None:
            text = "This approval expired before anyone answered it."
        elif settled.decision == "withdrawn":
            text = "This request was withdrawn by its requester before anyone answered it."
        else:
            text = f"This request was {settled.decision}"
            if settled.resolver:
                text += f" by {settled.resolver}"
            text += "."
            if settled.note:
                text += f"\n\nNote: {settled.note}"
        sends = _follow_up_sends(ref)
        for index, (message_id, reply_all) in enumerate(sends):
            if index < ref["follow_ups_sent"]:
                continue
            sent = self.provider.send_reply(message_id, text, reply_all)
            if isinstance(sent, Failure):
                logger.warning(
                    "approval follow-up correlation=%s failed: status=%s",
                    _correlation(approval_id),
                    _discovery_status(sent),
                )
                self.state.release_approval_settlement(ref["reference"])
                return 502
            self.state.record_follow_ups_sent(ref["reference"], index + 1)
        self.state.set_approval_ref_state(ref["reference"], "spent")
        return 200

    def _participants(self, full: Message) -> set[str]:
        """The bare addresses on one message, From, To and Cc, without this inbox."""
        found: set[str] = set()
        for entry in (*full.senders, *full.to, *full.cc):
            address = _bare_address(entry)
            if address:
                found.add(address)
        found.discard(self.inbox_address.strip().lower())
        return found

    def _on_thread(self, reply_ref: str, requester: str, listed: list[str]) -> list[str] | None:
        """The listed approvers already on the asking message, or None if unknown.

        The requester is on the thread by definition. The rest comes from the
        asking message's To and Cc, read from the provider; when it cannot be
        read and the requester is not listed, the answer is unknown, and the
        request is worded so it holds either way.
        """
        full = self.provider.get_message(reply_ref)
        if isinstance(full, Message):
            present = self._participants(full) | {requester}
            return [address for address in listed if address in present]
        if requester in listed:
            return [requester]
        return None

    # -- egress -------------------------------------------------------------

    def record_text(
        self,
        conversation_id: str,
        reply_ref: str | None,
        text: str | None,
        *,
        append: bool = False,
    ) -> int:
        """Persist text against the exact reply ref; return the HTTP ack status."""
        return self.record_text_at(conversation_id, reply_ref, text, append=append)[0]

    def record_text_at(
        self,
        conversation_id: str,
        reply_ref: str | None,
        text: str | None,
        *,
        append: bool = False,
    ) -> tuple[int, str | None]:
        """``record_text``, also naming the ref the text was recorded at.

        Text with no ``reply_ref`` lands on the conversation's one live reply
        owner. Naming it lets the ack hand that ref back, so the worker keeps
        the rest of the turn, and its completion, on the same message. That is
        how a resumed approval turn, which drops the replayed placeholder to
        answer after the card (ADR-0179 decision 3), is still mailed as a reply
        to the asking message. None when nothing was recorded.
        """
        if not conversation_id or not text:
            return 200, None
        chosen_ref = reply_ref
        if not chosen_ref:
            refs = self.state.live_reply_refs(conversation_id)
            if len(refs) != 1:
                logger.info(
                    "reply post deferred: correlation=%s has %d live reply refs",
                    _correlation(conversation_id),
                    len(refs),
                )
                return 503, None
            chosen_ref = refs[0]
        outcome = self.state.record_text(
            conversation_id,
            chosen_ref,
            text,
            append=append,
            max_bytes=self.config.max_reply_bytes,
        )
        if outcome == "too_large":
            return 413, None
        if outcome == "missing":
            logger.info(
                "reply update deferred: no active admitted owner for correlation=%s",
                _correlation(f"{conversation_id}\0{chosen_ref}"),
            )
            return 503, None
        return 200, chosen_ref

    def thread_carries(self, conversation_id: str, event_id: str) -> bool | None:
        """Whether the thread already carries this event's marker: the send dedupe witness.

        Only the provider's definitive answer is deletion: it writes a
        PERMANENT tombstone (``delete_event``) after which no retry asks again,
        so anything ambiguous comes back as a failure and reads as unreadable.

        Returns:
            True or False, or None when the witness is unreadable.

        Raises:
            ProviderEgressRefusedError: the provider connection was refused.
            ProviderThreadDeletedError: the provider says the thread is gone.
        """
        answer = self.provider.thread_contains(conversation_id, f"{EVENT_MARKER} {event_id}")
        if isinstance(answer, Failure):
            if answer.kind == "egress_refused":
                raise ProviderEgressRefusedError
            logger.warning(
                "thread listing -> %s (%s); durable witness unreadable",
                _discovery_status(answer),
                self._bounded_cause(answer.cause),
            )
            return None
        if answer == "deleted":
            raise ProviderThreadDeletedError
        return answer == "yes"

    def send_reply(
        self,
        event_id: str,
        conversation_id: str,
        reply_ref: str | None,
        *,
        outcome: str = "delivered",
    ) -> int:
        """Apply the provider witness recovery decision."""
        if not reply_ref:
            logger.info(
                "reply skipped: correlation=%s carries no reply_ref",
                _correlation(event_id),
            )
            return 200
        claim = self.state.claim_event(event_id, conversation_id, reply_ref, self.owner)
        if claim == "deleted":
            return 410
        if claim == "done":
            return 200
        if claim == "busy":
            return 503
        try:
            if outcome == "dropped":
                exists, text = self.state.reply_text(conversation_id, reply_ref)
                if not text:
                    # A turn dropped before it said anything owes its sender no
                    # mail; the empty-reply notice would be a new message, and
                    # from a sibling inbox the next turn of the exchange the
                    # drop ended (ADR-0168 decision 6).
                    self.state.finish_event(event_id)
                    if exists:
                        self.state.finish_reply(conversation_id, reply_ref)
                    logger.info(
                        "reply skipped: dropped correlation=%s recorded no text",
                        _correlation(event_id),
                    )
                    return 200
            try:
                carries = self.thread_carries(conversation_id, event_id)
            except ProviderEgressRefusedError:
                logger.warning(
                    "provider egress connection refused during thread witness; correlation=%s",
                    _correlation(event_id),
                )
                return 424
            except ProviderThreadDeletedError:
                exists, _text = self.state.reply_text(conversation_id, reply_ref)
                if not exists:
                    return 502
                self.state.delete_event(event_id, conversation_id, reply_ref)
                logger.warning(
                    "reply terminal: thread deleted at provider; correlation=%s",
                    _correlation(event_id),
                )
                return 410
            if carries is None:
                return 502
            if carries:
                self.state.finish_event(event_id)
                self.state.finish_reply(conversation_id, reply_ref)
                return 200
            bound = float(self.provider.sent_visible_within)
            if bound > 0:
                # ADR 0228 decision 2: a provider that files the sent copy later
                # declares the bound within which it becomes visible. Inside the
                # bound after an attempt, "not in the thread" proves nothing,
                # so this retries later instead of sending a second copy.
                attempted = self.state.send_attempted_at(event_id)
                if attempted is not None and time.time() - attempted < bound:
                    logger.info(
                        "reply correlation=%s attempted within the visibility bound; "
                        "retrying later",
                        _correlation(event_id),
                    )
                    return 502
            exists, text = self.state.reply_text(conversation_id, reply_ref)
            if not exists:
                logger.warning(
                    "reply not sent: no admitted record for correlation=%s",
                    _correlation(f"{conversation_id}\0{reply_ref}"),
                )
                return 502
            body = f"{text or EMPTY_REPLY_TEXT}\n\n{EVENT_MARKER} {event_id}"
            if len(body.encode("utf-8")) > self.config.max_reply_bytes:
                logger.warning(
                    "reply correlation=%s exceeds CURIE_MAIL_MAX_REPLY_BYTES",
                    _correlation(event_id),
                )
                return 502
            # The request email goes to everyone on the asking message, so a
            # listed approver copied there receives it (ADR-0177 amendment A5).
            # Every other reply, the resumed answer included, goes to the
            # sender, which on that message is the requester.
            reply_all = self.state.live_approval_on(conversation_id, reply_ref)
            if bound > 0:
                self.state.record_send_attempt(event_id)
            sent = self.provider.send_reply(reply_ref, body, reply_all)
            if not isinstance(sent, Failure):
                self.state.finish_event(event_id)
                if exists:
                    self.state.finish_reply(conversation_id, reply_ref)
                logger.info("reply sent correlation=%s", _correlation(event_id))
                return 200
            if sent.kind == "egress_refused":
                logger.warning(
                    "provider egress connection refused during send; correlation=%s",
                    _correlation(event_id),
                )
                return 424
            logger.warning(
                "reply correlation=%s failed at the provider with status=%s",
                _correlation(event_id),
                _discovery_status(sent),
            )
            return 502
        finally:
            self.state.release_event(event_id, self.owner)

    # -- bounded fast caches ------------------------------------------------

    def _mark_seen(self, message_id: str) -> None:
        with self.lock:
            self.seen[message_id] = True
            while len(self.seen) > SEEN_MAX:
                self.seen.popitem(last=False)

    def close(self) -> None:
        self.shutdown.set()
        self.credentials.close()
        self.state.close()


def _discovery_status(failure: Failure) -> int:
    """The status a failure kind stands for in the poll loop's backoff rules."""
    return _DISCOVERY_STATUS.get(failure.kind, 500)


def _listed_addresses(approvers: Iterable[str]) -> list[str]:
    """The card's approver addresses: bare, lowercased, once each, in order."""
    seen: dict[str, None] = {}
    for entry in approvers:
        address = _bare_address(entry)
        if "@" in address:
            seen.setdefault(address, None)
    return list(seen)


def _who_can_approve(listed: list[str]) -> str:
    """One sentence naming who can approve and how to bring them in."""
    if len(listed) == 1:
        return f"Only {listed[0]} can approve it. Reply all to this email and add {listed[0]}."
    return (
        f"Only these addresses can approve it: {', '.join(listed)}. Reply all to this email "
        "and add one or more of them, as many as you like."
    )


def _request_instructions(listed: list[str], on_thread: list[str] | None) -> str:
    """How to answer, worded for who is on the thread (ADR-0177 amendment A5).

    Args:
        listed: the route's listed approver addresses, never empty.
        on_thread: the listed addresses already on the thread, or None when
            the asking message could not be read.

    Returns:
        The instructions placed above the reference in the request email.
    """
    answer = (
        "with APPROVE or REJECT on the first line. Anything after it is the note. "
        "The first answer decides, and it is final."
    )
    if on_thread:
        return (
            f"Who can approve: {', '.join(listed)}.\n"
            f"Already on this thread and able to answer: {', '.join(on_thread)}.\n"
            f"To answer, reply all to this email {answer}"
        )
    if on_thread is None:
        lead = "If none of the people who can approve is on this thread yet:"
    else:
        lead = "Nobody on this thread can approve this request yet."
    return (
        f"{lead} {_who_can_approve(listed)}\n"
        f"Anyone listed who is on the thread can then answer by replying all {answer}"
    )


def _brings_in_an_approver(ref: dict[str, Any], sender: str, full: Message) -> bool:
    """Whether a non-answer from someone not listed copies a listed approver in."""
    listed = set(ref.get("approvers") or [])
    if not listed or _bare_address(sender) in listed:
        return False
    copied = {_bare_address(entry) for entry in (*full.to, *full.cc)}
    return bool(listed & copied)


def _follow_up_sends(ref: dict[str, Any]) -> list[tuple[str, bool]]:
    """Where a settled card's outcome goes: (message to reply to, reply all).

    Reply all to the message that carried the winning answer, so the approver
    and everyone on it see who decided. When no email answered it (expiry, or
    an answer this adapter did not carry), reply all to the asking message. If
    the requester is not on the winning message, because the approver replied
    to the bot alone, they also get the outcome as a direct reply to the asking
    message, whose sender they are (ADR-0177 amendment A5).
    """
    asking = str(ref["reply_ref"])
    answer = ref.get("answer_message_id")
    if not answer or answer == asking:
        return [(asking, True)]
    sends = [(str(answer), True)]
    requester = ref.get("requester") or ""
    if not requester or requester not in set(ref.get("answer_participants") or []):
        sends.append((asking, False))
    return sends


def _sent_automatically(headers: Mapping[str, str] | None, sender: str) -> bool:
    """Whether a message was sent by software rather than a person.

    Fails closed: a message whose headers the provider did not return cannot
    be shown to be a person's, so it is treated as automatic.
    """
    if headers is None:
        return True
    lowered = {str(key).lower(): str(value).strip().lower() for key, value in headers.items()}
    auto_submitted = lowered.get("auto-submitted")
    if auto_submitted is not None and auto_submitted != "no":
        return True
    if any(name in lowered for name in _AUTO_REPLY_HEADERS):
        return True
    if lowered.get("precedence") in _AUTO_PRECEDENCE:
        return True
    if lowered.get("content-type", "").startswith("multipart/report"):
        return True
    if lowered.get("return-path") == "<>":
        return True
    return _bare_address(sender).partition("@")[0] in _BOUNCE_LOCAL_PARTS


def _parse_decision(new_text: str | None) -> tuple[str | None, str | None]:
    """The decision on the first line of the NEW text, and the rest as the note.

    Only the provider's new text, with quoted history removed, so a decision
    word that appears only inside the quoted request is never read as an
    answer. A message without new text has nothing this can trust, and a
    decision is never read from HTML.
    """
    if not isinstance(new_text, str):
        return None, None
    lines = new_text.strip().splitlines()
    if not lines:
        return None, None
    word = lines[0].strip().rstrip(".!").strip().upper()
    decision = DECISIONS.get(word)
    if decision is None:
        return None, None
    note = "\n".join(lines[1:]).strip()[:APPROVAL_NOTE_MAX_CHARS]
    return decision, note or None


def _bare_address(from_header: str) -> str:
    return email.utils.parseaddr(from_header)[1].strip().lower()


def _retry_after_seconds(headers: dict[str, str]) -> float:
    value = next((value for key, value in headers.items() if key.lower() == "retry-after"), "0")
    try:
        delay = float(value)
    except ValueError:
        try:
            delay = email.utils.parsedate_to_datetime(value).timestamp() - time.time()
        except (TypeError, ValueError, OverflowError):
            delay = 0.0
    return min(BACKOFF_MAX_SECONDS, max(0.0, delay))


def _correlation(value: str) -> str:
    """A stable one-way token for joining logs without exposing provider identifiers."""
    return hashlib.sha256(value.encode("utf-8", "replace")).hexdigest()[:16]


def _token_claims(token: str) -> dict[str, Any]:
    """The unverified claims of the platform's chn.payload.signature format, or {}.

    Reading them gives the adapter no platform signing key. Only the platform
    ingress response can establish credential acceptance.
    """
    return claims(token, "chn")


def _token_expiry(token: str) -> int | None:
    """Read an unverified exp from the channel token, to diagnose expiry."""
    return expiry(token, "chn")


class MailTurnSubmission:
    kind: ClassVar[str] = CHANNEL_KIND

    def __init__(self, adapter: MailAdapter) -> None:
        self._adapter = adapter

    def submit(self, turn: dict[str, Any]) -> IngressOutcome:
        return self._adapter.post_turn(turn)


class MailApprovalResolution:
    def __init__(self, adapter: MailAdapter) -> None:
        self._adapter = adapter

    def resolve(
        self,
        approval_id: str,
        *,
        decision: Literal["approved", "rejected"],
        actor: str,
        actor_channel: str | None,
        note: str | None = None,
        evidence: Mapping[str, object] | None = None,
        source_revision_sha256: str | None = None,
    ) -> HttpResult | None:
        url = (
            f"{self._adapter.config.api_base_url.rstrip('/')}/approvals/"
            f"{urllib.parse.quote(approval_id, safe='')}/resolve"
        )
        body: dict[str, Any] = {"decision": decision}
        if note:
            body["note"] = note
        # Email answers carry no source acknowledgement today, so a request a
        # connector flagged as transcribed is refused until answered elsewhere.
        if source_revision_sha256 is not None:
            body["source_revision_sha256"] = source_revision_sha256
        correlation = str((evidence or {}).get("correlation", ""))
        headers = {
            ADAPTER_PRINCIPAL_HEADER: self._adapter.credentials.adapter_principal,
            APPROVAL_ACTOR_HEADER: actor,
        }
        payload: dict[str, Any] | bytes = body
        if self._adapter.receiver_keys is None:
            # A legacy approval accepts this; one under HTTP identity refuses it.
            logger.info(
                "approval answer correlation=%s carried without an email approval answer "
                "proof: no CURIE_MAIL_RECEIVER_* is configured",
                correlation,
            )
        else:
            signed = self._adapter._signed_answer(
                approval_id, actor, body, self._adapter.receiver_keys
            )
            if signed is None:
                logger.warning(
                    "approval answer correlation=%s refused: it cannot be signed for the "
                    "configured email receiver; nothing was resolved",
                    correlation,
                )
                return None
            payload, headers[APPROVAL_PROOF_HEADER] = signed
        result = request(
            "POST", url, payload, headers, max_response_bytes=self._adapter.config.max_body_bytes,
        )
        return result
