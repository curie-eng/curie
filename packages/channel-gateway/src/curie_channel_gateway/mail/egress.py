"""Authenticated, typed, and bounded HTTP receiver for channel reply events."""

from __future__ import annotations

import hmac
import json
import logging
import socket
import threading
import time
import urllib.parse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any, cast

from channel_protocol import (
    SCOPED_REPLY_WIRE_VERSION,
    ConfirmIntent,
    ReplyAck,
    ReplyEvent,
    ReplyPost,
    ReplyUpdate,
    TurnCompleted,
)
from pydantic import TypeAdapter, ValidationError

from .adapter import APPROVAL_CARD_REF_PREFIX, APPROVER_FIELD_LABEL, CHANNEL_KIND, MailAdapter
from .provider import Failure

logger = logging.getLogger(__name__)

ADAPTER_SECRET_HEADER = "X-Curie-Adapter-Secret"
HEALTH_PATH = "/healthz"
READY_PATH = "/readyz"
STATUS_PATH = "/statusz"
MAX_CONCURRENT_REQUESTS = 16
REJECT_DRAIN_SECONDS = 1.0
REQUEST_HEADER_SECONDS = 2.0
_REPLY_EVENT_ADAPTER: TypeAdapter[ReplyEvent] = TypeAdapter(ReplyEvent)


class EgressServer(ThreadingHTTPServer):
    """A bounded ``ThreadingHTTPServer`` carrying the adapter it serves."""

    daemon_threads = False

    def __init__(
        self,
        server_address: tuple[str, int],
        handler_class: type[BaseHTTPRequestHandler],
        adapter: MailAdapter,
    ) -> None:
        self.adapter = adapter
        self.request_slots = threading.BoundedSemaphore(MAX_CONCURRENT_REQUESTS)
        super().__init__(server_address, handler_class)

    def process_request(self, request: Any, client_address: Any) -> None:
        """Bound work before ``ThreadingMixIn`` allocates a handler thread."""
        if not self.request_slots.acquire(blocking=False):
            body = b'{"detail":"request concurrency limit reached"}'
            response = (
                b"HTTP/1.0 503 Service Unavailable\r\n"
                b"Content-Type: application/json\r\n"
                + f"Content-Length: {len(body)}\r\n\r\n".encode()
                + body
            )
            try:
                request.sendall(response)
            finally:
                self.shutdown_request(request)
            return
        try:
            super().process_request(request, client_address)
        except BaseException:
            self.request_slots.release()
            raise

    def process_request_thread(self, request: Any, client_address: Any) -> None:
        try:
            super().process_request_thread(request, client_address)
        finally:
            self.request_slots.release()


class EgressHandler(BaseHTTPRequestHandler):
    """Authenticate before reading, then validate one frozen reply-wire event."""

    protocol_version = "HTTP/1.0"

    def handle(self) -> None:
        """Close an incomplete request-line/header block at an absolute deadline."""
        self._headers_complete = threading.Event()
        self._header_timer = threading.Timer(REQUEST_HEADER_SECONDS, self._expire_headers)
        self._header_timer.daemon = True
        self._header_timer.start()
        try:
            super().handle()
        finally:
            self._headers_complete.set()
            self._header_timer.cancel()

    def parse_request(self) -> bool:
        try:
            return super().parse_request()
        finally:
            self._headers_complete.set()
            self._header_timer.cancel()

    def _expire_headers(self) -> None:
        if self._headers_complete.is_set():
            return
        try:
            self.connection.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass

    def log_message(self, format: str, *args: Any) -> None:
        """Silence the stdlib access log; this package logs through ``logging``."""

    @property
    def adapter(self) -> MailAdapter:
        return cast(EgressServer, self.server).adapter

    def _respond(self, status: int, payload: dict[str, Any]) -> None:
        body = json.dumps(payload).encode()
        try:
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
        except OSError:
            logger.warning("writing the response failed")

    def _drain_rejected_body(self, length: int) -> None:
        """Bound unread bytes so closing the socket does not erase a sent 413."""
        remaining = length
        deadline = time.monotonic() + REJECT_DRAIN_SECONDS
        try:
            while remaining > 0:
                timeout = deadline - time.monotonic()
                if timeout <= 0:
                    return
                self.connection.settimeout(timeout)
                chunk = self.rfile.read1(min(remaining, 65_536))
                if not chunk:
                    return
                remaining -= len(chunk)
        except OSError:
            return

    def do_GET(self) -> None:
        path = urllib.parse.urlparse(self.path).path
        if path.startswith("/attachments/"):
            if not self._authenticated():
                return self._respond(401, {"detail": "missing or invalid credential"})
            handle = path.removeprefix("/attachments/")
            content = self.adapter.fetch_attachment(handle)
            if content is None:
                return self._respond(404, {"detail": "unknown attachment"})
            if isinstance(content, Failure):
                fetch_status = 413 if content.kind == "too_large" else 502
                return self._respond(fetch_status, {"detail": "attachment fetch failed"})
            self.send_response(200)
            self.send_header("Content-Type", "application/octet-stream")
            self.send_header("Content-Length", str(len(content)))
            self.end_headers()
            self.wfile.write(content)
            return
        if path == HEALTH_PATH:
            return self._respond(200, {"status": "ok"})
        if path == STATUS_PATH:
            return self._respond(200, self.adapter.status())
        if path == READY_PATH:
            status = self.adapter.status()
            ready = (
                self.adapter.ready.is_set()
                and self.adapter.state.healthy()
                and status["channel_token"]["state"] in {"ok", "expiring", "disabled"}
                and status["discovery"]["state"] != "unreachable"
                and status.get("self_rotation", {}).get("ready", True)
            )
            return self._respond(
                200 if ready else 503,
                {"status": "ready" if ready else "starting"},
            )
        self._respond(404, {"detail": "not found"})

    def _authenticated(self) -> bool:
        secret = self.adapter.config.egress_secret
        presented = (self.headers.get(ADAPTER_SECRET_HEADER) or "").encode("utf-8", "replace")
        return bool(secret) and hmac.compare_digest(presented, secret.encode())

    def do_POST(self) -> None:
        if not self._authenticated():
            logger.warning("request refused: invalid adapter credential")
            return self._respond(401, {"detail": "missing or invalid credential"})
        if self.headers.get("Transfer-Encoding"):
            return self._respond(400, {"detail": "transfer encoding is not supported"})
        content_length = self.headers.get("Content-Length")
        if content_length is None:
            return self._respond(411, {"detail": "Content-Length is required"})
        try:
            length = int(content_length)
        except ValueError:
            return self._respond(400, {"detail": "invalid Content-Length"})
        if length <= 0:
            return self._respond(400, {"detail": "request body is required"})
        if length > self.adapter.config.max_reply_bytes + 65_536:
            self._respond(413, {"detail": "request body is too large"})
            self._drain_rejected_body(length)
            return
        content_type = (
            (self.headers.get("Content-Type") or "").partition(";")[0].strip().lower()
        )
        if content_type != "application/json":
            return self._respond(415, {"detail": "Content-Type must be application/json"})
        try:
            raw = self.rfile.read(length)
            if len(raw) != length:
                raise ValueError("truncated body")
            parsed = json.loads(raw.decode("utf-8"))
            if not isinstance(parsed, dict):
                raise ValueError("event must be a JSON object")
            event = _REPLY_EVENT_ADAPTER.validate_python(parsed)
        except (OSError, UnicodeDecodeError, ValueError, ValidationError):
            logger.warning("invalid reply event")
            return self._respond(400, {"detail": "invalid reply event"})
        if (
            event.target.kind != CHANNEL_KIND
            or event.target.address != self.adapter.inbox_address
        ):
            return self._respond(
                422,
                {"detail": "event target does not belong to this adapter"},
            )
        if isinstance(event, ReplyUpdate) and event.text_mode == "verbatim":
            return self._respond(
                422,
                {"detail": "reply wire 1.2 verbatim is not supported"},
            )
        if (
            isinstance(event, ReplyUpdate)
            and event.version == SCOPED_REPLY_WIRE_VERSION
            and event.message_mode == "replace"
        ):
            return self._respond(
                422,
                {"detail": "reply wire 1.3 replace edit is not supported"},
            )
        if (
            isinstance(event, ReplyPost)
            and event.version == SCOPED_REPLY_WIRE_VERSION
            and event.audience_user is not None
        ):
            return self._respond(
                422,
                {"detail": "reply wire 1.3 audience post is not supported"},
            )
        if isinstance(event, TurnCompleted) and not event.event_id:
            return self._respond(422, {"detail": "event_id must not be empty"})
        try:
            status, ref = self.dispatch(event)
        except Exception:  # noqa: BLE001 - existing broad catch retained
            logger.error("dispatching event type=%s failed unexpectedly", event.event)
            return self._respond(500, {"detail": "adapter error"})
        if status == 410:
            return self._respond(status, {"detail": "thread deleted at provider"})
        if status == 424:
            return self._respond(status, {"detail": "provider egress refused"})
        self._respond(status, ReplyAck(ref=ref).model_dump())

    def dispatch(self, event: ReplyEvent) -> tuple[int, str | None]:
        """Apply one validated neutral reply event; return the status and any ref.

        Two refs are returned: an approval card's (ADR-0177), which the worker
        remembers so the resume can settle that card, and the reply owner a
        ref-less update or post was placed on, so the rest of that turn stays
        on it.
        """
        conversation_id = event.target.conversation_id or ""
        if isinstance(event, ReplyUpdate | ReplyPost) and event.progress is not None:
            # Deliberate progress (ADR-0130) is silent on email: one message per
            # turn has no card to edit, and appending a status line would put it
            # into the answer. Checked first, so it never reaches record_text.
            return 200, None
        if isinstance(event, ReplyUpdate) and event.approval_status is not None and (
            event.delivery_id is not None
        ):
            # A reply wire 1.6 status-only update (ADR 0309) is never answer
            # text: email has no status badge to update, so it is acknowledged
            # and changes nothing.
            return 200, None
        if isinstance(event, ReplyUpdate):
            reply_ref = event.target.reply_ref or ""
            if event.settled is not None and reply_ref.startswith(APPROVAL_CARD_REF_PREFIX):
                return self.adapter.settle_approval_card(reply_ref, event.settled), None
            text = event.text or (event.message.text if event.message else None)
            status, recorded_at = self.adapter.record_text_at(
                conversation_id,
                event.target.reply_ref,
                text,
            )
            # A placeholderless turn's first update names no ref and was placed
            # on the one live reply owner; hand that ref back so the rest of the
            # turn, and its completion, stay on it.
            return status, recorded_at if event.target.reply_ref is None else None
        if isinstance(event, ReplyPost):
            interaction = event.message.interaction
            card_ref = event.target.reply_ref or ""
            if interaction is None and card_ref.startswith(APPROVAL_CARD_REF_PREFIX):
                return self.adapter.send_approval_reminder(
                    conversation_id, card_ref, event.message.text
                ), None
            if isinstance(interaction, ConfirmIntent) and conversation_id:
                return self.adapter.record_approval_card(
                    conversation_id,
                    interaction.id,
                    event.message.text,
                    reply_ref=event.target.reply_ref,
                    requester=event.requested_by,
                    approvers=[
                        item.value
                        for item in event.message.fields
                        if item.label == APPROVER_FIELD_LABEL
                    ],
                )
            status, recorded_at = self.adapter.record_text_at(
                conversation_id,
                event.target.reply_ref,
                event.message.text,
                append=True,
            )
            # Likewise for a post that named no ref.
            return status, recorded_at if event.target.reply_ref is None else None
        if isinstance(event, TurnCompleted):
            return self.adapter.send_reply(
                event.event_id,
                conversation_id,
                event.target.reply_ref,
                outcome=event.outcome,
            ), None
        return 200, None


def make_server(adapter: MailAdapter, port: int) -> ThreadingHTTPServer:
    """Bind the egress server. Port 0 asks the OS for an ephemeral one."""
    return EgressServer(("0.0.0.0", port), EgressHandler, adapter)
