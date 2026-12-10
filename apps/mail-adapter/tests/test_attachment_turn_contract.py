"""Poll admitted mail, redeem its references over HTTP, and replay the signed turn."""

from __future__ import annotations

import hashlib
import json
import secrets
import urllib.error
import urllib.request
from collections.abc import Callable, Iterator
from contextlib import closing, contextmanager
from dataclasses import replace
from http.server import BaseHTTPRequestHandler
from pathlib import Path
from typing import TYPE_CHECKING, Any

import pytest
from _support import ALLOWED_SENDER, EGRESS_SECRET, INBOX, IngressState, serve
from curie_channel_gateway.mail.adapter import MailAdapter
from curie_channel_gateway.mail.config import MailAdapterConfig
from curie_channel_gateway.mail.provider import (
    UNVERIFIABLE,
    Failure,
    Message,
    MessagePage,
    MessageSummary,
    SenderVerdict,
)
from curie_internal import identity_context as codec
from curie_worker.attachments import ChannelPortFileClient
from test_receiver_proof import BOUND_TOKEN, KEY, PROOF_HEADER, RECEIVER, _receiver

if TYPE_CHECKING:
    from curie_channel_gateway.mail.provider import MailAttachment

CUT = "\n\n[This message was too long to pass on whole, so the rest of it was left out here.]"
WIRE_BUDGET = 252 * 1024


class Inbox:
    """External mailbox with overlapping service-local file IDs across its messages."""

    name = "sample"
    interface_version = (1, 1)
    verifies_senders = True
    sent_visible_within = 0.0

    def __init__(self, address: str = INBOX) -> None:
        self.inbox_address = address
        self.messages: dict[str, Message] = {}
        self.files: dict[str, list[tuple[str, bytes]]] = {}
        self.listed: list[str] = []
        self.fetched: list[tuple[str, str, int]] = []

    def place(self, message_id: str, *, count: int = 1, **changes: Any) -> None:
        self.messages[message_id] = replace(
            Message(
                message_id,
                "thread",
                "Report",
                (ALLOWED_SENDER,),
                (self.inbox_address,),
                (),
                "Read this",
                None,
                None,
                None,
                {},
                SenderVerdict("verified", "example.com"),
            ),
            **changes,
        )
        self.files[message_id] = [
            (f"report-{i}.txt", f"{self.inbox_address}/{message_id}/{i}".encode())
            for i in range(count)
        ]

    def list_messages(self, cursor: str | None, limit: int) -> MessagePage:
        assert cursor is None and len(self.messages) <= limit
        return MessagePage(
            tuple(
                MessageSummary(m.message_id, m.thread_id, False, m.senders)
                for m in reversed(self.messages.values())
            ),
            None,
        )

    def get_message(self, message_id: str) -> Message:
        return self.messages[message_id]

    def list_attachments(self, message_id: str) -> tuple[MailAttachment, ...] | Failure:
        from curie_channel_gateway.mail.provider import MailAttachment

        self.listed.append(message_id)
        return tuple(
            MailAttachment(str(i), name, "text/plain", len(data))
            for i, (name, data) in enumerate(self.files[message_id])
        )

    def fetch_attachment(
        self, message_id: str, attachment_id: str, max_bytes: int
    ) -> bytes | Failure:
        self.fetched.append((message_id, attachment_id, max_bytes))
        data = self.files[message_id][int(attachment_id)][1]
        return data if len(data) <= max_bytes else Failure("too_large")

    def config_problems(self) -> list[str]:
        return []

    def send_reply(self, message_id: str, text: str, reply_all: bool) -> Failure:
        raise AssertionError("unexpected reply")

    def thread_contains(self, thread_id: str, marker: str) -> Failure:
        raise AssertionError("unexpected thread lookup")


ConfigFactory = Callable[..., MailAdapterConfig]


def signed_config(make_config: ConfigFactory, **changes: Any) -> MailAdapterConfig:
    return make_config(channel_token=BOUND_TOKEN, **_receiver(), **changes)


def check_proof(raw: bytes, headers: Any, turn: dict[str, Any]) -> None:
    keyring = codec.build_identity_keyring("receiver", ((RECEIVER, 2, KEY),))
    proof = codec.verify_email_receiver_proof(headers[PROOF_HEADER], keyring)
    assert isinstance(proof, codec.EmailReceiverProofV1)
    assert (proof.delivery_id, proof.sender) == (turn["delivery_id"], ALLOWED_SENDER)
    assert proof.body_sha256 == hashlib.sha256(raw).hexdigest()


def test_admitted_attachment_reaches_worker(
    make_config: ConfigFactory,
    ingress: IngressState,
    serve_egress: Callable[[MailAdapter], str],
) -> None:
    inbox = Inbox()
    inbox.place("admitted")
    inbox.place("refused", verdict=UNVERIFIABLE)
    with closing(MailAdapter(signed_config(make_config), provider=inbox)) as adapter:
        adapter.poll_once()
        ((headers, turn),) = ingress.requests
        (raw,) = ingress.raw_bodies
        check_proof(raw, headers, turn)
        assert inbox.listed == ["admitted"] and inbox.fetched == []
        assert turn == {
            "kind": "email",
            "address": INBOX,
            "delivery_id": "admitted",
            "conversation_id": "thread",
            "author": ALLOWED_SENDER,
            "text": "Report\n\nRead this",
            "reply_ref": "admitted",
            "attachments": turn["attachments"],
        }
        (ref,) = turn["attachments"]
        data = inbox.files["admitted"][0][1]
        assert ref == {
            "id": ref["id"],
            "name": "report-0.txt",
            "mime_type": "text/plain",
            "size_bytes": len(data),
        }
        assert ref["id"] and ref["id"] != "0" and data not in raw
        source = ChannelPortFileClient(credentials={"mail": EGRESS_SECRET}).bind_route(
            "mail", serve_egress(adapter)
        )
        assert b"".join(source.fetch(ref["id"])) == data
        ((message, local_id, bound),) = inbox.fetched
        assert (message, local_id) == ("admitted", "0") and 0 < bound <= 32 * 1024 * 1024


def read_attachment(url: str, handle: str, secret: str | None) -> tuple[int, bytes]:
    headers = {"X-Curie-Adapter-Secret": secret} if secret else {}
    req = urllib.request.Request(f"{url}/attachments/{handle}", headers=headers)
    try:
        with urllib.request.urlopen(req, timeout=5) as response:
            return response.status, response.read()
    except urllib.error.HTTPError as exc:
        with exc:
            return exc.code, exc.read()


def test_redemption_is_bound_to_issuing_inbox(
    make_config: ConfigFactory,
    ingress: IngressState,
    serve_egress: Callable[[MailAdapter], str],
    tmp_path: Path,
) -> None:
    a, b = Inbox("first@example.com"), Inbox("second@example.com")
    a.place("shared")
    b.place("shared")
    ca = make_config(state_path=str(tmp_path / "a.db"), egress_secret=secrets.token_urlsafe(32))
    cb = make_config(state_path=str(tmp_path / "b.db"), egress_secret=secrets.token_urlsafe(32))
    with (
        closing(MailAdapter(ca, provider=a)) as first,
        closing(MailAdapter(cb, provider=b)) as second,
    ):
        first.poll_once()
        second.poll_once()
        ha, hb = [turn.get("attachments", [{}])[0].get("id") for _, turn in ingress.requests]
        assert ha and hb and ha != hb
        ua, ub = serve_egress(first), serve_egress(second)
        for secret in (None, cb.egress_secret):
            assert read_attachment(ua, ha, secret)[0] == 401
        assert read_attachment(ua, hb, ca.egress_secret)[0] == 404
        assert read_attachment(ub, ha, cb.egress_secret)[0] == 404
        assert read_attachment(ua, "0", ca.egress_secret)[0] == 404
        assert not a.fetched and not b.fetched
        assert read_attachment(ua, ha, ca.egress_secret) == (200, a.files["shared"][0][1])
        assert read_attachment(ub, hb, cb.egress_secret) == (200, b.files["shared"][0][1])


@contextmanager
def bounded_ingress() -> Iterator[tuple[str, dict[str, bytes], list[tuple[bytes, Any]]]]:
    delivered: dict[str, bytes] = {}
    requests: list[tuple[bytes, Any]] = []

    class Receiver(BaseHTTPRequestHandler):
        def log_message(self, *args: Any) -> None:
            pass

        def do_POST(self) -> None:
            raw = self.rfile.read(int(self.headers["Content-Length"]))
            requests.append((raw, self.headers))
            status = 413
            if len(raw) <= 262_144:
                delivery = json.loads(raw)["delivery_id"]
                previous = delivered.get(delivery)
                delivered.setdefault(delivery, raw)
                if previous is None and delivery == "large":
                    status = 503  # Simulate a lost acknowledgement after acceptance.
                else:
                    status = 200 if previous in (None, raw) else 409
            self.send_response(status)
            self.end_headers()
            self.wfile.write(b"{}")

    server = serve(Receiver, None)
    try:
        yield f"http://127.0.0.1:{server.server_address[1]}", delivered, requests
    finally:
        server.shutdown()
        server.server_close()


def test_forward_fits_signed_wire_budget(make_config: ConfigFactory) -> None:
    inbox = Inbox()
    bodies = {
        "short": "Please read\n\n---------- Forwarded message ----------\nThe complete report.",
        "large": ('\U0001f680\n"\\' * 40_000),
        "refs": '"' * 128_700,
        "text-cap": "a" * 209_000,
    }
    for key, body in bodies.items():
        inbox.place(
            key,
            count=10,
            subject="Fwd: Report",
            new_text=body if key == "large" else "Please read",
            text=body,
        )
    with bounded_ingress() as (url, delivered, requests):
        config = signed_config(make_config, api_base_url=url, ingress_attempts=1)
        with closing(MailAdapter(config, provider=inbox)) as adapter:
            adapter.poll_once()
            assert set(delivered) == set(bodies)
            assert adapter.state.delivery("large")["state"] == "ingress_pending"
        with closing(MailAdapter(config, provider=inbox)) as restarted:
            restarted.poll_once()
            restarted.poll_once()
            assert restarted.state.delivery("large")["state"] == "accepted"
        assert len(requests) == len(bodies) + 1 and len(inbox.listed) == len(bodies)
        replays = [raw for raw, _ in requests if json.loads(raw)["delivery_id"] == "large"]
        assert replays == [delivered["large"]] * 2
        for raw, headers in requests:
            turn = json.loads(raw)
            key = turn["delivery_id"]
            check_proof(raw, headers, turn)
            assert len(raw) <= WIRE_BUDGET
            assert (
                turn["reply_ref"],
                turn["address"],
                turn["conversation_id"],
                turn["author"],
            ) == (
                key,
                INBOX,
                "thread",
                ALLOWED_SENDER,
            )
            assert [ref["name"] for ref in turn["attachments"]] == [
                f"report-{i}.txt" for i in range(10)
            ]
            assert len({ref["id"] for ref in turn["attachments"]}) == 10
            full = "Fwd: Report\n\n" + bodies[key]
            text = turn["text"]
            if key == "short":
                assert text == full
            else:
                assert text.endswith(CUT) and text.count(CUT) == 1
                assert len(text.encode()) <= 200 * 1024
                prefix = text.removesuffix(CUT)
                assert prefix and full.startswith(prefix)
                if key == "text-cap":
                    assert len(text.encode()) == 200 * 1024
                else:
                    assert len(raw) > WIRE_BUDGET - 12
                if key == "refs":
                    without_refs = {k: v for k, v in turn.items() if k != "attachments"}
                    assert (
                        len(
                            json.dumps(
                                {**without_refs, "text": full}, separators=(",", ":")
                            ).encode()
                        )
                        <= WIRE_BUDGET
                    )
        assert not inbox.fetched


def test_fixed_envelope_cannot_fit(
    make_config: ConfigFactory,
    ingress: IngressState,
    caplog: pytest.LogCaptureFixture,
) -> None:
    inbox = Inbox()
    inbox.place("oversized", thread_id="x" * WIRE_BUDGET)
    config = signed_config(make_config)
    with closing(MailAdapter(config, provider=inbox)) as adapter:
        adapter.poll_once()
        assert ingress.attempts == 0
        assert adapter.state.delivery("oversized") == {"state": "oversize", "turn": None}
    assert "envelope" in caplog.text.lower()
    with closing(MailAdapter(config, provider=inbox)) as restarted:
        assert restarted.state.pending() == []
        restarted.poll_once()
        assert ingress.attempts == 0 and inbox.listed == ["oversized"]


def test_attachment_provider_conformance_rejects_an_unbounded_fetch() -> None:
    from curie_channel_gateway.mail.provider import MailAttachment
    from curie_channel_gateway.mail.provider_conformance import (
        ConformanceFailure,
        check_attachments,
    )

    class UnboundedInbox(Inbox):
        def fetch_attachment(self, message_id: str, attachment_id: str, max_bytes: int) -> bytes:
            return self.files[message_id][int(attachment_id)][1]

    for inbox in (Inbox(), UnboundedInbox()):
        inbox.place("seeded")
        name, content = inbox.files["seeded"][0]
        expected = MailAttachment("0", name, "text/plain", len(content))
        if isinstance(inbox, UnboundedInbox):
            with pytest.raises(ConformanceFailure, match="too_large"):
                check_attachments(inbox, "seeded", expected, content)
        else:
            check_attachments(inbox, "seeded", expected, content)


def test_custom_body_limit_refuses_before_listing(
    make_config: ConfigFactory,
    ingress: IngressState,
) -> None:
    inbox = Inbox()
    inbox.place("outsize", new_text="x" * 1500)
    with closing(MailAdapter(make_config(max_body_bytes=1024), provider=inbox)) as adapter:
        adapter.poll_once()
        assert adapter.state.delivery("outsize") == {"state": "oversize", "turn": None}
        assert inbox.listed == [] and inbox.fetched == [] and ingress.attempts == 0


def test_unrepresentable_files_remain_visible_when_text_is_cut(
    make_config: ConfigFactory,
    ingress: IngressState,
) -> None:
    class IncompleteListing(Inbox):
        def list_attachments(self, message_id: str) -> tuple[MailAttachment, ...] | Failure:
            from curie_channel_gateway.mail.provider import MailAttachment

            if message_id == "unreadable":
                return Failure("rate_limited")
            healthy = super().list_attachments(message_id)
            assert isinstance(healthy, tuple)
            return (
                MailAttachment("no-name", ""),
                MailAttachment("oversize", "too-large.txt", size_bytes=32 * 1024 * 1024 + 1),
                MailAttachment("long-name", "n" * 1025),
                *healthy,
            )

    inbox = IncompleteListing()
    for key in ("unreadable", "partial"):
        inbox.place(key, count=12, new_text="x" * (210 * 1024))
    with closing(MailAdapter(signed_config(make_config), provider=inbox)) as adapter:
        adapter.poll_once()
        turns = {turn["delivery_id"]: turn for _, turn in ingress.requests}
        assert set(turns) == {"unreadable", "partial"}
        assert not turns["unreadable"].get("attachments")
        assert [ref["name"] for ref in turns["partial"]["attachments"]] == [
            f"report-{i}.txt" for i in range(10)
        ]
        for turn in turns.values():
            assert "attachments could not be included" in turn["text"]
            assert turn["text"].endswith(CUT)
        assert not inbox.fetched
