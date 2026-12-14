"""Each HTTP channel delivery keeps its own reply handle on a shared conversation."""

from __future__ import annotations

import asyncio
import sys
import threading
import uuid
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Any

import pytest
from aci_protocol import Final, SessionStatus
from curie_channel_gateway.mail.adapter import MailAdapter
from curie_channel_gateway.mail.config import MailAdapterConfig
from curie_channel_gateway.mail.egress import make_server
from curie_channel_gateway.reply_errors import RejectedAdapterResponseError
from curie_worker.approvals import ApprovalRequest, CreatedApproval, SettledApproval
from curie_worker.config import WorkerConfig
from curie_worker.kernel import routing
from curie_worker.publication_loop import PublicationReconciler
from curie_worker.publication_store import PostgresPublicationStore
from curie_worker.reply_sink import build_reply_sink
from sqlalchemy.ext.asyncio import create_async_engine
from sqlalchemy.pool import NullPool

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
sys.path.insert(0, str(Path(__file__).resolve().parents[4] / "apps" / "mail-adapter" / "tests"))

from _support import (  # noqa: E402
    AGENTMAIL_API_KEY,
    ALLOWED_SENDER,
    CHANNEL_TOKEN,
    EGRESS_SECRET,
    INBOX,
    MailHandler,
    serve,
)
from _support import (
    MailState as FakeMailProviderState,
)
from queue_fixtures import qevent  # noqa: E402

from .test_publication_card_target import (  # noqa: E402
    _seed,
    _StoredPublication,
    _unseed,
    migrated_database_url,  # noqa: F401
)
from .test_reply_wire import StubBinding, _resolved  # noqa: E402

ADAPTER = "acme-mail"
SECRET = EGRESS_SECRET
CONVERSATION = "thr-shared@example.com"
APPROVER = "approver@example.com"


class _ApprovalBackend:
    """In-memory approval store preserving reply_placeholder across pause/resume."""

    def __init__(self) -> None:
        self.created: dict[str, ApprovalRequest] = {}
        self.settled: dict[str, SettledApproval] = {}
        self.order: list[str] = []

    async def create(
        self,
        request: ApprovalRequest,
        *,
        budget_s: float | None = None,
        **_: Any,
    ) -> CreatedApproval:
        del budget_s
        approval_id = str(uuid.uuid4())
        self.created[approval_id] = request
        self.order.append(approval_id)
        return CreatedApproval(
            id=approval_id,
            status="pending",
            requester_known=True,
            requested_by=request.author,
        )

    async def get(self, approval_id: str) -> SettledApproval | None:
        return self.settled.get(approval_id)


@contextmanager
def _mail_egress(tmp_path: Path) -> Iterator[tuple[FakeMailProviderState, MailAdapter, str]]:
    mail = FakeMailProviderState()
    provider_server = serve(MailHandler, mail)
    provider_url = f"http://127.0.0.1:{provider_server.server_address[1]}/v0"
    mail.base_url = provider_url
    try:
        config = MailAdapterConfig(
            agentmail_api_key=AGENTMAIL_API_KEY,
            agentmail_inbox=INBOX,
            agentmail_base_url=provider_url,
            api_base_url="http://127.0.0.1:1",
            channel_token=CHANNEL_TOKEN,
            egress_secret=SECRET,
            state_path=str(tmp_path / "mail-state.sqlite3"),
            allowed_senders=(ALLOWED_SENDER, APPROVER),
            adapter_principal="adp.test.sig",
        )
        adapter = MailAdapter(config)
        server = make_server(adapter, 0)
        server.daemon_threads = True
        egress_thread = threading.Thread(
            target=server.serve_forever, kwargs={"poll_interval": 0.02}, daemon=True,
        )
        egress_thread.start()
        try:
            yield mail, adapter, f"http://127.0.0.1:{server.server_address[1]}/"
        finally:
            adapter.shutdown.set()
            server.shutdown()
            server.server_close()
            egress_thread.join(timeout=2)
    finally:
        mail.release_replies()
        provider_server.shutdown()
        provider_server.server_close()


def _admit_mail(
    mail: FakeMailProviderState, adapter: MailAdapter, message_id: str, text: str
) -> None:
    mail.add_inbound(message_id, CONVERSATION, sender=ALLOWED_SENDER, text=text)
    assert adapter.state.admit({"message_id": message_id, "thread_id": CONVERSATION}) == "admitted"
    adapter.state.store_turn(
        message_id,
        {
            "kind": "email",
            "address": INBOX,
            "delivery_id": message_id,
            "conversation_id": CONVERSATION,
            "author": ALLOWED_SENDER,
            "text": text,
            "reply_ref": message_id,
        },
    )
    adapter.state.accept_ingress(message_id)


def test_two_deliveries_on_one_http_conversation_keep_separate_reply_handles(
    make_harness: Any, tmp_path: Path,
) -> None:
    """AC1 & AC3: two deliveries admitted before first reply keep separate handles."""

    async def go() -> None:
        with _mail_egress(tmp_path) as (mail, adapter, endpoint):
            _admit_mail(mail, adapter, "msg-1", "First question")
            _admit_mail(mail, adapter, "msg-2", "Second question")

            sink = build_reply_sink(WorkerConfig(adapter_credentials={ADAPTER: SECRET}))
            binding = StubBinding({("email", INBOX): _resolved(endpoint=endpoint, adapter=ADAPTER)})
            try:
                async with make_harness(binding=binding, sink=sink) as h:
                    ev1 = qevent(
                        "ev-1",
                        kind="email",
                        channel=INBOX,
                        thread=CONVERSATION,
                        placeholder="msg-1",
                        endpoint=endpoint,
                        adapter=ADAPTER,
                    )
                    ev2 = qevent(
                        "ev-2",
                        kind="email",
                        channel=INBOX,
                        thread=CONVERSATION,
                        placeholder="msg-2",
                        endpoint=endpoint,
                        adapter=ADAPTER,
                    )
                    assert routing._thread_key_for(ev1) == routing._thread_key_for(ev2)

                    h.runner.default_script = [Final(text="Reply one", status=SessionStatus.DONE)]
                    await h.kernel.process_event(ev1)

                    h.runner.default_script = [Final(text="Reply two", status=SessionStatus.DONE)]
                    await h.kernel.process_event(ev2)

                    assert len(mail.replies_to("msg-1")) == 1
                    assert mail.replies_to("msg-1")[0].startswith("Reply one")
                    assert len(mail.replies_to("msg-2")) == 1
                    assert mail.replies_to("msg-2")[0].startswith("Reply two")
                    assert len(h.runner.event_bodies) == 2
                    assert h.runner.opened == ["ev-1", "ev-2"]
                    assert h.runner.event_bodies[0]["ts"] == CONVERSATION
                    assert h.runner.event_bodies[1]["ts"] == CONVERSATION
                    assert h.runner.event_bodies[0]["text"] == "ev-1"
                    assert h.runner.event_bodies[1]["text"] == "ev-2"
                    assert len(h.fake_k8s.claims) == 1
                    assert len(h.fake_k8s.sandboxes) == 1
                    assert len(h.fake_k8s.claim_envs) == 1
                    assert next(iter(h.fake_k8s.claims))
                    t1 = routing._thread_key_for(ev1)
                    assert isinstance(t1, str) and t1 and t1 == routing._thread_key_for(ev2)
            finally:
                await sink.aclose()

    asyncio.run(go())


def test_two_deliveries_keep_separate_reply_handles_across_approval_pause_and_resume(
    make_harness: Any, tmp_path: Path,
) -> None:
    """AC2 & AC3: first turn pauses, second is admitted, first resumes to its handle."""

    async def go() -> None:
        with _mail_egress(tmp_path) as (mail, adapter, endpoint):
            _admit_mail(mail, adapter, "msg-1", "Run gated action")

            sink = build_reply_sink(WorkerConfig(adapter_credentials={ADAPTER: SECRET}))
            approvals = _ApprovalBackend()
            route_binding = {
                "appr": {
                    "resolution": {"mode": "requesting_surface"},
                    "approvers": {"emails": [APPROVER]},
                }
            }
            resolved = _resolved(endpoint=endpoint, adapter=ADAPTER)
            resolved = resolved.__class__(**{**resolved.__dict__, "approval_routes": route_binding})
            binding = StubBinding({("email", INBOX): resolved})

            try:
                async with make_harness(binding=binding, sink=sink, approvals=approvals) as h:
                    ev1 = qevent(
                        "ev-1",
                        kind="email",
                        channel=INBOX,
                        thread=CONVERSATION,
                        placeholder="msg-1",
                        endpoint=endpoint,
                        adapter=ADAPTER,
                    )
                    ev2 = qevent(
                        "ev-2",
                        kind="email",
                        channel=INBOX,
                        thread=CONVERSATION,
                        placeholder="msg-2",
                        endpoint=endpoint,
                        adapter=ADAPTER,
                    )

                    # Second delivery is admitted before the first turn pauses/completes.
                    _admit_mail(mail, adapter, "msg-2", "Follow-up question")

                    h.runner.default_script = [
                        Final(
                            text="",
                            status=SessionStatus.AWAITING_APPROVAL,
                            approval_summary="Approve synthetic action",
                            approval_route="appr",
                            approval_gate_kind="permission",
                            approval_granted_tool="synthetic_tool",
                            approval_granted_arguments={},
                        )
                    ]
                    await h.kernel.process_event(ev1)

                    assert len(approvals.order) == 1
                    approval_id = approvals.order[0]
                    saved_approval = approvals.created[approval_id]
                    assert saved_approval.reply_placeholder == "msg-1"

                    # Approval card landed on msg-1 (not 503, not msg-2).
                    assert len(mail.replies_to("msg-1")) == 1
                    assert "Approve synthetic action" in mail.replies_to("msg-1")[0]
                    assert mail.replies_to("msg-2") == []

                    # Resolve the approval and reopen msg-1 just as MailAdapter does on answer.
                    adapter.state.reopen_reply(CONVERSATION, "msg-1")
                    approvals.settled[approval_id] = SettledApproval(
                        id=approval_id,
                        status="approved",
                        resolved_by=APPROVER,
                        resolution_note=None,
                    )
                    resumed = qevent(
                        event_id=f"approval-{approval_id}-resolved",
                        kind="email",
                        channel=INBOX,
                        thread=CONVERSATION,
                        placeholder=saved_approval.reply_placeholder,
                        endpoint=endpoint,
                        adapter=ADAPTER,
                        text="Approved.",
                    )
                    h.runner.default_script = [
                        Final(text="Resumed reply one", status=SessionStatus.DONE)
                    ]
                    await h.kernel.process_event(resumed)

                    h.runner.default_script = [Final(text="Reply two", status=SessionStatus.DONE)]
                    await h.kernel.process_event(ev2)

                    assert len(mail.replies_to("msg-1")) == 2
                    assert "Approve synthetic action" in mail.replies_to("msg-1")[0]
                    assert mail.replies_to("msg-1")[1].startswith("Resumed reply one")
                    assert len(mail.replies_to("msg-2")) == 1
                    assert mail.replies_to("msg-2")[0].startswith("Reply two")
                    assert len(h.runner.event_bodies) == 3
                    assert len(h.fake_k8s.claims) == 1
                    assert len(h.fake_k8s.sandboxes) == 1
                    assert next(iter(h.fake_k8s.claims))
                    t1 = routing._thread_key_for(ev1)
                    assert isinstance(t1, str) and t1
                    assert t1 == routing._thread_key_for(resumed) == routing._thread_key_for(ev2)
            finally:
                await sink.aclose()

    asyncio.run(go())


def test_publication_approval_card_outbox_carries_email_reply_handle(
    make_harness: Any, migrated_database_url: str, tmp_path: Path,  # noqa: F811
) -> None:
    """Outbox publication approval card carries A's reply_ref and never falls back to B."""

    async def go() -> None:
        with _mail_egress(tmp_path) as (mail, adapter, endpoint):
            _admit_mail(mail, adapter, "msg-a", "Publish A")
            _admit_mail(mail, adapter, "msg-b", "Unrelated B")
            # A's handle is gone while B's is the only live ref on the conversation.
            adapter.state.finish_reply(CONVERSATION, "msg-a")
            assert adapter.state.live_reply_refs(CONVERSATION) == ["msg-b"]

            sink = build_reply_sink(WorkerConfig(adapter_credentials={ADAPTER: SECRET}))
            engine = create_async_engine(migrated_database_url, poolclass=NullPool)
            seeded = await _seed(
                engine,
                _StoredPublication(
                    conversation_id=CONVERSATION,
                    workspace_conversation_id=CONVERSATION,
                    dedupe_key=f"pub-{uuid.uuid4().hex}",
                    author=ALLOWED_SENDER,
                    summary="Publish A's changes?",
                    repo_full_name="acme-corp/acme-bot",
                    base_sha="a" * 40,
                    reply_kind="email",
                    reply_channel=INBOX,
                    reply_placeholder="msg-a",
                    reply_endpoint=endpoint,
                    reply_adapter=ADAPTER,
                    reply_identity=None,
                    route="publication",
                    card_channel=INBOX,
                ),
            )
            try:
                async with make_harness(sink=sink) as h:
                    inert = object()
                    reconciler = PublicationReconciler(
                        store=PostgresPublicationStore(
                            engine, schema="curie", lease_owner="card-target-worker"
                        ),
                        credentials=inert,  # type: ignore[arg-type]
                        cluster=inert,  # type: ignore[arg-type]
                        code_host=inert,  # type: ignore[arg-type]
                        replies=sink,
                        lineage=inert,  # type: ignore[arg-type]
                        job_settings=inert,  # type: ignore[arg-type]
                        card_store=h.card_store,
                        transcript=inert,  # type: ignore[arg-type]
                    )
                    with pytest.raises(RejectedAdapterResponseError):
                        await reconciler.deliver_pending_card()
                    assert mail.replies_to("msg-b") == []
            finally:
                await _unseed(engine, seeded)
                await engine.dispose()
                await sink.aclose()

    asyncio.run(go())
