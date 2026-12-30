"""Egress: the neutral reply wire, and one threaded AgentMail reply per completion.

Three groups. The ported spike cases are the regression floor. The reply-target
cases pin that the reply goes to `target.reply_ref` and never to whatever message
the conversation record happens to hold, which is the race a second message in a
thread produces. The delivery-failure cases pin that a provider failure becomes
an egress failure the platform can retry, rather than a 200 that destroys the
worker's durable completion record and loses the email.
"""

from __future__ import annotations

import logging
import threading
import time
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from typing import Any

import pytest
from _support import (
    EGRESS_SECRET,
    INBOX,
    IngressState,
    MailState,
    adapter_env,
    completed,
    free_port,
    post_event,
    progress_post,
    progress_update,
    refused_agentmail_connection,
    refused_agentmail_reply,
    reply_post,
    seed_historical_reply,
    spawn_adapter,
    stop,
    target,
    turn_status,
    update,
    wait_for_healthz,
    wait_until,
)
from curie_channel_gateway.mail.adapter import EMPTY_REPLY_TEXT, EVENT_MARKER, MailAdapter
from curie_channel_gateway.mail.agentmail import AgentMailClient
from curie_channel_gateway.mail.config import MailAdapterConfig


def seed(mail: MailState, adapter: MailAdapter, message_id: str = "msg-1", **kwargs: Any) -> None:
    """One turn accepted before upgrade, seeded through the real SQLite store."""
    seed_historical_reply(
        mail, adapter.state, message_id, kwargs.pop("thread_id", "thr-1"), **kwargs
    )


@contextmanager
def restarted_adapter(
    adapter: MailAdapter,
    serve_egress: Callable[[MailAdapter], str],
    config: MailAdapterConfig,
) -> Iterator[tuple[MailAdapter, str]]:
    """Reopen the same durable state the way a replacement pod does."""
    adapter.shutdown.set()
    adapter.close()
    replacement = MailAdapter(config)
    try:
        yield replacement, serve_egress(replacement) + "/"
    finally:
        replacement.shutdown.set()
        replacement.close()


# --- ported: the platform is authenticated before any side effect -------------


def test_a_pause_update_with_a_pending_approval_id_is_accepted(
    mail: MailState, adapter: MailAdapter, egress_url: str
) -> None:
    """The mail handler accepts the structured id and still records the notice."""
    seed(mail, adapter)
    body = update("Awaiting approval (appr-1): Ship the patch\n")
    body["pending_approval_id"] = "appr-1"
    assert post_event(egress_url, body)[0] == 200


@pytest.mark.parametrize("secret", [None, "", "wrong-secret"])
def test_egress_rejects_a_bad_or_missing_secret_before_any_side_effect(
    mail: MailState, adapter: MailAdapter, egress_url: str, secret: str | None
) -> None:
    """Anyone who can reach the Service could otherwise forge a completion.

    The refused `reply.update` must not have landed either, which is asserted
    through the wire rather than off a field: a later real completion falls back
    to the empty-reply text instead of echoing the rejected update.
    """
    seed(mail, adapter)

    assert post_event(egress_url, update("streamed reply"), secret=secret)[0] == 401
    assert post_event(egress_url, completed("ev-1"), secret=secret)[0] == 401
    assert mail.replies == []

    post_event(egress_url, completed("ev-1"))

    ((_in_reply_to, text),) = mail.replies
    assert "streamed reply" not in text


def test_egress_rejection_log_names_only_the_outcome(
    mail: MailState,
    adapter: MailAdapter,
    egress_url: str,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Credential material and even its transport name stay out of retained logs."""
    seed(mail, adapter)

    with caplog.at_level(logging.WARNING, logger="curie_channel_gateway.mail.egress"):
        assert post_event(egress_url, completed("ev-1"), secret="attacker-value")[0] == 401

    assert [record.getMessage() for record in caplog.records] == [
        "request refused: invalid adapter credential"
    ]


def test_egress_accepts_the_configured_secret_and_acks_without_a_ref(
    mail: MailState, adapter: MailAdapter, egress_url: str
) -> None:
    seed(mail, adapter)

    status, body = post_event(egress_url, completed("ev-1"), secret=EGRESS_SECRET)

    assert status == 200
    assert body.get("ref") is None  # email mints no editable handle
    assert len(mail.replies) == 1


def test_reply_text_is_the_latest_update_and_carries_the_event_marker(
    mail: MailState, adapter: MailAdapter, egress_url: str
) -> None:
    seed(mail, adapter)

    post_event(egress_url, update("partial"))
    post_event(egress_url, update("the full answer"))
    post_event(egress_url, completed("ev-42"))

    ((in_reply_to, text),) = mail.replies
    assert in_reply_to == "msg-1"
    assert text.startswith("the full answer")
    assert "partial\n" not in text
    assert f"{EVENT_MARKER} ev-42" in text


def test_wire_13_replace_and_audience_are_refused_before_recording_or_provider_send(
    mail: MailState, adapter: MailAdapter, egress_url: str
) -> None:
    seed(mail, adapter)
    assert adapter.record_text_at("thr-1", "msg-1", "existing answer")[0] == 200
    before = adapter.state.reply_text("thr-1", "msg-1")
    replace = update("replacement body")
    replace.update(
        version="1.3",
        text=None,
        message={"version": "1.0", "text": "replacement body", "header": "Replacement heading"},
        message_mode="replace",
    )
    audience = reply_post("only you can see this")
    audience.update(version="1.3", audience_user="U0EXAMPLE1")

    replace_status, replace_body = post_event(egress_url, replace)
    audience_status, audience_body = post_event(egress_url, audience)

    assert replace_status == 422
    assert replace_body == {"detail": "reply wire 1.3 replace edit is not supported"}
    assert audience_status == 422
    assert audience_body == {"detail": "reply wire 1.3 audience post is not supported"}
    assert adapter.state.reply_text("thr-1", "msg-1") == before
    assert mail.replies == []
    assert mail.thread_calls == 0
    assert mail.list_calls == 0


def test_verbatim_reply_update_is_refused_before_recording_or_provider_send(
    mail: MailState, adapter: MailAdapter, egress_url: str
) -> None:
    seed(mail, adapter)
    assert adapter.record_text_at("thr-1", "msg-1", "existing answer")[0] == 200
    before = adapter.state.reply_text("thr-1", "msg-1")
    event = update("approved exact text")
    event.update(
        version="1.2",
        text_mode="verbatim",
        delivery_id="01234567-89ab-cdef-0123-456789abcdef",
    )

    status, body = post_event(egress_url, event)

    assert status == 422
    assert body == {"detail": "reply wire 1.2 verbatim is not supported"}
    assert adapter.state.reply_text("thr-1", "msg-1") == before
    assert mail.replies == []
    assert mail.thread_calls == 0
    assert mail.list_calls == 0


def test_turn_status_is_ignored(mail: MailState, adapter: MailAdapter, egress_url: str) -> None:
    seed(mail, adapter)

    status, _ = post_event(egress_url, turn_status())

    assert status == 200
    assert mail.replies == []


def test_a_repeated_event_id_produces_exactly_one_email(
    mail: MailState, adapter: MailAdapter, egress_url: str
) -> None:
    """Completion delivery is at-least-once, so the fast path dedupes on event_id."""
    seed(mail, adapter)
    post_event(egress_url, update("answer one", reply_ref="msg-1"))

    post_event(egress_url, completed("ev-1"))
    post_event(egress_url, completed("ev-1"))

    assert len(mail.replies) == 1


def test_a_restart_does_not_double_send_a_terminal_event(
    mail: MailState,
    adapter: MailAdapter,
    egress_url: str,
    serve_egress: Callable[[MailAdapter], str],
) -> None:
    """A replacement reopens the terminal event and does not send it again."""
    seed(mail, adapter)
    post_event(egress_url, update("answer one"))
    post_event(egress_url, completed("ev-1"))
    assert len(mail.replies) == 1

    with restarted_adapter(adapter, serve_egress, adapter.config) as (
        _replacement,
        replacement_url,
    ):
        assert post_event(replacement_url, completed("ev-1"))[0] == 200

    assert len(mail.replies) == 1


def test_after_a_restart_an_unmarked_event_id_still_sends(
    mail: MailState,
    adapter: MailAdapter,
    egress_url: str,
    serve_egress: Callable[[MailAdapter], str],
) -> None:
    seed(mail, adapter)
    post_event(egress_url, update("answer one"))
    post_event(egress_url, completed("ev-1"))

    with restarted_adapter(adapter, serve_egress, adapter.config) as (
        _replacement,
        replacement_url,
    ):
        post_event(replacement_url, completed("ev-2"))

    assert len(mail.replies) == 2
    assert f"{EVENT_MARKER} ev-2" in mail.replies[1][1]


# --- ported: ADAPTER_INGRESS_ENABLED gates the poller, never the server -------
#
# Driven through the real `python -m curie_mail_adapter` entry point, because the
# flag's whole job is to decide what the process starts.


def test_ingress_disabled_serves_egress_and_never_polls(
    mail: MailState, ingress: IngressState
) -> None:
    port = free_port()
    proc = spawn_adapter(
        adapter_env(
            agentmail_base_url=mail.base_url,
            api_url=ingress.url,
            port=port,
            ingress_enabled="false",
        )
    )
    try:
        wait_for_healthz(port, proc)
        mail.add_inbound("msg-9", "thr-9")
        time.sleep(0.5)  # ten poll intervals

        status, _ = post_event(f"http://127.0.0.1:{port}/", turn_status())

        assert status == 200
        assert mail.list_calls == 0
        assert ingress.attempts == 0
    finally:
        stop(proc)


def test_ingress_enabled_polls_and_rejects_unverifiable_new_mail(
    mail: MailState, ingress: IngressState
) -> None:
    port = free_port()
    proc = spawn_adapter(
        adapter_env(agentmail_base_url=mail.base_url, api_url=ingress.url, port=port)
    )
    try:
        wait_for_healthz(port, proc)
        assert wait_until(lambda: mail.list_calls > 0), "the poller never primed"

        # Our own outbound reply carries the `sent` label and must never be ingested.
        mail.add_inbound("msg-sent", "thr-live", sender=INBOX, labels=["sent"])
        mail.add_inbound("msg-live", "thr-live")

        assert wait_until(lambda: mail.list_calls >= 3), "the poller never revisited new mail"
        time.sleep(0.3)  # a second pass must not re-post it

        assert ingress.delivery_ids() == []
        assert mail.body_calls == {}
    finally:
        stop(proc)


# --- the reply target is the event's reply_ref, never the conversation record --


def test_interleaved_turns_each_reply_to_their_own_message(
    mail: MailState, ingress: IngressState, adapter: MailAdapter, egress_url: str
) -> None:
    """Two messages land in one thread before either turn completes.

    Reading the target off the conversation record instead of the event sends both
    answers to msg-2, because the record is overwritten by every inbound message.
    Every other egress case uses one message per thread, so this is the only test
    that can see that mutation.
    """
    seed_historical_reply(mail, adapter.state, "msg-1", "thr-1", subject="First", text="one")
    seed_historical_reply(
        mail, adapter.state, "msg-2", "thr-1", subject="Follow up", text="and this?"
    )
    assert adapter.state.live_reply_refs("thr-1") == ["msg-1", "msg-2"]

    post_event(egress_url, update("answer one"))
    post_event(egress_url, completed("ev-1", conversation_id="thr-1", reply_ref="msg-1"))
    post_event(egress_url, update("answer two", reply_ref="msg-2"))
    post_event(egress_url, completed("ev-2", conversation_id="thr-1", reply_ref="msg-2"))

    assert [mid for mid, _text in mail.replies] == ["msg-1", "msg-2"]
    assert mail.replies[1][1].startswith("answer two")

    # The late duplicate of turn one must not re-send turn one's stale text.
    post_event(egress_url, completed("ev-1", conversation_id="thr-1", reply_ref="msg-1"))

    assert len(mail.replies) == 2


def test_a_late_update_for_a_finished_ref_never_moves_to_the_next_live_turn(
    mail: MailState, ingress: IngressState, adapter: MailAdapter, egress_url: str
) -> None:
    """An explicit stale ref is not permission to guess the sole live sibling.

    This is the ordinary at-least-once race: turn one has already completed,
    turn two is now the only live row in the same conversation, and a delayed
    update for turn one arrives. Remapping it to the sole live ref would put the
    first answer in the second correspondent-facing email.
    """
    seed_historical_reply(mail, adapter.state, "msg-1", "thr-1", subject="First", text="one")
    post_event(egress_url, update("answer one", reply_ref="msg-1"))
    assert post_event(egress_url, completed("ev-1", reply_ref="msg-1"))[0] == 200

    seed_historical_reply(mail, adapter.state, "msg-2", "thr-1", subject="Follow up", text="two")
    assert adapter.state.live_reply_refs("thr-1") == ["msg-2"]

    status, _ = post_event(
        egress_url,
        update("late answer for the first turn", conversation_id="thr-1", reply_ref="msg-1"),
    )

    assert status == 503
    assert post_event(egress_url, completed("ev-2", reply_ref="msg-2"))[0] == 200
    assert [message_id for message_id, _text in mail.replies] == ["msg-1", "msg-2"]
    assert "late answer for the first turn" not in mail.replies[1][1]


def test_a_second_message_does_not_erase_an_answer_already_emitted(
    mail: MailState, ingress: IngressState, adapter: MailAdapter, egress_url: str
) -> None:
    """The interleaving above admits both messages before either turn speaks.

    Reverse that order, which is the ordinary case (a correspondent replies again
    while the agent is still working), and `handle_inbound` resetting the shared
    record to {"text": None} throws away turn one's finished answer. Turn one
    then sends the empty fallback, and the real answer is never delivered: the
    worker saw a 200. Only the record's TEXT is at stake here; the reply target
    still comes off the event.
    """
    seed_historical_reply(mail, adapter.state, "msg-1", "thr-1", subject="First", text="one")
    post_event(egress_url, update("answer one", reply_ref="msg-1"))

    seed_historical_reply(
        mail, adapter.state, "msg-2", "thr-1", subject="Follow up", text="and this?"
    )
    assert adapter.state.live_reply_refs("thr-1") == ["msg-1", "msg-2"]

    post_event(egress_url, completed("ev-1", conversation_id="thr-1", reply_ref="msg-1"))

    ((in_reply_to, text),) = mail.replies
    assert in_reply_to == "msg-1"
    assert text.startswith("answer one")


def test_a_completion_with_a_null_reply_ref_sends_nothing(
    mail: MailState, adapter: MailAdapter, egress_url: str
) -> None:
    """There is no fallback to a stored message id, because that fallback is the bug."""
    seed(mail, adapter)
    post_event(egress_url, update("answer one", reply_ref="msg-1"))

    status, _ = post_event(egress_url, completed("ev-1", reply_ref=None))

    assert status == 200
    assert mail.replies == []


def test_a_null_ref_reply_post_is_503_when_two_live_replies_are_ambiguous(
    mail: MailState, ingress: IngressState, adapter: MailAdapter, egress_url: str
) -> None:
    """A platform-owned post may attach implicitly only to one live reply ref."""
    seed_historical_reply(mail, adapter.state, "msg-1", "thr-1", subject="First", text="one")
    seed_historical_reply(mail, adapter.state, "msg-2", "thr-1", subject="Second", text="two")
    assert adapter.state.live_reply_refs("thr-1") == ["msg-1", "msg-2"]

    status, _ = post_event(egress_url, reply_post("must not cross turns"))

    assert status == 503
    assert mail.replies == []
    post_event(egress_url, update("first answer", reply_ref="msg-1"))
    assert post_event(egress_url, completed("ev-1", reply_ref="msg-1"))[0] == 200
    assert "must not cross turns" not in mail.replies[0][1]


def test_a_completion_for_an_unknown_conversation_is_a_retryable_failure(
    mail: MailState, adapter: MailAdapter, egress_url: str
) -> None:
    """Nothing is sent, and the platform is told so rather than thanked for it.

    `reply_ref` names a real, sendable message here, so only the record gate can
    be what stops the send: the inbound checks keep their transitive reach into
    egress. What must NOT happen is the 200. The worker clears its durable
    completion record on any 2xx (`kernel.py` clear_completion), so a 200 that
    sent no email is a permanent loss with no retry and no dead letter, and the
    adapter cannot tell a forged conversation_id from one a restart erased. 502
    is the code this suite already uses for a send that did not happen: the
    platform retries it and eventually dead-letters it, which is visible.
    """
    seed(mail, adapter)

    status, _ = post_event(
        egress_url, completed("ev-forged", conversation_id="thr-unknown", reply_ref="msg-1")
    )

    assert status == 502
    assert mail.replies == []


def test_a_completion_for_an_unadmitted_ref_in_a_known_conversation_sends_nothing(
    mail: MailState, adapter: MailAdapter, egress_url: str
) -> None:
    """Conversation admission cannot authorize a guessed sibling reply ref."""
    seed(mail, adapter)

    status, _ = post_event(
        egress_url,
        completed("ev-forged-ref", conversation_id="thr-1", reply_ref="msg-forged"),
    )

    assert status == 502
    assert mail.replies == []


def test_a_reply_update_for_an_unadmitted_ref_is_retryable(
    mail: MailState, adapter: MailAdapter, egress_url: str
) -> None:
    """A missing durable owner is an ordering failure, never a terminal ack."""
    seed(mail, adapter)

    status, _ = post_event(
        egress_url,
        update("must remain retryable", conversation_id="thr-1", reply_ref="msg-missing"),
    )

    assert status == 503
    assert mail.replies == []


@pytest.mark.parametrize("text", ["", None])
def test_an_empty_typed_reply_update_remains_an_acknowledged_noop(
    mail: MailState,
    adapter: MailAdapter,
    egress_url: str,
    text: str | None,
) -> None:
    """A valid update with no representable email text has nothing to retry."""
    seed(mail, adapter)
    payload = {**update("", reply_ref="msg-1"), "text": text}

    status, _ = post_event(egress_url, payload)

    assert status == 200
    assert mail.replies == []


def test_a_restart_preserves_admitted_reply_text(
    mail: MailState,
    adapter: MailAdapter,
    egress_url: str,
    serve_egress: Callable[[MailAdapter], str],
) -> None:
    """A replacement recovers admitted reply text instead of erasing the turn."""
    seed(mail, adapter)
    post_event(egress_url, update("the answer"))

    with restarted_adapter(adapter, serve_egress, adapter.config) as (
        _replacement,
        replacement_url,
    ):
        status, _ = post_event(replacement_url, completed("ev-1"))

    assert status == 200
    assert len(mail.replies) == 1
    assert mail.replies[0][1].startswith("the answer")


def test_a_delivered_reply_is_acked_after_a_restart(
    mail: MailState,
    adapter: MailAdapter,
    egress_url: str,
    serve_egress: Callable[[MailAdapter], str],
) -> None:
    """A replacement reopens the durable success and acks without another send."""
    seed(mail, adapter)
    post_event(egress_url, update("the answer"))
    assert post_event(egress_url, completed("ev-1"))[0] == 200
    assert len(mail.replies) == 1
    assert f"{EVENT_MARKER} ev-1" in mail.replies[0][1]

    with restarted_adapter(adapter, serve_egress, adapter.config) as (
        _replacement,
        replacement_url,
    ):
        status, _ = post_event(replacement_url, completed("ev-1"))

    assert status == 200
    assert len(mail.replies) == 1


def test_a_later_turn_does_not_email_the_previous_turns_answer_again(
    mail: MailState, ingress: IngressState, adapter: MailAdapter, egress_url: str
) -> None:
    """Preserving the reply text across an inbound message must not preserve it forever.

    The case above is why the record is no longer reset on inbound: turn one's
    answer has to survive a second message arriving. But nothing clears the text
    once turn one has actually been emailed, so the record still holds "answer
    one" when turn two starts. A turn that emits only a `reply.post`, an approval
    card being the ordinary one, appends to it, and the correspondent is emailed
    turn one's answer a second time above the card. Only a second turn driven
    through `reply.post` to completion can see it; every other case here either
    ends at turn one or overwrites the text with a `reply.update`.
    """
    seed_historical_reply(mail, adapter.state, "msg-1", "thr-1", subject="First", text="one")
    post_event(egress_url, update("answer one"))
    post_event(egress_url, completed("ev-1", conversation_id="thr-1", reply_ref="msg-1"))
    assert mail.replies[0][1].startswith("answer one")

    seed_historical_reply(
        mail, adapter.state, "msg-2", "thr-1", subject="Follow up", text="ship it?"
    )
    assert adapter.state.live_reply_refs("thr-1") == ["msg-2"]

    post_event(egress_url, reply_post("Approve this deploy?"))
    post_event(egress_url, completed("ev-2", conversation_id="thr-1", reply_ref="msg-2"))

    assert len(mail.replies) == 2
    in_reply_to, second = mail.replies[1]
    assert in_reply_to == "msg-2"
    assert "Approve this deploy?" in second
    assert "answer one" not in second


# --- a provider failure is an egress failure ----------------------------------


@pytest.mark.parametrize("provider_status", [429, 500, 0])
def test_a_provider_failure_becomes_an_egress_failure(
    mail: MailState, adapter: MailAdapter, egress_url: str, provider_status: int
) -> None:
    """Status 0 is the transport failure; the spike treated all three as success.

    Answering 200 here loses the email permanently AND suppresses every redelivery
    the platform would have made, because a 2xx is the worker's signal to clear the
    durable completion record.
    """
    seed(mail, adapter)
    post_event(egress_url, update("answer one"))
    mail.fail_next_reply = provider_status

    status, _ = post_event(egress_url, completed("ev-1"))

    assert status == 502
    assert mail.replies == []


def test_a_retry_after_a_provider_failure_delivers_exactly_once(
    mail: MailState, adapter: MailAdapter, egress_url: str
) -> None:
    """The fix has to recover the email, not merely report the failure."""
    seed(mail, adapter)
    post_event(egress_url, update("answer one"))
    mail.fail_next_reply = 500
    assert post_event(egress_url, completed("ev-1"))[0] == 502

    status, _ = post_event(egress_url, completed("ev-1"))

    assert status == 200
    assert len(mail.replies) == 1
    assert mail.replies[0][1].startswith("answer one")


def test_a_concurrent_duplicate_gets_a_503_and_does_not_double_send(
    mail: MailState, adapter: MailAdapter, egress_url: str
) -> None:
    """A duplicate whose outcome is unknown must be answered as a failure.

    Answering 200 makes the worker clear the durable completion record
    (`kernel.py` clear_completion, on any 2xx) while the first attempt is still in
    flight, so if that attempt then fails the email is gone with no retry and no
    dead letter. 503 says "not yet, come back", and is distinguishable in the
    worker's log from the 502 that means the provider rejected the send.
    """
    seed(mail, adapter)
    post_event(egress_url, update("answer one"))
    mail.hold_replies()
    results: dict[str, tuple[int, Any]] = {}

    def first() -> None:
        results["first"] = post_event(egress_url, completed("ev-1"))

    sender = threading.Thread(target=first, daemon=True)
    sender.start()
    assert mail.reply_entered.wait(20), "the first send never reached the provider"

    results["second"] = post_event(egress_url, completed("ev-1"))

    mail.release_replies()
    sender.join(20)
    assert results["second"][0] == 503
    assert results["first"][0] == 200
    assert len(mail.replies) == 1


def test_the_503d_duplicate_converges_once_the_first_attempt_settles(
    mail: MailState, adapter: MailAdapter, egress_url: str
) -> None:
    """503 is "come back later", not a permanent refusal, so the retry terminates."""
    seed(mail, adapter)
    post_event(egress_url, update("answer one"))
    mail.hold_replies()
    first_status: list[int] = []
    sender = threading.Thread(
        target=lambda: first_status.append(post_event(egress_url, completed("ev-1"))[0]),
        daemon=True,
    )
    sender.start()
    assert mail.reply_entered.wait(20)
    assert post_event(egress_url, completed("ev-1"))[0] == 503
    mail.release_replies()
    sender.join(20)
    assert first_status == [200]

    status, _ = post_event(egress_url, completed("ev-1"))

    assert status == 200
    assert len(mail.replies) == 1


@pytest.mark.parametrize("thread_status", [500, 0])
def test_an_unreadable_thread_does_not_send_a_duplicate_email(
    mail: MailState,
    adapter: MailAdapter,
    egress_url: str,
    serve_egress: Callable[[MailAdapter], str],
    thread_status: int,
) -> None:
    """The durable half of the dedupe currently fails open, which sends twice.

    `thread_carries` reports "not present" when the thread could not be read at
    all, so once the fast path has been lost to a restart or an eviction, a
    redelivered completion is sent to the correspondent a second time. "Could
    not check" is not "not present": 502 asks the platform to come back, which
    is the only answer that neither duplicates nor loses, and the retry then
    finds the marker and settles.
    """
    seed(mail, adapter)
    post_event(egress_url, update("answer one"))
    mail.accept_then_drop_next_reply = True
    assert post_event(egress_url, completed("ev-1"))[0] == 502
    assert len(mail.replies) == 1

    with restarted_adapter(adapter, serve_egress, adapter.config) as (
        _replacement,
        replacement_url,
    ):
        mail.fail_next_thread = thread_status

        status, _ = post_event(replacement_url, completed("ev-1"))

        assert status == 502
        assert len(mail.replies) == 1

        assert post_event(replacement_url, completed("ev-1"))[0] == 200
    assert len(mail.replies) == 1


@pytest.mark.parametrize("refusal_stage", ["thread", "reply"])
def test_refused_provider_connection_has_a_distinct_egress_status(
    mail: MailState,
    adapter: MailAdapter,
    egress_url: str,
    serve_egress: Callable[[MailAdapter], str],
    refusal_stage: str,
) -> None:
    # Observed in #2824 and #2731: a denied provider socket dial raises ECONNREFUSED.
    seed(mail, adapter)
    post_event(egress_url, update("answer one"))
    provider = (
        refused_agentmail_connection() if refusal_stage == "thread" else refused_agentmail_reply()
    )
    with provider as provider_url:
        with restarted_adapter(
            adapter,
            serve_egress,
            adapter.config.model_copy(update={"agentmail_base_url": provider_url}),
        ) as (_, replacement_url):
            status, body = post_event(replacement_url, completed("ev-1"))

    assert status == 424
    assert body == {"detail": "provider egress refused"}
    assert mail.replies == []


def test_a_403_from_the_provider_is_a_delivery_failure(
    mail: MailState, adapter: MailAdapter, egress_url: str
) -> None:
    seed(mail, adapter)
    post_event(egress_url, update("answer one"))
    mail.fail_next_reply = 403

    status, _ = post_event(egress_url, completed("ev-1"))

    assert status == 502
    assert mail.replies == []


class _RaiseOnceClient(AgentMailClient):
    """The real client, with an unexpected exception injected into the first reply.

    A deliberate, narrow carve-out to this package's mocking rule: it is a real
    subclass of the client that wraps the EXTERNAL provider, the same seam the fake
    HTTP servers occupy, and nothing inside `curie_channel_gateway.mail` is patched. The
    fault has to be injected here because the behavior under test is the handling
    of an UNEXPECTED exception, and anything provokable through the provider's HTTP
    boundary is by definition an expected one the client turns into a failure
    result. It is the only such double in the suite and it is not a precedent.
    """

    def __init__(self, config: MailAdapterConfig) -> None:
        super().__init__(config)
        self.calls = 0

    def reply(self, message_id: str, text: str, *, reply_all: bool = False) -> tuple[int, Any]:
        self.calls += 1
        if self.calls == 1:
            raise RuntimeError("injected")
        return super().reply(message_id, text)


def test_an_unexpected_exception_does_not_poison_the_event_id(
    mail: MailState,
    make_config: Callable[..., MailAdapterConfig],
    serve_egress: Callable[[MailAdapter], str],
) -> None:
    """This is the mutation proof for the `try/finally` around the send.

    The durable lease is released in `finally`. Delete that cleanup and the
    raised exception leaves the event busy until its lease expires: the immediate
    redelivery below sends nothing and answers 503, so both assertions below fail.
    Cases 4 to 6 cannot see that mutation because transport failures come back
    from the client as ordinary failure results rather than raised exceptions.
    """
    config = make_config()
    adapter = MailAdapter(config, client=_RaiseOnceClient(config))
    url = serve_egress(adapter) + "/"
    seed_historical_reply(mail, adapter.state, "msg-1", "thr-1")
    post_event(url, update("answer one"))

    assert post_event(url, completed("ev-1"))[0] == 500

    status, _ = post_event(url, completed("ev-1"))

    assert status == 200
    assert len(mail.replies) == 1


def test_deleted_provider_thread_is_terminal_once_across_restart(
    mail: MailState,
    adapter: MailAdapter,
    egress_url: str,
    serve_egress: Callable[[MailAdapter], str],
    caplog: pytest.LogCaptureFixture,
) -> None:
    # AgentMail Get Thread documents 404 NotFoundError:
    # https://docs.agentmail.to/api-reference/inboxes/threads/get
    # Issue #2376 observed this after deleting an admitted thread.
    seed(mail, adapter)
    post_event(egress_url, update("answer one"))
    mail.deleted_threads.add("thr-1")
    with caplog.at_level(logging.WARNING, logger="curie_channel_gateway.mail.adapter"):
        assert post_event(egress_url, completed("ev-deleted"))[0] == 410
        assert post_event(egress_url, completed("ev-deleted"))[0] == 410
        with restarted_adapter(adapter, serve_egress, adapter.config) as (_, replacement_url):
            assert post_event(replacement_url, completed("ev-deleted"))[0] == 410
    assert mail.thread_calls == 1
    assert mail.replies == []
    messages = [
        r.getMessage() for r in caplog.records if "thread deleted at provider" in r.getMessage()
    ]
    assert len(messages) == 1
    assert "thr-1" not in messages[0]
    assert "ev-deleted" not in messages[0]


def test_a_404_without_a_provider_body_is_not_terminal(
    mail: MailState,
    adapter: MailAdapter,
    egress_url: str,
) -> None:
    """An edge 404 is "could not read", not "deleted".

    Get Thread answering 404 with an HTML error page is a gateway, proxy or
    stale route between the adapter and AgentMail -- not the provider saying the
    thread is gone. Classifying it as deletion writes a permanent receipt and no
    later attempt ever consults the provider again, so one transient edge answer
    silently destroys the reply on an otherwise healthy release.

    The mutation this pins: drop the body check in `thread_carries` and the
    first completion below answers 410, the receipt is written, `thread_calls`
    stops at 1, and the recovery never sends.
    """
    seed(mail, adapter)
    post_event(egress_url, update("answer one"))
    mail.fail_next_thread = 404
    mail.injected_raw_body = "<html><head><title>404 Not Found</title></head></html>"

    assert post_event(egress_url, completed("ev-1"))[0] == 502
    assert mail.replies == []

    # No tombstone was written, so the retry asks the provider again and the
    # completion still settles normally.
    mail.injected_raw_body = None
    assert post_event(egress_url, completed("ev-1"))[0] == 200
    assert mail.thread_calls == 2
    assert len(mail.replies) == 1


def test_deleted_unadmitted_thread_does_not_create_a_terminal_receipt(
    mail: MailState,
    adapter: MailAdapter,
    egress_url: str,
) -> None:
    seed(mail, adapter)
    mail.deleted_threads.add("thr-unknown")
    event = completed("ev-forged", conversation_id="thr-unknown", reply_ref="msg-1")
    assert post_event(egress_url, event)[0] == 502
    assert post_event(egress_url, event)[0] == 502
    assert mail.thread_calls == 2
    assert mail.replies == []


def test_version_one_state_migrates_without_losing_admitted_or_delivered_replies(
    mail: MailState,
    adapter: MailAdapter,
    egress_url: str,
    serve_egress: Callable[[MailAdapter], str],
) -> None:
    import sqlite3

    seed(mail, adapter)
    assert post_event(egress_url, completed("ev-done"))[0] == 200
    seed(mail, adapter, "msg-2", thread_id="thr-2")
    adapter.close()
    # Reconstruct the released v1 database shape, preserving real admitted rows.
    with sqlite3.connect(adapter.config.state_path) as connection:
        connection.execute("ALTER TABLE completion_events DROP COLUMN deleted")
        connection.execute("ALTER TABLE completion_events DROP COLUMN send_attempted_at")
        connection.execute("DROP TABLE approval_refs")
        connection.execute("DELETE FROM metadata WHERE key='provider'")
        connection.execute("PRAGMA user_version=1")
    replacement = MailAdapter(adapter.config)
    try:
        url = serve_egress(replacement) + "/"
        assert post_event(url, completed("ev-done"))[0] == 200
        mail.deleted_threads.add("thr-2")
        event = completed("ev-deleted", conversation_id="thr-2", reply_ref="msg-2")
        assert post_event(url, event)[0] == 410
        assert post_event(url, event)[0] == 410
        assert len(mail.replies) == 1
    finally:
        replacement.close()


# --- a dropped turn with nothing to say sends nothing (ADR-0168 decision 6) ---


def test_a_dropped_completion_with_no_text_sends_no_email(
    mail: MailState, adapter: MailAdapter, egress_url: str
) -> None:
    """Mailing the empty-reply notice would be a new message to the sender.

    When the sender is another of the installation's inboxes, that notice is the
    next turn of the exchange the worker's sibling limit just ended.
    """
    seed(mail, adapter)

    for _ in range(2):
        status, _ = post_event(egress_url, completed("ev-drop", outcome="dropped"))
        assert status == 200

    assert mail.replies == []


def test_a_dropped_completion_that_said_something_still_sends_it(
    mail: MailState, adapter: MailAdapter, egress_url: str
) -> None:
    seed(mail, adapter)
    post_event(egress_url, update("This agent is paused by an operator."))

    status, _ = post_event(egress_url, completed("ev-paused", outcome="dropped"))

    assert status == 200
    ((_in_reply_to, text),) = mail.replies
    assert text.startswith("This agent is paused by an operator.")


def test_a_delivered_completion_with_no_text_still_sends_the_empty_reply_notice(
    mail: MailState, adapter: MailAdapter, egress_url: str
) -> None:
    seed(mail, adapter)

    status, _ = post_event(egress_url, completed("ev-empty"))

    assert status == 200
    ((_in_reply_to, text),) = mail.replies
    assert text.startswith(EMPTY_REPLY_TEXT)


# --- deliberate progress (reply wire 1.1, ADR-0130) is silent -----------------


def test_a_progress_post_never_joins_the_buffered_reply(
    mail: MailState, adapter: MailAdapter, egress_url: str
) -> None:
    """@spec ADR-0130 d5: progress never becomes a second answer.

    An approval card's text is appended to the email; a progress post's text
    would put a task-status line into the answer the correspondent reads.
    """
    seed(mail, adapter)
    post_event(egress_url, update("the answer", reply_ref="msg-1"))

    status, body = post_event(egress_url, progress_post("Reading the ledger", reply_ref="msg-1"))
    post_event(egress_url, progress_post("Found it", reply_ref="msg-1", kind="milestone"))
    post_event(egress_url, completed("ev-1"))

    assert status == 200
    assert body == {"ref": None}
    ((_in_reply_to, text),) = mail.replies
    assert text.startswith("the answer")
    assert "Reading the ledger" not in text
    assert "Found it" not in text


def test_a_progress_post_with_no_ref_is_silent_even_when_two_turns_are_live(
    mail: MailState, ingress: IngressState, adapter: MailAdapter, egress_url: str
) -> None:
    """An approval card here is refused 503 as ambiguous; progress owes nothing."""
    seed_historical_reply(mail, adapter.state, "msg-1", "thr-1", subject="First", text="one")
    seed_historical_reply(mail, adapter.state, "msg-2", "thr-1", subject="Second", text="two")
    assert adapter.state.live_reply_refs("thr-1") == ["msg-1", "msg-2"]

    status, _ = post_event(egress_url, progress_post("Reading the ledger"))

    assert status == 200
    assert mail.replies == []


def test_a_progress_body_for_an_unadmitted_conversation_is_silent(
    mail: MailState, adapter: MailAdapter, egress_url: str
) -> None:
    """Silence has no owner to find, so it cannot be a retryable miss either."""
    seed(mail, adapter)

    post_status, _ = post_event(
        egress_url, progress_post("Reading", conversation_id="thr-unknown", reply_ref="msg-x")
    )
    update_status, _ = post_event(
        egress_url, progress_update("Testing", conversation_id="thr-unknown", reply_ref="msg-x")
    )

    assert (post_status, update_status) == (200, 200)
    assert mail.replies == []


def test_a_card_edit_never_replaces_or_clears_the_buffered_reply(
    mail: MailState, adapter: MailAdapter, egress_url: str
) -> None:
    seed(mail, adapter)
    post_event(egress_url, update("the answer", reply_ref="msg-1"))

    status, body = post_event(egress_url, progress_update("Running the suite"))
    post_event(egress_url, progress_update("Done", state="complete", revision=3))
    post_event(egress_url, completed("ev-1"))

    assert status == 200
    assert body == {"ref": None}
    ((_in_reply_to, text),) = mail.replies
    assert text.startswith("the answer")
    assert "Running the suite" not in text


def test_an_approval_status_update_never_replaces_or_clears_the_buffered_reply(
    mail: MailState, adapter: MailAdapter, egress_url: str
) -> None:
    """ADR 0309: a reply wire 1.6 status-only update is acknowledged and is never answer text."""
    seed(mail, adapter)
    post_event(egress_url, update("the answer", reply_ref="msg-1"))

    status, body = post_event(
        egress_url,
        {
            "version": "1.6",
            "event": "reply.update",
            "target": target(),
            "delivery_id": "00000000-0000-4000-8000-000000000061",
            "approval_status": {
                "approval_id": "5f0c2a8e-1d7b-4c3e-9a61-2b7f0d4e8c19",
                "approval_state": "approved",
                "approver_display_name": "Ada Example",
                "sequence": 2,
            },
        },
    )
    post_event(egress_url, completed("ev-1"))

    assert status == 200
    assert body == {"ref": None}
    ((_in_reply_to, text),) = mail.replies
    assert text.startswith("the answer")
    assert "approved" not in text and "Ada Example" not in text
