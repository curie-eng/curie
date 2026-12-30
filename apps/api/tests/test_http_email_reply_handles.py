"""HTTP email ingress preserves each delivery's reply_ref on its queued turn."""

from __future__ import annotations

import json
import uuid
from typing import Any

import redis
from aci_protocol import QueuedTurn
from fastapi.testclient import TestClient

from apps.api.tests import test_http_email_receivers as email_receivers
from apps.api.tests.test_http_invocation_membership import synthetic_provider as synthetic_provider


def _email_body(*, reply_ref: str, text: str) -> bytes:
    return json.dumps(
        {
            "kind": "email",
            "address": email_receivers.INBOX,
            "delivery_id": f"<synthetic-{uuid.uuid4().hex}@example.com>",
            "conversation_id": "synthetic-shared-thread@example.com",
            "author": email_receivers.AUTHOR,
            "text": text,
            "reply_ref": reply_ref,
            "attachments": [],
        },
        separators=(",", ":"),
    ).encode()


def test_two_http_email_deliveries_on_one_conversation_keep_their_own_reply_handles(
    clean_db: None,
    valkey: redis.Redis,
    runs_stream: str,
    synthetic_provider: Any,
) -> None:
    """Each HTTP email delivery keeps its own reply_ref on the shared conversation."""
    scope = email_receivers._email_scope(synthetic_provider.url)
    try:
        with email_receivers._client(synthetic_provider, scope) as client:
            assert isinstance(client, TestClient)
            token = email_receivers._email_credential(client, scope)

            first_body = _email_body(reply_ref="msg-1@example.com", text="First turn")
            second_body = _email_body(reply_ref="msg-2@example.com", text="Second turn")

            first = email_receivers._post(
                client, token, first_body, email_receivers._proof(scope, first_body),
            )
            second = email_receivers._post(
                client, token, second_body, email_receivers._proof(scope, second_body),
            )
            assert first.status_code == 200, first.text
            assert second.status_code == 200, second.text

            entries = valkey.xrange(runs_stream)
            assert len(entries) == 2
            first_turn = QueuedTurn.model_validate_json(entries[0][1]["payload"])
            second_turn = QueuedTurn.model_validate_json(entries[1][1]["payload"])

            assert first_turn.conversation_id == second_turn.conversation_id
            assert first_turn.reply_handle is not None
            assert second_turn.reply_handle is not None
            assert first_turn.reply_handle.placeholder == "msg-1@example.com"
            assert second_turn.reply_handle.placeholder == "msg-2@example.com"
    finally:
        email_receivers._cleanup(valkey, scope)


def test_http_email_empty_reply_ref_queues_none_placeholder(
    clean_db: None,
    valkey: redis.Redis,
    runs_stream: str,
    synthetic_provider: Any,
) -> None:
    """An empty email reply_ref still queues placeholder None."""
    scope = email_receivers._email_scope(synthetic_provider.url)
    try:
        with email_receivers._client(synthetic_provider, scope) as client:
            token = email_receivers._email_credential(client, scope)
            body = _email_body(reply_ref="", text="Empty reply ref")
            accepted = email_receivers._post(
                client, token, body, email_receivers._proof(scope, body),
            )
            assert accepted.status_code == 200, accepted.text
            entries = valkey.xrange(runs_stream)
            assert len(entries) == 1
            turn = QueuedTurn.model_validate_json(entries[0][1]["payload"])
            assert turn.reply_handle is not None
            assert turn.reply_handle.placeholder is None
    finally:
        email_receivers._cleanup(valkey, scope)
