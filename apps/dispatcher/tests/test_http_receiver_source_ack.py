"""ADR 0297: the Slack card's source acknowledgement control and what a click submits.

The card for a flagged preparation shows the signed revision with an initially
unchecked "Verified against the source document" checkbox. An Approve click
forwards the revision's SHA-256 only while that box is checked; the API compares
it with the revision it snapshotted. These tests drive the actual Bolt listeners
with real Valkey and a synthetic API edge.
"""

from __future__ import annotations

import hashlib
import json
from typing import Any

import httpx
import pytest
import redis
from curie_channel_gateway.slack.approval_actions import (
    APPROVE_NOTE_ACTION_ID,
    SOURCE_ACK_ACTION_ID,
    SOURCE_ACK_BLOCK_ID,
    SOURCE_ACK_LABEL,
    ResolveOutcome,
    checked_source_ack,
    source_ack_value,
)
from curie_channel_gateway.slack.blocks import approval_card
from curie_channel_gateway.slack.config import DispatcherConfig
from slack_bolt.adapter.socket_mode import SocketModeHandler

from .conftest import FakeSocketClient, ScriptedResolver
from .test_approval_note_dialog import (
    APPROVAL_ID,
    CARD_CHANNEL,
    _build,
    _drain,
    _note_click,
    _note_submit,
)
from .test_http_receiver import BASE, HttpRig, api
from .test_http_receiver_answers import _click, _handle, _proof, _resolved
from .test_http_receiver_dispatch import APPROVAL, _selected

REVISION = "doc-rev-7f3a91c2"
DIGEST = hashlib.sha256(REVISION.encode("utf-8")).hexdigest()


def _state(*values: str) -> dict[str, Any]:
    """The ``state.values`` Slack sends with a block action for the ack block."""
    return {
        "values": {
            SOURCE_ACK_BLOCK_ID: {
                SOURCE_ACK_ACTION_ID: {
                    "type": "checkboxes",
                    "selected_options": [{"value": value} for value in values],
                }
            }
        }
    }


def _ack_blocks(blocks: list[dict[str, Any]]) -> list[dict[str, Any]]:
    return [block for block in blocks if block.get("block_id") == SOURCE_ACK_BLOCK_ID]


def test_a_flagged_card_shows_the_revision_and_an_unchecked_control() -> None:
    _, blocks = approval_card(
        approval_id=APPROVAL,
        summary="Post the entry",
        requested_by="U0EXAMPLE",
        source_revision=REVISION,
    )
    texts = [block["text"]["text"] for block in blocks if block.get("type") == "section"]
    assert f"Source revision: {REVISION}" in texts
    (control,) = _ack_blocks(blocks)
    (element,) = control["elements"]
    assert element["type"] == "checkboxes" and element["action_id"] == SOURCE_ACK_ACTION_ID
    assert "initial_options" not in element
    (option,) = element["options"]
    assert option["text"]["text"] == SOURCE_ACK_LABEL
    assert option["value"] == source_ack_value(REVISION) == f"sha256:{DIGEST}"
    assert len(option["value"]) <= 150
    order = [block.get("block_id") or block["type"] for block in blocks]
    assert order.index(SOURCE_ACK_BLOCK_ID) < len(order) - 1, "the control sits above the buttons"


def test_an_unflagged_card_carries_no_source_control() -> None:
    _, blocks = approval_card(
        approval_id=APPROVAL,
        summary="Post the entry",
        requested_by="U0EXAMPLE",
    )
    assert _ack_blocks(blocks) == []
    assert not any("Source revision" in json.dumps(block) for block in blocks)


@pytest.mark.parametrize(
    ("body", "expected"),
    [
        ({}, None),
        ({"state": _state()}, None),
        ({"state": _state(f"sha256:{DIGEST}")}, DIGEST),
        ({"state": _state("sha256:" + "A" * 64)}, None),
        ({"state": _state("sha256:abc")}, None),
        ({"state": _state(DIGEST)}, None),
        ({"state": {"values": {SOURCE_ACK_BLOCK_ID: "checked"}}}, None),
        ({"state": "checked"}, None),
    ],
)
def test_only_a_well_formed_checked_option_acknowledges(
    body: dict[str, Any],
    expected: str | None,
) -> None:
    assert checked_source_ack(body) == expected


def _submitted(config: DispatcherConfig, redis_client: redis.Redis, request: Any) -> Any:
    api()

    async def handler(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json=_resolved())

    rig = HttpRig(handler)
    app, _legacy = _selected(config, redis_client, rig)
    _handle(app, request)
    assert len(rig.requests) == 1
    sent = rig.requests[0]
    assert str(sent.url) == f"{BASE}/approvals/{APPROVAL}/resolve"
    proof = _proof(sent)
    assert proof.body_sha256 == hashlib.sha256(sent.content).hexdigest()
    rig.closed()
    return json.loads(sent.content)


def test_an_unchecked_approve_click_submits_no_acknowledgement(
    config: DispatcherConfig,
    redis_client: redis.Redis,
) -> None:
    request = _click("env-unchecked")
    request.payload["state"] = _state()
    assert _submitted(config, redis_client, request) == {"decision": "approved"}


def test_a_checked_approve_click_submits_the_revision_digest(
    config: DispatcherConfig,
    redis_client: redis.Redis,
) -> None:
    request = _click("env-checked")
    request.payload["state"] = _state(f"sha256:{DIGEST}")
    assert _submitted(config, redis_client, request) == {
        "decision": "approved",
        "source_revision_sha256": DIGEST,
    }


@pytest.mark.parametrize(("checked", "expected"), [(False, None), (True, DIGEST)])
def test_the_note_dialog_carries_the_click_acknowledgement_to_the_submission(
    config: DispatcherConfig,
    redis_client: redis.Redis,
    checked: bool,
    expected: str | None,
) -> None:
    resolver = ScriptedResolver(
        ResolveOutcome(status_code=200, resolved_by="U_MANAGER", decision="approved")
    )
    app, web_client = _build(config, redis_client, resolver)
    handler = SocketModeHandler(app, app_token="xapp-test")
    click = _note_click("env-note-open", action_id=APPROVE_NOTE_ACTION_ID)
    click.payload["state"] = _state(f"sha256:{DIGEST}") if checked else _state()
    handler.handle(FakeSocketClient(), click)
    _drain(app)
    assert resolver.calls == []
    meta = json.loads(web_client.views_open.call_args.kwargs["view"]["private_metadata"])
    assert meta.get("source_revision_sha256") == expected

    app, _ = _build(config, redis_client, resolver)
    handler = SocketModeHandler(app, app_token="xapp-test")
    submit = _note_submit("env-note-submit", note=None)
    submit.payload["view"]["private_metadata"] = json.dumps(meta)
    handler.handle(FakeSocketClient(), submit)
    _drain(app)
    (call,) = resolver.calls
    assert (call["approval_id"], call["actor_channel"]) == (APPROVAL_ID, CARD_CHANNEL)
    assert call.get("source_revision_sha256") == expected
