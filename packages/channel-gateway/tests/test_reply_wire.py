"""Freeze existing HTTP delivery using the shared reply compatibility corpus."""

import asyncio
import json
from pathlib import Path
from typing import Any

import pytest
from aiohttp import web
from aiohttp.test_utils import TestServer
from channel_protocol import ReplyAck, ReplyEvent, ReplyUpdate
from curie_channel_gateway.ports import ReplyEventTransport
from curie_channel_gateway.reply_route import ReplyDestination
from curie_channel_gateway.reply_transport import HttpReplyAdapter
from pydantic import TypeAdapter

_CORPUS = json.loads(
    (Path(__file__).parents[2] / "channel-protocol/schema/reply-wire.corpus.json").read_text()
)
_CASES = _CORPUS["v1_0"] + _CORPUS["v1_1"]
_EVENTS = TypeAdapter(ReplyEvent)


@pytest.mark.parametrize("body", [case["body"] for case in _CASES], ids=[c["name"] for c in _CASES])
def test_existing_http_transport_preserves_the_shared_wire(body: dict[str, Any]) -> None:
    _round_trip(_EVENTS.validate_python(body))


def test_wire_13_http_transport_posts_replace_and_audience_unchanged() -> None:
    target = _CASES[0]["body"]["target"]
    message = {
        "version": "1.0",
        "text": "replacement body",
        "header": "Replacement heading",
    }
    _round_trip(
        _EVENTS.validate_python(
            {
                "version": "1.3",
                "event": "reply.update",
                "target": target,
                "message": message,
                "message_mode": "replace",
            }
        )
    )
    _round_trip(
        _EVENTS.validate_python(
            {
                "version": "1.3",
                "event": "reply.post",
                "target": {**target, "reply_ref": None},
                "message": {"version": "1.0", "text": "only you can see this"},
                "requested_by": "U0EXAMPLE1",
                "audience_user": "U0EXAMPLE1",
            }
        )
    )


def test_a_paused_update_carries_a_pending_approval_id() -> None:
    """The HTTP reply transport keeps the id, and Slack still posts the notice."""
    from curie_channel_gateway.slack.slack_sink import SlackReplyAdapter

    event = ReplyUpdate.model_validate({
        "version": "1.0",
        "event": "reply.update",
        "target": _CASES[0]["body"]["target"],
        "text": "Awaiting approval (appr-1): Ship the patch\n",
        "pending_approval_id": "appr-1",
    })
    assert "pending_approval_id" in event.model_dump_json()
    _round_trip(event)
    bare = ReplyUpdate(
        version="1.0", event="reply.update", target=event.target, text="hello",
    )
    assert "pending_approval_id" not in bare.model_dump_json()

    async def posted() -> list[dict[str, Any]]:
        sink = SlackReplyAdapter("xoxb-test")
        calls: list[dict[str, Any]] = []

        async def record(**kwargs: Any) -> dict[str, str]:
            calls.append(kwargs)
            return {"ok": True, "ts": "1720000000.999999"}

        client = sink._client_for(None)
        client.chat_update = record  # type: ignore[method-assign]
        ack = await sink.emit(event, route=ReplyDestination())
        assert ack.ref == event.target.reply_ref
        return calls

    calls = asyncio.run(posted())
    assert calls
    assert "Awaiting approval (appr-1)" in str(calls[-1])


def test_existing_http_transport_preserves_verbatim_text() -> None:
    _round_trip(
        ReplyUpdate(
            version="1.2",
            event="reply.update",
            target=_CASES[0]["body"]["target"],
            text='```curie-reply\n{"text":"literal"}\n```\n  ',
            text_mode="verbatim",
            delivery_id="00000000-0000-4000-8000-000000000001",
        )
    )


def _round_trip(event: ReplyEvent) -> None:
    async def run() -> None:
        received: list[ReplyEvent] = []

        async def accept(request: web.Request) -> web.Response:
            assert request.headers["X-Curie-Adapter-Secret"] == "test-egress-secret"
            wire = await request.text()
            assert wire == event.model_dump_json()
            received.append(_EVENTS.validate_json(wire))
            return web.json_response({"ref": "opaque-provider-ref"})

        app = web.Application()
        app.router.add_post("/reply", accept)
        server = TestServer(app)
        await server.start_server()
        adapter = HttpReplyAdapter({"acme-adapter": "test-egress-secret"})
        try:
            transport: ReplyEventTransport[ReplyDestination] = adapter
            ack = await transport.emit(
                event,
                route=ReplyDestination(
                    endpoint=str(server.make_url("/reply")), adapter="acme-adapter"
                ),
            )
            assert received == [event]
            assert ack == ReplyAck(ref="opaque-provider-ref")
        finally:
            await adapter.aclose()
            await server.close()

    asyncio.run(run())
