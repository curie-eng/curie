"""Slack and mail turns share one id across an approval resume.

The connector header spelling and the proxy's forward path are checked here.
The API record, including summed tokens and the final reply time, is checked
in the API suite.
"""

from __future__ import annotations

import uuid
from datetime import UTC, datetime

import anyio
from aci_protocol import QueuedTurn, ReplyHandle, TurnSource
from aci_protocol.turn import CLUSTER_MESSAGE_ADAPTER
from aiohttp import web
from aiohttp.test_utils import TestServer
from curie_connector_proxy.server import _forwardable
from curie_internal.turn_correlation import TURN_ID_HEADER
from curie_worker.channel_turns import (
    CURRENT,
    ChannelTurnPlan,
    attach_channel_turn,
    channel_surface,
    finish_fields,
    record_segment,
)
from curie_worker.config import WorkerConfig
from multidict import CIMultiDict


def _turn(
    kind: str, *, source: TurnSource = TurnSource.SLACK, adapter: str | None = None
) -> QueuedTurn:
    return QueuedTurn(
        event_id="ev-1",
        conversation_id="thread-1",
        author="person@example.com",
        text="hello",
        reply_handle=ReplyHandle(
            kind=kind, channel="C0EXAMPLE1", placeholder=None, adapter=adapter
        ),
        received_at="2026-12-12T00:00:00+00:00",
        source=source,
    )


def test_slack_and_mail_are_channel_turns_and_jobs_are_not() -> None:
    assert channel_surface(_turn("slack"), factory_work_item=False) == "slack"
    assert channel_surface(_turn("email"), factory_work_item=False) == "email"
    assert channel_surface(_turn("slack"), factory_work_item=True) is None
    assert channel_surface(_turn("slack", source=TurnSource.CRON), factory_work_item=False) is None
    assert (
        channel_surface(
            _turn("slack", adapter=CLUSTER_MESSAGE_ADAPTER), factory_work_item=False
        )
        is None
    )


def test_finish_records_the_final_reply_without_a_price() -> None:
    now = datetime(2026, 12, 12, 16, 0, tzinfo=UTC)
    delivered = finish_fields("delivered", now)
    paused = finish_fields("awaiting-approval", now)
    assert delivered["outcome"] == "delivered"
    assert delivered["replied_at"] == delivered["ended_at"]
    assert "replied_at" not in paused
    assert "ended_at" not in paused
    assert paused == {"outcome": "awaiting-approval"}
    blob = " ".join((*delivered, *paused, *delivered.values(), *paused.values()))
    assert "cost" not in blob
    assert "price" not in blob
    assert "usd" not in blob


def test_proxy_forwards_the_turn_id_and_drops_the_caller_token() -> None:
    headers = CIMultiDict(
        {TURN_ID_HEADER: "11111111-1111-4111-8111-111111111111", "X-Curie-Caller": "cct.secret"}
    )
    forwarded = _forwardable(headers)  # type: ignore[arg-type]
    assert forwarded[TURN_ID_HEADER] == "11111111-1111-4111-8111-111111111111"
    assert "x-curie-caller" not in {key.lower() for key in forwarded}


def test_a_resumed_turn_reuses_the_id_the_api_returns() -> None:
    agent = uuid.uuid4()
    turn_id = "33333333-3333-4333-8333-333333333333"
    opened: list[str] = []

    async def handler(request: web.Request) -> web.Response:
        body = await request.json()
        opened.append(str(body["event_id"]))
        return web.json_response({"id": turn_id}, status=200)

    async def scenario() -> tuple[dict[str, str] | None, dict[str, str] | None]:
        app = web.Application()
        app.router.add_post("/channel-turns", handler)
        server = TestServer(app)
        await server.start_server()
        config = WorkerConfig(
            api_base_url=str(server.make_url("")).rstrip("/"),
            internal_worker_token="worker-token",
            api_key="platform-key",
        )
        plan = ChannelTurnPlan(
            agent_id=agent, surface="slack", event_id="ev-original", model_id="example-model"
        )
        token = CURRENT.set(plan)
        try:
            first = await attach_channel_turn(config)
            plan.event_id = "approval-00000000-0000-4000-8000-000000000001-resolved"
            plan.turn_id = None
            second = await attach_channel_turn(config)
        finally:
            CURRENT.reset(token)
            await server.close()
        return first, second

    first, second = anyio.run(scenario)
    assert first is not None and second is not None
    assert first[TURN_ID_HEADER] == turn_id
    assert second[TURN_ID_HEADER] == turn_id
    assert opened == [
        "ev-original",
        "approval-00000000-0000-4000-8000-000000000001-resolved",
    ]


def test_a_failed_open_still_sends_a_minted_id() -> None:
    agent = uuid.uuid4()

    async def handler(_request: web.Request) -> web.Response:
        return web.Response(status=500)

    async def scenario() -> dict[str, str] | None:
        app = web.Application()
        app.router.add_post("/channel-turns", handler)
        server = TestServer(app)
        await server.start_server()
        config = WorkerConfig(
            api_base_url=str(server.make_url("")).rstrip("/"),
            internal_worker_token="worker-token",
        )
        plan = ChannelTurnPlan(
            agent_id=agent, surface="email", event_id="ev-mail", model_id="example-model"
        )
        token = CURRENT.set(plan)
        try:
            return await attach_channel_turn(config)
        finally:
            CURRENT.reset(token)
            await server.close()

    headers = anyio.run(scenario)
    assert headers is not None
    assert uuid.UUID(headers[TURN_ID_HEADER])
    assert headers["X-Curie-Turn-Segment"] == "ev-mail"


def test_usage_post_retries_then_records_the_same_segment() -> None:
    agent = uuid.uuid4()
    segments: list[str] = []
    waits: list[float] = []

    async def handler(request: web.Request) -> web.Response:
        body = await request.json()
        segments.append(str(body["segment_id"]))
        if len(segments) == 1:
            return web.Response(status=503)
        return web.Response(status=204)

    async def pause(seconds: float) -> None:
        waits.append(seconds)

    async def scenario() -> None:
        app = web.Application()
        app.router.add_post("/channel-turns/{turn_id}/usage", handler)
        server = TestServer(app)
        await server.start_server()
        config = WorkerConfig(
            api_base_url=str(server.make_url("")).rstrip("/"),
            internal_worker_token="worker-token",
        )
        plan = ChannelTurnPlan(
            agent_id=agent,
            surface="slack",
            event_id="ev-segment",
            model_id="example-model",
            turn_id="44444444-4444-4444-8444-444444444444",
        )
        token = CURRENT.set(plan)
        try:
            await record_segment(
                config,
                {
                    "model_id": "example-model",
                    "input_tokens": 10,
                    "output_tokens": 4,
                    "cached_input_tokens": 3,
                    "cache_write_tokens": 1,
                },
                pause=pause,
            )
        finally:
            CURRENT.reset(token)
            await server.close()

    anyio.run(scenario)
    assert segments == ["ev-segment", "ev-segment"]
    assert waits == [0.05]
