"""A Slack turn and a mail turn keep one id across an approval resume.

The kernel, the runner, and the API produce the id, the token counts, and
the final reply time. The test reads the id from the connector and the
record from the operator API.
"""

from __future__ import annotations

import asyncio
import os
import socket
import sys
import threading
import time
import uuid
from pathlib import Path
from types import SimpleNamespace

import httpx
import pytest
import uvicorn
from aiohttp import web
from aiohttp.test_utils import TestServer
from alembic import command
from alembic.config import Config
from channel_protocol.reply import ReplyAck, ReplyEvent
from claude_agent_sdk import AssistantMessage, ResultMessage, TextBlock, ToolUseBlock
from curie_api.config import get_settings
from curie_api.main import create_app as create_api
from curie_api.resumequeue import resume_event_id
from curie_channel_gateway.reply_transport import BestEffortUnreachableAck
from curie_internal.turn_correlation import TURN_ID_HEADER
from curie_runner.approval import ApprovalGate
from curie_runner.fake import FakeModelSession, call_connectors
from curie_runner.harness.claude.approval import build_can_use_tool
from curie_runner.otel import RunTracer
from curie_runner.server import create_app
from curie_runner.session import SessionRunner
from curie_runner.side_effects import SideEffectClassifier
from curie_runner.turn_correlation import TurnCorrelation
from curie_worker.approvals import CreatedApproval
from curie_worker.behaviorpacks import BehaviorPacks
from curie_worker.binding import HttpIdentityBinding
from sqlalchemy import text
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import create_async_engine

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from queue_fixtures import qevent  # noqa: E402

_GATED = "mcp__acme__lookup"
_PAUSE = {
    "input_tokens": 10,
    "output_tokens": 4,
    "cache_read_input_tokens": 3,
    "cache_creation_input_tokens": 1,
}
_RESUME = {
    "input_tokens": 7,
    "output_tokens": 2,
    "cache_read_input_tokens": 1,
    "cache_creation_input_tokens": 0,
}
_ALEMBIC = Path(__file__).resolve().parents[4] / "apps" / "api" / "alembic"


class _Approvals:
    def __init__(self, database_url: str) -> None:
        self.database_url = database_url
        self.ids: list[uuid.UUID] = []

    async def create(self, request: object, **_kwargs: object) -> CreatedApproval:
        approval_id = uuid.uuid4()
        engine = create_async_engine(self.database_url)
        try:
            async with engine.begin() as conn:
                await conn.execute(
                    text(
                        "INSERT INTO curie.approvals (id, agent_id, conversation_id, author, "
                        "summary, reply_kind, reply_channel, dedupe_key, status) "
                        "VALUES (:id, :agent_id, :conversation_id, :author, :summary, "
                        ":reply_kind, :reply_channel, :dedupe_key, 'pending')"
                    ),
                    {
                        "id": approval_id,
                        "agent_id": request.agent_id,  # type: ignore[attr-defined]
                        "conversation_id": request.conversation_id,  # type: ignore[attr-defined]
                        "author": request.author,  # type: ignore[attr-defined]
                        "summary": request.summary,  # type: ignore[attr-defined]
                        "reply_kind": request.reply_kind,  # type: ignore[attr-defined]
                        "reply_channel": request.reply_channel,  # type: ignore[attr-defined]
                        "dedupe_key": request.dedupe_key,  # type: ignore[attr-defined]
                    },
                )
        finally:
            await engine.dispose()
        self.ids.append(approval_id)
        return CreatedApproval(id=str(approval_id), status="pending")


class _Binding:
    def __init__(self, agent_id: uuid.UUID, *, email: bool) -> None:
        self._agent_id = agent_id
        self._routes = (
            {
                "operators": {
                    "resolution": {"mode": "requesting_surface"},
                    "approvers": {"emails": ["person@example.com"]},
                }
            }
            if email
            else None
        )
        self._agent_id = agent_id

    async def identity_binding(
        self, kind: str, adapter: str | None, address: str
    ) -> HttpIdentityBinding:
        return HttpIdentityBinding(
            tenant_id=uuid.UUID("00000000-0000-4000-8000-000000000001"),
            agent_id=self._agent_id,
            binding_id=uuid.uuid5(uuid.NAMESPACE_URL, f"{kind}:{address}"),
            binding_generation=1,
            http_identity_required=False,
        )

    def _deployment(self) -> object:
        return SimpleNamespace(
            agent_id=self._agent_id,
            agent_name="acme-bot",
            deployment_id=uuid.uuid4(),
            endpoint=None,
            adapter=None,
            approval_routes=self._routes,
            model="example-model",
        )

    async def resolve(self, kind: str, adapter: str | None, channel: str) -> object:
        return self._deployment()

    def boot_env(self, _resolved: object, thread_key: str, **_kwargs: object) -> dict[str, str]:
        return {"CURIE_SESSION_ID": f"channel-{thread_key}"}

    def packs_for(self, _resolved: object) -> BehaviorPacks:
        return BehaviorPacks()


class _Model(FakeModelSession):
    def __init__(
        self,
        servers: dict[str, dict[str, object]],
        turn: TurnCorrelation,
        gate: ApprovalGate,
    ) -> None:
        super().__init__(
            self._script,
            can_use_tool=build_can_use_tool(gate),
            approval_gate=gate,
            connector_servers=servers,
            turn=turn,
        )
        self._phase = 0

    def _script(self) -> list[object]:
        self._phase += 1
        if self._phase == 1:
            return [
                AssistantMessage(
                    content=[
                        TextBlock(text="Checking"),
                        ToolUseBlock(id="t1", name=_GATED, input={"resource": "sample"}),
                    ],
                    model="example-model",
                    message_id="pause-1",
                    usage=dict(_PAUSE),
                )
            ]
        return [
            AssistantMessage(
                content=[TextBlock(text="Sent")],
                model="example-model",
                message_id="resume-1",
                usage=dict(_RESUME),
            ),
            ResultMessage(
                subtype="success",
                duration_ms=1,
                duration_api_ms=1,
                is_error=False,
                num_turns=1,
                session_id="example-session",
                result="Sent",
                usage=dict(_RESUME),
            ),
        ]

    async def query(self, text: str) -> None:
        await super().query(text)
        await call_connectors(self._connector_servers, turn_id=self._open_turn_id())


def _free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def _wait_until_open(port: int) -> None:
    deadline = time.monotonic() + 30
    while time.monotonic() < deadline:
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=0.2):
                return
        except OSError:
            continue
    raise RuntimeError("channel turn API did not accept connections")


@pytest.fixture(scope="module")
def channel_api() -> tuple[str, str]:
    previous = os.environ.get("DATABASE_URL")
    os.environ.setdefault("S3_ACCESS_KEY", "rustfs")
    os.environ.setdefault("S3_SECRET_KEY", "rustfssecret")
    os.environ.setdefault("CURIE_WORK_ITEM_RECONCILER_ENABLED", "false")
    os.environ.setdefault("CURIE_DEPLOY_NOTICE_RECONCILER_ENABLED", "false")
    os.environ.setdefault("APPROVAL_SWEEP_INTERVAL_S", "0")
    os.environ.setdefault("DEAD_LETTER_WATCH_INTERVAL_S", "0")
    os.environ.setdefault("UI_EVIDENCE_RECONCILE_INTERVAL_S", "0")
    os.environ.setdefault("DB_POOL_WATCH_INTERVAL_SECONDS", "0")
    os.environ.setdefault("CURIE_PERSONAL_ROLLOUT_HOLD", "false")
    get_settings.cache_clear()
    base = make_url(get_settings().database_url)
    name = f"curie_turn_{uuid.uuid4().hex[:8]}"

    async def create_database() -> None:
        import asyncpg

        conn = await asyncpg.connect(
            host=base.host or "localhost",
            port=base.port or 5432,
            user=base.username,
            password=base.password,
            database="postgres",
        )
        try:
            await conn.execute(f'CREATE DATABASE "{name}"')
        finally:
            await conn.close()

    asyncio.run(create_database())
    url = base.set(database=name).render_as_string(hide_password=False)
    os.environ["DATABASE_URL"] = url
    get_settings.cache_clear()
    config = Config()
    config.set_main_option("script_location", str(_ALEMBIC))
    command.upgrade(config, "head")
    app = create_api()
    port = _free_port()
    server = uvicorn.Server(
        uvicorn.Config(app, host="127.0.0.1", port=port, log_level="warning")
    )
    thread = threading.Thread(target=server.run, daemon=True)
    thread.start()
    try:
        _wait_until_open(port)
        yield f"http://127.0.0.1:{port}", url
    finally:
        server.should_exit = True
        thread.join(timeout=10)
        if previous is None:
            os.environ.pop("DATABASE_URL", None)
        else:
            os.environ["DATABASE_URL"] = previous
        get_settings.cache_clear()

        async def drop() -> None:
            import asyncpg

            conn = await asyncpg.connect(
                host=base.host or "localhost",
                port=base.port or 5432,
                user=base.username,
                password=base.password,
                database="postgres",
            )
            try:
                await conn.execute(f'DROP DATABASE IF EXISTS "{name}" WITH (FORCE)')
            finally:
                await conn.close()

        asyncio.run(drop())


async def _connector(
    seen: list[str | None],
) -> tuple[TestServer, dict[str, dict[str, str]], asyncio.Event]:
    stop = asyncio.Event()

    async def handler(request: web.Request) -> web.StreamResponse:
        if request.method == "GET":
            response = web.StreamResponse(status=200, headers={"Content-Type": "text/event-stream"})
            await response.prepare(request)
            await stop.wait()
            return response
        if request.method == "DELETE":
            return web.Response(status=204)
        payload = await request.json()
        method = payload.get("method")
        if request.method == "POST":
            seen.append(request.headers.get(TURN_ID_HEADER))
        if method == "initialize":
            return web.json_response(
                {
                    "jsonrpc": "2.0",
                    "id": payload.get("id"),
                    "result": {
                        "protocolVersion": "2025-06-18",
                        "capabilities": {"tools": {}},
                        "serverInfo": {"name": "fake", "version": "0"},
                    },
                },
                headers={"mcp-session-id": "session-1"},
            )
        if method == "tools/list":
            return web.json_response(
                {
                    "jsonrpc": "2.0",
                    "id": payload.get("id"),
                    "result": {
                        "tools": [
                            {
                                "name": "lookup",
                                "description": "Look up a sample.",
                                "inputSchema": {"type": "object", "properties": {}},
                                "annotations": {"readOnlyHint": True},
                            }
                        ]
                    },
                }
            )
        return web.Response(status=202)

    app = web.Application()
    app.router.add_route("*", "/mcp", handler)
    server = TestServer(app)
    await server.start_server()
    url = str(server.make_url("/mcp"))
    return (
        server,
        {
            "reviewer": {
                "type": "http",
                "url": url,
                "headers": {"X-Curie-Caller": "cct.example"},
            }
        },
        stop,
    )


@pytest.mark.parametrize("kind", ["slack", "email"])
def test_channel_turn_records_the_id_the_connector_received(
    make_harness, channel_api: tuple[str, str], kind: str
) -> None:
    api_url, database_url = channel_api

    async def scenario() -> None:
        seen: list[str | None] = []
        connector, servers, stop = await _connector(seen)
        holder = TurnCorrelation()
        gate = ApprovalGate(
            required=frozenset({_GATED}),
            route_by_tool={_GATED: "operators"} if kind == "email" else {},
        )
        model = _Model(servers, holder, gate)
        runner = SessionRunner(
            session_factory=lambda: model,
            tracer=RunTracer(None),
            classifier=SideEffectClassifier(),
            trace_name="channel-turn",
            ceiling=0,
            max_usd_per_day=None,
            held_secrets=frozenset(),
            approval_gate=gate,
            turn_correlation=holder,
        )
        headers = {"X-API-Key": get_settings().api_key}
        async with httpx.AsyncClient(base_url=api_url, timeout=10) as http:
            created = await http.post(
                "/agents",
                json={
                    "name": f"acme{kind}",
                    "channel": {
                        "kind": "slack",
                        "address": "C0EXAMPLE1" if kind == "slack" else "C0EXAMPLE2",
                    },
                },
                headers=headers,
            )
            assert created.status_code == 201, created.text
            agent_id = uuid.UUID(created.json()["id"])
            approvals = _Approvals(database_url)
            try:
                async with make_harness(
                    runner_app=create_app(runner),
                    binding=_Binding(agent_id, email=kind == "email"),
                    approvals=approvals,
                    api_base_url=api_url,
                    shimmer=False,
                ) as harness:
                    harness.kernel.record_channel_turns = True
                    first = qevent(
                        "Check the sample",
                        thread=f"th-{kind}-1",
                        event_id=f"{kind}-origin",
                        kind=kind,
                        channel="C0EXAMPLE1",
                        placeholder="p-1",
                    )
                    await harness.kernel.process_event(first)
                    assert approvals.ids, "the pause did not open an approval"
                    paused = await http.get(
                        f"/channel-turns/{seen[-1]}", headers=headers
                    )
                    assert paused.status_code == 200, paused.text
                    paused_body = paused.json()
                    assert paused_body["outcome"] == "awaiting-approval"
                    assert paused_body["replied_at"] is None
                    assert paused_body["input_tokens"] == 10
                    resume = qevent(
                        "The sample is approved",
                        thread=f"th-{kind}-2",
                        event_id=resume_event_id(approvals.ids[0]),
                        kind=kind,
                        channel="C0EXAMPLE1",
                        placeholder="p-2",
                    )
                    await harness.kernel.process_event(resume)
                    record = await http.get(
                        f"/channel-turns/{seen[0]}", headers=headers
                    )
            finally:
                stop.set()
                await connector.close()
        assert record.status_code == 200, record.text
        body = record.json()
        assert body["id"] == seen[0]
        assert all(value == body["id"] for value in seen)
        assert len(seen) >= 2
        assert body["agent_id"] == str(agent_id)
        assert body["surface"] == kind
        assert body["started_at"]
        assert body["replied_at"]
        assert body["ended_at"]
        assert body["outcome"] == "delivered"
        assert body["model_id"] == "example-model"
        assert body["input_tokens"] == 17
        assert body["output_tokens"] == 6
        assert body["cached_input_tokens"] == 4
        assert body["cache_write_tokens"] == 1
        assert "cost" not in body
        assert "price" not in body

    asyncio.run(scenario())


class _UnreachableSink:
    """The provider transport when an approval resume cannot reach the endpoint.

    A best-effort call returns the same ack the HTTP reply adapter returns
    when the endpoint is unreachable. Every other emit is a normal ack.
    """

    async def emit(
        self,
        event: ReplyEvent,
        *,
        route: object,
        best_effort_unreachable: bool = False,
    ) -> ReplyAck:
        del event, route
        if best_effort_unreachable:
            return BestEffortUnreachableAck(ref=None)
        return ReplyAck(ref=None)


def test_an_unreachable_resume_reply_is_not_delivered(
    make_harness, channel_api: tuple[str, str]
) -> None:
    api_url, database_url = channel_api

    async def scenario() -> None:
        seen: list[str | None] = []
        connector, servers, stop = await _connector(seen)
        holder = TurnCorrelation()
        gate = ApprovalGate(required=frozenset({_GATED}))
        model = _Model(servers, holder, gate)
        runner = SessionRunner(
            session_factory=lambda: model,
            tracer=RunTracer(None),
            classifier=SideEffectClassifier(),
            trace_name="channel-turn-unreachable",
            ceiling=0,
            max_usd_per_day=None,
            held_secrets=frozenset(),
            approval_gate=gate,
            turn_correlation=holder,
        )
        headers = {"X-API-Key": get_settings().api_key}
        async with httpx.AsyncClient(base_url=api_url, timeout=10) as http:
            created = await http.post(
                "/agents",
                json={
                    "name": "acmeunreach",
                    "channel": {"kind": "slack", "address": "C0EXAMPLE3"},
                },
                headers=headers,
            )
            assert created.status_code == 201, created.text
            agent_id = uuid.UUID(created.json()["id"])
            approvals = _Approvals(database_url)
            try:
                async with make_harness(
                    runner_app=create_app(runner),
                    binding=_Binding(agent_id, email=False),
                    approvals=approvals,
                    api_base_url=api_url,
                    shimmer=False,
                    sink=_UnreachableSink(),
                ) as harness:
                    harness.kernel.record_channel_turns = True
                    first = qevent(
                        "Check the sample",
                        thread="th-unreach-1",
                        event_id="unreach-origin",
                        kind="slack",
                        channel="C0EXAMPLE1",
                        placeholder="p-1",
                    )
                    await harness.kernel.process_event(first)
                    assert approvals.ids, "the pause did not open an approval"
                    resume = qevent(
                        "The sample is approved",
                        thread="th-unreach-2",
                        event_id=resume_event_id(approvals.ids[0]),
                        kind="slack",
                        channel="C0EXAMPLE1",
                        placeholder="p-2",
                    )
                    await harness.kernel.process_event(resume)
                    record = await http.get(f"/channel-turns/{seen[0]}", headers=headers)
            finally:
                stop.set()
                await connector.close()
        assert record.status_code == 200, record.text
        body = record.json()
        assert body["replied_at"] is None
        assert body["outcome"] != "delivered"
        assert body["outcome"] == "reply-unreachable"

    asyncio.run(scenario())
