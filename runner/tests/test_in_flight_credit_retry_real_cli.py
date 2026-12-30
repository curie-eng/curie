"""A run survives OpenRouter's in-flight credit refusal, on the real bundled CLI.

OpenRouter answers HTTP 402 when the requests that are already running hold the
account's credit, and documents that refusal as wait-and-retry:
https://openrouter.ai/docs/api/reference/limits. The bundled CLI does not retry a
402, so one such refusal ended the turn. These cases put the real bundled CLI and
the runner's own session between a scripted turn and a local stand-in for the
provider: no credential and no network.

The runner relays only ``openrouter.ai``. ``RELAYED_HOSTS`` is widened to the
stand-in's loopback address; everything else is the production path.
"""

from __future__ import annotations

import asyncio
import json
from pathlib import Path
from typing import Any

import anyio
import pytest
from aci_protocol import ErrorEvent, Event, Final, SessionStatus, parse_ndjson
from aiohttp import web
from aiohttp.test_utils import TestServer
from claude_agent_sdk import AgentDefinition
from curie_runner import RunTracer, SideEffectClassifier, credit_retry
from curie_runner.adapter import ClaudeAgentSession, build_options
from curie_runner.session import SessionRunner

_MAIN_MODEL = "claude-sonnet-5"
_REVIEWER = "acme-reviewer"
_REVIEWER_MODEL = "acme-reviewer-model"
# Observed 2026-12-27, with the metadata of the documented 402 body.
_IN_FLIGHT = {
    "error": {
        "message": (
            "This request would exceed your available credits given your current in-flight "
            "requests. Retry after in-flight requests settle, or add credits."
        ),
        "code": 402,
        "metadata": {
            "reason": "in_flight_budget_exhausted",
            "limit_source": "openrouter_in_flight_budget",
        },
    }
}
# Recorded OpenRouter 402 body (2026-10-04), placeholder account.
_NO_CREDIT = {
    "error": {
        "message": (
            "This request requires more credits, or fewer max_tokens. You requested up "
            "to 64000 tokens, but can only afford 61300. To increase, visit "
            "https://openrouter.ai/settings/credits and upgrade to a paid account"
        ),
        "code": 402,
    }
}


def _tool(name: str, arguments: dict[str, Any]) -> dict[str, Any]:
    return {"type": "tool_use", "id": f"toolu_acme_{name}", "name": name, "input": arguments}


class _Provider:
    """Scripted /v1/messages. Each model has a list of replies, used in order.

    A reply is a refusal body or a content block. The last reply
    repeats, so a request too many shows up in ``bodies`` instead of failing here.
    """

    def __init__(self, main: list[Any], reviewer: list[Any]) -> None:
        self.replies = {_MAIN_MODEL: main, _REVIEWER_MODEL: reviewer}
        self.bodies: dict[str, list[bytes]] = {_MAIN_MODEL: [], _REVIEWER_MODEL: []}

    async def messages(self, request: web.Request) -> web.StreamResponse:
        raw = await request.read()
        body = json.loads(raw)
        model = body["model"]
        if model == _MAIN_MODEL and not body.get("tools"):
            return await _stream(request, model, {"type": "text", "text": "acme"})
        self.bodies[model].append(raw)
        replies = self.replies[model]
        reply = replies[min(len(self.bodies[model]), len(replies)) - 1]
        if "error" in reply:
            return web.json_response(reply, status=402, headers={"Retry-After": "0"})
        return await _stream(request, model, reply)


class _HeldWait:
    """Stands in for the relay's sleep: it says when it starts and how it ends."""

    def __init__(self) -> None:
        self.started = asyncio.Event()
        self.cancelled = asyncio.Event()

    async def sleep(self, _seconds: float) -> None:
        self.started.set()
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            self.cancelled.set()
            raise


async def _stream(request: web.Request, model: str, block: dict[str, Any]) -> web.StreamResponse:
    if block["type"] == "text":
        start = {"type": "text", "text": ""}
        delta = {"type": "text_delta", "text": block["text"]}
        stop_reason = "end_turn"
    else:
        start = {**block, "input": {}}
        delta = {"type": "input_json_delta", "partial_json": json.dumps(block["input"])}
        stop_reason = "tool_use"
    message = {
        "id": "msg_acme",
        "type": "message",
        "role": "assistant",
        "model": model,
        "content": [],
        "stop_reason": None,
        "stop_sequence": None,
        "usage": {"input_tokens": 1, "output_tokens": 1},
    }
    events: list[dict[str, Any]] = [
        {"type": "message_start", "message": message},
        {"type": "content_block_start", "index": 0, "content_block": start},
        {"type": "content_block_delta", "index": 0, "delta": delta},
        {"type": "content_block_stop", "index": 0},
        {
            "type": "message_delta",
            "delta": {"stop_reason": stop_reason, "stop_sequence": None},
            "usage": {"output_tokens": 1},
        },
        {"type": "message_stop"},
    ]
    response = web.StreamResponse(headers={"content-type": "text/event-stream"})
    await response.prepare(request)
    for event in events:
        await response.write(f"event: {event['type']}\ndata: {json.dumps(event)}\n\n".encode())
    await response.write_eof()
    return response


async def _anything_else(_request: web.Request) -> web.Response:
    return web.json_response({"input_tokens": 1})


def _run_turn(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    provider: _Provider,
    *,
    interrupt_during: _HeldWait | None = None,
    reset_first: bool = False,
) -> list[Any]:
    monkeypatch.setenv("CLAUDE_CONFIG_DIR", str(tmp_path / "claude-config"))
    monkeypatch.delenv("CLAUDE_CODE_OAUTH_TOKEN", raising=False)
    monkeypatch.setattr(credit_retry, "RELAYED_HOSTS", frozenset({"127.0.0.1"}))
    # A developer's own proxy would switch the relay off.
    monkeypatch.setattr(credit_retry, "_CUSTOM_NETWORK_ENV", frozenset())
    workspace = tmp_path / "workspace"
    workspace.mkdir()

    async def scenario() -> list[Any]:
        app = web.Application(client_max_size=0)
        app.router.add_post("/api/v1/messages", provider.messages)
        app.router.add_route("*", "/{tail:.*}", _anything_else)
        async with TestServer(app, host="127.0.0.1") as server:
            options = build_options(
                plugins=[],
                model=_MAIN_MODEL,
                system_prompt="You run the acme change.",
                max_turns=6,
                max_budget_usd=None,
                resume=None,
                cwd=str(workspace),
                env={
                    "ANTHROPIC_API_KEY": "sk-or-placeholder",
                    "ANTHROPIC_BASE_URL": str(server.make_url("/api")),
                    "CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC": "1",
                },
            )
            options.agents = {
                _REVIEWER: AgentDefinition(
                    description="Reviews the acme diff and returns a verdict.",
                    prompt="You review the acme diff.",
                    model=_REVIEWER_MODEL,
                    tools=["Read"],
                )
            }
            runner = SessionRunner(
                max_usd_per_day=None,
                held_secrets=frozenset(),
                session_factory=lambda: ClaudeAgentSession(options),
                ceiling=0,
                tracer=RunTracer(None),
                classifier=SideEffectClassifier(),
                trace_name="curie-run:acme-in-flight-credit",
                session_id="session-PLACEHOLDER",
                model=_MAIN_MODEL,
            )
            lines: list[str] = []

            async def interrupt(wait: _HeldWait) -> None:
                await wait.started.wait()
                await runner.interrupt("U0EXAMPLE1")

            await runner.start()
            try:
                if reset_first:
                    await runner.reset()
                with anyio.fail_after(90):
                    async with anyio.create_task_group() as tasks:
                        if interrupt_during is not None:
                            tasks.start_soon(interrupt, interrupt_during)
                        async for line in runner.run_turn(
                            Event(type="message", text="change it", user="U0EXAMPLE1", ts="1"),
                            turn_epoch="acme-epoch-PLACEHOLDER",
                        ):
                            lines.append(line)
                    if interrupt_during is not None:
                        # Before close(), which would end the wait by itself.
                        await interrupt_during.cancelled.wait()
            finally:
                await runner.close()
            return list(parse_ndjson("".join(lines)))

    return anyio.run(scenario)


def _classifications(events: list[Any]) -> list[str | None]:
    return [event.classification for event in events if isinstance(event, ErrorEvent)]


def _status(events: list[Any]) -> SessionStatus:
    finals = [event for event in events if isinstance(event, Final)]
    assert len(finals) == 1, events
    return finals[0].status


@pytest.fixture
def no_wait(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(credit_retry, "IN_FLIGHT_WAIT_S", 0.0)
    monkeypatch.setattr(credit_retry, "_JITTER_S", 0.0)


def test_the_run_continues_after_in_flight_refusals(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, no_wait: None
) -> None:
    """Main and reviewer are both refused after work was done, and both go on.

    The Bash call before the refusal appends a line, so a repeated turn or a
    repeated tool call would leave two.
    """

    provider = _Provider(
        main=[
            _tool("Bash", {"command": "echo done >> work.log", "description": "Do the work"}),
            _IN_FLIGHT,
            _IN_FLIGHT,
            _tool(
                "Agent",
                {
                    "description": "Diff review round 1",
                    "prompt": "review it",
                    "subagent_type": _REVIEWER,
                    "run_in_background": False,
                },
            ),
            {"type": "text", "text": "published"},
        ],
        reviewer=[_IN_FLIGHT, {"type": "text", "text": "VERDICT: APPROVE"}],
    )

    events = _run_turn(tmp_path, monkeypatch, provider)

    assert _classifications(events) == [], events
    assert _status(events) is SessionStatus.DONE
    assert (tmp_path / "workspace" / "work.log").read_text() == "done\n"
    main, reviewer = provider.bodies[_MAIN_MODEL], provider.bodies[_REVIEWER_MODEL]
    assert len(main) == 5
    # The refused request itself is sent again, byte for byte.
    assert main[1] == main[2] == main[3]
    assert len(reviewer) == 2 and reviewer[0] == reviewer[1]
    assert b"VERDICT: APPROVE" in main[4]


@pytest.mark.parametrize(
    ("refusal", "switch", "requests"),
    [
        pytest.param(_NO_CREDIT, "true", 1, id="no-credit-is-not-retried"),
        pytest.param(_IN_FLIGHT, "true", 1 + credit_retry.IN_FLIGHT_RETRIES, id="retries-used-up"),
        pytest.param(_IN_FLIGHT, "false", 1, id="switched-off"),
    ],
)
def test_a_lasting_refusal_still_ends_out_of_credits(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    no_wait: None,
    refusal: dict[str, Any],
    switch: str,
    requests: int,
) -> None:
    monkeypatch.setenv("CURIE_CREDIT_RETRY", switch)
    provider = _Provider(main=[refusal], reviewer=[])

    events = _run_turn(tmp_path, monkeypatch, provider)

    assert len(provider.bodies[_MAIN_MODEL]) == requests
    assert _classifications(events) == ["model-credit-exhausted"]
    assert _status(events) is SessionStatus.CLASSIFIED_FAILURE


def test_an_interrupt_ends_the_wait(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """The wait belongs to the turn: stopping the turn drops the request."""

    provider = _Provider(main=[_IN_FLIGHT], reviewer=[])
    wait = _HeldWait()
    monkeypatch.setattr(credit_retry, "_sleep", wait.sleep)

    _run_turn(tmp_path, monkeypatch, provider, interrupt_during=wait)

    assert len(provider.bodies[_MAIN_MODEL]) == 1


def test_a_reset_session_is_covered_too(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, no_wait: None
) -> None:
    """A reset builds the next session from the same options as the first."""

    provider = _Provider(main=[_IN_FLIGHT, {"type": "text", "text": "answered"}], reviewer=[])

    events = _run_turn(tmp_path, monkeypatch, provider, reset_first=True)

    assert _classifications(events) == [], events
    assert _status(events) is SessionStatus.DONE
    assert len(provider.bodies[_MAIN_MODEL]) == 2
