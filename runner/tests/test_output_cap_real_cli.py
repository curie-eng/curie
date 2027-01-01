"""The output token ceiling counts what each model call really produced.

The bundled CLI runs for real between a ``SessionRunner`` and a local stand-in
for /v1/messages: no credential and no network. Each case scripts how many
output tokens every model call reports, and in which of the two places providers
use:

- ``"end"``: the Anthropic stream format. ``message_start`` carries a
  placeholder and only ``message_delta`` carries the real count. The CLI's
  ``AssistantMessage`` then repeats the placeholder.
- ``"start"``: the count is already complete in ``message_start``, and
  ``message_delta`` repeats it.

Measured with the bundled CLI 2.1.354 (2026-12-31): partial messages are
streamed for the implementer only. A subagent's final counts first show up in
the transcript entries the CLI mirrors to the session store, so these sessions
carry the store ``__main__`` gives every session.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import anyio
import pytest
from aci_protocol import ErrorEvent, Event, Final, SessionStatus, parse_ndjson
from aiohttp import web
from aiohttp.test_utils import TestServer
from claude_agent_sdk import AgentDefinition
from curie_runner import RunTracer, SideEffectClassifier
from curie_runner.adapter import ClaudeAgentSession, build_options, build_structured_resume
from curie_runner.approval import APPROVAL_SERVER_NAME, build_approval_gate
from curie_runner.budget import BUDGET_CLASSIFICATION
from curie_runner.harness.claude.approval import (
    build_approval_hook,
    build_approval_server,
    build_can_use_tool,
)
from curie_runner.session import SessionRunner
from curie_runner.usage_report import UsageReporter
from plugin_format import PLATFORM_PUBLISH_TOOL_NAME

_MAIN_MODEL = "acme-implementer-model"
_REVIEWER_MODEL = "acme-reviewer-model"
_REVIEWER = "acme-reviewer"
_CEILING = 1000
_TURN_TIMEOUT_S = 120
_HOLD_TIMEOUT_S = 10
_USAGE_PATH = "/v1/work-item-progress/example-request/usage"

Block = tuple[str, Any]


@dataclass
class _Call:
    """One scripted model answer and the output tokens it reports.

    A ``held`` answer sends its first block and then waits for the next request,
    as a call the runner cuts off does. ``after_mirrored`` delays that first
    block until the CLI has mirrored this many reviewer tokens, which a real
    call's first block always follows. Both waits are bounded, so a run that
    does not halt gets the rest and fails the test instead of hanging.
    """

    output: int
    blocks: list[Block]
    held: bool = False
    after_mirrored: int = 0


@dataclass
class _Provider:
    """The stand-in's script, and what it served."""

    implementer: list[_Call]
    reviewer: list[_Call] = field(default_factory=list)
    counted_at: str = "end"
    served: list[str] = field(default_factory=list)
    mirrored: dict[str, int] = field(default_factory=dict)
    mirror_grew: asyncio.Event = field(default_factory=asyncio.Event)
    usage_bodies: list[dict[str, Any]] = field(default_factory=list)


def _text(text: str) -> Block:
    return ("text", text)


def _read(path: Path) -> Block:
    return ("Read", {"file_path": str(path)})


def _review() -> Block:
    return (
        "Agent",
        {
            "description": "Diff review",
            "prompt": "review it",
            "subagent_type": _REVIEWER,
            "run_in_background": False,
        },
    )


def _sse(event: str, data: dict[str, Any]) -> bytes:
    return f"event: {event}\ndata: {json.dumps({'type': event, **data})}\n\n".encode()


def _app(provider: _Provider) -> web.Application:
    next_request = asyncio.Event()

    async def messages(request: web.Request) -> web.StreamResponse:
        body = await request.json()
        role = "reviewer" if body.get("model") == _REVIEWER_MODEL else "implementer"
        if body.get("tools"):
            script = getattr(provider, role)
            step = provider.served.count(role)
            provider.served.append(role)
            next_request.set()
            call = script[step] if step < len(script) else _Call(1, [_text("end")])
        else:
            # A CLI side request (title and the like) reports nothing.
            call = _Call(0, [_text("acme")])
        opening = call.output if provider.counted_at == "start" else min(call.output, 1)
        head = {
            "id": f"msg_stand_in_{len(provider.served)}",
            "type": "message",
            "role": "assistant",
            "model": body.get("model"),
            "content": [],
            "stop_reason": None,
            "stop_sequence": None,
            "usage": {"input_tokens": 1, "output_tokens": opening},
        }
        response = web.StreamResponse(headers={"content-type": "text/event-stream"})
        await response.prepare(request)
        await response.write(_sse("message_start", {"message": head}))
        next_request.clear()
        with contextlib.suppress(TimeoutError):
            async with asyncio.timeout(_HOLD_TIMEOUT_S):
                while sum(provider.mirrored.values()) < call.after_mirrored:
                    provider.mirror_grew.clear()
                    await provider.mirror_grew.wait()
        for index, (kind, value) in enumerate(call.blocks):
            if kind == "text":
                block: dict[str, Any] = {"type": "text", "text": ""}
                delta = {"type": "text_delta", "text": value}
            else:
                call_id = f"toolu_{len(provider.served)}_{index}"
                block = {"type": "tool_use", "id": call_id, "name": kind, "input": {}}
                delta = {"type": "input_json_delta", "partial_json": json.dumps(value)}
            await response.write(
                _sse("content_block_start", {"index": index, "content_block": block})
            )
            await response.write(_sse("content_block_delta", {"index": index, "delta": delta}))
            await response.write(_sse("content_block_stop", {"index": index}))
            if call.held and index == 0:
                with contextlib.suppress(TimeoutError):
                    async with asyncio.timeout(_HOLD_TIMEOUT_S):
                        await next_request.wait()
        stop = "end_turn" if all(kind == "text" for kind, _ in call.blocks) else "tool_use"
        await response.write(
            _sse(
                "message_delta",
                {
                    "delta": {"stop_reason": stop, "stop_sequence": None},
                    "usage": {"output_tokens": call.output},
                },
            )
        )
        await response.write(_sse("message_stop", {}))
        await response.write_eof()
        return response

    async def usage(request: web.Request) -> web.Response:
        provider.usage_bodies.append(await request.json())
        return web.json_response({"recorded": True}, status=201)

    async def anything_else(_request: web.Request) -> web.Response:
        return web.json_response({"input_tokens": 1})

    app = web.Application()
    app.router.add_post("/v1/messages", messages)
    app.router.add_post(_USAGE_PATH, usage)
    app.router.add_route("*", "/{tail:.*}", anything_else)
    return app


Turn = tuple[Final, list[str | None]]


@pytest.fixture
def run_turns(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> Callable[[_Provider, int], list[Turn]]:
    """Run turns of one session against a scripted provider: each one's final and errors."""

    monkeypatch.setenv("CLAUDE_CONFIG_DIR", str(tmp_path / "claude-config"))
    monkeypatch.delenv("CLAUDE_CODE_OAUTH_TOKEN", raising=False)
    cwd = tmp_path / "workspace"
    cwd.mkdir()

    async def scenario(provider: _Provider, turns: int) -> list[list[Any]]:
        gate = build_approval_gate(operator_tools=None, policy_routes={}, managed_workspace=True)
        assert gate is not None
        resume = build_structured_resume([], curie_session_id="session-PLACEHOLDER", cwd=str(cwd))
        store: Any = resume.session_store
        mirror = store.append

        async def append(key: Any, entries: list[Any]) -> None:
            await mirror(key, entries)
            for entry in entries:
                if key.get("subpath") and entry.get("type") == "assistant":
                    message = entry["message"]
                    provider.mirrored[message["id"]] = message["usage"]["output_tokens"]
            provider.mirror_grew.set()

        monkeypatch.setattr(store, "append", append)
        async with TestServer(_app(provider), host="127.0.0.1") as server:
            base_url = str(server.make_url("")).rstrip("/")
            options = build_options(
                plugins=[],
                model=_MAIN_MODEL,
                reviewer_model=_REVIEWER_MODEL,
                system_prompt="You implement the acme change.",
                max_turns=20,
                max_budget_usd=None,
                resume=resume.resume,
                session_id=resume.session_id,
                session_store=resume.session_store,
                cwd=str(cwd),
                env={
                    "ANTHROPIC_API_KEY": "sk-ant-placeholder",
                    "ANTHROPIC_BASE_URL": base_url,
                    "CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC": "1",
                    "DISABLE_TELEMETRY": "1",
                },
                hooks=build_approval_hook(gate),
                mcp_servers={
                    APPROVAL_SERVER_NAME: build_approval_server(gate, managed_workspace=True)
                },
                can_use_tool=build_can_use_tool(gate),
            )
            options.agents = {
                _REVIEWER: AgentDefinition(
                    description="Reviews the acme diff.",
                    prompt="You review the acme diff.",
                    model=_REVIEWER_MODEL,
                    tools=["Read"],
                )
            }
            runner = SessionRunner(
                max_usd_per_day=None,
                held_secrets=frozenset(),
                session_factory=lambda: ClaudeAgentSession(options),
                ceiling=_CEILING,
                tracer=RunTracer(None),
                classifier=SideEffectClassifier(),
                trace_name="curie-run:acme-output-cap",
                session_id="session-PLACEHOLDER",
                model=_MAIN_MODEL,
                approval_gate=gate,
                usage_reporter=UsageReporter(f"{base_url}{_USAGE_PATH}", "example-token"),
                primary_model=_MAIN_MODEL,
            )
            ran: list[list[Any]] = []
            await runner.start()
            try:
                with anyio.fail_after(_TURN_TIMEOUT_S):
                    for turn in range(turns):
                        event = Event(
                            type="message", text="go", user="U0EXAMPLE1", ts=str(turn + 1)
                        )
                        lines = [line async for line in runner.run_turn(event)]
                        ran.append(list(parse_ndjson("".join(lines))))
            finally:
                await runner.close()
            return ran

    def run(provider: _Provider, turns: int) -> list[Turn]:
        outcomes: list[Turn] = []
        for events in anyio.run(scenario, provider, turns):
            finals = [event for event in events if isinstance(event, Final)]
            assert len(finals) == 1, events
            errors = [e.classification for e in events if isinstance(e, ErrorEvent)]
            outcomes.append((finals[0], errors))
        return outcomes

    return run


def _reported_output(provider: _Provider) -> dict[str, int]:
    """Output tokens the usage report gave each role, over the whole turn."""

    reported: dict[str, int] = {}
    for body in provider.usage_bodies:
        for entry in body["models"]:
            reported[entry["role"]] = reported.get(entry["role"], 0) + entry["output_tokens"]
    return reported


@pytest.fixture
def notes(tmp_path: Path) -> Path:
    path = tmp_path / "notes.txt"
    path.write_text("acme notes\n", encoding="utf-8")
    return path


@pytest.mark.parametrize("counted_at", ["end", "start"])
def test_a_run_that_keeps_going_stops_at_the_call_after_the_crossing(
    run_turns: Any, notes: Path, counted_at: str
) -> None:
    provider = _Provider(
        implementer=[
            *[_Call(600, [_text("looking"), _read(notes)]) for _ in range(2)],
            _Call(600, [_text("looking"), _read(notes)], held=True),
            _Call(600, [_text("second answer")]),
        ],
        counted_at=counted_at,
    )

    [(final, errors), (next_final, next_errors)] = run_turns(provider, 2)

    assert final.status is SessionStatus.CLASSIFIED_FAILURE
    assert final.text == "run halted: output token budget exceeded"
    assert errors == [BUDGET_CLASSIFICATION]
    # The second call crossed 1000 and the third was cut off. The next turn then
    # got the fourth answer, a ceiling of its own, and nothing left from this one.
    assert len(provider.served) == 4
    assert next_errors == []
    assert next_final.status is SessionStatus.DONE
    assert next_final.text == "second answer"
    assert _reported_output(provider)["implementer"] == 1800


@pytest.mark.parametrize("counted_at", ["end", "start"])
def test_reviewer_output_counts_toward_the_same_ceiling(
    run_turns: Any, notes: Path, counted_at: str
) -> None:
    provider = _Provider(
        implementer=[_Call(300, [_review()])],
        reviewer=[
            _Call(400, [_read(notes)]),
            _Call(400, [_read(notes)]),
            _Call(400, [_text("still reading"), _read(notes)], held=True, after_mirrored=800),
        ],
        counted_at=counted_at,
    )

    [(final, errors), (next_final, next_errors)] = run_turns(provider, 2)

    assert final.status is SessionStatus.CLASSIFIED_FAILURE
    assert errors == [BUDGET_CLASSIFICATION]
    # 300 + 400 + 400 crossed 1000 at the reviewer's second call, and its third
    # was cut off. The next turn has a ceiling of its own.
    assert provider.served == ["implementer", *["reviewer"] * 3, "implementer"]
    assert next_errors == []
    assert next_final.status is SessionStatus.DONE
    assert _reported_output(provider) == {"implementer": 301, "reviewer": 800}


@pytest.mark.parametrize("counted_at", ["end", "start"])
def test_a_call_is_counted_once(run_turns: Any, notes: Path, counted_at: str) -> None:
    """Exactly the ceiling, over several blocks and both roles, is not over it.

    The run goes on from there, so counting any call twice would stop it.
    """

    provider = _Provider(
        implementer=[
            _Call(200, [_text("looking"), _read(notes), _read(notes)]),
            _Call(200, [_review()]),
            _Call(200, [_text("looking again"), _read(notes)]),
            _Call(100, [_text("all done")]),
        ],
        reviewer=[
            _Call(200, [_text("reading"), _read(notes)]),
            _Call(200, [_text("VERDICT: APPROVE")]),
        ],
        counted_at=counted_at,
    )

    [(final, errors)] = run_turns(provider, 1)

    assert errors == []
    assert final.status is SessionStatus.DONE
    assert final.text == "all done"
    assert _reported_output(provider) == {"implementer": 700, "reviewer": 400}


@pytest.mark.parametrize("counted_at", ["end", "start"])
def test_a_finished_answer_over_the_ceiling_is_kept(
    run_turns: Any, notes: Path, counted_at: str
) -> None:
    provider = _Provider(
        implementer=[_Call(600, [_read(notes)]), _Call(5000, [_text("all done")])],
        counted_at=counted_at,
    )

    [(final, errors)] = run_turns(provider, 1)

    assert errors == []
    assert final.status is SessionStatus.DONE
    assert final.text == "all done"


@pytest.mark.parametrize("counted_at", ["end", "start"])
def test_a_publication_requested_by_the_crossing_call_is_kept(
    run_turns: Any, notes: Path, counted_at: str
) -> None:
    publish = (PLATFORM_PUBLISH_TOOL_NAME, {"title": "Ship the acme change", "body": "Done."})
    provider = _Provider(
        implementer=[_Call(600, [_read(notes)]), _Call(5000, [publish])], counted_at=counted_at
    )

    [(final, errors)] = run_turns(provider, 1)

    assert errors == []
    assert final.status is SessionStatus.AWAITING_APPROVAL
    assert final.approval_granted_tool == PLATFORM_PUBLISH_TOOL_NAME
    assert provider.served == ["implementer", "implementer"]


def test_a_publication_is_kept_while_a_background_task_still_runs(
    run_turns: Any, notes: Path
) -> None:
    """The background work would wake the model again, so the run is stopped there.

    The stop must not cost the publication the run had already asked for.
    """

    background = (
        "Bash",
        {"command": "tail -f /dev/null", "description": "serve", "run_in_background": True},
    )
    publish = (PLATFORM_PUBLISH_TOOL_NAME, {"title": "Ship the acme change", "body": "Done."})
    provider = _Provider(implementer=[_Call(600, [background]), _Call(5000, [publish])])

    started = time.monotonic()
    [(final, errors), (next_final, next_errors)] = run_turns(provider, 2)

    assert time.monotonic() - started < 30, "a turn waited for the background task"
    assert errors == []
    assert final.status is SessionStatus.AWAITING_APPROVAL
    assert final.approval_granted_tool == PLATFORM_PUBLISH_TOOL_NAME
    # The next turn of the same session starts clean, with its own ceiling.
    assert next_errors == []
    assert next_final.status is SessionStatus.DONE
    assert next_final.text == "end"
