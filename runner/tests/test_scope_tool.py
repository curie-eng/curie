"""The ``propose_repair_scope`` platform tool (ADR 0299): the factory's policy stop.

An implementation run whose completion contract answers ``scope_check`` true
gets ``mcp__curie__propose_repair_scope``. Every HTTP case runs against a real
local aiohttp server that records what it received; the route answers are the
shapes ``POST /work-items/scope`` returns (apps/api/tests/test_factory_decision_scope.py).
"""

from __future__ import annotations

import asyncio
import contextlib
import json
from pathlib import Path
from typing import Any

import anyio
import jsonschema
import mcp.types as mcp_types
import pytest
from aiohttp import web
from aiohttp.test_utils import TestServer
from curie_runner.__main__ import build_runner
from curie_runner.approval import SCOPE_TOOL_NAME, is_platform_owned_tool
from curie_runner.completion_contract import (
    bind_completion_contract,
    parse_contract,
    sibling_urls,
)
from curie_runner.issue_read import CAPABILITY_HEADER, ISSUE_READ_TOKEN_ENV, ISSUE_READ_URL_ENV
from curie_runner.scope_tool import SCOPE_SCHEMA, scope_handler, scope_input_issues
from curie_runner.side_effects import (
    ARGUMENTS_WITHHELD_TOOLS,
    PLATFORM_IDEMPOTENT_TOOLS,
    PLATFORM_SIDE_EFFECTING_TOOLS,
    SideEffectClassifier,
)
from curie_runner.translate import _result_payload
from runner_boot_session import initialized_session
from test_completion_contract import (
    CAPABILITY,
    IMPLEMENTATION,
    ISSUE_READ_PATH,
    PROBE,
    RECOVERY,
    _Api,
    _boot,  # noqa: F401 - the autouse boot fixture of the sibling tests
    _boot_session,
    _config,
    _curie_tools,
    _ModelSession,
    _text,
)

SCOPE_PATH = "/work-items/scope"
GOVERNED = {**IMPLEMENTATION, "scope_check": True}
PATCH = (
    "diff --git a/apps/api/src/a.py b/apps/api/src/a.py\n"
    "index 1111111..2222222 100644\n"
    "--- a/apps/api/src/a.py\n"
    "+++ b/apps/api/src/a.py\n"
    "@@ -1 +1 @@\n"
    "-old\n"
    "+new\n"
)
REFERENCE = "D-0a1b2c3dv1"
PROCEED = {
    "outcome": "proceed",
    "reason": "policy",
    "effective": {"level": 3, "source": "override", "version": 1},
}
PENDING = {
    "outcome": "decision_pending",
    "decision": {
        "reference": REFERENCE,
        "required_level": 4,
        "effective_level": 3,
        "effective_source": "override",
        "offered": ["once", "always"],
    },
}


def _valid(**changes: Any) -> dict[str, Any]:
    return {
        "patch": PATCH,
        "category": "implementation",
        "evidence": ["the fix stays inside one module"],
        "required_level": 2,
        **changes,
    }


class _ScopeApi(_Api):
    """The contract api plus a recording ``scope`` route."""

    def __init__(
        self,
        contract: list[tuple[int, Any]] | None = None,
        *,
        answer: tuple[int, Any] = (200, PROCEED),
        drop: bool = False,
    ) -> None:
        super().__init__(contract)
        self.answer = answer
        self.drop = drop
        self.scope_calls: list[tuple[Any, str | None]] = []

    def app(self) -> web.Application:
        # The API reads a scope body of up to six times the patch bound (an
        # escaped patch grows in JSON); aiohttp's default stops at 1 MiB.
        app = web.Application(client_max_size=6 * 1024 * 1024 + 64 * 1024)
        for route in super().app().router.routes():
            assert route.resource is not None
            app.router.add_route(route.method, route.resource.canonical, route.handler)

        async def scope(request: web.Request) -> web.Response:
            self.scope_calls.append((await request.json(), request.headers.get(CAPABILITY_HEADER)))
            if self.drop:
                assert request.transport is not None
                request.transport.close()
                raise ConnectionResetError
            status, payload = self.answer
            return web.json_response(payload, status=status)

        app.router.add_post(SCOPE_PATH, scope)
        return app


def _propose(api: _ScopeApi, args: dict[str, Any], halts: list[str] | None = None) -> Any:
    async def go() -> dict[str, Any]:
        async with TestServer(api.app()) as server:
            handler = scope_handler(
                str(server.make_url(SCOPE_PATH)),
                CAPABILITY,
                on_pending=(lambda: halts.append("halt")) if halts is not None else None,
            )
            return await handler(args)

    return anyio.run(go)


# --- The contract flag and mounting -------------------------------------------------


def test_scope_check_is_read_only_from_exactly_true() -> None:
    assert parse_contract(GOVERNED).scope_check is True
    assert parse_contract(IMPLEMENTATION).scope_check is False
    for value in ("true", 1, None, {"on": True}):
        assert parse_contract({**IMPLEMENTATION, "scope_check": value}).scope_check is False
    # A publication recovery runs no model; the flag never applies to it.
    assert parse_contract({**RECOVERY, "scope_check": False}).scope_check is False


def test_the_binding_sets_the_handler_only_with_the_flag() -> None:
    async def bind(payload: dict[str, Any]) -> Any:
        api = _ScopeApi([(200, payload)])
        async with TestServer(api.app()) as server:
            return await bind_completion_contract(
                (str(server.make_url(ISSUE_READ_PATH)), CAPABILITY)
            )

    assert anyio.run(bind, GOVERNED).scope_handler is not None
    assert anyio.run(bind, IMPLEMENTATION).scope_handler is None
    assert anyio.run(bind, RECOVERY).scope_handler is None
    assert anyio.run(bind_completion_contract, None).scope_handler is None


def test_a_governed_contract_mounts_the_tool(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    session = _boot_session(monkeypatch, tmp_path, _ScopeApi([(200, GOVERNED)]))
    assert isinstance(session, _ModelSession)
    tools = _curie_tools(session.options)
    assert "propose_repair_scope" in tools
    assert "ask_questions" in tools


def test_an_ungoverned_contract_does_not_mount_the_tool(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    session = _boot_session(monkeypatch, tmp_path, _ScopeApi([(200, IMPLEMENTATION)]))
    assert isinstance(session, _ModelSession)
    tools = _curie_tools(session.options)
    assert "propose_repair_scope" not in tools
    assert "ask_questions" in tools


def test_without_the_capability_the_tool_is_not_mounted(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    api = _ScopeApi([(200, GOVERNED)])
    session = _boot_session(monkeypatch, tmp_path, api, issue_read_path=None)
    assert isinstance(session, _ModelSession)
    assert "propose_repair_scope" not in _curie_tools(session.options)
    assert api.contract_calls == []


def test_the_scope_route_sits_beside_the_issue_read_route() -> None:
    urls = sibling_urls("https://api.example:8443/v1/runner/work-items/issue-read")
    assert urls.scope == "https://api.example:8443/v1/runner/work-items/scope"


# --- Bounds ----------------------------------------------------------------------

VIOLATIONS: list[tuple[str, dict[str, Any]]] = [
    ("empty patch", _valid(patch="")),
    ("whitespace patch", _valid(patch=" \n")),
    ("large patch", _valid(patch="x" * (1024 * 1024 + 1))),
    ("two word category", _valid(category="shared contract")),
    ("upper case category", _valid(category="Implementation")),
    ("long category", _valid(category="c" * 65)),
    ("no evidence", _valid(evidence=[])),
    ("blank evidence", _valid(evidence=["  "])),
    ("long evidence", _valid(evidence=["e" * 501])),
    ("too much evidence", _valid(evidence=["e"] * 21)),
    ("level five", _valid(required_level=5)),
    ("level bool", _valid(required_level=True)),
    ("level word", _valid(required_level="high")),
    ("extra key", {**_valid(), "note": "x"}),
    ("missing level", {key: v for key, v in _valid().items() if key != "required_level"}),
]


@pytest.mark.parametrize(("label", "args"), VIOLATIONS, ids=[label for label, _ in VIOLATIONS])
def test_input_outside_the_bounds_is_refused_without_a_request(
    label: str, args: dict[str, Any]
) -> None:
    api = _ScopeApi()
    halts: list[str] = []
    result = _propose(api, args, halts)
    assert result["is_error"] is True
    assert "outside its bounds" in _text(result)
    assert api.scope_calls == []
    assert halts == []
    assert scope_input_issues(args)


EDGES: list[tuple[str, dict[str, Any]]] = [
    ("patch at the limit", _valid(patch="x" * (1024 * 1024))),
    ("category at the limit", _valid(category="c" * 64)),
    ("twenty evidence lines", _valid(evidence=["e" * 500] * 20)),
    ("level zero", _valid(required_level=0)),
    ("level four", _valid(required_level=4)),
    ("unknown level", _valid(required_level="unknown")),
]


@pytest.mark.parametrize(("label", "args"), EDGES, ids=[label for label, _ in EDGES])
def test_the_edge_values_are_accepted_and_sent(label: str, args: dict[str, Any]) -> None:
    api = _ScopeApi()
    result = _propose(api, args)
    assert "is_error" not in result
    assert scope_input_issues(args) == []
    assert api.scope_calls == [(args, CAPABILITY)]


# --- Answers ---------------------------------------------------------------------


def test_proceed_continues_without_a_halt() -> None:
    halts: list[str] = []
    result = _propose(_ScopeApi(answer=(200, PROCEED)), _valid(), halts)
    assert "is_error" not in result
    assert "publish this change" in _text(result)
    assert halts == []
    # No closing marker: the worker reads only a pending decision.
    assert _result_payload_of(result) is None


def test_decision_pending_halts_and_marks_the_result_for_the_worker() -> None:
    halts: list[str] = []
    result = _propose(_ScopeApi(answer=(200, PENDING)), _valid(), halts)
    assert "is_error" not in result
    text = _text(result)
    assert REFERENCE in text
    assert "session ends now" in text and "without opening a pull request" in text
    assert halts == ["halt"]
    assert _result_payload_of(result) == {"outcome": "decision_pending", "decision": REFERENCE}


def _result_payload_of(result: dict[str, Any]) -> dict[str, object] | None:
    """What the runner's translation records from this tool result's closing frame."""

    from claude_agent_sdk import ToolResultBlock

    block = ToolResultBlock(tool_use_id="toolu_scope", content=result["content"], is_error=None)
    payload, oversized = _result_payload(block)
    assert oversized is False
    return payload


@pytest.mark.parametrize(
    "answer",
    [
        (200, {"outcome": "something_else"}),
        (200, ["not", "an", "object"]),
        (503, {"detail": {"code": "scope_unavailable"}}),
        (409, {"detail": {"code": "request_not_running"}}),
        (409, {"detail": {"code": "not_governed"}}),
        (409, {"detail": {"code": "Bad Code!"}}),
        (404, {}),
    ],
    ids=["unknown-outcome", "not-an-object", "503", "409", "not-governed", "bad-code", "404"],
)
def test_every_other_answer_is_an_error_that_does_not_halt(answer: tuple[int, Any]) -> None:
    halts: list[str] = []
    result = _propose(_ScopeApi(answer=answer), _valid(), halts)
    assert result["is_error"] is True
    assert halts == []
    assert "Bad Code" not in _text(result)


def test_the_request_carries_the_capability_and_exactly_the_four_fields() -> None:
    api = _ScopeApi()
    _propose(api, _valid())
    [(body, token)] = api.scope_calls
    assert token == CAPABILITY
    assert body == _valid()


def test_a_transport_failure_asks_for_a_retry_and_never_names_the_endpoint() -> None:
    seen: list[str] = []

    async def go() -> dict[str, Any]:
        async with TestServer(_ScopeApi(drop=True).app()) as server:
            url = str(server.make_url(SCOPE_PATH))
            seen.append(url)
            return await scope_handler(url, CAPABILITY)(_valid())

    result = anyio.run(go)
    text = _text(result)
    assert result["is_error"] is True
    assert "Retry shortly" in text
    assert seen[0] not in text and "127.0.0.1" not in text and CAPABILITY not in text
    json.dumps(result)


def test_parallel_calls_reach_the_route_one_at_a_time() -> None:
    in_flight = 0
    most = 0
    overlapped = asyncio.Event()

    async def slow(request: web.Request) -> web.Response:
        nonlocal in_flight, most
        in_flight += 1
        most = max(most, in_flight)
        if in_flight > 1:
            overlapped.set()
        with contextlib.suppress(TimeoutError):
            await asyncio.wait_for(overlapped.wait(), timeout=0.5)
        in_flight -= 1
        return web.json_response(PROCEED)

    async def go() -> list[dict[str, Any]]:
        app = web.Application()
        app.router.add_post(SCOPE_PATH, slow)
        async with TestServer(app) as server:
            handler = scope_handler(str(server.make_url(SCOPE_PATH)), CAPABILITY)
            return list(await asyncio.gather(handler(_valid()), handler(_valid())))

    results = anyio.run(go)
    assert most == 1
    assert all(not result.get("is_error") for result in results)


# --- The halt a pending decision sets ------------------------------------------------


async def _bash_decisions(options: Any) -> list[dict[str, Any]]:
    decisions: list[dict[str, Any]] = []
    for matcher in options.hooks["PreToolUse"]:
        for callback in matcher.hooks:
            decisions.append(
                await callback(
                    {
                        "hook_event_name": "PreToolUse",
                        "tool_name": "Bash",
                        "tool_input": {"command": "git commit -am more"},
                    },
                    "toolu_after_scope",
                    {"signal": None},
                )
            )
    return decisions


def _stops(decision: dict[str, Any]) -> bool:
    output = decision.get("hookSpecificOutput") or {}
    return output.get("permissionDecision") == "deny" and decision.get("continue_") is False


@pytest.mark.parametrize(
    ("answer", "halts"),
    [((200, PENDING), True), ((200, PROCEED), False), ((503, {}), False)],
    ids=["decision_pending", "proceed", "503"],
)
def test_the_booted_session_stops_the_turn_after_a_pending_decision(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, answer: tuple[int, Any], halts: bool
) -> None:
    """``__main__`` hands the tool the question gate's halt: after
    ``decision_pending`` the session's own PreToolUse hooks stop the next call.
    Red without the halt wiring; ``proceed`` and a 503 stop nothing."""

    workspace = tmp_path / "workspace"
    (workspace / ".git").mkdir(parents=True)
    api = _ScopeApi([(200, GOVERNED)], answer=answer)

    async def go() -> tuple[list[dict[str, Any]], list[dict[str, Any]], dict[str, Any]]:
        async with TestServer(api.app()) as server:
            monkeypatch.setenv(ISSUE_READ_URL_ENV, str(server.make_url(ISSUE_READ_PATH)))
            monkeypatch.setenv(ISSUE_READ_TOKEN_ENV, CAPABILITY)
            runner = build_runner(_config(tmp_path), mcp_capability=PROBE, workspace_path=workspace)
            session = await initialized_session(runner)
            assert isinstance(session, _ModelSession)
            before = await _bash_decisions(session.options)
            entry = session.options.mcp_servers["curie"]["instance"].get_request_handler(
                "tools/call"
            )
            assert entry is not None
            called = await entry.handler(
                None,
                mcp_types.CallToolRequestParams(name="propose_repair_scope", arguments=_valid()),
            )
            after = await _bash_decisions(session.options)
            return before, after, called.model_dump()

    before, after, called = anyio.run(go)

    assert len(api.scope_calls) == 1
    assert not any(_stops(decision) for decision in before)
    assert any(_stops(decision) for decision in after) is halts


# --- Classification --------------------------------------------------------------


def test_the_tool_is_side_effecting_platform_owned_and_withholds_its_patch() -> None:
    assert SCOPE_TOOL_NAME == "mcp__curie__propose_repair_scope"
    assert SCOPE_TOOL_NAME in PLATFORM_SIDE_EFFECTING_TOOLS
    assert SCOPE_TOOL_NAME in ARGUMENTS_WITHHELD_TOOLS
    assert not PLATFORM_SIDE_EFFECTING_TOOLS & PLATFORM_IDEMPOTENT_TOOLS
    assert SideEffectClassifier(readonly_tools={SCOPE_TOOL_NAME}).is_side_effecting(SCOPE_TOOL_NAME)
    assert is_platform_owned_tool(SCOPE_TOOL_NAME, state_server_mounted=False)


# --- SDK MCP schema validation and string level normalization ----------------------

_LEVEL_MESSAGE = (
    'required_level must be an integer from 0 to 4 (for example 1, not "1"), or the string unknown'
)


async def _governed_mcp_call(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    api: _ScopeApi,
    args: dict[str, Any],
) -> tuple[dict[str, Any], dict[str, Any]]:
    """List and call ``propose_repair_scope`` through the SDK's MCP handlers."""

    workspace = tmp_path / "workspace"
    (workspace / ".git").mkdir(parents=True, exist_ok=True)
    async with TestServer(api.app()) as server:
        monkeypatch.setenv(ISSUE_READ_URL_ENV, str(server.make_url(ISSUE_READ_PATH)))
        monkeypatch.setenv(ISSUE_READ_TOKEN_ENV, CAPABILITY)
        runner = build_runner(_config(tmp_path), mcp_capability=PROBE, workspace_path=workspace)
        session = await initialized_session(runner)
        assert isinstance(session, _ModelSession)
        instance = session.options.mcp_servers["curie"]["instance"]
        list_entry = instance.get_request_handler("tools/list")
        assert list_entry is not None
        listed = await list_entry.handler(None, mcp_types.PaginatedRequestParams())
        scope_tool = next(
            tool
            for tool in listed.model_dump(by_alias=True)["tools"]
            if tool["name"] == "propose_repair_scope"
        )
        call_entry = instance.get_request_handler("tools/call")
        assert call_entry is not None
        called = await call_entry.handler(
            None,
            mcp_types.CallToolRequestParams(name="propose_repair_scope", arguments=args),
        )
        return scope_tool, called.model_dump(by_alias=True)


@pytest.mark.parametrize("field", ["tool", "required_level"])
def test_mcp_scope_descriptions_explain_required_level(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, field: str
) -> None:
    tool, _ = anyio.run(
        _governed_mcp_call, monkeypatch, tmp_path, _ScopeApi([(200, GOVERNED)]), _valid()
    )
    description = (
        tool["description"]
        if field == "tool"
        else tool["inputSchema"]["properties"]["required_level"]["description"]
    )
    assert description is not None
    definitions = {
        "0 Off": ("no automatic repair",),
        "1 Supervised": ("investigate and plan", "person", "engineering change"),
        "2 Guided": ("`implementation`", "implementation details", "ordinary local test fixes"),
        "3 Trusted": ("`service_structure`", "structure within one service"),
        "4 Autonomous": ("`shared_contract`", "known shared service contracts"),
    }
    missing = [
        level
        for level, terms in definitions.items()
        if not any(
            line.startswith(level) and all(term in line for term in terms)
            for line in description.splitlines()
        )
    ]
    assert missing == []
    assert "Architecture always requires a person" in description
    assert "Use `unknown` only when you cannot determine the kind of change" in description
    assert "`unknown` always stops for a person" in description


def test_string_required_level_is_normalized_to_integer_through_sdk_mcp(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """A string level ``"0"``..``"4"`` (with optional surrounding whitespace)
    passes SDK jsonschema validation and posts an integer to the API."""

    for raw_level, expected_level in [("1", 1), (" 1 ", 1), ("\t0\n", 0), ("4", 4)]:
        args = _valid(required_level=raw_level)
        api = _ScopeApi([(200, GOVERNED)], answer=(200, PROCEED))
        tool, called = anyio.run(_governed_mcp_call, monkeypatch, tmp_path, api, args)
        jsonschema.validate(instance=args, schema=tool["inputSchema"])
        assert called.get("isError") is False
        assert "publish this change" in _text(called)
        assert len(api.scope_calls) == 1
        sent_body, token = api.scope_calls[0]
        assert token == CAPABILITY
        assert type(sent_body["required_level"]) is int
        assert sent_body["required_level"] == expected_level
        assert args["required_level"] == raw_level
        assert scope_input_issues(args) == []


@pytest.mark.parametrize(
    "bad_level",
    ["5", "one", 1.5, 5, -1, True, " unknown ", "unknown\n", "12", "", "   "],
    ids=[
        "five-str",
        "word",
        "float",
        "five-int",
        "neg",
        "bool",
        "ws-unknown",
        "nl-unknown",
        "two-digits",
        "empty",
        "spaces",
    ],
)
def test_invalid_required_level_is_rejected_with_plain_message(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, bad_level: Any
) -> None:
    """Invalid levels fail the SDK schema without reporting only ``['unknown']``
    and surface the plain guidance message through MCP ``tools/call`` and the
    handler alike."""

    args = _valid(required_level=bad_level)
    with pytest.raises(jsonschema.ValidationError) as exc_info:
        jsonschema.validate(instance=args, schema=SCOPE_SCHEMA)
    assert "not one of ['unknown']" not in exc_info.value.message

    api = _ScopeApi([(200, GOVERNED)], answer=(200, PROCEED))
    tool, called = anyio.run(_governed_mcp_call, monkeypatch, tmp_path, api, args)
    assert tool["inputSchema"] == SCOPE_SCHEMA
    assert called.get("isError") is True
    text = _text(called)
    assert _LEVEL_MESSAGE in text
    assert "['unknown']" not in text
    assert api.scope_calls == []

    assert scope_input_issues(args) == [_LEVEL_MESSAGE]
    direct = _propose(_ScopeApi(), args)
    assert direct["is_error"] is True
    assert _LEVEL_MESSAGE in _text(direct)


@pytest.mark.parametrize("level", [0, 1, 2, 3, 4, "unknown"])
def test_unknown_and_integer_levels_behave_as_before(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, level: Any
) -> None:
    args = _valid(required_level=level)
    api = _ScopeApi([(200, GOVERNED)], answer=(200, PROCEED))
    tool, called = anyio.run(_governed_mcp_call, monkeypatch, tmp_path, api, args)
    jsonschema.validate(instance=args, schema=tool["inputSchema"])
    assert called.get("isError") is False
    assert "publish this change" in _text(called)
    assert len(api.scope_calls) == 1
    sent_body, _ = api.scope_calls[0]
    assert sent_body["required_level"] == level
    assert type(sent_body["required_level"]) is type(level)


def test_integral_float_required_level_is_normalized_to_integer_through_sdk_mcp(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """Integral floats ``0.0``..``4.0`` pass Draft 2020-12 integer validation
    and normalize to ``int`` before hitting the API."""

    for raw_level, expected_level in [(1.0, 1), (4.0, 4), (-0.0, 0)]:
        args = _valid(required_level=raw_level)
        api = _ScopeApi([(200, GOVERNED)], answer=(200, PROCEED))
        tool, called = anyio.run(_governed_mcp_call, monkeypatch, tmp_path, api, args)
        jsonschema.Draft202012Validator(tool["inputSchema"]).validate(args)
        assert called.get("isError") is False
        assert len(api.scope_calls) == 1
        sent_body, _ = api.scope_calls[0]
        assert type(sent_body["required_level"]) is int
        assert sent_body["required_level"] == expected_level
        assert args["required_level"] == raw_level
        assert type(args["required_level"]) is float


def test_schema_and_handler_agree_on_required_level_acceptance() -> None:
    validator = jsonschema.Draft202012Validator(SCOPE_SCHEMA)
    samples: list[Any] = [
        0,
        1,
        2,
        3,
        4,
        0.0,
        -0.0,
        1.0,
        2.0,
        4.0,
        "0",
        "1",
        " 1 ",
        "\t4\n",
        "unknown",
        "5",
        "one",
        1.5,
        5.0,
        -1.0,
        5,
        -1,
        True,
        False,
        None,
        " unknown ",
        "unknown\n",
        "12",
        "-1",
        "+1",
        "",
        "   ",
    ]
    for sample in samples:
        args = _valid(required_level=sample)
        assert validator.is_valid(args) == (scope_input_issues(args) == []), sample
