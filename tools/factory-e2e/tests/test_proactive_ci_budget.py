"""Exercise the real Messages relay with an offline recording upstream."""

import json
import sqlite3
import sys
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Event, Thread
from urllib.error import HTTPError
from urllib.request import Request, urlopen

import proactive_ci_budget
import pytest
from proactive_ci_budget import (
    BudgetRefusal,
    RelayRoute,
    Reservation,
    SessionBudget,
    relay_server,
    reserve_session,
)
from proactive_ci_observation import FixtureTarget, Unverified
from proactive_ci_relay_live import Rehearsal, probe_model, relay_source, running_relay

_TABLE = """CREATE TABLE reservation (
    slot INTEGER PRIMARY KEY CHECK(slot BETWEEN 1 AND 3),
    purpose TEXT NOT NULL,
    candidate TEXT NOT NULL,
    reserved_utc TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
    token_limit INTEGER NOT NULL CHECK(token_limit BETWEEN 1 AND 8192)
);"""
_UPDATE_GUARD = """CREATE TRIGGER reject_changes BEFORE UPDATE ON reservation
BEGIN SELECT RAISE(ABORT, 'append only'); END;"""
_DELETE_GUARD = """CREATE TRIGGER reject_removals BEFORE DELETE ON reservation
BEGIN SELECT RAISE(ABORT, 'append only'); END;"""


def test_oversized_reservation_is_refused_before_opening_the_ledger(tmp_path):
    absent = tmp_path / "unused.sqlite3"
    with pytest.raises(BudgetRefusal, match="invalid_session_reservation"):
        reserve_session(absent, "a" * 40, "fixture rehearsal", 8193)
    assert not absent.exists()


@pytest.mark.parametrize(
    ("table", "guards"),
    [
        ("", ""),
        (
            _TABLE.replace("reserved_utc TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,", ""),
            _UPDATE_GUARD + _DELETE_GUARD,
        ),
        (_TABLE, _UPDATE_GUARD),
        (_TABLE, _DELETE_GUARD),
        (_TABLE, _UPDATE_GUARD.replace("BEGIN", "WHEN 0 BEGIN") + _DELETE_GUARD),
    ],
    ids=(
        "missing-table",
        "missing-column",
        "missing-delete-guard",
        "missing-update-guard",
        "inert-guard",
    ),
)
def test_invalid_ledger_is_refused_before_a_slot_is_written(tmp_path, table, guards):
    ledger = tmp_path / "fixture.sqlite3"
    with closing(sqlite3.connect(ledger)) as db:
        db.executescript(table + guards)
        before = list(db.iterdump())
        with pytest.raises(BudgetRefusal, match="invalid_session_ledger_schema"):
            reserve_session(ledger, "a" * 40, "fixture rehearsal", 8192)
        assert list(db.iterdump()) == before


def test_valid_ledger_appends_and_keeps_the_existing_reservation(tmp_path):
    ledger = tmp_path / "fixture.sqlite3"
    with closing(sqlite3.connect(ledger)) as db:
        db.executescript(_TABLE + _UPDATE_GUARD + _DELETE_GUARD)
        with pytest.raises(BudgetRefusal, match="authorized_slot_unavailable"):
            reserve_session(ledger, "a" * 40, "wrong slot", 8192, expected_slot=2)
        first = reserve_session(ledger, "a" * 40, "first fixture rehearsal", 8192)
        second = reserve_session(ledger, "b" * 40, "second fixture rehearsal", 8)
        assert (first.slot, second.slot) == (1, 2)
        assert db.execute(
            "SELECT slot, purpose, candidate, token_limit FROM reservation ORDER BY slot"
        ).fetchall() == [
            (1, "first fixture rehearsal", "a" * 40, 8192),
            (2, "second fixture rehearsal", "b" * 40, 8),
        ]
        with pytest.raises(sqlite3.IntegrityError, match="append only"):
            db.execute("UPDATE reservation SET token_limit=1 WHERE slot=1")
        with pytest.raises(sqlite3.IntegrityError, match="append only"):
            db.execute("DELETE FROM reservation WHERE slot=1")


@contextmanager
def serving(server: ThreadingHTTPServer) -> Iterator[str]:
    thread = Thread(target=server.serve_forever, kwargs={"poll_interval": 0.01})
    thread.start()
    try:
        yield f"http://127.0.0.1:{server.server_port}"
    finally:
        server.shutdown()
        thread.join()
        server.server_close()


def invoke(url: str, maximum: int, label: str, **extra):
    payload = {
        "model": "fixture-model",
        "max_tokens": maximum,
        "messages": [{"role": "user", "content": label}],
        **extra,
    }
    request = Request(
        url + "/v1/messages",
        data=json.dumps(payload).encode(),
        headers={"X-Api-Key": "fixture-credential"},
    )
    try:
        with urlopen(request, timeout=5) as response:
            return response.status, response.read()
    except HTTPError as error:
        return error.code, error.read()


@contextmanager
def upstream_server(send, *, owned_by="anthropic"):
    seen = []

    class Upstream(BaseHTTPRequestHandler):
        def do_GET(self):
            if self.path != "/v1/models" or self.headers.get("X-Api-Key") != "upstream-fixture":
                self.send_error(401)
                return
            self.send_response(200)
            self.end_headers()
            model = {"id": "fixture-model"}
            if owned_by is not None:
                model["owned_by"] = owned_by
            self.wfile.write(json.dumps({"data": [model]}).encode())

        def do_POST(self):
            request = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            label = request["messages"][0]["content"]
            seen.append((label, request["max_tokens"]))
            kind, response = send(label, request["max_tokens"])
            self.send_response(200)
            self.send_header("Content-Type", kind)
            self.end_headers()
            self.wfile.write(response)

    with serving(ThreadingHTTPServer(("127.0.0.1", 0), Upstream)) as upstream:
        yield upstream, seen


@contextmanager
def relay(budget, send):
    with upstream_server(send) as (upstream, seen):
        route = RelayRoute.from_config(
            {"base_url": upstream, "allowed_models": ["fixture-model"]},
            "fixture-credential",
        )
        with serving(relay_server(("127.0.0.1", 0), route, budget)) as base:
            yield base, seen


def message(output):
    return "application/json", json.dumps({"usage": {"output_tokens": output}}).encode()


def test_second_generation_is_clamped_before_the_upstream_can_start():
    budget = SessionBudget(10)
    with relay(budget, lambda label, maximum: message(4 if label == "first" else maximum)) as live:
        base, seen = live
        assert invoke(base, 6, "first")[0] == 200
        assert invoke(base, 8, "next")[0] == 200
        status, body = invoke(base, 8, "third")
        assert status == 429
        assert json.loads(body)["error"]["message"] == "output_budget_exhausted"
        assert seen == [("first", 6), ("next", 6)]
    result = budget.finish()
    assert result["observed_output_tokens"] == 10
    assert result["charged_output_allowance"] == 10


def test_parallel_calls_cannot_reserve_the_same_output():
    admitted = Event()
    release = Event()

    def send(label, maximum):
        if label == "held":
            admitted.set()
            assert release.wait(3)
        return message(maximum)

    budget = SessionBudget(10)
    with relay(budget, send) as (base, seen), ThreadPoolExecutor(max_workers=2) as executor:
        first = executor.submit(invoke, base, 6, "held")
        try:
            assert admitted.wait(3)
            assert invoke(base, 8, "parallel")[0] == 200
            assert invoke(base, 1, "denied")[0] == 429
        finally:
            release.set()
        assert first.result()[0] == 200
        assert seen == [("held", 6), ("parallel", 4)]
    assert budget.finish()["observed_output_tokens"] == 10


@pytest.mark.parametrize("complete", (True, False))
def test_retry_uses_remaining_output_after_stream_receipt(complete):
    def send(label, maximum):
        if label == "retry":
            return message(maximum)
        event = b'data: {"type":"message_delta","usage":{"output_tokens":2}}\n\n'
        if complete:
            event += b'data: {"type":"message_stop"}\n\n'
        return "text/event-stream", event

    budget = SessionBudget(10)
    with relay(budget, send) as (base, seen):
        assert invoke(base, 7, "first", stream=True)[0] == 200
        assert invoke(base, 9, "retry")[0] == 200
        assert seen == [("first", 7), ("retry", 8 if complete else 3)]
    result = budget.finish()
    assert result["remaining_output_allowance"] == 0
    assert result["charged_output_allowance"] == 10
    assert result["charged_unknown_output"] == (0 if complete else 7)


def test_definitive_usage_allows_more_calls_in_the_same_reserved_slot(tmp_path):
    ledger = tmp_path / "fixture.sqlite3"
    with closing(sqlite3.connect(ledger)) as db:
        db.executescript(_TABLE + _UPDATE_GUARD + _DELETE_GUARD)
        reservation = reserve_session(ledger, "a" * 40, "fixture repair", 10)
        budget = reservation.open_relay(tmp_path)
        with relay(budget, lambda _label, maximum: message(min(2, maximum))) as (base, seen):
            for index in range(5):
                assert invoke(base, 6, str(index))[0] == 200
            assert invoke(base, 6, "too late")[0] == 429
            assert seen == [(str(n), limit) for n, limit in enumerate((6, 6, 6, 4, 2))]
        result = budget.finish()
        assert result["observed_output_tokens"] == result["charged_output_allowance"] == 10
        assert db.execute("SELECT slot, token_limit FROM reservation").fetchall() == [(1, 10)]


@pytest.mark.parametrize("owned_by", ("another-provider", None))
def test_model_probe_refuses_a_matching_id_without_anthropic_ownership(owned_by):
    with upstream_server(None, owned_by=owned_by) as (upstream, seen):
        route = RelayRoute(
            upstream, "fixture-model", "fixture-credential", {"X-Api-Key": "upstream-fixture"},
        )
        with pytest.raises(Unverified, match="live_route_authentication_unverified"):
            probe_model(route)
        assert seen == []


@pytest.mark.parametrize("contents", (None, "", "def broken("))
def test_rehearsal_refuses_unusable_driver_source(tmp_path, monkeypatch, contents):
    source = tmp_path / "proactive_ci_budget.py"
    if contents is not None:
        source.write_text(contents)
    monkeypatch.setattr(proactive_ci_budget, "__file__", str(source))
    with pytest.raises(Unverified, match="live_relay_source_unavailable"):
        relay_source()


def test_failed_relay_load_leaves_rehearsal_ledger_untouched(tmp_path, monkeypatch):
    from proactive_ci_live import live_repair

    target = FixtureTarget(
        repository="acme-corp/acme-fixture",
        repository_id=701,
        ref="main",
        head_sha="b" * 40,
        wrapper_workflow_id=711,
        child_workflow_id=712,
        cron="7,22,37,52 * * * *",
        job="UI",
        test_step="Unit tests (vitest)",
        assertion="one hundred centimeters is one meter",
        wrapper_run_id=801,
    )
    ledger = tmp_path / "fixture.sqlite3"
    key = tmp_path / "fixture-key"
    approval = tmp_path / "approval.json"
    candidate = "a" * 40
    namespace = "test-acme-fixture"
    model = "claude-fixture"
    endpoint = "https://example.com"
    key.write_text("fixture-key")
    approval.write_text(json.dumps({
        "candidate": candidate,
        "repository_id": target.repository_id,
        "namespace": namespace,
        "issue_number": 9,
        "slot": 1,
        "model": model,
        "base_url": endpoint,
        "max_tokens": 4,
        "token_limit": 10,
    }))
    config = {
        "sandbox_npm_egress": True,
        "ledger": str(ledger),
        "fixture": {"repository_id": target.repository_id},
        "install": {"namespace": namespace},
        "repair": {
            "slot": 1, "issue_number": 9, "token_limit": 10,
            "authorization_ref": str(approval),
            "route": {
                "base_url": endpoint, "allowed_models": [model],
                "upstream_header_refs": {"X-Api-Key": str(key)},
                "max_tokens": 4, "stream_only": True,
            },
        },
    }
    monkeypatch.setattr(proactive_ci_budget, "__file__", str(tmp_path / "missing_relay.py"))
    with closing(sqlite3.connect(ledger)) as db:
        db.executescript(_TABLE + _UPDATE_GUARD + _DELETE_GUARD)
        with pytest.raises(Unverified, match="live_relay_source_unavailable"):
            live_repair(config, target, candidate, tmp_path)
        assert db.execute("SELECT slot FROM reservation").fetchall() == []
    assert not (tmp_path / "sessions").exists()


def test_live_relay_process_refuses_non_streaming_before_forwarding(tmp_path):
    def reply(_label, _maximum):
        return "text/event-stream", (
            b'data: {"type":"content_block_start","content_block":{"type":"tool_use"}}\n\n'
            b'data: {"type":"message_delta","usage":{"output_tokens":1}}\n\n'
            b'data: {"type":"message_stop"}\n\n'
        )

    ledger = tmp_path / "fixture.sqlite3"
    with closing(sqlite3.connect(ledger)) as db:
        db.executescript(_TABLE + _UPDATE_GUARD + _DELETE_GUARD)
    with upstream_server(reply) as (upstream, seen):
        route = RelayRoute(
            upstream, "fixture-model", "fixture-credential", {"X-Api-Key": "upstream-fixture"},
            max_tokens=3, stream_only=True,
        )
        probe_model(route)
        config = Rehearsal(route, token_limit=4, slot=1, issue_number=9)
        reservation = reserve_session(ledger, "a" * 40, "fixture repair", 4, expected_slot=1)
        with running_relay([sys.executable, "-c", relay_source()], config, reservation, tmp_path,
                           host="127.0.0.1", port=0) as (port, summary):
            base = f"http://127.0.0.1:{port}"
            for stream in ({}, {"stream": False}):
                status, response = invoke(base, 6, "non-streaming", **stream)
                assert status == 400
                assert json.loads(response)["error"]["message"] == "stream_required"
                assert seen == []
            for label in ("first", "second", "third", "fourth"):
                assert invoke(base, 6, label, stream=True)[0] == 200
            assert invoke(base, 6, "too late", stream=True)[0] == 429
            assert seen == [("first", 3), ("second", 3), ("third", 2), ("fourth", 1)]
    assert summary["observed_output_tokens"] == 4
    assert summary["observed_tool_uses"] == 4
    assert summary["charged_unknown_output"] == 0
    assert summary["charged_output_allowance"] == 4
    assert json.loads((tmp_path / "sessions/1/termination.json").read_text()) == summary


def test_server_side_helper_is_refused_before_upstream():
    budget = SessionBudget(10)
    with relay(budget, lambda _label, maximum: message(maximum)) as (base, seen):
        assert invoke(base, 3, "helper", tools=[{"type": "web_search", "name": "search"}])[0] == 400
        assert seen == []
        helper = {"name": "local_read", "input_schema": {"type": "object"}}
        assert invoke(base, 3, "local-tool", tools=[helper])[0] == 200
        assert seen == [("local-tool", 3)]


def test_session_cannot_restart_with_a_fresh_allowance(tmp_path):
    reservation = Reservation(1, "a" * 40, 10)
    budget = reservation.open_relay(tmp_path)
    budget.charge(4)
    with pytest.raises(BudgetRefusal, match="session_already_started"):
        reservation.open_relay(tmp_path)
    summary = budget.finish()
    assert summary["in_flight_output_allowance"] == 4
    assert summary["charged_unknown_output"] == 4
    evidence = json.loads((tmp_path / "sessions/1/termination.json").read_text())
    assert evidence["remaining_output_allowance"] == 6


def test_native_runner_route_clamps_the_next_model_request(tmp_path, monkeypatch):
    import os

    import anyio
    from claude_agent_sdk import PermissionResultDeny, ResultMessage
    from curie_runner.adapter import ClaudeAgentSession, build_options
    from curie_runner.sdk_auth import resolve_sdk_env

    # The candidate uses the SDK base URL seam. All other HTTP destinations in
    # this test get an unreachable proxy, and the only credential is synthetic.
    for name in tuple(os.environ):
        if name.startswith(("ANTHROPIC_", "CLAUDE_", "CURIE_MODEL_", "AWS_", "AZURE_")):
            monkeypatch.delenv(name, raising=False)
    home = tmp_path / "home"
    home.mkdir()
    for name, value in {
        "HOME": str(home),
        "CLAUDE_CONFIG_DIR": str(home / "config"),
        "CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC": "1",
        "CLAUDE_CODE_MAX_OUTPUT_TOKENS": "6",
        "HTTP_PROXY": "http://127.0.0.1:1",
        "HTTPS_PROXY": "http://127.0.0.1:1",
        "NO_PROXY": "127.0.0.1,localhost",
    }.items():
        monkeypatch.setenv(name, value)

    def reply(label, maximum):
        output = 2 if len(seen) == 1 else maximum
        assert output <= maximum
        events = [
            {
                "type": "message_start",
                "message": {
                    "id": f"msg_fixture_{len(seen)}",
                    "role": "assistant",
                    "type": "message",
                    "model": "fixture-model",
                    "content": [],
                    "stop_reason": None,
                    "stop_sequence": None,
                    "usage": {"input_tokens": 1, "output_tokens": 0},
                },
            },
            {
                "type": "content_block_start",
                "index": 0,
                "content_block": {"type": "text", "text": ""},
            },
            {
                "type": "content_block_delta",
                "index": 0,
                "delta": {"type": "text_delta", "text": "Observed."},
            },
            {"type": "content_block_stop", "index": 0},
            {
                "type": "message_delta",
                "delta": {"stop_reason": "end_turn", "stop_sequence": None},
                "usage": {"output_tokens": output},
            },
            {"type": "message_stop"},
        ]
        return "text/event-stream", "".join(
            f"event: {event['type']}\ndata: {json.dumps(event)}\n\n" for event in events
        ).encode()

    async def two_turns(options):
        session = ClaudeAgentSession(options)
        try:
            with anyio.fail_after(12):
                await session.connect()
                native_sessions = set()
                for prompt in ("Read the first value.", "Read the second value."):
                    await session.query(prompt)
                    results = [
                        value
                        async for value in session.receive_turn()
                        if isinstance(value, ResultMessage)
                    ]
                    assert len(results) == 1
                    assert not results[0].is_error
                    native_sessions.add(results[0].session_id)
                assert len(native_sessions) == 1
        finally:
            await session.close()

    async def deny_tools(*args):
        return PermissionResultDeny(message="This route proof has no tools.")

    budget = SessionBudget(10)
    with relay(budget, reply) as (base, seen):
        boot = {"CURIE_MODEL_BASE_URL": base, "CURIE_CREDENTIALS": "fixture-credential"}
        options = build_options(
            plugins=[],
            model="fixture-model",
            system_prompt="Use the fixture values.",
            max_turns=1,
            max_budget_usd=None,
            resume=None,
            cwd=str(tmp_path),
            web_search_enabled=False,
            can_use_tool=deny_tools,
            env=resolve_sdk_env(boot),
        )
        anyio.run(two_turns, options)
        assert [ceiling for _, ceiling in seen] == [6, 6]
    result = budget.finish()
    assert result["observed_output_tokens"] == result["charged_output_allowance"] == 8


@pytest.mark.parametrize("models", [[], ["fixture-*"], ["fixture-model-high"], ["one", "two"]])
def test_relay_requires_one_exact_model_from_config(models):
    with pytest.raises(BudgetRefusal, match="invalid_model_allowlist"):
        RelayRoute.from_config(
            {"base_url": "http://127.0.0.1:1", "allowed_models": models},
            "fixture-credential",
        )


def test_relay_refuses_a_different_model_before_upstream():
    budget = SessionBudget(10)
    with relay(budget, lambda _label, maximum: message(maximum)) as (base, seen):
        status, body = invoke(base, 3, "model override", model="other-model")
        assert status == 400
        assert json.loads(body)["error"]["message"] == "model_not_allowed"
        assert seen == []
        assert invoke(base, 3, "accepted")[0] == 200
        assert seen == [("accepted", 3)]
