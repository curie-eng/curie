"""The per-session tool call and result log of a live or scripted model session."""

import json
import socket
import sqlite3
import stat
import sys
from contextlib import closing, contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Thread
from urllib.request import Request, urlopen

import proactive_ci_capture
import proactive_ci_relay_live
import pytest
from proactive_ci_budget import RelayRoute, SessionBudget, relay_server, reserve_session
from proactive_ci_capture import (
    RESULT_LIMIT,
    TurnCapture,
    redact,
    secret_values,
    truncate,
    write_capture,
)
from proactive_ci_relay_live import (
    GATE_SOURCE,
    Rehearsal,
    relay_source,
    running_relay,
    running_scripted_model,
    store_capture,
)

_LEDGER = """CREATE TABLE reservation (
    slot INTEGER PRIMARY KEY CHECK(slot BETWEEN 1 AND 3),
    purpose TEXT NOT NULL,
    candidate TEXT NOT NULL,
    reserved_utc TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
    token_limit INTEGER NOT NULL CHECK(token_limit BETWEEN 1 AND 8192)
);
CREATE TRIGGER reject_changes BEFORE UPDATE ON reservation
BEGIN SELECT RAISE(ABORT, 'append only'); END;
CREATE TRIGGER reject_removals BEFORE DELETE ON reservation
BEGIN SELECT RAISE(ABORT, 'append only'); END;"""


def _fake(prefix: str, body: str = "A1b2C3d4E5f6G7h8I9j0K1l2M3n4O5p6") -> str:
    # Built at runtime so no credential-shaped literal sits in the source.
    return prefix + body


# ---------------------------------------------------------------- redaction


@pytest.mark.parametrize(
    "secret",
    [
        _fake("ghp_"),
        _fake("ghs_"),
        _fake("gho_"),
        _fake("github_pat_", "11ABCDEFG0abcdefghij_klmnopqrstuvwxyz0123456789"),
        _fake("xoxb-", "123456789012-abcdefABCDEF"),
        _fake("xoxp-", "123456789012-abcdefABCDEF"),
        _fake("xapp-", "1-A0123456789-0123456789-abcdef"),
        _fake("sk-ant-", "api03-abcdefghijklmnop_QRSTUV-wxyz"),
    ],
)
def test_redact_credential_shapes(secret):
    text = f"git clone https://x-access-token:{secret}@host/r.git; echo {secret}"
    out = redact(text)
    assert secret not in out and secret[:12] not in out
    assert out.count("[REDACTED]") == 2


def test_redact_bearer_headers():
    bearer, plain = "abcdef0123456789xyz", "plainvalue1"
    out = redact(f"headers: 'Authorization: Bearer {bearer}' and 'X-Api-Key: {plain}'")
    assert bearer not in out and plain not in out
    assert "Authorization: [REDACTED]" in out and "X-Api-Key: [REDACTED]" in out
    assert "Bearer [REDACTED]" in redact(f"sent Bearer {bearer} here")


def test_redact_env_values_ending_in_token_key_or_secret():
    env = {
        "DEPLOY_TOKEN": "value-one-1234",
        "SOME_API_KEY": "value-two-5678",
        "client_secret": "value-three-90",
        "PATH": "/usr/bin:/bin",
        "TOKEN_COUNT": "value-four-111",
        "SHORT_KEY": "1",
    }
    values = secret_values(env, extra=["extra-route-token"])
    out = redact(
        "a value-one-1234 b value-two-5678 c value-three-90 d value-four-111 "
        "e extra-route-token f /usr/bin:/bin g 1",
        values,
    )
    for gone in ("value-one-1234", "value-two-5678", "value-three-90", "extra-route-token"):
        assert gone not in out
    # Names not ending in TOKEN, KEY or SECRET, and values too short to hide, stay readable.
    assert "value-four-111" in out and "/usr/bin:/bin" in out and " g 1" in out


# --------------------------------------------------------------- truncation


def test_truncation_keeps_head_and_tail_within_8kb():
    text = "HEAD" + "m" * 40000 + "TAIL"
    cut, original = truncate(text)
    assert original == len(text)
    assert len(cut.encode()) <= RESULT_LIMIT == 8192
    assert cut.startswith("HEAD") and cut.endswith("TAIL") and "truncated" in cut
    assert truncate("short") == ("short", None)
    assert truncate("x" * RESULT_LIMIT) == ("x" * RESULT_LIMIT, None)


def test_truncation_counts_bytes_not_characters():
    cut, original = truncate("é" * 6000)
    assert original == 12000 and len(cut.encode()) <= RESULT_LIMIT


def test_redaction_precedes_truncation_so_a_cut_never_leaves_part_of_a_token():
    token = _fake("ghp_")
    # Place the token across the byte where the head is cut.
    head_end = RESULT_LIMIT // 2
    text = "x" * (head_end - 8) + token + "y" * 20000
    cut, _ = truncate(redact(text))
    assert "ghp_" not in cut


def test_oversized_result_is_cut_in_the_file_and_marked(tmp_path):
    capture = TurnCapture(1)
    turn = capture.begin({"messages": [{"role": "user", "content": "go"}]})
    turn.message({"content": [{"type": "tool_use", "id": "t1", "name": "Bash", "input": {}}]})
    turn.done()
    capture.begin(
        {
            "messages": [
                {"role": "user", "content": "go"},
                {"role": "assistant", "content": []},
                {
                    "role": "user",
                    "content": [
                        {
                            "type": "tool_result",
                            "tool_use_id": "t1",
                            "content": "S" + "m" * 50000 + "E",
                        }
                    ],
                },
            ]
        }
    ).done()
    path = tmp_path / "capture.jsonl"
    write_capture(path, capture.lines())
    result = json.loads(path.read_text().splitlines()[0])["tool_calls"][0]["result"]
    assert len(result["text"].encode()) <= RESULT_LIMIT
    assert result["text"].startswith("S") and result["text"].endswith("E")
    assert result["truncated_from_bytes"] == 50002


# ------------------------------------------------- ordering and streaming


def _request(*messages):
    return {"messages": [{"role": "user", "content": "fix the test"}, *messages]}


def _results(*blocks):
    return [
        {"role": "assistant", "content": []},
        {"role": "user", "content": list(blocks)},
        # The runner appends its budget line last, so results are not the last message.
        {"role": "system", "content": [{"type": "text", "text": "USD budget: $1"}]},
    ]


def _tool_result(identifier, text, **extra):
    return {"type": "tool_result", "tool_use_id": identifier, "content": text, **extra}


def _tool_use(identifier, command):
    return {"type": "tool_use", "id": identifier, "name": "Bash", "input": {"command": command}}


def test_ordering_across_a_multi_turn_session_joins_results_to_their_calls():
    capture = TurnCapture(4)
    script = [
        ([_tool_use("a", "npm ci"), _tool_use("b", "git status")], None),
        ([_tool_use("c", "npm test")], [("a", "added 10 packages"), ("b", "clean")]),
        (
            [{"type": "text", "text": "The test passes now."}],
            [("c", "FAIL 1 test\nSANDBOX_STEP_FAILED")],
        ),
    ]
    history = []
    for content, previous in script:
        if previous:
            history = _results(*[_tool_result(i, t) for i, t in previous])
        turn = capture.begin(_request(*history))
        turn.message({"content": content, "stop_reason": "tool_use"})
        turn.done()
    lines = capture.lines()
    assert [line["turn"] for line in lines] == [1, 2, 3]
    assert {line["slot"] for line in lines} == {4}
    assert [[c["input"]["command"] for c in line["tool_calls"]] for line in lines] == [
        ["npm ci", "git status"],
        ["npm test"],
        [],
    ]
    assert [[c["result"]["text"] for c in line["tool_calls"]] for line in lines[:2]] == [
        ["added 10 packages", "clean"],
        ["FAIL 1 test\nSANDBOX_STEP_FAILED"],
    ]
    assert lines[2]["text"] == "The test passes now."
    assert "is_error" not in lines[0]["tool_calls"][0]["result"]


def test_unanswered_call_has_no_result_and_error_flag_is_kept():
    capture = TurnCapture(1)
    capture.begin(_request()).message({"content": [_tool_use("a", "ls"), _tool_use("b", "pwd")]})
    # begin() returns the turn; finish both and answer only one, with an error flag.
    turn = capture.begin(_request(*_results(_tool_result("a", "boom", is_error=True))))
    turn.message({"content": [{"type": "text", "text": "stopping"}]})
    turn.done()
    first = capture.lines()
    # The first turn was never finished, so only the second is a line; its result is orphaned.
    assert [line.get("turn") for line in first if "turn" in line] == [1]
    assert first[-1]["unmatched_tool_results"][0]["is_error"] is True


def _sse(*events):
    return b"".join(f"data: {json.dumps(e)}\n\n".encode() for e in events)


def _stream_with_tool_use(command, output_tokens=5):
    chunks = json.dumps({"command": command})
    mid = len(chunks) // 2
    return _sse(
        {"type": "message_start", "message": {"id": "m1", "usage": {"input_tokens": 11}}},
        {"type": "content_block_start", "index": 0, "content_block": {"type": "text", "text": ""}},
        {
            "type": "content_block_delta",
            "index": 0,
            "delta": {"type": "text_delta", "text": "Running "},
        },
        {"type": "content_block_delta", "index": 0, "delta": {"type": "text_delta", "text": "it."}},
        {"type": "content_block_stop", "index": 0},
        {
            "type": "content_block_start",
            "index": 1,
            "content_block": {"type": "tool_use", "id": "toolu_1", "name": "Bash", "input": {}},
        },
        {
            "type": "content_block_delta",
            "index": 1,
            "delta": {"type": "input_json_delta", "partial_json": chunks[:mid]},
        },
        {
            "type": "content_block_delta",
            "index": 1,
            "delta": {"type": "input_json_delta", "partial_json": chunks[mid:]},
        },
        {"type": "content_block_stop", "index": 1},
        {
            "type": "message_delta",
            "delta": {"stop_reason": "tool_use"},
            "usage": {"output_tokens": output_tokens},
        },
        {"type": "message_stop"},
    )


@contextmanager
def _serving(server):
    thread = Thread(target=server.serve_forever, kwargs={"poll_interval": 0.01})
    thread.start()
    try:
        yield f"http://127.0.0.1:{server.server_port}"
    finally:
        server.shutdown()
        thread.join()
        server.server_close()


@contextmanager
def _upstream(replies):
    """A streaming upstream replaying `replies` in order; `seen` holds each request."""
    seen, remaining = [], list(replies)

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *args):
            return

        def do_GET(self):
            self.send_response(200)
            self.end_headers()
            self.wfile.write(
                json.dumps({"data": [{"id": "fixture-model", "owned_by": "anthropic"}]}).encode()
            )

        def do_POST(self):
            seen.append(json.loads(self.rfile.read(int(self.headers["Content-Length"]))))
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.end_headers()
            self.wfile.write(remaining.pop(0))

    with _serving(ThreadingHTTPServer(("127.0.0.1", 0), Handler)) as url:
        yield url, seen


def _post(base, messages, **extra):
    payload = {
        "model": "fixture-model",
        "max_tokens": 6,
        "stream": True,
        "messages": messages,
        **extra,
    }
    request = Request(
        base + "/v1/messages",
        data=json.dumps(payload).encode(),
        headers={"X-Api-Key": "fixture-credential"},
    )
    with urlopen(request, timeout=10) as response:
        return response.status, response.read()


def test_streamed_tool_use_is_parsed_from_a_fake_upstream():
    capture = TurnCapture(1)
    with _upstream([_stream_with_tool_use("npm ci && npm test")]) as (url, _):
        route = RelayRoute(
            url, "fixture-model", "fixture-credential", {}, max_tokens=8, stream_only=True
        )
        with _serving(relay_server(("127.0.0.1", 0), route, SessionBudget(20), capture)) as base:
            status, body = _post(base, [{"role": "user", "content": "go"}])
            # The client still receives the stream untouched.
            assert status == 200 and b"input_json_delta" in body
    (line,) = capture.lines()
    assert line["text"] == "Running it."
    assert line["tool_calls"] == [
        {
            "id": "toolu_1",
            "name": "Bash",
            "input": {"command": "npm ci && npm test"},
            "result": None,
            "duration_seconds": None,
        }
    ]
    assert line["stop_reason"] == "tool_use"
    assert line["usage"] == {"input_tokens": 11, "output_tokens": 5}


def test_relay_records_results_the_runner_sends_back_in_request_order():
    capture = TurnCapture(1)
    replies = [
        _stream_with_tool_use("npm ci"),
        _stream_with_tool_use("npm test"),
        _sse(
            {
                "type": "content_block_start",
                "index": 0,
                "content_block": {"type": "text", "text": ""},
            },
            {
                "type": "content_block_delta",
                "index": 0,
                "delta": {"type": "text_delta", "text": "done"},
            },
            {
                "type": "message_delta",
                "delta": {"stop_reason": "end_turn"},
                "usage": {"output_tokens": 1},
            },
            {"type": "message_stop"},
        ),
    ]
    with _upstream(replies) as (url, _):
        route = RelayRoute(
            url, "fixture-model", "fixture-credential", {}, max_tokens=6, stream_only=True
        )
        with _serving(relay_server(("127.0.0.1", 0), route, SessionBudget(30), capture)) as base:
            user = {"role": "user", "content": "go"}
            _post(base, [user])
            _post(base, [user, *_results(_tool_result("toolu_1", "ok one"))])
            _post(
                base,
                [
                    user,
                    *_results(_tool_result("toolu_1", "ok one")),
                    *_results(_tool_result("toolu_1", "FAIL two"))[0:2],
                ],
            )
    lines = capture.lines()
    assert [row["tool_calls"][0]["input"]["command"] for row in lines[:2]] == ["npm ci", "npm test"]
    assert lines[0]["tool_calls"][0]["result"]["text"] == "ok one"
    assert lines[2]["text"] == "done"


# ---------------------------------------------- the relay process and files


def _ledger(tmp_path):
    ledger = tmp_path / "ledger.sqlite3"
    with closing(sqlite3.connect(ledger)) as db:
        db.executescript(_LEDGER)
    return ledger


def _run_session(tmp_path, monkeypatch, replies, *, hide=()):
    """Drive the real relay subprocess against a fake upstream; return evidence dir."""
    evidence = tmp_path / "evidence"
    with _upstream(replies) as (url, seen):
        route = RelayRoute(
            url,
            "fixture-model",
            "fixture-credential",
            {"X-Api-Key": "upstream-header-credential"},
            max_tokens=6,
            stream_only=True,
        )
        spec = Rehearsal(route, token_limit=30, slot=1, issue_number=9)
        reservation = reserve_session(
            _ledger(tmp_path), "a" * 40, "fixture repair", 30, expected_slot=1
        )
        with running_relay(
            [sys.executable, "-c", relay_source()],
            spec,
            reservation,
            evidence,
            host="127.0.0.1",
            port=0,
        ) as (port, summary):
            base = f"http://127.0.0.1:{port}"
            user = {"role": "user", "content": "go"}
            system = "Prompt for the agent. " + " ".join(hide)
            _post(base, [user], system=system)
            _post(base, [user, *_results(_tool_result("toolu_1", "stdout " + " ".join(hide)))])
    return evidence, summary


def test_relay_process_writes_the_slot_file_with_calls_results_and_text(tmp_path, monkeypatch):
    monkeypatch.setenv("FIXTURE_DEPLOY_TOKEN", "env-token-value-9876")
    token = _fake("ghs_")
    done = _sse(
        {"type": "content_block_start", "index": 0, "content_block": {"type": "text", "text": ""}},
        {
            "type": "content_block_delta",
            "index": 0,
            "delta": {"type": "text_delta", "text": "all green"},
        },
        {
            "type": "message_delta",
            "delta": {"stop_reason": "end_turn"},
            "usage": {"output_tokens": 1},
        },
        {"type": "message_stop"},
    )
    evidence, summary = _run_session(
        tmp_path,
        monkeypatch,
        [_stream_with_tool_use("npm ci"), done],
        hide=["env-token-value-9876", token, "upstream-header-credential"],
    )
    path = evidence / "sessions" / "1" / "capture.jsonl"
    lines = [json.loads(line) for line in path.read_text().splitlines()]
    assert [row["slot"] for row in lines] == [1, 1, 1]
    assert lines[0]["system_prompt"].startswith("Prompt for the agent. ")
    assert lines[1]["tool_calls"][0]["input"] == {"command": "npm ci"}
    assert lines[1]["tool_calls"][0]["result"]["text"].startswith("stdout ")
    assert type(lines[1]["tool_calls"][0]["duration_seconds"]) is float
    assert lines[1]["usage"] == {"input_tokens": 11, "output_tokens": 5}
    assert lines[2]["text"] == "all green"
    raw = path.read_text()
    for leaked in ("env-token-value-9876", token, "upstream-header-credential"):
        assert leaked not in raw
    # The recorder's lines never reach the public termination record.
    assert "capture" not in summary
    assert "capture" not in (evidence / "sessions/1/termination.json").read_text()


def test_capture_file_is_mode_600_and_never_printed(tmp_path, monkeypatch, capsys):
    done = _stream_with_tool_use("git status")
    evidence, _ = _run_session(tmp_path, monkeypatch, [done, done])
    path = evidence / "sessions" / "1" / "capture.jsonl"
    assert stat.S_IMODE(path.stat().st_mode) == 0o600
    assert stat.S_IMODE(path.parent.stat().st_mode) == 0o700
    printed = capsys.readouterr()
    assert printed.out == "" and printed.err == ""


def test_write_capture_refuses_to_replace_an_existing_file_and_is_mode_600(tmp_path):
    path = tmp_path / "capture.jsonl"
    write_capture(path, [{"slot": 1, "turn": 1}])
    assert stat.S_IMODE(path.stat().st_mode) == 0o600
    with pytest.raises(FileExistsError):
        write_capture(path, [{"slot": 1, "turn": 2}])


# ------------------------------------------------------------ capture failure


def test_capture_failure_never_fails_the_session_and_records_a_capture_error(tmp_path, monkeypatch):
    def broken(_payload):
        raise RuntimeError("secret detail that must not be recorded")

    monkeypatch.setattr(proactive_ci_capture, "_trailing_tool_results", broken)
    capture = TurnCapture(2)
    with _upstream([_stream_with_tool_use("ls")]) as (url, _):
        route = RelayRoute(
            url, "fixture-model", "fixture-credential", {}, max_tokens=6, stream_only=True
        )
        with _serving(relay_server(("127.0.0.1", 0), route, SessionBudget(20), capture)) as base:
            status, body = _post(base, [{"role": "user", "content": "go"}])
    assert status == 200 and b"toolu_1" in body
    assert capture.lines() == [{"slot": 2, "capture_error": "capture_failed_begin"}]


def test_a_turn_that_cannot_be_recorded_leaves_a_capture_error_line(monkeypatch):
    capture = TurnCapture(3)
    turn = capture.begin(_request())
    turn.stream_line(
        b'data: {"type":"content_block_start","index":0,'
        b'"content_block":{"type":"tool_use","id":"t","name":"Bash","input":{}}}'
    )
    monkeypatch.setattr(proactive_ci_capture, "scrub", lambda *a, **k: 1 / 0)
    turn.done()
    assert capture.lines() == [{"slot": 3, "capture_error": "capture_failed_done"}]


def test_missing_recorder_source_still_completes_the_session_with_a_capture_error(
    tmp_path, monkeypatch
):
    monkeypatch.setattr(proactive_ci_relay_live, "capture_source", lambda: None)
    evidence, summary = _run_session(
        tmp_path, monkeypatch, [_stream_with_tool_use("ls"), _stream_with_tool_use("ls")]
    )
    assert summary["generation_requests"] == 2 and summary["observed_tool_uses"] == 2
    lines = [
        json.loads(line)
        for line in (evidence / "sessions/1/capture.jsonl").read_text().splitlines()
    ]
    assert lines == [{"slot": 1, "capture_error": "capture_source_unavailable"}]


def test_recorder_that_fails_to_build_in_the_relay_reports_capture_unavailable(
    tmp_path, monkeypatch
):
    monkeypatch.setattr(proactive_ci_relay_live, "capture_source", lambda: "raise RuntimeError")
    evidence, summary = _run_session(
        tmp_path, monkeypatch, [_stream_with_tool_use("ls"), _stream_with_tool_use("ls")]
    )
    assert summary["generation_requests"] == 2
    lines = [
        json.loads(line)
        for line in (evidence / "sessions/1/capture.jsonl").read_text().splitlines()
    ]
    assert lines == [{"slot": 1, "capture_error": "capture_unavailable"}]


def test_unwritable_capture_path_does_not_raise(tmp_path):
    store_capture(tmp_path / "no" / "such" / "dir" / "capture.jsonl", [{"slot": 1}], 1)
    store_capture(tmp_path / "capture.jsonl", "not a list", 1)
    (line,) = (tmp_path / "capture.jsonl").read_text().splitlines()
    assert json.loads(line) == {"slot": 1, "capture_error": "capture_unavailable"}


# ---------------------------------------------------------------- scripted mode


class _Server:
    def __init__(self, replies):
        self.replies = list(replies)

    def _match(self, method, path, body):
        return self.replies.pop(0) if self.replies else None


def _gated(replies, capture):
    env = {"json": json}
    exec(GATE_SOURCE, env)
    server = _Server(replies)
    env["install_gate"](server, capture)
    return server


def _body(*messages):
    return json.dumps(_request(*messages)).encode()


def test_scripted_gate_records_calls_results_and_its_own_stop():
    capture = TurnCapture(None)
    server = _gated(
        [
            {"message": {"content": [_tool_use("a", "npm test")], "stop_reason": "tool_use"}},
            {"message": {"content": [_tool_use("b", "git status")], "stop_reason": "tool_use"}},
        ],
        capture,
    )
    server._match("POST", "/v1/messages", _body())
    server._match(
        "POST", "/v1/messages", _body(*_results(_tool_result("a", "ok\nSANDBOX_STEP_OK")))
    )
    # The failed step makes the gate stop the lane; the stop is a recorded turn too.
    server._match(
        "POST", "/v1/messages", _body(*_results(_tool_result("b", "x\nSANDBOX_STEP_FAILED")))
    )
    lines = capture.lines()
    assert [row["tool_calls"][0]["input"]["command"] for row in lines[:2]] == [
        "npm test",
        "git status",
    ]
    assert lines[0]["tool_calls"][0]["result"]["text"].endswith("SANDBOX_STEP_OK")
    assert lines[1]["tool_calls"][0]["result"]["text"].endswith("SANDBOX_STEP_FAILED")
    assert "stopping without proposing" in lines[2]["text"]


def test_scripted_gate_without_a_recorder_behaves_as_before():
    server = _gated([{"message": {"content": [{"type": "text", "text": "x"}]}}], None)
    assert server._match("POST", "/v1/messages", _body())["message"]["content"][0]["text"] == "x"


def test_scripted_gate_survives_a_recorder_that_raises():
    class Broken:
        def begin(self, _request):
            raise RuntimeError("no")

    server = _gated([{"message": {"content": [{"type": "text", "text": "x"}]}}], Broken())
    assert server._match("POST", "/v1/messages", _body())["message"]["content"][0]["text"] == "x"


def _free_port():
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        return probe.getsockname()[1]


def test_scripted_replay_process_writes_the_capture_file_with_no_slot(tmp_path, monkeypatch):
    from pathlib import Path

    monkeypatch.setenv("FIXTURE_DEPLOY_SECRET", "env-secret-value-4321")
    source = (
        Path(proactive_ci_capture.__file__).resolve().parents[2]
        / "tools/model-script/model_script.py"
    ).read_text()
    user = {"role": "user", "content": "fix the test"}
    lane = "fix the test"
    transcript = {
        "version": 1,
        "exchanges": [
            {
                "lane_key": lane,
                "ordinal": 0,
                "message": {
                    "id": "m0",
                    "type": "message",
                    "role": "assistant",
                    "model": "scripted",
                    "content": [_tool_use("t1", "npm ci")],
                    "stop_reason": "tool_use",
                    "usage": {"input_tokens": 1, "output_tokens": 1},
                },
            },
            {
                "lane_key": lane,
                "ordinal": 1,
                "message": {
                    "id": "m1",
                    "type": "message",
                    "role": "assistant",
                    "model": "scripted",
                    "content": [{"type": "text", "text": "reproduced"}],
                    "stop_reason": "end_turn",
                    "usage": {"input_tokens": 1, "output_tokens": 1},
                },
            },
        ],
    }
    port = _free_port()
    capture = tmp_path / "sessions" / "scripted" / "capture.jsonl"
    capture.parent.mkdir(parents=True)
    with running_scripted_model(
        [sys.executable], source, transcript, port, capture=capture
    ) as usage:
        for messages in (
            [user],
            [
                user,
                *_results(
                    _tool_result("t1", "added 1 package env-secret-value-4321\nSANDBOX_STEP_OK")
                ),
            ],
        ):
            body = json.dumps({"model": "m", "max_tokens": 5, "messages": messages}).encode()
            with urlopen(Request(f"http://127.0.0.1:{port}/v1/messages", data=body), timeout=10):
                pass
    assert usage["served"] == 2 and "capture" not in usage
    assert stat.S_IMODE(capture.stat().st_mode) == 0o600
    lines = [json.loads(line) for line in capture.read_text().splitlines()]
    assert [row["slot"] for row in lines] == [None, None]
    assert lines[0]["tool_calls"][0]["input"] == {"command": "npm ci"}
    assert "added 1 package" in lines[0]["tool_calls"][0]["result"]["text"]
    assert "env-secret-value-4321" not in capture.read_text()
    assert lines[1]["text"] == "reproduced"


def test_scripted_replay_without_a_capture_path_records_nothing(tmp_path):
    from pathlib import Path

    source = (
        Path(proactive_ci_capture.__file__).resolve().parents[2]
        / "tools/model-script/model_script.py"
    ).read_text()
    transcript = {
        "version": 1,
        "exchanges": [
            {
                "lane_key": "q",
                "ordinal": 0,
                "message": {
                    "id": "m",
                    "type": "message",
                    "role": "assistant",
                    "model": "s",
                    "content": [{"type": "text", "text": "x"}],
                    "stop_reason": "end_turn",
                    "usage": {"input_tokens": 1, "output_tokens": 1},
                },
            }
        ],
    }
    port = _free_port()
    with running_scripted_model([sys.executable], source, transcript, port) as usage:
        body = json.dumps(
            {"model": "m", "max_tokens": 5, "messages": [{"role": "user", "content": "q"}]}
        ).encode()
        with urlopen(Request(f"http://127.0.0.1:{port}/v1/messages", data=body), timeout=10):
            pass
    assert usage["served"] == 1 and "capture" not in usage
    assert not list(tmp_path.rglob("capture.jsonl"))


def test_scheduled_scripted_session_and_its_continuation_get_private_capture_files(
    tmp_path, monkeypatch
):
    from types import SimpleNamespace

    import proactive_ci_live

    paths = []

    @contextmanager
    def fake_scripted(_command, _source, _transcript, _port, capture=None):
        paths.append(capture)
        yield {"served": 1}

    monkeypatch.setattr(proactive_ci_live, "running_scripted_model", fake_scripted)
    monkeypatch.setattr(proactive_ci_live, "read_object", lambda _path: {"exchanges": []})
    candidate = SimpleNamespace(
        config=SimpleNamespace(kube_context="ctx"), namespace="ns", candidate="a" * 40
    )
    config = {"scheduled_repair": {"transcript": "t", "resume_transcript": "r"}}
    for continuation in (False, True):
        with proactive_ci_live._scheduled_model(
            config, candidate, None, tmp_path, continuation=continuation
        ):
            pass
    assert [p.relative_to(tmp_path).as_posix() for p in paths] == [
        "sessions/scripted/capture.jsonl",
        "sessions/scripted-continuation/capture.jsonl",
    ]
    assert stat.S_IMODE(paths[0].parent.stat().st_mode) == 0o700


# ------------------------------------------- system prompt, text blocks, timing, usage


def test_first_request_system_prompt_is_recorded_whole_up_to_32kb_and_redacted():
    token = _fake("ghp_")
    prompt = "You are a repair agent. Egress is closed. " + token + "\n" + "rule. " * 3000
    assert len(prompt.encode()) > RESULT_LIMIT
    capture = TurnCapture(7)
    capture.begin({**_request(), "system": prompt}).done()
    capture.begin({**_request(), "system": "a later prompt is ignored"}).done()
    (line, *_) = capture.lines()
    assert line["slot"] == 7 and token not in line["system_prompt"]
    assert line["system_prompt"].startswith("You are a repair agent. Egress is closed. [REDACTED]")
    assert len(line["system_prompt"].encode()) > RESULT_LIMIT
    assert "truncated_from_bytes" not in line
    assert "a later prompt" not in json.dumps(capture.lines())


def test_system_prompt_given_as_blocks_and_oversized_is_cut_at_32kb(tmp_path):
    blocks = [{"type": "text", "text": "HEAD " + "x" * 40000}, {"type": "text", "text": "TAIL"}]
    capture = TurnCapture(1)
    capture.begin({**_request(), "system": blocks}).done()
    path = tmp_path / "capture.jsonl"
    write_capture(path, capture.lines())
    line = json.loads(path.read_text().splitlines()[0])
    assert len(line["system_prompt"].encode()) <= proactive_ci_capture.TEXT_LIMIT == 32768
    assert line["system_prompt"].startswith("HEAD ") and line["system_prompt"].endswith("TAIL")
    assert line["truncated_from_bytes"] == len(("HEAD " + "x" * 40000 + "\nTAIL").encode())


def test_every_text_block_is_recorded_and_the_last_is_the_final_text():
    capture = TurnCapture(1)
    turn = capture.begin(_request())
    turn.message(
        {
            "content": [
                {"type": "text", "text": "First I will look."},
                _tool_use("a", "ls"),
                {"type": "text", "text": "Then I will run it."},
            ]
        }
    )
    turn.done()
    (line,) = capture.lines()
    assert line["text_blocks"] == ["First I will look.", "Then I will run it."]
    assert line["text"] == "Then I will run it."


def test_tool_call_duration_runs_from_its_response_to_the_request_with_its_result(monkeypatch):
    clock = iter([100.0, 100.5, 112.25, 112.3])
    monkeypatch.setattr(proactive_ci_capture.time, "monotonic", lambda: next(clock))
    capture = TurnCapture(1)
    turn = capture.begin(_request())  # clock 100.0
    turn.message({"content": [_tool_use("a", "npm ci")]})
    turn.done()  # response finished at 100.5
    capture.begin(_request(*_results(_tool_result("a", "ok")))).done()  # arrives at 112.25
    (line, _) = capture.lines()
    assert line["tool_calls"][0]["duration_seconds"] == 11.75


def test_usage_comes_from_the_stream_and_from_a_whole_message():
    capture = TurnCapture(1)
    streamed = capture.begin(_request())
    for event in _stream_with_tool_use("ls", output_tokens=9).split(b"\n\n"):
        streamed.stream_line(event.strip())
    streamed.done()
    whole = capture.begin(_request())
    whole.message({"content": [], "usage": {"input_tokens": 3, "output_tokens": 4, "other": 1}})
    whole.done()
    first, second = capture.lines()
    assert first["usage"] == {"input_tokens": 11, "output_tokens": 9}
    assert second["usage"] == {"input_tokens": 3, "output_tokens": 4}


# ------------------------------------------- round 2: header, assignment and cut ordering


# Names kept out of literals so the secret scanner does not flag the fixtures.
_HEADER = "X-Api-" + "Key"
_SECRET_NAME = "WEBHOOK_" + "SECRET"


@pytest.mark.parametrize(
    "text, hidden",
    [
        ('Authorization: Bearer "my-secret-bearer-token-1234"', "my-secret-bearer-token-1234"),
        ('{"Authorization": "Bearer v1:supersecrettoken12345"}', "supersecrettoken12345"),
        (f'{{"{_HEADER}": "plain-opaque-api-key-12345"}}', "plain-opaque-api-key-12345"),
        ("{'x-api-key': 'single-quoted-key-98765'}", "single-quoted-key-98765"),
        ('{\\"Authorization\\": \\"Bearer escaped-json-token-4321\\"}', "escaped-json-token-4321"),
        ("Authorization: Basic dXNlcjpwYXNzd29yZA==", "dXNlcjpwYXNzd29yZA=="),
        ('Authorization: "Bearer spaced quoted token 123"', "quoted token 123"),
        (
            f"curl -H '{_HEADER}: header-form-key-5555' https://example.invalid",
            "header-form-key-5555",
        ),
        ('Bearer "quoted-bare-bearer-7777"', "quoted-bare-bearer-7777"),
    ],
)
def test_redact_quoted_and_json_header_forms(text, hidden):
    out = redact(text)
    assert hidden not in out and "[REDACTED]" in out


@pytest.mark.parametrize(
    "text, hidden",
    [
        ("GITHUB_TOKEN=opaque_not_prefixed_token_value", "opaque_not_prefixed_token_value"),
        ("CUSTOM_API_KEY=opaque_key_value_12345", "opaque_key_value_12345"),
        (f"{_SECRET_NAME}=whsec_abcdef0123456789", "whsec_abcdef0123456789"),
        ("export GITHUB_TOKEN=opaque_not_prefixed_token_value", "opaque_not_prefixed_token_value"),
        ('export CUSTOM_API_KEY="opaque key value 12345"', "opaque key value 12345"),
        (f"{_SECRET_NAME}='whsec_abcdef0123456789'", "whsec_abcdef0123456789"),
        ("CUSTOM_API_KEY: opaque_yaml_key_value_1", "opaque_yaml_key_value_1"),
        ('{"CUSTOM_API_KEY": "opaque_json_key_value_2"}', "opaque_json_key_value_2"),
        ("api_key = lowercase_assignment_value_3", "lowercase_assignment_value_3"),
        ("accessToken: camel_case_token_value_4", "camel_case_token_value_4"),
    ],
)
def test_redact_secret_named_assignments_seen_only_in_the_sandbox(text, hidden):
    out = redact(text)
    assert hidden not in out and "[REDACTED]" in out


def test_redact_assignment_leaves_unrelated_names_readable():
    text = "monkey=banana keys: 3 sort_keys=True NODE_ENV=production tokenizer=fast"
    assert redact(text) == text


def test_secret_named_keys_in_tool_inputs_are_redacted(tmp_path):
    capture = TurnCapture(1)
    turn = capture.begin(_request())
    turn.message(
        {
            "content": [
                {
                    "type": "tool_use",
                    "id": "a",
                    "name": "Bash",
                    "input": {"env": {"CUSTOM_API_KEY": "opaque_input_value_5"}},
                }
            ]
        }
    )
    turn.done()
    path = tmp_path / "capture.jsonl"
    write_capture(path, capture.lines())
    assert "opaque_input_value_5" not in path.read_text()


def _straddling(prefix_limit, secret):
    """Text whose cut at `prefix_limit` bytes (head share) lands inside the secret."""
    keep = prefix_limit - len(proactive_ci_capture._MARKER)
    head = keep - keep // 2
    return "p" * (head - 10) + secret + "q" * (prefix_limit * 3)


@pytest.mark.parametrize("field", ["system_prompt", "text_block", "tool_input", "tool_result"])
def test_a_secret_only_the_harness_knows_is_redacted_before_any_cut(field, tmp_path):
    secret = "harness-only-secret-value-424242"
    limit = RESULT_LIMIT if field == "tool_result" else proactive_ci_capture.TEXT_LIMIT
    text = _straddling(limit, secret)
    capture = TurnCapture(1)  # the relay pod does not know the harness-only secret
    request = _request()
    if field == "system_prompt":
        request = {**request, "system": text}
    turn = capture.begin(request)
    content = [
        {"type": "text", "text": text if field == "text_block" else "ok"},
        _tool_use("a", "ls") if field != "tool_input" else _tool_use("a", text),
    ]
    turn.message({"content": content})
    turn.done()
    capture.begin(_request(*_results(_tool_result("a", text if field == "tool_result" else "r"))))
    path = tmp_path / "capture.jsonl"
    write_capture(path, capture.lines(), [secret])
    written = path.read_text()
    assert secret[:8] not in written and secret[-8:] not in written
    assert "[REDACTED]" in written
    # The cut still happens, after redaction.
    for row in map(json.loads, written.splitlines()):
        for value in (row.get("system_prompt"), row.get("text")):
            if value:
                assert len(value.encode()) <= proactive_ci_capture.TEXT_LIMIT


def test_scripted_replay_pod_cut_cannot_split_a_secret_only_the_harness_knows(
    tmp_path, monkeypatch
):
    from pathlib import Path

    secret = "harness-only-token-value-777888"
    source = (
        Path(proactive_ci_capture.__file__).resolve().parents[2]
        / "tools/model-script/model_script.py"
    ).read_text()
    user = {"role": "user", "content": "fix the test"}
    lane = "fix the test"
    message = {
        "id": "m",
        "type": "message",
        "role": "assistant",
        "model": "scripted",
        "usage": {"input_tokens": 1, "output_tokens": 1},
    }
    transcript = {
        "version": 1,
        "exchanges": [
            {
                "lane_key": lane,
                "ordinal": 0,
                "message": {
                    **message,
                    "content": [_tool_use("t1", "env")],
                    "stop_reason": "tool_use",
                },
            },
            {
                "lane_key": lane,
                "ordinal": 1,
                "message": {
                    **message,
                    "content": [{"type": "text", "text": "done"}],
                    "stop_reason": "end_turn",
                },
            },
        ],
    }
    port = _free_port()
    capture = tmp_path / "capture.jsonl"
    with running_scripted_model([sys.executable], source, transcript, port, capture=capture):
        # Set after the replay process started, so only the harness holds it.
        monkeypatch.setenv("HARNESS_ONLY_API_TOKEN", secret)
        output = _straddling(RESULT_LIMIT, secret) + "\nSANDBOX_STEP_OK env"
        for messages in ([user], [user, *_results(_tool_result("t1", output))]):
            body = json.dumps({"model": "m", "max_tokens": 5, "messages": messages}).encode()
            with urlopen(Request(f"http://127.0.0.1:{port}/v1/messages", data=body), timeout=10):
                pass
    written = capture.read_text()
    assert secret[:8] not in written and secret[-8:] not in written
    assert json.loads(written.splitlines()[0])["tool_calls"][0]["result"]["text"]


# ----------------------------------------- round 3: structural, line-bound redaction


def _val(label):
    # Opaque test value built at runtime so no literal looks like a credential.
    return "".join(("zz", "_", label, "_", "zz"))


_AUTH = "Author" + "ization"
_PROXY_AUTH = "Proxy-" + _AUTH
_API_TOKEN = "api_" + "token"
_SECRET_KEY = "secret_" + "key"
_GH = "GITHUB_" + "TOKEN"


@pytest.mark.parametrize(
    "text, hidden",
    [
        # Reviewer inputs, verbatim in shape.
        (
            f"Authorization:\nX-Api-{'Key'}: plain-opaque-api-key-12345",
            "plain-opaque-api-key-12345",
        ),
        (
            f"EMPTY_{'TOKEN'}=\n{_GH}='opaque_not_prefixed_token_value'",
            "opaque_not_prefixed_token_value",
        ),
        (
            f"credentials:\n  {_API_TOKEN}:\n    {_SECRET_KEY}: zz_yaml_nested_zz",
            "zz_yaml_nested_zz",
        ),
        (f"{_GH}=$'zz_secret_zz\nsecond_line'", "zz_secret_zz"),
        (f"{_GH}=$'zz_secret_zz\nsecond_line'", "second_line"),
        # Same family, other spellings.
        (f'{_GH}="opaque double 12345"', "opaque double 12345"),
        (f"{_GH}='opaque single 12345'", "opaque single 12345"),
        (f"{_GH}: Bearer v1:zz_bearer_zz", "zz_bearer_zz"),
        (f"{_AUTH}: Token ab:cd:ef:opaque12345", "opaque12345"),
        (f"{_AUTH}: Basic dXNlcjpwYXNzd29yZA==", "dXNlcjpwYXNzd29yZA=="),
        ("sent Bearer v1:zz_bearer_zz here", "zz_bearer_zz"),
        (f"_{_GH}=zz_leading_us_zz", "zz_leading_us_zz"),
        ("Cookie: session=opaque-cookie-12345; theme=dark", "opaque-cookie-12345"),
        ("DB_PASSWORD=zz_password_zz", "zz_password_zz"),
        ("db.passwd: zz_passwd_zz", "zz_passwd_zz"),
        ("--api-key=" + _val("flag"), _val("flag")),
        # A secret-named name inside the value of a name that is not secret.
        ('{"env": {"A_' + _GH + '": "zz_nested_value_zz"}}', "zz_nested_value_zz"),
        ("command=run " + _GH + "=zz_after_other_zz", "zz_after_other_zz"),
        # YAML and JSON blocks under a secret-named key hide every scalar, whatever its name.
        ("credentials:\n  user: zz_user_zz\n  pw: zz_pw_zz", "zz_pw_zz"),
        ("credentials:\n  user: zz_user_zz\n  pw: zz_pw_zz", "zz_user_zz"),
        ("secrets:\n  - zz_item_one_zz\n  - zz_item_two_zz", "zz_item_two_zz"),
        (
            "tls_" + "secret: |\n    opaque_block_line_one\n    opaque_block_line_two",
            "opaque_block_line_two",
        ),
        (
            '{"credentials": {"user": "zz_user_zz", "n": {"deep": "zz_deep_zz"}}}',
            "zz_deep_zz",
        ),
        (
            '{"credentials": {"user": "zz_user_zz", "n": {"deep": "zz_deep_zz"}}}',
            "zz_user_zz",
        ),
        ('{"tokens": ["zz_one_zz", "zz_two_zz"], "ok": 1}', "zz_two_zz"),
        ('{"credentials": {"user": "zz_unbalanced_zz"', "zz_unbalanced_zz"),
        # Escaped quotes inside a quoted value do not end it early.
        (_GH + '="opaque \\"quoted\\" tail_12345"', "tail_12345"),
        # An unquoted key with a PEM style multi-line quoted value.
        (
            "private_" + "key='-----BEGIN-----\nzz_pem_body_zz\n-----END-----'",
            "zz_pem_body_zz",
        ),
    ],
)
def test_redact_is_line_bound_and_structural(text, hidden):
    out = redact(text)
    assert hidden not in out and "[REDACTED]" in out


def test_redact_empty_value_redacts_and_consumes_nothing():
    out = redact(f"EMPTY_TOKEN=\nNODE_ENV=production\n{_GH}=\nHOME=/x")
    assert "NODE_ENV=production" in out and "HOME=/x" in out and "[REDACTED]" not in out
    assert redact("Authorization:\nContent-Type: application/json").count("[REDACTED]") == 0


def test_redact_keeps_the_rest_of_a_line_after_a_quoted_secret():
    out = redact(f"{_GH}='zz_value_zz' && echo done")
    assert out == f"{_GH}=[REDACTED] && echo done"


@pytest.mark.parametrize(
    "tool_input, hidden",
    [
        (
            {
                "headers": {
                    _AUTH: "Bearer v1:" + _val("bearer"),
                    _PROXY_AUTH: "Basic dXNlcjpwYXNzd29yZA==",
                }
            },
            (_val("bearer"), "dXNlcjpwYXNzd29yZA=="),
        ),
        ({"env": {"_" + _GH: "zz_leading_us_zz"}}, ("zz_leading_us_zz",)),
        ({"env": {"Set-Cookie": "zz_cookie_zz"}}, ("zz_cookie_zz",)),
        (
            {"auth": {"Credentials": {"user": "u_12345", "list": ["a_12345", {"b": "b_12345"}]}}},
            ("u_12345", "a_12345", "b_12345"),
        ),
        ({"x": [{"DB_PASS" + "WD": "zz_" + "passwd_zz"}]}, ("zz_passwd_zz",)),
        ({"  --API-" + "KEY  ": "zz_" + "padded_zz"}, ("zz_padded_zz",)),
    ],
)
def test_tool_input_dicts_redact_by_key_name_recursively(tool_input, hidden, tmp_path):
    capture = TurnCapture(1)
    turn = capture.begin(_request())
    turn.message(
        {"content": [{"type": "tool_use", "id": "a", "name": "Bash", "input": tool_input}]}
    )
    turn.done()
    path = tmp_path / "capture.jsonl"
    write_capture(path, capture.lines())
    text = path.read_text()
    for value in hidden:
        assert value not in text
    assert "[REDACTED]" in text


def test_scrub_keeps_numbers_usage_and_unrelated_strings():
    value = {
        "usage": {"input_tokens": 12, "output_tokens": 3},
        "command": "ls -la",
        "n": [1, 2.5, None, True],
    }
    assert proactive_ci_capture.scrub(value, (), None) == value


@pytest.mark.parametrize(
    "build",
    [
        # The inputs CodeQL named for the redaction patterns, plus the other hostile shapes.
        lambda n: "token=" + '"' + '\\"' * n,
        lambda n: '{"credentials": {"a": "' + '\\"' * n,
        lambda n: "secrets:\nA:" + "\t" * n,
        lambda n: "secrets:\n  - !" + "\t" * n,
        lambda n: "secrets:\n" + "\t" * n + "x",
        lambda n: "secrets:\n  k:" + "\t" * n + "v",
        lambda n: "secrets:" + "\t" * n + "x",
        lambda n: "secrets:\n  a: b" + "\t" * n + "x",
        lambda n: "tok" + "\t" * n,
        lambda n: "Bearer " + "\t" * n,
        lambda n: "_" * n,
        lambda n: "x-" * n,
        lambda n: "k_" + 'token="\\' * n,
        lambda n: "_GH='".replace("_GH", "GITHUB_TOKEN") * n,
        lambda n: "token={" * n,
        lambda n: "token:\n" * n,
        lambda n: "secrets:\n" + "  - a\n" * n,
    ],
)
def test_redaction_cost_stays_linear_on_hostile_input(build):
    import time

    text = build(150_000)
    started = time.monotonic()
    redact(text)
    # A quadratic pattern needs minutes on this size; linear code needs well under a second.
    assert time.monotonic() - started < 5
