"""The npm egress key, the failing-tool gate and the transcripts that depend on them."""

from __future__ import annotations

import json
import socket
import subprocess
from pathlib import Path

import pytest
from proactive_ci_egress import NPM_REGISTRY_HOST, npm_egress_cidrs
from proactive_ci_fixture import TEMPLATE
from proactive_ci_observation import Unverified
from proactive_ci_relay_live import GATE_SOURCE
from proactive_ci_transcripts import SPECS, build, install_command, status_command


def _resolver(*addresses: str):
    def resolve(host, port, family, kind):
        assert (host, port, family, kind) == (
            NPM_REGISTRY_HOST,
            443,
            socket.AF_INET,
            socket.SOCK_STREAM,
        )
        return [(family, kind, 6, "", (address, port)) for address in addresses]

    return resolve


def _unresolvable(*_args):
    raise socket.gaierror("no such host")


def test_egress_is_closed_by_default_and_never_resolves():
    def forbidden(*_args):
        raise AssertionError("resolved with the key off")

    assert npm_egress_cidrs({}, forbidden) == []
    assert npm_egress_cidrs({"sandbox_npm_egress": False}, forbidden) == []


def test_egress_resolves_to_sorted_unique_host_entries():
    cidrs = npm_egress_cidrs(
        {"sandbox_npm_egress": True}, _resolver("104.16.2.35", "104.16.1.35", "104.16.2.35")
    )
    assert cidrs == ["104.16.1.35/32", "104.16.2.35/32"]


@pytest.mark.parametrize("value", ["yes", 1, None, ["registry.npmjs.org"]])
def test_egress_key_must_be_a_boolean(value):
    with pytest.raises(Unverified, match="sandbox_npm_egress_invalid"):
        npm_egress_cidrs({"sandbox_npm_egress": value}, _resolver("104.16.1.35"))


def test_egress_refuses_on_resolution_failure_instead_of_opening_egress():
    with pytest.raises(Unverified, match="sandbox_npm_egress_unresolved"):
        npm_egress_cidrs({"sandbox_npm_egress": True}, _unresolvable)


@pytest.mark.parametrize("addresses", [(), ("10.0.0.5",), ("127.0.0.1",), ("not-an-address",)])
def test_egress_refuses_empty_or_private_answers(addresses):
    with pytest.raises(Unverified, match="sandbox_npm_egress_unresolved"):
        npm_egress_cidrs({"sandbox_npm_egress": True}, _resolver(*addresses))


class _Server:
    def __init__(self):
        self.served: list[tuple[str, str]] = []

    def _match(self, method, path, body):
        self.served.append((method, path))
        return {"message": {"content": [{"type": "text", "text": "scripted"}]}}


def _gate():
    env = {"json": json}
    exec(GATE_SOURCE, env)
    server = _Server()
    stopped, seen = env["install_gate"](server)
    server.seen = seen
    return server, stopped


def _request(*blocks):
    return json.dumps(
        {
            "messages": [
                {"role": "user", "content": "first"},
                {"role": "assistant", "content": []},
                {"role": "user", "content": list(blocks)},
                # The runner appends its budget line last (shape recorded from a
                # live scripted run), so the tool results are not the last message.
                {
                    "role": "system",
                    "content": [
                        {
                            "type": "text",
                            "text": "USD budget: $0.00003/$10; $9.99997 remaining",
                            "cache_control": {"type": "ephemeral"},
                        }
                    ],
                },
            ]
        }
    ).encode()


def test_gate_stops_the_session_when_a_tool_failed():
    server, stopped = _gate()
    body = _request(
        {"type": "tool_result", "tool_use_id": "t", "is_error": True, "content": "Exit code 1"}
    )
    reply = server._match("POST", "/v1/messages", body)
    assert reply["message"]["stop_reason"] == "end_turn"
    assert "tool_use" not in {block["type"] for block in reply["message"]["content"]}
    assert server.served == []
    assert len(stopped) == 1
    assert server.seen == [{"is_error": True, "text": "Exit code 1"}]


def test_gate_passes_a_session_whose_tools_succeeded():
    server, stopped = _gate()
    body = _request({"type": "tool_result", "tool_use_id": "t", "content": "ok"})
    assert (
        server._match("POST", "/v1/messages", body)["message"]["content"][0]["text"] == "scripted"
    )
    assert server._match("POST", "/v1/messages", b"not json")
    assert len(server.served) == 2
    assert stopped == []


def test_transcripts_run_the_real_commands_in_order_and_publish_only_after_them(tmp_path):
    names = build(tmp_path / "tr")
    assert "service.json" in names and "github-once-resume.json" in names
    for name in names:
        transcript = json.loads((tmp_path / "tr" / name).read_text())
        calls = [
            block
            for exchange in transcript["exchanges"]
            for block in exchange["message"]["content"]
            if block["type"] == "tool_use"
        ]
        commands = [c["input"]["command"] for c in calls if c["name"] == "Bash"]
        order = [
            next(i for i, c in enumerate(commands) if marker in c)
            for marker in (
                "npm ci",
                "npm test 2>&1); rc=$?",
                "git diff --cached",
                "git status --short --untracked",
            )
        ]
        assert order == sorted(order), name
        assert sum("npm test" in c for c in commands) == 2, name
        names_called = [c["name"] for c in calls]
        assert names_called.index("mcp__curie__propose_repair_scope") > max(
            i for i, c in enumerate(calls) if c["name"] == "Bash"
        )


def test_every_baseline_ignores_install_and_build_output():
    ignored = (TEMPLATE / ".gitignore").read_text().split()
    assert ignored == ["node_modules/", "dist/", "test-results/", "playwright-report/"]


def _tree(tmp_path, *, ignore: bool) -> Path:
    root = tmp_path / ("with" if ignore else "without")
    (root / "src").mkdir(parents=True)
    (root / "src/conversion.js").write_text("export const a = 1;\n")
    if ignore:
        (root / ".gitignore").write_text((TEMPLATE / ".gitignore").read_text())
    for command in (["init", "-q", "-b", "main"], ["add", "-A"], ["commit", "-qm", "base"]):
        subprocess.run(
            ["git", "-c", "user.name=a", "-c", "user.email=a@b.c", *command],
            cwd=root,
            check=True,
            capture_output=True,
        )
    (root / "src/conversion.js").write_text("export const a = 2;\n")
    (root / "node_modules/.bin").mkdir(parents=True)
    (root / "node_modules/.bin/vitest").write_text("x")
    return root


def _status_ok(root: Path) -> bool:
    spec = SPECS["service"]
    # The repair for this tree edits one path; the status check names exactly that.
    spec = type(spec)(**{**spec.__dict__, "new": {}, "edits": [("src/conversion.js", "", "")]})
    command = status_command(spec).replace("/workspace", str(root))
    out = subprocess.run(["bash", "-c", command], capture_output=True, text=True, check=False)
    return "SANDBOX_STEP_OK git-status" in out.stdout and "SANDBOX_STEP_FAILED" not in out.stdout


def test_status_check_passes_with_the_ignore_file_and_fails_without_it(tmp_path):
    assert _status_ok(_tree(tmp_path, ignore=True))
    assert not _status_ok(_tree(tmp_path, ignore=False))


def test_gate_ignores_a_failure_the_session_already_moved_past():
    server, stopped = _gate()
    request = json.loads(
        _request({"type": "tool_result", "tool_use_id": "t", "is_error": False, "content": "ok"})
    )
    request["messages"][0:0] = [
        {"role": "user", "content": [{"type": "tool_result", "is_error": True, "content": "old"}]},
        {"role": "assistant", "content": []},
    ]
    assert server._match("POST", "/v1/messages", json.dumps(request).encode())
    assert stopped == []


def test_gate_reads_the_step_verdict_the_runner_bash_tool_prints():
    # The runner's bash tool sets no is_error flag for a failed command (recorded
    # from a live scripted run: npm ci failed and the result was is_error false).
    failed = {
        "type": "tool_result",
        "tool_use_id": "t",
        "is_error": False,
        "content": [
            {"type": "text", "text": "npm error code ENOTCACHED\nSANDBOX_STEP_FAILED npm-ci"}
        ],
    }
    server, stopped = _gate()
    reply = server._match("POST", "/v1/messages", _request(failed))
    assert reply["message"]["stop_reason"] == "end_turn" and len(stopped) == 1
    passed = {**failed, "content": "added 56 packages\nSANDBOX_STEP_OK npm-ci"}
    server, stopped = _gate()
    assert (
        server._match("POST", "/v1/messages", _request(passed))["message"]["content"][0]["text"]
        == "scripted"
    )
    assert stopped == []


def test_install_step_prints_a_failed_verdict_when_npm_cannot_install(tmp_path):
    fake = tmp_path / "fakebin"
    fake.mkdir()
    (fake / "npm").write_text("#!/bin/sh\necho 'npm error code ENOTCACHED' >&2\nexit 1\n")
    (fake / "npm").chmod(0o755)
    command = install_command().replace("/workspace", str(tmp_path))
    env = {"PATH": f"{fake}:/usr/bin:/bin"}
    out = subprocess.run(
        ["bash", "-c", command], capture_output=True, text=True, env=env, check=False
    )
    assert "SANDBOX_STEP_FAILED npm-ci" in out.stdout
    (fake / "npm").write_text("#!/bin/sh\necho added 56 packages\n")
    out = subprocess.run(
        ["bash", "-c", command], capture_output=True, text=True, env=env, check=False
    )
    assert "SANDBOX_STEP_OK npm-ci" in out.stdout


class _Candidate:
    def __init__(self, request):
        self.request = request

    def work_item_detail(self, _item_id):
        return {"requests": [self.request], "decision": None, "pr": None}


def _wait(request):
    import proactive_ci_live

    admission = {"admission": {"work_item_id": "item"}}
    return proactive_ci_live._scheduled_wait_for_turn(
        _Candidate(request), admission, needs_decision=False
    )


def test_a_failed_turn_reports_the_cause_the_product_recorded():
    request = {"status": "failed", "terminal_cause": "no_pull_request"}
    with pytest.raises(Unverified, match="scheduled_turn_failed: no_pull_request"):
        _wait(request)
    with pytest.raises(Unverified) as bare:
        _wait({"status": "failed"})
    assert str(bare.value) == "scheduled_turn_failed"


def _failed():
    return {
        "type": "tool_result",
        "tool_use_id": "t",
        "content": "added 1 package\nSANDBOX_STEP_FAILED npm-test-green",
    }


def _reprompt(*blocks, first="first"):
    # The worker re-prompts an unpublished turn once, in the same conversation.
    request = json.loads(_request(*blocks))
    request["messages"][0]["content"] = first
    request["messages"][1:1] = [
        {"role": "assistant", "content": []},
        {"role": "user", "content": "You have not published. Publish or say why."},
    ]
    return json.dumps(request).encode()


def test_a_stopped_lane_stays_stopped_for_the_workers_reprompt():
    server, stopped = _gate()
    first = server._match("POST", "/v1/messages", _request(_failed()))
    assert first["message"]["model"] == "scripted-gate"
    clean = {"type": "tool_result", "tool_use_id": "u", "content": "SANDBOX_STEP_OK git-status"}
    reply = server._match("POST", "/v1/messages", _reprompt(clean))
    assert reply["message"]["model"] == "scripted-gate"
    assert reply["message"]["stop_reason"] == "end_turn"
    assert server.served == []
    assert len(stopped) == 2


def test_a_stop_in_one_lane_leaves_another_lane_served():
    server, _ = _gate()
    server._match("POST", "/v1/messages", _request(_failed()))
    other = _reprompt(
        {"type": "tool_result", "tool_use_id": "u", "content": "SANDBOX_STEP_OK npm-ci"},
        first="a different conversation",
    )
    reply = server._match("POST", "/v1/messages", other)
    assert reply["message"]["content"][0]["text"] == "scripted"


def test_a_live_session_is_refused_before_a_slot_is_reserved_without_the_key(monkeypatch):
    import proactive_ci_live

    def reserve(*_args, **_kwargs):
        raise AssertionError("a slot was reserved")

    monkeypatch.setattr(proactive_ci_live, "reserve_session", reserve)
    config = {"scheduled_repair": {"slot": 3, "token_limit": 8192}}
    with pytest.raises(Unverified, match="live_session_requires_sandbox_npm_egress"):
        proactive_ci_live._scheduled_session(config, None, "sha")
    with pytest.raises(Unverified, match="live_session_requires_sandbox_npm_egress"):
        proactive_ci_live.live_repair(config, None, "sha", Path("."))
    with pytest.raises(Unverified, match="live_session_requires_sandbox_npm_egress"):
        proactive_ci_live.live_repair(
            {**config, "sandbox_npm_egress": "true"}, None, "sha", Path(".")
        )
