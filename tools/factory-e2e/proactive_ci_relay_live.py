"""Start the fixture's single reserved relay and collect its terminal receipt."""

from __future__ import annotations

import json
import os
import re
import secrets
import select
import subprocess
import sys
from collections.abc import Iterator, Sequence
from contextlib import contextmanager
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any

import proactive_ci_budget
import proactive_ci_capture
from proactive_ci_budget import BudgetRefusal, RelayRoute, Reservation
from proactive_ci_observation import Unverified, read_object, write_observation

# The session's tool-call and result log, written next to its launch record.
CAPTURE_FILE = "capture.jsonl"

_PROBE = """
import json
import os
import sys
import tempfile
import urllib.request
class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *args):
        return None
route = json.load(sys.stdin)
request = urllib.request.Request(
    route["base_url"].rstrip("/") + "/v1/models",
    headers=route["upstream_headers"],
)
with tempfile.TemporaryDirectory() as home:
    os.environ.clear()
    os.environ["HOME"] = home
    os.chdir(home)
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}), NoRedirect())
    with opener.open(request, timeout=20) as response:
        models = json.load(response)["data"]
sys.exit(0 if any(
    isinstance(item, dict)
    and item.get("id") == route["model"]
    and item.get("owned_by") == "anthropic"
    for item in models
) else 1)
"""


@dataclass(frozen=True)
class SessionRelay:
    route: RelayRoute
    token_limit: int
    slot: int


@dataclass(frozen=True)
class Rehearsal(SessionRelay):
    """Use a streaming upstream that retries only before any output."""

    issue_number: int

    @classmethod
    def from_config(cls, config: dict[str, Any], sha: str) -> Rehearsal:
        try:
            spec = config["repair"]
            token_limit = spec["token_limit"]
            slot = spec["slot"]
            issue = spec["issue_number"]
            route_config = spec["route"]
            if (
                type(token_limit) is not int
                or not 1 <= token_limit <= 8192
                or type(slot) is not int
                or slot < 1
                or type(issue) is not int
                or issue < 1
                or route_config.get("stream_only") is not True
                or type(route_config.get("max_tokens")) is not int
            ):
                raise Unverified("invalid_live_relay_limits")
            route = RelayRoute.from_config(route_config, secrets.token_urlsafe(32))
            if (
                not re.fullmatch(r"claude-[a-z0-9]+(?:-[a-z0-9]+)*", route.model)
                or route.model.endswith("-high")
                or not 1 <= route.max_tokens <= token_limit
                or not route.upstream_headers
            ):
                raise Unverified("invalid_live_relay_route")
            approval = read_object(Path(spec["authorization_ref"]))
            if approval != {
                "candidate": sha,
                "repository_id": config["fixture"]["repository_id"],
                "namespace": config["install"]["namespace"],
                "issue_number": issue,
                "slot": slot,
                "model": route.model,
                "base_url": route.base_url,
                "max_tokens": route.max_tokens,
                "token_limit": token_limit,
            }:
                raise Unverified("live_slot_authorization_mismatch")
        except (AttributeError, KeyError, OSError, TypeError, ValueError, BudgetRefusal):
            raise Unverified("live_relay_configuration_unavailable") from None
        return cls(route, token_limit, slot, issue)


def relay_source() -> str:
    path = proactive_ci_budget.__file__
    if path is None:
        raise Unverified("live_relay_source_unavailable")
    try:
        source = Path(path).read_text(encoding="utf-8")
        compile(source, path, "exec")
    except (OSError, SyntaxError, ValueError):
        raise Unverified("live_relay_source_unavailable") from None
    if not source.strip():
        raise Unverified("live_relay_source_unavailable")
    return source


def capture_source() -> str | None:
    """The recorder's source, shipped to the relay pod; None records a capture_error."""
    try:
        source = Path(proactive_ci_capture.__file__ or "").read_text(encoding="utf-8")
        compile(source, "proactive_ci_capture", "exec")
    except (OSError, SyntaxError, ValueError):
        return None
    return source


def store_capture(
    path: Path, lines: Any, slot: int | None, secrets_in_use: Sequence[str] = ()
) -> None:
    """Write the session's capture file. Recording never fails the session: any
    problem leaves a capture_error line, or nothing when even that cannot be written."""
    secret_list = proactive_ci_capture.secret_values(os.environ, secrets_in_use)
    if not isinstance(lines, list) or not all(isinstance(line, dict) for line in lines):
        lines = [{"slot": slot, "capture_error": "capture_unavailable"}]
    try:
        proactive_ci_capture.write_capture(path, lines, secret_list)
    except Exception:  # noqa: BLE001
        try:
            proactive_ci_capture.write_capture(
                path, [{"slot": slot, "capture_error": "capture_write_failed"}], secret_list
            )
        except Exception:  # noqa: BLE001
            return


def probe_model(route: RelayRoute, python: Sequence[str] = (sys.executable,)) -> None:
    result = subprocess.run(
        [*python, "-I", "-c", _PROBE],
        input=json.dumps(asdict(route)),
        text=True,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        timeout=25,
        check=False,
    )
    if result.returncode:
        raise Unverified("live_route_authentication_unverified")


@contextmanager
def running_relay(
    command: list[str],
    rehearsal: SessionRelay,
    reservation: Reservation,
    evidence: Path,
    *,
    host: str,
    port: int,
) -> Iterator[tuple[int, dict[str, Any]]]:
    if reservation.slot != rehearsal.slot or reservation.token_limit != rehearsal.token_limit:
        raise Unverified("relay_reservation_mismatch")
    directory = reservation.record_launch(evidence)
    terminal: dict[str, Any] = {}
    shipped = capture_source()
    with subprocess.Popen(
        command, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL
    ) as process:
        assert process.stdin is not None and process.stdout is not None
        try:
            payload = {
                "route": asdict(rehearsal.route),
                "token_limit": reservation.token_limit,
                "host": host,
                "port": port,
                "slot": reservation.slot,
                **({"capture_source": shipped} if shipped else {}),
            }
            process.stdin.write(json.dumps(payload).encode() + b"\n")
            process.stdin.flush()
            if not select.select([process.stdout], [], [], 30)[0]:
                raise Unverified("live_relay_start_timeout")
            ready = json.loads(process.stdout.readline())
            if (
                not isinstance(ready, dict)
                or type(ready.get("port")) is not int
                or not 1 <= ready["port"] <= 65535
            ):
                raise Unverified("live_relay_start_unverified")
            if port and ready["port"] != port:
                raise Unverified("live_relay_port_mismatch")
            yield ready["port"], terminal
        finally:
            try:
                stdout, _ = process.communicate(input=b"stop\n", timeout=75)
                if process.returncode == 0:
                    terminal.update(json.loads(stdout))
            except (OSError, ValueError, subprocess.SubprocessError):
                if process.poll() is None:
                    process.kill()
                process.communicate()
            finally:
                lines = terminal.pop("capture", None)
                if shipped is None:
                    lines = [
                        {"slot": reservation.slot, "capture_error": "capture_source_unavailable"}
                    ]
                route = rehearsal.route
                store_capture(
                    directory / CAPTURE_FILE,
                    lines,
                    reservation.slot,
                    [route.access_token, *route.upstream_headers.values()],
                )
                write_observation(
                    directory / "termination.json",
                    terminal or {"status": "usage_unverified"},
                )


# A scripted reply cannot read tool output, so a transcript that runs the admitted
# step's real commands would otherwise publish whatever they printed. The gate
# does what a live model does: when the previous turn's tool call failed, it
# stops, proposing and publishing nothing.
GATE_SOURCE = """
STOPPED = "A sandbox command failed, so I am stopping without proposing or publishing a repair."


def tool_blocks(request):
    # The tool_result blocks the client sent since the last assistant turn. The
    # runner appends a trailing system message (its budget line) after them, so
    # the last message is not the one that carries them.
    messages = request.get("messages") if isinstance(request, dict) else None
    blocks = []
    for message in reversed(messages if isinstance(messages, list) else ()):
        if not isinstance(message, dict) or message.get("role") == "assistant":
            break
        content = message.get("content")
        for block in content if isinstance(content, list) else ():
            if isinstance(block, dict) and block.get("type") == "tool_result":
                blocks.append(block)
    return blocks


def _text(block):
    body = block.get("content")
    if isinstance(body, list):
        body = " ".join(str(b.get("text", "")) for b in body if isinstance(b, dict))
    return str(body)


def tool_failed(request):
    # The runner's bash tool sets no error flag, so the transcript's commands print
    # SANDBOX_STEP_FAILED; an error flag from any other tool counts as well.
    return any(
        block.get("is_error") is True or "SANDBOX_STEP_FAILED" in _text(block)
        for block in tool_blocks(request)
    )


def result_facts(request):
    return [
        {"is_error": block.get("is_error") is True, "text": _text(block)[-160:]}
        for block in tool_blocks(request)
    ]


def lane_of(request):
    # A conversation is its first user message; every later request carries it.
    messages = request.get("messages") if isinstance(request, dict) else None
    for message in messages if isinstance(messages, list) else ():
        if isinstance(message, dict) and message.get("role") == "user":
            return json.dumps(message.get("content"), sort_keys=True)
    return None


def install_gate(server, capture=None):
    match = server._match
    stopped = []
    seen = []
    # A lane the gate stopped stays stopped: the worker re-prompts an unpublished
    # turn once, and the transcript's later exchanges must not answer it.
    stopped_lanes = set()

    def record(request, reply):
        # Recording is best effort: it never changes the reply or fails the session.
        try:
            turn = capture.begin(request)
            message = reply.get("message") if isinstance(reply, dict) else None
            if isinstance(message, dict):
                turn.message(message)
            else:
                turn.fail("unexpected_request")
            turn.done()
        except Exception:
            pass

    def gated(method, path, body):
        try:
            request = json.loads(body)
        except ValueError:
            request = None
        seen.extend(result_facts(request))
        lane = lane_of(request)
        if method == "POST" and path == "/v1/messages" and (
            tool_failed(request) or (lane is not None and lane in stopped_lanes)
        ):
            stopped_lanes.add(lane)
            stopped.append(1)
            reply = {
                "message": {
                    "id": "msg_gate_stop",
                    "type": "message",
                    "role": "assistant",
                    "model": "scripted-gate",
                    "content": [{"type": "text", "text": STOPPED}],
                    "stop_reason": "end_turn",
                    "stop_sequence": None,
                    "usage": {"input_tokens": 1, "output_tokens": 1},
                }
            }
        else:
            reply = match(method, path, body)
        if capture is not None and method == "POST" and path == "/v1/messages":
            record(request, reply)
        return reply

    server._match = gated
    return stopped, seen
"""

_SCRIPTED = (
    """
import json
import os
import sys
import tempfile
from pathlib import Path
payload = json.loads(sys.stdin.readline())
env = {"__name__": "proactive_scripted_model"}
exec(compile(payload["source"], "<scripted model>", "exec"), env)
capture = None
if payload.get("capture_source"):
    try:
        names = {}
        exec(compile(payload["capture_source"], "<capture>", "exec"), names)
        capture = names["TurnCapture"](None, names["secret_values"](os.environ))
    except Exception:
        capture = None
"""
    + GATE_SOURCE
    + """
with tempfile.TemporaryDirectory() as scratch:
    path = Path(scratch) / "transcript.json"
    path.write_text(json.dumps(payload["transcript"]))
    server = env["ModelScript"](path, host="0.0.0.0", port=payload["port"])
    stopped, seen = install_gate(server, capture)
    server.start()
    try:
        print(json.dumps({"port": server.port}), flush=True)
        if sys.stdin.readline().strip() != "stop":
            raise RuntimeError("model relay input closed")
    finally:
        server.close()
    report = {"served": len(server._used), "stopped": len(stopped), "tool_results": seen[-12:]}
    if payload.get("capture_source"):
        report["capture"] = (
            capture.lines()
            if capture is not None
            else [{"slot": None, "capture_error": "capture_unavailable"}]
        )
    print(json.dumps(report), flush=True)
"""
)


@contextmanager
def running_scripted_model(
    command: list[str],
    source: str,
    transcript: dict[str, Any],
    port: int,
    capture: Path | None = None,
) -> Iterator[dict[str, Any]]:
    """Run the harness's replay server with no provider route in the relay pod.

    `capture` names the session's private capture file; the replay server records
    the same tool calls and results a live relay does, so a zero-slot run proves it.
    """
    terminal: dict[str, Any] = {}
    shipped = capture_source() if capture is not None else None
    with subprocess.Popen(
        [*command, "-c", _SCRIPTED],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.DEVNULL,
    ) as process:
        assert process.stdin is not None and process.stdout is not None
        try:
            payload = {
                "source": source,
                "transcript": transcript,
                "port": port,
                **({"capture_source": shipped} if shipped else {}),
            }
            process.stdin.write(json.dumps(payload).encode() + b"\n")
            process.stdin.flush()
            if not select.select([process.stdout], [], [], 30)[0]:
                raise Unverified("scripted_model_start_timeout")
            ready = json.loads(process.stdout.readline())
            if ready != {"port": port}:
                raise Unverified("scripted_model_start_unverified")
            yield terminal
        finally:
            try:
                stdout, _ = process.communicate(input=b"stop\n", timeout=75)
                if process.returncode == 0:
                    terminal.update(json.loads(stdout))
            except (OSError, ValueError, subprocess.SubprocessError):
                if process.poll() is None:
                    process.kill()
                process.communicate()
            finally:
                if capture is not None:
                    lines = terminal.pop("capture", None)
                    if shipped is None:
                        lines = [{"slot": None, "capture_error": "capture_source_unavailable"}]
                    store_capture(capture, lines, None)
