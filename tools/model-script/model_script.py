"""Scripted Anthropic Messages endpoint for factory runs (#3814).

``serve`` replays a transcript. Requests are matched by the scrubbed first
user message and the number of assistant messages in that lane. An unexpected
request is answered as an error and fails the process. ``record`` proxies each
request to an Anthropic-compatible provider and appends its replay fields.

The Claude Agent SDK posts ``/v1/messages`` on ``CURIE_MODEL_BASE_URL`` and
usually sets ``stream: true``. Streaming frames follow the Messages streaming
events documented at https://platform.claude.com/docs/en/api/messages-streaming.
OpenRouter's Anthropic-compatible base is ``https://openrouter.ai/api``
(https://openrouter.ai/docs/api-reference/overview).
"""

from __future__ import annotations

import argparse
import json
import os
import re
import signal
import threading
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

# Above the 600 s upstream urlopen timeout, so close() outlasts any
# in-flight recorded exchange without waiting on idle keep-alive sockets.
CLOSE_DRAIN_TIMEOUT_S = 660.0

_VOLATILE = re.compile(
    r"https?://[^\s\"'\\<>]+"
    r"|toolu_[A-Za-z0-9]+"
    r"|msg_[A-Za-z0-9]+"
    r"|[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}"
    r"|\b[0-9a-f]{40}\b"
    r"|\b\d{4}-\d{2}-\d{2}(?:T\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:Z|[+-]\d{2}:\d{2})?)?"
    r"|\b\d+\.\d+\s*(?:seconds?|s)\b"
)
# The Claude Code CLI prepends this block to the first user message. The
# branch, status and recent commits are a workspace snapshot, and the block
# says it is not part of the user's message. The CLI bundled with
# claude-agent-sdk 0.2.188 reports Status: (unavailable) where 0.2.177
# recorded (clean). A lane key must not depend on that snapshot.
_GIT_STATUS_CONTEXT = re.compile(
    r"<system-reminder>\s*"
    r"As you answer the user's questions, you can use the following context:\s*"
    r"# gitStatus\b.*?"
    r"</system-reminder>\s*",
    re.DOTALL,
)


class UnexpectedRequest(RuntimeError):
    """A served request was not in the transcript."""


def scrub(text: str) -> str:
    """Replace volatile tokens so two runs of the same turn still match."""

    return _VOLATILE.sub("<v>", _GIT_STATUS_CONTEXT.sub("", text))


def request_key(request: dict[str, Any]) -> tuple[str, int] | None:
    """Identify a conversation lane and its next assistant response."""

    messages = request.get("messages")
    if not isinstance(messages, list):
        return None
    first_user = next(
        (
            message
            for message in messages
            if isinstance(message, dict) and message.get("role") == "user"
        ),
        None,
    )
    if first_user is None:
        return None
    content = first_user.get("content")
    if isinstance(content, str):
        text = content
    elif isinstance(content, list):
        text = "\n".join(
            block["text"]
            for block in content
            if isinstance(block, dict)
            and block.get("type") == "text"
            and isinstance(block.get("text"), str)
        )
    else:
        return None
    ordinal = sum(
        isinstance(message, dict) and message.get("role") == "assistant"
        for message in messages
    )
    return scrub(text), ordinal


def message_to_sse(message: dict[str, Any]) -> bytes:
    """Encode one Messages object as the SSE stream the SDK reads."""

    frames: list[str] = []

    def emit(event: str, data: dict[str, Any]) -> None:
        frames.append(f"event: {event}\ndata: {json.dumps(data, separators=(',', ':'))}\n\n")

    usage = message.get("usage")
    if not isinstance(usage, dict):
        usage = {}
    start: dict[str, Any] = {
        "id": message.get("id") or "msg_scripted",
        "type": "message",
        "role": "assistant",
        "model": message.get("model") or "scripted",
        "content": [],
        "stop_reason": None,
        "stop_sequence": None,
        "usage": {
            "input_tokens": usage.get("input_tokens", 1),
            "output_tokens": 0,
        },
    }
    emit("message_start", {"type": "message_start", "message": start})
    for index, block in enumerate(message.get("content") or []):
        if not isinstance(block, dict):
            continue
        kind = block.get("type")
        if kind == "tool_use":
            emit(
                "content_block_start",
                {
                    "type": "content_block_start",
                    "index": index,
                    "content_block": {
                        "type": "tool_use",
                        "id": block.get("id") or "toolu_scripted",
                        "name": block.get("name") or "tool",
                        "input": {},
                    },
                },
            )
            emit(
                "content_block_delta",
                {
                    "type": "content_block_delta",
                    "index": index,
                    "delta": {
                        "type": "input_json_delta",
                        "partial_json": json.dumps(block.get("input") or {}, separators=(",", ":")),
                    },
                },
            )
        else:
            emit(
                "content_block_start",
                {
                    "type": "content_block_start",
                    "index": index,
                    "content_block": {"type": "text", "text": ""},
                },
            )
            emit(
                "content_block_delta",
                {
                    "type": "content_block_delta",
                    "index": index,
                    "delta": {"type": "text_delta", "text": str(block.get("text") or "")},
                },
            )
        emit("content_block_stop", {"type": "content_block_stop", "index": index})
    emit(
        "message_delta",
        {
            "type": "message_delta",
            "delta": {
                "stop_reason": message.get("stop_reason") or "end_turn",
                "stop_sequence": None,
            },
            "usage": {"output_tokens": usage.get("output_tokens", 1)},
        },
    )
    emit("message_stop", {"type": "message_stop"})
    return "".join(frames).encode()


def sse_to_message(body: bytes) -> dict[str, Any] | None:
    """Assemble a Messages object from an SSE body, or None when it is not one."""

    text = body.decode("utf-8", errors="replace")
    if "event:" not in text:
        return None
    message: dict[str, Any] | None = None
    blocks: list[dict[str, Any]] = []
    partials: dict[int, list[str]] = {}
    stop_reason = "end_turn"
    for chunk in text.split("\n\n"):
        event = ""
        data = ""
        for line in chunk.splitlines():
            if line.startswith("event:"):
                event = line.split(":", 1)[1].strip()
            elif line.startswith("data:"):
                data += line.split(":", 1)[1].strip()
        if not data or data == "[DONE]":
            continue
        try:
            payload = json.loads(data)
        except json.JSONDecodeError:
            return None
        if event == "message_start" and isinstance(payload.get("message"), dict):
            message = dict(payload["message"])
            message["content"] = []
        elif event == "content_block_start":
            block = payload.get("content_block")
            if isinstance(block, dict):
                blocks.append(dict(block))
                partials[int(payload.get("index") or len(blocks) - 1)] = []
        elif event == "content_block_delta":
            index = int(payload.get("index") or 0)
            delta = payload.get("delta") if isinstance(payload.get("delta"), dict) else {}
            if delta.get("type") == "text_delta":
                partials.setdefault(index, []).append(str(delta.get("text") or ""))
            elif delta.get("type") == "input_json_delta":
                partials.setdefault(index, []).append(str(delta.get("partial_json") or ""))
        elif event == "message_delta":
            delta = payload.get("delta") if isinstance(payload.get("delta"), dict) else {}
            if delta.get("stop_reason"):
                stop_reason = str(delta["stop_reason"])
    if message is None:
        return None
    content: list[dict[str, Any]] = []
    for index, block in enumerate(blocks):
        joined = "".join(partials.get(index, []))
        if block.get("type") == "tool_use":
            try:
                tool_input = json.loads(joined) if joined else {}
            except json.JSONDecodeError:
                tool_input = {}
            content.append(
                {
                    "type": "tool_use",
                    "id": block.get("id"),
                    "name": block.get("name"),
                    "input": tool_input,
                }
            )
        else:
            content.append({"type": "text", "text": joined or str(block.get("text") or "")})
    message["content"] = content
    message["stop_reason"] = stop_reason
    return message


def load_transcript(path: Path) -> list[dict[str, Any]]:
    raw = json.loads(path.read_text())
    exchanges = raw.get("exchanges") if isinstance(raw, dict) else None
    if not isinstance(exchanges, list):
        raise ValueError("transcript exchanges must be a list")
    for exchange in exchanges:
        if (
            not isinstance(exchange, dict)
            or set(exchange) != {"lane_key", "ordinal", "message"}
            or not isinstance(exchange["lane_key"], str)
            or type(exchange["ordinal"]) is not int
            or exchange["ordinal"] < 0
            or not isinstance(exchange["message"], dict)
        ):
            raise ValueError("transcript exchange requires lane_key, ordinal, and message")
        # A transcript stores the key the scrubber produced when the exchange was
        # recorded. Derive it again so a gitStatus snapshot from an older CLI
        # is not part of the key.
        exchange["lane_key"] = scrub(exchange["lane_key"])
    return exchanges


def dump_transcript(path: Path, exchanges: list[dict[str, Any]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        json.dumps({"version": 1, "exchanges": exchanges}, indent=2) + "\n"
    )


class ModelScript:
    """One loopback or pod-facing Messages server."""

    def __init__(
        self,
        transcript: Path,
        *,
        record: bool = False,
        upstream: str = "https://openrouter.ai/api",
        host: str = "127.0.0.1",
        port: int = 0,
        capture_dir: Path | None = None,
        issue_of: Callable[[dict[str, Any]], int | None] | None = None,
        tag: Callable[[dict[str, Any]], str | None] | None = None,
    ) -> None:
        self.transcript = transcript
        # Tests only: one JSON file per Messages request, with the raw issue number
        # and the system prompt, which the transcript itself never stores.
        self.capture_dir = capture_dir
        self._issue_of = issue_of
        self._tag = tag
        self._sequence = 0
        self.recorded_tags: list[str | None] = []
        self.record = record
        self.upstream = upstream.rstrip("/")
        self.host = host
        self._record_key = os.environ.get("CURIE_FACTORY_RECORD_KEY", "") if record else ""
        if record and not self._record_key:
            raise ValueError("recording requires CURIE_FACTORY_RECORD_KEY")
        self._exchanges = [] if record else load_transcript(transcript)
        self._used: set[int] = set()
        self.unexpected: list[dict[str, Any]] = []
        self._lock = threading.Lock()
        self._in_flight = 0
        self._idle = threading.Condition()
        script = self

        class Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, fmt: str, *args: Any) -> None:
                return

            def do_GET(self) -> None:  # noqa: N802
                with script._serving():
                    self._get()

            def do_POST(self) -> None:  # noqa: N802
                with script._serving():
                    self._post()

            def _get(self) -> None:
                if self.path.split("?", 1)[0] in {"/", "/health"}:
                    body = b'{"ok":true}'
                    self.send_response(200)
                    self.send_header("Content-Type", "application/json")
                    self.send_header("Content-Length", str(len(body)))
                    self.end_headers()
                    self.wfile.write(body)
                    return
                script._reject(self, "GET", self.path, b"")

            def _post(self) -> None:
                length = int(self.headers.get("Content-Length", "0"))
                body = self.rfile.read(length)
                path = self.path.split("?", 1)[0]
                if path != "/v1/messages":
                    script._reject(self, "POST", path, body)
                    return
                script._capture(body)
                if script.record:
                    script._record(self, path, body)
                    return
                script._serve(self, path, body)

        self._server = ThreadingHTTPServer((host, port), Handler)
        self._thread = threading.Thread(target=self._server.serve_forever, daemon=True)
        self._closed = False

    @property
    def port(self) -> int:
        return int(self._server.server_address[1])

    @property
    def base_url(self) -> str:
        host = self.host if self.host != "0.0.0.0" else "127.0.0.1"
        return f"http://{host}:{self.port}"

    def start(self) -> None:
        self._thread.start()

    def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        if self._thread.is_alive():
            self._server.shutdown()
            self._thread.join(timeout=5)
        with self._idle:
            drained = self._idle.wait_for(
                lambda: self._in_flight == 0, timeout=CLOSE_DRAIN_TIMEOUT_S
            )
            in_flight = self._in_flight
        self._server.server_close()
        if self.record:
            with self._lock:
                dump_transcript(self.transcript, list(self._exchanges))
        if not drained:
            # A request still in flight may be charged upstream yet never
            # reach the transcript, so the close must not pass.
            raise RuntimeError(
                f"model endpoint drain timed out with {in_flight} request(s) still in flight"
                + (f"; {len(self.unexpected)} unexpected request(s)" if self.unexpected else "")
            )
        if self.unexpected:
            raise UnexpectedRequest(
                f"unexpected model request: {len(self.unexpected)} request(s) "
                "were not in the transcript"
            )

    @contextmanager
    def _serving(self) -> Iterator[None]:
        with self._idle:
            self._in_flight += 1
        try:
            yield
        finally:
            with self._idle:
                self._in_flight -= 1
                self._idle.notify_all()

    def _capture(self, body: bytes) -> None:
        if self.capture_dir is None:
            return
        request = _safe_json(body)
        key = request_key(request)
        if self._issue_of is not None:
            issue = self._issue_of(request)
        else:
            found = _FIRST_ISSUE.search(_first_user_text(request))
            issue = int(found.group(1)) if found else None
        tools = request.get("tools")
        system = request.get("system")
        if isinstance(system, str):
            system_text = system
        elif isinstance(system, list):
            system_text = "\n".join(
                b["text"] for b in system if isinstance(b, dict) and isinstance(b.get("text"), str)
            )
        else:
            system_text = ""
        with self._lock:
            self._sequence += 1
            sequence = self._sequence
            self.capture_dir.mkdir(parents=True, exist_ok=True)
            (self.capture_dir / f"{sequence:06d}.json").write_text(
                json.dumps(
                    {
                        "sequence": sequence,
                        "lane_key": key[0] if key else None,
                        "ordinal": key[1] if key else None,
                        "issue": issue,
                        "system": system_text,
                        "tools": [
                            t["name"]
                            for t in tools
                            if isinstance(t, dict) and isinstance(t.get("name"), str)
                        ]
                        if isinstance(tools, list)
                        else [],
                    },
                    indent=2,
                )
                + "\n"
            )

    def _match(self, method: str, path: str, body: bytes) -> dict[str, Any] | None:
        if method != "POST" or path != "/v1/messages":
            return None
        parsed = _safe_json(body)
        wanted = request_key(parsed)
        if wanted is None:
            return None
        for index, exchange in enumerate(self._exchanges):
            if index in self._used:
                continue
            if (exchange["lane_key"], exchange["ordinal"]) == wanted:
                self._used.add(index)
                return exchange
        return None

    def _serve(self, handler: BaseHTTPRequestHandler, path: str, body: bytes) -> None:
        with self._lock:
            exchange = self._match("POST", path, body)
            if exchange is None:
                self.unexpected.append(
                    {
                        "method": "POST",
                        "path": path,
                        "key": request_key(_safe_json(body)),
                    }
                )
        if exchange is None:
            payload = json.dumps(
                {
                    "type": "error",
                    "error": {
                        "type": "unexpected_request",
                        "message": "unexpected model request: the transcript has no unused "
                        "exchange for this lane and ordinal",
                    },
                }
            ).encode()
            handler.send_response(422)
            handler.send_header("Content-Type", "application/json")
            handler.send_header("Content-Length", str(len(payload)))
            handler.end_headers()
            handler.wfile.write(payload)
            return
        request = _safe_json(body)
        wants_stream = bool(request.get("stream"))
        if wants_stream:
            payload = message_to_sse(exchange["message"])
            content_type = "text/event-stream"
        else:
            payload = json.dumps(exchange["message"]).encode()
            content_type = "application/json"
        handler.send_response(200)
        handler.send_header("Content-Type", content_type)
        handler.send_header("Content-Length", str(len(payload)))
        handler.end_headers()
        handler.wfile.write(payload)

    def _record(self, handler: BaseHTTPRequestHandler, path: str, body: bytes) -> None:
        key = request_key(_safe_json(body))
        if key is None:
            self._reject(handler, "POST", path, body)
            return
        headers = {
            "Content-Type": handler.headers.get("Content-Type", "application/json"),
            "x-api-key": self._record_key,
        }
        for name in ("anthropic-version", "anthropic-beta"):
            value = handler.headers.get(name)
            if value:
                headers[name] = value
        request = Request(
            self.upstream + path,
            data=body,
            headers=headers,
            method="POST",
        )
        try:
            with urlopen(request, timeout=600) as response:
                status = response.status
                content_type = response.headers.get("Content-Type", "application/json")
                payload = response.read()
        except HTTPError as exc:
            status = exc.code
            header = exc.headers.get("Content-Type") if exc.headers else None
            content_type = header or "application/json"
            payload = exc.read()
        except URLError as exc:
            payload = json.dumps({"type": "error", "error": {"message": str(exc.reason)}}).encode()
            status = 502
            content_type = "application/json"
        if status < 400:
            message = None
            if "event-stream" in content_type:
                message = sse_to_message(payload)
            else:
                try:
                    parsed = json.loads(payload)
                except json.JSONDecodeError:
                    parsed = None
                if isinstance(parsed, dict) and parsed.get("type") == "message":
                    message = parsed
            if message is None:
                status = 502
                content_type = "application/json"
                payload = (
                    b'{"type":"error","error":{"message":'
                    b'"provider returned no Messages response"}}'
                )
            else:
                tag = self._tag(_safe_json(body)) if self._tag is not None else None
                with self._lock:
                    self._exchanges.append(
                        {"lane_key": key[0], "ordinal": key[1], "message": message}
                    )
                    if self._tag is not None:
                        self.recorded_tags.append(tag)
        handler.send_response(status)
        handler.send_header("Content-Type", content_type)
        handler.send_header("Content-Length", str(len(payload)))
        handler.end_headers()
        handler.wfile.write(payload)

    def _reject(self, handler: BaseHTTPRequestHandler, method: str, path: str, body: bytes) -> None:
        with self._lock:
            self.unexpected.append({"method": method, "path": path.split("?", 1)[0]})
        payload = b'{"type":"error","error":{"type":"unexpected_request"}}'
        handler.send_response(422)
        handler.send_header("Content-Type", "application/json")
        handler.send_header("Content-Length", str(len(payload)))
        handler.end_headers()
        handler.wfile.write(payload)


_FIRST_ISSUE = re.compile(r"/issues/(\d+)\b")


def _first_user_text(request: dict[str, Any]) -> str:
    for message in request.get("messages") or []:
        if isinstance(message, dict) and message.get("role") == "user":
            content = message.get("content")
            if isinstance(content, str):
                return content
            if isinstance(content, list):
                return "\n".join(
                    b["text"]
                    for b in content
                    if isinstance(b, dict) and isinstance(b.get("text"), str)
                )
            return ""
    return ""


def _safe_json(body: bytes) -> dict[str, Any]:
    try:
        parsed = json.loads(body) if body else {}
    except (json.JSONDecodeError, UnicodeDecodeError):
        return {}
    return parsed if isinstance(parsed, dict) else {}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    serve = commands.add_parser("serve", help="Replay a transcript")
    serve.add_argument("--transcript", type=Path, required=True)
    serve.add_argument("--host", default="127.0.0.1")
    serve.add_argument("--port", type=int, default=0)
    serve.add_argument("--capture-dir", type=Path, default=None)
    record = commands.add_parser("record", help="Proxy to a provider and write a transcript")
    record.add_argument("--output", type=Path, required=True)
    record.add_argument("--upstream", default="https://openrouter.ai/api")
    record.add_argument("--host", default="127.0.0.1")
    record.add_argument("--port", type=int, default=0)
    record.add_argument("--capture-dir", type=Path, default=None)
    args = parser.parse_args(argv)
    recording = args.command == "record"
    try:
        script = ModelScript(
            args.output if recording else args.transcript,
            record=recording,
            upstream=getattr(args, "upstream", "https://openrouter.ai/api"),
            host=args.host,
            port=args.port,
            capture_dir=args.capture_dir,
        )
    except (OSError, ValueError) as exc:
        parser.exit(1, f"model-script: {exc}\n")
    stop = threading.Event()

    def _stop(_signum: int, _frame: Any) -> None:
        stop.set()

    signal.signal(signal.SIGINT, _stop)
    signal.signal(signal.SIGTERM, _stop)
    try:
        script.start()
        print(
            json.dumps(
                {
                    "base_url": script.base_url,
                    "mode": args.command,
                    "transcript": str(args.output if recording else args.transcript),
                }
            ),
            flush=True,
        )
        while not stop.wait(0.2) and not script.unexpected:
            pass
        script.close()
    except UnexpectedRequest as exc:
        print(f"model-script: {exc}", flush=True)
        return 1
    except (OSError, ValueError) as exc:
        parser.exit(1, f"model-script: {exc}\n")
    return 1 if script.unexpected else 0


if __name__ == "__main__":
    raise SystemExit(main())
