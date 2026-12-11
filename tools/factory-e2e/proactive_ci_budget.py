"""Session reservations and a fixture-only, pre-call Messages budget."""

from __future__ import annotations

import hmac
import json
import os
import re
import sqlite3
import sys
from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from threading import Lock, Thread
from typing import Any
from urllib.error import HTTPError
from urllib.parse import urlsplit
from urllib.request import HTTPRedirectHandler, ProxyHandler, Request, build_opener

_MAX_REQUEST = 8 * 1024 * 1024
_MAX_RESPONSE = 16 * 1024 * 1024
MAX_CAMPAIGN_SLOTS = 12
_MAX_TOKEN_LIMIT = 8192

_RESERVATION_COLUMNS = {
    "slot": ("INTEGER", 0, None, 1, 0),
    "purpose": ("TEXT", 1, None, 0, 0),
    "candidate": ("TEXT", 1, None, 0, 0),
    "reserved_utc": ("TEXT", 1, "CURRENT_TIMESTAMP", 0, 0),
    "token_limit": ("INTEGER", 1, None, 0, 0),
}
_APPEND_ONLY_TRIGGER = re.compile(
    r'CREATE\s+TRIGGER\s+(?:\w+|"[^"]+"|`[^`]+`|\[[^\]]+\])\s+'
    r'BEFORE\s+(UPDATE|DELETE)\s+ON\s+(?:reservation|"reservation")\s+'
    r"BEGIN\s+SELECT\s+RAISE\s*\(\s*ABORT\s*,\s*'(?:[^']|'')*'\s*\)\s*;\s*END\s*;?",
    re.IGNORECASE,
)


class BudgetRefusal(Exception):
    pass


def count(value: Any) -> bool:
    return type(value) is int and value > 0


def _record(path: Path, data: dict[str, Any]) -> None:
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(fd, "w") as f:
        json.dump({"time_utc": datetime.now(UTC).isoformat(), **data}, f)
        f.write("\n")
        f.flush()
        os.fsync(f.fileno())


@dataclass(frozen=True)
class Reservation:
    slot: int
    candidate: str
    token_limit: int

    def record_launch(self, evidence: Path) -> Path:
        directory = evidence / "sessions" / str(self.slot)
        directory.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        try:
            directory.mkdir(mode=0o700)
        except FileExistsError:
            raise BudgetRefusal("session_already_started") from None
        _record(
            directory / "launch.json",
            {"slot": self.slot, "candidate": self.candidate, "token_limit": self.token_limit},
        )
        return directory

    def open_relay(self, evidence: Path) -> SessionBudget:
        return SessionBudget(self.token_limit, self.record_launch(evidence))


def _validate_ledger_schema(db: sqlite3.Connection) -> None:
    table = db.execute(
        "SELECT 1 FROM main.sqlite_schema WHERE type = 'table' AND name = 'reservation'"
    ).fetchone()
    columns = {
        column[1]: tuple(column[2:])
        for column in db.execute("PRAGMA main.table_xinfo(reservation)")
    }
    if table is None or columns != _RESERVATION_COLUMNS:
        raise BudgetRefusal("invalid_session_ledger_schema")

    events = set()
    for (definition,) in db.execute(
        "SELECT sql FROM main.sqlite_schema WHERE type = 'trigger' AND tbl_name = 'reservation'"
    ):
        guard = _APPEND_ONLY_TRIGGER.fullmatch(definition)
        if guard is None:
            raise BudgetRefusal("invalid_session_ledger_schema")
        events.add(guard[1].upper())
    if events != {"UPDATE", "DELETE"}:
        raise BudgetRefusal("invalid_session_ledger_schema")


def _next_slot(db: sqlite3.Connection) -> int:
    (slot,) = db.execute("SELECT COALESCE(MAX(slot), 0) + 1 FROM reservation").fetchone()
    return slot


def next_slot(ledger: Path) -> int:
    try:
        db = sqlite3.connect(ledger.resolve().as_uri() + "?mode=ro", uri=True)
        try:
            _validate_ledger_schema(db)
            return _next_slot(db)
        finally:
            db.close()
    except sqlite3.Error:
        raise BudgetRefusal("session_ledger_unavailable") from None


def reserve_session(
    ledger: Path, candidate: str, purpose: str, limit: int, *, expected_slot: int | None = None
) -> Reservation:
    if (
        not re.fullmatch(r"[0-9a-f]{40}", candidate)
        or not purpose.strip()
        or not count(limit)
        or limit > _MAX_TOKEN_LIMIT
    ):
        raise BudgetRefusal("invalid_session_reservation")
    try:
        db = sqlite3.connect(ledger.resolve().as_uri() + "?mode=rw", uri=True)
        try:
            with db:
                db.execute("BEGIN IMMEDIATE")
                _validate_ledger_schema(db)
                slot = _next_slot(db)
                if expected_slot is not None and slot != expected_slot:
                    raise BudgetRefusal("authorized_slot_unavailable")
                if slot > MAX_CAMPAIGN_SLOTS:
                    raise BudgetRefusal("session_reservation_refused")
                db.execute(
                    "INSERT INTO reservation(slot, purpose, candidate, token_limit) "
                    "VALUES (?, ?, ?, ?)",
                    (slot, purpose, candidate, limit),
                )
        finally:
            db.close()
    except sqlite3.IntegrityError:
        raise BudgetRefusal("session_reservation_refused") from None
    except sqlite3.Error:
        raise BudgetRefusal("session_ledger_unavailable") from None
    return Reservation(slot, candidate, limit)


@dataclass
class CallAllowance:
    maximum: int
    settled: bool = False


class SessionBudget:
    """Reserve one generation per forwarded request and refund proven unused output."""

    def __init__(self, limit: int, evidence: Path | None = None) -> None:
        if not count(limit):
            raise BudgetRefusal("invalid_token_limit")
        self._limit = limit
        self.remaining = limit
        self.evidence = evidence
        self._lock = Lock()
        self._calls = 0
        self._observed = 0
        self._tool_uses = 0
        self._uncertain = 0
        self._pending = 0
        self._closed = False
        self._overrun = False

    def charge(self, requested: int) -> CallAllowance:
        if not count(requested):
            raise BudgetRefusal("invalid_max_tokens")
        with self._lock:
            if self._closed or self.remaining == 0:
                raise BudgetRefusal("output_budget_exhausted")
            allowed = min(requested, self.remaining)
            self.remaining -= allowed
            self._calls += 1
            self._pending += allowed
            return CallAllowance(allowed)

    def settle(self, call: CallAllowance, output_tokens: int | None, *, tool_uses: int = 0) -> None:
        with self._lock:
            if call.settled:
                raise BudgetRefusal("duplicate_settlement")
            call.settled = True
            self._pending -= call.maximum
            if type(output_tokens) is not int or output_tokens < 0:
                self._uncertain += call.maximum
                return
            self._observed += output_tokens
            self._tool_uses += tool_uses
            if output_tokens > call.maximum:
                self._overrun = self._closed = True
                raise BudgetRefusal("upstream_output_limit_exceeded")
            self.remaining += call.maximum - output_tokens

    def finish(self) -> dict[str, Any]:
        with self._lock:
            self._closed = True
            summary = {
                "generation_requests": self._calls,
                "observed_output_tokens": self._observed,
                "observed_tool_uses": self._tool_uses,
                "charged_output_allowance": self._limit - self.remaining,
                "charged_unknown_output": self._uncertain + self._pending,
                "remaining_output_allowance": self.remaining,
                "overrun": self._overrun,
                "in_flight_output_allowance": self._pending,
            }
            if self.evidence is not None:
                _record(self.evidence / "termination.json", summary)
            return summary


def _definitive_usage(message: Any) -> int | None:
    if not isinstance(message, dict) or not isinstance(message.get("usage"), dict):
        return None
    output = message["usage"].get("output_tokens")
    return output if type(output) is int and output >= 0 else None


@dataclass
class StreamUsage:
    output: int | None = None
    ended: bool = False
    malformed: bool = False
    tool_uses: int = 0

    def observe(self, line: bytes) -> None:
        if not line.startswith(b"data:"):
            return
        try:
            message = json.loads(line.removeprefix(b"data:"))
        except ValueError:
            self.malformed = True
            return
        if not isinstance(message, dict):
            self.malformed = True
            return
        if message.get("type") == "message_delta":
            output = _definitive_usage(message)
            if output is None or (self.output is not None and output < self.output):
                self.malformed = True
            self.output = output
        elif message.get("type") == "message_stop":
            self.ended = True
        elif message.get("type") == "content_block_start":
            block = message.get("content_block")
            if isinstance(block, dict) and block.get("type") == "tool_use":
                self.tool_uses += 1
        elif message.get("type") == "error":
            self.malformed = True

    def definitive(self) -> int | None:
        return self.output if self.ended and not self.malformed else None


class _NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, *args: Any, **kwargs: Any) -> None:
        return None


@dataclass(frozen=True)
class RelayRoute:
    base_url: str
    model: str
    access_token: str = field(repr=False)
    upstream_headers: Mapping[str, str] = field(repr=False)
    forward_headers: tuple[str, ...] = ()
    max_tokens: int = _MAX_TOKEN_LIMIT
    stream_only: bool = False

    @classmethod
    def from_config(cls, config: Mapping[str, Any], access_token: str) -> RelayRoute:
        models = config.get("allowed_models")
        if (
            not isinstance(models, list)
            or len(models) != 1
            or not isinstance(models[0], str)
            or not re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9._-]*", models[0])
            or models[0].endswith("-high")
        ):
            raise BudgetRefusal("invalid_model_allowlist")
        try:
            upstream_headers = {
                name: Path(reference).read_text().strip()
                for name, reference in config.get("upstream_header_refs", {}).items()
            }
            return cls(
                config["base_url"],
                models[0],
                access_token,
                upstream_headers,
                tuple(config.get("forward_headers", ())),
                config.get("max_tokens", _MAX_TOKEN_LIMIT),
                config.get("stream_only", False),
            )
        except (AttributeError, KeyError, OSError, TypeError, ValueError):
            raise BudgetRefusal("invalid_model_route") from None

    def __post_init__(self) -> None:
        url = urlsplit(self.base_url)
        if (
            url.scheme not in ("http", "https")
            or not url.hostname
            or url.username is not None
            or url.password is not None
            or url.query
            or url.fragment
            or not self.model
            or not self.access_token
            or not count(self.max_tokens)
            or self.max_tokens > _MAX_TOKEN_LIMIT
            or type(self.stream_only) is not bool
            or any(
                not re.fullmatch(r"[A-Za-z0-9-]+", name)
                or any(ord(character) < 32 or ord(character) > 126 for character in value)
                for name, value in self.upstream_headers.items()
            )
            or any(
                name.lower() in {"authorization", "x-api-key", "host", "content-length"}
                for name in self.forward_headers
            )
        ):
            raise BudgetRefusal("invalid_model_route")


class _NoTurn:
    """What a relay records into when no capture is attached."""

    def stream_line(self, line: bytes) -> None:
        return None

    def message(self, message: dict[str, Any]) -> None:
        return None

    def fail(self, code: str) -> None:
        return None

    def done(self) -> None:
        return None


class _NoCapture:
    def begin(self, payload: dict[str, Any]) -> _NoTurn:
        return _NoTurn()


def relay_server(
    bind: tuple[str, int], route: RelayRoute, budget: SessionBudget, capture: Any = None
) -> ThreadingHTTPServer:
    """Serve the relay; `capture` (a proactive_ci_capture.TurnCapture) records each turn."""
    capture = capture if capture is not None else _NoCapture()
    opener = build_opener(ProxyHandler({}), _NoRedirect())

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, format: str, *args: Any) -> None:
            return

        def reject(self, code: int, reason: str) -> None:
            payload = json.dumps({"type": "error", "error": {"message": reason}}).encode()
            self.send_response(code)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)

        def do_POST(self) -> None:
            offered = self.headers.get("x-api-key") or self.headers.get(
                "Authorization", ""
            ).removeprefix("Bearer ")
            if not hmac.compare_digest(offered.encode(), route.access_token.encode()):
                self.reject(401, "invalid_relay_credential")
                return
            if self.path not in {"/v1/messages", "/v1/messages?beta=true"}:
                self.reject(404, "unsupported_model_operation")
                return
            size = self.headers.get("Content-Length", "")
            if not size.isascii() or not size.isdecimal() or len(size) > 8:
                self.reject(400, "invalid_model_request")
                return
            if not 0 < int(size) <= _MAX_REQUEST:
                self.reject(413, "invalid_model_request")
                return
            try:
                payload = json.loads(self.rfile.read(int(size)))
            except ValueError:
                self.reject(400, "invalid_model_request")
                return
            if not isinstance(payload, dict) or payload.get("model") != route.model:
                self.reject(400, "model_not_allowed")
                return
            if route.stream_only and payload.get("stream") is not True:
                self.reject(400, "stream_required")
                return
            tools = payload.get("tools", [])
            if (
                not isinstance(tools, list)
                or any(
                    not isinstance(tool, dict)
                    or tool.get("type", "custom") != "custom"
                    or not isinstance(tool.get("input_schema"), dict)
                    for tool in tools
                )
                or set(payload) & {"n", "best_of", "mcp_servers"}
            ):
                self.reject(400, "unsupported_model_operation")
                return
            try:
                requested = payload.get("max_tokens")
                if not count(requested):
                    raise BudgetRefusal("invalid_max_tokens")
                call = budget.charge(min(requested, route.max_tokens))
            except BudgetRefusal as error:
                self.reject(429, str(error))
                return
            payload["max_tokens"] = call.maximum
            self.forward(payload, call)

        def forward(self, payload: dict[str, Any], call: CallAllowance) -> None:
            headers = {
                name: self.headers[name] for name in route.forward_headers if name in self.headers
            }
            request = Request(
                route.base_url.rstrip("/") + self.path,
                data=json.dumps(payload).encode(),
                headers={**headers, **route.upstream_headers, "Content-Type": "application/json"},
                method="POST",
            )
            output = None
            tool_uses = 0
            started = False
            turn = capture.begin(payload)
            try:
                with opener.open(request, timeout=60) as upstream:
                    if upstream.headers.get_content_type() == "text/event-stream":
                        started = True
                        self.send_response(upstream.status)
                        self.send_header("Content-Type", "text/event-stream")
                        self.end_headers()
                        usage = StreamUsage()
                        for line in upstream:
                            usage.observe(line)
                            turn.stream_line(line)
                            self.wfile.write(line)
                            self.wfile.flush()
                        output = usage.definitive()
                        if output is not None:
                            tool_uses = usage.tool_uses
                    else:
                        if route.stream_only:
                            self.reject(502, "upstream_stream_required")
                            return
                        raw = upstream.read(_MAX_RESPONSE + 1)
                        if len(raw) > _MAX_RESPONSE:
                            self.reject(502, "model_response_too_large")
                            return
                        message = json.loads(raw)
                        turn.message(message)
                        output = _definitive_usage(message)
                        started = True
                        try:
                            budget.settle(call, output)
                        except BudgetRefusal:
                            pass  # Overrun is recorded; the response is still delivered.
                        self.send_response(upstream.status)
                        self.send_header("Content-Type", "application/json")
                        self.send_header("Content-Length", str(len(raw)))
                        self.end_headers()
                        self.wfile.write(raw)
            except HTTPError:
                turn.fail("upstream_request_refused")
                self.reject(502, "upstream_request_refused")
            except (OSError, ValueError):
                turn.fail("upstream_response_unverified")
                if not started:
                    self.reject(502, "upstream_response_unverified")
            finally:
                turn.done()
                if not call.settled:
                    budget.settle(call, output, tool_uses=tool_uses)

    class RelayServer(ThreadingHTTPServer):
        def handle_error(self, request: Any, client_address: Any) -> None:
            # Provider errors and request data are not part of relay evidence.
            return

    return RelayServer(bind, Handler)


def _session_capture(config: dict[str, Any], route: RelayRoute) -> Any:
    """Build the recorder from source the harness ships; failing to build it fails nothing."""
    source = config.get("capture_source")
    if not source:
        return None
    try:
        names: dict[str, Any] = {}
        exec(compile(source, "<capture>", "exec"), names)
        secrets = names["secret_values"](
            os.environ, [route.access_token, *route.upstream_headers.values()]
        )
        return names["TurnCapture"](config.get("slot"), secrets)
    except Exception:  # noqa: BLE001
        return None


def serve_session() -> None:
    config = json.loads(sys.stdin.readline())
    route = RelayRoute(**config["route"])
    budget = SessionBudget(config["token_limit"])
    capture = _session_capture(config, route)
    with relay_server((config["host"], config["port"]), route, budget, capture) as server:
        thread = Thread(target=server.serve_forever)
        thread.start()
        try:
            print(json.dumps({"port": server.server_port}), flush=True)
            sys.stdin.readline()
        finally:
            report = budget.finish()
            server.shutdown()
            thread.join()
        if config.get("capture_source"):
            report["capture"] = (
                capture.lines()
                if capture is not None
                else [{"slot": config.get("slot"), "capture_error": "capture_unavailable"}]
            )
        print(json.dumps(report), flush=True)


if __name__ == "__main__":
    serve_session()
