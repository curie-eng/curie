"""Record a model session's tool calls and results as redacted, bounded JSONL.

A live acceptance session once ended with the agent saying it could not reproduce
the failing test while the scripted transcript for the same seed reproduced it,
and nothing recorded what the agent's commands printed. This module is the
recorder. The relay (and the scripted replay server) feed it every Messages
request and response it already sees, so it depends on no product code.

The module is stdlib-only and carries no ``__future__`` import: the harness ships
its source into the relay pod and executes it there, next to the relay. Recording
never raises into the caller and never fails a session; anything it cannot
record becomes a ``capture_error`` line.
"""

import json
import os
import re
import threading
import time

RESULT_LIMIT = 8192
# The system prompt, model text and tool inputs get a wider cut than tool results.
TEXT_LIMIT = 32768
# What one session's recorder may hold in memory. Past it, whole entries are dropped
# (never cut), so a partial credential can never reach the harness.
MAX_CAPTURE_BYTES = 32 << 20
MIN_SECRET_LENGTH = 6
REDACTED = "[REDACTED]"
_MARKER = "\n[... truncated ...]\n"
_SECRET_SUFFIXES = ("TOKEN", "KEY", "SECRET")
_USAGE_FIELDS = (
    "input_tokens",
    "output_tokens",
    "cache_creation_input_tokens",
    "cache_read_input_tokens",
)

# Credential shapes. GitHub: ghp_/ghs_/gho_ (also ghu_/ghr_) and github_pat_.
# Slack: xox<letter>- and xapp-. Anthropic: sk-ant-.
_SHAPES = (
    re.compile(r"\bgh[pousr]_[A-Za-z0-9]{16,}"),
    re.compile(r"\bgithub_pat_[A-Za-z0-9_]{16,}"),
    re.compile(r"\bxox[a-zA-Z]-[A-Za-z0-9-]{8,}"),
    re.compile(r"\bxapp-[A-Za-z0-9-]{8,}"),
    re.compile(r"\bsk-ant-[A-Za-z0-9_-]{8,}"),
)
# A quote, possibly backslash-escaped (JSON text printed inside a JSON string).
_QUOTE = r"""\\?["']"""
# A value: quoted up to the matching quote, or bare up to whitespace, a quote, a
# separator or a closing brace.
_VALUE = r"""(?:(?P<q>\\?["'])(?:(?!(?P=q))[^\r\n])*(?P=q)|[^\s"',;}\\]+)"""
_BEARER = re.compile(
    r"(?i)\b(bearer)\s+(?:(?P<q>\\?[\"'])(?:(?!(?P=q))[^\r\n])*(?P=q)|[A-Za-z0-9._~+/=-]{8,})"
)
_AUTH_HEADER = re.compile(
    r"(?i)(?P<pre>" + _QUOTE + r"?\b(?:authorization|proxy-authorization|x-api-key|api-key|apikey"
    r"|x-auth-token)" + _QUOTE + r"?\s*[:=]\s*)(?:(?:bearer|basic|token)\s+)?" + _VALUE
)
# NAME=VALUE, NAME: VALUE and "NAME": "VALUE" for names ending in token, key or secret
# (ENV_STYLE, dotted, dashed, or camelCase), with an optional leading `export`.
_ASSIGNMENTS = (
    re.compile(
        r"(?i)(?P<pre>(?<![A-Za-z0-9])(?:[A-Za-z0-9]{1,40}[_.-]){0,8}(?:token|key|secret)"
        + _QUOTE
        + r"?\s*[:=]\s*)"
        + _VALUE
    ),
    re.compile(
        r"(?P<pre>(?<![A-Za-z0-9])[A-Za-z0-9_.-]{0,64}[a-z0-9](?:Token|Key|Secret)"
        + _QUOTE
        + r"?\s*[:=]\s*)"
        + _VALUE
    ),
)
_SECRET_NAME = re.compile(
    r"(?i:(?:[A-Za-z0-9]{1,40}[_.-]){0,8}(?:token|key|secret))"
    r"|[A-Za-z0-9_.-]{0,64}[a-z0-9](?:Token|Key|Secret)"
)


def secret_values(environ, extra=()):
    """Values to redact verbatim: env vars named *TOKEN, *KEY or *SECRET, plus extras.

    A value shorter than MIN_SECRET_LENGTH is skipped: replacing every "1" or "on"
    would shred the text without hiding anything.
    """
    found = set()
    for name, value in environ.items():
        if isinstance(value, str) and str(name).upper().endswith(_SECRET_SUFFIXES):
            found.add(value)
    for value in extra:
        if isinstance(value, str):
            found.add(value)
    return sorted((v for v in found if len(v) >= MIN_SECRET_LENGTH), key=len, reverse=True)


def redact(text, secrets=()):
    for value in secrets:
        text = text.replace(value, REDACTED)
    text = _AUTH_HEADER.sub(lambda m: m.group("pre") + REDACTED, text)
    text = _BEARER.sub(lambda m: m.group(1) + " " + REDACTED, text)
    for assignment in _ASSIGNMENTS:
        text = assignment.sub(lambda m: m.group("pre") + REDACTED, text)
    for shape in _SHAPES:
        text = shape.sub(REDACTED, text)
    return text


def truncate(text, limit=RESULT_LIMIT):
    """Return (text, original_bytes_or_None); keep the head and the tail within limit bytes."""
    if limit is None:
        return text, None
    raw = text.encode("utf-8", "replace")
    if len(raw) <= limit:
        return text, None
    keep = limit - len(_MARKER)
    tail = keep // 2
    head = keep - tail
    pieces = (
        raw[:head].decode("utf-8", "ignore"),
        _MARKER,
        raw[len(raw) - tail :].decode("utf-8", "ignore"),
    )
    return "".join(pieces), len(raw)


def clean_text(text, secrets=(), limit=RESULT_LIMIT):
    """Redact first, then cut, so a cut never leaves part of a credential.

    `limit=None` redacts without cutting; the relay pod uses that, because only the
    harness holds every secret it must hide and so only the harness may cut.
    """
    return truncate(redact(text, secrets), limit)


def scrub(value, secrets=(), limit=RESULT_LIMIT):
    if isinstance(value, str):
        return clean_text(value, secrets, limit)[0]
    if isinstance(value, dict):
        return {
            clean_text(str(k), secrets, limit)[0]: (
                REDACTED
                if isinstance(v, str) and _SECRET_NAME.fullmatch(str(k))
                else scrub(v, secrets, limit)
            )
            for k, v in value.items()
        }
    if isinstance(value, (list, tuple)):
        return [scrub(v, secrets, limit) for v in value]
    return value


def _block_text(block):
    body = block.get("content")
    if isinstance(body, list):
        return "\n".join(
            str(b.get("text", "")) for b in body if isinstance(b, dict) and b.get("type") == "text"
        )
    return "" if body is None else str(body)


def _trailing_tool_results(payload):
    """The tool_result blocks the client sent since the last assistant turn."""
    messages = payload.get("messages") if isinstance(payload, dict) else None
    blocks = []
    for message in reversed(messages if isinstance(messages, list) else ()):
        if not isinstance(message, dict) or message.get("role") == "assistant":
            break
        content = message.get("content")
        for block in content if isinstance(content, list) else ():
            if isinstance(block, dict) and block.get("type") == "tool_result":
                blocks.append(block)
    return list(reversed(blocks))


def _safe(method):
    def wrapper(self, *args, **kwargs):
        try:
            return method(self, *args, **kwargs)
        except Exception:  # noqa: BLE001
            self._capture.error("capture_failed_" + method.__name__)
            return None

    return wrapper


class _Turn:
    """One model response: collected from a stream or from a whole message."""

    def __init__(self, capture, sequence):
        self._capture = capture
        self._sequence = sequence
        self._blocks = {}
        self._error = None
        self._stop_reason = None
        self._usage = {}
        self._done = False

    def _take_usage(self, usage):
        if isinstance(usage, dict):
            for name in _USAGE_FIELDS:
                value = usage.get(name)
                if type(value) is int and value >= 0:
                    self._usage[name] = value

    @_safe
    def stream_line(self, line):
        if isinstance(line, str):
            line = line.encode("utf-8", "replace")
        if not line.startswith(b"data:"):
            return
        try:
            event = json.loads(line[len(b"data:") :])
        except ValueError:
            return
        if not isinstance(event, dict):
            return
        kind = event.get("type")
        index = event.get("index", 0)
        if kind == "content_block_start" and isinstance(event.get("content_block"), dict):
            block = event["content_block"]
            self._blocks[index] = {
                "type": block.get("type"),
                "id": block.get("id"),
                "name": block.get("name"),
                "text": block.get("text") or "",
                "input": block.get("input"),
                "json": "",
            }
        elif kind == "content_block_delta" and isinstance(event.get("delta"), dict):
            delta = event["delta"]
            block = self._blocks.setdefault(
                index,
                {"type": None, "id": None, "name": None, "text": "", "input": None, "json": ""},
            )
            if delta.get("type") == "text_delta":
                block["text"] += delta.get("text") or ""
            elif delta.get("type") == "input_json_delta":
                block["json"] += delta.get("partial_json") or ""
        elif kind == "message_start" and isinstance(event.get("message"), dict):
            self._take_usage(event["message"].get("usage"))
        elif kind == "message_delta" and isinstance(event.get("delta"), dict):
            self._stop_reason = event["delta"].get("stop_reason") or self._stop_reason
            self._take_usage(event.get("usage"))
        elif kind == "error":
            self._error = "upstream_stream_error"

    @_safe
    def message(self, message):
        content = message.get("content") if isinstance(message, dict) else None
        for index, block in enumerate(content if isinstance(content, list) else ()):
            if isinstance(block, dict):
                self._blocks[index] = {
                    "type": block.get("type"),
                    "id": block.get("id"),
                    "name": block.get("name"),
                    "text": block.get("text") or "",
                    "input": block.get("input"),
                    "json": "",
                }
        self._stop_reason = message.get("stop_reason") if isinstance(message, dict) else None
        self._take_usage(message.get("usage") if isinstance(message, dict) else None)

    @_safe
    def fail(self, code):
        self._error = code

    @_safe
    def done(self):
        if self._done:
            return
        self._done = True
        secrets = self._capture.secrets
        calls, text = [], []
        for index in sorted(k for k in self._blocks if isinstance(k, int)):
            block = self._blocks[index]
            if block["type"] == "text":
                text.append(block["text"])
            elif block["type"] == "tool_use":
                tool_input = block["input"]
                if block["json"]:
                    try:
                        tool_input = json.loads(block["json"])
                    except ValueError:
                        tool_input = {"unparsed_input": block["json"]}
                calls.append(
                    {
                        "id": block["id"],
                        "name": block["name"],
                        "input": scrub(tool_input if tool_input is not None else {}, secrets, None),
                    }
                )
        blocks = [redact(t, secrets) for t in text if t]
        record = {
            "text": blocks[-1] if blocks else None,
            "text_blocks": blocks,
            "tool_calls": calls,
            "stop_reason": self._stop_reason,
            "usage": dict(self._usage) or None,
            "_finished": time.monotonic(),
        }
        if self._error:
            record["error"] = self._error
        self._capture.finish_turn(self._sequence, record)


class _NoTurn:
    def stream_line(self, line):
        return None

    message = fail = stream_line

    def done(self):
        return None


class TurnCapture:
    """Collect model turns in arrival order; results join their call by tool_use_id."""

    def __init__(self, slot, secrets=()):
        self.slot = slot
        self.secrets = list(secrets)
        self._held = 0
        self._lock = threading.Lock()
        self._sequence = 0
        self._turns = {}
        self._results = {}
        self._arrived = {}
        self._system = None
        self._errors = []

    def error(self, code):
        with self._lock:
            if code not in self._errors:
                self._errors.append(code)

    def begin(self, payload):
        try:
            with self._lock:
                self._sequence += 1
                sequence = self._sequence
            now = time.monotonic()
            if sequence == 1:
                self._take_system(payload)
            for block in _trailing_tool_results(payload):
                text = redact(_block_text(block), self.secrets)
                if not self._reserve(len(text)):
                    continue
                result = {"text": text}
                if "is_error" in block:
                    result["is_error"] = block["is_error"]
                with self._lock:
                    if block.get("tool_use_id") not in self._results:
                        self._arrived[block.get("tool_use_id")] = now
                    self._results.setdefault(block.get("tool_use_id"), result)
            return _Turn(self, sequence)
        except Exception:  # noqa: BLE001
            self.error("capture_failed_begin")
            return _NoTurn()

    def _take_system(self, payload):
        system = payload.get("system") if isinstance(payload, dict) else None
        if isinstance(system, list):
            system = "\n".join(
                b["text"] for b in system if isinstance(b, dict) and isinstance(b.get("text"), str)
            )
        if isinstance(system, str):
            if self._reserve(len(system)):
                self._system = {"system_prompt": redact(system, self.secrets)}

    def _reserve(self, size):
        """Account for `size` held characters; refuse (and note it) past the memory bound."""
        with self._lock:
            if self._held + size <= MAX_CAPTURE_BYTES:
                self._held += size
                return True
            if "capture_size_limit" not in self._errors:
                self._errors.append("capture_size_limit")
            return False

    def finish_turn(self, sequence, record):
        if not self._reserve(len(json.dumps(record))):
            return
        with self._lock:
            self._turns[sequence] = record

    def lines(self):
        """The JSONL records: one per turn in request order, then any capture_error."""
        try:
            with self._lock:
                turns = sorted(self._turns.items())
                results = dict(self._results)
                arrived = dict(self._arrived)
                errors = list(self._errors)
                system = self._system
            out, used = [], set()
            if system is not None:
                out.append({"slot": self.slot, **system})
            for number, (_, record) in enumerate(turns, 1):
                record = dict(record)
                finished = record.pop("_finished", None)
                calls = []
                for call in record["tool_calls"]:
                    used.add(call["id"])
                    waited = None
                    if finished is not None and call["id"] in arrived:
                        waited = round(max(arrived[call["id"]] - finished, 0.0), 3)
                    calls.append(
                        {**call, "result": results.get(call["id"]), "duration_seconds": waited}
                    )
                out.append({"slot": self.slot, "turn": number, **record, "tool_calls": calls})
            unmatched = {k: v for k, v in results.items() if k not in used}
            if unmatched:
                out.append(
                    {
                        "slot": self.slot,
                        "unmatched_tool_results": [{"id": k, **v} for k, v in unmatched.items()],
                    }
                )
            out.extend({"slot": self.slot, "capture_error": code} for code in errors)
            return out
        except Exception:  # noqa: BLE001
            return [{"slot": self.slot, "capture_error": "capture_failed_lines"}]


def _final_cut(line, secrets):
    """Apply the 8 KB result limit, noting the size a result was cut from."""
    if not isinstance(line, dict):
        return line
    prompt = line.get("system_prompt")
    if isinstance(prompt, str):
        line["system_prompt"], original = clean_text(prompt, secrets, TEXT_LIMIT)
        if original is not None and "truncated_from_bytes" not in line:
            line["truncated_from_bytes"] = original
    calls = line.get("tool_calls")
    for call in calls if isinstance(calls, list) else ():
        result = call.get("result") if isinstance(call, dict) else None
        if isinstance(result, dict) and isinstance(result.get("text"), str):
            text, original = clean_text(result["text"], secrets)
            result["text"] = text
            if original is not None and "truncated_from_bytes" not in result:
                result["truncated_from_bytes"] = original
    return line


def write_capture(path, lines, secrets=()):
    """Write the JSONL file mode 600, redacting once more with the harness's secrets.

    Never prints. Raises only OSError-class problems; callers treat those as a
    capture failure, not a session failure.
    """
    body = "".join(
        json.dumps(scrub(_final_cut(line, secrets), secrets, TEXT_LIMIT), ensure_ascii=False) + "\n"
        for line in lines
    )
    descriptor = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(descriptor, "w", encoding="utf-8") as handle:
        os.fchmod(handle.fileno(), 0o600)
        handle.write(body)
        handle.flush()
        os.fsync(handle.fileno())
