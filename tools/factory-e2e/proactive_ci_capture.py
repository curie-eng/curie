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
# ---- Redaction by name, not by value shape.
#
# A value is secret when the NAME it is bound to says so (token, key, secret,
# password, authorization, cookie, credential), whatever the value looks like.
# Text is scanned for `name <sep> value` bindings; structured tool inputs are
# redacted by key. Every text pattern is line-bound: separators use `[ \t]*`, never
# `\s*`, so an empty value redacts and consumes nothing, and a match cannot swallow
# the next line's name. Quoted values may span lines, bounded.
_NAME_WORDS = frozenset(
    ("token", "key", "secret", "password", "passwd", "passphrase", "authorization")
    + ("cookie", "credential", "credentials", "apikey", "tokens", "secrets", "passwords")
    + ("cookies", "passphrases")
)
_NAME_SUFFIXES = ("token", "secret", "password", "passwd", "apikey", "accesskey")
# Substrings that mark a dict key as secret (structured inputs are matched loosely).
_KEY_PARTS = ("token", "key", "secret", "passw", "authorization", "cookie", "credential")
_CAMEL = re.compile(r"(?<=[a-z0-9])(?=[A-Z])|(?<=[A-Z])(?=[A-Z][a-z])")
_NON_ALNUM = re.compile(r"[^a-z0-9]+")
_BINDING = re.compile(
    r"(?<![\w.\-])-{0,2}(?P<name>[A-Za-z_][\w.\-]{0,127})"
    r"(?P<sep>\\?[\"']?[ \t]*[:=](?!=)[ \t]*)"
)
_QUOTED = (
    re.compile(r"\$'(?:[^'\\]|\\.){0,4096}+'", re.S),
    re.compile(r'"(?:[^"\\]|\\.){0,4096}+"', re.S),
    re.compile(r"'[^']{0,4096}+'", re.S),
    re.compile(r'\\"(?:(?!\\").){0,4096}+\\"', re.S),
    re.compile(r"\\'(?:(?!\\').){0,4096}+\\'", re.S),
)
_SCHEME = re.compile(r"(?i)(?:bearer|basic|token)[ \t]+")
_LINE_REST = re.compile(r"[^\r\n]*")
_BARE = re.compile(r"[^\s\"',;}\\]+")
_COOKIE_BARE = re.compile(r"[^\r\n\"']+")
_BEARER = re.compile(
    r"(?i)\b(bearer)[ \t]+(?:(?P<q>\\?[\"'])(?:(?!(?P=q))[^\r\n])*(?P=q)|[^\s\"',;]{8,})"
)
# YAML header: `name:` or `name: |` with nothing else on the line. Matched on a body
# that has no leading or trailing blanks, so no pattern has to absorb them.
_BLOCK_HEADER = re.compile(
    r"(?:-[ \t]+)?[\"']?(?P<name>[A-Za-z_][\w.\-]{0,127})[\"']?:(?:[ \t]+[|>][+-]?[0-9]?)?"
)
_KEY_COLON = re.compile(r"[\"']?[A-Za-z_][\w.\-]{0,127}[\"']?[ \t]*:(?=[ \t]|$)")
BLOCK_LIMIT = 65536
BLOCK_BUDGET = 2 << 20


def names_a_secret(name):
    """True when a binding name (ENV_STYLE, dotted, dashed, camelCase) names a secret."""
    for part in _NON_ALNUM.split(_CAMEL.sub("_", name).lower()):
        if part in _NAME_WORDS or (part and part.endswith(_NAME_SUFFIXES)):
            return True
    return False


def key_names_a_secret(key):
    """Looser test for a structured tool-input key: any secret word anywhere in it."""
    lowered = str(key).lower()
    return any(part in lowered for part in _KEY_PARTS)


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


def _json_block_end(text, start, budget):
    """Index just past the balanced {...} or [...] opening at `start`, or None.

    `budget` is a one-item list of characters this redaction may still scan, so a
    hostile run of unclosed openers cannot make the scans quadratic.
    """
    depth, quote, escaped = 0, False, False
    stop = min(len(text), start + BLOCK_LIMIT, start + budget[0])
    budget[0] -= stop - start
    for i in range(start, stop):
        ch = text[i]
        if quote:
            if escaped:
                escaped = False
            elif ch == "\\":
                escaped = True
            elif ch == '"':
                quote = False
        elif ch == '"':
            quote = True
        elif ch in "{[":
            depth += 1
        elif ch in "}]":
            depth -= 1
            if depth == 0:
                return i + 1
    return None


def _redact_json_block(block):
    """Hide every string value and number in a JSON (or flow YAML) block; keep keys."""
    out, i, n = [], 0, len(block)
    while i < n:
        ch = block[i]
        if ch == '"':
            j = i + 1
            while j < n and block[j] != '"':
                j += 2 if block[j] == "\\" else 1
            j = min(j + 1, n)
            k = j
            while k < n and block[k] in " \t\r\n":
                k += 1
            is_key = k < n and block[k] == ":"
            out.append(block[i:j] if is_key else '"' + REDACTED + '"')
            i = j
        elif ch.isdigit() or (ch == "-" and i + 1 < n and block[i + 1].isdigit()):
            j = i + 1
            while j < n and (block[j].isdigit() or block[j] in ".eE+-"):
                j += 1
            out.append(REDACTED)
            i = j
        else:
            out.append(ch)
            i += 1
    return "".join(out)


def _value_end(text, at, name, budget):
    """End of the value that starts at `at`, or `at` when the value is empty."""
    if at >= len(text) or text[at] in "\r\n":
        return at
    if text[at] in "{[":
        end = _json_block_end(text, at, budget)
        if end is None:  # unbalanced: hide the rest of the line rather than guess
            return at + len(_LINE_REST.match(text, at).group(0))
        return -end  # negative: a block, redacted element-wise
    for form in _QUOTED:
        m = form.match(text, at)
        if m:
            return m.end()
    scheme = _SCHEME.match(text, at)
    start = scheme.end() if scheme else at
    parts = {p for p in _NON_ALNUM.split(name.lower()) if p}
    if parts & {"cookie"}:
        m = _COOKIE_BARE.match(text, start)
    else:
        m = _BARE.match(text, start)
    if m is None:
        return at
    return m.end()


def _redact_bindings(text):
    out, pos, search, budget = [], 0, 0, [BLOCK_BUDGET]
    while True:
        m = _BINDING.search(text, search)
        if m is None:
            break
        if not names_a_secret(m.group("name")):
            search = m.end()  # keep looking inside the value: a nested name may be secret
            continue
        end = _value_end(text, m.end(), m.group("name"), budget)
        if end == m.end():
            search = m.end()
            continue
        if end < 0:
            end = -end
            out.append(text[pos : m.end()])
            out.append(_redact_json_block(text[m.end() : end]))
        else:
            out.append(text[pos : m.end()])
            out.append(REDACTED)
        pos = search = end
    out.append(text[pos:])
    return "".join(out)


def _scalar_start(body):
    """Index in `body` where a YAML line's scalar begins, or None for a key-only line."""
    i, n = 0, len(body)
    while True:
        while i < n and body[i] in " \t":
            i += 1
        if i < n - 1 and body[i] == "-" and body[i + 1] in " \t":
            i += 1
            continue
        key = _KEY_COLON.match(body, i)
        if key is None:
            break
        i = key.end()
    return i if i < n else None


def _redact_yaml_blocks(text):
    """Hide every scalar nested under a YAML key whose name is secret."""
    lines = text.split("\n")
    out, i = [], 0
    while i < len(lines):
        out.append(lines[i])
        body = lines[i].strip(" \t\r")
        header = _BLOCK_HEADER.fullmatch(body)
        indent = len(lines[i]) - len(lines[i].lstrip(" \t"))
        i += 1
        if header is None or not names_a_secret(header.group("name")):
            continue
        while i < len(lines):
            line = lines[i].rstrip(" \t\r")
            body = line.lstrip(" \t")
            if body and len(line) - len(body) <= indent:
                break
            start = _scalar_start(body) if body else None
            if start is not None:
                lines[i] = line[: len(line) - len(body) + start] + REDACTED
            out.append(lines[i])
            i += 1
    return "\n".join(out)


def redact(text, secrets=()):
    for value in secrets:
        text = text.replace(value, REDACTED)
    text = _redact_yaml_blocks(text)
    text = _redact_bindings(text)
    text = _BEARER.sub(lambda m: m.group(1) + " " + REDACTED, text)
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


def scrub(value, secrets=(), limit=RESULT_LIMIT, secret=False):
    """Redact (and cut) every string in `value`.

    Under a key that names a secret, every nested string is hidden whole, whatever its
    own key says. Numbers and other scalars are left alone: usage counters carry
    `tokens` in their names.
    """
    if isinstance(value, str):
        return REDACTED if secret and value else clean_text(value, secrets, limit)[0]
    if isinstance(value, dict):
        return {
            clean_text(str(k), secrets, limit)[0]: scrub(
                v, secrets, limit, secret or key_names_a_secret(k)
            )
            for k, v in value.items()
        }
    if isinstance(value, (list, tuple)):
        return [scrub(v, secrets, limit, secret) for v in value]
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
