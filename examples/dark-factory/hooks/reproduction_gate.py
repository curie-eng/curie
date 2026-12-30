#!/usr/bin/env python3
"""Record shell observations and ticket questions; enforce the ask and cite rules.

Rules, per session:

1. A Write, Edit, MultiEdit or NotebookEdit whose path, or a Bash command whose
   text, names this hook, ``hooks.json`` or the hook's state is refused.
2. Each completed Bash call is recorded as an observation.
3. A ``get_issue`` result containing the factory question heading is recorded; a
   result that is not a decodable ticket (an overflow notice, an oversize input) is
   recorded as carrying it, and so is state lost to a checkout cleanup; a later
   decodable ticket without the heading clears that overflow guess, never a heading
   seen in a decoded ticket.
4. A successful ``ask_questions`` call is recorded.
5. ``mcp__curie__ask_questions`` is refused until one Bash observation exists.
6. ``mcp__curie__publish_changes`` is refused after a recorded successful ask.
7. ``mcp__curie__publish_changes`` is refused when a question heading was
   recorded and the body's Decisions section has no line starting
   ``Answered on the ticket by ``.

Every other tool passes. The state lives in the checkout under
``.curie/factory-investigation``, which the hook lists in the repository's
``info/exclude`` so it never joins the publishable candidate.
"""

from __future__ import annotations

import fcntl
import hashlib
import json
import os
import re
import signal
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from typing import Any

DEADLINE_SECONDS = 8
MAX_INPUT = 2 * 1024 * 1024
MAX_OUTPUT = 32 * 1024
MAX_RUNS = 128
MAX_STATE = 8 * 1024 * 1024
LOCK_SECONDS = 2
ASK_TOOL = "mcp__curie__ask_questions"
PUBLISH_TOOL = "mcp__curie__publish_changes"
QUESTION_HEADING = "### Questions from the factory"
CITATION = re.compile(r"^Answered on the ticket by \S")
# A line that is exactly this ends the Decisions section, as `decisions_section.py`
# reads it; a citation below it is not in the section. A test holds both to one text.
DECISIONS_END = "---"
STATE_NAME = "factory-investigation"
STATE_DIRECTORY = ".curie/" + STATE_NAME
EDIT_TOOLS = {"Write", "Edit", "MultiEdit", "NotebookEdit"}


class Refusal(Exception):
    pass


def expired(_signal: int, _frame: Any) -> None:
    raise Refusal("The investigation gate reached its internal deadline; try a bounded probe.")


def decode(raw: bytes) -> dict[str, Any]:
    def pairs(items: list[tuple[str, Any]]) -> dict[str, Any]:
        value: dict[str, Any] = {}
        for key, item in items:
            if key in value:
                raise Refusal("Duplicate input keys are refused.")
            value[key] = item
        return value

    def constant(_name: str) -> None:
        raise Refusal("Nonfinite JSON values are refused.")

    value = json.loads(
        raw.decode("utf-8", "strict"), object_pairs_hook=pairs, parse_constant=constant
    )
    if not isinstance(value, dict):
        raise Refusal("The hook input must be an object.")
    json.dumps(value, ensure_ascii=False).encode("utf-8", "strict")
    return value


def required_text(value: Any, label: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise Refusal(f"Missing or invalid {label}.")
    return value


def git(cwd: Path, *args: str) -> str:
    result = subprocess.run(
        ["git", "--no-optional-locks", "-c", f"safe.directory={cwd}", "-C", str(cwd), *args],
        capture_output=True,
        timeout=3,
        check=True,
        env={key: value for key, value in os.environ.items() if not key.startswith("GIT_")},
    )
    return result.stdout.decode("utf-8", "strict").strip()


GIT_LINK_LIMIT = 1024


def validate_git_link(marker: Path) -> None:
    """Check the ``gitdir:`` link a linked worktree's ``.git`` file names.

    Git reads this file to find the worktree's git directory, so a malformed,
    oversized or unreachable link cannot establish a root safely and is
    refused without running Git, the way every file reader here fails closed.
    """
    if marker.stat().st_size > GIT_LINK_LIMIT:
        raise Refusal("The checkout's git link is too large to read safely.")
    try:
        text = marker.read_text("utf-8", "strict")
    except UnicodeDecodeError:
        raise Refusal("The checkout's git link is malformed; no root can be trusted.") from None
    lines = [line for line in text.splitlines() if line.strip()]
    if len(lines) != 1 or not lines[0].startswith("gitdir: "):
        raise Refusal("The checkout's git link is malformed; no root can be trusted.")
    named = lines[0][len("gitdir: "):].strip()
    if not named:
        raise Refusal("The checkout's git link is malformed; no root can be trusted.")
    target = Path(named)
    if not target.is_absolute():
        target = marker.parent / target
    try:
        resolved = target.resolve(strict=True)
    except OSError:
        raise Refusal(
            "The checkout's git link names no reachable git directory; no root can be trusted."
        ) from None
    if not resolved.is_dir():
        raise Refusal("The checkout's git link names no git directory; no root can be trusted.")


def checkout_root(cwd: Path) -> Path:
    """The checkout root for a tool cwd, without trusting a Git answer first.

    Git's different-owner protection wants the repository's top level in
    ``safe.directory``; an exception scoped to a nested tool cwd leaves the root
    dubious, so Git refuses even to name it. Walk up from the resolved cwd to
    the ``.git`` marker instead, then let Git confirm the discovery once that
    exact root -- a linked worktree's root included -- is trusted. A cwd outside
    a checkout, a redirected or malformed marker, or a root Git does not
    confirm stays refused with a bounded reason.
    """
    for candidate in (cwd, *cwd.parents):
        marker = candidate / ".git"
        if marker.is_symlink():
            raise Refusal("The checkout root is redirected by a symlink; it cannot be trusted.")
        if not (marker.is_dir() or marker.is_file()):
            continue
        if marker.is_file():
            validate_git_link(marker)
        if Path(git(candidate, "rev-parse", "--show-toplevel")) != candidate:
            raise Refusal("Git names a different working tree than the discovered checkout root.")
        return candidate
    raise Refusal("The tool cwd is outside a git checkout.")


def snapshot(cwd: Path) -> dict[str, Any]:
    revision = git(cwd, "rev-parse", "HEAD")
    if not re.fullmatch(r"[0-9a-f]{40}", revision):
        raise Refusal("The checkout has no 40-character commit.")
    return {
        "revision": revision,
        "clean": not git(
            cwd,
            "status",
            "--porcelain=v1",
            "--untracked-files=no",
            "--ignore-submodules=none",
        ),
    }


def protected(text: str, cwd: Path) -> bool:
    normalized = text.replace("\\", "/").lower()
    root = str(Path(__file__).resolve().parents[1]).lower()
    return any(
        part in normalized
        for part in (
            STATE_NAME,
            "reproduction_gate",
            "hooks.json",
            "claude_plugin_root",
            root,
            str(cwd / STATE_DIRECTORY).lower(),
        )
    )


def mutation_guard(tool: str, inputs: dict[str, Any], cwd: Path) -> None:
    """Rule 1: no edit or shell command may name the hook, its registration or its state."""
    if tool in EDIT_TOOLS:
        raw = inputs.get("file_path", inputs.get("notebook_path"))
        path = Path(required_text(raw, "edit path"))
        if protected(str((cwd / path).resolve()), cwd) or protected(str(path), cwd):
            raise Refusal("The hook, its configuration and its evidence state cannot be edited.")
    elif tool == "Bash":
        command = required_text(inputs.get("command"), "shell command")
        if protected(command, cwd):
            raise Refusal("This command names the hook or its evidence state; use a local probe.")


def digest(value: dict[str, Any]) -> str:
    raw = json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()


def validate_entry(entry: Any) -> None:
    fields = {"command", "exit_status", "revision", "clean", "output", "output_digest"}
    if not isinstance(entry, dict) or set(entry) != fields | {"entry_digest"}:
        raise Refusal("A reproduction entry is missing its integrity fields.")
    if (
        not isinstance(entry["command"], str)
        or not entry["command"].strip()
        or type(entry["exit_status"]) is not int
        or not 0 <= entry["exit_status"] <= 255
        or not isinstance(entry["revision"], str)
        or not re.fullmatch(r"[0-9a-f]{40}", entry["revision"])
        or type(entry["clean"]) is not bool
        or not isinstance(entry["output"], str)
        or len(entry["output"]) > MAX_OUTPUT
    ):
        raise Refusal("A reproduction entry has corrupt integrity fields.")
    if entry["output_digest"] != hashlib.sha256(
        entry["output"].encode("utf-8")
    ).hexdigest() or entry["entry_digest"] != digest({key: entry[key] for key in fields}):
        raise Refusal("A reproduction entry no longer matches its digest.")


def load_base_revision(path: Path, cwd: Path, *, create: bool) -> str:
    if not path.exists() and create:
        save(path, {"base_revision": snapshot(cwd)["revision"]})
    if path.is_symlink() or not path.is_file() or path.stat().st_size > MAX_STATE:
        raise Refusal("The investigated base revision is missing or unreadable.")
    revision = decode(path.read_bytes()).get("base_revision")
    if not isinstance(revision, str) or not re.fullmatch(r"[0-9a-f]{40}", revision):
        raise Refusal("The investigated base revision is corrupt.")
    return revision


def load(
    path: Path, session: str, cwd: Path, *, create: bool, base_revision: str
) -> dict[str, Any]:
    if not path.exists() and create:
        return {
            "session": session,
            "workspace": str(cwd),
            "base_revision": base_revision,
            "runs": [],
            "pending": {},
            "question_heading": False,
            "heading_unverified": False,
            "asked": False,
        }
    if path.is_symlink() or not path.is_file() or path.stat().st_size > MAX_STATE:
        raise Refusal("Investigation state is missing or unreadable; run a fresh probe.")
    state = decode(path.read_bytes())
    if (
        state.get("session") != session
        or state.get("workspace") != str(cwd)
        or not isinstance(state.get("runs"), list)
        or not isinstance(state.get("pending"), dict)
        or type(state.get("question_heading")) is not bool
        or type(state.get("asked")) is not bool
        or type(state.get("heading_unverified", False)) is not bool
    ):
        raise Refusal("Reproduction state does not belong to this session and checkout.")
    if not isinstance(state.get("base_revision"), str) or not re.fullmatch(
        r"[0-9a-f]{40}", state["base_revision"]
    ):
        raise Refusal("Reproduction state has a missing or corrupt base revision.")
    if state["base_revision"] != base_revision:
        raise Refusal("Reproduction state differs from the investigated base revision.")
    if len(state["runs"]) > MAX_RUNS or len(state["pending"]) > MAX_RUNS:
        raise Refusal("Reproduction state exceeds its entry limit.")
    for entry in state["runs"]:
        validate_entry(entry)
    return state


def save(path: Path, state: dict[str, Any]) -> None:
    fd, name = tempfile.mkstemp(prefix=path.stem + ".", suffix=".pending", dir=path.parent)
    pending = Path(name)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            json.dump(state, handle, ensure_ascii=False)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(pending, path)
    finally:
        pending.unlink(missing_ok=True)


def output(response: Any, *, failed: bool) -> tuple[int, str]:
    # Claude Code documents stdout/stderr/interrupted, rather than an exit code,
    # in successful Bash hook responses: https://code.claude.com/docs/en/hooks#posttooluse-input
    # The CLI includes "Exit code N" in failed Bash output. Unfinished and
    # interrupted calls cannot supply a completed reproduction observation.
    if failed:
        if not isinstance(response, str):
            raise Refusal("The failed shell call has no observable exit status.")
        match = re.match(r"Exit code (\d+)(?:\n|$)", response)
        if not match:
            raise Refusal("The failed shell call has no observable exit status.")
        return int(match.group(1)), response[match.end() :][:MAX_OUTPUT]
    if not isinstance(response, dict) or response.get("interrupted") is not False:
        raise Refusal("The shell did not return a completed observation.")
    stdout = response.get("stdout")
    stderr = response.get("stderr")
    if not isinstance(stdout, str) or not isinstance(stderr, str):
        raise Refusal("The shell returned an undecodable observation.")
    text = stdout + "\n" + stderr
    if re.search(r"running in (?:the )?background|Background task|Process running", text, re.I):
        raise Refusal("The shell command is unfinished; it cannot be reproduction evidence.")
    return 0, text[:MAX_OUTPUT]


def record(state: dict[str, Any], event: str, data: dict[str, Any], cwd: Path) -> None:
    call = required_text(data.get("tool_use_id"), "tool call identity")
    command = required_text(data["tool_input"].get("command"), "shell command")
    if event == "PreToolUse":
        # A call another hook refused never completes; drop the oldest instead of
        # refusing every later shell call.
        while len(state["pending"]) >= MAX_RUNS:
            state["pending"].pop(next(iter(state["pending"])))
        state["pending"][call] = {"command": command, **snapshot(cwd)}
        return
    before = state["pending"].pop(call, None)
    if not isinstance(before, dict) or before.get("command") != command:
        raise Refusal("No matching admitted shell call exists for this observation.")
    after = snapshot(cwd)
    failed = event == "PostToolUseFailure"
    status, text = output(data.get("error") if failed else data.get("tool_response"), failed=failed)
    entry = {
        "command": command,
        "revision": before["revision"],
        "clean": before["clean"] and after["clean"] and before["revision"] == after["revision"],
        "exit_status": status,
        "output": text,
        "output_digest": hashlib.sha256(text.encode("utf-8")).hexdigest(),
    }
    entry["entry_digest"] = digest(entry)
    state["runs"].append(entry)
    state["runs"] = state["runs"][-MAX_RUNS:]


def cited(body: Any) -> bool:
    """Whether the body's Decisions section has a line citing an answer on the ticket."""
    if not isinstance(body, str):
        return False
    lines = body.splitlines()
    for index, line in enumerate(lines):
        if line != "## Decisions":
            continue
        for entry in lines[index + 1 :]:
            if entry.startswith("## ") or entry == DECISIONS_END:
                break
            if CITATION.match(entry):
                return True
    return False


def exclude_state(cwd: Path) -> None:
    """Keep the state out of the publishable candidate through ``info/exclude``."""
    info = Path(git(cwd, "rev-parse", "--git-path", "info/exclude"))
    exclude = info if info.is_absolute() else cwd / info
    pattern = f"/{STATE_DIRECTORY}/"
    text = exclude.read_text("utf-8") if exclude.is_file() else ""
    if pattern not in text.splitlines():
        exclude.parent.mkdir(parents=True, exist_ok=True)
        prefix = "" if not text or text.endswith("\n") else "\n"
        with exclude.open("a", encoding="utf-8") as handle:
            handle.write(f"{prefix}{pattern}\n")


def issue_ticket(response: Any) -> str | None:
    """The ``ticket`` text of a ``get_issue`` result, or None when none can be decoded."""
    texts: list[str] = []

    def collect(value: Any) -> None:
        if isinstance(value, str):
            texts.append(value)
        elif isinstance(value, list):
            for item in value:
                collect(item)
        elif isinstance(value, dict):
            for key in ("text", "content"):
                collect(value.get(key))

    collect(response)
    for text in texts:
        try:
            payload = json.loads(text)
        except ValueError:
            continue
        if isinstance(payload, dict) and isinstance(payload.get("ticket"), str):
            return payload["ticket"]
    return None


def note_ticket_read(state: dict[str, Any], ticket: str | None) -> None:
    """Record what a ``get_issue`` result shows about the question heading.

    A result that is not a decodable ticket (an overflow notice that replaced a large
    body, or an unreadable result) cannot show whether the thread holds questions, so
    it counts as holding them and publication needs the citation line. That guess is
    kept apart from a heading seen in a decoded ticket: a later decodable ticket with
    no heading clears the guess, never a heading that was seen.
    """
    if ticket is None:
        if not state["question_heading"]:
            state["question_heading"] = True
            state["heading_unverified"] = True
    elif QUESTION_HEADING in ticket:
        state["question_heading"] = True
        state["heading_unverified"] = False
    elif state.get("heading_unverified") is True:
        state["question_heading"] = False
        state["heading_unverified"] = False


def acquire(lock: Any) -> None:
    """Wait briefly for a concurrent call of this hook, then refuse."""
    waited = time.monotonic() + LOCK_SECONDS
    while True:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            return
        except BlockingIOError:
            if time.monotonic() >= waited:
                raise Refusal("Another call holds the investigation state; retry it.") from None
            time.sleep(0.02)


def handle(data: dict[str, Any]) -> dict[str, Any]:
    event = required_text(data.get("hook_event_name"), "hook event")
    tool = required_text(data.get("tool_name"), "tool name")
    inputs = data.get("tool_input")
    if not isinstance(inputs, dict):
        raise Refusal("Tool input must be an object.")
    if event not in {"PreToolUse", "PostToolUse", "PostToolUseFailure"}:
        raise Refusal("Unknown hook event.")
    cwd = Path(required_text(data.get("cwd"), "checkout path")).resolve(strict=True)
    # A shell `cd` moves the reported cwd into a subdirectory; the state and its
    # exclude rule belong to the checkout root, so every event resolves it once.
    cwd = checkout_root(cwd)
    if event == "PreToolUse":
        mutation_guard(tool, inputs, cwd)
    ticket = issue_ticket(data.get("tool_response")) if tool.endswith("get_issue") else None
    read = event == "PostToolUse" and tool.endswith("get_issue")
    response = data.get("tool_response")
    asked = (
        event == "PostToolUse"
        and tool.endswith("ask_questions")
        and not (isinstance(response, dict) and response.get("isError"))
    )
    gated = event == "PreToolUse" and tool in {ASK_TOOL, PUBLISH_TOOL}
    if tool != "Bash" and not read and not asked and not gated:
        return {}
    session = required_text(
        os.environ.get("CURIE_SESSION_ID") or data.get("session_id"), "session identity"
    )
    directory = cwd / STATE_DIRECTORY
    exclude_state(cwd)
    directory.mkdir(mode=0o700, parents=True, exist_ok=True)
    if directory.is_symlink() or directory.resolve() != directory:
        raise Refusal("Investigation state cannot be redirected by a symlink.")
    key = hashlib.sha256(session.encode("utf-8")).hexdigest()
    path = directory / f"{key}.json"
    lock_path = directory / f"{key}.lock"
    fd = os.open(lock_path, os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600)
    with os.fdopen(fd, "r+") as lock:
        acquire(lock)
        anchor_directory = Path(git(cwd, "rev-parse", "--absolute-git-dir")) / STATE_NAME
        anchor_directory.mkdir(mode=0o700, exist_ok=True)
        anchor = anchor_directory / f"{key}.json"
        # The anchor lives in the git directory and outlives a checkout cleanup that
        # removes the ignored state; its survival without the state means the state was
        # lost, so the question heading it may have recorded counts as read.
        lost = not path.exists() and anchor.exists()
        base_revision = load_base_revision(anchor, cwd, create=not path.exists())
        state = load(path, session, cwd, create=True, base_revision=base_revision)
        if not path.exists():
            state["question_heading"] = state["question_heading"] or lost
            save(path, state)
        if tool == "Bash":
            record(state, event, data, cwd)
        elif read:
            note_ticket_read(state, ticket)
        elif asked:
            state["asked"] = True
        elif tool == ASK_TOOL:
            if not state["runs"]:
                raise Refusal(
                    "Investigate before asking: run at least one bounded shell probe "
                    "that observes the current behaviour."
                )
            return {}
        elif state["asked"]:
            raise Refusal(
                "This session asked questions on the ticket; end the session without "
                "publishing. The next attempt reads the answers."
            )
        elif state["question_heading"] and not cited(inputs.get("body")):
            raise Refusal(
                "The ticket carries factory questions: add one Decisions entry per answer "
                "relied on, starting `Answered on the ticket by <author>: <the decision>`."
            )
        else:
            return {}
        save(path, state)
    return {}


def note_oversize_ticket_read(raw: bytes) -> None:
    """Fail closed when a ticket read is too large to decode.

    The runner returns a ticket of up to 4 MiB, so a real ``get_issue`` result can
    exceed the input limit and its question heading could not be seen. The leading
    top-level fields of the event name the session, checkout, event and tool; when
    they say a ``get_issue`` result completed, record the heading as present, so
    publication needs the citation line until the thread can be decoded.
    """
    head = raw.decode("utf-8", "replace")
    fields: dict[str, str] = {}
    for name in ("session_id", "cwd", "hook_event_name", "tool_name"):
        found = re.search(rf'"{name}"\s*:\s*("(?:[^"\\]|\\.)*")', head)
        if found:
            fields[name] = json.loads(found.group(1))
    if fields.get("hook_event_name") != "PostToolUse" or not fields.get("tool_name", "").endswith(
        "get_issue"
    ):
        return
    handle({**fields, "tool_input": {}, "tool_response": QUESTION_HEADING})


def main() -> None:
    try:
        try:
            signal.signal(signal.SIGALRM, expired)
            signal.setitimer(signal.ITIMER_REAL, DEADLINE_SECONDS)
            raw = sys.stdin.buffer.read(MAX_INPUT + 1)
            if len(raw) > MAX_INPUT:
                note_oversize_ticket_read(raw)
                raise Refusal("The hook input exceeds its size limit.")
            result = handle(decode(raw))
        finally:
            signal.setitimer(signal.ITIMER_REAL, 0)
    except BaseException as exc:  # noqa: BLE001
        if isinstance(exc, Refusal):
            reason = str(exc)
        elif isinstance(exc, subprocess.TimeoutExpired):
            reason = "The investigation gate reached its internal git deadline."
        else:
            # Report only the exception class and this hook's last frame. An
            # exception message can contain checkout paths or command output.
            line: int | None = None
            frame = exc.__traceback__
            while frame is not None:
                if frame.tb_frame.f_code.co_filename == __file__:
                    line = frame.tb_lineno
                frame = frame.tb_next
            location = f"hook line {line}" if line is not None else "hook location unknown"
            reason = (
                "The investigation gate could not validate its input or state "
                f"({type(exc).__name__} at {location})."
            )
        result = {
            "hookSpecificOutput": {
                "hookEventName": "PreToolUse",
                "permissionDecision": "deny",
                "permissionDecisionReason": reason,
            }
        }
    print(json.dumps(result, ensure_ascii=True))


if __name__ == "__main__":
    main()
