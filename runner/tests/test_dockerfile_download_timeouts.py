"""CI-built Dockerfiles must bound every external curl download."""

from __future__ import annotations

import re
import shlex
from pathlib import Path

import pytest
from runner_dockerfile_support import logical_instructions

_REPO_ROOT = Path(__file__).resolve().parents[2]

CI_DOWNLOAD_DOCKERFILES = (
    "examples/dark-factory/runner.Dockerfile",
    "compose/worker-local.Dockerfile",
)

_URL_RE = re.compile(r"^https?://", re.IGNORECASE)
_CONNECT_TIMEOUT_MAX = 30
_TOTAL_TIMEOUT_MAX = 180
_RETRY_MIN = 1
_RETRY_MAX = 5


def _shell_segments(instruction: str) -> list[list[str]]:
    raw_segments: list[str] = []
    buffer: list[str] = []
    index = 0
    quote: str | None = None
    while index < len(instruction):
        char = instruction[index]
        if quote is not None:
            buffer.append(char)
            if char == "\\" and quote == '"' and index + 1 < len(instruction):
                buffer.append(instruction[index + 1])
                index += 2
                continue
            if char == quote:
                quote = None
            index += 1
            continue
        if char in {"'", '"'}:
            quote = char
            buffer.append(char)
            index += 1
            continue
        if char == "\\" and index + 1 < len(instruction):
            buffer.append(char)
            buffer.append(instruction[index + 1])
            index += 2
            continue
        if instruction.startswith("&&", index) or instruction.startswith("||", index):
            raw_segments.append("".join(buffer))
            buffer = []
            index += 2
            continue
        if char == ";":
            raw_segments.append("".join(buffer))
            buffer = []
            index += 1
            continue
        buffer.append(char)
        index += 1
    raw_segments.append("".join(buffer))

    segments: list[list[str]] = []
    for segment in raw_segments:
        if not segment.strip():
            continue
        lexer = shlex.shlex(segment, posix=True, punctuation_chars=";&|")
        lexer.commenters = ""
        lexer.whitespace_split = True
        tokens = list(lexer)
        if tokens:
            segments.append(tokens)
    return segments


def _curl_invocations(dockerfile_text: str) -> list[list[str]]:
    invocations: list[list[str]] = []
    for instruction in logical_instructions(dockerfile_text):
        for position, segment in enumerate(_shell_segments(instruction)):
            if position == 0:
                if segment[0].upper() != "RUN":
                    break
                segment = segment[1:]
            for index, token in enumerate(segment):
                if token.rsplit("/", 1)[-1] == "curl":
                    invocations.append(segment[index:])
                    break
    return invocations


def _option_int_value(tokens: list[str], *names: str) -> int | None:
    for index, token in enumerate(tokens):
        for name in names:
            if token == name and index + 1 < len(tokens):
                try:
                    return int(tokens[index + 1])
                except ValueError:
                    return None
            if token.startswith(f"{name}="):
                try:
                    return int(token.split("=", 1)[1])
                except ValueError:
                    return None
    return None


def _curl_timeout_errors(tokens: list[str]) -> list[str]:
    if not any(_URL_RE.match(token) for token in tokens):
        return []
    errors: list[str] = []
    connect_timeout = _option_int_value(tokens, "--connect-timeout")
    if connect_timeout is None or not (0 < connect_timeout <= _CONNECT_TIMEOUT_MAX):
        errors.append(
            f"missing bounded --connect-timeout (1..{_CONNECT_TIMEOUT_MAX})"
        )
    max_time = _option_int_value(tokens, "--max-time", "-m")
    if max_time is None or not (0 < max_time <= _TOTAL_TIMEOUT_MAX):
        errors.append(f"missing bounded --max-time (1..{_TOTAL_TIMEOUT_MAX})")
    retry = _option_int_value(tokens, "--retry")
    if retry is None or not (_RETRY_MIN <= retry <= _RETRY_MAX):
        errors.append(f"missing bounded --retry ({_RETRY_MIN}..{_RETRY_MAX})")
    if "--retry-all-errors" not in tokens:
        errors.append("missing --retry-all-errors")
    retry_delay = _option_int_value(tokens, "--retry-delay")
    if retry_delay is None or retry_delay < 1:
        errors.append("missing positive --retry-delay")
    return errors


def test_curl_parser_accepts_bounded_timeouts_and_retries() -> None:
    cmd = (
        "RUN curl -fsSL --connect-timeout 15 --max-time 120 "
        "--retry 3 --retry-delay 2 --retry-all-errors "
        "https://example.com/archive.tar.gz -o /tmp/archive.tar.gz"
    )
    invocations = _curl_invocations(cmd)
    assert len(invocations) == 1
    assert _curl_timeout_errors(invocations[0]) == []


@pytest.mark.parametrize(
    ("cmd", "expected_fragment"),
    [
        (
            "RUN curl -fsSL https://example.com/a.tar.gz -o /tmp/a.tar.gz",
            "missing bounded --connect-timeout",
        ),
        (
            "RUN curl -fsSL --connect-timeout 15 https://example.com/a.tar.gz -o /tmp/a.tar.gz",
            "missing bounded --max-time",
        ),
        (
            "RUN curl -fsSL --connect-timeout 15 --max-time 120 "
            "https://example.com/a.tar.gz -o /tmp/a.tar.gz",
            "missing bounded --retry",
        ),
        (
            "RUN curl -fsSL --connect-timeout 15 --max-time 120 --retry 3 --retry-delay 2 "
            "https://example.com/a.tar.gz -o /tmp/a.tar.gz",
            "missing --retry-all-errors",
        ),
        (
            "RUN curl -fsSL --connect-timeout 15 --max-time 120 --retry 3 --retry-all-errors "
            "https://example.com/a.tar.gz -o /tmp/a.tar.gz",
            "missing positive --retry-delay",
        ),
    ],
)
def test_curl_parser_rejects_unbounded_downloads(
    cmd: str, expected_fragment: str
) -> None:
    invocations = _curl_invocations(cmd)
    assert len(invocations) == 1
    errors = _curl_timeout_errors(invocations[0])
    assert any(expected_fragment in err for err in errors), errors


@pytest.mark.parametrize("relative", CI_DOWNLOAD_DOCKERFILES)
def test_ci_dockerfiles_bound_all_curl_downloads(relative: str) -> None:
    text = (_REPO_ROOT / relative).read_text(encoding="utf-8")
    invocations = _curl_invocations(text)
    assert invocations, f"{relative} has no curl download invocations"
    failures: list[str] = []
    for invocation in invocations:
        errors = _curl_timeout_errors(invocation)
        if errors:
            failures.append(f"{relative}: {' '.join(invocation)}: {', '.join(errors)}")
    assert failures == []
