"""Read Vitest file counts and compare the scheduled repair's test inputs."""

from __future__ import annotations

import re
from dataclasses import dataclass
from typing import Any

_TIMESTAMP = re.compile(r"^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(?:\.\d+)?Z ")
_COLOUR = re.compile(r"\x1b\[[\d;]*m")
_COUNT_GROUP = (
    r"\((?P<tests>[1-9][0-9]{0,8}) (?P<unit>tests?)"
    r"(?: \| (?P<failed>[1-9][0-9]{0,8}) failed)?"
    r"(?: \| (?P<skipped>[1-9][0-9]{0,8}) skipped)?"
    r"(?: \| (?P<todo>[1-9][0-9]{0,8}) todo)?\)"
    r"(?: [0-9]+ms)?(?: [0-9]+ MB heap used)?"
)
_PACKAGE_INPUTS = frozenset(
    {"package.json", "pnpm-lock.yaml", "package-lock.json", "yarn.lock", "pnpm-workspace.yaml"}
)
_HARNESS_PREFIXES = ("vitest.config.", "vitest.workspace.", "vite.config.")
_TEST_DIRECTORIES = frozenset({"test", "tests", "__tests__", "__fixtures__"})
_ALWAYS_TEST_DIRECTORIES = frozenset({"__snapshots__", "__mocks__"})
_COMPARE_FILE_LIMIT = 300


@dataclass(frozen=True)
class TestCounts:
    tests: int
    failed: int
    skipped: int
    todo: int


def assertion_file(title: str) -> str | None:
    path, separator, name = title.partition(" > ")
    if not separator or not name or not _relative_path(path):
        return None
    return path


def _relative_path(path: str) -> bool:
    return (
        bool(path)
        and not set(path.split("/")) & {"", ".", ".."}
        and not any(character in path for character in ("\\", "\r", "\n", "\x00"))
    )


def file_counts(log: str, file: str) -> TestCounts | None:
    """The unique unprefixed getModuleLog summary for this relative file.

    The default Vitest 5.1.1 reporter emits the count group in this order.
    The fixture's 4.1.12 pin uses the same grammar for files with no todos.
    """
    pattern = re.compile(rf" ?(?P<state>[✓❯×]) {re.escape(file)} {_COUNT_GROUP}")
    candidates: list[str] = []
    for raw in log.splitlines():
        line = _COLOUR.sub("", _TIMESTAMP.sub("", raw))
        if f" {file} (" in line:
            candidates.append(line)
    if len(candidates) != 1 or (match := pattern.fullmatch(candidates[0])) is None:
        return None
    tests = int(match["tests"])
    failed = int(match["failed"] or 0)
    skipped = int(match["skipped"] or 0)
    todo = int(match["todo"] or 0)
    if (
        (tests == 1) != (match["unit"] == "test")
        or (failed == 0) != (match["state"] == "✓")
        or failed + skipped + todo > tests
    ):
        return None
    return TestCounts(tests, failed, skipped, todo)


def _test_input(path: str, file: str, status: str) -> bool:
    *directories, basename = path.split("/")
    segments = {*directories, basename}
    return (
        path == file
        or path.endswith("/" + file)
        or bool(segments & _ALWAYS_TEST_DIRECTORIES)
        or basename.startswith(_HARNESS_PREFIXES)
        or basename in _PACKAGE_INPUTS
        or path.startswith(".github/")
        or (status != "added" and (bool(segments & _TEST_DIRECTORIES) or "setup" in basename))
    )


def unchanged_test_inputs(compare: dict[str, Any], base_sha: str, file: str) -> bool | None:
    """Return None for missing or truncated comparisons, including a different merge base."""
    merge_base = compare.get("merge_base_commit")
    files = compare.get("files")
    if (
        compare.get("status") != "ahead"
        or not isinstance(merge_base, dict)
        or merge_base.get("sha") != base_sha
        or not isinstance(files, list)
        or len(files) >= _COMPARE_FILE_LIMIT
    ):
        return None
    for entry in files:
        if not isinstance(entry, dict):
            return None
        status, path = entry.get("status"), entry.get("filename")
        previous = entry.get("previous_filename")
        if (
            not isinstance(status, str)
            or not status
            or not isinstance(path, str)
            or not _relative_path(path)
            or (
                "previous_filename" in entry
                and (not isinstance(previous, str) or not _relative_path(previous))
            )
        ):
            return None
        if _test_input(path, file, status) or (
            isinstance(previous, str) and _test_input(previous, file, status)
        ):
            return False
    return True
