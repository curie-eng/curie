#!/usr/bin/env python3
"""Decide whether delegated database tests must run for a pull request.

Prints ``run_db=true`` or ``run_db=false`` to stdout and to ``$GITHUB_OUTPUT``
when set. ``false`` is emitted only when every changed path is strictly
inside ``apps/ui/`` and no path matches the ``api`` or ``worker`` ``paths``
globs in ``.curie/verification.json``. Every other outcome, including any
error, missing input, or unresolvable revision, fails closed with ``true``
so the full database suites run. Pure standard library so it can run before
``uv sync``.
"""

from __future__ import annotations

import argparse
import fnmatch
import json
import os
import subprocess
import sys
from collections.abc import Callable, Sequence
from pathlib import Path

UI_PREFIX = "apps/ui/"
DELEGATED_IDS = ("api", "worker")
DEFAULT_VERIFICATION = ".curie/verification.json"

Runner = Callable[..., "subprocess.CompletedProcess[str]"]


def _is_unsafe_path(path: str) -> bool:
    if not path or path != path.strip() or path.startswith("/"):
        return True
    if "\\" in path:
        return True
    if any(ord(char) < 0x20 or ord(char) == 0x7F for char in path):
        return True
    return ".." in path.split("/")


def classify_paths(changed_paths: Sequence[str], patterns: Sequence[str]) -> bool:
    """Return True when the database suites must run (fail closed)."""

    if not changed_paths:
        return True
    for path in changed_paths:
        if _is_unsafe_path(path):
            return True
        if not path.startswith(UI_PREFIX):
            return True
        if any(fnmatch.fnmatchcase(path, pattern) for pattern in patterns):
            return True
    return False


def load_verification_patterns(path: Path) -> list[str] | None:
    """Return the api/worker path globs, or None when unavailable or malformed."""

    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError):
        return None
    if not isinstance(data, dict):
        return None
    checks = data.get("checks")
    if not isinstance(checks, list):
        return None
    patterns: list[str] = []
    seen: set[str] = set()
    for check in checks:
        if not isinstance(check, dict) or check.get("id") not in DELEGATED_IDS:
            continue
        seen.add(str(check["id"]))
        paths = check.get("paths")
        if not isinstance(paths, list) or not paths:
            return None
        for pattern in paths:
            if not isinstance(pattern, str) or not pattern:
                return None
            patterns.append(pattern)
    if seen != set(DELEGATED_IDS):
        return None
    return patterns


def changed_paths_for(base: str, head: str, run: Runner = subprocess.run) -> list[str] | None:
    """Return the changed paths between base and head, or None on any failure."""

    if not base or not head:
        return None
    for ref in (base, head):
        resolved = run(
            ["git", "rev-parse", "--verify", f"{ref}^{{commit}}"],
            capture_output=True,
            text=True,
            check=False,
        )
        if resolved.returncode != 0 or not resolved.stdout.strip():
            return None
    # Three-dot diffs from the merge base, so a UI-only branch behind a
    # moved base still classifies by its own changes. --no-renames with -z
    # makes both sides of any rename appear unquoted, so a moved api file
    # is never dropped from the listing.
    diff = run(
        ["git", "diff", "-z", "--no-renames", "--name-only", f"{base}...{head}"],
        capture_output=True,
        text=True,
        check=False,
    )
    if diff.returncode != 0:
        return None
    return [line for line in diff.stdout.split("\0") if line]


def decide_run_db(
    base: str,
    head: str,
    verification_path: Path,
    run: Runner = subprocess.run,
) -> bool:
    """Return True when the database suites must run (fail closed)."""

    patterns = load_verification_patterns(verification_path)
    if patterns is None:
        return True
    paths = changed_paths_for(base, head, run=run)
    if paths is None:
        return True
    return classify_paths(paths, patterns)


def _emit(run_db: bool) -> None:
    value = "true" if run_db else "false"
    print(f"run_db={value}")
    output_path = os.environ.get("GITHUB_OUTPUT")
    if output_path:
        try:
            with Path(output_path).open("a", encoding="utf-8") as handle:
                handle.write(f"run_db={value}\n")
        except OSError:
            print("warning: could not write to GITHUB_OUTPUT", file=sys.stderr)


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--base", default=os.environ.get("BASE_SHA", ""))
    parser.add_argument("--head", default=os.environ.get("HEAD_SHA", ""))
    parser.add_argument("--verification", default=DEFAULT_VERIFICATION)
    args = parser.parse_args(argv)
    try:
        run_db = decide_run_db(args.base, args.head, Path(args.verification))
    except Exception:  # noqa: BLE001
        run_db = True
    _emit(run_db)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
