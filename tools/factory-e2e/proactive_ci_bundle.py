"""The coder bundle with the fixture's verification check declared.

A real customer declares the check the repair must run in the bundle. Without a
declaration the runner tells the agent that no check exists and not to contact a
package index, so a live model never installs the fixture's dependencies and
cannot reproduce the red test. The harness builds a private copy of the example
bundle at install time and writes ``verification/checks.json`` into it, so the
checked-in example is never modified.
"""

from __future__ import annotations

import json
import re
import shlex
import shutil
from dataclasses import dataclass
from pathlib import Path
from typing import Any

CONFIG_KEY = "verification_declaration"
SOURCE_BUNDLE = Path("examples") / "coder"
# The runner reads this file from the bundle root (curie_runner.verification,
# BUNDLE_VERIFICATION_FILE) and accepts only these keys.
BUNDLE_VERIFICATION_FILE = Path("verification") / "checks.json"
DECLARATION = {
    "lockfile_installs": True,
    "checks": [
        {
            "id": "vitest",
            "paths": ["**/*.js", "**/*.md", "package.json", "package-lock.json"],
            "command": ["npm", "test"],
            "install": ["npm", "ci", "--no-audit", "--no-fund"],
        }
    ],
}

# These mirror curie_runner.verification's bundle declaration parser. The
# shared vector tests/vectors/verification-declaration.json keeps both readers
# in agreement without importing the runner into the harness.
_CHECK_ID = re.compile(r"^[a-z][a-z0-9_]{0,31}$")
_ARGUMENT = re.compile(r"^[A-Za-z0-9_./:=@%+,*?{}\[\]-]+$")
_UNPRINTABLE = re.compile(r"[\x00-\x1f\x7f`]")
_MAX_CHECKS = 4
_MAX_PATHS = 8
_MAX_PATH_CHARS = 64
_MAX_ARGV = 16
_MAX_ARG_CHARS = 128
_MAX_COMMAND_CHARS = 120
_MAX_DELEGATED_CHARS = 64
_MAX_STORED_OBSERVATION_BYTES = 280
_MAX_FILE_BYTES = 64 * 1024
_MAX_NAME_CHARS = 64
_INSTALL_FORMS: dict[tuple[str, str], tuple[frozenset[str], frozenset[str], frozenset[str]]] = {
    ("uv", "sync"): (
        frozenset({"--frozen", "--locked"}),
        frozenset(
            {
                "--frozen",
                "--locked",
                "--all-packages",
                "--all-extras",
                "--all-groups",
                "--no-dev",
                "--no-install-project",
            }
        ),
        frozenset({"--extra", "--group", "--package"}),
    ),
    ("cargo", "fetch"): (
        frozenset({"--locked"}),
        frozenset({"--locked", "--frozen"}),
        frozenset({"--target", "--manifest-path"}),
    ),
    ("pnpm", "install"): (
        frozenset({"--frozen-lockfile"}),
        frozenset({"--frozen-lockfile", "--prefer-offline", "--ignore-scripts"}),
        frozenset({"--filter"}),
    ),
    ("npm", "ci"): (
        frozenset(),
        frozenset({"--ignore-scripts", "--no-audit", "--no-fund"}),
        frozenset(),
    ),
}
_KNOWN_SERVICE_MARKERS = ("docker", "postgres", "valkey", "clickhouse", "rustfs", "langfuse")
_KNOWN_BLOCKER_NAMES = frozenset(
    (
        "uv",
        "pytest",
        "python3",
        "python",
        "docker",
        "cargo",
        "rustc",
        "pnpm",
        "npm",
        "node",
        *_KNOWN_SERVICE_MARKERS,
        "package_registry",
    )
)


@dataclass(frozen=True)
class _DeclaredCheck:
    id: str
    paths: tuple[str, ...]
    command: tuple[str, ...]
    install: tuple[str, ...] | None
    delegated_to: str | None


def _declaration_argv(raw: object, field: str) -> tuple[str, ...]:
    if not isinstance(raw, list) or not 1 <= len(raw) <= _MAX_ARGV:
        raise ValueError(f"{field} must be an argv list of 1 to {_MAX_ARGV} strings")
    for arg in raw:
        if (
            not isinstance(arg, str)
            or not 1 <= len(arg) <= _MAX_ARG_CHARS
            or _UNPRINTABLE.search(arg)
        ):
            raise ValueError(f"{field} entries must be printable argv strings")
    return tuple(raw)


def _declaration_install(raw: object) -> tuple[str, ...]:
    install = _declaration_argv(raw, "install")
    form = _INSTALL_FORMS.get((install[0], install[1])) if len(install) >= 2 else None
    if form is None:
        raise ValueError("install must be uv sync, cargo fetch, pnpm install, or npm ci")
    required, flags, valued = form
    options = install[2:]
    for option in options:
        name, has_value, value = option.partition("=")
        allowed = (
            name in valued and bool(value) and _ARGUMENT.fullmatch(value) is not None
            if has_value
            else option in flags
        )
        if not allowed:
            raise ValueError(f"install option is not allowed for {install[0]} {install[1]}")
    if required and not required.intersection(options):
        raise ValueError("install must be lockfile pinned")
    return install


def _declaration_bytes(record: dict[str, Any]) -> int:
    stored = {
        key: record.get(key)
        for key in (
            "check",
            "command",
            "outcome",
            "exit_status",
            "missing_binaries",
            "blocked_services",
        )
    }
    if record.get("delegated_to") is not None:
        stored["delegated_to"] = record["delegated_to"]
    return len(json.dumps(stored, sort_keys=True, separators=(",", ":")).encode("utf-8"))


def _declaration_worst_case_fits(
    check_id: str,
    command: tuple[str, ...],
    install: tuple[str, ...] | None,
    delegated_to: str | None,
) -> bool:
    blockers = list(_KNOWN_BLOCKER_NAMES)
    blockers.extend(
        (Path(argv[0]).name[:_MAX_NAME_CHARS] or argv[0][:_MAX_NAME_CHARS])
        for argv in (command, install)
        if argv is not None
    )
    record: dict[str, Any] = {
        "check": check_id,
        "command": shlex.join(command),
        "outcome": "unavailable",
        "exit_status": None,
        "missing_binaries": [max(blockers, key=len)],
        "blocked_services": [],
    }
    if delegated_to is not None:
        record["delegated_to"] = delegated_to
    return _declaration_bytes(record) <= _MAX_STORED_OBSERVATION_BYTES


def _declaration_delegated_to(raw: object) -> str:
    if (
        not isinstance(raw, str)
        or not 1 <= len(raw) <= _MAX_DELEGATED_CHARS
        or raw != raw.strip()
        or _UNPRINTABLE.search(raw)
    ):
        raise ValueError("delegated_to must be a printable check name")
    return raw


def _declaration_check(raw: object) -> _DeclaredCheck:
    if (
        not isinstance(raw, dict)
        or not {"id", "paths", "command"} <= set(raw)
        or set(raw) - {"id", "paths", "command", "install", "delegated_to"}
    ):
        raise ValueError(
            "each check needs id, paths and command, and optional install and delegated_to"
        )
    check_id = raw["id"]
    if not isinstance(check_id, str) or not _CHECK_ID.fullmatch(check_id):
        raise ValueError("check id must match ^[a-z][a-z0-9_]{0,31}$")
    paths = raw["paths"]
    if not isinstance(paths, list) or not 1 <= len(paths) <= _MAX_PATHS:
        raise ValueError(f"paths must list 1 to {_MAX_PATHS} globs")
    for glob in paths:
        if (
            not isinstance(glob, str)
            or not 1 <= len(glob) <= _MAX_PATH_CHARS
            or _UNPRINTABLE.search(glob)
        ):
            raise ValueError("paths entries must be printable globs")
    command = _declaration_argv(raw["command"], "command")
    if len(shlex.join(command)) > _MAX_COMMAND_CHARS:
        raise ValueError(f"command must join to at most {_MAX_COMMAND_CHARS} characters")
    install = _declaration_install(raw["install"]) if "install" in raw else None
    delegated_to = _declaration_delegated_to(raw["delegated_to"]) if "delegated_to" in raw else None
    if not _declaration_worst_case_fits(check_id, command, install, delegated_to):
        raise ValueError("check id and command are too long for an unavailable report")
    return _DeclaredCheck(check_id, tuple(paths), command, install, delegated_to)


def _declaration_checks(raw: object, *, minimum: int) -> tuple[_DeclaredCheck, ...]:
    if not isinstance(raw, list) or not minimum <= len(raw) <= _MAX_CHECKS:
        raise ValueError(f"checks must list {minimum} to {_MAX_CHECKS} entries")
    checks = tuple(_declaration_check(entry) for entry in raw)
    ids = [check.id for check in checks]
    if len(set(ids)) != len(ids):
        raise ValueError("check ids must be unique")
    return checks


def _declaration_read(path: Path) -> object:
    if not path.is_file():
        raise ValueError("is not a regular file")
    try:
        with path.open("rb") as handle:
            data = handle.read(_MAX_FILE_BYTES + 1)
    except OSError as exc:
        raise ValueError(f"could not be read ({type(exc).__name__})") from exc
    if len(data) > _MAX_FILE_BYTES:
        raise ValueError(f"exceeds {_MAX_FILE_BYTES} bytes")
    try:
        return json.loads(data)
    except (json.JSONDecodeError, UnicodeDecodeError, RecursionError) as exc:
        raise ValueError(f"is not valid JSON: {exc}") from exc


def _declaration_bundle(plugin_dir: Path) -> tuple[bool, tuple[_DeclaredCheck, ...]]:
    path = plugin_dir / BUNDLE_VERIFICATION_FILE
    if not path.exists():
        return False, ()
    try:
        raw = _declaration_read(path)
    except ValueError as exc:
        raise ValueError(f"{BUNDLE_VERIFICATION_FILE} {exc}") from exc
    if not isinstance(raw, dict) or set(raw) - {"lockfile_installs", "checks"}:
        raise ValueError(
            f"{BUNDLE_VERIFICATION_FILE} must be an object with checks and optional "
            "lockfile_installs"
        )
    lockfile_installs = raw.get("lockfile_installs", False)
    if not isinstance(lockfile_installs, bool):
        raise ValueError(f"{BUNDLE_VERIFICATION_FILE} lockfile_installs must be a boolean")
    try:
        checks = _declaration_checks(raw.get("checks", []), minimum=0)
    except ValueError as exc:
        raise ValueError(f"{BUNDLE_VERIFICATION_FILE}: {exc}") from exc
    return lockfile_installs, checks


def readable_verification_declaration(bundle: Path) -> bool:
    """Whether the selected bundle ships a usable verification declaration."""

    try:
        _lockfile_installs, checks = _declaration_bundle(bundle)
    except (ValueError, OSError):
        return False
    return bool(checks)


def declaration_enabled(config: dict[str, Any]) -> bool:
    """On unless the harness config sets ``verification_declaration`` to false.

    Switching it off exists only to prove the declaration is what makes the
    repair possible; it is never a fallback."""

    enabled = config.get(CONFIG_KEY, True)
    if type(enabled) is not bool:
        raise ValueError(f"{CONFIG_KEY} must be a boolean")
    return enabled


def verified_bundle(root: Path, workdir: Path, config: dict[str, Any]) -> Path:
    """The bundle directory to deploy for a repair-capable install."""

    source = root / SOURCE_BUNDLE
    if not declaration_enabled(config):
        return source
    copy = workdir / "verified-bundle"
    shutil.rmtree(copy, ignore_errors=True)
    shutil.copytree(source, copy)
    target = copy / "verification" / "checks.json"
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(json.dumps(DECLARATION, indent=2) + "\n")
    return copy
