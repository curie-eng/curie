"""Scoped offline check for Tiny Factory runs on this repository.

Tiny Factory sets ``TF_CHANGED_FILES`` to the newline-separated list of
files changed in the run and executes the command named by the ``check:``
line in ``tiny-factory.yaml``. This script reads that variable, lints and
type-checks the changed Python files, then runs the matching tests that
can pass without Postgres or Valkey. It does not change what the
repository CI runs; it only makes the Tiny Factory check fast and honest
about which tests it could not run offline.

Tests that need Postgres or Valkey are deselected by fixture name and
printed as ``check: NOT RUN (needs Postgres/Valkey): <nodeid>``. The
deselection list is deliberately minimal. ``item.fixturenames`` already
contains every transitive fixture dependency, so wrappers such as the
API ``client`` and ``clean_db`` fixtures, the worker ``names`` fixture,
and the kernel ``make_harness`` factory are covered through the root
fixture they depend on and must not be listed again.

Adding a database fixture: ``ROOT_DB_FIXTURES`` lists only the fixtures
that directly open Postgres or Valkey today. A new fixture that opens
either service is not in the list, so tests using it are not deselected.
Offline they fail with the real connection error and this check exits
nonzero, naming the failing test and error, rather than silently not
running them. Add a new fixture name to the list, with its conftest
location, only when the fixture itself directly opens Postgres or
Valkey. A factory fixture counts when the callable it returns is the
thing that opens the connection, and only when some test reaches the
database through it without also reaching a listed root fixture.
"""

from __future__ import annotations

import os
import subprocess
import sys
from collections.abc import Callable, Mapping, Sequence
from pathlib import Path

import pytest

# Fixtures that directly open Postgres or Valkey, by name. Fixture names
# are not qualified by the conftest that defined them, so one name covers
# every conftest that defines it. Locations on the current main:
#
# Postgres:
#   _disposable_db          apps/api/tests/conftest.py:247
#                           provisions and migrates a disposable database
#                           through _provision and _admin_connect.
#   isolated_migration_db   apps/api/tests/conftest.py:456
#                           creates its own database at line 474. Its
#                           _migration_templates dependency only builds
#                           template databases lazily on first use, so it
#                           is not itself a root opener.
#   make_hook_run           apps/worker/tests/kernel/conftest.py:144
#                           the returned seed callable creates an engine
#                           and inserts rows at line 151. Several tests
#                           use it without any other database fixture.
#
# Valkey:
#   valkey                  apps/api/tests/conftest.py:424
#                           calls connect_or_skip at line 426. Test
#                           modules also define local fixtures with this
#                           name that open Valkey; the name covers both.
#   sync_redis              apps/worker/tests/conftest.py:40
#                           calls connect_or_skip at line 42.
#   redis_client            apps/dispatcher/tests/conftest.py:311 and
#                           apps/worker/tests/sandbox/conftest.py:374,
#                           both call connect_or_skip. The sandbox
#                           pressure_redis_factory is not listed because
#                           every test using it also uses redis_client.
#
# Deliberately not listed, because fixturenames reaches a root through
# them: migrated, clean_db, client, and hooks_client (_disposable_db);
# names and make_harness (sync_redis); the dispatcher config fixture
# (redis_client); and the sandbox key_prefix, affinity, and config
# fixtures (redis_client).
ROOT_DB_FIXTURES = frozenset(
    {
        "_disposable_db",
        "isolated_migration_db",
        "make_hook_run",
        "redis_client",
        "sync_redis",
        "valkey",
    }
)

OPENAPI_DRIFT_TEST = "apps/api/tests/test_openapi_drift.py"

Runner = Callable[..., subprocess.CompletedProcess[str]]


def parse_changed_files(raw: str) -> list[str]:
    """Split the newline-separated TF_CHANGED_FILES value into paths.

    Each line is one path, kept whole, so paths containing spaces survive.
    Blank lines are skipped. No shell word-splitting or glob expansion is
    involved at any point, because paths travel as argv entries.
    """
    return [line.strip() for line in raw.splitlines() if line.strip()]


def partition_existing(
    root: Path, changed: Sequence[str]
) -> tuple[list[str], list[str]]:
    """Split changed paths into existing files and deleted or missing ones."""
    existing: list[str] = []
    missing: list[str] = []
    for relative in changed:
        if (root / relative).is_file():
            existing.append(relative)
        else:
            missing.append(relative)
    return existing, missing


def is_mypy_file(relative: str) -> bool:
    """True when a path sits under one of the CI mypy roots.

    The roots are the ``files`` list in pyproject.toml, which
    .github/workflows/ci.yaml type-checks with a bare ``mypy`` run:
    apps/*/src, packages/*/src, adapters/*/src, runner/src,
    tools/doclint/src, and tools/wire-tolerance-gate/src.
    """
    parts = Path(relative).parts
    if parts[0] in {"apps", "packages", "adapters"}:
        return len(parts) >= 4 and parts[2] == "src"
    if parts[0] == "runner":
        return len(parts) >= 3 and parts[1] == "src"
    if parts[0] == "tools" and len(parts) >= 4 and parts[2] == "src":
        return parts[1] in {"doclint", "wire-tolerance-gate"}
    return False


def _stem_scope(relative: str) -> tuple[str, str] | None:
    """Return the (scope, module stem) a source file's tests live under.

    A changed ``packages/<pkg>/src/.../<stem>.py`` maps to
    ``packages/<pkg>/tests`` and a changed ``tools/<tool>/.../<stem>.py``
    outside its tests maps to ``tools/<tool>/tests``. Test files
    themselves return None here because they are collected directly.
    """
    parts = Path(relative).parts
    if len(parts) < 3 or parts[-1].startswith("test_") or parts[-1] == "conftest.py":
        return None
    if parts[0] == "packages" and len(parts) >= 5 and parts[2] == "src":
        return (f"packages/{parts[1]}", Path(parts[-1]).stem)
    if parts[0] == "tools" and len(parts) >= 3 and parts[2] != "tests":
        return (f"tools/{parts[1]}", Path(parts[-1]).stem)
    return None


def collect_test_files(root: Path, existing: Sequence[str]) -> list[str]:
    """Collect the offline test files relevant to the changed files.

    Changed test files run themselves. A changed ``openapi.json`` also
    selects the OpenAPI drift test. A changed package or tool source
    file selects ``test_<stem>.py`` and ``test_<stem>_*.py`` files in
    that scope's tests directory. The result is deduplicated and sorted.
    """
    collected: set[str] = set()
    for relative in existing:
        path = Path(relative)
        if len(path.parts) >= 2 and path.name.startswith("test_") and path.suffix == ".py":
            collected.add(relative)
    if any(Path(relative).name == "openapi.json" for relative in existing):
        if (root / OPENAPI_DRIFT_TEST).is_file():
            collected.add(OPENAPI_DRIFT_TEST)
    for relative in existing:
        mapped = _stem_scope(relative)
        if mapped is None:
            continue
        scope, stem = mapped
        tests_dir = root / scope / "tests"
        if not tests_dir.is_dir():
            continue
        for candidate in tests_dir.glob("test_*.py"):
            if candidate.name in {f"test_{stem}.py"} or candidate.name.startswith(
                f"test_{stem}_"
            ):
                collected.add(candidate.relative_to(root).as_posix())
    return sorted(collected)


def is_db_test(item: pytest.Item) -> bool:
    """True when a test reaches a root Postgres or Valkey fixture."""
    return bool(ROOT_DB_FIXTURES.intersection(item.fixturenames))


class OfflineSelectionPlugin:
    """Deselect tests that need Postgres or Valkey, recording each one.

    ``item.fixturenames`` contains transitive fixture dependencies, so a
    test using a wrapper fixture is deselected through the root fixture
    it depends on. The deselected node ids are printed by the caller
    after the pytest run, because output produced during collection is
    captured by pytest and can be dropped on a successful run.
    """

    def __init__(self) -> None:
        self.deselected: list[str] = []

    def pytest_collection_modifyitems(self, items: list[pytest.Item]) -> None:
        kept: list[pytest.Item] = []
        for item in items:
            if is_db_test(item):
                self.deselected.append(item.nodeid)
            else:
                kept.append(item)
        items[:] = kept


def _default_runner(argv: list[str], cwd: Path) -> subprocess.CompletedProcess[str]:
    return subprocess.run(argv, cwd=cwd, check=False)


def _run_step(
    label: str, argv: list[str], root: Path, runner: Runner | None
) -> int:
    print(f"check: {label}: {' '.join(argv)}")
    try:
        completed = (runner or _default_runner)(argv, cwd=root)
    except OSError as error:
        print(f"check: could not run {argv[0]}: {error}", file=sys.stderr)
        return 1
    return completed.returncode


def run_offline_tests(
    root: Path,
    test_files: Sequence[str],
    pytest_main: Callable[..., object] | None = None,
) -> tuple[int, list[str]]:
    """Run pytest in-process with the offline selection plugin.

    Returns the pytest exit code and the deselected node ids. Each
    deselected test is printed by name before returning.
    """
    plugin = OfflineSelectionPlugin()
    main = pytest_main or pytest.main
    code = main(["-q", "-p", "no:cacheprovider", *test_files], plugins=[plugin])
    for nodeid in plugin.deselected:
        print(f"check: NOT RUN (needs Postgres/Valkey): {nodeid}")
    return int(code), plugin.deselected


def main(
    argv: Sequence[str] | None = None,
    *,
    root: Path | None = None,
    env: Mapping[str, str] | None = None,
    runner: Runner | None = None,
    pytest_main: Callable[..., object] | None = None,
) -> int:
    del argv
    root = Path.cwd() if root is None else root
    environ = os.environ if env is None else env
    changed = parse_changed_files(environ.get("TF_CHANGED_FILES", ""))
    existing, missing = partition_existing(root, changed)
    for relative in missing:
        print(f"check: skipping deleted/missing: {relative}")

    python_files = [relative for relative in existing if relative.endswith(".py")]
    if python_files:
        code = _run_step("ruff", ["ruff", "check", *python_files], root, runner)
        if code != 0:
            return code

    mypy_targets = [relative for relative in python_files if is_mypy_file(relative)]
    if mypy_targets:
        code = _run_step("mypy", ["mypy", *mypy_targets], root, runner)
        if code != 0:
            return code

    test_files = collect_test_files(root, existing)
    if not test_files:
        print("check: no matching offline Python tests (ruff/mypy only)")
        return 0
    code, _deselected = run_offline_tests(root, test_files, pytest_main)
    return code


if __name__ == "__main__":
    raise SystemExit(main())

