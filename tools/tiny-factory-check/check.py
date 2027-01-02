"""Scoped offline check for Tiny Factory runs on this repository.

Tiny Factory sets ``TF_CHANGED_FILES`` to the newline-separated list of
files changed in the run and executes the command named by the ``check:``
line in ``tiny-factory.yaml``. This script reads that variable, lints and
type-checks the changed Python files, then runs the matching tests that
can pass without Postgres, Valkey, or network access. It does not change
what the repository CI runs; it only makes the Tiny Factory check fast and
honest about which tests it could not run offline.

Tests that need Postgres or Valkey are deselected by fixture name and
printed as ``check: NOT RUN (needs Postgres/Valkey): <nodeid>``. The
deselection list is deliberately minimal. ``item.fixturenames`` already
contains every transitive fixture dependency, so wrappers such as the
API ``client`` and ``clean_db`` fixtures, the worker ``names`` fixture,
and the kernel ``make_harness`` factory are covered through the root
fixture they depend on and must not be listed again.

Adding a database fixture: ``ROOT_DB_FIXTURES`` lists the ``conftest.py``
root fixtures that directly open Postgres or Valkey today. Test-local
fixtures defined in a test module rather than in ``conftest.py`` are NOT
listed, whatever they open. Examples that are not listed include
``markers``, ``migrated_database_url``, ``observer_database``,
``worker_db``, ``required_guarded_delivery_valkey``, ``valkey_client``,
``publication_store``, and ``fresh_database``. So an unlisted
hard-connecting fixture is not deselected: offline it fails and this
check exits nonzero, naming that fixture and the real connection error,
rather than silently not running the test. The one exception is a skip
raised by ``connect_or_skip`` or ``pg_connect_or_skip`` when the service
is unreachable: the plugin recognizes those exact skip messages and
prints the test as NOT RUN instead of leaving it as a silent pytest
skip. Add a new ``conftest.py`` fixture name to the list, with its
location, only when the fixture itself directly opens Postgres or
Valkey. A factory fixture in ``conftest.py`` counts when the callable it
returns is the thing that opens the connection, and only when some test
reaches the database through it without also reaching a listed root
fixture.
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

# Test files whose cases require network access or installed application
# packages, so they cannot run in the offline check. Repository CI runs them
# in the online environment.
ONLINE_ONLY_TEST_FILES = frozenset(
    {
        "packages/protected-hooks/tests/test_schema_serving.py",
    }
)

# Exact skip message prefixes raised by the shared test-support helpers
# when Postgres or Valkey is unreachable and CI does not require them:
# curie_test_support.valkey.connect_or_skip and
# curie_test_support.postgres.pg_connect_or_skip.
DB_SKIP_MARKERS = ("Valkey not reachable at ", "Postgres not reachable at ")

Runner = Callable[..., subprocess.CompletedProcess[str]]


def parse_changed_files(raw: str) -> list[str]:
    """Split the newline-separated TF_CHANGED_FILES value into paths.

    Each line is one path, kept whole, so paths containing spaces survive.
    Blank lines are skipped. No shell word-splitting or glob expansion is
    involved at any point, because paths travel as argv entries.
    """
    return [line.strip() for line in raw.splitlines() if line.strip()]


def partition_existing(root: Path, changed: Sequence[str]) -> tuple[list[str], list[str]]:
    """Split changed paths into existing files and deleted or missing ones.

    Absolute paths, paths containing ``..``, and paths whose resolved
    location escapes ``root`` through a symlink are rejected into the
    missing list, so a changed-files list can never make the check read
    or run anything outside the checkout.
    """
    resolved_root = root.resolve()
    existing: list[str] = []
    missing: list[str] = []
    for relative in changed:
        path = Path(relative)
        if path.is_absolute() or ".." in path.parts:
            missing.append(relative)
            continue
        candidate = resolved_root / path
        try:
            candidate.resolve().relative_to(resolved_root)
        except ValueError:
            missing.append(relative)
            continue
        if candidate.is_file():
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
            if candidate.name in {f"test_{stem}.py"} or candidate.name.startswith(f"test_{stem}_"):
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
        self.skipped_db: list[str] = []

    def pytest_runtest_logreport(self, report: pytest.TestReport) -> None:
        """Record skips raised because Postgres or Valkey is unreachable.

        ``connect_or_skip`` and ``pg_connect_or_skip`` skip with a fixed
        message prefix when the service cannot be reached. Those tests
        did not run offline, so the caller prints them as NOT RUN too
        instead of letting them pass silently as plain pytest skips.
        """
        if not report.skipped:
            return
        longrepr = report.longrepr
        reason = longrepr[-1] if isinstance(longrepr, tuple) else str(longrepr)
        if any(marker in str(reason) for marker in DB_SKIP_MARKERS):
            self.skipped_db.append(report.nodeid)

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


def _run_step(label: str, argv: list[str], root: Path, runner: Runner | None) -> int:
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
    args = [
        "-q",
        "-p",
        "no:cacheprovider",
        "--",
        *[str(f) if Path(f).is_absolute() else str(root / f) for f in test_files],
    ]
    code = int(main(args, plugins=[plugin]))
    for nodeid in plugin.deselected:
        print(f"check: NOT RUN (needs Postgres/Valkey): {nodeid}")
    for nodeid in plugin.skipped_db:
        print(f"check: NOT RUN (needs Postgres/Valkey): {nodeid}")
    if code == int(pytest.ExitCode.NO_TESTS_COLLECTED) and plugin.deselected:
        print("check: all collected tests needed Postgres/Valkey; none ran offline")
        code = 0
    return code, plugin.deselected


def main(
    argv: Sequence[str] | None = None,
    *,
    root: Path | None = None,
    env: Mapping[str, str] | None = None,
    runner: Runner | None = None,
    pytest_main: Callable[..., object] | None = None,
) -> int:
    del argv
    if root is None:
        root = Path(__file__).resolve().parents[2]
    environ = os.environ if env is None else env
    changed = parse_changed_files(environ.get("TF_CHANGED_FILES", ""))
    existing, missing = partition_existing(root, changed)
    for relative in missing:
        print(f"check: skipping deleted/missing: {relative}")

    python_files = [relative for relative in existing if relative.endswith(".py")]
    if python_files:
        code = _run_step(
            "ruff", ["ruff", "check", "--force-exclude", "--", *python_files], root, runner
        )
        if code != 0:
            return code

    mypy_targets = [relative for relative in python_files if is_mypy_file(relative)]
    if mypy_targets:
        code = _run_step("mypy", ["mypy", "--", *mypy_targets], root, runner)
        if code != 0:
            return code

    test_files = collect_test_files(root, existing)
    online_only = [relative for relative in test_files if relative in ONLINE_ONLY_TEST_FILES]
    for relative in online_only:
        print(f"check: NOT RUN (needs network): {relative}")
    test_files = [relative for relative in test_files if relative not in ONLINE_ONLY_TEST_FILES]
    if not test_files:
        print("check: no matching offline Python tests (ruff/mypy only)")
        return 0
    code, _deselected = run_offline_tests(root, test_files, pytest_main)
    return code


if __name__ == "__main__":
    raise SystemExit(main())
