"""Every ``build:``-declaring connector's own tests are actually collected.

The failure this exists to stop, from the install it actually happened on:

The source-built SRE-bot connectors (``tempo`` and ``self-upgrade``) each ship a
``test_server.py`` next to their Dockerfile. The
tests exist, they are green when run by hand, and CI builds and
``release.yaml`` publishes the images regardless of whether anyone ever runs
them. But ``pyproject.toml``'s ``[tool.pytest.ini_options] testpaths`` never
listed the directory those tests live in, so ``uv run pytest -q`` never
collected a single one of them, on any branch. Nothing reported it -- the
suite was green, coverage looked fine, and a shipped, published connector's
tests simply never ran (#2093).

The check is deliberately shallow and cheap: it reads the declaration and
``pyproject.toml``, not pytest's actual collection output. It cannot tell you
whether a collected test currently passes. It is parametrized per
build-declaring connector, not per test file, so a connector that ships zero
test files fails its own case instead of silently vanishing from the
parametrize list while its siblings keep the suite green -- the same
per-connector requirement its sibling check,
``test_build_connectors_are_published.py``, already holds every build-declaring
connector to. For each connector it tells you whether the connector shipped at
least one test file at all, and whether every one of those files falls under a
configured ``testpaths`` root, which is the failure that stayed invisible.

The same audit also watches the local integration tier. ``cli/tests/local``
sits outside every ``testpaths`` root on purpose, but it is exempt per FILE
through the explicit accounting in ``LOCAL_TIER_CI_RUN`` and
``LOCAL_TIER_NOT_IN_CI``, never per directory: before that listing the whole
directory was skipped wholesale, so a feature's only proof could land there and
run in no CI job again (#5739, #5431). A new local test file is reported until
it is listed, and a listed path that no longer exists fails the audit.
"""

import tomllib
from pathlib import Path

import pytest
import yaml

REPO = Path(__file__).resolve().parents[2]
EXAMPLES = REPO / "examples"
PYPROJECT = REPO / "pyproject.toml"


def _build_connector_dirs() -> list[Path]:
    """Directories of every connector declaring ``build:`` in its bundle."""

    found: list[Path] = []
    for declaration in sorted(EXAMPLES.glob("*/connectors.yaml")):
        parsed = yaml.safe_load(declaration.read_text(encoding="utf-8")) or {}
        for name, spec in (parsed.get("connectors") or {}).items():
            if isinstance(spec, dict) and "build" in spec:
                found.append(declaration.parent / "connectors" / str(name))
    return found


def _test_files() -> list[Path]:
    """Every ``test_*.py`` file directly inside a build-declaring connector dir."""

    files: list[Path] = []
    for connector_dir in _build_connector_dirs():
        if connector_dir.is_dir():
            files.extend(sorted(connector_dir.glob("test_*.py")))
    return files


def _testpaths() -> list[str]:
    with PYPROJECT.open("rb") as handle:
        parsed = tomllib.load(handle)
    return list(parsed["tool"]["pytest"]["ini_options"]["testpaths"])


def _is_collected(test_file: Path, testpaths: list[str], repo: Path = REPO) -> bool:
    relative = test_file.relative_to(repo)
    for root in testpaths:
        root_path = Path(root)
        if relative == root_path or root_path in relative.parents:
            return True
    return False


# @spec #5739: the local integration tier is exempt from this check per FILE,
# never per directory. Before this listing the whole ``cli/tests/local`` tree
# was skipped wholesale, so a feature's only proof could land there and never
# run in any CI job again (#5431). Both sets are keyed by repo-relative POSIX
# path; every entry names, in one sentence, either the ``ci.yaml`` step that
# runs it or the capability no CI job provides. A new local-tier test file is
# reported by the audit until it is listed, and a listed path that no longer
# exists fails the audit instead of leaving a silent hole for its successor.
LOCAL_TIER = Path("cli/tests/local")
CI_WORKFLOW = REPO / ".github/workflows/ci.yaml"

# Files a named .github/workflows/ci.yaml step runs as their own pytest
# invocation, outside the sharded python-pytest job.
LOCAL_TIER_CI_RUN: dict[str, str] = {
    "cli/tests/local/test_commissioning_claim_execution.py": (
        "Runs as its own step, Protected commissioning crash recovery, in the "
        "python-container-fixtures job of .github/workflows/ci.yaml, which "
        "starts no Postgres, Valkey or S3."
    ),
}

# Files no CI job runs; each reason names the specific capability the file
# needs that no CI job provides, taken from reading the file.
LOCAL_TIER_NOT_IN_CI: dict[str, str] = {
    "cli/tests/local/test_api_key_help_redaction.py": (
        "Needs a Docker daemon, a cargo-built source CLI and a freshly built "
        "API image to start a private Compose stack keyed with the sentinel."
    ),
    "cli/tests/local/test_connector_deploy_approval_routes.py": (
        "Needs a Docker daemon to build the API image and a cargo-built "
        "release CLI to provision approval routes against a private Compose stack."
    ),
    "cli/tests/local/test_console_login.py": (
        "Needs a Docker daemon for a fresh Compose project with real backing "
        "stores, and a cargo-built CLI driving both CLI tiers."
    ),
    "cli/tests/local/test_cron_trigger_warning.py": (
        "Needs a Docker daemon to run a private Compose stack with real "
        "Postgres and Valkey for the cron trigger report."
    ),
    "cli/tests/local/test_isolated_test_env.py": (
        "Needs an actual Docker daemon to run its sentinel containers and "
        "verify concurrent store ownership and cleanup."
    ),
    "cli/tests/local/test_mail_self_rotation.py": (
        "Needs a Docker-backed real API with its live backing services, plus "
        "two one-minute credential renewals that exceed the PR shards' case budget."
    ),
    "cli/tests/local/test_memory_credential_scope.py": (
        "Needs a Docker daemon to run a private Compose stack with real "
        "Postgres so the #3623 sandbox probe can be replayed against a real API."
    ),
    "cli/tests/local/test_operator_memory_facts.py": (
        "Needs a Docker daemon, a cargo-built CLI and a private Compose API "
        "stack to read and delete real operator facts through both tiers."
    ),
    "cli/tests/local/test_otel_perms_volume.py": (
        "Needs a Docker daemon to run the full compose.dev.yaml profile and "
        "verify its named volumes are wiped by curie local down --wipe."
    ),
    "cli/tests/local/test_personal_mode_refusal.py": (
        "Needs a Docker engine (DOCKER_HOST or the active context) and a built "
        "candidate binary to start and tear down a real runner container."
    ),
    "cli/tests/local/test_portable_history_groups.py": (
        "Needs a Docker daemon to build the runner image from this checkout "
        "and run the candidate container on an owned internal network."
    ),
    "cli/tests/local/test_remote_docker_files.py": (
        "Needs a real Docker daemon to run the ladder's OTel file-transfer slice through it."
    ),
    "cli/tests/local/test_remote_docker_worker_inputs.py": (
        "Needs a real Docker daemon running the production sandbox substrate "
        "to exercise worker input permissions."
    ),
    "cli/tests/local/test_static_connector_host.py": (
        "Needs a Docker daemon to run the portable connector host and its "
        "Valkey with real TLS and scoped ACLs."
    ),
    "cli/tests/local/test_webhook_wake_qualification.py": (
        "Needs the sibling worker fixture's owned kind install and a "
        "WAKE_TEST_MODEL_CREDENTIAL for its live signed-HTTP cases."
    ),
    "cli/tests/local/test_webhook_wake_worker.py": (
        "Needs an owned kind Kubernetes cluster running the ADR 0274 install "
        "with real migrated SQL rows and Valkey entries."
    ),
    "cli/tests/local/test_work_item_retry.py": (
        "Needs a Postgres server for its own migrated database and a "
        "cargo-built curie binary to retry a work item against a real local API."
    ),
    "cli/tests/local/test_work_item_start_diagnostic.py": (
        "Needs an owned kind cluster with the real chart to drive the "
        "pre-start archive diagnostic through API, worker and runner."
    ),
}

_LOCAL_TIER_ACCOUNTED_FOR = frozenset(LOCAL_TIER_CI_RUN) | frozenset(LOCAL_TIER_NOT_IN_CI)


def _uncollected_python_tests(
    repo: Path,
    testpaths: list[str],
    local_tier_accounted_for: frozenset[str] = _LOCAL_TIER_ACCOUNTED_FOR,
) -> list[Path]:
    """Find Python tests missed by the root suite, including new untracked tests.

    The local integration tier is exempt per FILE through
    ``local_tier_accounted_for``, never per directory: a ``cli/tests/local``
    test file the accounting does not list is reported, so a new local test
    cannot land silently, and the location gate keeps a listed path from
    exempting a file outside the local tier.
    """
    uncollected: list[Path] = []
    for test_file in sorted(repo.rglob("test_*.py")):
        relative = test_file.relative_to(repo)
        if any(
            part.startswith(".") or part in {"node_modules", "target", "fixtures"}
            for part in relative.parts
        ):
            continue
        if relative.is_relative_to(LOCAL_TIER) and relative.as_posix() in local_tier_accounted_for:
            continue
        if _is_collected(test_file, testpaths, repo):
            continue
        uncollected.append(relative)
    return uncollected


def test_all_python_tests_are_collected() -> None:
    missing = _uncollected_python_tests(REPO, _testpaths())
    assert not missing, f"Python tests outside pytest testpaths: {missing!r}"


def test_local_tier_listing_has_no_stale_entries() -> None:
    listed_twice = sorted(frozenset(LOCAL_TIER_CI_RUN) & frozenset(LOCAL_TIER_NOT_IN_CI))
    assert not listed_twice, f"local-tier paths listed in both sets: {listed_twice!r}"
    listed = sorted(frozenset(LOCAL_TIER_CI_RUN) | frozenset(LOCAL_TIER_NOT_IN_CI))
    stale = [path for path in listed if not (REPO / path).is_file()]
    assert not stale, (
        f"local-tier accounting names files that no longer exist: {stale!r}. "
        "A deleted or renamed test must not leave a silent hole for its successor."
    )
    present = sorted(
        path.relative_to(REPO).as_posix() for path in (REPO / LOCAL_TIER).rglob("test_*.py")
    )
    assert listed == present, (
        "every cli/tests/local test file must be listed exactly once: "
        f"listed but not present: {sorted(set(listed) - set(present))!r}, "
        f"present but not listed: {sorted(set(present) - set(listed))!r}"
    )


def test_local_tier_entries_state_a_reason() -> None:
    for path, reason in LOCAL_TIER_NOT_IN_CI.items():
        assert len(reason) >= 20, (
            f"'{path}' must explain, in at least 20 characters, what it needs "
            "that no CI job provides; a bare 'local tier' label would recreate "
            "the blanket exemption."
        )
    for path, reason in LOCAL_TIER_CI_RUN.items():
        assert reason, f"'{path}' must name the ci.yaml step and job that runs it"


def test_ci_run_local_tier_file_is_named_in_ci_yaml() -> None:
    workflow = CI_WORKFLOW.read_text(encoding="utf-8")
    for path in LOCAL_TIER_CI_RUN:
        assert path in workflow, (
            f"'{path}' is listed as run by CI, but .github/workflows/ci.yaml "
            "does not name it; move it to LOCAL_TIER_NOT_IN_CI with a reason."
        )


# @spec ACTION-EXECUTOR-9: the reference reversible connector is a hosted test
# fixture outside examples/, so the per-connector cases below never see it; its
# tests are pinned to a collection root by name.
REFERENCE_CONNECTOR = REPO / "cli/scripts/fixtures/reversible-reference"


def test_the_reference_connector_fixture_tests_are_collected() -> None:
    test_files = sorted(REFERENCE_CONNECTOR.glob("test_*.py"))
    assert test_files, f"{REFERENCE_CONNECTOR.relative_to(REPO)} ships no test_*.py file"
    testpaths = _testpaths()
    for test_file in test_files:
        assert _is_collected(test_file, testpaths), (
            f"'{test_file.relative_to(REPO)}' falls under none of pyproject.toml's "
            f"testpaths, so `uv run pytest -q` never collects it."
        )


def test_collection_audit_ignores_a_fixture_repository(tmp_path: Path) -> None:
    planted = tmp_path / "tools/factory-e2e/fixtures/unitconv/unitconv/tests/test_convert.py"
    planted.parent.mkdir(parents=True)
    planted.write_text("def test_convert(): pass\n", encoding="utf-8")
    assert _uncollected_python_tests(tmp_path, ["examples/tests"]) == []


def test_collection_audit_rejects_a_planted_test(tmp_path: Path) -> None:
    planted = tmp_path / "observability/test_planted.py"
    planted.parent.mkdir()
    planted.write_text("def test_planted(): pass\n", encoding="utf-8")
    assert _uncollected_python_tests(tmp_path, ["examples/tests"]) == [
        Path("observability/test_planted.py")
    ]


def test_collection_audit_rejects_an_unlisted_local_tier_test(tmp_path: Path) -> None:
    # The default is the real tree's accounting, which does not list this
    # file, so the audit must report it instead of exempting the directory.
    planted = tmp_path / "cli/tests/local/test_planted.py"
    planted.parent.mkdir(parents=True)
    planted.write_text("def test_planted(): pass\n", encoding="utf-8")
    assert _uncollected_python_tests(tmp_path, ["examples/tests"]) == [
        Path("cli/tests/local/test_planted.py")
    ]


def test_collection_audit_accepts_a_listed_local_tier_test(tmp_path: Path) -> None:
    planted = tmp_path / "cli/tests/local/test_planted.py"
    planted.parent.mkdir(parents=True)
    planted.write_text("def test_planted(): pass\n", encoding="utf-8")
    accounted = frozenset({"cli/tests/local/test_planted.py"})
    assert _uncollected_python_tests(tmp_path, ["examples/tests"], accounted) == []


def test_the_discovery_finds_connectors_and_test_files() -> None:
    # A guard that silently finds nothing passes vacuously, which is the
    # failure mode of every check that reads files by glob.
    assert _build_connector_dirs(), "no build-declaring connectors found: check the glob"
    assert _test_files(), "no connector test files found: check the glob"


@pytest.mark.parametrize(
    "connector_dir",
    _build_connector_dirs(),
    ids=[str(d.relative_to(REPO)) for d in _build_connector_dirs()],
)
def test_a_connectors_tests_are_collected(connector_dir: Path) -> None:
    relative_dir = connector_dir.relative_to(REPO)
    test_files = sorted(connector_dir.glob("test_*.py")) if connector_dir.is_dir() else []
    assert test_files, (
        f"'{relative_dir}' declares build: but ships no test_*.py file. The "
        f"image it produces is still built by CI and published by "
        f"release.yaml with no test signal at all. Add a test_*.py file next "
        f"to the connector's Dockerfile, or drop the connector."
    )

    testpaths = _testpaths()
    for test_file in test_files:
        relative_file = test_file.relative_to(REPO)
        assert _is_collected(test_file, testpaths), (
            f"'{relative_file}' exists but falls under none of "
            f"pyproject.toml's testpaths {testpaths!r}, so `uv run pytest -q` "
            f"never collects it. The image it tests is still built by CI and "
            f"published by release.yaml with no test signal at all. Add the "
            f"connector's directory (or its bundle's connectors root) to "
            f"testpaths."
        )
