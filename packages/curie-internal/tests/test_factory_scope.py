"""Factory scope classification core (ADR 0299): catalog, rules, combine, admits."""

from __future__ import annotations

import asyncio
import re
from collections.abc import Mapping
from pathlib import Path

import pytest
from curie_internal.factory_scope import (
    ARCHITECTURE,
    IMPLEMENTATION,
    PUBLIC_API_MANIFESTS,
    PUBLIC_API_SOURCES,
    SERVICE_STRUCTURE,
    SHARED_CONTRACT,
    UNKNOWN,
    BoundaryCatalog,
    ChangedPath,
    ChangeStatus,
    IncompleteCatalog,
    Scope,
    admits,
    classify_changes,
    combine,
    is_public_api_source,
    load_catalog,
)

REPO_ROOT = Path(__file__).resolve().parents[3]

AGENTS = """\
# Agent instructions

## Directory map

| Path | Language | Scoped rules |
|---|---|---|
| `apps/api` | Python (FastAPI) | [`apps/api/CLAUDE.md`](apps/api/CLAUDE.md) |
| `apps/worker` | Python | [`apps/worker/CLAUDE.md`](apps/worker/CLAUDE.md) |
| `cli` | Rust | [`cli/CLAUDE.md`](cli/CLAUDE.md) |
| `charts/curie` | Helm | [`charts/curie/CLAUDE.md`](charts/curie/CLAUDE.md) |

## Parallel work

| `tools/not-a-service` | listed outside the directory map | x |
"""

INTERFACES = """\
# Interface catalog

See [the vision](architecture-vision.md) and [GitHub](https://github.com/x/y/INTERFACE.md).

| Seam | Kind | INTERFACE.md |
|---|---|---|
| Approval | CLEAN | [Approval](interfaces/approval/INTERFACE.md) |
| Queue | CLEAN | [Queue](interfaces/queue/INTERFACE.md#current-contract) |
"""

APPROVAL_INTERFACE = """\
# INTERFACE: Approval

The verifier (`apps/api/src/curie_api/approval_principal.py`) and the worker's
refusal (`apps/worker/src/curie_worker/approvals.py::ApprovalRefused`) are frozen
in `tests/vectors/approval-principal.json`. Forge adapters live under
`apps/api/src/curie_api/forges/` and `apps/worker/src/curie_worker/sandbox`; the
port itself is `apps/api/src/curie_api/forges/types.py`.

Not contracts: `GET /approvals/{id}`, `https://example.com/a/b.json`, `*.py`,
`curie_internal.issue_links`, `owner/name`, `apps/api`, `apps/`, `charts/curie`,
`.curie/ui-evidence/`, `tests/vectors/ghost.json`, `ls apps/api/alembic/versions/`.
"""

QUEUE_INTERFACE = "The broker port is `apps/worker/src/curie_worker/broker.py`.\n"

PARITY = """\
## Parity seams

2. dispatcher vs CLI approval action ids (`cli/src/chat.rs`).
  [vector: `tests/vectors/approval-action-ids.json`]
"""

BASE: dict[str, str] = {
    "AGENTS.md": AGENTS,
    "docs/interfaces.md": INTERFACES,
    "docs/parity-seams.md": PARITY,
    "docs/interfaces/approval/INTERFACE.md": APPROVAL_INTERFACE,
    "docs/interfaces/queue/INTERFACE.md": QUEUE_INTERFACE,
    "tests/vectors/approval-principal.json": "{}",
    "tests/vectors/approval-action-ids.json": "{}",
}


def _reader(files: Mapping[str, str]):  # type: ignore[no-untyped-def]
    async def read(path: str) -> str | None:
        return files.get(path)

    return read


def _catalog(files: Mapping[str, str] = BASE) -> BoundaryCatalog | IncompleteCatalog:
    return asyncio.run(load_catalog(_reader(files)))


@pytest.fixture(scope="module")
def catalog() -> BoundaryCatalog:
    built = _catalog()
    assert isinstance(built, BoundaryCatalog)
    return built


def _changes(*items: tuple[str, ChangeStatus]) -> tuple[ChangedPath, ...]:
    return tuple(ChangedPath(path, status) for path, status in items)


def _modified(*paths: str) -> tuple[ChangedPath, ...]:
    return tuple(ChangedPath(path, "modified") for path in paths)


# Catalog derivation


def test_catalog_takes_services_and_only_admissible_contract_paths(
    catalog: BoundaryCatalog,
) -> None:
    assert catalog.services == ("apps/api", "apps/worker", "charts/curie", "cli")
    assert catalog.contracts == (
        "apps/api/src/curie_api/approval_principal.py",
        "apps/api/src/curie_api/forges/types.py",
        "apps/worker/src/curie_worker/approvals.py",
        "apps/worker/src/curie_worker/broker.py",
        "cli/src/chat.rs",
        "tests/vectors/approval-action-ids.json",
        "tests/vectors/approval-principal.json",
    )
    # ``packages`` comes from the public API sources (frozen contract models a
    # route serves); a path there outside every service still always asks.
    assert catalog.known_roots == {"apps", "charts", "cli", "docs", "packages", "tests"}


# Categories


def test_one_service_modified_is_implementation(catalog: BoundaryCatalog) -> None:
    scope = classify_changes(catalog, _modified("apps/api/src/curie_api/widgets.py"))
    assert scope == Scope(
        category=IMPLEMENTATION,
        evidence=(
            "implementation: existing files modified in apps/api: "
            "apps/api/src/curie_api/widgets.py",
        ),
        required=2,
    )


@pytest.mark.parametrize(
    "changes",
    [
        _changes(("apps/api/src/curie_api/new.py", "added")),
        _changes(("apps/api/src/curie_api/old.py", "deleted")),
        _changes(("apps/api/src/a.py", "renamed_from"), ("apps/api/src/b.py", "renamed_to")),
        _changes(("apps/api/src/a.py", "copied_from"), ("apps/api/src/b.py", "copied_to")),
        _changes(("apps/api/scripts/run.sh", "mode_changed")),
        _changes(("apps/api/src/a.py", "modified"), ("apps/api/src/b.py", "added")),
    ],
)
def test_one_service_structure_is_service_structure(
    catalog: BoundaryCatalog, changes: tuple[ChangedPath, ...]
) -> None:
    scope = classify_changes(catalog, changes)
    assert (scope.category, scope.required) == (SERVICE_STRUCTURE, 3)
    assert any(entry.startswith("service_structure: ") for entry in scope.evidence)


@pytest.mark.parametrize(
    "changes",
    [
        _modified("tests/vectors/approval-action-ids.json"),
        _modified("apps/api/src/curie_api/approval_principal.py"),
        _modified("apps/api/src/curie_api/forges/types.py"),
        _modified("apps/api/src/curie_api/approval_principal.py", "apps/api/src/curie_api/x.py"),
        # Contracts in two services plus their vector: every path is a contract.
        _modified(
            "apps/api/src/curie_api/approval_principal.py",
            "apps/worker/src/curie_worker/approvals.py",
            "tests/vectors/approval-principal.json",
        ),
        # A contract in one service and non-contract files in only one other.
        _modified("cli/src/chat.rs", "apps/api/src/curie_api/x.py"),
    ],
)
def test_known_contract_path_is_shared_contract(
    catalog: BoundaryCatalog, changes: tuple[ChangedPath, ...]
) -> None:
    scope = classify_changes(catalog, changes)
    assert (scope.category, scope.required) == (SHARED_CONTRACT, 4)
    assert any(
        entry.startswith("shared_contract: known contract path: ") for entry in scope.evidence
    )


@pytest.mark.parametrize(
    ("change", "category", "required"),
    [
        (
            ChangedPath("apps/api/src/curie_api/forges/github/adapter.py", "modified"),
            IMPLEMENTATION,
            2,
        ),
        (ChangedPath("apps/api/src/curie_api/forges/new.py", "added"), SERVICE_STRUCTURE, 3),
        (ChangedPath("apps/worker/src/curie_worker/sandbox/k8s.py", "modified"), IMPLEMENTATION, 2),
        (ChangedPath("apps/api/src/curie_api/forges/types.py", "modified"), SHARED_CONTRACT, 4),
    ],
)
def test_named_directory_is_not_a_contract_prefix(
    catalog: BoundaryCatalog, change: ChangedPath, category: str, required: int
) -> None:
    scope = classify_changes(catalog, (change,))
    assert (scope.category, scope.required) == (category, required)


def test_non_contract_paths_in_two_services_are_unknown(catalog: BoundaryCatalog) -> None:
    scope = classify_changes(catalog, _modified("apps/api/src/a.py", "cli/src/b.rs"))
    assert (scope.category, scope.required) == (UNKNOWN, None)
    assert (
        "unknown: non-contract paths span services apps/api, cli: apps/api/src/a.py, cli/src/b.rs"
        in scope.evidence
    )


def test_contract_does_not_excuse_a_two_service_spread(catalog: BoundaryCatalog) -> None:
    changes = _modified(
        "tests/vectors/approval-principal.json", "apps/api/src/a.py", "cli/src/b.rs"
    )
    scope = classify_changes(catalog, changes)
    assert (scope.category, scope.required) == (UNKNOWN, None)


@pytest.mark.parametrize(
    "path",
    ["tests/unit/test_x.py", "pyproject.toml", "docs/guide.md", "tests/vectors/ghost.json"],
)
def test_path_outside_every_service_is_unknown(catalog: BoundaryCatalog, path: str) -> None:
    scope = classify_changes(catalog, _modified(path, "apps/api/src/a.py"))
    assert (scope.category, scope.required) == (UNKNOWN, None)
    assert f"unknown: outside every service: {path}" in scope.evidence


@pytest.mark.parametrize(
    "path",
    [
        "AGENTS.md",
        "docs/interfaces.md",
        "docs/parity-seams.md",
        "docs/interfaces/approval/INTERFACE.md",
        "docs/interfaces/brand-new/INTERFACE.md",
    ],
)
def test_boundary_definition_source_is_architecture(catalog: BoundaryCatalog, path: str) -> None:
    scope = classify_changes(catalog, _modified(path, "apps/api/src/a.py"))
    assert (scope.category, scope.required) == (ARCHITECTURE, None)
    assert f"architecture: boundary definition changed: {path}" in scope.evidence


@pytest.mark.parametrize("path", PUBLIC_API_MANIFESTS)
def test_public_api_manifest_is_architecture(catalog: BoundaryCatalog, path: str) -> None:
    scope = classify_changes(catalog, _modified("apps/api/src/curie_api/routers/agents.py", path))
    assert (scope.category, scope.required) == (ARCHITECTURE, None)
    assert f"architecture: public API manifest changed: {path}" in scope.evidence


@pytest.mark.parametrize(
    "change",
    [
        ChangedPath("apps/api/src/curie_api/routers/agent_access.py", "modified"),
        ChangedPath("apps/api/src/curie_api/routers/brand_new.py", "added"),
        ChangedPath("apps/api/src/curie_api/schemas/agents.py", "modified"),
        ChangedPath("apps/api/src/curie_api/main.py", "modified"),
        ChangedPath("cli/src/args/cluster.rs", "modified"),
    ],
)
def test_public_api_source_without_manifest_is_architecture(
    catalog: BoundaryCatalog, change: ChangedPath
) -> None:
    # A route, schema or CLI verb edit that skips regenerating the manifests
    # changes one file in one service and must still ask.
    scope = classify_changes(catalog, (change,))
    assert scope == Scope(
        category=ARCHITECTURE,
        evidence=(f"architecture: public API source changed: {change.path}",),
        required=None,
    )


@pytest.mark.parametrize(
    "path",
    [
        "apps/api/src/curie_api/routers_util.py",
        "apps/api/src/curie_api/schemas_cache.py",
        "apps/api/src/curie_api/main.py.orig",
        "apps/api/src/curie_api/main_helpers.py",
        "apps/api/src/curie_api/routers_main.py",
        "cli/src/args_help.rs",
    ],
)
def test_public_api_source_prefix_is_segment_bounded(catalog: BoundaryCatalog, path: str) -> None:
    scope = classify_changes(catalog, _modified(path))
    assert (scope.category, scope.required) == (IMPLEMENTATION, 2)


@pytest.mark.parametrize("path", ["newsvc/main.py", "tools/not-a-service/run.py"])
def test_top_level_directory_outside_the_catalog_is_architecture(
    catalog: BoundaryCatalog, path: str
) -> None:
    scope = classify_changes(catalog, _changes((path, "added")))
    assert scope == Scope(
        category=ARCHITECTURE,
        evidence=(f"architecture: top-level directory outside the catalog: {path}",),
        required=None,
    )


@pytest.mark.parametrize(
    "path",
    [
        "apps/api/../../AGENTS.md",
        "/etc/passwd",
        "apps/api/.git/config",
        "apps//api/x.py",
        "apps/api/./x.py",
        "",
    ],
)
def test_invalid_path_is_unknown(catalog: BoundaryCatalog, path: str) -> None:
    scope = classify_changes(catalog, _modified(path))
    assert (scope.category, scope.required) == (UNKNOWN, None)
    assert scope.evidence[0].startswith("unknown: invalid path: ")


def test_symlink_or_submodule_is_unknown(catalog: BoundaryCatalog) -> None:
    changes = (ChangedPath("apps/api/src/link", "added", special=True),)
    scope = classify_changes(catalog, changes)
    assert (scope.category, scope.required) == (UNKNOWN, None)
    assert scope.evidence == (
        "unknown: symlink, submodule or unestablished file type: apps/api/src/link",
    )


def test_empty_change_is_unknown(catalog: BoundaryCatalog) -> None:
    assert classify_changes(catalog, ()) == Scope(UNKNOWN, ("unknown: no changed paths",), None)


def test_evidence_is_sorted_and_deterministic(catalog: BoundaryCatalog) -> None:
    changes = _modified("cli/src/b.rs", "AGENTS.md", "apps/api/src/a.py", "zz/top.py")
    first = classify_changes(catalog, changes)
    second = classify_changes(catalog, tuple(reversed(changes)))
    assert first == second
    assert list(first.evidence) == sorted(first.evidence)
    assert first.category == ARCHITECTURE


# Incomplete catalog


@pytest.mark.parametrize(
    ("drop", "replace", "reason"),
    [
        ("AGENTS.md", None, "base source missing: AGENTS.md"),
        ("docs/interfaces.md", None, "base source missing: docs/interfaces.md"),
        ("docs/parity-seams.md", None, "base source missing: docs/parity-seams.md"),
        (
            "docs/interfaces/queue/INTERFACE.md",
            None,
            "base source missing: docs/interfaces/queue/INTERFACE.md",
        ),
        (
            None,
            ("AGENTS.md", "# Agents\n\nNo table here.\n"),
            "base source malformed: AGENTS.md has no directory map services",
        ),
        (
            None,
            ("docs/interfaces.md", "# Interfaces\n\nNo seam table.\n"),
            "base source malformed: docs/interfaces.md has no seam table links",
        ),
        (
            None,
            ("docs/parity-seams.md", ""),
            "base source malformed: docs/parity-seams.md names no contract files",
        ),
        (
            None,
            ("docs/parity-seams.md", "## Parity seams\n\nNone recorded yet.\n"),
            "base source malformed: docs/parity-seams.md names no contract files",
        ),
        (
            None,
            # Only a directory, which is never a contract entry.
            ("docs/parity-seams.md", "1. runner adapters (`runner/src/curie_runner`).\n"),
            "base source malformed: docs/parity-seams.md names no contract files",
        ),
        (
            None,
            ("docs/interfaces/queue/INTERFACE.md", "# INTERFACE: Queue\n"),
            "base source malformed: docs/interfaces/queue/INTERFACE.md names no contract files",
        ),
    ],
)
def test_missing_or_malformed_base_source_makes_everything_unknown(
    drop: str | None, replace: tuple[str, str] | None, reason: str
) -> None:
    files = dict(BASE)
    if drop is not None:
        del files[drop]
    if replace is not None:
        files[replace[0]] = replace[1]
    catalog = _catalog(files)
    assert isinstance(catalog, IncompleteCatalog)
    scope = classify_changes(catalog, _modified("apps/api/src/a.py"))
    assert scope == Scope(UNKNOWN, (f"unknown: {reason}",), None)


# combine


def test_model_cannot_waive_a_derived_contract(catalog: BoundaryCatalog) -> None:
    derived = classify_changes(catalog, _modified("apps/api/src/curie_api/approval_principal.py"))
    model = Scope(IMPLEMENTATION, ("local change only",), 2)
    combined = combine(derived, model)
    assert (combined.category, combined.required) == (SHARED_CONTRACT, 4)
    assert "model: local change only" in combined.evidence
    assert all(entry.startswith(("derived: ", "model: ")) for entry in combined.evidence)
    assert list(combined.evidence) == sorted(combined.evidence)


def test_model_raises_and_unknown_dominates() -> None:
    derived = Scope(IMPLEMENTATION, ("implementation: x",), 2)
    raised = combine(derived, Scope(SERVICE_STRUCTURE, ("adds a module",), 3))
    assert (raised.category, raised.required) == (SERVICE_STRUCTURE, 3)
    unknown = combine(derived, Scope(UNKNOWN, ("unsure",), None))
    assert (unknown.category, unknown.required) == (UNKNOWN, None)
    kept = combine(Scope(ARCHITECTURE, ("a",), None), Scope(SHARED_CONTRACT, ("b",), 4))
    assert (kept.category, kept.required) == (ARCHITECTURE, None)
    tie = combine(Scope(SHARED_CONTRACT, ("a",), 4), Scope(SHARED_CONTRACT, ("b",), 4))
    assert (tie.category, tie.required) == (SHARED_CONTRACT, 4)
    assert tie.evidence == ("derived: a", "model: b")


@pytest.mark.parametrize("category", [ARCHITECTURE, UNKNOWN])
@pytest.mark.parametrize("model_required", [0, 1, 2, 3, 4])
def test_model_architecture_or_unknown_with_a_level_is_never_admitted(
    catalog: BoundaryCatalog, category: str, model_required: int
) -> None:
    derived = classify_changes(catalog, _modified("apps/api/src/curie_api/widgets.py"))
    assert (derived.category, derived.required) == (IMPLEMENTATION, 2)
    combined = combine(derived, Scope(category, ("needs a new seam",), model_required))
    assert (combined.category, combined.required) == (category, None)
    assert not any(admits(level, combined) for level in range(5))


@pytest.mark.parametrize(
    ("model", "expected"),
    [
        (Scope(SERVICE_STRUCTURE, ("adds a module",), 3), (SERVICE_STRUCTURE, 3)),
        # A category never travels below its own requirement: shared_contract is Autonomous.
        (Scope(SHARED_CONTRACT, ("touches a seam",), 3), (SHARED_CONTRACT, 4)),
        (Scope(SHARED_CONTRACT, ("touches a seam",), 2), (SHARED_CONTRACT, 4)),
        # A higher level with a lower category raises the level and keeps the category.
        (Scope(IMPLEMENTATION, ("risky",), 3), (IMPLEMENTATION, 3)),
    ],
)
def test_model_raises_guided_by_category_and_level(
    catalog: BoundaryCatalog, model: Scope, expected: tuple[str, int]
) -> None:
    derived = classify_changes(catalog, _modified("apps/api/src/curie_api/widgets.py"))
    combined = combine(derived, model)
    assert (combined.category, combined.required) == expected
    assert admits(expected[1], combined)
    assert not admits(expected[1] - 1, combined)


def test_model_lower_category_cannot_lower_a_derived_structure() -> None:
    derived = Scope(SERVICE_STRUCTURE, ("s",), 3)
    combined = combine(derived, Scope(IMPLEMENTATION, ("m",), 2))
    assert (combined.category, combined.required) == (SERVICE_STRUCTURE, 3)


@pytest.mark.parametrize("bad", [7, -1, True, "4", 2.0])
def test_unreadable_model_requirement_is_unknown(bad: object) -> None:
    derived = Scope(IMPLEMENTATION, ("x",), 2)
    combined = combine(derived, Scope(IMPLEMENTATION, (), bad))  # type: ignore[arg-type]
    assert (combined.category, combined.required) == (UNKNOWN, None)


@pytest.mark.parametrize("category", ["odd", "", "Shared_Contract"])
def test_model_category_outside_the_vocabulary_is_unknown(category: str) -> None:
    derived = Scope(SHARED_CONTRACT, ("x",), 4)
    combined = combine(derived, Scope(category, ("y",), 4))
    assert (combined.category, combined.required) == (UNKNOWN, None)


# admits

CATEGORY_FLOOR = {IMPLEMENTATION: 2, SERVICE_STRUCTURE: 3, SHARED_CONTRACT: 4}


@pytest.mark.parametrize("level", [0, 1, 2, 3, 4])
@pytest.mark.parametrize("required", [0, 1, 2, 3, 4, None])
@pytest.mark.parametrize("category", [*CATEGORY_FLOOR, ARCHITECTURE, UNKNOWN, "any"])
def test_admits_matrix(level: int, required: int | None, category: str) -> None:
    floor = CATEGORY_FLOOR.get(category)
    expected = (
        floor is not None and required is not None and level >= 2 and level >= max(required, floor)
    )
    assert admits(level, Scope(category, (), required)) is expected


@pytest.mark.parametrize("category", [ARCHITECTURE, UNKNOWN])
@pytest.mark.parametrize("required", [0, 1, 2, 3, 4])
def test_admits_refuses_architecture_and_unknown_at_every_level(
    category: str, required: int
) -> None:
    assert not any(admits(level, Scope(category, (), required)) for level in range(5))


@pytest.mark.parametrize("level", [5, -1, True])
def test_admits_refuses_an_out_of_range_level(level: int) -> None:
    assert admits(level, Scope(IMPLEMENTATION, (), 2)) is False


# This repository's own boundary sources


async def _read_repo(path: str) -> str | None:
    target = REPO_ROOT / path
    return target.read_text(encoding="utf-8") if target.is_file() else None


@pytest.fixture(scope="module")
def repo_catalog() -> BoundaryCatalog:
    built = asyncio.run(load_catalog(_read_repo))
    assert isinstance(built, BoundaryCatalog), built
    return built


def _is_contract(catalog: BoundaryCatalog, path: str) -> bool:
    return any(path == entry or path.startswith(entry + "/") for entry in catalog.contracts)


def test_repo_catalog_names_services_and_vectors(repo_catalog: BoundaryCatalog) -> None:
    assert {"apps/api", "apps/worker", "cli", "runner", "charts/curie"} <= set(
        repo_catalog.services
    )
    assert "tests/vectors/approval-action-ids.json" in repo_catalog.contracts
    assert "apps/api/src/curie_api/approval_principal.py" in repo_catalog.contracts
    assert not set(repo_catalog.services) & set(repo_catalog.contracts)
    # Contracts are files only; no entry is a directory prefix.
    assert all("." in entry.rsplit("/", 1)[-1] for entry in repo_catalog.contracts)


def test_repo_vector_only_change_is_shared_contract(repo_catalog: BoundaryCatalog) -> None:
    scope = classify_changes(repo_catalog, _modified("tests/vectors/approval-action-ids.json"))
    assert (scope.category, scope.required) == (SHARED_CONTRACT, 4)


def test_repo_parity_seam_pair_and_vector_in_two_services_is_shared_contract(
    repo_catalog: BoundaryCatalog,
) -> None:
    # Parity seam 1: worker and CLI credential forwarding, frozen in one vector.
    changes = _modified(
        "apps/worker/src/curie_worker/sandbox/docker.py",
        "cli/src/commands/credential_env.rs",
        "tests/vectors/model-credential-forwarding.json",
    )
    scope = classify_changes(repo_catalog, changes)
    assert (scope.category, scope.required) == (SHARED_CONTRACT, 4)


def test_repo_approval_principal_edit_is_shared_contract(repo_catalog: BoundaryCatalog) -> None:
    scope = classify_changes(
        repo_catalog, _modified("apps/api/src/curie_api/approval_principal.py")
    )
    assert (scope.category, scope.required) == (SHARED_CONTRACT, 4)


NON_CONTRACT_API = "apps/api/src/curie_api/approval_wording.py"
NON_CONTRACT_CLI = "cli/src/approval_wording.rs"


def test_repo_one_service_modified_is_implementation(repo_catalog: BoundaryCatalog) -> None:
    assert not _is_contract(repo_catalog, NON_CONTRACT_API)
    scope = classify_changes(repo_catalog, _modified(NON_CONTRACT_API))
    assert (scope.category, scope.required) == (IMPLEMENTATION, 2)


def test_repo_one_service_added_file_is_service_structure(repo_catalog: BoundaryCatalog) -> None:
    path = "apps/api/src/curie_api/brand_new_module.py"
    assert not _is_contract(repo_catalog, path)
    scope = classify_changes(repo_catalog, _changes((path, "added")))
    assert (scope.category, scope.required) == (SERVICE_STRUCTURE, 3)


@pytest.mark.parametrize(
    ("unnamed", "named"),
    [
        ("runner/src/curie_runner/__init__.py", "runner/src/curie_runner/adapter.py"),
        ("cli/src/commands/access_policy.rs", "cli/src/commands/credential_env.rs"),
        (
            "apps/worker/src/curie_worker/sandbox/daemon_config.py",
            "apps/worker/src/curie_worker/sandbox/docker.py",
        ),
        (
            "apps/api/alembic/versions/0001_initial.py",
            "apps/api/alembic/versions/0075_hook_source_policies.py",
        ),
        ("apps/api/src/curie_api/forges/__init__.py", "apps/api/src/curie_api/forges/authority.py"),
    ],
)
def test_repo_named_directories_are_not_contract_prefixes(
    repo_catalog: BoundaryCatalog, unnamed: str, named: str
) -> None:
    assert (REPO_ROOT / unnamed).is_file() and (REPO_ROOT / named).is_file()
    edited = classify_changes(repo_catalog, _modified(unnamed))
    assert (edited.category, edited.required) == (IMPLEMENTATION, 2)
    parent = unnamed.rsplit("/", 1)[0]
    added = classify_changes(repo_catalog, _changes((f"{parent}/brand_new_file.py", "added")))
    assert (added.category, added.required) == (SERVICE_STRUCTURE, 3)
    contract = classify_changes(repo_catalog, _modified(named))
    assert (contract.category, contract.required) == (SHARED_CONTRACT, 4)


def test_repo_two_services_non_contract_is_unknown(repo_catalog: BoundaryCatalog) -> None:
    assert not _is_contract(repo_catalog, NON_CONTRACT_CLI)
    scope = classify_changes(repo_catalog, _modified(NON_CONTRACT_API, NON_CONTRACT_CLI))
    assert (scope.category, scope.required) == (UNKNOWN, None)


@pytest.mark.parametrize(
    "path",
    [
        "apps/api/src/curie_api/routers/agent_access.py",
        "apps/api/src/curie_api/schemas/agents.py",
        "apps/api/src/curie_api/main.py",
        "cli/src/args/cluster.rs",
    ],
)
def test_repo_public_api_source_without_manifest_is_architecture(
    repo_catalog: BoundaryCatalog, path: str
) -> None:
    assert (REPO_ROOT / path).is_file()
    assert all((REPO_ROOT / root).exists() for root in PUBLIC_API_SOURCES)
    scope = classify_changes(repo_catalog, _modified(path))
    assert (scope.category, scope.required) == (ARCHITECTURE, None)
    assert f"architecture: public API source changed: {path}" in scope.evidence


API_PACKAGE = "apps/api/src/curie_api"
# Anything that can add an HTTP or websocket route: a router, a route decorator
# on any app or router object, or a direct registration call.
ROUTE_DEFINITION = re.compile(
    r"APIRouter\("
    r"|^\s*@[A-Za-z_][\w.]*\.(?:get|post|put|delete|patch|head|options|trace"
    r"|api_route|route|websocket|websocket_route)\("
    r"|\.(?:add_api_route|add_api_websocket_route|add_route|add_websocket_route|mount)\(",
    re.MULTILINE,
)


def _route_modules() -> list[str]:
    root = REPO_ROOT / API_PACKAGE
    return sorted(
        path.relative_to(REPO_ROOT).as_posix()
        for path in root.rglob("*.py")
        if ROUTE_DEFINITION.search(path.read_text(encoding="utf-8"))
    )


def test_repo_every_route_module_is_a_public_api_source() -> None:
    # A route module outside PUBLIC_API_SOURCES would let an endpoint added
    # without regenerating openapi.json read as an ordinary edit.
    modules = _route_modules()
    # Liveness: the scan sees the app's own routes and the routers package.
    assert f"{API_PACKAGE}/main.py" in modules
    assert f"{API_PACKAGE}/routers/agent_access.py" in modules
    assert len(modules) > 50
    uncovered = [path for path in modules if not is_public_api_source(path)]
    assert uncovered == []


@pytest.mark.parametrize(
    "source",
    [
        "router = APIRouter(prefix='/x')\n",
        "@app.get('/x')\nasync def x() -> None: ...\n",
        "    @internal_router.post(\n        '/x'\n    )\n",
        "@router.websocket('/x')\n",
        "app.add_api_route('/x', handler)\n",
    ],
)
def test_route_definition_scan_recognizes_route_shapes(source: str) -> None:
    # The completeness check above can fail: each shape is recognized, and a
    # module holding it outside the covered paths is not a public API source.
    assert ROUTE_DEFINITION.search(source)
    assert not is_public_api_source(f"{API_PACKAGE}/brand_new_routes.py")


def test_repo_route_and_openapi_is_architecture(repo_catalog: BoundaryCatalog) -> None:
    changes = _modified("apps/api/src/curie_api/routers/agent_access.py", "apps/api/openapi.json")
    scope = classify_changes(repo_catalog, changes)
    assert (scope.category, scope.required) == (ARCHITECTURE, None)


@pytest.mark.parametrize(
    ("path", "text", "reason"),
    [
        ("docs/parity-seams.md", None, "base source missing: docs/parity-seams.md"),
        (
            "AGENTS.md",
            "# Agents\n\n## Directory map\n\nThe table moved.\n",
            "base source malformed: AGENTS.md has no directory map services",
        ),
        (
            "docs/interfaces.md",
            "# Interfaces\n",
            "base source malformed: docs/interfaces.md has no seam table links",
        ),
        (
            "docs/parity-seams.md",
            "",
            "base source malformed: docs/parity-seams.md names no contract files",
        ),
    ],
)
def test_repo_missing_or_malformed_source_is_unknown(
    path: str, text: str | None, reason: str
) -> None:
    async def read(name: str) -> str | None:
        return text if name == path else await _read_repo(name)

    catalog = asyncio.run(load_catalog(read))
    scope = classify_changes(catalog, _modified(NON_CONTRACT_API))
    assert scope == Scope(UNKNOWN, (f"unknown: {reason}",), None)


def test_repo_empty_parity_registry_cannot_lower_its_contracts() -> None:
    # approval_principal.py is recorded as a contract only in the parity registry.
    path = "apps/api/src/curie_api/approval_principal.py"
    assert path in (REPO_ROOT / "docs/parity-seams.md").read_text(encoding="utf-8")

    async def read(name: str) -> str | None:
        return "" if name == "docs/parity-seams.md" else await _read_repo(name)

    catalog = asyncio.run(load_catalog(read))
    assert isinstance(catalog, IncompleteCatalog)
    scope = classify_changes(catalog, _modified(path))
    assert (scope.category, scope.required) == (UNKNOWN, None)


def test_repo_every_seam_source_contributes_contracts(repo_catalog: BoundaryCatalog) -> None:
    # Liveness: the real registries each name at least one kept contract file.
    assert "tests/vectors/approval-action-ids.json" in repo_catalog.contracts
    assert len(repo_catalog.contracts) > 100
