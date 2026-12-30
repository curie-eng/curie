"""Classify a factory change against the repository's own boundary catalog (ADR 0299).

This is the pure core shared by the API and the worker. It never parses a
patch: it takes the changed paths with their status, the shape the worker
already derives from the applied, validated tree (``git diff --cached`` against
the sanitized base), so normal and recovered publication classify the same
validated change list with the same rules. The API adapter
(``curie_api.factory_scope``) parses patch headers into the same shape.

Inputs a change cannot influence together:

1. The boundary catalog, built only from base-commit text read through a
   caller-supplied ``read`` callable, never from the change. Services are the
   backticked first-column paths of the ``## Directory map`` table in
   ``AGENTS.md``. Shared contracts are the repository paths named in backticks
   in ``docs/parity-seams.md`` and in every ``INTERFACE.md`` linked from
   ``docs/interfaces.md`` (which includes the frozen vector files the seams
   name).
2. The changed paths.

Each path gets one reason, in this precedence:

1. invalid path, or a ``special`` entry (symlink, submodule, or a file type
   the change does not establish): unknown;
2. boundary definition source (``AGENTS.md``, ``docs/interfaces.md``,
   ``docs/parity-seams.md``, ``docs/interfaces/**/INTERFACE.md``):
   architecture;
3. public API surface: architecture. A new public API must ask. The generated
   manifests (``PUBLIC_API_MANIFESTS``) change with every route or CLI verb
   change, but only when the change regenerates them; the CI drift gate that
   enforces regeneration runs after classification, so a change that edits a
   route and skips the regeneration would otherwise read as an ordinary edit.
   The source modules that define the surface (``PUBLIC_API_SOURCES``) are
   therefore architecture too, without trusting anything the change says about
   itself;
4. known contract path, inside or outside a service: shared_contract;
5. inside a service: that service, structural (added, deleted, renamed,
   copied to, mode changed) or modified;
6. under a top-level directory the catalog does not know: architecture;
7. otherwise: unknown (outside every service).

Aggregate: any architecture or unknown path makes the requirement unknown
(category of the strongest reason); non-contract paths in two or more services
are unknown (uncertain consumer); otherwise the highest of shared_contract
(AUTONOMOUS, 4), service_structure (TRUSTED, 3) and implementation (GUIDED, 2).
An empty change and an incomplete catalog are unknown. "Unknown" is ``None``
and is never admitted; Off (0) and Supervised (1) admit nothing, and the
architecture and unknown categories are never admitted at any level.

A trusted source that yields no entries makes the catalog incomplete: an
``AGENTS.md`` with no directory map services, a ``docs/interfaces.md`` that
links no ``INTERFACE.md``, and a ``docs/parity-seams.md`` or linked
``INTERFACE.md`` that contributes no contract file to the built catalog. An
emptied registry would otherwise silently drop the contracts recorded only
there and lower their edits to Guided or Trusted.

Contract entry rules (documented choice). Contracts are FILES: an entry
matches only the exact path it names. A directory named in a seam entry (for
example ``runner/src/curie_runner`` or ``cli/src/commands``) says where a
seam's implementations live, not that every file there is a shared contract;
treating it as a prefix would make most edits in those trees ask for
Autonomous, so directory-shaped entries (a trailing slash, or a last segment
with no dot) are ignored. An entry equal to a service root or an ancestor of
one is dropped as well, so no catalog entry can make a whole service a
contract. Inside a service a named file is kept as written: a stale one can
only raise the requirement there. Outside every service an entry would lower
unknown to Autonomous, so it is kept only when the file exists at the base
commit.
"""

from __future__ import annotations

import asyncio
import posixpath
import re
from collections.abc import Awaitable, Callable, Iterable, Sequence
from dataclasses import dataclass
from typing import Literal

__all__ = [
    "AGENTS_MD",
    "ARCHITECTURE",
    "AUTONOMOUS",
    "GUIDED",
    "IMPLEMENTATION",
    "INTERFACES_MD",
    "PARITY_SEAMS_MD",
    "PUBLIC_API_MANIFESTS",
    "PUBLIC_API_SOURCES",
    "SERVICE_STRUCTURE",
    "SHARED_CONTRACT",
    "TRUSTED",
    "UNKNOWN",
    "BoundaryCatalog",
    "ChangeStatus",
    "ChangedPath",
    "IncompleteCatalog",
    "ReadBaseFile",
    "Scope",
    "admits",
    "build_catalog",
    "classify_changes",
    "combine",
    "contract_candidates",
    "is_boundary_source",
    "is_public_api_source",
    "linked_interface_docs",
    "load_catalog",
    "parse_services",
]

AGENTS_MD = "AGENTS.md"
INTERFACES_MD = "docs/interfaces.md"
PARITY_SEAMS_MD = "docs/parity-seams.md"
_INTERFACE_DIR = "docs/interfaces/"
_INTERFACE_FILE = "INTERFACE.md"

# Generated public API surfaces; see rule 3 in the module docstring.
PUBLIC_API_MANIFESTS: tuple[str, ...] = (
    "apps/api/openapi.json",
    "apps/ui/src/api/generated.ts",
    "apps/ui/src/generated/commandManifest.ts",
    "cli/command-manifest.json",
)

# Source paths that define the public API, matched segment-bounded: a
# directory covers everything under it, a file only itself. See rule 3 in the
# module docstring. A route, request or response schema, or CLI argument change
# edits one of these whether or not the change regenerates the manifests above,
# so an edit here asks instead of reading as Guided. ``main.py`` defines routes
# directly on the app (``/health``, ``/ready``) and mounts every router. The
# single modules after ``schemas`` define request or response models a route
# serves outside ``schemas/``. Repository tests check that every API module
# defining a route, and every module defining a model a route serves, is
# covered, so a new one fails until it is listed here.
PUBLIC_API_SOURCES: tuple[str, ...] = (
    "apps/api/src/curie_api/main.py",
    "apps/api/src/curie_api/routers",
    "apps/api/src/curie_api/schemas",
    "apps/api/src/curie_api/factory_facts_schema.py",
    "apps/api/src/curie_api/factory_progress.py",
    "apps/api/src/curie_api/factory_usage.py",
    "apps/api/src/curie_api/forge_credential_health.py",
    "apps/api/src/curie_api/hook_source_policy_schemas.py",
    "apps/api/src/curie_api/identity/slack.py",
    "apps/api/src/curie_api/memory_rules_context.py",
    "apps/api/src/curie_api/requester_instruction_context.py",
    "apps/api/src/curie_api/signal_catalog.py",
    "apps/api/src/curie_api/turn_progress.py",
    "apps/api/src/curie_api/workitem_dispatch.py",
    "packages/aci-protocol/src/aci_protocol/events.py",
    "packages/aci-protocol/src/aci_protocol/turn.py",
    "packages/aci-protocol/src/aci_protocol/wire.py",
    "packages/curie-internal/src/curie_internal/factory_run_handoff.py",
    "packages/curie-internal/src/curie_internal/identity_approval.py",
    "packages/curie-internal/src/curie_internal/identity_authority.py",
    "cli/src/args",
)

IMPLEMENTATION = "implementation"
SERVICE_STRUCTURE = "service_structure"
SHARED_CONTRACT = "shared_contract"
ARCHITECTURE = "architecture"
UNKNOWN = "unknown"

GUIDED = 2
TRUSTED = 3
AUTONOMOUS = 4
_MAX_LEVEL = 4

_RANK: dict[str, int] = {
    IMPLEMENTATION: 2,
    SERVICE_STRUCTURE: 3,
    SHARED_CONTRACT: 4,
    UNKNOWN: 5,
    ARCHITECTURE: 6,
}
# The only categories that can ever be admitted, with the least level each needs.
_ADMISSIBLE: dict[str, int] = {
    IMPLEMENTATION: GUIDED,
    SERVICE_STRUCTURE: TRUSTED,
    SHARED_CONTRACT: AUTONOMOUS,
}
_REQUIRED: dict[str, int | None] = {**_ADMISSIBLE, UNKNOWN: None, ARCHITECTURE: None}
_CONTRACT_EXISTENCE_READS = 8

type ChangeStatus = Literal[
    "added",
    "modified",
    "deleted",
    "renamed_from",
    "renamed_to",
    "copied_from",
    "copied_to",
    "mode_changed",
]
_NOT_STRUCTURAL: frozenset[str] = frozenset({"modified", "copied_from"})

type ReadBaseFile = Callable[[str], Awaitable[str | None]]
"""Reads one path at the base commit: the file's text, or None when it is absent."""


@dataclass(frozen=True)
class ChangedPath:
    """One repository-relative path a change touches.

    ``special`` marks an entry that is not known to be a regular file: a
    symlink, a submodule, or an entry whose file type the change does not
    establish (for example a pure rename or copy that carries no file mode).
    It is always unknown.
    """

    path: str
    status: ChangeStatus
    special: bool = False


@dataclass(frozen=True)
class Scope:
    """``required`` is a level 2..4, or None for unknown (never admitted)."""

    category: str
    evidence: tuple[str, ...]
    required: int | None


# Catalog


@dataclass(frozen=True)
class BoundaryCatalog:
    services: tuple[str, ...]
    contracts: tuple[str, ...]

    @property
    def known_roots(self) -> frozenset[str]:
        paths = (
            *self.services,
            *self.contracts,
            *PUBLIC_API_MANIFESTS,
            *PUBLIC_API_SOURCES,
            INTERFACES_MD,
        )
        return frozenset(path.split("/", 1)[0] for path in paths)


@dataclass(frozen=True)
class IncompleteCatalog:
    """The base sources could not produce a catalog; every change is unknown."""

    reasons: tuple[str, ...]


_REPO_PATH = re.compile(r"[A-Za-z0-9_.][A-Za-z0-9_.+@-]*(?:/[A-Za-z0-9_.+@-]+)*")
_BACKTICKED = re.compile(r"`([^`\n]+)`")
_LINK_TARGET = re.compile(r"\]\(([^)\s]+)\)")


def _clean_segments(path: str) -> bool:
    return all(segment not in ("", ".", "..") for segment in path.split("/"))


def _normalize_token(token: str, *, require_slash: bool) -> tuple[str, bool] | None:
    """Return ``(path, directory_shaped)`` for a repository path token, else None."""
    text = token.strip().split("::", 1)[0]
    if text.startswith("./"):
        text = text[2:]
    directory = text.endswith("/")
    text = text.rstrip("/")
    if not _REPO_PATH.fullmatch(text) or not _clean_segments(text):
        return None
    if require_slash and "/" not in text:
        return None
    return text, directory or "." not in text.rsplit("/", 1)[-1]


def parse_services(agents_md: str) -> tuple[str, ...]:
    """Service roots: backticked first-column paths of the ``## Directory map`` table."""
    services: set[str] = set()
    in_section = False
    for line in agents_md.splitlines():
        if line.startswith("## "):
            in_section = line[3:].strip() == "Directory map"
            continue
        if not in_section or not line.lstrip().startswith("|"):
            continue
        cells = line.strip().split("|")
        if len(cells) < 3:
            continue
        for token in _BACKTICKED.findall(cells[1]):
            normalized = _normalize_token(token, require_slash=False)
            if normalized is not None:
                services.add(normalized[0])
    return tuple(sorted(services))


def linked_interface_docs(interfaces_md: str) -> tuple[str, ...]:
    """Every ``docs/interfaces/**/INTERFACE.md`` the seam catalog links to."""
    docs: set[str] = set()
    for target in _LINK_TARGET.findall(interfaces_md):
        target = target.split("#", 1)[0]
        if not target or "://" in target or target.startswith("/"):
            continue
        resolved = posixpath.normpath(posixpath.join(posixpath.dirname(INTERFACES_MD), target))
        if resolved.startswith(_INTERFACE_DIR) and resolved.endswith("/" + _INTERFACE_FILE):
            docs.add(resolved)
    return tuple(sorted(docs))


def contract_candidates(texts: Iterable[str]) -> tuple[tuple[str, bool], ...]:
    """``(path, directory_shaped)`` for each repository path named in backticks.

    Symbols, commands, routes, globs, URLs and single-segment names are ignored;
    a ``path::symbol`` reference contributes its path.
    """
    found: dict[str, bool] = {}
    for text in texts:
        for token in _BACKTICKED.findall(text):
            normalized = _normalize_token(token, require_slash=True)
            if normalized is None:
                continue
            path, directory = normalized
            found[path] = found.get(path, False) or directory
    return tuple(sorted(found.items()))


def _under(path: str, prefix: str) -> bool:
    return path == prefix or path.startswith(prefix + "/")


def _service_of(path: str, services: Sequence[str]) -> str | None:
    matches = [root for root in services if _under(path, root)]
    return max(matches, key=len) if matches else None


async def build_catalog(
    services: Sequence[str],
    candidates: Sequence[tuple[str, bool]],
    read: ReadBaseFile,
) -> BoundaryCatalog:
    """Apply the contract entry rules from the module docstring."""
    kept: set[str] = set()
    to_check: list[str] = []
    for path, directory in candidates:
        if directory or any(_under(root, path) for root in services):
            continue  # a directory, a service root or an ancestor of one
        if _service_of(path, services) is not None:
            kept.add(path)
        else:
            to_check.append(path)
    gate = asyncio.Semaphore(_CONTRACT_EXISTENCE_READS)

    async def exists(path: str) -> bool:
        async with gate:
            return await read(path) is not None

    present = await asyncio.gather(*(exists(path) for path in to_check))
    kept.update(path for path, ok in zip(to_check, present, strict=True) if ok)
    return BoundaryCatalog(services=tuple(sorted(services)), contracts=tuple(sorted(kept)))


async def load_catalog(read: ReadBaseFile) -> BoundaryCatalog | IncompleteCatalog:
    """Derive the catalog from base sources only. A missing or malformed source is incomplete."""
    reasons: list[str] = []
    texts: dict[str, str] = {}
    for path in (AGENTS_MD, INTERFACES_MD, PARITY_SEAMS_MD):
        text = await read(path)
        if text is None:
            reasons.append(f"base source missing: {path}")
        else:
            texts[path] = text
    seam_texts: dict[str, str] = {}
    if PARITY_SEAMS_MD in texts:
        seam_texts[PARITY_SEAMS_MD] = texts[PARITY_SEAMS_MD]
    if INTERFACES_MD in texts:
        docs = linked_interface_docs(texts[INTERFACES_MD])
        if not docs:
            reasons.append(f"base source malformed: {INTERFACES_MD} has no seam table links")
        for doc in docs:
            text = await read(doc)
            if text is None:
                reasons.append(f"base source missing: {doc}")
            else:
                seam_texts[doc] = text
    services = parse_services(texts[AGENTS_MD]) if AGENTS_MD in texts else ()
    if AGENTS_MD in texts and not services:
        reasons.append(f"base source malformed: {AGENTS_MD} has no directory map services")
    if reasons:
        return IncompleteCatalog(reasons=tuple(sorted(reasons)))
    catalog = await build_catalog(services, contract_candidates(seam_texts.values()), read)
    # Every seam source must contribute at least one contract file; see the
    # module docstring. An emptied registry is incomplete, never a smaller catalog.
    kept = frozenset(catalog.contracts)
    for path, text in seam_texts.items():
        if not any(entry in kept for entry, _ in contract_candidates((text,))):
            reasons.append(f"base source malformed: {path} names no contract files")
    if reasons:
        return IncompleteCatalog(reasons=tuple(sorted(reasons)))
    return catalog


def is_public_api_source(path: str) -> bool:
    return any(_under(path, root) for root in PUBLIC_API_SOURCES)


def is_boundary_source(path: str) -> bool:
    return path in (AGENTS_MD, INTERFACES_MD, PARITY_SEAMS_MD) or (
        path.startswith(_INTERFACE_DIR) and path.endswith("/" + _INTERFACE_FILE)
    )


# Classification


def _valid_path(path: str) -> bool:
    return (
        bool(path)
        and not path.startswith("/")
        and "\x00" not in path
        and _clean_segments(path)
        and ".git" not in path.split("/")
    )


def _unknown(*evidence: str) -> Scope:
    return Scope(category=UNKNOWN, evidence=tuple(sorted(evidence)), required=None)


def classify_changes(
    catalog: BoundaryCatalog | IncompleteCatalog, changes: Sequence[ChangedPath]
) -> Scope:
    """Decide the category and required level of a change list against ``catalog``."""
    if isinstance(catalog, IncompleteCatalog):
        return _unknown(*(f"unknown: {reason}" for reason in catalog.reasons))
    if not changes:
        return _unknown("unknown: no changed paths")

    structural: set[str] = set()
    special: set[str] = set()
    for change in changes:
        if change.status not in _NOT_STRUCTURAL:
            structural.add(change.path)
        if change.special:
            special.add(change.path)

    roots = catalog.known_roots
    contracts = frozenset(catalog.contracts)
    groups: dict[tuple[str, str], list[str]] = {}
    by_service: dict[str, list[str]] = {}
    for path in sorted({change.path for change in changes}):
        service = None
        if not _valid_path(path):
            key = (UNKNOWN, "invalid path")
        elif path in special:
            key = (UNKNOWN, "symlink, submodule or unestablished file type")
        elif is_boundary_source(path):
            key = (ARCHITECTURE, "boundary definition changed")
        elif path in PUBLIC_API_MANIFESTS:
            key = (ARCHITECTURE, "public API manifest changed")
        elif is_public_api_source(path):
            key = (ARCHITECTURE, "public API source changed")
        elif path in contracts:
            key = (SHARED_CONTRACT, "known contract path")
        elif (service := _service_of(path, catalog.services)) is not None:
            by_service.setdefault(service, []).append(path)
            if path in structural:
                detail = f"files added, deleted, renamed, copied or mode-changed in {service}"
                key = (SERVICE_STRUCTURE, detail)
            else:
                key = (IMPLEMENTATION, f"existing files modified in {service}")
        elif "/" in path and path.split("/", 1)[0] not in roots:
            key = (ARCHITECTURE, "top-level directory outside the catalog")
        else:
            key = (UNKNOWN, "outside every service")
        groups.setdefault(key, []).append(path)

    if len(by_service) > 1:
        names = ", ".join(sorted(by_service))
        key = (UNKNOWN, f"non-contract paths span services {names}")
        groups[key] = [path for members in by_service.values() for path in members]

    evidence = tuple(
        sorted(
            f"{category}: {detail}: {', '.join(sorted(paths))}"
            for (category, detail), paths in groups.items()
        )
    )
    category = max((category for category, _ in groups), key=lambda name: _RANK[name])
    return Scope(category=category, evidence=evidence, required=_REQUIRED[category])


def _normalized_required(value: object) -> int | None:
    if isinstance(value, int) and not isinstance(value, bool) and 0 <= value <= _MAX_LEVEL:
        return int(value)
    return None


def _requirement_rank(value: int | None) -> int:
    return _MAX_LEVEL + 1 if value is None else value


def _known_category(category: object) -> str:
    """A category outside the vocabulary is uncertain scope, so it counts as unknown."""
    return category if isinstance(category, str) and category in _RANK else UNKNOWN


def combine(derived: Scope, model: Scope) -> Scope:
    """Merge the derived and model results; the model can raise but never waive.

    The stricter category wins (architecture, then unknown, then
    shared_contract, service_structure, implementation; the derived one on a
    tie), and the requirement is the highest of both requirements and both
    categories' own requirements, so a category can never travel with a level
    below the one it needs. A category outside the vocabulary and a
    requirement that is not a level 0..4 count as unknown. The result is
    always consistent: architecture and unknown carry None, and a None
    requirement never carries an admissible category. Evidence is the union,
    labelled by provenance.
    """
    categories = (_known_category(derived.category), _known_category(model.category))
    category = max(categories, key=lambda name: _RANK[name])
    requirements = (
        _normalized_required(derived.required),
        _normalized_required(model.required),
        *(_REQUIRED[name] for name in categories),
    )
    required = max(requirements, key=_requirement_rank)
    if required is None and category in _ADMISSIBLE:
        category = UNKNOWN
    evidence = {f"derived: {entry}" for entry in derived.evidence}
    evidence.update(f"model: {entry}" for entry in model.evidence)
    return Scope(category=category, evidence=tuple(sorted(evidence)), required=required)


def admits(level: int, scope: Scope) -> bool:
    """True only for an admissible category whose requirement is at or below ``level``.

    Architecture, unknown and any other category are refused at every level,
    whatever the numeric requirement says; Off and Supervised admit nothing;
    a known category never admits below its own requirement.
    """
    if _normalized_required(level) is None or level < GUIDED:
        return False
    floor = _ADMISSIBLE.get(scope.category) if isinstance(scope.category, str) else None
    required = _normalized_required(scope.required)
    if floor is None or required is None:
        return False
    return level >= max(required, floor)
