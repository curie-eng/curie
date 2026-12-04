"""API adapter for factory scope classification (ADR 0299).

The rules live in the pure core ``curie_internal.factory_scope`` so that the
worker can import them too, letting normal and recovered publication classify
the same validated change list with the same rules. No worker path imports
them yet; that integration is a later ADR 0299 package. This module adds what
is API specific:

1. ``TrustedBaseFiles``, the port that reads one repository at the admitted
   base commit. The boundary catalog comes only from it, never from the patch.
2. ``parse_patch``, which turns ``git diff`` or ``git format-patch`` bytes into
   the core's ``ChangedPath`` list from the file headers alone. It fails closed:
   content without a parsable file header, a truncated hunk, a combined diff or
   an ambiguous header is ``UnparseablePatch``, which classifies as unknown.
   A ``diff --git`` section counts as a change only with evidence of one: at
   least one hunk, an ``old mode``/``new mode`` pair, a ``rename``/``copy``
   from and to pair, a new or deleted file marker, or a binary marker. A
   section without it (a header alone, or a header and an ``index`` line, as a
   truncated patch leaves) is ``UnparseablePatch`` too, never a ``modified``
   entry and never dropped, since dropping it would let the remaining paths
   decide the result.
   A rename or copy whose patch carries no regular file mode (100644 or
   100755) is marked ``special``: a pure rename has the same header shape for
   a regular file and a symlink, so its file type is not established and it
   classifies as unknown. Symlink (120000) and gitlink (160000) modes are
   always ``special``.
3. The mapping between the core ``Scope`` and the frozen
   ``ScopeClassification`` with ``AutonomyLevel``, plus ``combine`` and
   ``admits`` over the frozen types.
4. ``BoundaryClassifier``, the frozen ``ClassifyScope``.

Paths follow ``git apply``'s default ``-p1``: the first component of
``diff --git`` and ``---``/``+++`` names is dropped, ``rename``/``copy`` names
are taken as written, C-quoted names are unescaped to their raw bytes and
decoded as UTF-8 with replacement, matching the repository-relative paths the
worker reads from ``git diff --name-only -z``.
"""

from __future__ import annotations

import re
from collections.abc import Sequence
from dataclasses import dataclass, field
from typing import Literal, Protocol

from curie_internal.factory_scope import (
    UNKNOWN,
    BoundaryCatalog,
    ChangedPath,
    ChangeStatus,
    IncompleteCatalog,
    Scope,
    classify_changes,
    load_catalog,
)
from curie_internal.factory_scope import admits as admits_level
from curie_internal.factory_scope import combine as combine_scopes

from .factory_autonomy import AutonomyLevel, ScopeClassification
from .forges.types import RepositoryRef

__all__ = [
    "BaseFilesAt",
    "BoundaryClassifier",
    "TrustedBaseFiles",
    "UnparseablePatch",
    "admits",
    "changed_paths",
    "classify",
    "combine",
    "from_scope",
    "parse_patch",
    "to_scope",
]


class TrustedBaseFiles(Protocol):
    """Reads one repository at the admitted base commit.

    ``read`` returns the file's text, or None when no file exists at that path.
    """

    async def read(self, path: str) -> str | None: ...


class BaseFilesAt(Protocol):
    """Opens ``TrustedBaseFiles`` for a repository at a base commit."""

    def __call__(self, repository: RepositoryRef, base_sha: str) -> TrustedBaseFiles: ...


# Patch parsing


class UnparseablePatch(ValueError):
    """The patch has content this parser cannot attribute to file headers."""


_HUNK = re.compile(r"@@ -\d+(?:,(\d+))? \+\d+(?:,(\d+))? @@")
_BASE85_LINE = re.compile(r"[A-Za-z][0-9A-Za-z!#$%&()*+\-;<=>?@^_`{|}~]*")
_BINARY_BLOCK = re.compile(r"(?:literal|delta) \d+")
_SPECIAL_MODES = frozenset({"120000", "160000"})
_REGULAR_MODES = frozenset({"100644", "100755"})
_C_ESCAPES = {"a": 7, "b": 8, "t": 9, "n": 10, "v": 11, "f": 12, "r": 13, '"': 34, "\\": 92}


def _unquote(text: str, start: int) -> tuple[str, int]:
    """Decode a git C-quoted name starting at ``text[start] == '"'``."""
    out = bytearray()
    index = start + 1
    while index < len(text):
        char = text[index]
        if char == '"':
            return out.decode("utf-8", errors="replace"), index + 1
        if char != "\\":
            out += char.encode("utf-8", errors="replace")
            index += 1
            continue
        escape = text[index + 1 : index + 2]
        octal = text[index + 1 : index + 4]
        if escape in _C_ESCAPES:
            out.append(_C_ESCAPES[escape])
            index += 2
        elif len(octal) == 3 and all(c in "01234567" for c in octal) and int(octal, 8) < 256:
            out.append(int(octal, 8))
            index += 4
        else:
            raise UnparseablePatch("bad escape in quoted path")
    raise UnparseablePatch("unterminated quoted path")


def _strip_component(name: str) -> str:
    """Drop the first path component, as ``git apply`` does by default (-p1)."""
    slash = name.find("/")
    if slash < 0 or slash == len(name) - 1:
        raise UnparseablePatch(f"path without a prefix component: {name!r}")
    return name[slash + 1 :]


def _header_name(rest: str) -> str | None:
    """A ``---``/``+++`` name, -p1 stripped; None for ``/dev/null``."""
    name = _unquote(rest, 0)[0] if rest.startswith('"') else rest.split("\t", 1)[0]
    if name == "/dev/null":
        return None
    return _strip_component(name)


def _plain_name(rest: str) -> str:
    """A ``rename``/``copy`` name: never prefixed, quoted when unusual."""
    if rest.startswith('"'):
        name, end = _unquote(rest, 0)
        if rest[end:].strip():
            raise UnparseablePatch("text after quoted path")
        return name
    if not rest:
        raise UnparseablePatch("empty rename or copy path")
    return rest


def _git_header_names(header: str) -> tuple[str, str] | None:
    """Both names of ``diff --git A B``, -p1 stripped, or None when ambiguous."""
    try:
        if header.startswith('"'):
            first, end = _unquote(header, 0)
            if header[end : end + 1] != " ":
                return None
            rest = header[end + 1 :]
            second = _unquote(rest, 0)[0] if rest.startswith('"') else rest
            return _strip_component(first), _strip_component(second)
        quote = header.find(' "')
        if quote >= 0:
            second, end = _unquote(header, quote + 1)
            if end == len(header):
                return _strip_component(header[:quote]), _strip_component(second)
        for index, char in enumerate(header):
            if char != " ":
                continue
            left, right = header[:index], header[index + 1 :]
            if "/" in left and "/" in right:
                old, new = _strip_component(left), _strip_component(right)
                if old == new:
                    return old, new
    except UnparseablePatch:
        return None
    return None


def _consume_hunks(lines: Sequence[str], index: int) -> tuple[int, int]:
    """Consume consecutive hunks; return the next index and how many were read."""
    hunks = 0
    while index < len(lines) and lines[index].startswith("@@ "):
        match = _HUNK.match(lines[index])
        if match is None:
            raise UnparseablePatch("malformed hunk header")
        old = int(match.group(1)) if match.group(1) is not None else 1
        new = int(match.group(2)) if match.group(2) is not None else 1
        index += 1
        while old > 0 or new > 0:
            if index >= len(lines):
                raise UnparseablePatch("truncated hunk")
            line = lines[index]
            marker = line[:1]
            if index == len(lines) - 1 and line in ("", "\r"):
                # The element after the patch's final newline is the end of
                # the input, not an empty context line: a hunk still owed a
                # line here was cut short.
                raise UnparseablePatch("truncated hunk")
            if marker == " " or line in ("", "\r"):
                old, new = old - 1, new - 1
            elif marker == "-":
                old -= 1
            elif marker == "+":
                new -= 1
            elif marker != "\\":
                raise UnparseablePatch("truncated hunk")
            if old < 0 or new < 0:
                raise UnparseablePatch("hunk line counts do not match")
            index += 1
        while index < len(lines) and lines[index].startswith("\\"):
            index += 1
        hunks += 1
    return index, hunks


def _consume_binary(lines: Sequence[str], index: int) -> int:
    while index < len(lines):
        line = lines[index].rstrip("\r")
        if line and not _BINARY_BLOCK.fullmatch(line) and not _BASE85_LINE.fullmatch(line):
            break
        index += 1
    return index


type _Kind = Literal["modified", "added", "deleted", "renamed", "copied"]


@dataclass
class _Section:
    old: set[str] = field(default_factory=set)
    new: set[str] = field(default_factory=set)
    kind: _Kind = "modified"
    mode_changed: bool = False
    special: bool = False
    regular_mode: bool = False
    old_mode: bool = False
    new_mode: bool = False
    moved_from: bool = False
    moved_to: bool = False
    content: bool = False
    file_marker: bool = False

    def saw_mode(self, mode: str) -> None:
        self.special = self.special or mode in _SPECIAL_MODES
        self.regular_mode = self.regular_mode or mode in _REGULAR_MODES

    def has_change(self) -> bool:
        """Whether the section carries evidence of a change, not only a header."""
        return (
            self.content
            or self.file_marker
            or (self.old_mode and self.new_mode)
            or (self.moved_from and self.moved_to)
        )

    def changes(self) -> list[ChangedPath]:
        if not self.old and not self.new:
            raise UnparseablePatch("diff header without file names")
        if not self.has_change():
            raise UnparseablePatch(
                "diff header without a hunk, binary, mode, rename, copy or file marker"
            )
        pairs: list[tuple[str, ChangeStatus]]
        special = self.special
        if self.kind in ("added", "deleted"):
            status: ChangeStatus = "added" if self.kind == "added" else "deleted"
            pairs = [(path, status) for path in self.old | self.new]
        elif self.kind == "copied":
            pairs = [(path, "copied_from") for path in self.old]
            pairs += [(path, "copied_to") for path in self.new]
            special = special or not self.regular_mode
        elif self.kind == "renamed" or self.old != self.new:
            pairs = [(path, "renamed_from") for path in self.old]
            pairs += [(path, "renamed_to") for path in self.new]
            special = special or not self.regular_mode
        else:
            status = "mode_changed" if self.mode_changed else "modified"
            pairs = [(path, status) for path in self.old]
        return [ChangedPath(path, status, special) for path, status in sorted(pairs)]


def _git_section(lines: Sequence[str], index: int) -> tuple[list[ChangedPath], int]:
    section = _Section()
    header_names = _git_header_names(lines[index][len("diff --git ") :].rstrip("\r"))
    if header_names is not None:
        section.old.add(header_names[0])
        section.new.add(header_names[1])
    index += 1
    while index < len(lines):
        line = lines[index].rstrip("\r")
        mode = line.rsplit(" ", 1)[-1]
        if line.startswith(("old mode ", "new mode ")):
            section.mode_changed = True
            section.old_mode = section.old_mode or line.startswith("old")
            section.new_mode = section.new_mode or line.startswith("new")
            section.saw_mode(mode)
        elif line.startswith("new file mode "):
            section.kind = "added"
            section.file_marker = True
            section.saw_mode(mode)
        elif line.startswith("deleted file mode "):
            section.kind = "deleted"
            section.file_marker = True
            section.saw_mode(mode)
        elif line.startswith(("rename from ", "rename old ", "copy from ")):
            section.old.add(_plain_name(line.split(" ", 2)[2]))
            section.kind = "copied" if line.startswith("copy") else "renamed"
            section.moved_from = True
        elif line.startswith(("rename to ", "rename new ", "copy to ")):
            section.new.add(_plain_name(line.split(" ", 2)[2]))
            section.kind = "copied" if line.startswith("copy") else "renamed"
            section.moved_to = True
        elif line.startswith(("similarity index ", "dissimilarity index ")):
            pass
        elif line.startswith("index "):
            parts = line.split(" ")
            if len(parts) == 3:
                section.saw_mode(parts[2])
        elif line.startswith("--- "):
            if index + 1 >= len(lines) or not lines[index + 1].startswith("+++ "):
                raise UnparseablePatch("'---' without '+++'")
            old = _header_name(line[4:])
            new = _header_name(lines[index + 1][4:].rstrip("\r"))
            if old is None:
                section.kind = "added"
            else:
                section.old.add(old)
            if new is None:
                section.kind = "deleted"
            else:
                section.new.add(new)
            index, hunks = _consume_hunks(lines, index + 2)
            if hunks == 0:
                raise UnparseablePatch("file header without hunks")
            section.content = True
            break
        elif line.startswith("@@ "):
            raise UnparseablePatch("hunk without '---'/'+++' header")
        elif line == "GIT binary patch":
            index = _consume_binary(lines, index + 1)
            section.content = True
            break
        elif line.startswith("Binary files "):
            index += 1
            section.content = True
            break
        else:
            break
        index += 1
    return section.changes(), index


def _traditional_section(lines: Sequence[str], index: int) -> tuple[list[ChangedPath], int]:
    section = _Section()
    old = _header_name(lines[index][4:].rstrip("\r"))
    new = _header_name(lines[index + 1][4:].rstrip("\r"))
    if old is None and new is None:
        raise UnparseablePatch("'---'/'+++' header names only /dev/null")
    if old is None:
        section.kind = "added"
    else:
        section.old.add(old)
    if new is None:
        section.kind = "deleted"
    else:
        section.new.add(new)
    index, hunks = _consume_hunks(lines, index + 2)
    if hunks == 0:
        raise UnparseablePatch("file header without hunks")
    section.content = True
    return section.changes(), index


def parse_patch(patch: bytes) -> tuple[ChangedPath, ...]:
    """Parse ``git diff`` or ``git format-patch`` output into the core change list.

    Both sides of a rename or copy are listed; ``/dev/null`` never is. Returns
    ``()`` for an empty patch. Raises ``UnparseablePatch`` when there is content
    but no file header, or a header or hunk this parser cannot follow.
    """
    text = patch.decode("utf-8", errors="replace")
    if not text.strip():
        return ()
    lines = text.split("\n")
    changes: list[ChangedPath] = []
    sections = 0
    index = 0
    while index < len(lines):
        line = lines[index]
        if line.startswith("diff --git "):
            found, index = _git_section(lines, index)
        elif line.startswith(("diff --cc ", "diff --combined ")):
            raise UnparseablePatch("combined diff")
        elif (
            line.startswith("--- ")
            and index + 1 < len(lines)
            and lines[index + 1].startswith("+++ ")
        ):
            found, index = _traditional_section(lines, index)
        elif line.startswith("@@ ") or line.rstrip("\r") == "GIT binary patch":
            raise UnparseablePatch("hunk outside a file header")
        else:
            index += 1
            continue
        changes.extend(found)
        sections += 1
    if not sections:
        raise UnparseablePatch("no file header")
    return tuple(changes)


def changed_paths(patch: bytes) -> tuple[str, ...]:
    """Every path the patch names, both sides of renames and copies, sorted."""
    return tuple(sorted({change.path for change in parse_patch(patch)}))


# Mapping to the frozen types


def to_scope(classification: ScopeClassification) -> Scope:
    required = classification.required_level
    return Scope(
        category=classification.category,
        evidence=tuple(classification.evidence),
        required=None if required == "unknown" else required,
    )


def from_scope(scope: Scope) -> ScopeClassification:
    required = scope.required
    level: AutonomyLevel | Literal["unknown"] = "unknown"
    if isinstance(required, int) and not isinstance(required, bool):
        if 0 <= required <= max(AutonomyLevel):
            level = AutonomyLevel(required)
    return ScopeClassification(
        category=scope.category, evidence=scope.evidence, required_level=level
    )


def classify(catalog: BoundaryCatalog | IncompleteCatalog, patch: bytes) -> ScopeClassification:
    """Classify ``patch`` against a catalog built from the base commit."""
    if isinstance(catalog, IncompleteCatalog):
        return from_scope(classify_changes(catalog, ()))
    try:
        changes = parse_patch(patch)
    except UnparseablePatch as exc:
        return ScopeClassification(
            category=UNKNOWN,
            evidence=(f"unknown: unparseable patch ({exc})",),
            required_level="unknown",
        )
    return from_scope(classify_changes(catalog, changes))


def combine(derived: ScopeClassification, model: ScopeClassification) -> ScopeClassification:
    """The core ``combine`` over the frozen type: the model can never lower the result."""
    return from_scope(combine_scopes(to_scope(derived), to_scope(model)))


def admits(level: AutonomyLevel, classification: ScopeClassification) -> bool:
    """The core ``admits``: Off and Supervised admit nothing; architecture, unknown and
    any category outside the vocabulary are never admitted, whatever the level."""
    return admits_level(level, to_scope(classification))


class BoundaryClassifier:
    """The frozen ``ClassifyScope``: catalog from the base commit, paths from the patch."""

    def __init__(self, base_files: BaseFilesAt) -> None:
        self._base_files = base_files

    async def __call__(
        self, repository: RepositoryRef, base_sha: str, patch: bytes
    ) -> ScopeClassification:
        files = self._base_files(repository, base_sha)
        return classify(await load_catalog(files.read), patch)
