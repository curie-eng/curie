"""Factory scope API adapter (ADR 0299): patch parsing, port use, frozen-type mapping.

The rules themselves are tested in ``packages/curie-internal/tests/test_factory_scope.py``.
No database is needed.
"""

from __future__ import annotations

import asyncio
from collections.abc import Mapping
from pathlib import Path

import pytest
from curie_api.factory_autonomy import AutonomyLevel, ClassifyScope, ScopeClassification
from curie_api.factory_scope import (
    BoundaryClassifier,
    TrustedBaseFiles,
    UnparseablePatch,
    admits,
    changed_paths,
    classify,
    combine,
    from_scope,
    parse_patch,
    to_scope,
)
from curie_api.forges.types import RepositoryRef
from curie_internal.factory_scope import (
    BoundaryCatalog,
    ChangedPath,
    Scope,
    is_public_api_source,
    load_catalog,
)

REPO_ROOT = Path(__file__).resolve().parents[3]
REPOSITORY = RepositoryRef(kind="github", host="github.com", project_id="42", path="acme/app")
BASE_SHA = "3f2a9c1d0b7e6f5a4c3b2a1908f7e6d5c4b3a291"

AGENTS = """\
# Agent instructions

## Directory map

| Path | Language | Scoped rules |
|---|---|---|
| `apps/api` | Python (FastAPI) | [`apps/api/CLAUDE.md`](apps/api/CLAUDE.md) |
| `cli` | Rust (clap + tokio) | [`cli/CLAUDE.md`](cli/CLAUDE.md) |

## Parallel work
"""

BASE: dict[str, str] = {
    "AGENTS.md": AGENTS,
    "docs/interfaces.md": "| Approval | [Approval](interfaces/approval/INTERFACE.md) |\n",
    "docs/interfaces/approval/INTERFACE.md": (
        "The verifier is `apps/api/src/curie_api/approval_principal.py`.\n"
    ),
    "docs/parity-seams.md": "[vector: `tests/vectors/approval-action-ids.json`]\n",
    "tests/vectors/approval-action-ids.json": "{}",
}


class DictFiles:
    def __init__(self, files: Mapping[str, str]) -> None:
        self.files = files
        self.reads: list[str] = []

    async def read(self, path: str) -> str | None:
        self.reads.append(path)
        return self.files.get(path)


class DiskFiles:
    async def read(self, path: str) -> str | None:
        target = REPO_ROOT / path
        return target.read_text(encoding="utf-8") if target.is_file() else None


class Opener:
    def __init__(self, files: TrustedBaseFiles) -> None:
        self.files = files
        self.opened: list[tuple[RepositoryRef, str]] = []

    def __call__(self, repository: RepositoryRef, base_sha: str) -> TrustedBaseFiles:
        self.opened.append((repository, base_sha))
        return self.files


def _classify(patch: bytes, files: Mapping[str, str] = BASE) -> ScopeClassification:
    classifier: ClassifyScope = BoundaryClassifier(Opener(DictFiles(files)))
    return asyncio.run(classifier(REPOSITORY, BASE_SHA, patch))


@pytest.fixture(scope="module")
def repo_catalog() -> BoundaryCatalog:
    catalog = asyncio.run(load_catalog(DiskFiles().read))
    assert isinstance(catalog, BoundaryCatalog), catalog
    return catalog


def modify(path: str) -> str:
    return f"""\
diff --git a/{path} b/{path}
index 3b18e51..a4c2f9d 100644
--- a/{path}
+++ b/{path}
@@ -10,7 +10,7 @@ def render(widget):
     first = widget.first
     second = widget.second
     third = widget.third
-    return widget.name
+    return widget.title
     after_one = 1
     after_two = 2
     after_three = 3
"""


def add(path: str) -> str:
    return f"""\
diff --git a/{path} b/{path}
new file mode 100644
index 0000000..e69de29
--- /dev/null
+++ b/{path}
@@ -0,0 +1,2 @@
+def helper() -> int:
+    return 1
"""


def delete(path: str) -> str:
    return f"""\
diff --git a/{path} b/{path}
deleted file mode 100644
index e69de29..0000000
--- a/{path}
+++ /dev/null
@@ -1,2 +0,0 @@
-def helper() -> int:
-    return 1
"""


def rename(old: str, new: str) -> str:
    return f"""\
diff --git a/{old} b/{new}
similarity index 100%
rename from {old}
rename to {new}
"""


def rename_with_mode(old: str, new: str, mode: str = "100644") -> str:
    """A rename with a content change: git prints the file mode on the index line."""
    return f"""\
diff --git a/{old} b/{new}
similarity index 90%
rename from {old}
rename to {new}
index 3b18e51..a4c2f9d {mode}
--- a/{old}
+++ b/{new}
@@ -1 +1 @@
-OLD = 1
+NEW = 1
"""


def _bytes(*sections: str) -> bytes:
    return "".join(sections).encode()


# Parser


def test_modified_file_is_one_modified_path() -> None:
    assert parse_patch(_bytes(modify("apps/api/src/a.py"))) == (
        ChangedPath("apps/api/src/a.py", "modified"),
    )


def test_added_and_deleted_files_never_name_dev_null() -> None:
    changes = parse_patch(_bytes(add("apps/api/src/new.py"), delete("cli/src/old.rs")))
    assert changes == (
        ChangedPath("apps/api/src/new.py", "added"),
        ChangedPath("cli/src/old.rs", "deleted"),
    )


def test_rename_counts_both_paths() -> None:
    patch = _bytes(rename("tests/vectors/approval-action-ids.json", "apps/api/tests/ids.json"))
    assert changed_paths(patch) == (
        "apps/api/tests/ids.json",
        "tests/vectors/approval-action-ids.json",
    )
    # A pure rename carries no file mode, so its file type is not established.
    assert set(parse_patch(patch)) == {
        ChangedPath("tests/vectors/approval-action-ids.json", "renamed_from", special=True),
        ChangedPath("apps/api/tests/ids.json", "renamed_to", special=True),
    }
    assert _classify(patch).required_level == "unknown"
    # With a regular file mode, moving a contract file out keeps the contract requirement.
    moded = _bytes(
        rename_with_mode("tests/vectors/approval-action-ids.json", "apps/api/tests/ids.json")
    )
    assert _classify(moded).required_level == AutonomyLevel.AUTONOMOUS


def test_rename_across_services_is_unknown() -> None:
    patch = _bytes(rename_with_mode("apps/api/src/util.py", "cli/src/util.py"))
    result = _classify(patch)
    assert (result.category, result.required_level) == ("unknown", "unknown")
    assert any("non-contract paths span services apps/api, cli" in e for e in result.evidence)


PURE_COPY = """\
diff --git a/apps/api/src/a.py b/apps/api/src/b.py
similarity index 100%
copy from apps/api/src/a.py
copy to apps/api/src/b.py
"""


@pytest.mark.parametrize(
    "patch",
    [
        pytest.param(_bytes(rename("apps/api/src/a.py", "apps/api/src/b.py")), id="pure-rename"),
        pytest.param(PURE_COPY.encode(), id="pure-copy"),
    ],
)
def test_rename_or_copy_without_a_file_mode_is_unknown(patch: bytes) -> None:
    # The same header shape describes a symlink, so a one-service rename or copy
    # with no mode must not classify as service_structure.
    assert all(change.special for change in parse_patch(patch))
    result = _classify(patch)
    assert (result.category, result.required_level) == ("unknown", "unknown")
    assert result.evidence == (
        "unknown: symlink, submodule or unestablished file type: "
        "apps/api/src/a.py, apps/api/src/b.py",
    )


@pytest.mark.parametrize(
    "patch",
    [
        pytest.param(
            _bytes(rename_with_mode("apps/api/src/a.py", "apps/api/src/b.py")), id="index-644"
        ),
        pytest.param(
            _bytes(rename_with_mode("apps/api/src/a.py", "apps/api/src/b.py", "100755")),
            id="index-755",
        ),
        pytest.param(
            b"diff --git a/apps/api/src/a.py b/apps/api/src/b.py\n"
            b"old mode 100644\n"
            b"new mode 100755\n"
            b"similarity index 100%\n"
            b"rename from apps/api/src/a.py\n"
            b"rename to apps/api/src/b.py\n",
            id="mode-lines",
        ),
    ],
)
def test_rename_with_a_regular_file_mode_classifies_normally(patch: bytes) -> None:
    assert not any(change.special for change in parse_patch(patch))
    result = _classify(patch)
    assert (result.category, result.required_level) == (
        "service_structure",
        AutonomyLevel.TRUSTED,
    )


@pytest.mark.parametrize("mode", ["120000", "160000"])
def test_rename_with_a_symlink_or_gitlink_mode_stays_special(mode: str) -> None:
    patch = _bytes(rename_with_mode("apps/api/src/a.py", "apps/api/src/b.py", mode))
    assert all(change.special for change in parse_patch(patch))
    assert _classify(patch).required_level == "unknown"


def test_copy_counts_source_and_destination() -> None:
    patch = b"""\
diff --git a/apps/api/src/curie_api/approval_principal.py b/apps/api/src/curie_api/principal_copy.py
similarity index 90%
copy from apps/api/src/curie_api/approval_principal.py
copy to apps/api/src/curie_api/principal_copy.py
index 1111111..2222222 100644
--- a/apps/api/src/curie_api/approval_principal.py
+++ b/apps/api/src/curie_api/principal_copy.py
@@ -1 +1 @@
-OLD = 1
+NEW = 1
"""
    assert set(parse_patch(patch)) == {
        ChangedPath("apps/api/src/curie_api/approval_principal.py", "copied_from"),
        ChangedPath("apps/api/src/curie_api/principal_copy.py", "copied_to"),
    }
    assert _classify(patch).required_level == AutonomyLevel.AUTONOMOUS


def test_mode_change_is_structural() -> None:
    patch = b"""\
diff --git a/apps/api/scripts/run.sh b/apps/api/scripts/run.sh
old mode 100644
new mode 100755
"""
    assert parse_patch(patch) == (ChangedPath("apps/api/scripts/run.sh", "mode_changed"),)
    assert _classify(patch).category == "service_structure"


def test_quoted_paths_with_c_escapes_are_decoded() -> None:
    patch = b"""\
diff --git "a/apps/api/caf\\303\\251 \\"x\\".py" "b/apps/api/caf\\303\\251 \\"x\\".py"
index 3b18e51..a4c2f9d 100644
--- "a/apps/api/caf\\303\\251 \\"x\\".py"
+++ "b/apps/api/caf\\303\\251 \\"x\\".py"
@@ -1 +1 @@
-a
+b
"""
    assert changed_paths(patch) == ('apps/api/café "x".py',)


def test_unquoted_path_with_spaces_is_split_on_the_matching_halves() -> None:
    patch = _bytes(modify("apps/api/src/with space.py"))
    assert changed_paths(patch) == ("apps/api/src/with space.py",)


def test_binary_patch_and_invalid_utf8_content_parse() -> None:
    patch = (
        b"diff --git a/apps/api/static/logo.png b/apps/api/static/logo.png\n"
        b"new file mode 100644\n"
        b"index 0000000000..1f2e3d4c5b\n"
        b"GIT binary patch\n"
        b"literal 12\n"
        b"Tcmeaz>RU+$@jr*Kb0zB8\n"
        b"\n"
        b"literal 0\n"
        b"HcmV?d00001\n"
        b"\n" + modify("apps/api/src/a.py").replace("widget.title", "w\xff\xfe").encode("latin-1")
    )
    assert parse_patch(patch) == (
        ChangedPath("apps/api/static/logo.png", "added"),
        ChangedPath("apps/api/src/a.py", "modified"),
    )


def test_format_patch_email_with_message_and_signature() -> None:
    patch = (
        "From 3f2a9c1d0b7e6f5a4c3b2a1908f7e6d5c4b3a291 Mon Sep 17 00:00:00 2001\n"
        "From: Factory <factory@example.com>\n"
        "Date: Thu, 3 Dec 2026 10:00:00 +0000\n"
        "Subject: [PATCH] Rename widget field\n"
        "\n"
        "The title reads better than the name.\n"
        "---\n"
        " apps/api/src/a.py | 2 +-\n"
        " 1 file changed, 1 insertion(+), 1 deletion(-)\n"
        "\n" + modify("apps/api/src/a.py") + "-- \n2.47.0\n\n"
    ).encode()
    assert changed_paths(patch) == ("apps/api/src/a.py",)
    assert _classify(patch).category == "implementation"


def test_traditional_unified_diff_without_git_header() -> None:
    patch = b"""\
--- a/apps/api/src/a.py\t2026-12-03 10:00:00
+++ b/apps/api/src/a.py\t2026-12-03 10:01:00
@@ -1,2 +1,2 @@
 keep
-old
+new
"""
    assert parse_patch(patch) == (ChangedPath("apps/api/src/a.py", "modified"),)


def test_symlink_is_special() -> None:
    patch = b"""\
diff --git a/apps/api/src/link b/apps/api/src/link
new file mode 120000
index 0000000..1b2c3d4
--- /dev/null
+++ b/apps/api/src/link
@@ -0,0 +1 @@
+../../../AGENTS.md
\\ No newline at end of file
"""
    assert parse_patch(patch) == (ChangedPath("apps/api/src/link", "added", special=True),)
    assert _classify(patch).required_level == "unknown"


MALFORMED = [
    pytest.param(b"just some text\nwith no diff in it\n", id="no-header"),
    pytest.param(b"@@ -1 +1 @@\n-a\n+b\n", id="orphan-hunk"),
    pytest.param(modify("apps/api/src/a.py").encode()[:-40], id="truncated-hunk"),
    pytest.param(
        b"diff --git a/apps/api/a.py b/apps/api/a.py\n--- a/apps/api/a.py\nnot plus\n",
        id="minus-without-plus",
    ),
    pytest.param(
        b"diff --git a/apps/api/a.py b/apps/api/a.py\n--- a/apps/api/a.py\n+++ b/apps/api/a.py\n",
        id="header-without-hunks",
    ),
    pytest.param(
        b"diff --git a/apps/api/a.py b/apps/api/a.py\n--- a/apps/api/a.py\n"
        b"+++ b/apps/api/a.py\n@@ -1 +1 @@\n-a\n-b\n+c\n",
        id="hunk-counts-mismatch",
    ),
    pytest.param(b"diff --cc apps/api/a.py\nindex 1,2..3\n", id="combined-diff"),
    pytest.param(b"diff --git a/apps/api/a.py b/cli/b.rs\n", id="ambiguous-header-no-names"),
    pytest.param(b'diff --git "a/apps/api/a\\q.py" "b/apps/api/a\\q.py"\n', id="bad-quoted-escape"),
    pytest.param(b"\xff\xfe\x00garbage\x00", id="binary-garbage"),
]


@pytest.mark.parametrize("patch", MALFORMED)
def test_malformed_patch_fails_closed(patch: bytes) -> None:
    with pytest.raises(UnparseablePatch):
        parse_patch(patch)
    result = _classify(patch)
    assert (result.category, result.required_level) == ("unknown", "unknown")
    assert len(result.evidence) == 1
    assert result.evidence[0].startswith("unknown: unparseable patch")


def test_malformed_section_after_a_valid_one_still_fails_closed() -> None:
    patch = _bytes(modify("apps/api/src/a.py")) + b"trailing note\n@@ -1 +1 @@\n-a\n+b\n"
    assert _classify(patch).required_level == "unknown"


@pytest.mark.parametrize("patch", [b"", b"\n\n", b"  \n"])
def test_empty_patch_is_unknown(patch: bytes) -> None:
    assert parse_patch(patch) == ()
    assert _classify(patch) == ScopeClassification(
        category="unknown", evidence=("unknown: no changed paths",), required_level="unknown"
    )


SERVICE_FILE = "apps/api/src/curie_api/approval_wording.py"
GIT_HEADER = f"diff --git a/{SERVICE_FILE} b/{SERVICE_FILE}\n"
INDEX_LINE = "index 3b18e51..a4c2f9d 100644\n"

HEADER_WITHOUT_CHANGE = [
    pytest.param(GIT_HEADER, id="header-only"),
    pytest.param(GIT_HEADER + INDEX_LINE, id="header-and-index"),
    pytest.param(GIT_HEADER + "similarity index 100%\n", id="header-and-similarity"),
    pytest.param(GIT_HEADER + "old mode 100644\n", id="old-mode-without-new-mode"),
    pytest.param(GIT_HEADER + f"rename from {SERVICE_FILE}\n", id="rename-from-without-rename-to"),
    pytest.param(
        modify("apps/api/src/a.py") + GIT_HEADER + INDEX_LINE, id="truncated-after-a-valid-section"
    ),
    pytest.param(
        GIT_HEADER + INDEX_LINE + modify("apps/api/src/a.py"), id="headless-before-a-valid-section"
    ),
]


@pytest.mark.parametrize("patch", HEADER_WITHOUT_CHANGE)
def test_diff_header_without_a_change_is_unknown(patch: str) -> None:
    # A truncated patch can end right after a header; with no hunk, mode,
    # rename, copy, file marker or binary marker it proves no change, so it is
    # never a modified entry and never dropped (dropping would let the other
    # paths decide the result).
    with pytest.raises(UnparseablePatch):
        parse_patch(patch.encode())
    result = _classify(patch.encode())
    assert (result.category, result.required_level) == ("unknown", "unknown")
    assert len(result.evidence) == 1
    assert result.evidence[0].startswith("unknown: unparseable patch")


HUNK_OWING_ITS_LAST_CONTEXT_LINE = (
    GIT_HEADER + INDEX_LINE + f"--- a/{SERVICE_FILE}\n+++ b/{SERVICE_FILE}\n"
    "@@ -1,3 +1,3 @@\n line one\n-line two\n+line 2\n"
)


def test_hunk_cut_before_its_last_context_line_is_unknown() -> None:
    # The final newline leaves an empty element after it; that is the end of
    # the input, not the third context line the header promised.
    with pytest.raises(UnparseablePatch):
        parse_patch(HUNK_OWING_ITS_LAST_CONTEXT_LINE.encode())
    result = _classify(HUNK_OWING_ITS_LAST_CONTEXT_LINE.encode())
    assert (result.category, result.required_level) == ("unknown", "unknown")


@pytest.mark.parametrize(
    "tail",
    [
        pytest.param(" line three\n", id="space-prefixed-context"),
        pytest.param("\n\n", id="whitespace-stripped-empty-context"),
    ],
)
def test_hunk_with_its_last_context_line_still_parses(tail: str) -> None:
    # Liveness: a complete hunk parses, including an empty context line whose
    # leading space an editor or mail client stripped.
    (changed,) = parse_patch((HUNK_OWING_ITS_LAST_CONTEXT_LINE + tail).encode())
    assert changed.path == SERVICE_FILE
    assert _classify((HUNK_OWING_ITS_LAST_CONTEXT_LINE + tail).encode()).category != "unknown"


EMPTY_NEW_FILE = """\
diff --git a/apps/api/src/empty.py b/apps/api/src/empty.py
new file mode 100644
index 0000000..e69de29
"""
BINARY_FILES_CHANGED = """\
diff --git a/apps/api/static/logo.png b/apps/api/static/logo.png
index 1f2e3d4..5a6b7c8 100644
Binary files a/apps/api/static/logo.png and b/apps/api/static/logo.png differ
"""
GIT_BINARY_CHANGED = """\
diff --git a/apps/api/static/logo.png b/apps/api/static/logo.png
index 1f2e3d4c5b..5a6b7c8d9e 100644
GIT binary patch
literal 12
Tcmeaz>RU+$@jr*Kb0zB8

literal 0
HcmV?d00001

"""


@pytest.mark.parametrize(
    ("patch", "expected", "category"),
    [
        pytest.param(
            modify(SERVICE_FILE),
            ChangedPath(SERVICE_FILE, "modified"),
            "implementation",
            id="one-hunk-modification",
        ),
        pytest.param(
            GIT_HEADER + "old mode 100644\nnew mode 100755\n",
            ChangedPath(SERVICE_FILE, "mode_changed"),
            "service_structure",
            id="pure-mode-change",
        ),
        pytest.param(
            add("apps/api/src/new.py"),
            ChangedPath("apps/api/src/new.py", "added"),
            "service_structure",
            id="new-file",
        ),
        pytest.param(
            EMPTY_NEW_FILE,
            ChangedPath("apps/api/src/empty.py", "added"),
            "service_structure",
            id="new-empty-file",
        ),
        pytest.param(
            delete("apps/api/src/old.py"),
            ChangedPath("apps/api/src/old.py", "deleted"),
            "service_structure",
            id="deleted-file",
        ),
        pytest.param(
            BINARY_FILES_CHANGED,
            ChangedPath("apps/api/static/logo.png", "modified"),
            "implementation",
            id="binary-files-differ",
        ),
        pytest.param(
            GIT_BINARY_CHANGED,
            ChangedPath("apps/api/static/logo.png", "modified"),
            "implementation",
            id="git-binary-patch",
        ),
    ],
)
def test_section_with_change_evidence_classifies_as_before(
    patch: str, expected: ChangedPath, category: str
) -> None:
    assert parse_patch(patch.encode()) == (expected,)
    assert _classify(patch.encode()).category == category


# Classifier through the port


def test_classifier_reads_base_sources_at_the_given_commit() -> None:
    files = DictFiles(BASE)
    opener = Opener(files)
    result = asyncio.run(
        BoundaryClassifier(opener)(REPOSITORY, BASE_SHA, _bytes(modify("apps/api/src/a.py")))
    )
    assert result == ScopeClassification(
        category="implementation",
        evidence=("implementation: existing files modified in apps/api: apps/api/src/a.py",),
        required_level=AutonomyLevel.GUIDED,
    )
    assert opener.opened == [(REPOSITORY, BASE_SHA)]
    assert set(files.reads) <= set(BASE) | {"tests/vectors/approval-action-ids.json"}


def test_agents_edit_that_drops_a_service_cannot_downgrade() -> None:
    agents_patch = """\
diff --git a/AGENTS.md b/AGENTS.md
index 1a2b3c4..5d6e7f8 100644
--- a/AGENTS.md
+++ b/AGENTS.md
@@ -6,6 +6,6 @@
 | Path | Language | Scoped rules |
 |---|---|---|
 | `apps/api` | Python (FastAPI) | [`apps/api/CLAUDE.md`](apps/api/CLAUDE.md) |
-| `cli` | Rust (clap + tokio) | [`cli/CLAUDE.md`](cli/CLAUDE.md) |
+| `newsvc` | Python | none |

 ## Parallel work
"""
    patch = _bytes(agents_patch, modify("cli/src/main.rs"), add("newsvc/main.py"))
    files = DictFiles(BASE)
    result = asyncio.run(BoundaryClassifier(Opener(files))(REPOSITORY, BASE_SHA, patch))
    assert (result.category, result.required_level) == ("architecture", "unknown")
    assert result.evidence == (
        "architecture: boundary definition changed: AGENTS.md",
        "architecture: top-level directory outside the catalog: newsvc/main.py",
        # The catalog still comes from the base: cli is a service, newsvc is not.
        "implementation: existing files modified in cli: cli/src/main.rs",
    )
    assert "newsvc/main.py" not in files.reads


@pytest.mark.parametrize(
    "missing",
    [
        "AGENTS.md",
        "docs/interfaces.md",
        "docs/parity-seams.md",
        "docs/interfaces/approval/INTERFACE.md",
    ],
)
def test_missing_base_source_is_unknown_even_when_the_patch_adds_it(missing: str) -> None:
    files = {path: text for path, text in BASE.items() if path != missing}
    patch = _bytes(add(missing), modify("apps/api/src/a.py"))
    assert _classify(patch, files) == ScopeClassification(
        category="unknown",
        evidence=(f"unknown: base source missing: {missing}",),
        required_level="unknown",
    )


def test_empty_parity_registry_is_unknown() -> None:
    # An emptied registry must not build a smaller catalog that lowers its contracts.
    files = {**BASE, "docs/parity-seams.md": ""}
    patch = _bytes(modify("tests/vectors/approval-action-ids.json"))
    assert _classify(patch, files) == ScopeClassification(
        category="unknown",
        evidence=("unknown: base source malformed: docs/parity-seams.md names no contract files",),
        required_level="unknown",
    )
    # Liveness: the same patch against the non-empty registry is a known contract.
    assert _classify(patch).required_level == AutonomyLevel.AUTONOMOUS


# Mapping, combine, admits over the frozen types


def test_scope_round_trips_through_the_frozen_type() -> None:
    for required, level in [(2, AutonomyLevel.GUIDED), (4, AutonomyLevel.AUTONOMOUS)]:
        scope = Scope("x", ("e",), required)
        assert from_scope(scope).required_level is level
        assert to_scope(from_scope(scope)) == scope
    assert from_scope(Scope("u", (), None)).required_level == "unknown"
    assert from_scope(Scope("u", (), 9)).required_level == "unknown"


def test_model_cannot_waive_a_known_contract() -> None:
    derived = _classify(_bytes(modify("apps/api/src/curie_api/approval_principal.py")))
    model = ScopeClassification("implementation", ("small local fix",), AutonomyLevel.GUIDED)
    combined = combine(derived, model)
    assert combined.category == "shared_contract"
    assert combined.required_level is AutonomyLevel.AUTONOMOUS
    assert "model: small local fix" in combined.evidence
    assert any(entry.startswith("derived: shared_contract: ") for entry in combined.evidence)


def test_model_unknown_dominates() -> None:
    derived = _classify(_bytes(modify("apps/api/src/a.py")))
    combined = combine(derived, ScopeClassification("unknown", ("unsure",), "unknown"))
    assert (combined.category, combined.required_level) == ("unknown", "unknown")


@pytest.mark.parametrize("category", ["architecture", "unknown"])
def test_model_architecture_with_a_level_cannot_proceed(category: str) -> None:
    derived = _classify(_bytes(modify("apps/api/src/a.py")))
    assert derived.required_level is AutonomyLevel.GUIDED
    model = ScopeClassification(category, ("needs a new seam",), AutonomyLevel.AUTONOMOUS)
    combined = combine(derived, model)
    assert (combined.category, combined.required_level) == (category, "unknown")
    assert not any(admits(level, combined) for level in AutonomyLevel)
    # admits refuses the category even when a numeric level is attached.
    assert not any(admits(level, model) for level in AutonomyLevel)


def test_model_raises_guided_to_trusted() -> None:
    derived = _classify(_bytes(modify("apps/api/src/a.py")))
    model = ScopeClassification("service_structure", ("adds a module",), AutonomyLevel.TRUSTED)
    combined = combine(derived, model)
    assert (combined.category, combined.required_level) == (
        "service_structure",
        AutonomyLevel.TRUSTED,
    )
    assert admits(AutonomyLevel.TRUSTED, combined)
    assert not admits(AutonomyLevel.GUIDED, combined)


FLOOR = {"implementation": 2, "service_structure": 3, "shared_contract": 4}


@pytest.mark.parametrize("level", list(AutonomyLevel))
@pytest.mark.parametrize("required", [*AutonomyLevel, "unknown"])
@pytest.mark.parametrize("category", [*FLOOR, "architecture", "unknown", "any"])
def test_admits_matrix(level: AutonomyLevel, required: AutonomyLevel | str, category: str) -> None:
    classification = ScopeClassification(category, (), required)  # type: ignore[arg-type]
    floor = FLOOR.get(category)
    expected = (
        floor is not None and required != "unknown" and int(level) >= max(int(required), floor)
    )
    assert admits(level, classification) is expected


# This repository's own catalog, through realistic patches


def test_repo_one_line_approval_principal_edit_is_shared_contract(
    repo_catalog: BoundaryCatalog,
) -> None:
    patch = _bytes(modify("apps/api/src/curie_api/approval_principal.py"))
    result = classify(repo_catalog, patch)
    assert (result.category, result.required_level) == (
        "shared_contract",
        AutonomyLevel.AUTONOMOUS,
    )


ROUTER_PATH = "apps/api/src/curie_api/routers/agent_access.py"
ROUTER_PATCH = f"""\
diff --git a/{ROUTER_PATH} b/{ROUTER_PATH}
index 4c1d2e3..9a8b7c6 100644
--- a/{ROUTER_PATH}
+++ b/{ROUTER_PATH}
@@ -120,3 +120,8 @@ async def list_agent_access(
     return AgentAccessList(items=items)


+@router.get("/agents/{{agent_id}}/access/summary")
+async def agent_access_summary(agent_id: uuid.UUID) -> dict[str, int]:
+    return {{"count": 0}}
+
+
"""


def test_repo_route_added_without_regenerating_openapi_is_architecture(
    repo_catalog: BoundaryCatalog,
) -> None:
    result = classify(repo_catalog, _bytes(ROUTER_PATCH))
    assert result == ScopeClassification(
        category="architecture",
        evidence=(f"architecture: public API source changed: {ROUTER_PATH}",),
        required_level="unknown",
    )


def test_repo_route_added_in_existing_router_with_openapi_is_architecture(
    repo_catalog: BoundaryCatalog,
) -> None:
    openapi = """\
diff --git a/apps/api/openapi.json b/apps/api/openapi.json
index 0f1e2d3..4c5b6a7 100644
--- a/apps/api/openapi.json
+++ b/apps/api/openapi.json
@@ -2101,6 +2101,13 @@
         }
       }
     },
+    "/agents/{agent_id}/access/summary": {
+      "get": {
+        "operationId": "agent_access_summary",
+        "summary": "Agent Access Summary"
+      }
+    },
+
     "/agents/{agent_id}/approval-routes": {
       "get": {
         "operationId": "list_approval_routes",
"""
    result = classify(repo_catalog, _bytes(ROUTER_PATCH, openapi))
    assert (result.category, result.required_level) == ("architecture", "unknown")
    assert "architecture: public API manifest changed: apps/api/openapi.json" in result.evidence


MAIN_PATH = "apps/api/src/curie_api/main.py"
MAIN_ROUTE_PATCH = f"""\
diff --git a/{MAIN_PATH} b/{MAIN_PATH}
index 4c1d2e3..9a8b7c6 100644
--- a/{MAIN_PATH}
+++ b/{MAIN_PATH}
@@ -798,4 +798,8 @@ def create_app() -> FastAPI:
             raise HTTPException(status_code=503, detail=failure)
         return {{"status": "ok"}}

+    @app.get("/version", tags=["health"])
+    async def version() -> dict[str, str]:
+        return {{"version": "dev"}}
+
     app.include_router(config.router)
"""


def test_repo_route_added_to_main_without_regenerating_openapi_is_architecture(
    repo_catalog: BoundaryCatalog,
) -> None:
    # main.py defines /health and /ready on the app itself, so a route added
    # there is a public API change even when openapi.json is not regenerated.
    assert (REPO_ROOT / MAIN_PATH).is_file()
    assert parse_patch(_bytes(MAIN_ROUTE_PATCH)) == (ChangedPath(MAIN_PATH, "modified"),)
    result = classify(repo_catalog, _bytes(MAIN_ROUTE_PATCH))
    assert result == ScopeClassification(
        category="architecture",
        evidence=(f"architecture: public API source changed: {MAIN_PATH}",),
        required_level="unknown",
    )


def _served_model_modules() -> dict[str, list[str]]:
    """Repository paths of every module defining a model a route serves or accepts."""

    import inspect
    import typing

    from curie_api.main import create_app
    from fastapi.routing import APIRoute
    from pydantic import BaseModel

    def leaves(routes: typing.Iterable[object], seen: set[int]) -> typing.Iterator[APIRoute]:
        for route in routes:
            if id(route) in seen:
                continue
            seen.add(id(route))
            if isinstance(route, APIRoute):
                yield route
                continue
            # Included routers wrap the router they include.
            for holder in (route, getattr(route, "original_router", None)):
                inner = getattr(holder, "routes", None)
                if inner:
                    yield from leaves(inner, seen)
                    break

    def models(annotation: object, found: set[type], depth: int = 0) -> None:
        if annotation is None or depth > 10:
            return
        if isinstance(annotation, type) and issubclass(annotation, BaseModel):
            if annotation not in found:
                found.add(annotation)
                for field in annotation.model_fields.values():
                    models(field.annotation, found, depth + 1)
            return
        for argument in typing.get_args(annotation):
            models(argument, found, depth + 1)

    modules: dict[str, list[str]] = {}
    for route in leaves(create_app().routes, set()):
        found: set[type] = set()
        models(route.response_model, found)
        if route.body_field is not None:
            models(route.body_field.field_info.annotation, found)
        for response in (route.responses or {}).values():
            if isinstance(response, dict):
                models(response.get("model"), found)
        for model in found:
            path = Path(inspect.getfile(model)).resolve()
            if REPO_ROOT not in path.parents or ".venv" in path.parts:
                continue  # framework models such as FastAPI's validation error
            modules.setdefault(str(path.relative_to(REPO_ROOT)), []).append(route.path)
    return modules


def test_repo_every_served_model_module_is_a_public_api_source() -> None:
    # A field added to a model a route serves changes the public API even when
    # the model lives outside schemas/ and openapi.json is not regenerated.
    modules = _served_model_modules()
    # The scan must see the real app: schemas/ alone supplies dozens of modules.
    assert len(modules) > 40, sorted(modules)
    assert "apps/api/src/curie_api/hook_source_policy_schemas.py" in modules
    uncovered = sorted(path for path in modules if not is_public_api_source(path))
    assert uncovered == [], f"model modules a route serves, not listed: {uncovered}"


HOOK_SCHEMAS_PATH = "apps/api/src/curie_api/hook_source_policy_schemas.py"
SIGNAL_CATALOG_PATH = "apps/api/src/curie_api/signal_catalog.py"


@pytest.mark.parametrize("path", [HOOK_SCHEMAS_PATH, SIGNAL_CATALOG_PATH])
def test_repo_served_model_outside_schemas_is_architecture(
    repo_catalog: BoundaryCatalog, path: str
) -> None:
    assert (REPO_ROOT / path).is_file()
    assert is_public_api_source(path)
    result = classify(repo_catalog, _bytes(modify(path)))
    assert result == ScopeClassification(
        category="architecture",
        evidence=(f"architecture: public API source changed: {path}",),
        required_level="unknown",
    )


def test_repo_non_contract_edit_is_implementation(repo_catalog: BoundaryCatalog) -> None:
    result = classify(repo_catalog, _bytes(modify("apps/api/src/curie_api/approval_wording.py")))
    assert (result.category, result.required_level) == ("implementation", AutonomyLevel.GUIDED)
