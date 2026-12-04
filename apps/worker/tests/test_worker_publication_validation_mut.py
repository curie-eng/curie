"""Mutation-targeted tests for trusted publication snapshot validation.

The existing suite covers the end-to-end refusals. These tests pin the
constants, helper branches, exact refusal messages, malformed-input errors and
subprocess call arguments that a small source mutation could otherwise flip
without any test noticing.
"""

from __future__ import annotations

import importlib
import json
import os
import subprocess
import tarfile
import tomllib
from io import BytesIO
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
import yaml
from curie_worker.runner_client import RunnerWorkspaceSnapshot
from packaging.utils import InvalidName


def _validation() -> Any:
    return importlib.import_module("curie_worker.publication_validation")


def _raises_value_error(fn: Any, *args: Any, match: str | None = None, **kwargs: Any) -> ValueError:
    with pytest.raises(ValueError, match=match) as raised:
        fn(*args, **kwargs)
    return raised.value


# ---------------------------------------------------------------------------
# Constants and refusal vocabulary
# ---------------------------------------------------------------------------


def test_constant_values_are_pinned() -> None:
    validation = _validation()

    assert validation.MAX_PATCH_BYTES == 900_000
    assert validation._SAFE_GIT_MODES == {"000000", "100644", "100755"}
    assert validation.GITHUB_WORKFLOW_REFUSAL == (
        "GitHub workflow changes cannot be published by this capability"
    )
    assert validation.GITHUB_METADATA_REFUSAL == (
        "GitHub metadata changes cannot be published by this capability"
    )
    assert validation.OPERATOR_PROTECTED_REFUSAL == (
        "operator-protected path changes cannot be published by this capability"
    )
    assert validation.DEPENDENCY_ADDITION_REFUSAL == (
        "dependency additions cannot be published by this capability"
    )
    assert validation.UNSAFE_PATH_REFUSAL == "snapshot contains an unsafe repository path"
    assert validation._REFUSAL_PRIORITY == (
        validation.GITHUB_WORKFLOW_REFUSAL,
        validation.GITHUB_METADATA_REFUSAL,
        validation.OPERATOR_PROTECTED_REFUSAL,
        validation.DEPENDENCY_ADDITION_REFUSAL,
        validation.UNSAFE_PATH_REFUSAL,
    )
    assert validation._DEPENDENCY_MANIFESTS == {
        "pyproject.toml",
        "Cargo.toml",
        "package.json",
    }
    assert validation._DEPENDENCY_FILES == {
        "pyproject.toml",
        "Cargo.toml",
        "package.json",
        "uv.lock",
        "Cargo.lock",
        "pnpm-lock.yaml",
        "package-lock.json",
    }
    assert validation._JS_DEPENDENCY_SECTIONS == (
        "dependencies",
        "devDependencies",
        "optionalDependencies",
        "peerDependencies",
    )
    assert validation._CARGO_DEPENDENCY_SECTIONS == (
        "dependencies",
        "dev-dependencies",
        "build-dependencies",
    )
    assert validation._LOCAL_SPECIFIERS == ("link:", "file:", "workspace:")


def test_refusal_type_is_a_workspace_preparation_error() -> None:
    validation = _validation()
    from curie_worker.workspace import WorkspacePreparationError

    assert issubclass(validation.PublicationValidationRefused, WorkspacePreparationError)
    raised = validation.PublicationValidationRefused("publication-validation", "why")
    assert raised.stage == "publication-validation"
    assert str(raised) == "workspace publication-validation failed: why"


# ---------------------------------------------------------------------------
# Malformed dependency container helpers
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("fn_name", "value", "message"),
    [
        ("_dependency_table", [], "dependency table is malformed"),
        ("_dependency_table", {1: "x"}, "dependency table is malformed"),
        ("_dependency_list", {}, "dependency list is malformed"),
        ("_dependency_list", "x", "dependency list is malformed"),
        ("_dependency_string", "", "dependency string is malformed"),
        ("_dependency_string", 5, "dependency string is malformed"),
    ],
)
def test_dependency_container_helpers_reject_malformed_values(
    fn_name: str, value: object, message: str
) -> None:
    validation = _validation()
    assert str(_raises_value_error(getattr(validation, fn_name), value)) == message


def test_dependency_helpers_accept_valid_values_including_whitespace() -> None:
    validation = _validation()
    table = {"a": 1}
    assert validation._dependency_table(table) is table
    items = ["a"]
    assert validation._dependency_list(items) is items
    assert validation._dependency_string(" ") == " "


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        ("link:../x", True),
        ("file:../x", True),
        ("workspace:*", True),
        ("./x", True),
        ("../x", True),
        ("/abs/x", True),
        (".", True),
        ("..", True),
        ("1.0.0", False),
        ("github:acme/repo", False),
        ("https://example.test/x", False),
    ],
)
def test_local_dependency_specifier_prefixes(value: str, expected: bool) -> None:
    validation = _validation()
    assert validation._local_dependency_specifier(value) is expected


# ---------------------------------------------------------------------------
# Python source resolution
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        ({"path": "../local"}, True),
        ({"directory": "../local"}, True),
        ({"editable": "yes"}, True),
        ({"virtual": True}, True),
        ({"workspace": True}, True),
        ({"workspace": "member"}, True),
        ({"git": "https://example.test/x"}, False),
        ({"registry": "https://pypi.org/simple"}, False),
        ({"url": "https://example.test/x"}, False),
        ({"index": "https://index.test"}, False),
        ({"path": "x", "git": "https://example.test/x"}, False),
        ([{"path": "a"}, {"directory": "b"}], True),
        ([{"path": "a"}, {"url": "https://example.test/x"}], False),
    ],
)
def test_python_source_is_local_decisions(value: object, expected: bool) -> None:
    validation = _validation()
    assert validation._python_source_is_local(value) is expected


@pytest.mark.parametrize(
    ("value", "message"),
    [
        ([], "dependency source is malformed"),
        ({}, "dependency source is malformed"),
        ({"version": "1"}, "dependency source is malformed"),
        ({"editable": True}, "dependency source is malformed"),
        ({"virtual": 1}, "dependency source is malformed"),
        ({"workspace": 3}, "dependency source is malformed"),
        ({"path": 5}, "dependency string is malformed"),
        ({"url": 5}, "dependency string is malformed"),
        ("x", "dependency table is malformed"),
        (5, "dependency table is malformed"),
        (["x"], "dependency table is malformed"),
    ],
)
def test_python_source_is_local_malformed_inputs(value: object, message: str) -> None:
    validation = _validation()
    assert str(_raises_value_error(validation._python_source_is_local, value)) == message


# ---------------------------------------------------------------------------
# Python manifest names
# ---------------------------------------------------------------------------


def test_python_manifest_collects_every_requirement_source() -> None:
    validation = _validation()
    names = validation._python_manifest_names(
        {
            "project": {
                "dependencies": ["a>=1"],
                "optional-dependencies": {"extra": ["b"]},
            },
            "dependency-groups": {"test": ["c", {"include-group": "other"}]},
            "tool": {"uv": {"dev-dependencies": ["d"]}},
            "build-system": {"requires": ["e"]},
        }
    )
    assert names == {"a", "b", "c", "d", "e"}


def test_python_manifest_skips_locally_resolved_sources() -> None:
    validation = _validation()
    assert validation._python_manifest_names(
        {
            "project": {"dependencies": ["a", "b"]},
            "tool": {"uv": {"sources": {"a": {"path": "../a"}, "b": {"git": "https://x"}}}},
        }
    ) == {"b"}


def test_python_manifest_skips_local_url_but_keeps_remote_url() -> None:
    validation = _validation()
    names = validation._python_manifest_names(
        {
            "project": {
                "dependencies": [
                    "local @ file:///tmp/local",
                    "remote @ https://example.test/remote.whl",
                ]
            }
        }
    )
    assert names == {"remote"}


def test_python_manifest_canonicalizes_names() -> None:
    validation = _validation()
    assert validation._python_manifest_names({"project": {"dependencies": ["Acme_Base>=1"]}}) == {
        "acme-base"
    }


@pytest.mark.parametrize(
    "document",
    [
        {"project": []},
        {"tool": []},
        {"project": {"optional-dependencies": []}},
        {"project": {"optional-dependencies": {"x": "y"}}},
        {"build-system": []},
        {"tool": {"uv": {"sources": []}}},
    ],
)
def test_python_manifest_malformed_tables(document: dict[str, object]) -> None:
    validation = _validation()
    _raises_value_error(validation._python_manifest_names, document)


@pytest.mark.parametrize(
    "group",
    [
        [{"include-group": "x", "extra": 1}],
        [{"include-group": 5}],
    ],
)
def test_python_manifest_include_group_validation(group: list[object]) -> None:
    validation = _validation()
    message = (
        "dependency group is malformed"
        if len(group[0]) > 1  # type: ignore[arg-type]
        else "dependency string is malformed"
    )
    assert (
        str(
            _raises_value_error(
                validation._python_manifest_names, {"dependency-groups": {"g": group}}
            )
        )
        == message
    )


def test_python_manifest_uses_canonical_name_validation_for_sources() -> None:
    validation = _validation()
    with pytest.raises(InvalidName):
        validation._python_manifest_names(
            {"tool": {"uv": {"sources": {"Bad Name": {"path": "x"}}}}}
        )


# ---------------------------------------------------------------------------
# Cargo names
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("value", "valid"),
    [
        ("a", True),
        ("1a", True),
        ("A-1_2", True),
        ("_a", False),
        ("-a", False),
        ("a.b", False),
    ],
)
def test_cargo_name_pattern(value: str, valid: bool) -> None:
    validation = _validation()
    if valid:
        assert validation._cargo_name(value) == value
    else:
        assert str(_raises_value_error(validation._cargo_name, value)) == (
            "dependency name is malformed"
        )


def test_cargo_name_rejects_empty_string_as_malformed_string() -> None:
    validation = _validation()
    assert str(_raises_value_error(validation._cargo_name, "")) == (
        "dependency string is malformed"
    )


def test_cargo_manifest_collects_every_table_and_section() -> None:
    validation = _validation()
    names = validation._cargo_manifest_names(
        {
            "dependencies": {"runtime": "1"},
            "dev-dependencies": {"dev": "1"},
            "build-dependencies": {"build": "1"},
            "workspace": {"dependencies": {"workspace-dep": {"version": "1"}}},
            "target": {
                "cfg(unix)": {
                    "dependencies": {"target-dep": {"git": "https://x"}},
                    "build-dependencies": {"target-build": {"registry": "r"}},
                }
            },
        }
    )
    assert names == {
        "runtime",
        "dev",
        "build",
        "workspace-dep",
        "target-dep",
        "target-build",
    }


def test_cargo_manifest_uses_package_rename_for_identity() -> None:
    validation = _validation()
    assert validation._cargo_manifest_names(
        {"dependencies": {"alias": {"package": "Real-Name", "version": "1"}}}
    ) == {"Real-Name"}


@pytest.mark.parametrize(
    "dependency",
    [
        {"path": "../local"},
        {"workspace": True},
        {"path": "../local", "version": "1"},
    ],
)
def test_cargo_manifest_skips_local_only_dependencies(dependency: dict[str, object]) -> None:
    validation = _validation()
    assert validation._cargo_manifest_names({"dependencies": {"a": dependency}}) == (
        {"a"} if "version" in dependency else set()
    )


@pytest.mark.parametrize(
    ("dependency", "message"),
    [
        ({"editable": True}, "dependency source is malformed"),
        ({"workspace": "yes"}, "dependency source is malformed"),
        ({"path": 5}, "dependency string is malformed"),
        ({"version": 5}, "dependency string is malformed"),
        ({"package": 5, "version": "1"}, "dependency string is malformed"),
        (5, "dependency table is malformed"),
        (["x"], "dependency table is malformed"),
        ("", "dependency string is malformed"),
    ],
)
def test_cargo_manifest_malformed_dependency(dependency: object, message: str) -> None:
    validation = _validation()
    assert (
        str(
            _raises_value_error(
                validation._cargo_manifest_names, {"dependencies": {"a": dependency}}
            )
        )
        == message
    )


@pytest.mark.parametrize("document", [{"workspace": []}, {"target": []}])
def test_cargo_manifest_malformed_root_tables(document: dict[str, object]) -> None:
    validation = _validation()
    _raises_value_error(validation._cargo_manifest_names, document)


# ---------------------------------------------------------------------------
# JavaScript names and manifests
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        ("@scope/pkg", "@scope/pkg"),
        ("@Scope/Pkg", "@scope/pkg"),
        ("Plain", "plain"),
        ("1ok", "1ok"),
        ("_under", "_under"),
        ("a.b-c_d", "a.b-c_d"),
    ],
)
def test_js_name_normalizes_valid_names(value: str, expected: str) -> None:
    validation = _validation()
    assert validation._js_name(value) == expected


@pytest.mark.parametrize("value", ["bad name", "@scope", ".lead", "pkg!"])
def test_js_name_rejects_invalid_names(value: str) -> None:
    validation = _validation()
    assert str(_raises_value_error(validation._js_name, value)) == ("dependency name is malformed")


def test_js_name_rejects_empty_string_as_malformed_string() -> None:
    validation = _validation()
    assert str(_raises_value_error(validation._js_name, "")) == ("dependency string is malformed")


def test_js_manifest_covers_all_sections_and_skips_local() -> None:
    validation = _validation()
    names = validation._js_manifest_names(
        {
            "dependencies": {"a": "1.0.0", "local-link": "link:../x"},
            "devDependencies": {"b": "file:../b"},
            "optionalDependencies": {"c": "workspace:*"},
            "peerDependencies": {"d": "../d", "e": "1.0.0"},
        }
    )
    assert names == {"a", "e"}


@pytest.mark.parametrize(
    ("section_value", "message"),
    [
        ({}, None),
        ({"a": 5}, "dependency string is malformed"),
        ({"a": ""}, "dependency string is malformed"),
        ([], "dependency table is malformed"),
    ],
)
def test_js_manifest_malformed_sections(section_value: object, message: str | None) -> None:
    validation = _validation()
    if message is None:
        assert validation._js_manifest_names({"dependencies": section_value}) == set()
    else:
        assert (
            str(_raises_value_error(validation._js_manifest_names, {"dependencies": section_value}))
            == message
        )


# ---------------------------------------------------------------------------
# TOML lockfiles
# ---------------------------------------------------------------------------


def test_toml_lock_python_canonicalizes_and_cargo_stays_exact() -> None:
    validation = _validation()
    document = {"package": [{"name": "Acme_Base", "source": {"registry": "r"}}]}
    assert validation._toml_lock_names(document, python=True) == {"acme-base"}
    cargo_document = {"package": [{"name": "Acme_Base", "source": "git+https://x"}]}
    assert validation._toml_lock_names(cargo_document, python=False) == {"Acme_Base"}


@pytest.mark.parametrize(
    ("document", "python", "expected"),
    [
        ({"package": [{"name": "a"}]}, True, set()),
        ({"package": [{"name": "a", "source": {"path": "../a"}}]}, True, set()),
        ({"package": [{"name": "a", "source": {"virtual": True}}]}, True, set()),
        ({"package": [{"name": "a", "source": "path+x"}]}, False, {"a"}),
        ({"package": [{"name": "a", "source": "./x"}]}, False, set()),
        ({"package": [{"name": "a", "source": "link:x"}]}, False, set()),
        ({"package": [{"name": "a", "source": "workspace:*"}]}, False, set()),
        ({"package": [{"name": "a", "source": "git+https://x"}]}, False, {"a"}),
    ],
)
def test_toml_lock_local_and_sourceless_entries(
    document: dict[str, object], python: bool, expected: set[str]
) -> None:
    validation = _validation()
    assert validation._toml_lock_names(document, python=python) == expected


@pytest.mark.parametrize(
    ("document", "python", "message"),
    [
        ({"package": {}}, True, "dependency list is malformed"),
        ({"package": [5]}, True, "dependency table is malformed"),
        ({"package": [{"name": 5, "source": "x"}]}, False, "dependency string is malformed"),
        ({"package": [{"name": "a", "source": 5}]}, False, "dependency string is malformed"),
        ({"package": [{"name": "a", "source": "x"}]}, True, "dependency table is malformed"),
    ],
)
def test_toml_lock_malformed_inputs(
    document: dict[str, object], python: bool, message: str
) -> None:
    validation = _validation()
    assert str(_raises_value_error(validation._toml_lock_names, document, python=python)) == message


# ---------------------------------------------------------------------------
# npm lockfiles
# ---------------------------------------------------------------------------


def test_npm_lock_collects_installed_entries_by_suffix() -> None:
    validation = _validation()
    names = validation._npm_lock_names(
        {
            "packages": {
                "": {"name": "root"},
                "packages/local": {"name": "local-workspace"},
                "node_modules/a": {"resolved": "https://r"},
                "node_modules/@s/b": {"resolved": "https://r"},
                "node_modules/x/node_modules/c": {"resolved": "https://r"},
                "node_modules/alias": {"name": "Real.Pkg", "resolved": "https://r"},
            }
        }
    )
    assert names == {"a", "@s/b", "c", "alias", "real.pkg"}


@pytest.mark.parametrize(
    "package",
    [
        {"resolved": "link:../x"},
        {"resolved": "file:../x"},
        {"resolved": "./x"},
        {"resolved": "../x"},
        {"resolved": "/x"},
        {"resolved": "."},
        {"link": True, "resolved": "https://r"},
    ],
)
def test_npm_lock_skips_local_and_linked_entries(package: dict[str, object]) -> None:
    validation = _validation()
    assert validation._npm_lock_names({"packages": {"node_modules/a": package}}) == set()


def test_npm_lock_entry_without_resolved_is_remote() -> None:
    validation = _validation()
    assert validation._npm_lock_names({"packages": {"node_modules/a": {}}}) == {"a"}


@pytest.mark.parametrize(
    ("package", "message"),
    [
        ({"link": "yes"}, "dependency source is malformed"),
        ({"name": "bad name"}, "dependency name is malformed"),
        ({"resolved": 5}, "dependency string is malformed"),
        (5, "dependency table is malformed"),
    ],
)
def test_npm_lock_malformed_entries(package: object, message: str) -> None:
    validation = _validation()
    assert (
        str(
            _raises_value_error(
                validation._npm_lock_names, {"packages": {"node_modules/a": package}}
            )
        )
        == message
    )


def test_npm_lock_rejects_malformed_packages_table() -> None:
    validation = _validation()
    _raises_value_error(validation._npm_lock_names, {"packages": []})


# ---------------------------------------------------------------------------
# pnpm lockfiles
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("key", "expected"),
    [
        ("a@1.0.0", {"a"}),
        ("/a@1.0.0", {"a"}),
        ("a/1.0.0", {"a"}),
        ("@s/a@1.0.0", {"@s/a"}),
        ("@s/a/1.0.0", {"@s/a"}),
        ("a@^1", {"a"}),
        ("a@workspace:*", set()),
        ("a@link:../x", set()),
        ("a@file:../x", set()),
    ],
)
def test_pnpm_lock_package_key_identities(key: str, expected: set[str]) -> None:
    validation = _validation()
    assert validation._pnpm_lock_names({"packages": {key: {}}}) == expected


def test_pnpm_lock_lowercases_metadata_names_and_adds_both() -> None:
    validation = _validation()
    assert validation._pnpm_lock_names({"packages": {"alias@1.0.0": {"name": "MixedCase"}}}) == {
        "alias",
        "mixedcase",
    }


@pytest.mark.parametrize(
    "resolution",
    [
        {"directory": "../x"},
        {"type": "directory"},
        {"tarball": "file:../x"},
        {"tarball": "../x"},
        {"tarball": "./x"},
    ],
)
def test_pnpm_lock_skips_local_resolutions(resolution: dict[str, object]) -> None:
    validation = _validation()
    assert (
        validation._pnpm_lock_names({"packages": {"a@1.0.0": {"resolution": resolution}}}) == set()
    )


@pytest.mark.parametrize(
    "resolution",
    [
        {"type": "git"},
        {"repo": "https://example.test/x"},
        {"tarball": "https://registry.test/a"},
    ],
)
def test_pnpm_lock_treats_remote_resolutions_as_packages(resolution: dict[str, object]) -> None:
    validation = _validation()
    assert validation._pnpm_lock_names({"packages": {"a@1.0.0": {"resolution": resolution}}}) == {
        "a"
    }


def test_pnpm_lock_git_locator_needs_explicit_name() -> None:
    validation = _validation()
    assert (
        str(_raises_value_error(validation._pnpm_lock_names, {"packages": {"host/repo": {}}}))
        == "dependency entry is malformed"
    )
    assert validation._pnpm_lock_names({"packages": {"host/repo": {"name": "pkg"}}}) == {"pkg"}


@pytest.mark.parametrize(
    ("document", "message"),
    [
        ({"packages": []}, "dependency table is malformed"),
        ({"packages": {"a@1": 5}}, "dependency table is malformed"),
        ({"packages": {"a@1": {"resolution": 5}}}, "dependency table is malformed"),
        ({"packages": {"a@1": {"resolution": {"tarball": 5}}}}, "dependency string is malformed"),
        ({"packages": {"a@1": {"resolution": {"type": 5}}}}, "dependency string is malformed"),
        ({"packages": {"@scope": {}}}, "dependency entry is malformed"),
    ],
)
def test_pnpm_lock_malformed_inputs(document: dict[str, object], message: str) -> None:
    validation = _validation()
    assert str(_raises_value_error(validation._pnpm_lock_names, document)) == message


# ---------------------------------------------------------------------------
# Dispatcher
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("basename", "contents", "expected"),
    [
        ("package.json", b'{"dependencies":{"a":"1"}}', {"a"}),
        (
            "package-lock.json",
            b'{"packages":{"node_modules/a":{"resolved":"https://r"}}}',
            {"a"},
        ),
        ("pnpm-lock.yaml", b"packages:\n  a@1.0.0: {}\n", {"a"}),
        ("pyproject.toml", b'[project]\ndependencies = ["a"]\n', {"a"}),
        ("Cargo.toml", b'[dependencies]\na = "1"\n', {"a"}),
        ("uv.lock", b'[[package]]\nname = "a"\nsource = { registry = "r" }\n', {"a"}),
        ("Cargo.lock", b'[[package]]\nname = "A_B"\nsource = "git+https://x"\n', {"A_B"}),
        ("other.toml", b'[[package]]\nname = "A_B"\nsource = "git+https://x"\n', {"A_B"}),
    ],
)
def test_dependency_names_dispatch_by_basename(
    basename: str, contents: bytes, expected: set[str]
) -> None:
    validation = _validation()
    assert validation._dependency_names(basename, contents) == expected


@pytest.mark.parametrize(
    ("basename", "contents", "error"),
    [
        ("package.json", b"{", json.JSONDecodeError),
        ("Cargo.toml", b"[", tomllib.TOMLDecodeError),
        ("Cargo.toml", b"\xff", UnicodeDecodeError),
        ("pnpm-lock.yaml", b"packages: [", yaml.YAMLError),
    ],
)
def test_dependency_names_parse_errors(basename: str, contents: bytes, error: type) -> None:
    validation = _validation()
    with pytest.raises(error):
        validation._dependency_names(basename, contents)


# ---------------------------------------------------------------------------
# Dependency addition validation (direct)
# ---------------------------------------------------------------------------


def test_dependency_additions_skip_deletions_and_unrelated_files(tmp_path: Path) -> None:
    validation = _validation()
    validation._validate_dependency_additions(
        tmp_path,
        "HEAD",
        {"Cargo.toml": ("100644", "000000"), "README.md": ("100644", "100644")},
        {},
        30,
    )


def test_dependency_additions_refuse_non_regular_candidate(tmp_path: Path) -> None:
    validation = _validation()
    (tmp_path / "Cargo.toml").mkdir()
    with pytest.raises(validation.PublicationValidationRefused) as raised:
        validation._validate_dependency_additions(
            tmp_path, "HEAD", {"Cargo.toml": ("000000", "100644")}, {}, 30
        )
    assert str(raised.value).endswith(
        "dependency additions cannot be published by this capability: Cargo.toml"
    )


def test_dependency_additions_refuse_parse_failure_with_fixed_reason(tmp_path: Path) -> None:
    validation = _validation()
    (tmp_path / "Cargo.toml").write_text("[dependencies\n")
    with pytest.raises(validation.PublicationValidationRefused) as raised:
        validation._validate_dependency_additions(
            tmp_path, "HEAD", {"Cargo.toml": ("000000", "100644")}, {}, 30
        )
    assert str(raised.value) == (
        "workspace publication-validation failed: "
        "dependency additions cannot be published by this capability: Cargo.toml"
    )
    assert isinstance(raised.value.__cause__, tomllib.TOMLDecodeError)


def test_dependency_additions_new_file_without_names_publishes(
    tmp_path: Path, monkeypatch: Any
) -> None:
    validation = _validation()
    (tmp_path / "Cargo.toml").write_text('[dependencies]\nlocal = { path = "../local" }\n')
    recorded: list[list[str]] = []
    original = subprocess.run

    def fake(args: list[str], **kwargs: Any) -> Any:
        recorded.append(list(args))
        return original(args, **kwargs)

    monkeypatch.setattr(validation.subprocess, "run", fake)
    validation._validate_dependency_additions(
        tmp_path, "HEAD", {"Cargo.toml": ("000000", "100644")}, {}, 30
    )
    assert recorded == [], "a new file has no base contents to read"


def test_dependency_additions_existing_file_removal_publishes(
    tmp_path: Path, monkeypatch: Any
) -> None:
    validation = _validation()
    (tmp_path / "Cargo.toml").write_text('[dependencies]\nkeep = "1"\n')

    class Result:
        stdout = b'[dependencies]\nkeep = "1"\nremoved = "1"\n'

    monkeypatch.setattr(validation.subprocess, "run", lambda *a, **k: Result())
    validation._validate_dependency_additions(
        tmp_path, "TREE123", {"Cargo.toml": ("100644", "100644")}, {"HOME": "/h"}, 11
    )


def test_dependency_additions_git_show_arguments(tmp_path: Path, monkeypatch: Any) -> None:
    validation = _validation()
    (tmp_path / "Cargo.toml").write_text('[dependencies]\nkeep = "1"\n')
    real = subprocess.run
    recorded: list[tuple[list[str], dict[str, Any]]] = []

    class Result:
        stdout = b'[dependencies]\nkeep = "1"\nold = "1"\n'

    def fake(args: list[str], **kwargs: Any) -> Any:
        recorded.append((list(args), dict(kwargs)))
        return Result()

    monkeypatch.setattr(validation.subprocess, "run", fake)
    validation._validate_dependency_additions(
        tmp_path, "TREE123", {"Cargo.toml": ("100644", "100644")}, {"HOME": "/h"}, 11
    )
    monkeypatch.setattr(validation.subprocess, "run", real)

    assert len(recorded) == 1
    args, kwargs = recorded[0]
    assert args == ["git", "show", "TREE123:Cargo.toml"]
    assert kwargs["cwd"] == tmp_path
    assert kwargs["env"] == {"HOME": "/h"}
    assert kwargs["stdin"] is subprocess.DEVNULL
    assert kwargs["capture_output"] is True
    assert kwargs["timeout"] == 11
    assert kwargs["check"] is True


@pytest.mark.parametrize(
    "error",
    [
        RecursionError("too deep"),
        subprocess.CalledProcessError(1, ["git", "show"]),
        yaml.YAMLError("bad yaml"),
        OSError("unreadable"),
    ],
)
def test_dependency_additions_wrap_parser_and_subprocess_failures(
    tmp_path: Path, monkeypatch: Any, error: Exception
) -> None:
    validation = _validation()
    (tmp_path / "Cargo.toml").write_text('[dependencies]\nkeep = "1"\n')

    def fake(_name: str, _contents: bytes) -> set[str]:
        raise error

    monkeypatch.setattr(validation, "_dependency_names", fake)
    with pytest.raises(validation.PublicationValidationRefused) as raised:
        validation._validate_dependency_additions(
            tmp_path, "HEAD", {"Cargo.toml": ("000000", "100644")}, {}, 30
        )
    assert str(raised.value) == (
        "workspace publication-validation failed: "
        "dependency additions cannot be published by this capability: Cargo.toml"
    )
    assert raised.value.__cause__ is error


@pytest.mark.parametrize("order", ["manifest-first", "lockfile-first"])
def test_dependency_additions_report_manifest_before_lockfile(tmp_path: Path, order: str) -> None:
    validation = _validation()
    (tmp_path / "aa").mkdir()
    (tmp_path / "zz").mkdir()
    (tmp_path / "aa" / "Cargo.toml").write_text('[dependencies]\nmanifest-new = "1"\n')
    (tmp_path / "zz" / "Cargo.lock").write_text(
        '[[package]]\nname = "lock-new"\nsource = "git+https://x"\n'
    )
    file_modes = {
        "aa/Cargo.toml": ("000000", "100644"),
        "zz/Cargo.lock": ("000000", "100644"),
    }
    if order == "lockfile-first":
        file_modes = {
            "zz/Cargo.lock": ("000000", "100644"),
            "aa/Cargo.toml": ("000000", "100644"),
        }
    with pytest.raises(validation.PublicationValidationRefused) as raised:
        validation._validate_dependency_additions(tmp_path, "HEAD", file_modes, {}, 30)
    assert str(raised.value).endswith(": aa/Cargo.toml")


# ---------------------------------------------------------------------------
# Protected paths
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("paths", "expected"),
    [
        (("a/b",), ("a/b",)),
        (("a/./b//c",), ("a/b/c",)),
        (("build/",), ("build",)),
        ((".hidden",), (".hidden",)),
        (("a", "b"), ("a", "b")),
    ],
)
def test_normalize_protected_paths(paths: tuple[str, ...], expected: tuple[str, ...]) -> None:
    validation = _validation()
    assert validation.normalize_protected_publication_paths(paths) == expected


@pytest.mark.parametrize("path", ["", "/x", "a\\b", "a/../b", "a/..", "//x"])
def test_normalize_protected_paths_rejects_unsafe_entries(path: str) -> None:
    validation = _validation()
    assert (
        str(_raises_value_error(validation.normalize_protected_publication_paths, (path,)))
        == "protected publication paths must be repository-relative paths"
    )


@pytest.mark.parametrize(
    ("path", "protected", "expected_name"),
    [
        ("src/main.py", (), None),
        ("", (), "UNSAFE_PATH_REFUSAL"),
        ("/abs", (), "UNSAFE_PATH_REFUSAL"),
        ("a\\b", (), "UNSAFE_PATH_REFUSAL"),
        ("a/../b", (), "UNSAFE_PATH_REFUSAL"),
        ("./a", (), None),
        (".git/config", (), "UNSAFE_PATH_REFUSAL"),
        (".GIT/config", (), "UNSAFE_PATH_REFUSAL"),
        (".github", (), "GITHUB_METADATA_REFUSAL"),
        (".github/CODEOWNERS", (), "GITHUB_METADATA_REFUSAL"),
        (".github/workflows/ci.yml", (), "GITHUB_WORKFLOW_REFUSAL"),
        (".GITHUB/WORKFLOWS/ci.yml", (), "GITHUB_WORKFLOW_REFUSAL"),
        (".github/workflowsX/a", (), "GITHUB_METADATA_REFUSAL"),
        ("scripts/release.sh", ("scripts/release.sh",), "OPERATOR_PROTECTED_REFUSAL"),
        ("Scripts/Release.sh", ("scripts/release.sh",), "OPERATOR_PROTECTED_REFUSAL"),
        ("scripts/x", ("scripts",), "OPERATOR_PROTECTED_REFUSAL"),
        ("scriptsx/x", ("scripts",), None),
        ("x/scripts/y", ("scripts",), None),
        ("scripts/release.sh.bak", ("scripts/release.sh",), None),
        ("build/x", ("BUILD",), "OPERATOR_PROTECTED_REFUSAL"),
    ],
)
def test_publication_path_refusal_matrix(
    path: str, protected: tuple[str, ...], expected_name: str | None
) -> None:
    validation = _validation()
    result = validation.publication_path_refusal(path, protected)
    if expected_name is None:
        assert result is None
    else:
        assert result == getattr(validation, expected_name)


def test_safe_changed_path_mirrors_refusal() -> None:
    validation = _validation()
    assert validation._safe_changed_path("src/main.py", ()) is True
    assert validation._safe_changed_path(".git/config", ()) is False


@pytest.mark.parametrize(
    ("paths", "protected", "expected_name"),
    [
        ((), (), None),
        ((".github/workflows/a",), (), "GITHUB_WORKFLOW_REFUSAL"),
        (("a/../b",), (), "UNSAFE_PATH_REFUSAL"),
        (("a/../b", ".github/workflows/a"), (), "GITHUB_WORKFLOW_REFUSAL"),
        ((".github/CODEOWNERS", ".github/workflows/a"), (), "GITHUB_WORKFLOW_REFUSAL"),
        ((".github/CODEOWNERS", "scripts/x"), ("scripts",), "GITHUB_METADATA_REFUSAL"),
        (("scripts/x", "a/../b"), ("scripts",), "OPERATOR_PROTECTED_REFUSAL"),
    ],
)
def test_validate_changed_paths_honors_refusal_priority(
    paths: tuple[str, ...], protected: tuple[str, ...], expected_name: str | None
) -> None:
    validation = _validation()
    if expected_name is None:
        validation._validate_changed_paths(paths, protected)
        return
    with pytest.raises(validation.PublicationValidationRefused) as raised:
        validation._validate_changed_paths(paths, protected)
    assert str(raised.value) == (
        "workspace publication-validation failed: " + getattr(validation, expected_name)
    )


# ---------------------------------------------------------------------------
# Publication git environment
# ---------------------------------------------------------------------------


def test_publication_git_environment_values_and_scrubbing(monkeypatch: Any, tmp_path: Path) -> None:
    validation = _validation()
    monkeypatch.setenv("GIT_DIR", "/somewhere")
    monkeypatch.setenv("GIT_WORK_TREE", "/elsewhere")
    monkeypatch.setenv("GIT_INDEX_FILE", "/index")
    monkeypatch.setenv("GIT_CONFIG_COUNT", "1")
    monkeypatch.setenv("GIT_CONFIG_KEY_0", "http.extraHeader")
    monkeypatch.setenv("GIT_CONFIG_VALUE_0", "Authorization: secret")

    env = validation.publication_git_environment(tmp_path)

    for key in ("GIT_DIR", "GIT_WORK_TREE", "GIT_INDEX_FILE"):
        assert key not in env
    for key in ("GIT_CONFIG_COUNT", "GIT_CONFIG_KEY_0", "GIT_CONFIG_VALUE_0"):
        assert key not in env
    assert env["HOME"] == str(tmp_path)
    assert env["GIT_CONFIG_GLOBAL"] == os.devnull
    assert env["GIT_CONFIG_SYSTEM"] == os.devnull
    assert env["GIT_TERMINAL_PROMPT"] == "0"
    assert "PATH" in env


# ---------------------------------------------------------------------------
# validate_snapshot_against_base: early refusals
# ---------------------------------------------------------------------------


def _coordinator_for(prepared: Any) -> SimpleNamespace:
    return SimpleNamespace(current=lambda _thread: prepared)


def _prepared(repo: str = "acme-corp/acme-bot", sha: str = "a" * 40) -> SimpleNamespace:
    return SimpleNamespace(repo_full_name=repo, base_sha=sha)


def _snapshot(paths: tuple[str, ...], patch: bytes) -> RunnerWorkspaceSnapshot:
    return RunnerWorkspaceSnapshot(
        repo_full_name="acme-corp/acme-bot",
        base_sha="a" * 40,
        patch=patch,
        changed_paths=paths,
        contains_workflow_files=False,
        publication_title="Update source",
        publication_body="Approved platform publication.",
    )


def _assert_refusal(raised: Any, detail: str) -> None:
    validation = _validation()
    assert isinstance(raised.value, validation.PublicationValidationRefused)
    assert raised.value.stage == "publication-validation"
    assert str(raised.value) == f"workspace publication-validation failed: {detail}"


def test_missing_retained_base_is_a_fault_not_a_refusal() -> None:
    validation = _validation()
    coordinator = _coordinator_for(None)
    with pytest.raises(validation.WorkspacePreparationError) as raised:
        validation.validate_snapshot_against_base(
            coordinator,
            thread_key="t",
            snapshot=_snapshot((), b""),
            protected_paths=(),
            allow_dependency_additions=False,
        )
    assert not isinstance(raised.value, validation.PublicationValidationRefused)
    assert str(raised.value) == (
        "workspace publication-validation failed: thread has no retained sanitized base"
    )


def test_repository_match_is_case_insensitive() -> None:
    validation = _validation()
    validation.validate_snapshot_against_base(
        _coordinator_for(_prepared(repo="ACME-CORP/ACME-BOT")),
        thread_key="t",
        snapshot=_snapshot((), b""),
        protected_paths=(),
        allow_dependency_additions=False,
    )


def test_repository_mismatch_message() -> None:
    validation = _validation()
    with pytest.raises(validation.PublicationValidationRefused) as raised:
        validation.validate_snapshot_against_base(
            _coordinator_for(_prepared(repo="other/repo")),
            thread_key="t",
            snapshot=_snapshot((), b""),
            protected_paths=(),
            allow_dependency_additions=False,
        )
    _assert_refusal(raised, "snapshot repository does not match sanitized base")


def test_base_mismatch_truncates_both_commits() -> None:
    validation = _validation()
    snapshot = RunnerWorkspaceSnapshot(
        repo_full_name="acme-corp/acme-bot",
        base_sha="0123456789abcdef" * 2 + "aaaa",
        patch=b"",
        changed_paths=(),
        contains_workflow_files=False,
        publication_title="t",
        publication_body="b",
    )
    with pytest.raises(validation.PublicationValidationRefused) as raised:
        validation.validate_snapshot_against_base(
            _coordinator_for(_prepared(sha="fedcba9876543210" * 2 + "bbbb")),
            thread_key="t",
            snapshot=snapshot,
            protected_paths=(),
            allow_dependency_additions=False,
        )
    assert str(raised.value).endswith(
        "snapshot commit 0123456789ab does not match sanitized base fedcba987654"
    )


def test_patch_size_boundary() -> None:
    validation = _validation()
    coordinator = _coordinator_for(_prepared())
    with pytest.raises(validation.PublicationValidationRefused) as raised:
        validation.validate_snapshot_against_base(
            coordinator,
            thread_key="t",
            snapshot=_snapshot(("x",), b"abcd"),
            max_patch_bytes=3,
            protected_paths=(),
            allow_dependency_additions=False,
        )
    _assert_refusal(raised, "patch exceeds 3 raw bytes")

    with pytest.raises(validation.PublicationValidationRefused) as raised_at_limit:
        validation.validate_snapshot_against_base(
            coordinator,
            thread_key="t",
            snapshot=_snapshot(("scripts/x",), b"abc"),
            max_patch_bytes=3,
            protected_paths=("scripts",),
            allow_dependency_additions=False,
        )
    _assert_refusal(
        raised_at_limit,
        "operator-protected path changes cannot be published by this capability",
    )


def test_empty_paths_with_patch_is_refused() -> None:
    validation = _validation()
    with pytest.raises(validation.PublicationValidationRefused) as raised:
        validation.validate_snapshot_against_base(
            _coordinator_for(_prepared()),
            thread_key="t",
            snapshot=_snapshot((), b"diff"),
            protected_paths=(),
            allow_dependency_additions=False,
        )
    _assert_refusal(raised, "snapshot patch has no declared changed paths")


def test_paths_without_patch_is_refused() -> None:
    validation = _validation()
    with pytest.raises(validation.PublicationValidationRefused) as raised:
        validation.validate_snapshot_against_base(
            _coordinator_for(_prepared()),
            thread_key="t",
            snapshot=_snapshot(("README.md",), b""),
            protected_paths=(),
            allow_dependency_additions=False,
        )
    _assert_refusal(raised, "snapshot changed paths have no patch")


def test_empty_snapshot_returns_without_creating_scratch(tmp_path: Path) -> None:
    validation = _validation()
    validation.validate_snapshot_against_base(
        _coordinator_for(_prepared()),
        thread_key="t",
        snapshot=_snapshot((), b""),
        scratch_root=tmp_path,
        protected_paths=(),
        allow_dependency_additions=False,
    )
    assert not list(tmp_path.glob("publication-validate-*"))


def test_invalid_protected_paths_raise_before_scratch(tmp_path: Path) -> None:
    validation = _validation()
    with pytest.raises(ValueError, match="repository-relative"):
        validation.validate_snapshot_against_base(
            _coordinator_for(_prepared()),
            thread_key="t",
            snapshot=_snapshot(("README.md",), b"diff"),
            scratch_root=tmp_path,
            protected_paths=("a/../b",),
            allow_dependency_additions=False,
        )
    assert not list(tmp_path.glob("publication-validate-*"))


def test_declared_guard_runs_before_scratch(tmp_path: Path) -> None:
    validation = _validation()
    with pytest.raises(validation.PublicationValidationRefused) as raised:
        validation.validate_snapshot_against_base(
            _coordinator_for(_prepared()),
            thread_key="t",
            snapshot=_snapshot(("scripts/x",), b"not a real patch"),
            scratch_root=tmp_path,
            protected_paths=("scripts",),
            allow_dependency_additions=False,
        )
    _assert_refusal(
        raised,
        "operator-protected path changes cannot be published by this capability",
    )
    assert not list(tmp_path.glob("publication-validate-*"))


# ---------------------------------------------------------------------------
# validate_snapshot_against_base: real git checkout
# ---------------------------------------------------------------------------


def _prepared_repo(tmp_path: Path) -> Path:
    repo = tmp_path / "patch-source"
    repo.mkdir()
    for command in (
        ["git", "init", "--quiet"],
        ["git", "config", "user.email", "publisher@example.test"],
        ["git", "config", "user.name", "Publisher"],
    ):
        subprocess.run(command, cwd=repo, check=True)
    (repo / "README.md").write_text("base\n")
    subprocess.run(["git", "add", "README.md"], cwd=repo, check=True)
    subprocess.run(["git", "commit", "--quiet", "-m", "base"], cwd=repo, check=True)
    return repo


def _archive(repo: Path) -> bytes:
    buffer = BytesIO()
    with tarfile.open(fileobj=buffer, mode="w:gz") as archive:
        archive.add(repo / "README.md", arcname="README.md")
    return buffer.getvalue()


def _git_coordinator(archive: bytes, limit: int | None = None) -> SimpleNamespace:
    return SimpleNamespace(
        preparer=SimpleNamespace(
            limits=SimpleNamespace(max_archive_bytes=len(archive) + 1 if limit is None else limit)
        ),
        current=lambda _thread: _prepared(),
        stream_current_base=lambda _thread: [archive],
    )


def _unstaged_patch(repo: Path) -> bytes:
    return subprocess.run(
        ["git", "diff", "--binary", "--no-renames"],
        cwd=repo,
        check=True,
        capture_output=True,
    ).stdout


def test_validate_runs_git_with_expected_arguments(tmp_path: Path, monkeypatch: Any) -> None:
    validation = _validation()
    repo = _prepared_repo(tmp_path)
    archive = _archive(repo)
    (repo / "README.md").write_text("changed\n")
    patch = _unstaged_patch(repo)

    real = subprocess.run
    recorded: list[tuple[list[str], dict[str, Any]]] = []
    patch_bytes: dict[str, bytes] = {}

    def fake(args: list[str], **kwargs: Any) -> Any:
        recorded.append((list(args), dict(kwargs)))
        if list(args)[:2] == ["git", "apply"] and "--check" in args:
            patch_bytes["value"] = Path(args[-1]).read_bytes()
        return real(args, **kwargs)

    monkeypatch.setattr(validation.subprocess, "run", fake)
    validation.validate_snapshot_against_base(
        _git_coordinator(archive),
        thread_key="t",
        snapshot=_snapshot(("README.md",), patch),
        scratch_root=tmp_path,
        protected_paths=(),
        allow_dependency_additions=False,
    )

    calls = [entry[0] for entry in recorded]
    assert [call[:2] for call in calls] == [
        ["git", "init"],
        ["git", "add"],
        ["git", "write-tree"],
        ["git", "apply"],
        ["git", "apply"],
        ["git", "add"],
        ["git", "diff"],
        ["git", "diff"],
    ]
    assert calls[0] == ["git", "init", "--quiet"]
    assert calls[1] == ["git", "add", "-A"]
    assert calls[2] == ["git", "write-tree"]
    assert calls[3][:4] == ["git", "apply", "--check", "--binary"]
    assert calls[4][:3] == ["git", "apply", "--binary"]
    assert calls[5] == ["git", "add", "-A"]
    assert calls[6] == [
        "git",
        "diff",
        "--cached",
        "--name-only",
        "-z",
        "--no-renames",
        calls[6][-1],
    ]
    assert calls[7][:6] == ["git", "diff", "--cached", "--raw", "-z", "--no-renames"]
    assert calls[7][-1] == calls[6][-1]

    assert patch_bytes["value"] == patch
    assert calls[3][-1].endswith("changes.patch")
    assert calls[4][-1] == calls[3][-1]

    checkout = recorded[0][1]["cwd"]
    assert checkout.name == "checkout"
    assert checkout.parent.parent == tmp_path
    assert not list(tmp_path.glob("publication-validate-*"))
    for _args, kwargs in recorded:
        assert kwargs["cwd"] == checkout
        assert kwargs["stdin"] is subprocess.DEVNULL
        assert kwargs["check"] is True
        assert kwargs["timeout"] == 30
        assert kwargs["env"]["HOME"] == str(checkout.parent)
        assert kwargs["env"]["GIT_CONFIG_GLOBAL"] == os.devnull
        assert kwargs["env"]["GIT_CONFIG_SYSTEM"] == os.devnull
        assert kwargs["env"]["GIT_TERMINAL_PROMPT"] == "0"
    assert recorded[0][1]["stdout"] is subprocess.DEVNULL
    assert recorded[0][1]["stderr"] is subprocess.PIPE
    assert recorded[1][1]["stdout"] is subprocess.DEVNULL
    assert recorded[2][1]["capture_output"] is True
    assert recorded[3][1]["stdout"] is subprocess.DEVNULL
    assert recorded[4][1]["stderr"] is subprocess.PIPE


def test_validate_accepts_two_sorted_paths_in_any_declared_order(tmp_path: Path) -> None:
    validation = _validation()
    repo = _prepared_repo(tmp_path)
    archive = _archive(repo)
    (repo / "README.md").write_text("changed\n")
    (repo / "b.txt").write_text("new\n")
    subprocess.run(["git", "add", "-A"], cwd=repo, check=True)
    patch = subprocess.run(
        ["git", "diff", "--cached", "--binary", "--no-renames"],
        cwd=repo,
        check=True,
        capture_output=True,
    ).stdout

    for paths in (("README.md", "b.txt"), ("b.txt", "README.md")):
        validation.validate_snapshot_against_base(
            _git_coordinator(archive),
            thread_key="t",
            snapshot=_snapshot(paths, patch),
            scratch_root=tmp_path,
            protected_paths=(),
            allow_dependency_additions=False,
        )


def test_validate_refuses_duplicate_declared_paths(tmp_path: Path) -> None:
    validation = _validation()
    repo = _prepared_repo(tmp_path)
    archive = _archive(repo)
    (repo / "README.md").write_text("changed\n")
    patch = _unstaged_patch(repo)

    with pytest.raises(validation.PublicationValidationRefused) as raised:
        validation.validate_snapshot_against_base(
            _git_coordinator(archive),
            thread_key="t",
            snapshot=_snapshot(("README.md", "README.md"), patch),
            scratch_root=tmp_path,
            protected_paths=(),
            allow_dependency_additions=False,
        )
    _assert_refusal(raised, "snapshot changed_paths do not exactly match the validated patch")


def test_validate_refuses_extra_declared_path(tmp_path: Path) -> None:
    validation = _validation()
    repo = _prepared_repo(tmp_path)
    archive = _archive(repo)
    (repo / "README.md").write_text("changed\n")
    patch = _unstaged_patch(repo)

    with pytest.raises(validation.PublicationValidationRefused) as raised:
        validation.validate_snapshot_against_base(
            _git_coordinator(archive),
            thread_key="t",
            snapshot=_snapshot(("README.md", "OTHER.md"), patch),
            scratch_root=tmp_path,
            protected_paths=(),
            allow_dependency_additions=False,
        )
    _assert_refusal(raised, "snapshot changed_paths do not exactly match the validated patch")


def test_validate_refuses_symlink_patch(tmp_path: Path) -> None:
    validation = _validation()
    repo = _prepared_repo(tmp_path)
    archive = _archive(repo)
    (repo / "link").symlink_to("README.md")
    subprocess.run(["git", "add", "link"], cwd=repo, check=True)
    patch = subprocess.run(
        ["git", "diff", "--cached", "--binary", "--no-renames"],
        cwd=repo,
        check=True,
        capture_output=True,
    ).stdout

    with pytest.raises(validation.PublicationValidationRefused) as raised:
        validation.validate_snapshot_against_base(
            _git_coordinator(archive),
            thread_key="t",
            snapshot=_snapshot(("link",), patch),
            scratch_root=tmp_path,
            protected_paths=(),
            allow_dependency_additions=False,
        )
    _assert_refusal(raised, "patch contains a symlink, submodule, or unsafe file mode")


def test_validate_archive_limit_counts_all_chunks(tmp_path: Path) -> None:
    validation = _validation()
    repo = _prepared_repo(tmp_path)
    archive = _archive(repo)

    def chunks(_thread: str) -> list[bytes]:
        midpoint = len(archive) // 2
        return [archive[:midpoint], archive[midpoint:]]

    coordinator = SimpleNamespace(
        preparer=SimpleNamespace(limits=SimpleNamespace(max_archive_bytes=len(archive) - 1)),
        current=lambda _thread: _prepared(),
        stream_current_base=chunks,
    )
    with pytest.raises(validation.WorkspacePreparationError) as raised:
        validation.validate_snapshot_against_base(
            coordinator,
            thread_key="t",
            snapshot=_snapshot(("README.md",), b"x"),
            scratch_root=tmp_path,
            protected_paths=(),
            allow_dependency_additions=False,
        )
    assert not isinstance(raised.value, validation.PublicationValidationRefused)
    assert str(raised.value) == (
        "workspace publication-validation failed: private base archive exceeds configured limit"
    )


def test_validate_archive_limit_allows_exact_size(tmp_path: Path) -> None:
    validation = _validation()
    repo = _prepared_repo(tmp_path)
    archive = _archive(repo)
    (repo / "README.md").write_text("changed\n")
    patch = _unstaged_patch(repo)

    coordinator = _git_coordinator(archive, limit=len(archive))
    validation.validate_snapshot_against_base(
        coordinator,
        thread_key="t",
        snapshot=_snapshot(("README.md",), patch),
        scratch_root=tmp_path,
        protected_paths=(),
        allow_dependency_additions=False,
    )


def test_validate_extraction_failure_is_a_fault(tmp_path: Path) -> None:
    validation = _validation()
    coordinator = _git_coordinator(b"not a gzip archive")
    with pytest.raises(validation.WorkspacePreparationError) as raised:
        validation.validate_snapshot_against_base(
            coordinator,
            thread_key="t",
            snapshot=_snapshot(("README.md",), b"diff"),
            scratch_root=tmp_path,
            protected_paths=(),
            allow_dependency_additions=False,
        )
    assert not isinstance(raised.value, validation.PublicationValidationRefused)
    assert str(raised.value) == (
        "workspace publication-validation failed: private base archive could not be extracted"
    )


def test_validate_scratch_is_cleaned_after_failure(tmp_path: Path) -> None:
    validation = _validation()
    repo = _prepared_repo(tmp_path)
    archive = _archive(repo)
    patch = (
        b"diff --git a/README.md b/README.md\n"
        b"--- a/README.md\n+++ b/README.md\n"
        b"@@ -1 +1 @@\n-nope\n+x\n"
    )
    with pytest.raises(validation.PublicationValidationRefused) as raised:
        validation.validate_snapshot_against_base(
            _git_coordinator(archive),
            thread_key="t",
            snapshot=_snapshot(("README.md",), patch),
            scratch_root=tmp_path,
            protected_paths=(),
            allow_dependency_additions=False,
        )
    _assert_refusal(raised, "patch does not apply to sanitized base")
    assert not list(tmp_path.glob("publication-validate-*"))


def test_validate_wraps_called_process_error(tmp_path: Path, monkeypatch: Any) -> None:
    validation = _validation()
    repo = _prepared_repo(tmp_path)
    archive = _archive(repo)
    (repo / "README.md").write_text("changed\n")
    patch = _unstaged_patch(repo)

    def fake(args: list[str], **kwargs: Any) -> Any:
        raise subprocess.CalledProcessError(1, args)

    monkeypatch.setattr(validation.subprocess, "run", fake)
    with pytest.raises(validation.PublicationValidationRefused) as raised:
        validation.validate_snapshot_against_base(
            _git_coordinator(archive),
            thread_key="t",
            snapshot=_snapshot(("README.md",), patch),
            scratch_root=tmp_path,
            protected_paths=(),
            allow_dependency_additions=False,
        )
    _assert_refusal(raised, "patch does not apply to sanitized base")


def test_validate_reports_missing_git(tmp_path: Path, monkeypatch: Any) -> None:
    validation = _validation()
    repo = _prepared_repo(tmp_path)
    archive = _archive(repo)
    (repo / "README.md").write_text("changed\n")
    patch = _unstaged_patch(repo)

    def fake(args: list[str], **kwargs: Any) -> Any:
        raise FileNotFoundError("git")

    monkeypatch.setattr(validation.subprocess, "run", fake)
    with pytest.raises(validation.WorkspacePreparationError) as raised:
        validation.validate_snapshot_against_base(
            _git_coordinator(archive),
            thread_key="t",
            snapshot=_snapshot(("README.md",), patch),
            scratch_root=tmp_path,
            protected_paths=(),
            allow_dependency_additions=False,
        )
    assert not isinstance(raised.value, validation.PublicationValidationRefused)
    assert str(raised.value) == (
        "workspace publication-validation failed: worker image does not contain git"
    )


def test_validate_reports_git_timeout_with_seconds(tmp_path: Path, monkeypatch: Any) -> None:
    validation = _validation()
    repo = _prepared_repo(tmp_path)
    archive = _archive(repo)
    (repo / "README.md").write_text("changed\n")
    patch = _unstaged_patch(repo)

    def fake(args: list[str], **kwargs: Any) -> Any:
        raise subprocess.TimeoutExpired(args, kwargs.get("timeout"))

    monkeypatch.setattr(validation.subprocess, "run", fake)
    with pytest.raises(validation.WorkspacePreparationError) as raised:
        validation.validate_snapshot_against_base(
            _git_coordinator(archive),
            thread_key="t",
            snapshot=_snapshot(("README.md",), patch),
            scratch_root=tmp_path,
            protected_paths=(),
            allow_dependency_additions=False,
            git_timeout_seconds=7,
        )
    assert not isinstance(raised.value, validation.PublicationValidationRefused)
    assert str(raised.value) == (
        "workspace publication-validation failed: publication git validation exceeded 7 seconds"
    )


# ---------------------------------------------------------------------------
# validate_snapshot_against_base: crafted git output
# ---------------------------------------------------------------------------


def _with_git_override(
    validation: Any,
    monkeypatch: Any,
    predicate: Any,
    result: Any,
) -> None:
    real = subprocess.run

    def fake(args: list[str], **kwargs: Any) -> Any:
        if predicate(list(args)):
            return result
        return real(args, **kwargs)

    monkeypatch.setattr(validation.subprocess, "run", fake)


def _validate_with_patch(tmp_path: Path, validation: Any) -> None:
    repo = _prepared_repo(tmp_path)
    archive = _archive(repo)
    (repo / "README.md").write_text("changed\n")
    patch = _unstaged_patch(repo)
    validation.validate_snapshot_against_base(
        _git_coordinator(archive),
        thread_key="t",
        snapshot=_snapshot(("README.md",), patch),
        scratch_root=tmp_path,
        protected_paths=(),
        allow_dependency_additions=False,
    )


def test_validate_rejects_unreadable_raw_diff_header(tmp_path: Path, monkeypatch: Any) -> None:
    validation = _validation()
    _with_git_override(
        validation,
        monkeypatch,
        lambda args: "--raw" in args,
        SimpleNamespace(stdout=b":000000 100644\x00x\x00"),
    )
    with pytest.raises(validation.WorkspacePreparationError) as raised:
        _validate_with_patch(tmp_path, validation)
    assert not isinstance(raised.value, validation.PublicationValidationRefused)
    assert str(raised.value) == (
        "workspace publication-validation failed: patch produced unreadable Git metadata"
    )


def test_validate_rejects_unsafe_mode_from_raw_diff(tmp_path: Path, monkeypatch: Any) -> None:
    validation = _validation()
    _with_git_override(
        validation,
        monkeypatch,
        lambda args: "--raw" in args,
        SimpleNamespace(stdout=b":000000 120000 0 0 0\x00README.md\x00"),
    )
    with pytest.raises(validation.PublicationValidationRefused) as raised:
        _validate_with_patch(tmp_path, validation)
    _assert_refusal(raised, "patch contains a symlink, submodule, or unsafe file mode")


def test_validate_rejects_invalid_utf8_in_name_only(tmp_path: Path, monkeypatch: Any) -> None:
    validation = _validation()
    _with_git_override(
        validation,
        monkeypatch,
        lambda args: "--name-only" in args,
        SimpleNamespace(stdout=b"\xff"),
    )
    with pytest.raises(UnicodeDecodeError):
        _validate_with_patch(tmp_path, validation)


def test_validate_rejects_invalid_utf8_in_raw_diff(tmp_path: Path, monkeypatch: Any) -> None:
    validation = _validation()
    _with_git_override(
        validation,
        monkeypatch,
        lambda args: "--raw" in args,
        SimpleNamespace(stdout=b"\xff\x00"),
    )
    with pytest.raises(UnicodeDecodeError):
        _validate_with_patch(tmp_path, validation)


def test_validate_decodes_write_tree_as_ascii(tmp_path: Path, monkeypatch: Any) -> None:
    validation = _validation()
    _with_git_override(
        validation,
        monkeypatch,
        lambda args: args == ["git", "write-tree"],
        SimpleNamespace(stdout=b"\xc3\xa9\n"),
    )
    with pytest.raises(UnicodeDecodeError):
        _validate_with_patch(tmp_path, validation)


def test_validate_passes_the_written_tree_to_diff(tmp_path: Path, monkeypatch: Any) -> None:
    validation = _validation()
    repo = _prepared_repo(tmp_path)
    archive = _archive(repo)
    (repo / "README.md").write_text("changed\n")
    patch = _unstaged_patch(repo)

    real = subprocess.run
    written_tree: list[str] = []
    diff_targets: list[str] = []

    def fake(args: list[str], **kwargs: Any) -> Any:
        result = real(args, **kwargs)
        if args == ["git", "write-tree"]:
            written_tree.append(result.stdout.decode("ascii").strip())
        elif "--raw" in args or "--name-only" in args:
            diff_targets.append(args[-1])
        return result

    monkeypatch.setattr(validation.subprocess, "run", fake)
    validation.validate_snapshot_against_base(
        _git_coordinator(archive),
        thread_key="t",
        snapshot=_snapshot(("README.md",), patch),
        scratch_root=tmp_path,
        protected_paths=(),
        allow_dependency_additions=False,
    )
    assert len(written_tree) == 1
    assert written_tree[0]
    assert diff_targets == [written_tree[0], written_tree[0]]


# ---------------------------------------------------------------------------
# Dependency addition integration
# ---------------------------------------------------------------------------


def _dependency_repo(tmp_path: Path) -> tuple[Path, bytes, bytes]:
    repo = _prepared_repo(tmp_path)
    (repo / "Cargo.toml").write_text('[dependencies]\nacme-base = "1.0.0"\n')
    subprocess.run(["git", "add", "Cargo.toml"], cwd=repo, check=True)
    subprocess.run(["git", "commit", "--quiet", "-m", "deps"], cwd=repo, check=True)
    archive = subprocess.run(
        ["git", "archive", "--format=tar.gz", "HEAD"],
        cwd=repo,
        check=True,
        capture_output=True,
    ).stdout
    (repo / "Cargo.toml").write_text('[dependencies]\nacme-base = "1.0.0"\nacme-new = "1.0.0"\n')
    subprocess.run(["git", "add", "Cargo.toml"], cwd=repo, check=True)
    patch = subprocess.run(
        ["git", "diff", "--cached", "--binary", "--no-renames"],
        cwd=repo,
        check=True,
        capture_output=True,
    ).stdout
    return repo, archive, patch


@pytest.mark.parametrize("allow", [False, True])
def test_dependency_addition_respects_allow_flag(tmp_path: Path, allow: bool) -> None:
    validation = _validation()
    _repo, archive, patch = _dependency_repo(tmp_path)
    kwargs: dict[str, Any] = dict(
        thread_key="t",
        snapshot=RunnerWorkspaceSnapshot(
            repo_full_name="acme-corp/acme-bot",
            base_sha="a" * 40,
            patch=patch,
            changed_paths=("Cargo.toml",),
            contains_workflow_files=False,
            publication_title="t",
            publication_body="b",
        ),
        scratch_root=tmp_path,
        protected_paths=(),
        allow_dependency_additions=allow,
    )
    if allow:
        validation.validate_snapshot_against_base(_git_coordinator(archive), **kwargs)
    else:
        with pytest.raises(validation.PublicationValidationRefused) as raised:
            validation.validate_snapshot_against_base(_git_coordinator(archive), **kwargs)
        _assert_refusal(
            raised,
            "dependency additions cannot be published by this capability: Cargo.toml",
        )
