"""Mutation-focused coverage for the literal base branch and glob grammar.

The shared vectors in ``tests/vectors/factory-base-branches.json`` pin the
common cases. These tests pin the edges the vectors leave unasserted: each
individual character rule, the bracket-expression scanner in
``valid_base_pattern``, and ``base_allowed``'s default, all/any and
case-sensitivity semantics.
"""

from __future__ import annotations

import pytest
from curie_api.branches import base_allowed, valid_base_branch, valid_base_pattern


@pytest.mark.parametrize("name", [None, 5, 5.0, b"main", ["main"], ("main",), {"main"}])
def test_valid_base_branch_refuses_non_strings(name: object) -> None:
    assert valid_base_branch(name) is False


def test_valid_base_branch_refuses_empty_string() -> None:
    assert valid_base_branch("") is False


@pytest.mark.parametrize(
    ("name", "expected"),
    [
        ("@", False),
        ("HEAD", False),
        ("@x", True),
        ("HEAD/x", True),
        ("HEAD/", False),
        ("@/", False),
    ],
)
def test_valid_base_branch_reserved_names(name: str, expected: bool) -> None:
    # Only the exact spellings are reserved, and a trailing slash is refused apart.
    assert valid_base_branch(name) is expected


def test_valid_base_branch_sort_names_are_prefix_anchored() -> None:
    assert valid_base_branch("-main") is False
    assert valid_base_branch("--upload-pack=echo") is False
    assert valid_base_branch("/main") is False
    # A dash or slash inside a component, or after a component, is allowed.
    assert valid_base_branch("release/-family") is True
    assert valid_base_branch("release/family/-x") is True
    assert valid_base_branch("refs/heads/topic") is True


@pytest.mark.parametrize(
    ("name", "expected"),
    [
        ("main/", False),
        ("main.", False),
        ("release/family.", False),
        ("main ", False),
        (" main", False),
        ("main!", True),
        ("release/family_v1.2", True),
        ("a.b", True),
        ("a..b", False),
        ("release..family", False),
        ("release//family", False),
        ("main@{1}", False),
        ("topic@family", True),
    ],
)
def test_valid_base_branch_separators_and_suffixes(name: str, expected: bool) -> None:
    assert valid_base_branch(name) is expected


@pytest.mark.parametrize("char", ["~", "^", ":", "?", "*", "[", "\\"])
def test_valid_base_branch_refuses_each_special_character(char: str) -> None:
    assert valid_base_branch(f"main{char}next") is False


@pytest.mark.parametrize("char", [" ", "\t", "\n", "\r", "\x1f", "\x7f", " "])
def test_valid_base_branch_refuses_whitespace_and_controls(char: str) -> None:
    assert valid_base_branch(f"main{char}next") is False


def test_valid_base_branch_allows_printable_high_bytes_and_punctuation() -> None:
    # ord >= 32 and != 127, and not in the special set, so these stay valid.
    assert valid_base_branch("a\x80b") is True
    assert valid_base_branch("café") is True
    assert valid_base_branch("a!b@c]d{e") is True
    assert valid_base_branch("a\x7eb") is False  # 0x7e is "~"


@pytest.mark.parametrize(
    ("name", "expected"),
    [
        ("release/.family", False),
        ("release/./family", False),
        ("release/../family", False),
        ("release/family.lock", False),
        ("release.lock/family", False),
        ("a/b.lock", False),
        ("release/family.locked", True),
        ("x.locked", True),
        (".hidden", False),
        ("a/.b/c", False),
    ],
)
def test_valid_base_branch_component_rules(name: str, expected: bool) -> None:
    assert valid_base_branch(name) is expected


@pytest.mark.parametrize("value", [None, 5, 5.0, b"*", ["*"], ("*",)])
def test_valid_base_pattern_refuses_non_strings(value: object) -> None:
    assert valid_base_pattern(value) is False


def test_valid_base_pattern_refuses_empty_string() -> None:
    assert valid_base_pattern("") is False


@pytest.mark.parametrize(
    ("pattern", "expected"),
    [
        ("*", True),
        ("?", True),
        ("a?b", True),
        ("a*b", True),
        ("refs/heads/*", True),
        ("release/*", True),
        ("Main", True),
        ("café*", True),
        ("a/b", True),
        ("x]", True),
        ("a?b.c", True),  # a dot inside a component is fine
        ("a?.", False),  # a trailing dot is not
        ("a?/", False),
        ("* .x", False),
        ("*..x", False),
        ("-*", False),
        ("*/", False),
    ],
)
def test_valid_base_pattern_eventually_validates_the_literal(pattern: str, expected: bool) -> None:
    # Wildcards expand to "x" and the result must still be a valid literal branch.
    assert valid_base_pattern(pattern) is expected


@pytest.mark.parametrize(
    ("pattern", "expected"),
    [
        ("[a]", True),
        ("[ab]", True),
        ("[!a]", True),
        ("[!]]", True),
        ("[]]", True),
        ("[a-z]", True),
        ("[*]", True),
        ("[?]", True),
        ("[~]", True),
        ("[.]", True),
        ("[\x80]", True),
        ("[", False),
        ("[a", False),
        ("[!", False),
        ("[!]", False),
        ("[\\]", False),
        ("[ ]", False),
        ("[ ]", False),
        ("[\t]", False),
        ("[\x00]", False),
        ("[\x1f]", False),
        ("[\x7f]", False),
        ("a[b]c", True),
        ("a[]]c", True),
        ("a[b] c", False),
        ("a[b].", False),
        ("a[b].lock", False),
    ],
)
def test_valid_base_pattern_bracket_expressions(pattern: str, expected: bool) -> None:
    assert valid_base_pattern(pattern) is expected


def test_valid_base_pattern_bracket_members_stop_at_the_first_close() -> None:
    # A closing bracket inside the member set is taken literally by fnmatch, and
    # the scanner only refuses a *character* that would be invalid in a branch.
    assert valid_base_pattern("[]]") is True
    assert valid_base_pattern("[!]]") is True
    assert valid_base_pattern("[a]b") is True


def test_base_allowed_refuses_an_invalid_literal_branch_even_when_it_matches() -> None:
    assert base_allowed("-main", ["*"], default_branch=None) is False
    assert base_allowed("HEAD", ["*"], default_branch="HEAD") is False
    assert base_allowed("release//family", ["release//family"], default_branch=None) is False


def test_base_allowed_refuses_non_string_branches() -> None:
    assert base_allowed(5, ["*"], default_branch=None) is False  # type: ignore[arg-type]


@pytest.mark.parametrize("patterns", [[], ()])
def test_base_allowed_empty_patterns_compare_to_the_default(
    patterns: list[str] | tuple[()],
) -> None:
    assert base_allowed("main", patterns, default_branch="main") is True
    assert base_allowed("main", patterns, default_branch="Main") is False
    assert base_allowed("main", patterns, default_branch=None) is False
    assert base_allowed("main", patterns, default_branch="release/family") is False
    assert base_allowed("mai", patterns, default_branch="main") is False
    assert base_allowed("mainx", patterns, default_branch="main") is False
    assert base_allowed("main", patterns, default_branch="mainx") is False


def test_base_allowed_default_is_ignored_when_patterns_exist() -> None:
    assert base_allowed("dev", ["main"], default_branch="dev") is False
    assert base_allowed("main", ["main"], default_branch="dev") is True


def test_base_allowed_requires_every_pattern_to_be_well_formed() -> None:
    # A malformed sibling disqualifies the whole list, even when another matches.
    assert base_allowed("main", ["main", "-bad"], default_branch=None) is False
    assert base_allowed("main", ["*", "[!]"], default_branch=None) is False
    assert base_allowed("main", ["", "main"], default_branch=None) is False
    assert base_allowed("main", ["main", "release/*"], default_branch=None) is True


def test_base_allowed_matches_any_pattern_with_case_sensitive_globs() -> None:
    assert base_allowed("release/family", ["release/*"], default_branch=None) is True
    # fnmatch matches "/" with "*", so the glob spans components.
    assert base_allowed("release/stable/family", ["release/*"], default_branch=None) is True
    assert base_allowed("release", ["release/*"], default_branch=None) is False
    assert base_allowed("other/family", ["release/*"], default_branch=None) is False
    assert base_allowed("main", ["next", "main"], default_branch=None) is True
    assert base_allowed("main", ["next", "dev"], default_branch=None) is False
    assert base_allowed("Main", ["main"], default_branch=None) is False
    assert base_allowed("main", ["Main"], default_branch=None) is False


def test_base_allowed_supports_question_and_bracket_globs() -> None:
    assert base_allowed("a", ["?"], default_branch=None) is True
    assert base_allowed("ab", ["?"], default_branch=None) is False
    assert base_allowed("b", ["[!a]"], default_branch=None) is True
    assert base_allowed("a", ["[!a]"], default_branch=None) is False
    assert base_allowed("main", ["main*"], default_branch=None) is True


def test_base_allowed_default_branch_is_keyword_only() -> None:
    with pytest.raises(TypeError):
        base_allowed("main", [], "main")  # type: ignore[misc, call-arg]
