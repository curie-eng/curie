"""Code references in publication text become GitHub line links (#6530)."""

from __future__ import annotations

import pytest
from curie_api.publication_code_links import convert_code_references

COMMIT = "1123456789abcdef0123456789abcdef01234567"
REPOSITORY_URL = "https://github.com/acme-corp/acme-bot"
ENTERPRISE_REPOSITORY_URL = "https://github.example.com/forge/acme-corp/acme-bot"
MAX_LENGTH = 65_536

REFERENCE_TEXT = "[first claim](code:src/a.py#L1) and [second claim](code:src/b b.py#L2-L3)"
PLAIN_TEXT = "first claim and second claim"


def _linked_reference_text(commit: str = COMMIT) -> str:
    return (
        f"[first claim]({REPOSITORY_URL}/blob/{commit}/src/a.py#L1) and "
        f"[second claim]({REPOSITORY_URL}/blob/{commit}/src/b%20b.py#L2-L3)"
    )


def test_one_line_reference_becomes_a_github_link() -> None:
    text = "See [the rule](code:src/a.py#L12)."

    assert (
        convert_code_references(text, repository_url=REPOSITORY_URL, commit=COMMIT)
        == f"See [the rule]({REPOSITORY_URL}/blob/{COMMIT}/src/a.py#L12)."
    )


def test_range_reference_becomes_a_github_link() -> None:
    text = "See [the rule](code:src/a.py#L40-L52)."

    assert (
        convert_code_references(text, repository_url=REPOSITORY_URL, commit=COMMIT)
        == f"See [the rule]({REPOSITORY_URL}/blob/{COMMIT}/src/a.py#L40-L52)."
    )


def test_equal_endpoint_range_keeps_its_range_fragment() -> None:
    text = "See [the rule](code:src/a.py#L5-L5)."

    assert (
        convert_code_references(text, repository_url=REPOSITORY_URL, commit=COMMIT)
        == f"See [the rule]({REPOSITORY_URL}/blob/{COMMIT}/src/a.py#L5-L5)."
    )


def test_enterprise_web_address_is_used() -> None:
    text = "See [the rule](code:src/a.py#L1-L2)."

    assert convert_code_references(
        text, repository_url=ENTERPRISE_REPOSITORY_URL, commit=COMMIT
    ) == (f"See [the rule]({ENTERPRISE_REPOSITORY_URL}/blob/{COMMIT}/src/a.py#L1-L2).")


def test_path_with_a_space_is_percent_encoded_and_slashes_kept() -> None:
    text = "See [the rule](code:src/my module/a b.py#L3-L4)."

    assert convert_code_references(text, repository_url=REPOSITORY_URL, commit=COMMIT) == (
        f"See [the rule]({REPOSITORY_URL}/blob/{COMMIT}/src/my%20module/a%20b.py#L3-L4)."
    )


@pytest.mark.parametrize(
    ("repository_url", "reference", "expected_word"),
    [
        pytest.param(
            None,
            "[the rule](code:src/a.py#L1)",
            "the rule",
            id="not_github",
        ),
        pytest.param(
            REPOSITORY_URL,
            "[the rule](code:#L1)",
            "the rule",
            id="empty_path",
        ),
        pytest.param(
            REPOSITORY_URL,
            "[the rule](code:/src/a.py#L1)",
            "the rule",
            id="absolute_path",
        ),
        pytest.param(
            REPOSITORY_URL,
            "[the rule](code:src/./a.py#L1)",
            "the rule",
            id="dot_part",
        ),
        pytest.param(
            REPOSITORY_URL,
            "[the rule](code:src/../a.py#L1)",
            "the rule",
            id="dotdot_part",
        ),
        pytest.param(
            REPOSITORY_URL,
            "[the rule](code:src/a.py#L0)",
            "the rule",
            id="zero_line",
        ),
        pytest.param(
            REPOSITORY_URL,
            "[the rule](code:src/a.py#L4-L0)",
            "the rule",
            id="zero_last_line",
        ),
        pytest.param(
            REPOSITORY_URL,
            "[the rule](code:src/a.py#L10-L5)",
            "the rule",
            id="last_line_before_first",
        ),
        pytest.param(
            REPOSITORY_URL,
            "[the rule](code:src/a.py)",
            "the rule",
            id="missing_fragment",
        ),
        pytest.param(
            REPOSITORY_URL,
            "[the rule](code:src/a.py#Lx)",
            "the rule",
            id="non_numeric_line",
        ),
    ],
)
def test_unconvertible_reference_keeps_words_and_drops_target(
    repository_url: str | None, reference: str, expected_word: str
) -> None:
    text = f"Before {reference} after."

    assert (
        convert_code_references(text, repository_url=repository_url, commit=COMMIT)
        == f"Before {expected_word} after."
    )


def test_other_links_and_code_blocks_stay_byte_for_byte() -> None:
    text = (
        "Before [the guide](https://example.com/guide)\n\n"
        "```python\n"
        "[inside](code:src/a.py#L1)\n"
        "```\n\n"
        "~~~\n"
        "[tilde](code:src/b.py#L2)\n"
        "~~~\n\n"
        "Inline `[code](code:src/d.py#L1)` stays.\n\n"
        "After [the rule](code:src/c.py#L3-L4)\n"
    )

    assert convert_code_references(text, repository_url=REPOSITORY_URL, commit=COMMIT) == (
        "Before [the guide](https://example.com/guide)\n\n"
        "```python\n"
        "[inside](code:src/a.py#L1)\n"
        "```\n\n"
        "~~~\n"
        "[tilde](code:src/b.py#L2)\n"
        "~~~\n\n"
        "Inline `[code](code:src/d.py#L1)` stays.\n\n"
        f"After [the rule]({REPOSITORY_URL}/blob/{COMMIT}/src/c.py#L3-L4)\n"
    )


def test_text_without_references_comes_back_unchanged() -> None:
    text = (
        "A plain description with [a link](https://example.com/guide).\n\n"
        "```\n"
        "code without references\n"
        "```\n"
    )

    assert convert_code_references(text, repository_url=REPOSITORY_URL, commit=COMMIT) == text


def test_exactly_the_length_limit_keeps_the_links() -> None:
    linked = _linked_reference_text()
    prefix_length = MAX_LENGTH - len(linked)
    assert prefix_length > 0
    text = "x" * prefix_length + REFERENCE_TEXT

    result = convert_code_references(text, repository_url=REPOSITORY_URL, commit=COMMIT)

    assert result == "x" * prefix_length + linked
    assert len(result) == MAX_LENGTH


def test_overflow_uses_words_for_every_reference_and_keeps_surrounding_text() -> None:
    linked = _linked_reference_text()
    prefix_length = MAX_LENGTH - len(linked) + 1
    text = "x" * prefix_length + REFERENCE_TEXT

    result = convert_code_references(text, repository_url=REPOSITORY_URL, commit=COMMIT)

    assert result == "x" * prefix_length + PLAIN_TEXT
    assert "](https" not in result
    assert len(result) < MAX_LENGTH


def test_very_long_line_numbers_do_not_raise() -> None:
    digits = "9" * 6_000
    text = f"See [the rule](code:src/a.py#L{digits}-L{digits})."

    result = convert_code_references(text, repository_url=REPOSITORY_URL, commit=COMMIT)

    assert result == (
        f"See [the rule]({REPOSITORY_URL}/blob/{COMMIT}/src/a.py#L{digits}-L{digits})."
    )


def test_very_long_line_numbers_before_the_first_drop_the_target() -> None:
    first = "9" * 5_000
    last = "8" * 5_000
    text = f"See [the rule](code:src/a.py#L{first}-L{last})."

    assert (
        convert_code_references(text, repository_url=REPOSITORY_URL, commit=COMMIT)
        == "See the rule."
    )


def test_bare_one_line_reference_stays_unchanged() -> None:
    text = "See code:src/a.py#L1 for the rule."

    assert convert_code_references(text, repository_url=REPOSITORY_URL, commit=COMMIT) == text


def test_bare_reference_as_the_whole_text_stays_unchanged() -> None:
    text = "code:src/a.py#L12"

    assert convert_code_references(text, repository_url=REPOSITORY_URL, commit=COMMIT) == text


def test_code_blocks_inside_blockquotes_stay_byte_for_byte() -> None:
    text = (
        "Before\n"
        "> ```python\n"
        "> [inside](code:src/a.py#L1)\n"
        "> ```\n\n"
        "> > ~~~\n"
        "> > [nested](code:src/b.py#L2)\n"
        "> > ~~~\n\n"
        "After [the rule](code:src/c.py#L3-L4)\n"
    )

    assert convert_code_references(text, repository_url=REPOSITORY_URL, commit=COMMIT) == (
        "Before\n"
        "> ```python\n"
        "> [inside](code:src/a.py#L1)\n"
        "> ```\n\n"
        "> > ~~~\n"
        "> > [nested](code:src/b.py#L2)\n"
        "> > ~~~\n\n"
        f"After [the rule]({REPOSITORY_URL}/blob/{COMMIT}/src/c.py#L3-L4)\n"
    )


@pytest.mark.parametrize("quote", ['"', "'"])
def test_reference_like_text_inside_a_quoted_link_title_stays_unchanged(
    quote: str,
) -> None:
    text = f"[guide](https://example.com {quote}a ) title with [ref](code:src/a.py#L1){quote})"

    assert convert_code_references(text, repository_url=REPOSITORY_URL, commit=COMMIT) == text


def test_near_limit_malformed_markdown_is_bounded() -> None:
    text = "[" * 60_000 + " trailing"
    assert convert_code_references(text, repository_url=REPOSITORY_URL, commit=COMMIT) == text
    repeated = ("[a]( " * 12_000)[:MAX_LENGTH]
    assert (
        convert_code_references(repeated, repository_url=REPOSITORY_URL, commit=COMMIT) == repeated
    )


@pytest.mark.parametrize(
    "reference",
    [
        pytest.param("code:src/a.py#L1", id="one_line"),
        pytest.param("code:/src/a.py#L1", id="absolute_path"),
        pytest.param("code:src/../a.py#L1", id="dotdot_part"),
        pytest.param("code:src/a.py#L0", id="zero_line"),
        pytest.param("code:src/a.py#L9-L2", id="last_before_first"),
    ],
)
def test_bare_reference_tokens_stay_unchanged(reference: str) -> None:
    text = f"Before {reference} after."

    assert convert_code_references(text, repository_url=REPOSITORY_URL, commit=COMMIT) == text


def test_malformed_bare_range_stays_unchanged() -> None:
    text = "See code:src/a.py#L1-L2x and code:src/b.py#L3-L4."

    assert convert_code_references(text, repository_url=REPOSITORY_URL, commit=COMMIT) == text


def test_ordinary_url_autolink_is_unchanged() -> None:
    text = "See <https://example.com/code:src/a.py#L1> now."

    assert convert_code_references(text, repository_url=REPOSITORY_URL, commit=COMMIT) == text


def test_unclosed_fence_in_blockquote_does_not_swallow_later_references() -> None:
    text = "> ```python\n> [inside](code:src/a.py#L1)\nAfter [the rule](code:src/b.py#L2)\n"

    assert convert_code_references(text, repository_url=REPOSITORY_URL, commit=COMMIT) == (
        "> ```python\n"
        "> [inside](code:src/a.py#L1)\n"
        f"After [the rule]({REPOSITORY_URL}/blob/{COMMIT}/src/b.py#L2)\n"
    )


def test_fence_indented_under_a_list_item_stays_byte_for_byte() -> None:
    text = (
        "-   item\n"
        "    ```python\n"
        "    [inside](code:src/a.py#L1)\n"
        "    ```\n\n"
        "After [the rule](code:src/b.py#L2)\n"
    )

    assert convert_code_references(text, repository_url=REPOSITORY_URL, commit=COMMIT) == (
        "-   item\n"
        "    ```python\n"
        "    [inside](code:src/a.py#L1)\n"
        "    ```\n\n"
        f"After [the rule]({REPOSITORY_URL}/blob/{COMMIT}/src/b.py#L2)\n"
    )


def test_fence_text_without_list_space_does_not_hide_a_reference() -> None:
    text = "-~~~\n[the rule](code:src/a.py#L1)\n"

    assert convert_code_references(text, repository_url=REPOSITORY_URL, commit=COMMIT) == (
        f"-~~~\n[the rule]({REPOSITORY_URL}/blob/{COMMIT}/src/a.py#L1)\n"
    )


def test_quoted_link_title_stays_unchanged_after_budget_exhaustion() -> None:
    malformed = "[a]( " * 400
    quoted = 'Text [guide](https://example.com "title [ref](code:src/a.py#L1)") end.'
    text = malformed + quoted

    assert convert_code_references(text, repository_url=REPOSITORY_URL, commit=COMMIT) == text


def test_fence_opened_on_list_marker_line_stays_byte_for_byte() -> None:
    text = (
        "- ```python\n"
        "  [inside](code:src/a.py#L1)\n"
        "  ```\n\n"
        "1. ~~~\n"
        "   [inside too](code:src/b.py#L2)\n"
        "   ~~~\n\n"
        "After [the rule](code:src/c.py#L3-L4)\n"
    )

    assert convert_code_references(text, repository_url=REPOSITORY_URL, commit=COMMIT) == (
        "- ```python\n"
        "  [inside](code:src/a.py#L1)\n"
        "  ```\n\n"
        "1. ~~~\n"
        "   [inside too](code:src/b.py#L2)\n"
        "   ~~~\n\n"
        f"After [the rule]({REPOSITORY_URL}/blob/{COMMIT}/src/c.py#L3-L4)\n"
    )


def test_valid_reference_after_malformed_markdown_is_still_linked() -> None:
    malformed = "[a]( " * 400
    valid = "[the rule](code:src/a.py#L1)"
    linked = f"[the rule]({REPOSITORY_URL}/blob/{COMMIT}/src/a.py#L1)"

    assert (
        convert_code_references(malformed + valid, repository_url=REPOSITORY_URL, commit=COMMIT)
        == malformed + linked
    )


def test_overflow_words_fallback_still_processes_later_references() -> None:
    malformed = "[a]( " * 300
    valid = "[the rule](code:src/a.py#L1)"
    linked = f"[the rule]({REPOSITORY_URL}/blob/{COMMIT}/src/a.py#L1)"
    padding = "x" * (MAX_LENGTH - len(malformed) - len(linked) + 1)

    assert (
        convert_code_references(
            padding + malformed + valid, repository_url=REPOSITORY_URL, commit=COMMIT
        )
        == padding + malformed + "the rule"
    )
