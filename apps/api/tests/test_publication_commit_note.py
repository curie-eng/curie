"""The plain-language note a later factory commit posts on its pull request (#6528)."""

from __future__ import annotations

import pytest
from curie_api.publication_commit_note import (
    COMMIT_NOTE_MAX_CHARS,
    extract_commit_note,
    render_commit_note,
)

SHA = "abd95c6" + "0" * 33


@pytest.mark.parametrize(
    ("body", "expected"),
    [
        (
            "## Checks\n\n- ran tests\n\n## This commit\n\nIt adds a guard.\n",
            "It adds a guard.",
        ),
        (
            "## This commit\n\nThe note ends at the next heading.\n\n## Reviews\n\nnext",
            "The note ends at the next heading.",
        ),
        (
            "## This commit\n\nThe note ends at the closing details tag.\n</details>\n",
            "The note ends at the closing details tag.",
        ),
        (
            "## This commit\n\nThe note ends at a separator.\n\n---\n\nlater",
            "The note ends at a separator.",
        ),
        (
            "## This commit\nOne wrapped line\n\nand its second part.\n",
            "One wrapped line and its second part.",
        ),
        (
            "## This commit\n\nThe real note.\n\n## Checks\n\n"
            "```markdown\n## This commit\nAn example.\n```\n",
            "The real note.",
        ),
        (
            "## This commit\n\nIt prints:\n\n```\n---\n```\n",
            "It prints: ``` --- ```",
        ),
    ],
)
def test_extract_commit_note_reads_one_section(body: str, expected: str) -> None:
    assert extract_commit_note(body) == expected


@pytest.mark.parametrize(
    "body",
    [
        "",
        "## Checks\n\nno note here\n",
        "### This commit\n\nnot a level-two heading\n",
        "## This commit extra\n\nnot the exact heading\n",
        "## This commit\n\none\n\n## This commit\n\ntwo\n",
        "## This commit\n\n## Reviews\n\ntext after\n",
        "## This commit\n\n   \n",
        "## This commit\n",
        "## What changed\n\n```markdown\n## This commit\nAn example.\n\n---\n```\n",
        "## What changed\n\n~~~\n## This commit\nAn example in a block that never closes.\n",
    ],
)
def test_extract_commit_note_returns_nothing_for_missing_duplicate_or_empty_notes(
    body: str,
) -> None:
    assert extract_commit_note(body) is None


def test_extract_commit_note_accepts_exactly_its_limit_and_never_cuts_longer_text() -> None:
    assert COMMIT_NOTE_MAX_CHARS == 600
    at_limit = "a" * 600
    too_long = "a" * 601
    assert extract_commit_note(f"## This commit\n\n{at_limit}\n") == at_limit
    assert extract_commit_note(f"## This commit\n\n{too_long}\n") is None


def test_render_commit_note_builds_the_whole_plain_comment_without_a_platform_url() -> None:
    rendered = render_commit_note("It adds a guard.", commit_sha=SHA)
    assert rendered == (f"**What this commit changed**\n\nIt adds a guard.\n\nCommit {SHA}")
    assert "http" not in rendered
    assert "github.com" not in rendered
    assert f"]({SHA})" not in rendered
    assert "\u200b" not in rendered
    assert rendered.endswith(f"\n\nCommit {SHA}")


def test_render_commit_note_keeps_secrets_mentions_html_links_and_images_as_plain_text() -> None:
    # Assemble the made-up token at runtime so no source file holds a token literal.
    token = "gh" + "p_" + "abcd" * 9
    note = (
        f"Use {token} for @alice. "
        "<script>alert(1)</script> [docs](https://example.com) "
        "![shot](https://example.com/a.png) ~gone~ &lt;b&gt;"
    )
    rendered = render_commit_note(note, commit_sha=SHA)
    assert rendered is not None
    assert token not in rendered
    assert "\\[REDACTED:github\\_pat\\]" in rendered
    assert "@alice" not in rendered
    assert "@\u200balice" in rendered
    assert "<script>" not in rendered
    assert "\\<script\\>alert\\(1\\)\\</script\\>" in rendered
    assert "](https://example.com)" not in rendered
    assert "\\[docs\\]\\(https\\://example.com\\)" in rendered
    assert "!\\[shot\\]\\(https\\://example.com/a.png\\)" in rendered
    assert "\\~gone\\~" in rendered
    assert "\\&lt;b\\&gt;" in rendered
    assert rendered.endswith(f"\n\nCommit {SHA}")


def test_render_commit_note_neutralizes_bare_autolinks() -> None:
    rendered = render_commit_note(
        "See https://example.com/a, www.example.org and ftp://example.com/file for details.",
        commit_sha=SHA,
    )
    assert rendered is not None
    paragraph = rendered.split("\n\n")[1]
    assert "https://" not in paragraph
    assert "www." not in paragraph
    assert "ftp://" not in paragraph
    assert "https\\://example.com/a" in paragraph
    assert "www\\.example.org" in paragraph
    assert "ftp\\://example.com/file" in paragraph
    assert rendered.endswith(f"\n\nCommit {SHA}")


@pytest.mark.parametrize(
    ("note", "expected"),
    [
        ("- looks like a list", "\\- looks like a list"),
        ("+ looks like a list", "\\+ looks like a list"),
        ("1. looks like a list", "1\\. looks like a list"),
        ("> looks like a quote", "\\> looks like a quote"),
    ],
)
def test_render_commit_note_neutralizes_block_markdown(note: str, expected: str) -> None:
    rendered = render_commit_note(note, commit_sha=SHA)
    assert rendered is not None
    assert rendered.split("\n\n")[1] == expected


@pytest.mark.parametrize("note", ["\x00\x01\x02", "\u200b"])
def test_render_commit_note_skips_a_note_that_is_empty_after_sanitizing(note: str) -> None:
    assert render_commit_note(note, commit_sha=SHA) is None


@pytest.mark.parametrize(
    "commit_sha",
    ["a" * 64, "a" * 39, "a" * 41, "g" * 40, "A" * 40],
)
def test_render_commit_note_requires_exactly_a_40_character_commit_id(commit_sha: str) -> None:
    assert render_commit_note("It adds a guard.", commit_sha=commit_sha) is None
