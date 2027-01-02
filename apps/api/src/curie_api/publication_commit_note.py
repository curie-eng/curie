"""The plain-language note posted for a later factory commit (#6528)."""

from __future__ import annotations

import re

from curie_api.factory_comment_text import publishable_model_text
from curie_api.factory_notices import escape_markdown
from curie_api.publication_code_links import code_block_ranges

COMMIT_NOTE_HEADING = "## This commit"
COMMIT_NOTE_MAX_CHARS = 600
COMMIT_NOTE_TIMEOUT_SECONDS = 10

_STOP_PREFIX = "## "
_STOP_LINES = frozenset({"</details>", "---"})
_COMMIT_SHA = re.compile(r"[0-9a-f]{40}")
# `escape_markdown` leaves these active: strike-through, entities, quotes and a
# leading unordered bullet. List markers are escaped where they start the line.
_EXTRA_MARKDOWN = frozenset("~&+")
_ORDERED_MARKER = re.compile(r"^(\s*\d+)([.)])")
_BULLET_MARKER = re.compile(r"^(\s*)-")
_AUTOLINK_SCHEME = re.compile(r"(?i)\b([a-z][a-z0-9+.-]*)://")
_AUTOLINK_WWW = re.compile(r"(?i)\bwww\.")


def extract_commit_note(body: str) -> str | None:
    """The one ``## This commit`` paragraph in ``body``, or None.

    The heading must appear exactly once, as a whole line. The paragraph runs
    until the next ``## `` heading, the line ``</details>``, the line ``---`` or
    the end, and its lines are joined into one paragraph. A missing heading, a
    duplicate, an empty paragraph or one longer than 600 characters returns
    None; a longer paragraph is never cut in the middle. A line in a fenced code
    block is an example: it neither starts nor ends the paragraph.
    """

    lines = body.splitlines()
    fenced = _fenced_lines(body)
    starts = [
        index
        for index, line in enumerate(lines)
        if line == COMMIT_NOTE_HEADING and index not in fenced
    ]
    if len(starts) != 1:
        return None
    start = starts[0] + 1
    end = len(lines)
    for index in range(start, len(lines)):
        line = lines[index]
        if index in fenced:
            continue
        if line.startswith(_STOP_PREFIX) or line in _STOP_LINES:
            end = index
            break
    paragraph = " ".join(line.strip() for line in lines[start:end] if line.strip())
    if not paragraph or len(paragraph) > COMMIT_NOTE_MAX_CHARS:
        return None
    return paragraph


def _fenced_lines(body: str) -> set[int]:
    """The indexes of the lines that are in a fenced code block."""

    fenced: set[int] = set()
    for start, end in code_block_ranges(body):
        first = len(body[:start].splitlines())
        fenced.update(range(first, first + len(body[start:end].splitlines())))
    return fenced


def _plain_note(note: str) -> str:
    escaped = escape_markdown(publishable_model_text(note))
    escaped = "".join(f"\\{char}" if char in _EXTRA_MARKDOWN else char for char in escaped)
    escaped = _AUTOLINK_SCHEME.sub(r"\1\\://", escaped)
    escaped = _AUTOLINK_WWW.sub(r"www\\.", escaped)
    escaped = _ORDERED_MARKER.sub(r"\1\\\2", escaped)
    return _BULLET_MARKER.sub(r"\1\\-", escaped)


def render_commit_note(note: str, *, commit_sha: str) -> str | None:
    """The whole plain-text comment, or None when there is nothing to post.

    The model-written note goes through `publishable_model_text` and then
    `escape_markdown`, with the remaining active Markdown punctuation escaped.
    The commit line is built afterwards from a full 40-character commit id so
    the code host can link it; any other length or non-hex value posts no
    comment.
    """

    if not _COMMIT_SHA.fullmatch(commit_sha):
        return None
    paragraph = _plain_note(note).strip()
    if not paragraph:
        return None
    return f"**What this commit changed**\n\n{paragraph}\n\nCommit {commit_sha}"
