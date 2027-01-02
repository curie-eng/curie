"""Turn code references in publication text into GitHub line links (#6530).

The conversion is pure: it reads only its arguments, makes no network request,
and the same input always produces the same output. A reference that cannot be
linked keeps its words and drops its target, so conversion never refuses a
publication.
"""

from __future__ import annotations

import re
from bisect import bisect_left, bisect_right
from urllib.parse import quote

from curie_api.forges.types import GITHUB
from curie_api.repo_full_name import repo_url_path

MAX_PUBLICATION_TEXT_LENGTH = 65_536

_REFERENCE = re.compile(r"^code:(.*)#L([0-9]+)(?:-L([0-9]+))?$")
_AUTOLINK = re.compile(r"<[A-Za-z][A-Za-z0-9+.-]{1,31}:[^\s<>]*>|<[^\s<>@]+@[^\s<>@]+>")
_FENCE = re.compile(r"^ {0,3}(`{3,}|~{3,})(.*)$")
_QUOTE_MARKER = re.compile(r"^ {0,3}> ?")
_LIST_MARKER = re.compile(r"^(?P<indent> *)(?P<marker>[-+*]|\d{1,9}[.)])(?P<space> *)")


def repository_web_address(
    *, repository_kind: str, github_html_base: str, repo_full_name: str
) -> str | None:
    """The GitHub repository's web address, or None for any other code host."""

    if repository_kind != GITHUB:
        return None
    base = github_html_base.rstrip("/")
    if not base:
        return None
    try:
        path = repo_url_path(repo_full_name)
    except ValueError:
        return None
    return f"{base}/{path}"


def convert_code_references(text: str, *, repository_url: str | None, commit: str) -> str:
    """Convert ``code:<path>#L...`` references in ``text`` into GitHub links.

    Fenced code blocks (including those in blockquotes and list items) and
    inline code spans stay byte for byte, as do links to any other target.
    When the linked text would exceed the length limit, every reference is
    rendered as its words only.
    """

    linked_parts: list[str] = []
    plain_parts: list[str] = []
    found = False
    cursor = 0
    for start, end in code_block_ranges(text):
        if cursor < start:
            linked, plain, segment_found = _transform_segment(
                text[cursor:start],
                repository_url=repository_url,
                commit=commit,
            )
            linked_parts.append(linked)
            plain_parts.append(plain)
            found = found or segment_found
        unchanged = text[start:end]
        linked_parts.append(unchanged)
        plain_parts.append(unchanged)
        cursor = end
    if cursor < len(text):
        linked, plain, segment_found = _transform_segment(
            text[cursor:], repository_url=repository_url, commit=commit
        )
        linked_parts.append(linked)
        plain_parts.append(plain)
        found = found or segment_found

    if not found:
        return text
    linked_text = "".join(linked_parts)
    if len(linked_text) > MAX_PUBLICATION_TEXT_LENGTH:
        return "".join(plain_parts)
    return linked_text


def code_block_ranges(text: str) -> list[tuple[int, int]]:
    """The start and end offset of every fenced code block, fences included."""

    ranges: list[tuple[int, int]] = []
    offset = 0
    fence_char: str | None = None
    fence_length = 0
    fence_depth = 0
    fence_list_indent = 0
    fence_start = 0
    list_indent = 0
    list_quote_depth = 0
    for line in text.splitlines(keepends=True):
        content = line.rstrip("\r\n")
        if fence_char is not None:
            ended, closed = _fence_inside_line(
                content,
                fence_char=fence_char,
                fence_length=fence_length,
                fence_depth=fence_depth,
                fence_list_indent=fence_list_indent,
            )
            if closed:
                ranges.append((fence_start, offset + len(line)))
                fence_char = None
                offset += len(line)
                continue
            if not ended:
                offset += len(line)
                continue
            ranges.append((fence_start, offset))
            fence_char = None

        all_quote_depth, all_rest = _strip_quote_prefixes(content)
        candidate: str | None
        quote_depth: int
        list_base = 0
        list_for_fence = 0
        if list_indent:
            depth, rest = _strip_quote_prefixes(content, list_quote_depth)
            leading = _leading_spaces(rest)
            if depth < list_quote_depth or (rest.strip() and leading < list_indent):
                list_indent = 0
                list_quote_depth = 0
                candidate = all_rest
                quote_depth = all_quote_depth
            else:
                quote_depth = list_quote_depth
                list_base = list_indent
                list_for_fence = list_indent
                candidate = rest[list_indent:] if rest.strip() else ""
        else:
            candidate = all_rest
            quote_depth = all_quote_depth

        if candidate is not None and candidate.strip():
            list_match = _LIST_MARKER.match(candidate)
            if list_match is not None and not candidate.lstrip().startswith(("```", "~~~")):
                new_indent = (
                    list_base
                    + len(list_match.group("indent"))
                    + len(list_match.group("marker"))
                    + max(1, len(list_match.group("space")))
                )
                list_indent = new_indent
                list_quote_depth = quote_depth
                fence_match = _FENCE.match(candidate[list_match.end() :])
                if fence_match is not None and list_match.group("space"):
                    run = fence_match.group(1)
                    fence_char = run[0]
                    fence_length = len(run)
                    fence_depth = quote_depth
                    fence_list_indent = new_indent
                    fence_start = offset
                candidate = None

        if candidate is not None:
            fence_match = _FENCE.match(candidate)
            if fence_match is not None:
                run = fence_match.group(1)
                fence_char = run[0]
                fence_length = len(run)
                fence_depth = quote_depth
                fence_list_indent = list_for_fence
                fence_start = offset
        offset += len(line)
    if fence_char is not None:
        ranges.append((fence_start, len(text)))
    return ranges


def _strip_quote_prefixes(content: str, limit: int | None = None) -> tuple[int, str]:
    depth = 0
    rest = content
    while limit is None or depth < limit:
        match = _QUOTE_MARKER.match(rest)
        if match is None:
            break
        rest = rest[match.end() :]
        depth += 1
    return depth, rest


def _leading_spaces(text: str) -> int:
    return len(text) - len(text.lstrip(" "))


def _fence_inside_line(
    content: str,
    *,
    fence_char: str,
    fence_length: int,
    fence_depth: int,
    fence_list_indent: int,
) -> tuple[bool, bool]:
    """Whether a line ends the fence's container or closes the fence."""

    depth, rest = _strip_quote_prefixes(content, fence_depth)
    if depth < fence_depth:
        return True, False
    if fence_list_indent:
        if not rest.strip():
            return False, False
        if _leading_spaces(rest) < fence_list_indent:
            return True, False
        rest = rest[fence_list_indent:]
    match = _FENCE.match(rest)
    if match is None:
        return False, False
    run = match.group(1)
    if run[0] == fence_char and len(run) >= fence_length and not match.group(2).strip():
        return False, True
    return False, False


def _transform_segment(
    segment: str, *, repository_url: str | None, commit: str
) -> tuple[str, str, bool]:
    linked_parts: list[str] = []
    plain_parts: list[str] = []
    found = False
    index = 0
    length = len(segment)
    budget = [max(4_096, length * 8)]
    while index < length:
        if budget[0] <= 0:
            linked, plain, fallback_found = _fallback_transform(
                segment[index:], repository_url=repository_url, commit=commit
            )
            linked_parts.append(linked)
            plain_parts.append(plain)
            found = found or fallback_found
            break
        char = segment[index]
        if char == "\\" and index + 1 < length:
            pair = segment[index : index + 2]
            linked_parts.append(pair)
            plain_parts.append(pair)
            index += 2
            continue
        if char == "`":
            end_index = _inline_code_end(segment, index, budget)
            if budget[0] <= 0:
                linked, plain, fallback_found = _fallback_transform(
                    segment[index:], repository_url=repository_url, commit=commit
                )
                linked_parts.append(linked)
                plain_parts.append(plain)
                found = found or fallback_found
                break
            unchanged = segment[index:end_index]
            linked_parts.append(unchanged)
            plain_parts.append(unchanged)
            index = end_index
            continue
        if char == "<":
            match = _AUTOLINK.match(segment, index)
            if match is not None:
                unchanged = segment[index : match.end()]
                linked_parts.append(unchanged)
                plain_parts.append(unchanged)
                index = match.end()
                continue
        if char == "[":
            parsed = _parse_link(segment, index, budget)
            if budget[0] <= 0:
                linked, plain, fallback_found = _fallback_transform(
                    segment[index:], repository_url=repository_url, commit=commit
                )
                linked_parts.append(linked)
                plain_parts.append(plain)
                found = found or fallback_found
                break
            if parsed is not None:
                end_index, words, target = parsed
                if target.startswith("code:"):
                    found = True
                    linked_parts.append(
                        _render_reference(
                            words,
                            target,
                            repository_url=repository_url,
                            commit=commit,
                        )
                        or words
                    )
                    plain_parts.append(words)
                    index = end_index
                    continue
                unchanged = segment[index:end_index]
                linked_parts.append(unchanged)
                plain_parts.append(unchanged)
                index = end_index
                continue
        linked_parts.append(char)
        plain_parts.append(char)
        index += 1
    return "".join(linked_parts), "".join(plain_parts), found


def _quoted_title_ranges(segment: str) -> list[tuple[int, int]]:
    """Spans of quoted titles in ordinary Markdown links, for fallback protection."""

    ranges: list[tuple[int, int]] = []
    length = len(segment)
    target_start = -1
    depth = 0
    quote: str | None = None
    quote_start = 0
    in_angle = False
    index = 0
    while index < length:
        if quote is not None:
            char = segment[index]
            if char == "\\" and index + 1 < length:
                index += 2
                continue
            if char == quote:
                ranges.append((quote_start, index + 1))
                quote = None
            index += 1
            continue
        if segment.startswith("](", index):
            target_start = index + 2
            depth = 1
            in_angle = False
            index += 2
            continue
        if target_start < 0:
            index += 1
            continue
        char = segment[index]
        if char == "\\" and index + 1 < length:
            index += 2
            continue
        if in_angle:
            if char == ">":
                in_angle = False
            index += 1
            continue
        if char in "\"'" and (index == target_start or segment[index - 1].isspace()):
            quote = char
            quote_start = index
            index += 1
            continue
        if char == "<" and (index == target_start or segment[index - 1].isspace()):
            in_angle = True
            index += 1
            continue
        if char == "(":
            depth += 1
        elif char == ")":
            depth -= 1
            if depth == 0:
                target_start = -1
        index += 1
    return ranges


def _fallback_transform(
    segment: str, *, repository_url: str | None, commit: str
) -> tuple[str, str, bool]:
    """Linear conversion used once the main scanner's work budget is spent.

    It still finds every reference in the remaining text, including references
    after malformed Markdown, without rescanning quadratic amounts of text.
    """

    title_ranges = _quoted_title_ranges(segment)
    title_starts = [start for start, _ in title_ranges]
    title_ends = [end for _, end in title_ranges]
    events: list[tuple[int, int, str, str]] = []
    opens = [index for index, char in enumerate(segment) if char == "["]
    closes = [index for index, char in enumerate(segment) if char == "]"]
    parens = [index for index, char in enumerate(segment) if char == ")"]
    newlines = [index for index, char in enumerate(segment) if char == "\n"]
    search = 0
    while True:
        separator = segment.find("](code:", search)
        if separator == -1:
            break
        open_index = bisect_left(opens, separator) - 1
        paren_index = bisect_left(parens, separator + 2)
        if paren_index >= len(parens):
            break
        if open_index < 0:
            search = separator + 1
            continue
        start = opens[open_index]
        close_index = bisect_left(closes, start + 1)
        newline_index = bisect_left(newlines, start + 1)
        if (
            close_index < len(closes)
            and closes[close_index] < separator
            or newline_index < len(newlines)
            and newlines[newline_index] < separator
        ):
            search = separator + 1
            continue
        title_index = bisect_right(title_starts, start) - 1
        if title_index >= 0 and start < title_ends[title_index]:
            search = separator + 1
            continue
        target_end = parens[paren_index]
        events.append(
            (
                start,
                target_end + 1,
                segment[start + 1 : separator],
                segment[separator + 2 : target_end],
            )
        )
        search = target_end + 1

    events.sort(key=lambda event: event[0])
    linked_parts: list[str] = []
    plain_parts: list[str] = []
    cursor = 0
    for start, end, words, target in events:
        linked_parts.append(segment[cursor:start])
        plain_parts.append(segment[cursor:start])
        rendered = _render_reference(words, target, repository_url=repository_url, commit=commit)
        linked_parts.append(rendered or words)
        plain_parts.append(words)
        cursor = end
    linked_parts.append(segment[cursor:])
    plain_parts.append(segment[cursor:])
    return "".join(linked_parts), "".join(plain_parts), bool(events)


def _inline_code_end(segment: str, start: int, budget: list[int]) -> int:
    length = len(segment)
    run_end = start
    while run_end < length and segment[run_end] == "`":
        budget[0] -= 1
        run_end += 1
    run_length = run_end - start
    search = run_end
    while search < length:
        budget[0] -= 1
        if budget[0] <= 0:
            return run_end
        if segment[search] == "`":
            closing_end = search
            while closing_end < length and segment[closing_end] == "`":
                budget[0] -= 1
                closing_end += 1
            if closing_end - search == run_length:
                return closing_end
            search = closing_end
        else:
            search += 1
    return run_end


def _parse_link(segment: str, start: int, budget: list[int]) -> tuple[int, str, str] | None:
    length = len(segment)
    index = start + 1
    depth = 1
    while index < length:
        budget[0] -= 1
        if budget[0] <= 0:
            return None
        char = segment[index]
        if char == "\\":
            index += 2
            continue
        if char == "[":
            depth += 1
        elif char == "]":
            depth -= 1
            if depth == 0:
                break
        index += 1
    else:
        return None
    if index + 1 >= length or segment[index + 1] != "(":
        return None
    words = segment[start + 1 : index]
    target_end = _link_target_end(segment, index + 2, budget)
    if target_end is None:
        return None
    target = segment[index + 2 : target_end]
    return target_end + 1, words, target


def _link_target_end(segment: str, start: int, budget: list[int]) -> int | None:
    length = len(segment)
    index = start
    depth = 1
    quote: str | None = None
    in_angle = False
    while index < length:
        budget[0] -= 1
        if budget[0] <= 0:
            return None
        char = segment[index]
        if char == "\\" and index + 1 < length:
            index += 2
            continue
        if in_angle:
            if char == ">":
                in_angle = False
            index += 1
            continue
        if quote is not None:
            if char == quote:
                quote = None
            index += 1
            continue
        if char in "\"'" and (index == start or segment[index - 1].isspace()):
            quote = char
            index += 1
            continue
        if char == "<" and (index == start or segment[index - 1].isspace()):
            in_angle = True
            index += 1
            continue
        if char == "(":
            depth += 1
        elif char == ")":
            depth -= 1
            if depth == 0:
                return index
        index += 1
    return None


def _render_reference(
    words: str, target: str, *, repository_url: str | None, commit: str
) -> str | None:
    if not repository_url or not commit:
        return None
    match = _REFERENCE.fullmatch(target)
    if match is None:
        return None
    path, first_raw, last_raw = match.group(1), match.group(2), match.group(3)
    if not path or path.startswith("/"):
        return None
    if any(part in {".", ".."} for part in path.split("/")):
        return None
    first = first_raw.lstrip("0")
    if not first:
        return None
    if last_raw is None:
        fragment = f"#L{first_raw}"
    else:
        last = last_raw.lstrip("0")
        if not last or _digits_less(last, first):
            return None
        fragment = f"#L{first_raw}-L{last_raw}"
    encoded_path = quote(path, safe="/")
    url = f"{repository_url.rstrip('/')}/blob/{commit}/{encoded_path}{fragment}"
    return f"[{words}]({url})"


def _digits_less(left: str, right: str) -> bool:
    if len(left) != len(right):
        return len(left) < len(right)
    return left < right
