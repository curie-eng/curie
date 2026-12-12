"""The factory publication Decisions section grammar, shared by bundle consumers."""

from __future__ import annotations

from typing import Any

NONE_DECLARATION = "None: the change follows directly from the acceptance criteria."
# A line that is exactly this ends the section, as the next `## ` heading does. The
# platform writes it before the lines it adds after the agent's text, so those
# lines do not join a Decisions section the agent left last.
SECTION_END = "---"
# The section's nonblank lines may hold at most this many characters in total.
# The cap is checked before any entry is parsed, so a body of any size is
# decided in time linear in its length.
MAX_SECTION_CHARACTERS = 7000
_SOURCES = ("plan", "plan review", "diff review")
_REJECTED = ". Rejected: "
_BECAUSE = ", because "
_EVIDENCE = ") Evidence: "
# A line citing an answer given on the ticket. It is not a numbered decision, so it
# does not count toward the seven, and one line records each answer relied on.
CITATION_PREFIX = "Answered on the ticket by "


def _source_marker(line: str, start: int) -> tuple[int, int, str] | None:
    """The earliest `. (<source>) Evidence: ` at or after ``start``: its index,
    the index just past it, and the source."""
    found: tuple[int, int, str] | None = None
    for source in _SOURCES:
        marker = f". ({source}{_EVIDENCE}"
        index = line.find(marker, start)
        if index != -1 and (found is None or index < found[0]):
            found = (index, index + len(marker), source)
    return found


def _parse_entry(line: str) -> dict[str, Any] | None:
    """One `n. <choice>. Rejected: <alternative>, because <reason>. (<source>)
    Evidence: <evidence>.` line, or None when it does not have that shape.

    Each separator is the earliest one that leaves at least one character in
    the field before it, which is the reading a lazy match would take."""
    if len(line) < 3 or line[0] not in "1234567" or line[1:3] != ". ":
        return None
    choice_start = 3
    rejected = line.find(_REJECTED, choice_start + 1)
    if rejected == -1:
        return None
    alternative_start = rejected + len(_REJECTED)
    because = line.find(_BECAUSE, alternative_start + 1)
    if because == -1:
        return None
    reason_start = because + len(_BECAUSE)
    marker = _source_marker(line, reason_start + 1)
    if marker is None:
        return None
    reason_end, evidence_start, source = marker
    if not line.endswith(".") or len(line) - 1 <= evidence_start:
        return None
    return {
        "n": int(line[0]),
        "choice": line[choice_start:rejected],
        "rejected": line[alternative_start:because],
        "reason": line[reason_start:reason_end],
        "source": source,
        "evidence": line[evidence_start:-1],
    }


def parse_decisions_section(body: object) -> list[dict[str, Any]]:
    """Parse the publication body's Decisions section, rejecting malformed records."""
    if not isinstance(body, str):
        raise ValueError("the body must be text")
    lines = body.splitlines()
    headings = [index for index, line in enumerate(lines) if line == "## Decisions"]
    if len(headings) != 1:
        raise ValueError("exactly one heading line must be ## Decisions")
    section = []
    citations = 0
    size = 0
    for line in lines[headings[0] + 1 :]:
        if line.startswith("## ") or line == SECTION_END:
            break
        if line in ("<details>", "</details>") or (
            line.startswith("<summary>") and line.endswith("</summary>")
        ):
            continue
        if line.strip():
            size += len(line)
            if size > MAX_SECTION_CHARACTERS:
                raise ValueError(
                    f"the Decisions section must be at most {MAX_SECTION_CHARACTERS} characters"
                )
            if line.startswith(CITATION_PREFIX) and line[len(CITATION_PREFIX) :].strip():
                citations += 1
            else:
                section.append(line)
    if section == [NONE_DECLARATION] and not citations:
        return []
    if not section and citations:
        return []
    if not 1 <= len(section) <= 7:
        raise ValueError("record one to seven decisions, or the sole None declaration")
    entries: list[dict[str, Any]] = []
    for number, line in enumerate(section, 1):
        entry = _parse_entry(line)
        if entry is None:
            raise ValueError("each numbered decision must follow the required single-line grammar")
        if entry["n"] != number:
            raise ValueError("decision numbers must be contiguous from 1")
        if any(not entry[field].strip() for field in ("choice", "rejected", "reason", "evidence")):
            raise ValueError("choice, rejected alternative, reason and evidence must be nonblank")
        entries.append(entry)
    return entries


def fold_decisions_section(body: str) -> str:
    """Fold a valid nonempty record while retaining the agent's surrounding text."""
    try:
        entries = parse_decisions_section(body)
    except ValueError:
        return body
    if not entries:
        return body

    count = len(entries)
    noun = "call" if count == 1 else "calls"
    summary = f"<summary>{count} {noun} I made on my own</summary>"
    lines = body.splitlines()
    physical_lines = body.splitlines(keepends=True)
    heading_index = lines.index("## Decisions")
    start = sum(len(line) for line in physical_lines[:heading_index])
    prefix = body[:start]
    if (
        heading_index >= 3
        and lines[heading_index - 3] == "<details>"
        and lines[heading_index - 2].startswith("<summary>")
        and lines[heading_index - 2].endswith("</summary>")
        and lines[heading_index - 1] == ""
    ):
        summary_index = heading_index - 2
        summary_start = sum(len(line) for line in physical_lines[:summary_index])
        summary_end = summary_start + len(lines[summary_index])
        return body[:summary_start] + summary + body[summary_end:]
    end_index = next(
        (
            index
            for index in range(heading_index + 1, len(lines))
            if lines[index].startswith("## ") or lines[index] in ("---", "</details>")
        ),
        len(lines),
    )
    end = sum(len(line) for line in physical_lines[:end_index])
    section = body[start:end]
    newline = "\r\n" if "\r\n" in section else "\n"
    if not section.endswith(newline):
        section += newline
    if not section.endswith(newline * 2):
        section += newline
    suffix = newline * 2 if end < len(body) else ""
    return prefix + "<details>\n" + summary + "\n\n" + section + "</details>" + suffix + body[end:]
