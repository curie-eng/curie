"""Check the synthetic factory-ticket example in the ticket text reference."""

import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
REFERENCE = (
    ROOT
    / "examples/dark-factory/preparation/skills/prepare-factory-ticket"
    / "references/ticket-text.md"
)
REQUIRED_HEADINGS = [
    "Problem",
    "Base",
    "Blocked by",
    "Decisions",
    "Preconditions",
    "Acceptance criteria",
    "Out of scope",
]


def example_ticket() -> str:
    text = REFERENCE.read_text(encoding="utf-8")
    blocks = re.findall(r"```markdown\n(.*?)\n```", text, re.DOTALL)
    assert len(blocks) == 1, "expected exactly one full ticket example"
    return blocks[0]


def example_headings(example: str) -> list[tuple[int, int, str]]:
    # Required headings may be Markdown level 2 or 3, with leading spaces.
    headings = []
    for index, line in enumerate(example.splitlines()):
        stripped = line.lstrip()
        if stripped.startswith("### "):
            headings.append((index, 3, stripped[4:].strip()))
        elif stripped.startswith("## "):
            headings.append((index, 2, stripped[3:].strip()))
    return headings


def section_lines(
    lines: list[str], headings: list[tuple[int, int, str]], name: str
) -> list[str]:
    wanted = name.casefold()
    for position, (index, _level, heading) in enumerate(headings):
        if heading.casefold() != wanted:
            continue
        end = headings[position + 1][0] if position + 1 < len(headings) else len(lines)
        return lines[index + 1 : end]
    raise AssertionError(f"missing heading: {name}")


def field_values(text: str, label: str) -> list[str]:
    values = []
    for line in text.splitlines():
        stripped = line.strip()
        for prefix in (label, f"**{label}**"):
            if stripped.startswith(prefix):
                values.append(stripped[len(prefix) :].strip())
    return values


def test_example_follows_ticket_text_rules() -> None:
    example = example_ticket()
    lines = example.splitlines()
    headings = example_headings(example)
    assert [heading.casefold() for _, _, heading in headings[:2]] == [
        "in short",
        "what to build",
    ]

    in_short = "\n".join(section_lines(lines, headings, "In short"))
    assert len(in_short.split()) <= 110
    assert in_short.count("Example:") == 1
    assert "`" not in in_short
    assert "<details" not in example.lower()
    assert "</details" not in example.lower()


def test_example_contract_has_required_headings_and_verification_fields() -> None:
    example = example_ticket()
    lines = example.splitlines()
    headings = example_headings(example)
    names = [heading.casefold() for _, _, heading in headings]
    for heading in REQUIRED_HEADINGS:
        assert names.count(heading.casefold()) == 1, heading

    criteria = "\n".join(section_lines(lines, headings, "Acceptance criteria"))
    items: list[list[str]] = []
    current: list[str] | None = None
    for line in criteria.splitlines():
        if re.match(r"^\d+\. ", line):
            if current is not None:
                items.append(current)
            current = [line]
        elif current is not None:
            current.append(line)
    if current is not None:
        items.append(current)
    assert items, "expected at least one numbered acceptance criterion"

    for item in items:
        text = "\n".join(item)
        for label in ("Verified by:", "Runs in:"):
            values = field_values(text, label)
            assert len(values) == 1, (label, text)
            assert values[0], (label, text)
