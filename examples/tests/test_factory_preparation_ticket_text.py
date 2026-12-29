"""Check the full synthetic factory-ticket example in the preparation reference."""

import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
REFERENCE = (
    ROOT
    / "examples/dark-factory/preparation/skills/prepare-factory-ticket"
    / "references/specification.md"
)
PLAIN_TOP_HEADINGS = [
    "## Background",
    "## The problem",
    "## It's done when…",
    "## Not part of this",
]
REQUIRED_HEADINGS = [
    "Problem",
    "Base",
    "Blocked by",
    "Decisions",
    "Preconditions",
    "Acceptance criteria",
    "Out of scope",
]
ALLOWED_CONFIDENCE = {"seen", "read in the code", "reported", "not checked"}


def example_ticket() -> str:
    text = REFERENCE.read_text(encoding="utf-8")
    blocks = re.findall(r"```markdown\n(.*?)\n```", text, re.DOTALL)
    examples = [
        block
        for block in blocks
        if "<summary>Technical details for the factory</summary>" in block
    ]
    assert len(examples) == 1, "expected exactly one full ticket example"
    return examples[0]


def test_plain_top_follows_the_ticket_rules() -> None:
    example = example_ticket()
    before_details = example.split("<details>", 1)[0]
    headings = [
        line.strip() for line in before_details.splitlines() if line.startswith("## ")
    ]
    assert headings == PLAIN_TOP_HEADINGS
    assert len(re.findall(r"\S+", before_details)) <= 200
    assert "`" not in before_details
    assert example.count("<details>") == 1
    assert example.count("</details>") == 1
    assert example.index("<details>") < example.index("</details>")


def test_contract_has_every_required_heading_and_verification_fields() -> None:
    example = example_ticket()
    start = example.index("<details>")
    end = example.index("</details>")
    contract = example[start:end]
    lines = contract.splitlines()
    for heading in REQUIRED_HEADINGS:
        assert lines.count(f"## {heading}") == 1, heading
    section = contract.split("## Acceptance criteria", 1)[1].split("\n## ", 1)[0]
    items: list[list[str]] = []
    current: list[str] | None = None
    for line in section.splitlines():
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
            matches = re.findall(rf"^   {label}(.*)$", text, re.MULTILINE)
            assert len(matches) == 1, (label, text)
            assert matches[0].strip(), (label, text)


def test_story_starts_with_example_and_facts_have_sources() -> None:
    example = example_ticket()
    problem = example.split("## The problem", 1)[1].split("\n## ", 1)[0]
    story_lines = [line.strip() for line in problem.splitlines() if line.strip()]
    assert story_lines and story_lines[0].startswith("Example:")
    table_section = example.split("## Where each fact comes from", 1)[1].split(
        "</details>", 1
    )[0]
    table_lines = [
        line.strip()
        for line in table_section.splitlines()
        if line.strip().startswith("|")
    ]
    assert len(table_lines) >= 3, "expected a header and at least one fact row"
    for line in table_lines[2:]:
        cells = [cell.strip() for cell in line.strip("|").split("|")]
        assert len(cells) == 3, line
        fact, source, confidence = cells
        assert fact, line
        assert source, line
        assert confidence in ALLOWED_CONFIDENCE, line
