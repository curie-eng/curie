"""Check the synthetic flow picture example in the ticket picture reference."""

import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
REFERENCE = (
    ROOT
    / "examples/dark-factory/preparation/skills/prepare-factory-ticket"
    / "references/ticket-picture.md"
)

NODE = r'[A-Za-z][A-Za-z0-9_]*(?:\[[^\[\]]*\]|\{[^{}]*\})?'
EDGE = re.compile(rf"^\s*({NODE})\s*-->\s*(?:\|[^|]*\|\s*)?({NODE})\s*$")
BOX = re.compile(r"\b([A-Za-z][A-Za-z0-9_]*)\s*(\[[^\[\]]*\]|\{[^{}]*\})")
CLASS_DEF = re.compile(r"^classDef\s+\S+\s+\S+$")
CLASS = re.compile(r"^class\s+[A-Za-z][A-Za-z0-9_]*(?:,[A-Za-z][A-Za-z0-9_]*)*\s+\S+$")
CAPTION = re.compile(
    r"^Sketch\. The numbers match the list below\. If they differ, the list is right\."
    r"(?: Green is new\.)?"
    r"(?: Not shown: \d+[^.\n]*\.)?"
    r"$"
)


def example_part() -> str:
    text = REFERENCE.read_text(encoding="utf-8")
    blocks = re.findall(r"````markdown\n(.*?)\n````", text, re.DOTALL)
    assert len(blocks) == 1, "expected exactly one example"
    return blocks[0]


def mermaid_block(example: str) -> tuple[int, int, str]:
    blocks = list(re.finditer(r"```mermaid\n(.*?)\n```", example, re.DOTALL))
    assert len(blocks) == 1, "expected exactly one mermaid flowchart"
    match = blocks[0]
    return match.start(), match.end(), match.group(1)


def caption_below(example: str, end: int) -> str:
    return example[end:].lstrip("\n").splitlines()[0].strip()


def node_id(token: str) -> str:
    match = re.match(r"[A-Za-z][A-Za-z0-9_]*", token.strip())
    assert match is not None, token
    return match.group(0)


def boxes(diagram: str) -> dict[str, str]:
    """Return each box id and label for the small flowchart used in the example."""
    lines = diagram.splitlines()
    assert lines and re.fullmatch(r"flowchart\s+\S+", lines[0].strip()), "expected flowchart"
    found: dict[str, str] = {}
    endpoints: set[str] = set()
    for line in lines[1:]:
        stripped = line.strip()
        if not stripped:
            continue
        edge = EDGE.match(line)
        if edge or CLASS_DEF.match(stripped) or CLASS.match(stripped):
            if edge:
                endpoints.update({node_id(edge.group(1)), node_id(edge.group(2))})
            for name, shape in BOX.findall(line):
                inner = shape[1:-1].strip()
                if inner.startswith('"') and inner.endswith('"'):
                    inner = inner[1:-1]
                found[name] = inner
            continue
        raise AssertionError(f"unrecognized diagram line: {stripped}")
    missing = sorted(endpoints - set(found))
    assert not missing, f"edge endpoints without a box: {missing}"
    return found


def test_example_has_one_flowchart_before_the_list() -> None:
    example = example_part()
    _, end, diagram = mermaid_block(example)
    found = boxes(diagram)
    assert 1 <= len(found) <= 6, f"expected 1 to 6 boxes, found {sorted(found)}"

    first_item = re.search(r"^\d+\. ", example, re.MULTILINE)
    assert first_item is not None, "expected a numbered list"
    assert end <= first_item.start(), "flowchart must be before the numbered list"

    caption = caption_below(example, end)
    assert CAPTION.fullmatch(caption), caption


def box_criterion_numbers(found: dict[str, str]) -> set[str]:
    numbers: set[str] = set()
    for label in found.values():
        match = re.match(r"^\s*(?:<b>\s*(\d+)\s*</b>|(\d+)\b)", label)
        if match:
            numbers.add(match.group(1) or match.group(2))
    return numbers


def omitted_criterion_numbers(caption: str) -> set[str]:
    match = re.search(r"Not shown:\s*(\d+)", caption)
    return {match.group(1)} if match else set()


def test_example_numbers_match_the_list() -> None:
    example = example_part()
    _, end, diagram = mermaid_block(example)
    found = boxes(diagram)

    listed = set(re.findall(r"^(\d+)\. ", example, re.MULTILINE))
    assert listed, "expected numbered criteria"

    boxed = box_criterion_numbers(found)
    assert boxed, "expected a numbered box"

    caption = caption_below(example, end)
    not_shown = omitted_criterion_numbers(caption)

    assert listed <= boxed | not_shown, sorted(listed - (boxed | not_shown))
    assert boxed <= listed, sorted(boxed - listed)
    assert not_shown <= listed, sorted(not_shown - listed)
