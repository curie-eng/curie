"""The worked example in the dark factory's pull request text reference (#6498).

The example is what a run copies, so it has to survive the code that reads a
pull request body and follow the rules the same file states. These checks read
that one example; they are not a Markdown parser for other layouts.
"""

from __future__ import annotations

import importlib.util
import re
import subprocess
import sys
from pathlib import Path

import pytest
from curie_api.factory_decisions_section import fold_decisions_section, parse_decisions_section

ROOT = Path(__file__).resolve().parents[2]
REFERENCE = ROOT / "examples/dark-factory/skills/implement-issue/references/pull-request-text.md"
VISIBLE = [
    "In short",
    "Decided without asking",
    "What changed",
    "How it was built",
    "What was tested",
    "Before you merge",
]
CLOSED = ["Acceptance criteria", "Decisions", "Reviews", "Merge risk", "Checks"]


@pytest.fixture(scope="module")
def example() -> str:
    """The body in the reference's one ``markdown`` block.

    The block has a longer fence, because the body holds ``mermaid`` blocks.
    """
    text = REFERENCE.read_text(encoding="utf-8")
    blocks = re.findall(r"^````markdown\n(.*?)^````$", text, re.MULTILINE | re.DOTALL)
    assert len(blocks) == 1
    return str(blocks[0])


@pytest.fixture(scope="module")
def visible(example: str) -> str:
    """What a reader sees without opening the closed section."""
    return example.split("<details>", 1)[0]


def headings(text: str) -> list[str]:
    return re.findall(r"^## (.+)$", text, re.MULTILINE)


def section(text: str, name: str) -> str:
    return text.split(f"\n## {name}\n", 1)[1].split("\n## ", 1)[0]


def without_diagrams(text: str) -> str:
    return re.sub(r"^```mermaid\n.*?^```$", "", text, flags=re.MULTILINE | re.DOTALL)


def test_the_example_keeps_its_closed_section_after_the_decisions_fold(example: str) -> None:
    assert parse_decisions_section(example)

    folded = fold_decisions_section(example)
    # The fold ran, and it did not rename the outer section.
    assert folded != example
    assert re.findall(r"^<summary>(.*)</summary>$", folded, re.MULTILINE)[0] == "Technical details"
    depths = [0]
    for tag in re.findall(r"^</?details>$", folded, re.MULTILINE):
        depths.append(depths[-1] + (1 if tag == "<details>" else -1))
    assert min(depths) == 0
    assert max(depths) == 2
    assert depths[-1] == 0
    assert folded.rstrip().endswith("</details>")


def test_the_example_has_its_sections_in_order(example: str, visible: str) -> None:
    assert [name for name in headings(f"\n{visible}") if name in VISIBLE] == VISIBLE
    assert headings(example.split("<details>", 1)[1]) == CLOSED
    assert re.search(r"^Closes #\d+$", visible, re.MULTILINE)


def test_the_example_stays_short_and_plain(visible: str) -> None:
    in_short = section(f"\n{visible}", "In short")
    assert len(in_short.split()) <= 110
    assert in_short.count("Example:") == 1
    assert "`" not in in_short
    assert len(without_diagrams(visible).split()) <= 700


def test_the_example_shows_the_parts_and_one_request(visible: str) -> None:
    built = section(visible, "How it was built")
    assert re.findall(r"^```mermaid\n(\w+)", built, re.MULTILINE) == [
        "flowchart",
        "sequenceDiagram",
    ]
    assert visible.count("```mermaid") == 2


def test_the_example_says_what_was_tested(visible: str) -> None:
    tested = section(visible, "What was tested")
    rows = [
        [cell.strip() for cell in line.strip("|").split("|")]
        for line in tested.splitlines()
        if line.startswith("|")
    ]
    assert rows[0] == ["What we tried", "What should happen", "Result"]
    results = [row[2] for row in rows[2:]]
    assert 1 <= len(results) <= 8
    assert all(re.match(r"(Passed|Failed|Not run)\b", result) for result in results)
    assert re.search(r"^Real use: ", tested, re.MULTILINE)


def test_a_line_for_the_repositorys_checks_is_one_that_they_can_read() -> None:
    """The guard of this repository reads the line exactly as the reference shows it."""
    guard = ROOT / "tools/fix-pin-ci/check.py"
    spec = importlib.util.spec_from_file_location("fix_pin_guard_for_reference", guard)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    text = REFERENCE.read_text(encoding="utf-8")
    (shown,) = [b for b in re.findall(r"^```text\n(.*?)^```$", text, re.M | re.S) if "Fix pin" in b]

    declared = module._declaration(shown)
    assert declared.selector == "apps/api/tests/test_export.py::test_export_limit"

    (line,) = [line for line in shown.splitlines() if "Fix pin" in line]
    for wrapped in (f"- {line}", f"`{line}`", f"- `{line}`", f"  {line}"):
        with pytest.raises(ValueError):
            module._declaration(shown.replace(line, wrapped))


def test_the_example_keeps_a_checked_line_plain(example: str) -> None:
    assert re.search(r"\n\nRelease note: [^\n]+\n\n", example)


def test_the_example_passes_the_pull_request_body_check(example: str, tmp_path: Path) -> None:
    body = tmp_path / "body.md"
    body.write_text(example, encoding="utf-8")
    done = subprocess.run(
        ["bash", str(ROOT / "scripts/check-pr-body.sh"), str(body)],
        capture_output=True,
        text=True,
        check=False,
    )
    assert done.returncode == 0, done.stdout + done.stderr
