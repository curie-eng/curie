"""The dark factory pull request text reference and its worked example.

Run with ``PYTHONPATH=apps/api/src python3 examples/tests/test_dark_factory_pull_request_text.py``
(the same test class is collected by ``uv run pytest -q`` in CI).
"""

from __future__ import annotations

import re
import subprocess
import tempfile
import unittest
from pathlib import Path

from curie_api.factory_decisions_section import fold_decisions_section, parse_decisions_section

ROOT = Path(__file__).resolve().parents[2]
REFERENCE = (
    ROOT
    / "examples"
    / "dark-factory"
    / "skills"
    / "implement-issue"
    / "references"
    / "pull-request-text.md"
)
PARTS = (
    "Background",
    "The problem",
    "The fix",
    "Before and after",
    "Before you merge",
)


def example_body() -> str:
    """The one full example body from the reference file."""
    text = REFERENCE.read_text(encoding="utf-8")
    blocks = re.findall(
        r"^```markdown[ \t]*\n(.*?)^```[ \t]*$",
        text,
        re.MULTILINE | re.DOTALL,
    )
    if len(blocks) != 1:
        raise AssertionError(f"expected one markdown example block, found {len(blocks)}")
    return blocks[0].rstrip("\n") + "\n"


class PullRequestTextReferenceTests(unittest.TestCase):
    def test_example_is_accepted_and_folded_under_the_technical_summary(self) -> None:
        body = example_body()

        entries = parse_decisions_section(body)
        self.assertGreaterEqual(len(entries), 1)

        folded = fold_decisions_section(body)
        first_details = folded.find("<details>")
        self.assertNotEqual(first_details, -1, f"no closed section in: {folded}")
        self.assertTrue(
            folded[first_details:].startswith("<details>\n<summary>Technical details</summary>"),
            "the outer closed section must be Technical details: "
            f"{folded[first_details:first_details + 120]}",
        )

        depth = 0
        outer_closed_at = None
        inner_opened = False
        for match in re.finditer(r"<details>|<summary>.*?</summary>|</details>", folded):
            tag = match.group(0)
            if tag == "<details>":
                depth += 1
                if depth == 2:
                    inner_opened = True
            elif tag == "</details>":
                self.assertGreater(depth, 0, f"closing </details> before its <details>: {folded}")
                depth -= 1
                if depth == 0 and outer_closed_at is None:
                    outer_closed_at = match.start()
            elif depth == 1 and outer_closed_at is None:
                summary = tag[len("<summary>") : -len("</summary>")]
                self.assertEqual(summary, "Technical details")
        self.assertEqual(depth, 0, f"unclosed <details> in: {folded}")
        self.assertIsNotNone(outer_closed_at, f"outer <details> never closed: {folded}")
        assert outer_closed_at is not None
        self.assertEqual(
            folded[outer_closed_at + len("</details>") :].strip(),
            "",
            "the outer Technical details block must close at the end of the body",
        )
        self.assertTrue(inner_opened, "the Decisions fold must be nested inside Technical details")

    def test_example_follows_the_visible_top_rules_and_pr_body_guard(self) -> None:
        body = example_body()
        closing = re.search(r"^Closes #[0-9]+$", body, re.MULTILINE)
        self.assertIsNotNone(closing, "the body needs a Closes #<number> line")
        assert closing is not None
        top = body[: closing.start()]
        self.assertNotIn("<details>", body[: closing.end()])
        self.assertTrue(top.startswith("**Background.** "), "the body must start with Background")

        positions = []
        for part in PARTS:
            match = re.search(rf"^\*\*{re.escape(part)}\.\*\* \S", top, re.MULTILINE)
            self.assertIsNotNone(match, f"missing visible part: {part}")
            assert match is not None
            positions.append(match.start())
        self.assertEqual(positions, sorted(positions), "the five parts are out of order")

        self.assertLessEqual(len(top.split()), 170, f"visible top is too long:\n{top}")
        self.assertNotIn("`", top, "the visible top must not contain a code span")
        self.assertNotIn("<details>", top, "the visible top must not be inside a closed section")
        self.assertRegex(
            top, r"\*\*Before you merge\.\*\* Risk: (?:low|medium|high|not graded)\."
        )

        with tempfile.TemporaryDirectory() as temp_dir:
            body_file = Path(temp_dir) / "body.md"
            body_file.write_text(body, encoding="utf-8")
            done = subprocess.run(
                ["bash", str(ROOT / "scripts" / "check-pr-body.sh"), str(body_file)],
                capture_output=True,
                text=True,
                check=False,
            )
        self.assertEqual(done.returncode, 0, done.stdout + done.stderr)
        self.assertIn("passed", done.stdout)


if __name__ == "__main__":
    unittest.main(verbosity=2)
