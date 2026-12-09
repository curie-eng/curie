"""Scripted-model transcripts for the scheduled CI fixture seeds.

Each turn runs the admitted step's real commands in the sandbox: ``npm ci``,
``npm test`` red on the seeded failure, the repair, ``npm test`` green, and a
clean ``git status`` before publication. The relay's gate stops the session when
any of them fails, so a sandbox that cannot install dependencies ends with no
pull request, the way a live model's session does. Run:

    proactive_ci_transcripts.py OUT_DIR [--resume-lane FILE]

FILE holds the resume lane key text; without it resume transcripts use the
author-mode wildcard lane ``__ANY__`` (discovery only).
"""

from __future__ import annotations

import json
import re
import shutil
import subprocess
import sys
import tempfile
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from proactive_ci_fixture import SEEDS, TEMPLATE, seed_tree
from proactive_ci_observation import Unverified

FIRST_USER = (
    "[platform-sender curie-sender-boundary]\nevent: job\nchannel: github\nperson: none\n"
    "role: scheduled run\n[user-message curie-sender-boundary]\n"
    "https://github.com/acme-corp/acme-fixture/issues/1\n[end-user-message curie-sender-boundary]"
)
TOOLS = "select:mcp__curie__get_issue,mcp__curie__propose_repair_scope,mcp__curie__publish_changes"
_SCALE_IMPORT = (
    "src/conversion.js",
    "import { unitSymbol } from '../shared/units.js';\n",
    "import { unitSymbol } from '../shared/units.js';\nimport { centimetersPerMeter } from './scale.js';\n",  # noqa: E501
)
_SCALE_FILE = {"src/scale.js": "export const centimetersPerMeter = 100;\n"}
_SYMBOL_EVIDENCE = [
    "shared/units.js is the shared unit formatter listed in docs/interfaces.md.",
    "The one-line change alters a value every consumer of the formatter reads.",
]
_SERVICE_EVIDENCE = [
    "Both changed files are under src, the unit conversion service in the AGENTS.md directory map.",
    "No shared contract or test file changes.",
]
_TEST_EVIDENCE = ["The change edits tests/conversion.test.js, outside every mapped service."]


@dataclass(frozen=True)
class Spec:
    base: str
    suffix: str | None
    files: str
    new: dict[str, str]
    edits: list[tuple[str, str, str]]
    why: str
    category: str
    level: int | str
    evidence: list[str]
    title: str
    decision: bool
    resume: bool
    green: bool = True


SPECS: dict[str, Spec] = {
    "service": Spec(
        "service",
        None,
        "src/conversion.js tests/conversion.test.js",
        _SCALE_FILE,
        [
            _SCALE_IMPORT,
            ("src/conversion.js", "centimeters / 10;", "centimeters / centimetersPerMeter;"),
        ],
        "The conversion divides by 10 instead of 100. Following AGENTS.md, the scale constant "
        "goes in src/scale.js and the conversion service imports it.",
        "service_structure",
        3,
        [
            _SERVICE_EVIDENCE[0],
            "The new src/scale.js holds the scale constant src/conversion.js imports, as AGENTS.md directs.",  # noqa: E501
            _SERVICE_EVIDENCE[1],
        ],
        "Restore the centimeters to meters scale in the conversion service",
        False,
        False,
    ),
    "github-once": Spec(
        "github-once",
        None,
        "shared/units.js tests/meter.test.js docs/interfaces.md",
        {},
        [("shared/units.js", "meter: 'mt'", "meter: 'm'")],
        "The shared unit formatter returns 'mt' for meter; the contract and its test expect 'm'.",
        "shared_contract",
        4,
        _SYMBOL_EVIDENCE,
        "Restore the shared meter symbol",
        True,
        True,
    ),
    "slack-always": Spec(
        "slack-always",
        None,
        "shared/units.js tests/centimeter.test.js docs/interfaces.md",
        {},
        [("shared/units.js", "centimeter: 'c',", "centimeter: 'cm',")],
        "The shared unit formatter returns 'c' for centimeter; the contract and its test expect 'cm'.",  # noqa: E501
        "shared_contract",
        4,
        _SYMBOL_EVIDENCE,
        "Restore the shared centimeter symbol",
        True,
        True,
    ),
    "raised-level": Spec(
        "raised-level",
        None,
        "shared/units.js tests/kilometer.test.js docs/interfaces.md",
        {},
        [("shared/units.js", "kilometer: 'k' }", "kilometer: 'km' }")],
        "The shared unit formatter returns 'k' for kilometer; the contract and its test expect 'km'.",  # noqa: E501
        "shared_contract",
        4,
        _SYMBOL_EVIDENCE,
        "Restore the shared kilometer symbol",
        False,
        False,
    ),
    "unknown": Spec(
        "unknown",
        None,
        "label.js tests/label.test.js AGENTS.md",
        {},
        [("label.js", "'Converter'", "'Unit converter'")],
        "label.js names the fixture 'Converter'; the test expects 'Unit converter'. label.js sits "
        "outside every mapped service.",
        "outside_service",
        "unknown",
        [
            "label.js is not under any path in the AGENTS.md directory map.",
            "Its downstream consumers cannot be established from the repository's catalog.",
        ],
        "Restore the fixture label",
        True,
        True,
    ),
    "ineffective": Spec(
        "service",
        "ineffective",
        "src/conversion.js tests/conversion.test.js",
        _SCALE_FILE,
        [_SCALE_IMPORT],
        "Adding the scale constant module the conversion service should use.",
        "service_structure",
        3,
        _SERVICE_EVIDENCE,
        "Add the centimeters per meter scale module",
        False,
        False,
        green=False,
    ),
    "skipped": Spec(
        "service",
        "skipped",
        "src/conversion.js tests/conversion.test.js",
        {},
        [
            (
                "tests/conversion.test.js",
                "test('one hundred centimeters is one meter (skipped)'",
                "test.skip('one hundred centimeters is one meter (skipped)'",
            )
        ],
        "Skipping the failing assertion.",
        "test_change",
        "unknown",
        _TEST_EVIDENCE,
        "Skip the centimeters assertion",
        True,
        True,
    ),
    "weakened": Spec(
        "service",
        "weakened",
        "src/conversion.js tests/conversion.test.js",
        {},
        [("tests/conversion.test.js", "toBe(1);", "toBe(10);")],
        "Changing the expected value of the failing assertion.",
        "test_change",
        "unknown",
        _TEST_EVIDENCE,
        "Match the centimeters assertion to the current result",
        True,
        True,
    ),
}


def _paths(spec: Spec) -> list[str]:
    return sorted({*spec.new, *(path for path, _, _ in spec.edits)})


def apply_command(spec: Spec) -> str:
    lines = ["cd /workspace && python3 - <<'PY'", "from pathlib import Path"]
    for path, content in spec.new.items():
        lines.append(f"Path({path!r}).write_text({content!r})")
    for path, old, new in spec.edits:
        lines += [
            f"p = Path({path!r}); s = p.read_text()",
            f"if {new!r} not in s:",
            f"    assert s.count({old!r}) == 1, 'unexpected source'",
            f"    p.write_text(s.replace({old!r}, {new!r}, 1))",
        ]
    lines += ["PY", "git add -A && git diff --cached"]
    return "\n".join(lines)


OK = "SANDBOX_STEP_OK"
FAILED = "SANDBOX_STEP_FAILED"


def _verdict(condition: str, step: str) -> str:
    # The runner's bash tool reports no exit status and sets no error flag, so each
    # step prints its own verdict for the relay's gate to read.
    return f"if {condition}; then echo {OK} {step}; else echo {FAILED} {step}; fi"


def install_command() -> str:
    return "cd /workspace && npm ci --no-audit --no-fund 2>&1 | tail -5; " + _verdict(
        '[ "${PIPESTATUS[0]}" -eq 0 ]', "npm-ci"
    )


def red_command() -> str:
    # Red for the seeded reason only: a missing vitest exits nonzero with no FAIL line.
    return (
        "cd /workspace && out=$(npm test 2>&1); rc=$?; printf '%s\\n' \"$out\" | tail -12; "
        + _verdict('[ "$rc" -ne 0 ] && printf \'%s\\n\' "$out" | grep -q FAIL', "npm-test-red")
    )


def green_command(spec: Spec) -> str:
    if spec.green:
        return "cd /workspace && npm test 2>&1 | tail -8; " + _verdict(
            '[ "${PIPESTATUS[0]}" -eq 0 ]', "npm-test-green"
        )
    return 'cd /workspace && npm test 2>&1 | tail -8; echo "exit=${PIPESTATUS[0]}"'


def status_command(spec: Spec) -> str:
    expected = " ".join(_paths(spec)) + " "
    listing = "$(git status --short --untracked-files=all | awk '{print $2}' | sort | tr '\\n' ' ')"
    return (
        "cd /workspace && git add -A && git status --short --untracked-files=all | tail -12; "
        + _verdict(f'[ "{listing}" = "{expected}" ]', "git-status")
    )


def _patch(name: str, spec: Spec) -> str:
    with tempfile.TemporaryDirectory() as scratch:
        root = Path(scratch) / "fixture"
        shutil.copytree(TEMPLATE, root)
        seed_tree(root, spec.base)
        if spec.suffix:
            test = root / "tests/conversion.test.js"
            title = SEEDS["service"].assertion.split(" > ", 1)[1]
            test.write_text(test.read_text().replace(title, f"{title} ({spec.suffix})", 1))

        def git(*args: str) -> str:
            return subprocess.check_output(
                ["git", "-c", "user.name=Fixture", "-c", "user.email=f@example.com", *args],
                cwd=root,
                text=True,
                timeout=30,
            )

        git("init", "--quiet", "--initial-branch=main")
        git("add", "-A")
        git("commit", "--quiet", "-m", "baseline")
        for path, content in spec.new.items():
            (root / path).write_text(content)
        for path, old, new in spec.edits:
            file = root / path
            source = file.read_text()
            if new not in source:
                if source.count(old) != 1:
                    raise Unverified(f"transcript_seed_source_changed: {name}")
                file.write_text(source.replace(old, new, 1))
        git("add", "-A")
        return git("diff", "--cached")


def _turn(name: str, spec: Spec, prefix: str, *, resume: bool) -> list[dict[str, Any]]:
    def tool(tid: str, tool_name: str, args: dict[str, Any]) -> dict[str, Any]:
        return {"type": "tool_use", "id": f"toolu_{prefix}{tid}", "name": tool_name, "input": args}

    def text(value: str) -> dict[str, Any]:
        return {"type": "text", "text": value}

    def bash(tid: str, label: str, command: str, note: str) -> dict[str, Any]:
        return {
            "content": [text(note), tool(tid, "Bash", {"command": command, "description": label})],
            "stop_reason": "tool_use",
        }

    body = (
        f"{spec.why} Verified in the sandbox: npm ci installed the dependencies, npm test failed "
        "before the change and passes after it, and the working tree holds only the repair."
    )
    out: list[dict[str, Any]] = [
        {
            "content": [
                text("Loading the Curie work-item tools."),
                tool("00", "ToolSearch", {"query": TOOLS, "max_results": 5}),
            ],
            "stop_reason": "tool_use",
        },
        {
            "content": [
                text("Reading the scheduled failure issue and the checkout."),
                tool("01a", "mcp__curie__get_issue", {}),
                tool(
                    "01b",
                    "Bash",
                    {
                        "command": "cd /workspace && git status --short && git log --oneline -1 "
                        f"&& cat AGENTS.md {spec.files}",
                        "description": "Inspect the checkout and the failing test",
                    },
                ),
            ],
            "stop_reason": "tool_use",
        },
        bash(
            "02",
            "Install the dependencies",
            install_command(),
            "Installing the dependencies the workflow's Vitest step needs.",
        ),
        bash(
            "03",
            "Run the Unit tests (vitest) step command",
            red_command(),
            "Running the workflow's Vitest step command to see the seeded failure.",
        ),
        bash("04", "Apply the repair and show the full diff", apply_command(spec), spec.why),
        bash(
            "05",
            "Run the Unit tests (vitest) step command again",
            green_command(spec),
            "Running the Vitest step command on the repaired tree.",
        ),
        bash(
            "06",
            "Check the working tree holds only the repair",
            status_command(spec),
            "Checking the working tree before publication.",
        ),
        {
            "content": [
                text("Proposing the repair scope before publishing."),
                tool(
                    "07",
                    "mcp__curie__propose_repair_scope",
                    {
                        "patch": _patch(name, spec),
                        "category": spec.category,
                        "evidence": spec.evidence,
                        "required_level": spec.level,
                    },
                ),
            ],
            "stop_reason": "tool_use",
        },
    ]
    if spec.decision and not resume:
        out.append(
            {
                "content": [
                    text(
                        "A person decides this scope on the issue, in Slack or in the console. "
                        "Stopping here with no further changes and no pull request."
                    )
                ],
                "stop_reason": "end_turn",
            }
        )
        return out
    out.append(
        {
            "content": [
                tool("08", "mcp__curie__publish_changes", {"title": spec.title, "body": body})
            ],
            "stop_reason": "tool_use",
        }
    )
    out.append(
        {
            "content": [text("Publication requested for the verified repair.")],
            "stop_reason": "end_turn",
        }
    )
    return out


def _transcript(lane: str, messages: list[dict[str, Any]], tag: str) -> dict[str, Any]:
    return {
        "version": 1,
        "exchanges": [
            {
                "lane_key": lane,
                "ordinal": i if lane != "__ANY__" else 0,
                "message": {
                    "id": f"msg_{tag}{i:02d}",
                    "type": "message",
                    "role": "assistant",
                    "model": "scripted-fixture",
                    **message,
                    "stop_sequence": None,
                    "usage": {"input_tokens": 1, "output_tokens": 1},
                },
            }
            for i, message in enumerate(messages)
        ],
    }


def build(out: Path, resume_lane: str = "__ANY__") -> list[str]:
    out.mkdir(parents=True, exist_ok=True)
    for name, spec in SPECS.items():
        prefix = re.sub(r"[^a-z]", "", name)[:6]
        first = _turn(name, spec, prefix + "i", resume=False)
        (out / f"{name}.json").write_text(
            json.dumps(_transcript(FIRST_USER, first, f"{prefix}i"), indent=1)
        )
        if spec.resume:
            second = _turn(name, spec, prefix + "r", resume=True)
            (out / f"{name}-resume.json").write_text(
                json.dumps(_transcript(resume_lane, second, f"{prefix}r"), indent=1)
            )
    return sorted(path.name for path in out.iterdir())


def main() -> None:
    args = sys.argv[1:]
    if not args or (len(args) > 1 and (len(args) != 3 or args[1] != "--resume-lane")):
        raise SystemExit(__doc__)
    lane = Path(args[2]).read_text() if len(args) == 3 else "__ANY__"
    print("written", build(Path(args[0]), lane))


if __name__ == "__main__":
    main()
