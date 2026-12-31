"""The shape the implement-issue skill gives a question on the ticket.

The first line asks. Then come 2 to 4 options, one per line, as ``A (recommended): ...``,
``B: ...``, so that a person can answer with a letter. The recommended option is always A.
"""

from __future__ import annotations

import re

QUESTIONS_MAX = 3
QUESTION_MAX_CHARS = 1_000
# A lettered option that says something: at least three words.
_OPTION = re.compile(r"^([A-Z])( \(recommended\))?: \S+(?:\s+\S+){2}")


def question_shape_problems(question: str) -> list[str]:
    """Why one question misses the shape; empty when it has it."""
    lines = [line.strip() for line in question.strip().splitlines()] or [""]
    options = [match for line in lines[1:] if (match := _OPTION.match(line))]
    problems = []
    if _OPTION.match(lines[0]) or "?" not in lines[0]:
        problems.append("the first line does not ask what has to be decided")
    if len(question) > QUESTION_MAX_CHARS:
        problems.append(f"longer than {QUESTION_MAX_CHARS} characters")
    if len(options) != len(lines) - 1:
        problems.append("a line below the question is not an option")
    if not 2 <= len(options) <= 4:
        problems.append(f"{len(options)} options, expected 2 to 4")
    if [option.group(1) for option in options] != list(
        "ABCDEFGHIJKLMNOPQRSTUVWXYZ"[: len(options)]
    ):
        problems.append("the options are not lettered A, B, C, D in order")
    if [index for index, option in enumerate(options) if option.group(2)] != [0]:
        problems.append("the first option, and only it, must be the recommended one")
    return problems


def questions_problems(questions: list[str]) -> list[str]:
    """Why the questions of one call miss the skill's rules; empty when they follow them."""
    problems = [
        f"question {number}: {problem}"
        for number, question in enumerate(questions, start=1)
        for problem in question_shape_problems(question)
    ]
    if len(questions) > QUESTIONS_MAX:
        problems.append(f"{len(questions)} questions, expected at most {QUESTIONS_MAX}")
    return problems
