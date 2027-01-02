"""The emoji a factory Slack message starts with, so a person sees at a glance what it means.

Each one has a single meaning in every message. ``ACT`` is the one that asks a
person to do something for a run to continue, and ``NOTHING_TO_DO`` is the one
that says nobody has to.
"""

from __future__ import annotations

from typing import Final

RUN: Final = "\N{FACTORY}"
STARTED: Final = "\N{ROCKET}"
WORKING: Final = "\N{HOURGLASS WITH FLOWING SAND}"
FIXING: Final = "\N{WRENCH}"
DONE: Final = "\N{WHITE HEAVY CHECK MARK}"
NOTHING_TO_DO: Final = "\N{OK HAND SIGN}"
ACT: Final = "\N{HAPPY PERSON RAISING ONE HAND}"
QUESTION: Final = "\N{BLACK QUESTION MARK ORNAMENT}"
PAUSED: Final = "\N{DOUBLE VERTICAL BAR}\N{VARIATION SELECTOR-16}"
CANCELED: Final = "\N{BLACK SQUARE FOR STOP}\N{VARIATION SELECTOR-16}"
NOT_USED: Final = "\N{WARNING SIGN}\N{VARIATION SELECTOR-16}"
LINK_ACCOUNT: Final = "\N{LINK SYMBOL}"
DECISION_RECORDED: Final = "\N{SALUTING FACE}"


def marked(mark: str, text: str, *, to: str | None = None) -> str:
    """``text`` after its emoji, and after the mention ``to`` when it has one."""

    return " ".join(part for part in (mark, to, text) if part)
