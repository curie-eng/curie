"""Which budget limit stopped a run, read from the runner's own error text.

A budget stop is recorded with one cause, ``budget_exceeded``, and the sentence
the runner wrote names the limit and its value. The ticket notice, the Slack
notices and the chat reply all tell a person which limit it was, so they read
that sentence here.

The cost limit counts one start of a run, not a day. A runner from before the
rename still writes ``max_usd_per_day=`` and is read the same way.
"""

from __future__ import annotations

import math
import re
from dataclasses import dataclass
from decimal import Decimal
from typing import Final, Literal

BudgetLimit = Literal["cost", "output_tokens"]

_OUTPUT_TOKENS: Final = (
    r"output token budget exceeded \(max_output_tokens_per_run=([1-9][0-9]{0,19})\)"
)
_COST: Final = (
    r"USD budget exceeded \(max_usd_per_(?:run|day)="
    r"([0-9]+(?:\.[0-9]+)?(?:e[+-]?[0-9]+)?)\)"
)
_LIMITS: Final[tuple[tuple[BudgetLimit, re.Pattern[str]], ...]] = (
    ("output_tokens", re.compile(_OUTPUT_TOKENS)),
    ("cost", re.compile(_COST)),
)
_VALUE_MAX: Final = 32


@dataclass(frozen=True)
class BudgetStop:
    """The limit that ended a run and the value it had, as the runner wrote it."""

    limit: BudgetLimit
    value: str

    def amount(self) -> str:
        """The value as a person reads it: ``$6.50`` or ``64,000``."""

        number = Decimal(self.value)
        if self.limit == "output_tokens":
            return f"{number:,f}"
        if number == number.to_integral_value():
            return f"${number.to_integral_value():,f}"
        exact = f"{number:,f}".rstrip("0")
        # Two digits for cents; a smaller amount keeps every digit it has.
        return f"${number:,.2f}" if len(exact.partition(".")[2]) <= 2 else f"${exact}"


def _stop(limit: BudgetLimit, value: str) -> BudgetStop | None:
    if len(value) > _VALUE_MAX:
        return None
    number = float(value)
    return BudgetStop(limit, value) if math.isfinite(number) and number > 0 else None


def budget_stop(detail: str | None) -> BudgetStop | None:
    """The stop ``detail`` names, or None unless it is exactly the runner's sentence."""

    for limit, pattern in _LIMITS:
        found = pattern.fullmatch(detail or "")
        if found is not None:
            return _stop(limit, found[1])
    return None


def budget_limit_in(text: str) -> BudgetLimit | None:
    """The one limit a longer record names, or None when it names none or both."""

    named = [limit for limit, pattern in _LIMITS if pattern.search(text)]
    return named[0] if len(named) == 1 else None
