"""Per-run budget accounting for the runner.

The ACI budget (``CURIE_BUDGET``) carries ``max_output_tokens_per_run`` and
``max_usd_per_day``. This module counts for the **output token ceiling** of one
run: the model output of the implementer and of every subagent it starts, as one
total. The USD cap is handed to the SDK natively
(``ClaudeAgentOptions.max_budget_usd``); it is a process/session ceiling the
harness enforces, not a concern here.

**What is counted.** A model call's output is known only when the call ends. The
Anthropic stream format opens a call with a placeholder (``message_start``) and
reports the real count at its end (``message_delta``), and
``AssistantMessage.usage`` carries the opening value. So the harness adapter
reports each finished call as a ``ModelCallUsage``, and the tracker keeps the
highest count seen for each message id. A provider that fills in the opening
value, one that reports only at the end, and one call reported through several
messages all count once.

The CLI streams no end of a subagent's calls. Their final counts come from the
transcript entries it mirrors to the session store.

**When the run stops.** The ceiling decides whether the run may make another
model call. The call that crosses it is paid for and completes. The session then
halts the run as soon as another call shows up, with a classified-failure final.
If no other call follows, the work was already finished (the model ended its
turn, or a recorded publication or question round stopped it) and the turn keeps
its result. A run that keeps going always makes another call, so it cannot pass
the ceiling by more than the call that crossed it, plus what calls already in
flight, or started before the halt landed, produce. A subagent's count arrives
about 0.1 s after its call ends, well inside the time its next call takes.
"""

from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import Any

# The classification string carried on the error event and used by consumers
# (F1's retry rules) to recognize a budget halt versus a model failure.
BUDGET_CLASSIFICATION = "budget-exceeded"


@dataclass(frozen=True, slots=True)
class ModelCallUsage:
    """The final usage of one finished model call, as the harness reported it.

    Attributes:
        message_id: The provider's id of the response, as on ``AssistantMessage``.
        model: The model that answered, when the harness names it.
        usage: The call's usage block in the SDK's snake_case keys.
        subagent: True when a subagent made the call, False for the implementer.
    """

    message_id: str
    model: str | None
    usage: Mapping[str, Any] = field(repr=False)
    subagent: bool


def output_tokens(usage: Mapping[str, Any] | None) -> int:
    """Extract the output-token count from an SDK usage mapping.

    Returns 0 for a missing usage block or a missing/non-integer field, so a
    turn with no usage reporting simply never trips the ceiling rather than
    erroring.
    """

    if not usage:
        return 0
    value = usage.get("output_tokens")
    return value if isinstance(value, int) else 0


@dataclass
class BudgetTracker:
    """Accumulates one run's output tokens and reports ceiling crossings.

    Each message id holds the highest count reported for it, so the sources that
    describe one call never add up. ``ResultMessage.usage`` is the implementer's
    own total for the turn and leaves subagents out, so it can only raise the
    implementer's share, never the sum.
    """

    ceiling: int
    halted: bool = field(default=False, init=False)
    _implementer: dict[str, int] = field(default_factory=dict, init=False, repr=False)
    _subagents: dict[str, int] = field(default_factory=dict, init=False, repr=False)
    _without_id: dict[bool, int] = field(
        default_factory=lambda: {False: 0, True: 0}, init=False, repr=False
    )
    _total: int = field(default=0, init=False, repr=False)

    def add_increment(
        self,
        usage: Mapping[str, Any] | None,
        message_id: str | None = None,
        *,
        subagent: bool = False,
    ) -> None:
        """Count one report of a response; a response without a usable id always adds.

        A subagent's transcript can repeat an implementer message that it was
        forked from, so an id stays with the side that reported it first.

        Args:
            usage: The usage block of the response, or None.
            message_id: The provider's response id, or None when it has none.
            subagent: Whether a subagent made the call.
        """

        count = output_tokens(usage)
        if not isinstance(message_id, str) or not message_id:
            self._without_id[subagent] += count
            return
        calls = self._subagents if subagent else self._implementer
        for known in (self._implementer, self._subagents):
            if message_id in known:
                calls = known
        calls[message_id] = max(calls.get(message_id, 0), count)

    def set_total(self, usage: Mapping[str, Any] | None) -> None:
        """Record the terminal result's implementer total for the turn (does not add)."""

        self._total = max(self._total, output_tokens(usage))

    def starts_new_call(self, message_id: str | None) -> bool:
        """Whether a message with this id belongs to a call not counted yet."""

        return not message_id or (
            message_id not in self._implementer and message_id not in self._subagents
        )

    @property
    def used(self) -> int:
        """Output tokens of the run so far, implementer and subagents together."""

        implementer = sum(self._implementer.values()) + self._without_id[False]
        subagents = sum(self._subagents.values()) + self._without_id[True]
        return max(implementer, self._total) + subagents

    @property
    def exceeded(self) -> bool:
        """True once output tokens exceed the ceiling (<=0 ceiling = unbounded)."""

        return self.ceiling > 0 and self.used > self.ceiling
