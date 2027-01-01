from __future__ import annotations

import math
from typing import TYPE_CHECKING, Annotated, Any

from pydantic import BaseModel, ConfigDict, Field, model_validator
from pydantic_core import PydanticCustomError

from .observability import MetricPoint

if TYPE_CHECKING:
    from curie_api.models import Agent

# ``agents.max_output_tokens_per_run`` is a four byte integer.
_COLUMN_INT_MAX = 2_147_483_647


class BudgetConfig(BaseModel):
    """Per-agent budget (L1). Field names match the ACI CURIE_BUDGET so the
    worker passes them straight through; null means platform defaults.

    Both limits count one start of a run: a new ticket, a CI fix or a follow-up
    message each count from zero. A PUT replaces both limits and a PATCH changes
    the ones it names, so an unknown field is refused: ignoring a misspelled one
    would clear the limit it meant to set, or change nothing without a word."""

    model_config = ConfigDict(extra="forbid")

    max_usd_per_day: Annotated[float, Field(gt=0, allow_inf_nan=False)] | None = Field(
        default=None,
        title="Max USD per run",
        description=(
            "Most USD one run may spend, by the agent SDK's own estimate. Every start of a run "
            "counts from zero. Despite the field's name, there is no daily total."
        ),
    )
    max_output_tokens_per_run: Annotated[int, Field(gt=0, le=_COLUMN_INT_MAX)] | None = Field(
        default=None,
        title="Max output tokens per run",
        description="Most output tokens one run may produce.",
    )

    @classmethod
    def of(cls, agent: Agent) -> BudgetConfig:
        """The budget stored on ``agent``.

        An earlier API could store Infinity, which JSON cannot carry. It reads as
        null, so a person can still open and replace that budget.
        """

        usd = agent.max_usd_per_day
        return cls(
            max_usd_per_day=usd if usd is None or math.isfinite(usd) else None,
            max_output_tokens_per_run=agent.max_output_tokens_per_run,
        )

    @model_validator(mode="before")
    @classmethod
    def _refuse_unknown_fields(cls, data: Any) -> Any:
        if isinstance(data, dict):
            unknown = sorted(str(name)[:64] for name in data if name not in cls.model_fields)
            if unknown:
                raise PydanticCustomError(
                    "unknown_budget_field",
                    "Unknown budget field: {unknown}. Nothing was changed. The fields are {known}.",
                    {
                        "unknown": ", ".join(unknown[:5]),
                        "known": " and ".join(cls.model_fields),
                    },
                )
        return data

    # Runs before the validator above: pydantic applies the last one first.
    @model_validator(mode="before")
    @classmethod
    def _unwritable_as_text(cls, data: Any) -> Any:
        # Python reads Infinity and NaN from JSON but cannot write them back, so
        # the refusal that quotes one would be a 500. As text it is refused too.
        if not isinstance(data, dict):
            return data
        return {
            name: str(value)[:64]
            if isinstance(value, list | dict)
            or (isinstance(value, float) and not math.isfinite(value))
            else value
            for name, value in data.items()
        }


class KillState(BaseModel):
    """Whether an agent is currently killed (kill switch, L1)."""

    killed: bool


class ThreadResetState(BaseModel):
    """Whether a thread has a pending forced-sandbox-release request (#713).

    ``route_existed`` is what the worker found when it drained the reset
    (#3699). None while the reset is pending, and when no outcome is recorded
    (the record expired, or the worker predates this field). False when the
    drained reset matched no route, so nothing was released -- usually a key
    built by hand that left out a named bot's identity segment. True when a
    route existed and was released."""

    requested: bool
    route_existed: bool | None = None


class CostReport(BaseModel):
    """Daily spend series + total for an agent (L1 Cost view)."""

    start: str
    end: str
    total_usd: float
    # False when tokens were spent in the window but Langfuse priced them to 0
    # (a missing model price row, not free usage) -- see MetricsSummary.cost_known
    # (#547). Additive, defaults True; total_usd stays a non-nullable float.
    cost_known: bool = True
    # The models that used tokens in the window with no price, so total_usd is
    # only a lower bound while this is not empty.
    unpriced_models: list[str] = []
    points: list[MetricPoint]
