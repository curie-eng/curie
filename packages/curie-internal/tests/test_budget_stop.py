"""Which limit a budget stop names, from the runner's sentence of any version."""

import pytest
from curie_internal.budget_stop import budget_limit_in, budget_stop
from curie_internal.factory_cause import cause_text, notice_cause_text, stop_cause


@pytest.mark.parametrize(
    ("detail", "limit", "amount"),
    [
        ("USD budget exceeded (max_usd_per_run=6.5)", "cost", "$6.50"),
        # A runner from before the rename.
        ("USD budget exceeded (max_usd_per_day=5.0)", "cost", "$5"),
        ("USD budget exceeded (max_usd_per_run=1234.56)", "cost", "$1,234.56"),
        ("USD budget exceeded (max_usd_per_run=5e1)", "cost", "$50"),
        ("USD budget exceeded (max_usd_per_run=1e-05)", "cost", "$0.00001"),
        (
            "output token budget exceeded (max_output_tokens_per_run=64000)",
            "output_tokens",
            "64,000",
        ),
    ],
)
def test_the_runner_sentence_names_the_limit_and_its_value(
    detail: str, limit: str, amount: str
) -> None:
    stop = budget_stop(detail)

    assert stop is not None
    assert (stop.limit, stop.amount()) == (limit, amount)
    record = f"The run failed (budget-exceeded) after 1 attempt(s). {detail} event_id=evt-1."
    assert budget_limit_in(record) == limit


@pytest.mark.parametrize(
    "detail",
    [
        None,
        "",
        "run failed",
        "USD budget exceeded (max_usd_per_week=5)",
        "USD budget exceeded (max_usd_per_run=5) extra",
        "USD budget exceeded (max_usd_per_run=0)",
        "USD budget exceeded (max_usd_per_run=-5)",
        "USD budget exceeded (max_usd_per_run=inf)",
        "USD budget exceeded (max_usd_per_run=1e999)",
        "output token budget exceeded (max_output_tokens_per_run=0)",
    ],
)
def test_any_other_detail_names_no_limit(detail: str | None) -> None:
    assert budget_stop(detail) is None
    assert stop_cause("budget_exceeded", detail) == "budget_exceeded"


def test_a_record_that_names_both_limits_names_neither() -> None:
    both = (
        "USD budget exceeded (max_usd_per_run=5) and "
        "output token budget exceeded (max_output_tokens_per_run=64000)"
    )
    assert budget_limit_in(both) is None


def test_the_limit_picks_the_sentence_and_only_for_a_budget_stop() -> None:
    cost = stop_cause("budget_exceeded", "USD budget exceeded (max_usd_per_run=5.0)")
    tokens = stop_cause(
        "budget_exceeded", "output token budget exceeded (max_output_tokens_per_run=64000)"
    )

    assert "cost limit" in cause_text(str(cost)) and "--limit" in cause_text(str(cost))
    assert "output token limit" in cause_text(str(tokens))
    assert "--output-tokens" in cause_text(str(tokens))
    assert "cost limit" in notice_cause_text(str(cost))
    assert "output token limit" in notice_cause_text(str(tokens))
    assert stop_cause("runner_error", "USD budget exceeded (max_usd_per_run=5.0)") == "runner_error"
    assert stop_cause(None, None) is None
