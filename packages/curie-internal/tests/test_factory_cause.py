"""The shared cause sentences, as the ticket and Slack read them."""

import pytest
from curie_internal.factory_cause import (
    _CAUSE_TEXT,
    _NOTICE_TEXT,
    COST_LIMIT_REACHED,
    NOTICE_HEADLINES,
    NOTICE_PULL_REQUEST_ASKS,
    NOTICE_TICKET_ASKS,
    OUTPUT_TOKEN_LIMIT_REACHED,
    RESTART_CAUSES,
    cause_text,
    notice_cause_text,
)


@pytest.mark.parametrize("cause", sorted(_CAUSE_TEXT))
def test_a_sentence_outside_the_ticket_never_points_below(cause: str) -> None:
    sentence = notice_cause_text(cause)

    assert "below" not in sentence
    if cause not in _NOTICE_TEXT:
        assert ("on the ticket" in sentence) >= ("below" in cause_text(cause))


def test_the_credit_sentence_says_it_may_be_temporary_and_how_to_restart() -> None:
    sentence = cause_text("model_credit_exhausted")

    assert "may be temporary" in sentence
    assert "remove the factory label and add it again" in sentence
    assert "starts from the beginning" in sentence


def test_every_notice_sentence_belongs_to_a_known_cause() -> None:
    known = set(_CAUSE_TEXT)
    assert set(_NOTICE_TEXT) <= known
    # A cause with its own first line or request says what happened in the same style.
    for special in (NOTICE_HEADLINES, NOTICE_TICKET_ASKS, NOTICE_PULL_REQUEST_ASKS):
        assert set(special) <= set(_NOTICE_TEXT)


def test_a_budget_stop_asks_for_a_higher_limit_then_says_how_to_go_on() -> None:
    for cause in ("budget_exceeded", COST_LIMIT_REACHED, OUTPUT_TOKEN_LIMIT_REACHED):
        assert cause in RESTART_CAUSES
        assert "raise" in cause_text(cause)
        assert "remove the factory label and add it again" in cause_text(cause)
        assert "raise the limit" in NOTICE_TICKET_ASKS[cause]
        # Starting over would drop the work a pull request already holds.
        assert "label" not in NOTICE_PULL_REQUEST_ASKS[cause]
