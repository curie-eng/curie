"""The shared cause sentences, as the ticket and Slack read them."""

import pytest
from curie_internal.factory_cause import _CAUSE_TEXT, cause_text, cause_text_off_ticket


@pytest.mark.parametrize("cause", sorted(_CAUSE_TEXT))
def test_a_sentence_outside_the_ticket_never_points_below(cause: str) -> None:
    sentence = cause_text_off_ticket(cause)

    assert "below" not in sentence
    assert ("on the ticket" in sentence) >= ("below" in cause_text(cause))


def test_the_credit_sentence_says_it_may_be_temporary_and_how_to_restart() -> None:
    sentence = cause_text("model_credit_exhausted")

    assert "may be temporary" in sentence
    assert "remove the factory label and add it again" in sentence
    assert "starts from the beginning" in sentence
