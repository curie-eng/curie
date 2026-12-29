"""The shared cause sentences, as the ticket and Slack read them."""

import pytest
from curie_internal.factory_cause import _CAUSE_TEXT, _NOTICE_TEXT, cause_text, notice_cause_text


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
    assert set(_NOTICE_TEXT) <= set(_CAUSE_TEXT)
