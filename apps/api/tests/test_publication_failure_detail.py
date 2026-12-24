"""The failed-publication Details line is fixed text plus the publication id."""

from __future__ import annotations

import uuid
from datetime import UTC, datetime

from curie_api.factory_notices import RetrySuccessor, result_section


def _recovery_successor(candidate_id: uuid.UUID) -> RetrySuccessor:
    return RetrySuccessor(
        owner_loss=False,
        slot=1,
        dispatch_not_before=datetime(2026, 1, 2, 3, 4, 5, tzinfo=UTC),
        blocked_on=None,
        publication_recovery=True,
        candidate_id=candidate_id,
    )


def test_publication_recovery_notice_keeps_the_fixed_details_line() -> None:
    publication_id = uuid.UUID("11111111-2222-3333-4444-555555555555")
    detail = f"The reason is recorded for publication {publication_id}."

    body = result_section(
        "publication_failed",
        pr_url=None,
        detail=detail,
        successor=_recovery_successor(uuid.uuid4()),
    )

    assert body.startswith("Recovering publication:")
    assert f"Details: {detail}\n" in body
    assert "Cause: publication_failed\n" in body
