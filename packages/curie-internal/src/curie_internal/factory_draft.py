"""The draft pull request of a change that review did not approve.

A coworker's bundle asks for one by opening the publication body with
``UNAPPROVED_DRAFT_LINE``. The line can only lower what is published: the API
opens such a publication as a draft, and its run ends needing a person. The
API and the worker both read the rule here.
"""

from __future__ import annotations

# Every reader sees this line, and it stays true after a later approved revision,
# because a revision does not rewrite the pull request's description.
UNAPPROVED_DRAFT_LINE = (
    "**This pull request was opened as a draft because review did not approve the change.**"
)
# How the run that opened it ends (``execution_requests.terminal_cause``).
REVIEW_NOT_APPROVED = "review_not_approved"


def is_unapproved_draft(body: str | None) -> bool:
    """Whether a publication body declares a change that review did not approve."""

    return (body or "").startswith(UNAPPROVED_DRAFT_LINE)
