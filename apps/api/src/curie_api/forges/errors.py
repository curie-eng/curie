"""Typed failures every Tracker and CodeHost adapter raises (ADR 0197).

Callers decide on the class and the reason string. No error carries headers
or tokens from the forge. A refused read may carry the forge's clipped
``message`` on ``Unauthorized.provider_message`` so a status comment can quote
it. Logs that opt out of diagnostics still omit the body.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from curie_api.forges.capabilities import Operation


class ForgeError(Exception):
    """Base of every port failure."""


class Unavailable(ForgeError):
    """The forge could not answer now: transport, rate limit, 5xx, or a listing
    whose pages could not all be read. Retry later and advance no cursor."""


class IssuePostUnknown(Unavailable):
    """An issue POST whose result is unknown: it may have created the issue
    (transport failure, timeout, 408 or 5xx, or a 201 whose body is unreadable).
    GitHub's create-issue call takes no idempotency key."""


class IssuePostRefused(ForgeError):
    """An issue POST GitHub definitively refused: a 4xx other than 401, 403,
    404, 408 or 429 (those may be a credential, permission or rate limit that
    clears). It created nothing and repeating it gives the same answer."""

    def __init__(self, what: str, status: int) -> None:
        super().__init__(what)
        self.status = status


class CredentialUnreadable(Unavailable):
    """The configured credential file cannot be sent now: missing, unreadable,
    empty or malformed (#4630). Nothing was sent. ``problem`` is fixed text that
    never names the file's content."""

    def __init__(self, problem: str) -> None:
        self.problem = problem
        super().__init__(f"the static token file {problem}")


class Unauthorized(ForgeError):
    """The configured credential was refused.

    ``provider_message`` is the forge's clipped ``message`` when a status
    comment must quote it. It is empty when the forge sent none.
    """

    def __init__(self, reason: str = "", *, provider_message: str | None = None) -> None:
        self.provider_message = provider_message or None
        super().__init__(reason)


class NotFound(ForgeError):
    """The issue, repository, pull request or commit does not exist."""


class Ambiguous(ForgeError):
    """More than one item matched where the port answers at most one, so the
    caller must not pick one."""


class Unsupported(ForgeError):
    """The adapter declared ``operation`` unsupported; the caller must fall back."""

    def __init__(self, operation: Operation) -> None:
        self.operation = operation
        super().__init__(str(operation))


class InvalidPairing(ForgeError):
    """A tracker and code host that may not be bound together, or an adapter
    whose capability declaration does not meet the pairing's mandatory set."""

    def __init__(self, reason: str) -> None:
        self.reason = reason
        super().__init__(reason)
