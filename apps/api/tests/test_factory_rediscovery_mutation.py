"""Mutation-killing tests for `curie_api.factory_rediscovery`.

These pin the exact behaviors the surviving mutants change: the shared pass
publication read and its arguments, the Bitbucket Cloud unconfirmed list, the
info log that reports ignored unverified publications, and the exact report
text for each refusing verdict.

The stub code host, tracker and publication helpers mirror the ones in
`test_factory_rediscovery.py`, kept local so this file stands alone.
"""

from __future__ import annotations

import logging
from collections.abc import Sequence
from datetime import UTC, datetime
from typing import Any

import pytest
from curie_api.factory_rediscovery import (
    EXISTING_PUBLICATION_MARKER,
    PassPublications,
    Rediscovery,
    issue_marker,
    rediscover,
    report,
)
from curie_api.forges import types
from curie_api.forges.memory import InMemoryTracker
from curie_api.forges.types import (
    FactoryPublication,
    PullRequestRef,
    PullRequestState,
    ReplyTarget,
    RepositoryRef,
    TrackerIssueRef,
)

CODE_HOST = "code.memory.example"
REPOSITORY = RepositoryRef(types.MEMORY, CODE_HOST, "3001", "acme/widgets")
BITBUCKET_REPOSITORY = RepositoryRef(types.BITBUCKET_CLOUD, CODE_HOST, "3001", "acme/widgets")
T0 = datetime(2026, 10, 1, 12, 0, tzinfo=UTC)
REFERENCE = "Closes #12"
LOGGER = "curie_api.factory_rediscovery"


@pytest.fixture
def anyio_backend() -> str:
    return "asyncio"


class _Tracker(InMemoryTracker):
    """The in-memory tracker with the references a test names."""

    def __init__(self, references: Sequence[str] = (REFERENCE,), **kwargs: Any) -> None:
        super().__init__(**kwargs)
        self.references = tuple(references)

    async def publication_references(
        self, issue: TrackerIssueRef, repository: RepositoryRef
    ) -> tuple[str, ...]:
        return self.references


class _Listing:
    """A code host whose listing is exactly what the test seeds."""

    kind = types.MEMORY
    host = CODE_HOST

    def __init__(self, *publications: FactoryPublication) -> None:
        self.publications = list(publications)
        self.asked: list[Any] = []

    async def list_factory_publications(
        self, repository: RepositoryRef
    ) -> tuple[FactoryPublication, ...]:
        self.asked.append(repository)
        return tuple(self.publications)


def _pub(
    number: int,
    body: str,
    *,
    state: PullRequestState = PullRequestState.OPEN,
    closed_at: datetime | None = None,
    verified: bool = True,
) -> FactoryPublication:
    return FactoryPublication(
        ref=PullRequestRef(REPOSITORY, str(number)),
        url=f"https://{CODE_HOST}/acme/widgets/pull/{number}",
        head_ref=f"curie/publication-{number:032x}",
        state=state,
        body=body,
        closed_at=closed_at,
        owner_verified=verified,
    )


def _issue(tracker: _Tracker | None = None) -> tuple[_Tracker, TrackerIssueRef]:
    tracker = tracker or _Tracker()
    return tracker, tracker.seed_issue("Widget", "Body")


def _records(caplog: pytest.LogCaptureFixture) -> list[logging.LogRecord]:
    return [record for record in caplog.records if record.name == LOGGER]


def _comment_body(tracker: _Tracker, issue: TrackerIssueRef) -> str:
    bodies = [
        body
        for author, body in tracker.marked_comments.comments(ReplyTarget.on_issue(issue))
        if author == tracker.identity and EXISTING_PUBLICATION_MARKER in body
    ]
    (body,) = bodies
    return body


# --- the shared pass publication read ----------------------------------------------


@pytest.mark.anyio
async def test_rediscover_reads_through_the_shared_pass_publications() -> None:
    tracker, issue = _issue()
    shared = _Listing(_pub(5, REFERENCE))
    pass_publications = PassPublications()
    await pass_publications.read(shared, REPOSITORY)
    unused = _Listing()

    found = await rediscover(
        tracker, unused, issue, REPOSITORY, event_at=T0, publications=pass_publications
    )

    # The shared read was asked for this repository exactly, from its own host.
    assert shared.asked == [REPOSITORY]
    # The verdict comes from the shared read, never a second listing.
    assert unused.asked == []
    assert found.verdict == "open"
    assert [p.ref.number for p in found.publications] == ["5"]


@pytest.mark.anyio
async def test_rediscover_lists_the_named_repository_without_a_shared_read() -> None:
    tracker, issue = _issue()
    listing = _Listing(_pub(5, REFERENCE))

    found = await rediscover(tracker, listing, issue, REPOSITORY, event_at=T0)

    assert listing.asked == [REPOSITORY]
    assert found.verdict == "open"


# --- Bitbucket Cloud's unconfirmed list holds open matches only --------------------


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("state", "closed_at", "verdict"),
    [
        (PullRequestState.OPEN, None, "unconfirmed"),
        (PullRequestState.MERGED, T0, "clear"),
        (PullRequestState.CLOSED, T0, "clear"),
    ],
    ids=["open", "merged", "closed"],
)
async def test_bitbucket_cloud_confirms_only_unverified_open_matches(
    state: PullRequestState, closed_at: datetime | None, verdict: str
) -> None:
    tracker, issue = _issue(_Tracker(references=()))
    body = f"Adds the widget.\n\n{issue_marker(issue)}\n"

    found = await rediscover(
        tracker,
        _Listing(_pub(5, body, state=state, closed_at=closed_at, verified=False)),
        issue,
        BITBUCKET_REPOSITORY,
        event_at=T0,
    )

    assert found.verdict == verdict
    if verdict == "clear":
        assert found.publications == ()


# --- the ownership log -------------------------------------------------------------


@pytest.mark.anyio
async def test_an_unverified_publication_on_another_host_is_logged_with_its_repository(
    caplog: pytest.LogCaptureFixture,
) -> None:
    tracker, issue = _issue()

    with caplog.at_level(logging.INFO, logger=LOGGER):
        ignored = await rediscover(
            tracker, _Listing(_pub(5, REFERENCE, verified=False)), issue, REPOSITORY, event_at=T0
        )

    assert ignored == Rediscovery(verdict="clear", publications=())
    (record,) = _records(caplog)
    assert record.args == (REPOSITORY.path,)
    assert record.getMessage() == (
        "factory rediscovery: could not verify ownership on the code host for "
        f"{REPOSITORY.path}, so unverified publications were ignored"
    )


@pytest.mark.anyio
async def test_a_fully_verified_listing_logs_no_ownership_warning(
    caplog: pytest.LogCaptureFixture,
) -> None:
    tracker, issue = _issue()

    with caplog.at_level(logging.INFO, logger=LOGGER):
        found = await rediscover(
            tracker, _Listing(_pub(5, REFERENCE)), issue, REPOSITORY, event_at=T0
        )

    assert found.verdict == "open"
    assert _records(caplog) == []


# --- report's logged completed verdict ---------------------------------------------


@pytest.mark.anyio
async def test_report_logs_the_completed_verdict_with_the_issue_identity(
    caplog: pytest.LogCaptureFixture,
) -> None:
    tracker, issue = _issue()
    found = Rediscovery("completed", (_pub(5, REFERENCE, state=PullRequestState.MERGED),))

    with caplog.at_level(logging.INFO, logger=LOGGER):
        await report(tracker, issue, found)

    assert tracker.ledger.writes == 0
    assert tracker.marked_comments.comments(ReplyTarget.on_issue(issue)) == []
    (record,) = _records(caplog)
    assert record.args == (issue.kind, issue.issue_id)
    assert record.getMessage() == (
        f"factory rediscovery: issue {issue.kind}/{issue.issue_id} already has a completed "
        "publication; the old trigger is not run again"
    )


# --- the exact report text for each refusing verdict -------------------------------


_UNCONFIRMED_BODY = (
    "Curie did not start a run for this issue: an open pull request from a "
    "factory publication branch names it, and Bitbucket Cloud does not let "
    "Curie verify who opened it. Please confirm whether it is the factory's "
    "pull request. To confirm it is, remove the trigger label from this issue "
    "and review or merge the pull request as usual: Curie stops trying to "
    "start the issue. Curie does not count a merged or declined pull request "
    "here, so an issue that keeps the label would run again. If it is not the "
    "factory's, close it: Curie admits the issue on a later intake pass while "
    "it keeps the label."
)

_OPEN_BODY = (
    "Curie did not start another run for this issue: its factory pull request is still open."
)

_AMBIGUOUS_BODY = (
    "Curie did not start another run for this issue: more than one open factory "
    "pull request names it, and Curie refuses to choose between them. Close all "
    "but one to continue."
)


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("found", "expected"),
    [
        (Rediscovery("unconfirmed", (_pub(5, REFERENCE, verified=False),)), _UNCONFIRMED_BODY),
        (Rediscovery("open", (_pub(6, REFERENCE),)), _OPEN_BODY),
        (Rediscovery("ambiguous", (_pub(7, REFERENCE), _pub(8, REFERENCE))), _AMBIGUOUS_BODY),
    ],
    ids=["unconfirmed", "open", "ambiguous"],
)
async def test_report_writes_the_exact_text_its_verdict_calls_for(
    found: Rediscovery, expected: str
) -> None:
    tracker, issue = _issue()

    await report(tracker, issue, found)

    links = "\n".join(f"{index}. <{p.url}>" for index, p in enumerate(found.publications, 1))
    assert found.publications
    assert _comment_body(tracker, issue) == (
        f"{expected}\n\n{links}\n\n<!-- {EXISTING_PUBLICATION_MARKER} -->"
    )
