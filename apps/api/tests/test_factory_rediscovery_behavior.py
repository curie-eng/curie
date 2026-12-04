"""Behavior tests for `curie_api.factory_rediscovery`.

These tests drive the module through hand-written fakes only: a listing code
host, a tracker that records `publication_references` calls, and a comment
store that records `upsert_marked` calls. Each assertion pins an exact value,
branch, boundary, call argument, error identity or log message, so that a
changed comparison, operator, default or message fails here.
"""

from __future__ import annotations

import dataclasses
import logging
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest
from curie_api import factory_rediscovery as fr
from curie_api.factory_rediscovery import (
    EXISTING_PUBLICATION_MARKER,
    REFUSING,
    PassPublications,
    Rediscovery,
    issue_marker,
    publishing_code_host,
    rediscover,
    report,
)
from curie_api.forges.errors import ForgeError, NotFound, Unavailable
from curie_api.forges.types import (
    BITBUCKET_CLOUD,
    GITHUB,
    MEMORY,
    FactoryPublication,
    PullRequestRef,
    PullRequestState,
    ReplyTarget,
    RepositoryRef,
    TrackerIssueRef,
)

ISSUE = TrackerIssueRef(
    kind="jira", host="jira.example", scope_id="site-1", issue_id="10042", display_key="PROJ-7"
)
OTHER_ISSUE = TrackerIssueRef(
    kind="jira", host="jira.example", scope_id="site-1", issue_id="10043", display_key="PROJ-8"
)
MEM_REPO = RepositoryRef(MEMORY, "code.example", "3001", "acme/widgets")
CLOUD_REPO = RepositoryRef(BITBUCKET_CLOUD, "bitbucket.example", "p1", "acme/widgets")
T0 = datetime(2026, 11, 2, 9, 0, tzinfo=UTC)
REFERENCE = "Closes #12"
MARKER = issue_marker(ISSUE)
FULL_NAME = "acme/widgets"
BRANCH = "curie/publication-" + "a" * 32


@pytest.fixture
def anyio_backend() -> str:
    return "asyncio"


class _Code:
    """A code host whose listing is exactly what the test seeds."""

    def __init__(self, *publications: FactoryPublication, failure: ForgeError | None = None):
        self.publications = list(publications)
        self.failure = failure
        self.calls: list[RepositoryRef] = []

    async def list_factory_publications(
        self, repository: RepositoryRef
    ) -> tuple[FactoryPublication, ...]:
        self.calls.append(repository)
        if self.failure is not None:
            raise self.failure
        return tuple(self.publications)


class _Comments:
    def __init__(self, failure: ForgeError | None = None) -> None:
        self.upserts: list[tuple[ReplyTarget, str, str]] = []
        self.failure = failure

    async def upsert_marked(self, target: ReplyTarget, marker: str, body: str) -> None:
        self.upserts.append((target, marker, body))
        if self.failure is not None:
            raise self.failure


class _Tracker:
    def __init__(
        self,
        references: tuple[str, ...] = (REFERENCE,),
        *,
        failure: ForgeError | None = None,
    ) -> None:
        self.references = references
        self.failure = failure
        self.calls: list[tuple[TrackerIssueRef, RepositoryRef]] = []
        self.marked_comments = _Comments()

    async def publication_references(
        self, issue: TrackerIssueRef, repository: RepositoryRef
    ) -> tuple[str, ...]:
        self.calls.append((issue, repository))
        if self.failure is not None:
            raise self.failure
        return self.references


def _pub(
    number: int,
    body: str,
    *,
    state: PullRequestState = PullRequestState.OPEN,
    closed_at: datetime | None = None,
    verified: bool = True,
    branch: str | None = None,
    repository: RepositoryRef = MEM_REPO,
) -> FactoryPublication:
    return FactoryPublication(
        ref=PullRequestRef(repository, str(number)),
        url=f"https://code.example/acme/widgets/pull/{number}",
        head_ref=branch if branch is not None else f"curie/publication-{number:032x}",
        state=state,
        body=body,
        closed_at=closed_at,
        owner_verified=verified,
    )


async def _verdict(
    code: _Code,
    *,
    tracker: _Tracker | None = None,
    repository: RepositoryRef = MEM_REPO,
    event_at: datetime | None = T0,
    exclude_branch: str | None = None,
    publications: PassPublications | None = None,
    issue: TrackerIssueRef = ISSUE,
) -> Rediscovery:
    return await rediscover(
        tracker or _Tracker(),
        code,
        issue,
        repository,
        event_at=event_at,
        exclude_branch=exclude_branch,
        publications=publications,
    )


def _link(number: int) -> str:
    return f"<https://code.example/acme/widgets/pull/{number}>"


# --- issue_marker -----------------------------------------------------------------


def test_issue_marker_is_the_exact_canonical_line() -> None:
    assert issue_marker(ISSUE) == (
        "<!-- curie-factory-issue kind=jira host=jira.example scope=site-1 issue=10042 -->"
    )


def test_issue_marker_ignores_the_display_key_so_a_moved_issue_keeps_it() -> None:
    moved = TrackerIssueRef(
        kind="jira", host="jira.example", scope_id="site-1", issue_id="10042", display_key="NEW-1"
    )
    assert issue_marker(moved) == issue_marker(ISSUE)


def test_issue_marker_distinguishes_each_identity_component() -> None:
    variants = [
        TrackerIssueRef("github", "jira.example", "site-1", "10042"),
        TrackerIssueRef("jira", "other.example", "site-1", "10042"),
        TrackerIssueRef("jira", "jira.example", "site-2", "10042"),
        TrackerIssueRef("jira", "jira.example", "site-1", "10043"),
    ]
    markers = {issue_marker(v) for v in variants}
    assert len(markers) == len(variants)
    assert issue_marker(ISSUE) not in markers


def test_the_marker_status_comment_key_is_pinned() -> None:
    assert EXISTING_PUBLICATION_MARKER == "curie-factory-existing-publication"


def test_refusing_verdicts_are_exactly_open_ambiguous_and_unconfirmed() -> None:
    assert REFUSING == frozenset({"open", "ambiguous", "unconfirmed"})


def test_rediscovery_is_immutable() -> None:
    found = Rediscovery("clear", ())
    with pytest.raises(dataclasses.FrozenInstanceError):
        found.verdict = "open"  # type: ignore[misc]


# --- publishing_code_host ---------------------------------------------------------


def test_a_github_repository_uses_the_install_github_host(monkeypatch: pytest.MonkeyPatch) -> None:
    calls: list[tuple[str, tuple[Any, ...]]] = []
    settings, client = object(), object()
    sentinel = object()

    def fake_code_host_for(*args: Any, **kwargs: Any) -> object:
        calls.append(("code_host_for", args))
        return sentinel

    def fake_forge_code_host(*args: Any, **kwargs: Any) -> object:
        calls.append(("forge_code_host", args))
        return object()

    monkeypatch.setattr(fr, "code_host_for", fake_code_host_for)
    monkeypatch.setattr(fr, "forge_code_host", fake_forge_code_host)
    repository = RepositoryRef(GITHUB, "github.example", "42", "acme/widgets")

    result = publishing_code_host(settings, client, repository)  # type: ignore[arg-type]

    assert result is sentinel
    assert calls == [("code_host_for", (settings, client))]


@pytest.mark.parametrize("kind", [BITBUCKET_CLOUD, "gitlab", MEMORY])
def test_any_other_repository_uses_the_forge_entry_it_names(
    monkeypatch: pytest.MonkeyPatch, kind: str
) -> None:
    calls: list[tuple[str, tuple[Any, ...]]] = []
    settings, client = object(), object()
    repository = RepositoryRef(kind, "forge.example", "9", "acme/widgets")
    sentinel = object()

    def fake_code_host_for(*args: Any, **kwargs: Any) -> object:
        calls.append(("code_host_for", args))
        return object()

    def fake_forge_code_host(*args: Any, **kwargs: Any) -> object:
        calls.append(("forge_code_host", args))
        return sentinel

    monkeypatch.setattr(fr, "code_host_for", fake_code_host_for)
    monkeypatch.setattr(fr, "forge_code_host", fake_forge_code_host)

    result = publishing_code_host(settings, client, repository)  # type: ignore[arg-type]

    assert result is sentinel
    assert calls == [("forge_code_host", (settings, client, repository))]


# --- PassPublications -------------------------------------------------------------


@pytest.mark.anyio
async def test_a_pass_reads_the_listing_once_and_shares_the_same_result() -> None:
    code = _Code(_pub(1, REFERENCE))
    shared = PassPublications()

    first = await shared.read(code, MEM_REPO)
    second = await shared.read(code, MEM_REPO)

    assert code.calls == [MEM_REPO]
    assert first is second
    assert [p.url for p in first] == ["https://code.example/acme/widgets/pull/1"]


@pytest.mark.anyio
async def test_a_pass_caches_a_listing_failure_and_raises_the_same_error_again() -> None:
    failure = Unavailable("listing")
    code = _Code(failure=failure)
    shared = PassPublications()

    with pytest.raises(Unavailable) as first:
        await shared.read(code, MEM_REPO)
    with pytest.raises(Unavailable) as second:
        await shared.read(code, MEM_REPO)

    assert first.value is failure
    assert second.value is failure
    assert code.calls == [MEM_REPO]


@pytest.mark.anyio
async def test_a_pass_does_not_cache_a_non_forge_error() -> None:
    class _Broken:
        def __init__(self) -> None:
            self.calls = 0

        async def list_factory_publications(self, repository: RepositoryRef) -> tuple[()]:
            self.calls += 1
            raise RuntimeError("not a forge error")

    broken = _Broken()
    shared = PassPublications()

    with pytest.raises(RuntimeError, match="not a forge error"):
        await shared.read(broken, MEM_REPO)
    with pytest.raises(RuntimeError, match="not a forge error"):
        await shared.read(broken, MEM_REPO)

    # The unexpected error is not stored, so a second read asks again.
    assert broken.calls == 2


@pytest.mark.anyio
async def test_a_shared_pass_lists_once_across_issues_but_asks_tracker_per_issue() -> None:
    code = _Code(_pub(1, REFERENCE))
    tracker = _Tracker()
    shared = PassPublications()

    await _verdict(code, tracker=tracker, publications=shared)
    await _verdict(code, tracker=tracker, publications=shared, issue=OTHER_ISSUE)

    assert len(code.calls) == 1
    assert [issue for issue, _ in tracker.calls] == [ISSUE, OTHER_ISSUE]


@pytest.mark.anyio
async def test_without_a_pass_every_rediscovery_lists_the_code_host_again() -> None:
    code = _Code()

    await _verdict(code)
    await _verdict(code)

    assert code.calls == [MEM_REPO, MEM_REPO]


# --- rediscover: call arguments ----------------------------------------------------


@pytest.mark.anyio
async def test_rediscover_asks_the_tracker_for_references_on_the_named_repository() -> None:
    code = _Code()
    tracker = _Tracker()

    await _verdict(code, tracker=tracker, repository=CLOUD_REPO)

    assert code.calls == [CLOUD_REPO]
    assert tracker.calls == [(ISSUE, CLOUD_REPO)]


@pytest.mark.anyio
async def test_a_listing_failure_propagates_unchanged() -> None:
    failure = NotFound("repository")
    tracker = _Tracker()

    with pytest.raises(NotFound) as raised:
        await _verdict(_Code(failure=failure), tracker=tracker)

    assert raised.value is failure


@pytest.mark.anyio
async def test_a_reference_failure_propagates_unchanged() -> None:
    failure = Unavailable("references")
    tracker = _Tracker(failure=failure)

    with pytest.raises(Unavailable) as raised:
        await _verdict(_Code(_pub(1, REFERENCE)), tracker=tracker)

    assert raised.value is failure


# --- rediscover: matching ----------------------------------------------------------


@pytest.mark.anyio
async def test_a_marker_line_matches_with_surrounding_whitespace() -> None:
    found = await _verdict(_Code(_pub(3, f"intro\n   {MARKER}   \nmore")))

    assert found.verdict == "open"
    assert [p.url for p in found.publications] == ["https://code.example/acme/widgets/pull/3"]


@pytest.mark.anyio
async def test_a_marker_embedded_in_a_longer_line_does_not_match() -> None:
    body = f"see {MARKER}"
    found = await _verdict(_Code(_pub(3, body)))

    assert found == Rediscovery("clear", ())


@pytest.mark.anyio
async def test_a_marker_for_another_issue_never_matches_even_with_its_reference() -> None:
    body = f"{issue_marker(OTHER_ISSUE)}\n{REFERENCE}"

    found = await _verdict(_Code(_pub(4, body)))

    assert found == Rediscovery("clear", ())


@pytest.mark.anyio
async def test_a_marked_body_with_the_marker_on_its_own_line_matches_without_references() -> None:
    found = await _verdict(_Code(_pub(5, MARKER)), tracker=_Tracker(references=()))

    assert found.verdict == "open"


@pytest.mark.anyio
async def test_a_marked_body_ignores_the_legacy_reference_entirely() -> None:
    body = f"{issue_marker(OTHER_ISSUE)}\nCloses #12"

    found = await _verdict(_Code(_pub(6, body)))

    assert found.verdict == "clear"


@pytest.mark.anyio
async def test_a_mention_of_the_marker_tag_in_prose_makes_the_body_marked() -> None:
    body = "Closes #12 (curie-factory-issue)"

    found = await _verdict(_Code(_pub(7, body)))

    assert found == Rediscovery("clear", ())


@pytest.mark.anyio
@pytest.mark.parametrize(
    "body",
    [
        "Closes #12",
        "Closes #12.",
        "Closes #12\nthanks",
        "(Closes #12)",
        "fixes it. Closes #12 today",
    ],
)
async def test_a_legacy_body_with_the_reference_bounded_by_space_or_punctuation_matches(
    body: str,
) -> None:
    found = await _verdict(_Code(_pub(8, body)))

    assert found.verdict == "open"


@pytest.mark.anyio
@pytest.mark.parametrize(
    "body",
    [
        "Closes #123",
        "Closes #12x",
        "Closes #12_x",
        "Closes #12-b",
        "xCloses #12",
        "_Closes #12",
        "a/Closes #12",
        "a.Closes #12",
        "a-Closes #12",
    ],
)
async def test_a_legacy_reference_inside_a_longer_token_does_not_match(body: str) -> None:
    found = await _verdict(_Code(_pub(9, body)))

    assert found == Rediscovery("clear", ())


@pytest.mark.anyio
async def test_a_qualified_reference_is_bounded_the_same_way() -> None:
    tracker = _Tracker(references=(f"{FULL_NAME}#12",))

    matching = await _verdict(_Code(_pub(10, f"see {FULL_NAME}#12 here")), tracker=tracker)
    inside_path = await _verdict(_Code(_pub(11, f"see x/{FULL_NAME}#12")), tracker=tracker)
    longer_number = await _verdict(_Code(_pub(12, f"see {FULL_NAME}#123")), tracker=tracker)

    assert matching.verdict == "open"
    assert inside_path == Rediscovery("clear", ())
    assert longer_number == Rediscovery("clear", ())


@pytest.mark.anyio
async def test_an_empty_reference_never_matches_anything() -> None:
    found = await _verdict(_Code(_pub(13, "any body at all")), tracker=_Tracker(references=("",)))

    assert found == Rediscovery("clear", ())


@pytest.mark.anyio
async def test_any_one_of_several_references_is_evidence() -> None:
    tracker = _Tracker(references=("Fixes #99", "Closes #12"))

    found = await _verdict(_Code(_pub(14, "Closes #12")), tracker=tracker)

    assert found.verdict == "open"


@pytest.mark.anyio
async def test_no_references_and_no_marker_means_no_match() -> None:
    found = await _verdict(_Code(_pub(15, "Closes #12")), tracker=_Tracker(references=()))

    assert found == Rediscovery("clear", ())


@pytest.mark.anyio
async def test_a_publication_for_another_issue_is_clear() -> None:
    found = await _verdict(_Code(_pub(16, "Closes #77")))

    assert found == Rediscovery("clear", ())


@pytest.mark.anyio
async def test_the_callers_own_branch_is_excluded_from_matching() -> None:
    code = _Code(_pub(17, REFERENCE, branch=BRANCH))

    excluded = await _verdict(code, exclude_branch=BRANCH)
    other = await _verdict(code, exclude_branch=BRANCH + "x")

    assert excluded == Rediscovery("clear", ())
    assert other.verdict == "open"


# --- rediscover: open and ambiguous ------------------------------------------------


@pytest.mark.anyio
async def test_one_verified_open_match_is_open_with_exactly_that_publication() -> None:
    open_match = _pub(20, REFERENCE)
    found = await _verdict(_Code(_pub(21, "unrelated"), open_match))

    assert found == Rediscovery("open", (open_match,))


@pytest.mark.anyio
async def test_two_verified_open_matches_are_ambiguous_in_listing_order() -> None:
    first, second = _pub(22, REFERENCE), _pub(23, MARKER)

    found = await _verdict(_Code(first, second))

    assert found == Rediscovery("ambiguous", (first, second))


@pytest.mark.anyio
async def test_unverified_open_matches_are_ignored_on_a_non_bitbucket_host() -> None:
    verified = _pub(24, REFERENCE)
    unverified = _pub(25, REFERENCE, verified=False)

    found = await _verdict(_Code(verified, unverified))

    assert found == Rediscovery("open", (verified,))


@pytest.mark.anyio
async def test_a_verified_open_match_outranks_an_unverified_one_on_bitbucket() -> None:
    verified = _pub(26, REFERENCE, repository=CLOUD_REPO)
    unverified = _pub(27, REFERENCE, verified=False, repository=CLOUD_REPO)

    found = await _verdict(_Code(verified, unverified), repository=CLOUD_REPO)

    assert found == Rediscovery("open", (verified,))


@pytest.mark.anyio
async def test_one_verified_open_match_outranks_completed_ones() -> None:
    open_match = _pub(28, REFERENCE)
    merged = _pub(29, REFERENCE, state=PullRequestState.MERGED, closed_at=T0 - timedelta(hours=1))

    found = await _verdict(_Code(merged, open_match))

    assert found == Rediscovery("open", (open_match,))


@pytest.mark.anyio
async def test_the_ambiguous_verdict_lists_only_verified_open_matches() -> None:
    first = _pub(30, REFERENCE)
    second = _pub(31, REFERENCE)
    hidden = _pub(32, REFERENCE, verified=False)

    found = await _verdict(_Code(first, hidden, second))

    assert found == Rediscovery("ambiguous", (first, second))


# --- rediscover: non-Bitbucket unverified logging -----------------------------------


@pytest.mark.anyio
async def test_unverified_publications_on_other_hosts_are_logged_and_clear(
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.INFO, logger=fr.__name__)

    found = await _verdict(_Code(_pub(33, REFERENCE, verified=False)))

    assert found == Rediscovery("clear", ())
    messages = [r.getMessage() for r in caplog.records if r.name == fr.__name__]
    assert messages == [
        "factory rediscovery: could not verify ownership on the code host for "
        "acme/widgets, so unverified publications were ignored"
    ]


@pytest.mark.anyio
async def test_no_ownership_log_when_every_listed_publication_is_verified(
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.INFO, logger=fr.__name__)

    await _verdict(_Code(_pub(34, REFERENCE)))

    assert [r for r in caplog.records if r.name == fr.__name__] == []


@pytest.mark.anyio
async def test_an_unverified_listed_publication_that_does_not_match_still_logs(
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.INFO, logger=fr.__name__)

    found = await _verdict(_Code(_pub(35, "unrelated", verified=False)))

    assert found == Rediscovery("clear", ())
    assert any("could not verify ownership" in r.getMessage() for r in caplog.records)


# --- rediscover: Bitbucket Cloud unconfirmed ---------------------------------------


@pytest.mark.anyio
async def test_an_unverified_open_match_on_bitbucket_cloud_is_unconfirmed() -> None:
    unverified = _pub(40, REFERENCE, verified=False, repository=CLOUD_REPO)

    found = await _verdict(_Code(unverified), repository=CLOUD_REPO)

    assert found == Rediscovery("unconfirmed", (unverified,))


@pytest.mark.anyio
async def test_bitbucket_unconfirmed_lists_every_unverified_open_match_in_order() -> None:
    first = _pub(41, REFERENCE, verified=False, repository=CLOUD_REPO)
    second = _pub(42, MARKER, verified=False, repository=CLOUD_REPO)
    unrelated = _pub(43, "unrelated", verified=False, repository=CLOUD_REPO)

    found = await _verdict(_Code(first, unrelated, second), repository=CLOUD_REPO)

    assert found == Rediscovery("unconfirmed", (first, second))


@pytest.mark.anyio
async def test_bitbucket_ambiguous_outranks_unconfirmed() -> None:
    one = _pub(44, REFERENCE, repository=CLOUD_REPO)
    two = _pub(45, REFERENCE, repository=CLOUD_REPO)
    unverified = _pub(46, REFERENCE, verified=False, repository=CLOUD_REPO)

    found = await _verdict(_Code(one, two, unverified), repository=CLOUD_REPO)

    assert found == Rediscovery("ambiguous", (one, two))


@pytest.mark.anyio
async def test_bitbucket_unverified_open_outranks_a_verified_completed_match() -> None:
    unverified = _pub(47, REFERENCE, verified=False, repository=CLOUD_REPO)
    merged = _pub(
        48,
        REFERENCE,
        state=PullRequestState.MERGED,
        closed_at=T0 - timedelta(hours=1),
        repository=CLOUD_REPO,
    )

    found = await _verdict(_Code(merged, unverified), repository=CLOUD_REPO)

    assert found == Rediscovery("unconfirmed", (unverified,))


@pytest.mark.anyio
async def test_bitbucket_unverified_completed_match_is_never_unconfirmed() -> None:
    merged = _pub(
        49,
        REFERENCE,
        state=PullRequestState.MERGED,
        closed_at=T0 - timedelta(hours=1),
        verified=False,
        repository=CLOUD_REPO,
    )

    found = await _verdict(_Code(merged), repository=CLOUD_REPO)

    assert found == Rediscovery("clear", ())


@pytest.mark.anyio
async def test_bitbucket_unverified_open_that_does_not_match_is_clear() -> None:
    found = await _verdict(
        _Code(_pub(50, "unrelated", verified=False, repository=CLOUD_REPO)),
        repository=CLOUD_REPO,
    )

    assert found == Rediscovery("clear", ())


@pytest.mark.anyio
async def test_bitbucket_skips_the_ownership_log_because_it_has_its_own_branch(
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.INFO, logger=fr.__name__)

    await _verdict(
        _Code(_pub(51, REFERENCE, verified=False, repository=CLOUD_REPO)),
        repository=CLOUD_REPO,
    )

    assert [r for r in caplog.records if r.name == fr.__name__] == []


# --- rediscover: completed and the event time --------------------------------------


@pytest.mark.anyio
@pytest.mark.parametrize("state", [PullRequestState.MERGED, PullRequestState.CLOSED])
async def test_a_verified_merged_or_closed_match_before_the_label_is_completed(
    state: PullRequestState,
) -> None:
    # The completion lands after the label, so the label was the trigger that ran.
    done = _pub(60, REFERENCE, state=state, closed_at=T0 + timedelta(hours=1))

    found = await _verdict(_Code(done), event_at=T0)

    assert found == Rediscovery("completed", (done,))


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("closed_offset", "event_offset", "verdict"),
    [
        (timedelta(hours=-1), timedelta(0), "clear"),  # label strictly after the completion
        (timedelta(0), timedelta(0), "completed"),  # equal times suppress
        (timedelta(hours=1), timedelta(0), "completed"),  # completion after the label
        (timedelta(hours=-1), None, "completed"),  # unknown label time suppresses
    ],
)
async def test_the_label_must_strictly_follow_the_completion_to_be_a_rerun(
    closed_offset: timedelta | None, event_offset: timedelta | None, verdict: str
) -> None:
    closed_at = T0 + closed_offset
    event_at = None if event_offset is None else T0 + event_offset
    done = _pub(61, REFERENCE, state=PullRequestState.MERGED, closed_at=closed_at)

    found = await _verdict(_Code(done), event_at=event_at)

    assert found.verdict == verdict
    if verdict == "completed":
        assert found.publications == (done,)
    else:
        assert found.publications == ()


@pytest.mark.anyio
@pytest.mark.parametrize("event_at", [T0, None])
async def test_a_completed_match_with_an_unknown_completion_time_always_suppresses(
    event_at: datetime | None,
) -> None:
    done = _pub(62, REFERENCE, state=PullRequestState.MERGED, closed_at=None)

    found = await _verdict(_Code(done), event_at=event_at)

    assert found == Rediscovery("completed", (done,))


@pytest.mark.anyio
async def test_an_unverified_completed_match_is_ignored_at_any_timing() -> None:
    done = _pub(
        63,
        REFERENCE,
        state=PullRequestState.MERGED,
        closed_at=T0 - timedelta(hours=1),
        verified=False,
    )

    found = await _verdict(_Code(done), event_at=T0)

    assert found == Rediscovery("clear", ())


@pytest.mark.anyio
async def test_an_open_match_is_never_completed_even_with_a_closed_at_time() -> None:
    odd = _pub(64, REFERENCE, closed_at=T0 - timedelta(hours=1))

    found = await _verdict(_Code(odd), event_at=T0)

    assert found == Rediscovery("open", (odd,))


@pytest.mark.anyio
async def test_completed_publications_are_all_reported_in_listing_order() -> None:
    first = _pub(65, REFERENCE, state=PullRequestState.MERGED, closed_at=T0 + timedelta(days=1))
    second = _pub(66, REFERENCE, state=PullRequestState.CLOSED, closed_at=T0 + timedelta(days=2))

    found = await _verdict(_Code(first, second), event_at=T0)

    assert found == Rediscovery("completed", (first, second))


# --- report ------------------------------------------------------------------------


@pytest.mark.anyio
async def test_report_writes_nothing_for_clear() -> None:
    tracker = _Tracker()

    await report(tracker, ISSUE, Rediscovery("clear", ()))

    assert tracker.marked_comments.upserts == []


@pytest.mark.anyio
async def test_report_writes_nothing_for_completed_and_logs_the_issue_key(
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.INFO, logger=fr.__name__)
    tracker = _Tracker()
    done = _pub(70, REFERENCE, state=PullRequestState.MERGED, closed_at=T0)

    await report(tracker, ISSUE, Rediscovery("completed", (done,)))

    assert tracker.marked_comments.upserts == []
    messages = [r.getMessage() for r in caplog.records if r.name == fr.__name__]
    assert messages == [
        "factory rediscovery: issue jira/10042 already has a completed publication; "
        "the old trigger is not run again"
    ]


@pytest.mark.anyio
async def test_report_open_upserts_one_marked_comment_on_the_issue() -> None:
    tracker = _Tracker()
    open_match = _pub(71, REFERENCE)

    await report(tracker, ISSUE, Rediscovery("open", (open_match,)))

    assert len(tracker.marked_comments.upserts) == 1
    target, marker, body = tracker.marked_comments.upserts[0]
    assert target == ReplyTarget.on_issue(ISSUE)
    assert marker == EXISTING_PUBLICATION_MARKER
    assert body == (
        "Curie did not start another run for this issue: its factory pull request is "
        f"still open.\n\n1. {_link(71)}"
    )


@pytest.mark.anyio
async def test_report_ambiguous_numbers_every_link_and_asks_to_close_all_but_one() -> None:
    tracker = _Tracker()
    one, two = _pub(72, REFERENCE), _pub(73, REFERENCE)

    await report(tracker, ISSUE, Rediscovery("ambiguous", (one, two)))

    _, _, body = tracker.marked_comments.upserts[0]
    assert body == (
        "Curie did not start another run for this issue: more than one open factory "
        "pull request names it, and Curie refuses to choose between them. Close all "
        f"but one to continue.\n\n1. {_link(72)}\n2. {_link(73)}"
    )


@pytest.mark.anyio
async def test_report_unconfirmed_asks_the_operator_to_confirm_the_pull_request() -> None:
    tracker = _Tracker()
    pending = _pub(74, REFERENCE, verified=False, repository=CLOUD_REPO)

    await report(tracker, ISSUE, Rediscovery("unconfirmed", (pending,)))

    _, marker, body = tracker.marked_comments.upserts[0]
    assert marker == EXISTING_PUBLICATION_MARKER
    assert body == (
        "Curie did not start a run for this issue: an open pull request from a "
        "factory publication branch names it, and Bitbucket Cloud does not let Curie "
        "verify who opened it. Please confirm whether it is the factory's pull request. "
        "To confirm it is, remove the trigger label from this issue and review or merge "
        "the pull request as usual: Curie stops trying to start the issue. Curie does "
        "not count a merged or declined pull request here, so an issue that keeps the "
        "label would run again. If it is not the factory's, close it: Curie admits the "
        "issue on a later intake pass while it keeps the label.\n\n"
        f"1. {_link(74)}"
    )


@pytest.mark.anyio
async def test_report_echoes_only_the_url_never_the_title_or_body() -> None:
    tracker = _Tracker()
    secret = "TOP-SECRET-BODY-TEXT"
    leaky = FactoryPublication(
        ref=PullRequestRef(MEM_REPO, "75"),
        url="https://code.example/acme/widgets/pull/75",
        head_ref=BRANCH,
        state=PullRequestState.OPEN,
        body=f"{REFERENCE}\n{secret}",
        closed_at=None,
        owner_verified=True,
    )

    await report(tracker, ISSUE, Rediscovery("open", (leaky,)))

    _, _, body = tracker.marked_comments.upserts[0]
    assert secret not in body
    assert BRANCH not in body
    assert body.endswith(f"1. {_link(75)}")


@pytest.mark.anyio
@pytest.mark.parametrize("verdict", ["open", "ambiguous", "unconfirmed"])
async def test_report_propagates_a_comment_failure(verdict: str) -> None:
    failure = Unavailable("comments")
    tracker = _Tracker()
    tracker.marked_comments = _Comments(failure=failure)

    with pytest.raises(Unavailable) as raised:
        await report(tracker, ISSUE, Rediscovery(verdict, (_pub(76, REFERENCE),)))  # type: ignore[arg-type]

    assert raised.value is failure


@pytest.mark.anyio
async def test_report_end_to_end_from_a_rediscovery_keeps_the_issue_target() -> None:
    tracker = _Tracker()
    code = _Code(_pub(77, REFERENCE), _pub(78, REFERENCE))

    found = await _verdict(code, tracker=tracker)
    await report(tracker, ISSUE, found)

    assert found.verdict == "ambiguous"
    assert len(tracker.marked_comments.upserts) == 1
    target, _, _ = tracker.marked_comments.upserts[0]
    assert target.kind == "issue"
    assert target.issue == ISSUE
