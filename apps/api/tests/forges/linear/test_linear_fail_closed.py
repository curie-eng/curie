"""Incomplete Linear answers never read as empty or authorized (#6111 AC 2).

Every listing the poll reads (the labelled issues, each issue's history and
comments, the trigger label's ids) is driven to each failure Linear can give:
an ``errors`` array with HTTP 200, a rate limit (HTTP 429, ``RATELIMITED``),
an expired or revoked key (``AUTHENTICATION_ERROR``), a page that says more
follow without an ``endCursor``, partial ``data`` beside an error, a 5xx and a
body that is not JSON. Each raises, no cursor exists, and the retry from the
old cursor still sees every marking. The key is sent as the raw
``Authorization`` value and never appears in a log line or a printed error.
"""

from __future__ import annotations

import logging
import traceback

import httpx
import pytest
from curie_api.forges.config import StaticTokenCredentialConfig
from curie_api.forges.credential_providers import TokenSnapshot
from curie_api.forges.errors import ForgeError, Unauthorized, Unavailable
from curie_api.forges.linear.transport import Forbidden, LinearTransport
from curie_api.forges.types import Disposition
from forge_fakes.linear import API_URL, LABEL, TOKEN, LinearFake, fake_client, linear_tracker

UNAVAILABLE_MODES = ("errors", "ratelimited", "missing_cursor", "partial", "http500", "malformed")
OPERATIONS = ("CurieMarkedIssues", "CurieIssueHistory", "CurieIssueComments", "CurieLabels")


def _printed(error: BaseException) -> str:
    return "".join(traceback.format_exception(error))


def _seed(fake: LinearFake, count: int = 3) -> list[str]:
    starter = fake.add_user("00000000-0000-4000-8000-000000000101", "Ada Starter")
    issues = []
    for n in range(count):
        issue = fake.seed_issue(f"Ticket {n}", "Do the thing.")
        fake.add_label(issue, LABEL, starter)
        fake.add_comment(issue, starter, f"note {n}")
        issues.append(issue.id)
    return issues


@pytest.mark.anyio
@pytest.mark.parametrize("operation", OPERATIONS)
@pytest.mark.parametrize("mode", UNAVAILABLE_MODES)
async def test_a_linear_listing_that_fails_yields_no_cursor_and_the_retry_sees_all(
    fake: LinearFake, operation: str, mode: str
) -> None:
    issues = _seed(fake)
    tracker = linear_tracker(fake)
    fake.fail_next_page(
        after=1 if operation == "CurieMarkedIssues" else 0,
        mode=mode,
        operations=frozenset({operation}),
    )
    with pytest.raises(Unavailable):
        await tracker.poll_marked(None, running=(), answering=())
    page = await tracker.poll_marked(None, running=(), answering=())
    admitted = {n.issue.issue_id for n in page.notices if n.disposition is Disposition.ADMIT}
    assert admitted == set(issues)


@pytest.mark.anyio
@pytest.mark.parametrize("operation", OPERATIONS)
async def test_an_expired_linear_key_is_unauthorized_on_every_listing(
    fake: LinearFake, operation: str
) -> None:
    _seed(fake)
    tracker = linear_tracker(fake)
    fake.fail_next_page(mode="unauthorized", operations=frozenset({operation}))
    with pytest.raises(Unauthorized):
        await tracker.poll_marked(None, running=(), answering=())


@pytest.mark.anyio
async def test_a_revoked_linear_key_is_unauthorized_before_any_listing(fake: LinearFake) -> None:
    _seed(fake)
    fake.revoke_keys()
    tracker = linear_tracker(fake)
    with pytest.raises(Unauthorized) as raised:
        await tracker.poll_marked(None, running=(), answering=())
    assert [r.operation for r in fake.requests] == ["CurieViewer"]
    assert TOKEN not in _printed(raised.value)


@pytest.mark.anyio
async def test_a_complete_linear_answer_still_polls(fake: LinearFake) -> None:
    issues = _seed(fake, 5)
    page = await linear_tracker(fake).poll_marked(None, running=(), answering=())
    assert {n.issue.issue_id for n in page.notices} == set(issues)
    issues_reads = [r for r in fake.requests if r.operation == "CurieMarkedIssues"]
    assert len(issues_reads) == 3


@pytest.mark.anyio
async def test_a_running_linear_issue_read_that_fails_is_retried_not_skipped(
    fake: LinearFake,
) -> None:
    (issue_id,) = _seed(fake, 1)
    tracker = linear_tracker(fake)
    first = await tracker.poll_marked(None, running=(), answering=())
    running = (first.notices[0].issue,)
    fake.remove_label(issue_id, LABEL, fake.creator)
    fake.fail_next_page(mode="errors", operations=frozenset({"CurieIssue"}))
    with pytest.raises(Unavailable):
        await tracker.poll_marked(first.cursor, running=running, answering=())
    again = await tracker.poll_marked(first.cursor, running=running, answering=())
    cancels = [n for n in again.notices if n.disposition is Disposition.CANCEL]
    assert [(n.issue.issue_id, n.actor.id) for n in cancels] == [(issue_id, fake.creator.id)]


def _transport(fake: LinearFake, token: str = TOKEN) -> LinearTransport:
    credential = StaticTokenCredentialConfig(token=token)
    return LinearTransport(
        fake_client(fake),
        entry="acme-linear-workspace",
        api_url=API_URL,
        token=TokenSnapshot(credential),
    )


def _answering(status: int, body: object) -> LinearTransport:
    def handle(request: httpx.Request) -> httpx.Response:
        return httpx.Response(status, json=body)

    credential = StaticTokenCredentialConfig(token=TOKEN)
    return LinearTransport(
        httpx.AsyncClient(transport=httpx.MockTransport(handle)),
        entry="acme-linear-workspace",
        api_url=API_URL,
        token=TokenSnapshot(credential),
    )


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("status", "body", "raised"),
    [
        (401, {}, Unauthorized),
        (403, {}, Forbidden),
        (
            400,
            {"errors": [{"message": "x", "extensions": {"code": "AUTHENTICATION_ERROR"}}]},
            Unauthorized,
        ),
        (
            200,
            {"errors": [{"message": "x", "extensions": {"code": "AUTHENTICATION_ERROR"}}]},
            Unauthorized,
        ),
        (
            429,
            {"errors": [{"message": "slow", "extensions": {"code": "RATELIMITED"}}]},
            Unavailable,
        ),
        (
            200,
            {"errors": [{"message": "slow", "extensions": {"code": "RATELIMITED"}}]},
            Unavailable,
        ),
        (400, {"errors": [{"message": "bad", "extensions": {"code": "INPUT_ERROR"}}]}, Unavailable),
        (200, {"data": {"viewer": {"id": "x"}}, "errors": [{"message": "partial"}]}, Unavailable),
        (200, {"data": None}, Unavailable),
        (200, [], Unavailable),
        (502, {}, Unavailable),
    ],
)
async def test_each_linear_failure_maps_to_its_port_error(
    status: int, body: object, raised: type[ForgeError]
) -> None:
    with pytest.raises(raised) as caught:
        await _answering(status, body).query("query CurieViewer { viewer { id } }", what="viewer")
    assert type(caught.value) is raised


@pytest.mark.anyio
async def test_a_clean_linear_answer_is_its_data() -> None:
    data = await _answering(200, {"data": {"viewer": {"id": "u"}}}).query(
        "query CurieViewer { viewer { id } }", what="viewer"
    )
    assert data == {"viewer": {"id": "u"}}


@pytest.mark.anyio
async def test_a_linear_pagination_loop_that_repeats_a_cursor_is_unavailable() -> None:
    page = {
        "data": {
            "issues": {"nodes": [{"id": "a"}], "pageInfo": {"hasNextPage": True, "endCursor": "c1"}}
        }
    }
    with pytest.raises(Unavailable):
        await _answering(200, page).paginate(
            "query CurieMarkedIssues { x }", {}, ("issues",), what="issues"
        )


@pytest.mark.anyio
async def test_a_linear_mutation_that_reports_no_success_is_unavailable() -> None:
    transport = _answering(200, {"data": {"commentCreate": {"success": False}}})
    with pytest.raises(Unavailable):
        await transport.mutate("mutation X { y }", {}, field="commentCreate", what="comment")


@pytest.mark.anyio
async def test_the_linear_key_is_the_raw_authorization_header(fake: LinearFake) -> None:
    await _transport(fake).query("query CurieViewer { viewer { id } }", what="viewer")
    assert [r.authorization for r in fake.requests] == [TOKEN]
    assert not any((r.authorization or "").startswith("Bearer") for r in fake.requests)


@pytest.mark.anyio
async def test_no_linear_failure_prints_or_logs_the_key(
    fake: LinearFake, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.DEBUG)

    def broken(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError(f"refused with {request.headers['authorization']}")

    credential = StaticTokenCredentialConfig(token=TOKEN)
    transport = LinearTransport(
        httpx.AsyncClient(transport=httpx.MockTransport(broken)),
        entry="acme-linear-workspace",
        api_url=API_URL,
        token=TokenSnapshot(credential),
    )
    with pytest.raises(Unavailable) as raised:
        await transport.query("query CurieViewer { viewer { id } }", what="viewer")
    assert TOKEN not in _printed(raised.value)
    assert TOKEN not in caplog.text
    assert TOKEN not in repr(transport)


@pytest.mark.anyio
async def test_linear_credential_health_reads_the_key_now_and_writes_nothing(
    fake: LinearFake, monkeypatch: pytest.MonkeyPatch
) -> None:
    from curie_api.forge_credential_health import credential_health
    from curie_api.forges.linear.connection import LinearTrackerConnection
    from forge_fakes.linear import TRACKER_NAME, linear_registry

    monkeypatch.setattr(LinearTrackerConnection, "client", lambda self: fake_client(fake))
    registry = linear_registry()

    def linear_entry(report: object) -> tuple[str, str | None]:
        (entry,) = [e for e in report.entries if e.name == TRACKER_NAME]  # type: ignore[attr-defined]
        return entry.authentication, entry.reason

    assert linear_entry(await credential_health(registry)) == ("accepted", None)
    fake.revoke_keys()
    assert linear_entry(await credential_health(registry)) == ("rejected", "unauthorized")
    assert {r.operation for r in fake.requests} == {"CurieViewer"}
    assert fake.writes == 0
