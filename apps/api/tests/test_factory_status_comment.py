"""One bot-authored status comment per request, edited in place (#3077).

The real reconciler drives the threaded GitHub fake from
test_factory_terminus.py, which records every comment create, comment edit,
label add and label removal it receives:
https://docs.github.com/en/rest/issues/comments#update-an-issue-comment
https://docs.github.com/en/rest/pulls/comments#update-a-review-comment-for-a-pull-request
https://docs.github.com/en/rest/issues/labels#add-labels-to-an-issue
https://docs.github.com/en/rest/issues/labels#remove-a-label-from-an-issue

Admission is a signed issues webhook; progress arrives through the real
``/v1/work-item-progress`` route. Machine fixtures drive the events.
"""

from __future__ import annotations

import asyncio
import logging
import re
import sys
import uuid
import xml.etree.ElementTree as ET
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import replace
from datetime import timedelta
from pathlib import Path
from typing import Any

import httpx
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent))

from curie_api import factory_notices
from curie_api.config import get_settings
from curie_api.factory_comment_text import github_ask_line, marker_for
from curie_api.factory_notices import (
    FINAL_MARKER,
    github_status_mention,
    result_section,
    sync_status_comments,
)
from curie_api.forges.types import (
    MarkedComment,
    PullRequest,
    PullRequestRef,
    PullRequestState,
    UpsertResult,
)
from curie_api.github_app import GitHubAppError
from curie_api.github_review_truth import VerifiedRepository
from curie_api.workitem_dispatch import DispatchConflict, acquire, defer
from forge_fakes import factory_wake
from forge_fakes.github import (
    INSTALLATION_ID,
    LABEL,
    MENTION,
    REPO_ID,
    _issue_event,
    _post,
    fake_installation_tokens,
    forges_document,
    forges_env_json,
)
from forge_fakes.github_comments import (  # noqa: F401  (fixtures)
    _LABELS,
    HEAD_A,
    _Credentials,
    _rows,
    admitted,
    check_run,
    ci_entry,
    comments,
)
from forge_fakes.jira import JiraFake, jira_tracker
from forge_fakes.jira import fake_client as jira_client
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, create_async_engine
from test_factory_progress import ACTIVITY, DECLARATION, STAGED_DECLARATION, progress_token, report
from test_factory_terminus import (  # noqa: F401  (fixtures)
    ISSUE_REPLY,
    REPO,
    REVISION_REPLY_COLUMNS,
    REVISION_REPLY_VALUES,
    _attach_publication,
    _attach_revision_publication,
    _finish_unpublished,
    _insert_revision,
    _notices,
    _patches,
    _posts,
    _published_issue,
    _reconcile,
    _request,
    _revision_objective,
    _revision_reply,
    _set_base_ref,
    _start_running,
)

pytestmark = pytest.mark.usefixtures("clean_db")

WORKER = {"X-Curie-Worker-Token": "factory-terminus-worker"}
STATE_LABELS = {
    "curie-factory:queued",
    "curie-factory:running",
    "curie-factory:pr-open",
    "curie-factory:needs-human",
}
WAITING = "_Waiting for the agent to report progress._"
CARD_BASE = "https://curie.example.com"
_PREFLIGHT_NOTE = (
    '{"blocked_services":[],"check":"worker","command":"env '
    'CI_REQUIRE_POSTGRES_TESTS=1 uv run pytest apps/worker/tests -x -q",'
    '"exit_status":0,"missing_binaries":[],"outcome":"passed"}'
)


def _writes(sink: Any) -> list[tuple[str, str, str | None]]:
    return [r for r in sink.requests if r[0] in {"POST", "PATCH", "DELETE"}]


def _label_writes(sink: Any) -> list[tuple[str, str, str | None]]:
    return [r for r in sink.requests if r[0] in {"POST", "DELETE"} and _LABELS.match(r[1])]


def _curie_labels(sink: Any, number: int) -> set[str]:
    return sink.issue_labels.get(number, set()) & STATE_LABELS


def _marked(sink: Any, request_id: uuid.UUID) -> list[dict[str, Any]]:
    everything = list(sink.comments) + [c for listed in sink.lists.values() for c in listed]
    return [c for c in everything if marker_for(request_id) in (c.get("body") or "")]


def _admit(client: Any, github: Any, sink: Any, number: int) -> uuid.UUID:
    github.issue_number = number
    github.labels = [LABEL]
    github.advance_label_event(number)
    sink.issue_labels[number] = {LABEL, "bug"}
    response = _post(client, "issues", _issue_event("labeled", number, label={"name": LABEL}))
    assert response.json()["status"] == "factory_admitted", response.text
    return _request(number)["id"]


def _card_text(client: Any, request_id: uuid.UUID) -> str:
    card = client.get(f"/v1/factory/cards/{_notices(request_id)[0]['card_token']}.svg")
    assert card.status_code == 200, card.text
    return str(card.text)


def _execute(statement: str, params: dict[str, Any]) -> None:
    async def go() -> None:
        engine = create_async_engine(get_settings().database_url)
        try:
            async with engine.begin() as connection:
                await connection.execute(text(statement), params)
        finally:
            await engine.dispose()

    asyncio.run(go())


def _finish_failed(
    client: Any, request_id: uuid.UUID, epoch: int, cause: str, detail: str | None = None
) -> None:
    body: dict[str, Any] = {
        "runtime_epoch": epoch,
        "outcome": "failed",
        "cause": cause,
        "retry_safety": "uncertain",
    }
    if detail is not None:
        body["detail"] = detail
    finished = client.post(
        f"/v1/internal/work-items/requests/{request_id}/finish", headers=WORKER, json=body
    )
    assert finished.status_code == 200, finished.text


@asynccontextmanager
async def _blocked_status_sync(
    client: Any, sink: Any, number: int, *, path: str | None = None
) -> AsyncIterator[tuple[asyncio.Task[None], asyncio.Event]]:
    """Hold the pass on its GET of ``path``, by default the issue read."""

    entered, released = asyncio.Event(), asyncio.Event()
    sink.get_barrier = (
        path or f"/repos/{REPO}/issues/{number}",
        asyncio.get_running_loop(),
        entered,
        released,
    )
    task = asyncio.create_task(client.app.state.work_item_reconciler._sync_status_comments())
    try:
        await asyncio.wait_for(entered.wait(), 5)
        yield task, released
    finally:
        released.set()
        sink.get_barrier = None
        await asyncio.wait_for(task, 10)


def test_concurrent_status_passes_claim_one_row_and_post_one_comment(admitted: Any) -> None:  # noqa: F811
    client, github, sink = admitted
    number = 9953
    request_id = _admit(client, github, sink, number)

    async def go() -> None:
        async with _blocked_status_sync(client, sink, number) as (first, released):
            second = await asyncio.wait_for(
                sync_status_comments(
                    client.app.state.sessionmaker, get_settings(), owner="status-owner-b", limit=1
                ),
                2,
            )
            assert second == 0
            assert _posts(sink) == []
            assert not first.done()
            released.set()
            await asyncio.wait_for(first, 5)

    client.portal.call(go)
    assert len(_posts(sink)) == 1
    assert len(_marked(sink, request_id)) == 1
    row = _rows(
        "SELECT sync_owner, sync_lease_expires_at, attempts "
        "FROM curie.factory_terminal_notices WHERE execution_request_id = :id",
        {"id": request_id},
    )[0]
    assert row == {"sync_owner": None, "sync_lease_expires_at": None, "attempts": 1}


def test_cancelled_status_sync_releases_claim_and_replacement_finalizes(admitted: Any) -> None:  # noqa: F811
    client, github, sink = admitted
    number = 9964
    request_id = _admit(client, github, sink, number)
    _start_running(client, request_id)
    _attach_publication(_request(number)["work_item_id"], status="succeeded", pr=77)
    client.portal.call(client.app.state.work_item_reconciler.run_once)
    assert _request(number)["status"] == "completed"

    async def go() -> None:
        maker = client.app.state.sessionmaker
        with pytest.raises(asyncio.CancelledError):
            async with _blocked_status_sync(client, sink, number) as (sync, _released):
                async with maker() as session:
                    claimed = (
                        await session.execute(
                            text(
                                "SELECT sync_owner, sync_lease_expires_at > clock_timestamp(), "
                                "attempts, finalized_at FROM curie.factory_terminal_notices "
                                "WHERE execution_request_id = :id"
                            ),
                            {"id": request_id},
                        )
                    ).one()
                assert claimed[0].startswith("work-item-reconciler:")
                assert tuple(claimed[1:]) == (True, 0, None)
                assert _posts(sink) == []
                assert sync.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await asyncio.wait_for(sync, 5)
                assert sync.cancelled()
        assert sync.cancelled()
        assert (
            await asyncio.wait_for(
                sync_status_comments(maker, get_settings(), owner="status-owner-b", limit=1), 5
            )
            > 0
        )
        assert (
            await sync_status_comments(maker, get_settings(), owner="status-owner-c", limit=1) == 0
        )

    client.portal.call(go)
    (comment,) = _marked(sink, request_id)
    assert "Status: SUCCEEDED" in comment["body"]
    assert FINAL_MARKER in comment["body"]
    assert len(_posts(sink)) == 1
    row = _rows(
        "SELECT sync_owner, sync_lease_expires_at, attempts, finalized_at, comment_id "
        "FROM curie.factory_terminal_notices WHERE execution_request_id = :id",
        {"id": request_id},
    )[0]
    assert row["sync_owner"] is None
    assert row["sync_lease_expires_at"] is None
    assert row["attempts"] == 1
    assert row["finalized_at"] is not None
    assert row["comment_id"] == comment["id"]


def test_cancelled_stale_status_sync_preserves_replacement_claim(admitted: Any) -> None:  # noqa: F811
    client, github, sink = admitted
    number = 9965
    request_id = _admit(client, github, sink, number)
    epoch = _start_running(client, request_id)
    _finish_failed(client, request_id, epoch, "runner_escalated")

    async def go() -> None:
        maker = client.app.state.sessionmaker
        entered, released = asyncio.Event(), asyncio.Event()
        replacement = None
        statement = text(
            "SELECT sync_owner, sync_lease_expires_at, attempts, finalized_at "
            "FROM curie.factory_terminal_notices WHERE execution_request_id = :id"
        )
        try:
            with pytest.raises(asyncio.CancelledError):
                async with _blocked_status_sync(client, sink, number) as (first, _released):
                    async with maker() as session:
                        await session.execute(
                            text(
                                "UPDATE curie.factory_terminal_notices "
                                "SET sync_lease_expires_at = "
                                "clock_timestamp() - interval '1 second' "
                                "WHERE execution_request_id = :id"
                            ),
                            {"id": request_id},
                        )
                        await session.commit()
                    sink.get_barrier = (
                        f"/repos/{REPO}/issues/{number}",
                        asyncio.get_running_loop(),
                        entered,
                        released,
                    )
                    replacement = asyncio.create_task(
                        sync_status_comments(maker, get_settings(), owner="status-owner-b", limit=1)
                    )
                    await asyncio.wait_for(entered.wait(), 5)
                    async with maker() as session:
                        before = (await session.execute(statement, {"id": request_id})).one()
                        assert await session.scalar(
                            text(
                                "SELECT sync_lease_expires_at > clock_timestamp() "
                                "FROM curie.factory_terminal_notices "
                                "WHERE execution_request_id = :id"
                            ),
                            {"id": request_id},
                        )
                    assert before[0] == "status-owner-b"
                    assert tuple(before[2:]) == (0, None)
                    assert first.cancel()
                    with pytest.raises(asyncio.CancelledError):
                        await asyncio.wait_for(first, 5)
                    assert first.cancelled()
                    async with maker() as session:
                        after = (await session.execute(statement, {"id": request_id})).one()
                    assert after == before
                    assert not replacement.done()
                    assert (
                        await sync_status_comments(
                            maker, get_settings(), owner="status-owner-c", limit=1
                        )
                        == 0
                    )
                    assert _posts(sink) == []
            assert first.cancelled()
        finally:
            released.set()
            sink.get_barrier = None
            if replacement is not None:
                await asyncio.wait_for(replacement, 10)

    client.portal.call(go)
    (comment,) = _marked(sink, request_id)
    assert FINAL_MARKER in comment["body"]
    assert len(_posts(sink)) == 1
    row = _notices(request_id)[0]
    assert row["attempts"] == 1
    assert row["finalized_at"] is not None
    assert row["comment_id"] == comment["id"]


def test_expired_status_claim_is_taken_over_and_old_writeback_is_dropped(
    admitted: Any,  # noqa: F811
    caplog: pytest.LogCaptureFixture,  # noqa: F811
) -> None:
    client, github, sink = admitted
    number = 9954
    request_id = _admit(client, github, sink, number)
    _start_running(client, request_id)
    caplog.set_level(logging.INFO, logger="curie_api.factory_notices")

    async def go() -> None:
        maker = client.app.state.sessionmaker
        async with _blocked_status_sync(client, sink, number) as (first, released):
            async with maker() as session:
                owner = await session.scalar(
                    text(
                        "SELECT sync_owner FROM curie.factory_terminal_notices "
                        "WHERE execution_request_id = :id"
                    ),
                    {"id": request_id},
                )
                assert owner.startswith("work-item-reconciler:")
                await session.execute(
                    text(
                        "UPDATE curie.factory_terminal_notices "
                        "SET sync_lease_expires_at = clock_timestamp() - interval '1 second' "
                        "WHERE execution_request_id = :id"
                    ),
                    {"id": request_id},
                )
                await session.commit()
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=client.app), base_url="http://testserver"
            ) as api:
                response = await api.post(
                    f"/v1/work-item-progress/{request_id}",
                    headers={"X-API-Key": progress_token(request_id)},
                    json={"phase": "read_issue", "declaration": DECLARATION, "activity": ACTIVITY},
                )
                assert response.status_code == 201, response.text
            assert (
                await asyncio.wait_for(
                    sync_status_comments(maker, get_settings(), owner="status-owner-b", limit=1), 5
                )
                > 0
            )
            async with maker() as session:
                before = (
                    (
                        await session.execute(
                            text(
                                "SELECT * FROM curie.factory_terminal_notices "
                                "WHERE execution_request_id = :id"
                            ),
                            {"id": request_id},
                        )
                    )
                    .mappings()
                    .one()
                )
                before = dict(before)
            assert before["sync_owner"] is None
            assert before["sync_lease_expires_at"] is None
            assert before["declaration"] == DECLARATION
            assert before["activity"] == ACTIVITY
            assert not first.done()
            released.set()
            await asyncio.wait_for(first, 5)
            async with maker() as session:
                after = (
                    (
                        await session.execute(
                            text(
                                "SELECT * FROM curie.factory_terminal_notices "
                                "WHERE execution_request_id = :id"
                            ),
                            {"id": request_id},
                        )
                    )
                    .mappings()
                    .one()
                )
            assert dict(after) == before

    client.portal.call(go)
    assert any(
        record.levelno == logging.INFO
        and re.search(r"(?:stale|lost|drop|skip)", record.getMessage(), re.IGNORECASE)
        for record in caplog.records
        if record.name == "curie_api.factory_notices"
    )


def test_state_label_change_reads_once_adds_once_and_removes_only_old_label(admitted: Any) -> None:  # noqa: F811
    client, github, sink = admitted
    number = 9955
    request_id = _admit(client, github, sink, number)
    _reconcile()
    sink.requests.clear()
    _start_running(client, request_id)
    _reconcile()
    path = f"/repos/{REPO}/issues/{number}/labels"
    label_calls = [
        (method, called) for method, called, _body in sink.requests if _LABELS.match(called)
    ]
    assert label_calls == [
        ("GET", path),
        ("POST", path),
        ("DELETE", f"{path}/curie-factory:queued"),
    ]
    assert sink.issue_labels[number] == {LABEL, "bug", "curie-factory:running"}
    sink.requests.clear()
    _reconcile()
    assert _label_writes(sink) == []


def test_state_labels_on_later_pages_are_removed_and_human_labels_are_preserved(
    admitted: Any,  # noqa: F811
) -> None:
    client, github, sink = admitted
    number = 9962
    request_id = _admit(client, github, sink, number)
    _reconcile()
    human_labels = {f"aaa-example-label-{index:03d}" for index in range(100)} | {LABEL, "bug"}
    sink.issue_labels[number] = human_labels | {"curie-factory:queued"}
    sink.requests.clear()
    sink.label_pages.clear()
    _start_running(client, request_id)

    _reconcile()

    pages = [page for issue, page in sink.label_pages if issue == number]
    assert len(pages) >= 2
    assert pages == list(range(1, len(pages) + 1))
    path = f"/repos/{REPO}/issues/{number}/labels"
    assert _label_writes(sink) == [
        ("POST", path, '["curie-factory:running"]'),
        ("DELETE", f"{path}/curie-factory:queued", None),
    ]
    assert sink.issue_labels[number] == human_labels | {"curie-factory:running"}
    assert _notices(request_id)[0]["applied_label"] == "curie-factory:running"


@pytest.mark.parametrize("status", [403, 500])
def test_failed_second_label_page_does_not_write_or_settle_and_next_pass_recovers(
    admitted: Any,  # noqa: F811
    status: int,
) -> None:
    client, github, sink = admitted
    number = 9963
    request_id = _admit(client, github, sink, number)
    _reconcile()
    human_labels = {f"aaa-example-label-{index:03d}" for index in range(100)} | {LABEL, "bug"}
    original = human_labels | {"curie-factory:queued"}
    sink.issue_labels[number] = original.copy()
    sink.label_page_statuses[(number, 2)] = status
    sink.requests.clear()
    sink.label_pages.clear()
    _start_running(client, request_id)

    _reconcile()

    assert sink.label_pages == [(number, 1), (number, 2)]
    assert _label_writes(sink) == []
    assert sink.issue_labels[number] == original
    assert _notices(request_id)[0]["applied_label"] == "curie-factory:queued"

    sink.label_page_statuses.clear()
    sink.requests.clear()
    sink.label_pages.clear()
    _reconcile()

    pages = [page for issue, page in sink.label_pages if issue == number]
    assert len(pages) >= 2
    assert pages == list(range(1, len(pages) + 1))
    assert sink.issue_labels[number] == human_labels | {"curie-factory:running"}
    assert _notices(request_id)[0]["applied_label"] == "curie-factory:running"
    assert len(_label_writes(sink)) == 2


def test_credential_mint_failure_releases_status_claim_and_next_pass_retries(
    admitted: Any,  # noqa: F811
    monkeypatch: pytest.MonkeyPatch,  # noqa: F811
) -> None:
    client, github, sink = admitted
    request_id = _admit(client, github, sink, 9961)

    class RefusedCredentials(_Credentials):
        def token_for_verified_installation(self, repo: str, installation_id: int) -> str:
            raise GitHubAppError("fixture installation token mint refused")

    async def go() -> None:
        fake_installation_tokens(monkeypatch, RefusedCredentials())
        assert (
            await sync_status_comments(
                client.app.state.sessionmaker, get_settings(), owner="retry-owner", limit=1
            )
            == 0
        )
        async with client.app.state.sessionmaker() as session:
            row = (
                (
                    await session.execute(
                        text(
                            "SELECT attempts, sync_owner, sync_lease_expires_at, refused_at "
                            "FROM curie.factory_terminal_notices WHERE execution_request_id = :id"
                        ),
                        {"id": request_id},
                    )
                )
                .mappings()
                .one()
            )
        assert dict(row) == {
            "attempts": 1,
            "sync_owner": None,
            "sync_lease_expires_at": None,
            "refused_at": None,
        }
        assert sink.requests == []
        fake_installation_tokens(monkeypatch, _Credentials())
        assert (
            await sync_status_comments(
                client.app.state.sessionmaker, get_settings(), owner="retry-owner", limit=1
            )
            > 0
        )

    client.portal.call(go)
    assert len(_posts(sink)) == 1
    assert _notices(request_id)[0]["attempts"] == 2


def test_slow_github_call_logs_one_sanitized_warning_and_row_summary(
    admitted: Any,  # noqa: F811
    caplog: pytest.LogCaptureFixture,  # noqa: F811
) -> None:
    client, github, sink = admitted
    number = 9957
    _admit(client, github, sink, number)
    caplog.set_level(logging.INFO, logger="curie_api.factory_notices")
    caplog.set_level(logging.INFO, logger="curie_api.forges.github.marked_comments")

    async def go() -> None:
        async with _blocked_status_sync(client, sink, number) as (sync, released):
            await asyncio.sleep(2.05)
            released.set()
            await asyncio.wait_for(sync, 5)

    client.portal.call(go)
    warnings = [
        record
        for record in caplog.records
        if record.name == "curie_api.forges.github.marked_comments"
        and record.levelno == logging.WARNING
    ]
    assert len(warnings) == 1
    message = warnings[0].getMessage()
    assert "GET" in message
    assert "200" in message
    assert "elapsed" in message
    assert "{" in message and "}" in message
    assert str(number) not in message
    assert REPO not in message
    assert "ghs_factory_terminus_fixture" not in caplog.text
    summaries = [
        record.getMessage()
        for record in caplog.records
        if record.name == "curie_api.factory_notices"
        and record.levelno == logging.INFO
        and "elapsed" in record.getMessage()
        and "call" in record.getMessage()
    ]
    assert len(summaries) == 1


def _reconcile_later(seconds: int) -> None:
    """Advance only the reconciler clock. Stored deadlines stay write-once."""

    import curie_api.workitems.lifecycle as workitems

    original = workitems.database_now

    async def later(session: AsyncSession) -> Any:
        real = await original(session)
        return real + timedelta(seconds=seconds)

    workitems.database_now = later
    try:
        _reconcile()
    finally:
        workitems.database_now = original


def _observe_termination(client: Any, request_id: uuid.UUID) -> None:
    claimed = client.post(
        f"/v1/internal/work-items/requests/{request_id}/termination/claim",
        headers=WORKER,
        json={"owner": "factory-owner"},
    )
    assert claimed.status_code == 200, claimed.text
    recorded = client.post(
        f"/v1/internal/work-items/requests/{request_id}/termination",
        headers=WORKER,
        json={
            "runtime_epoch": claimed.json()["runtime_epoch"],
            "expected_request_version": claimed.json()["request_version"],
            "observation": "runtime stopped",
        },
    )
    assert recorded.status_code == 200, recorded.text


# --- 1: created at admission ------------------------------------------------------


def test_admission_creates_one_queued_status_comment(admitted: Any) -> None:  # noqa: F811
    client, github, sink = admitted
    number = 9901
    request_id = _admit(client, github, sink, number)
    _reconcile()

    posts = _posts(sink)
    assert [path for path, _ in posts] == [f"/repos/{REPO}/issues/{number}/comments"]
    body = posts[0][1] or ""
    assert marker_for(request_id) in body
    assert "Status: QUEUED" in body
    assert WAITING in body
    assert FINAL_MARKER not in body
    assert "![Curie status]" not in body
    assert github_ask_line(MENTION, "issue") in body
    assert "comment on this pull request." not in body
    assert _curie_labels(sink, number) == {"curie-factory:queued"}
    # Human and admission labels are never touched.
    assert {LABEL, "bug"} <= sink.issue_labels[number]
    row = _notices(request_id)[0]
    assert row["comment_list"] == "issue"
    assert row["finalized_at"] is None


def _set_card_base_url(monkeypatch: pytest.MonkeyPatch, key_dir: Path) -> None:
    """Give the running factory's forge config a public card origin."""

    document = forges_document(api_url=get_settings().github_api_url, card_base_url=CARD_BASE)
    monkeypatch.setenv("CURIE_FORGES", forges_env_json(document, key_dir))
    get_settings.cache_clear()


def test_the_card_image_is_linked_when_a_base_url_is_set(
    admitted: Any,  # noqa: F811
    monkeypatch: pytest.MonkeyPatch,  # noqa: F811
    tmp_path: Path,
) -> None:
    client, github, sink = admitted
    _set_card_base_url(monkeypatch, tmp_path)
    number = 9902
    request_id = _admit(client, github, sink, number)
    _reconcile()

    token = _notices(request_id)[0]["card_token"]
    body = _posts(sink)[0][1] or ""
    assert f"![Curie status]({CARD_BASE}/v1/factory/cards/{token}.svg)" in body
    assert "width" not in body
    # The card carries the phases, so the comment adds no placeholder (#3125).
    assert WAITING not in body
    assert "Status: QUEUED" in body


def test_a_card_url_replaces_the_checklist_as_phases_advance(
    admitted: Any,  # noqa: F811
    monkeypatch: pytest.MonkeyPatch,  # noqa: F811
    tmp_path: Path,
) -> None:
    client, github, sink = admitted
    _set_card_base_url(monkeypatch, tmp_path)
    number = 9912
    request_id = _admit(client, github, sink, number)
    _reconcile()
    token = _notices(request_id)[0]["card_token"]
    sink.requests.clear()

    _start_running(client, request_id)
    for phase, loop_round in (("read_issue", None), ("plan", 1)):
        assert report(client, request_id, phase, round=loop_round).status_code == 201
    _reconcile()

    body = _patches(sink)[-1][1] or ""
    assert f"![Curie status]({CARD_BASE}/v1/factory/cards/{token}.svg)" in body
    assert "Status: RUNNING" in body
    assert "- [" not in body
    assert "Read issue" not in body
    assert WAITING not in body
    assert marker_for(request_id) in body
    assert github_ask_line(MENTION, "issue") in body
    assert "comment on this pull request." not in body


def test_github_issue_status_comment_says_comment_on_this_issue(admitted: Any) -> None:  # noqa: F811
    client, github, sink = admitted
    number = 9929
    request_id = _admit(client, github, sink, number)
    _reconcile()

    body = _posts(sink)[0][1] or ""
    ask = "Ask the factory: comment on this issue and mention @curie."
    assert "Status: QUEUED" in body
    assert WAITING in body
    assert marker_for(request_id) in body
    assert body.rstrip("\n").splitlines()[-1] == ask
    assert body.index("</details>") < body.index(marker_for(request_id)) < body.index(ask)
    assert body.count(ask) == 1
    assert "comment on this pull request" not in body
    assert "first 10 revisions" not in body


def _assert_one_current_ask_line(body: str) -> None:
    """Exactly one ask line, the current text, one blank line after the body text.

    Anything after it is a platform annotation line; none may be an ask line.
    """

    lines = body.rstrip("\n").splitlines()
    asks = [i for i, line in enumerate(lines) if line.startswith("Ask the factory:")]
    assert len(asks) == 1, body
    at = asks[0]
    assert lines[at] == github_ask_line(MENTION, "pull_request")
    assert lines[at - 1] == "" and lines[at - 2].strip()
    assert f"mention @{MENTION} on this pull request" not in body


def test_pull_request_follow_up_replaces_the_previous_ask_wording(admitted: Any) -> None:  # noqa: F811
    client, github, sink = admitted
    _number, request_id = _running_revision(client, github, sink, "issuecomment-9930")
    _reconcile()
    (comment,) = _marked(sink, request_id)
    body = comment["body"]
    old = f"Ask the factory: mention @{MENTION} on this pull request."
    seeded = body.replace(github_ask_line(MENTION, "pull_request"), old)
    assert old in seeded and github_ask_line(MENTION, "pull_request") not in seeded

    # The real writer's last step, applied to a body carrying the old wording.
    rewritten = factory_notices.append_github_ask_line(seeded, MENTION, "pull_request")

    assert old not in rewritten
    assert marker_for(request_id) in rewritten
    _assert_one_current_ask_line(rewritten)


def test_non_github_status_comments_omit_the_factory_ask_line(admitted: Any) -> None:  # noqa: F811
    assert admitted
    settings = get_settings()
    for kind in ("gitlab", "bitbucket_cloud", "bitbucket_dc", "jira_cloud"):
        assert github_status_mention(settings, kind) is None
    assert github_status_mention(settings, "github") == MENTION


class _RecordedComments:
    """The port the status sync posts through, keeping each rendered body."""

    def __init__(self) -> None:
        self.bodies: list[str] = []

    async def upsert_marked(self, target: Any, marker: str, body: str) -> UpsertResult:
        self.bodies.append(body)
        return UpsertResult(MarkedComment("1", target, body), written=True)


class _RecordingTracker:
    def __init__(self, posted: _RecordedComments) -> None:
        self.marked_comments = posted
        self.capabilities: dict[Any, Any] = {}

    async def set_state_label(self, issue: Any, *, add: str | None, remove: Any) -> None:
        return None


def _retarget_tracker(work_item_id: uuid.UUID, kind: str) -> None:
    """Point one admitted work item at another tracker kind.

    The identity trigger guards ``tracker_kind``, so it is off for this write,
    the same way a row an earlier admission stored is rewritten in tests.
    """

    async def run() -> None:
        engine = create_async_engine(get_settings().database_url)
        try:
            async with engine.begin() as connection:
                await connection.execute(text("SET LOCAL session_replication_role = replica"))
                await connection.execute(
                    text("UPDATE curie.work_items SET tracker_kind = :kind WHERE id = :id"),
                    {"kind": kind, "id": work_item_id},
                )
        finally:
            await engine.dispose()

    asyncio.run(run())


@pytest.mark.parametrize("kind", ["gitlab", "bitbucket_cloud", "bitbucket_dc"])
def test_gitlab_and_bitbucket_status_comments_omit_the_ask_line(
    admitted: Any,  # noqa: F811
    monkeypatch: pytest.MonkeyPatch,
    kind: str,
) -> None:
    """The reconciler renders the comment, then the port posts that body."""

    client, github, sink = admitted
    number = {"gitlab": 9941, "bitbucket_cloud": 9942, "bitbucket_dc": 9943}[kind]
    request_id = _admit(client, github, sink, number)
    _retarget_tracker(_request(number)["work_item_id"], kind)
    posted = _RecordedComments()
    monkeypatch.setattr(
        factory_notices,
        "tracker_for_work_item",
        lambda *_args, **_kwargs: _RecordingTracker(posted),
    )
    monkeypatch.setattr(
        factory_notices, "code_host_for_repository", lambda *_args, **_kwargs: object()
    )

    _reconcile()

    assert len(posted.bodies) == 1
    body = posted.bodies[0]
    assert "Status: QUEUED" in body
    assert WAITING in body
    assert marker_for(request_id) in body
    assert "Ask the factory" not in body
    assert github_ask_line(MENTION, "pull_request") not in body


# --- 2: edited in place as phases advance --------------------------------------------


def test_old_shape_comment_is_rewritten_in_place(admitted: Any) -> None:  # noqa: F811
    client, github, sink = admitted
    number = 9904
    request_id = _admit(client, github, sink, number)
    _reconcile()
    (comment,) = _marked(sink, request_id)
    comment_id = comment["id"]
    comment["body"] = f"Old status text\n\nStatus: QUEUED\n\n{marker_for(request_id)}\n"
    _execute(
        "UPDATE curie.factory_terminal_notices SET comment_id = NULL, comment_list = NULL, "
        "posted_at = NULL, rendered_digest = NULL, scan_page = 1 "
        "WHERE execution_request_id = :id",
        {"id": request_id},
    )
    assert _notices(request_id)[0]["comment_id"] is None
    sink.requests.clear()

    _start_running(client, request_id)
    _reconcile()

    (updated,) = _marked(sink, request_id)
    assert updated["id"] == comment_id
    assert _notices(request_id)[0]["comment_id"] == comment_id
    assert updated["body"].startswith("Curie · ")
    assert "<details><summary>Details</summary>" in updated["body"]
    assert "Old status text" not in updated["body"]
    assert _posts(sink) == []
    assert len(_patches(sink)) == 1


def test_progress_edits_the_same_comment_and_moves_the_label_to_running(
    admitted: Any,  # noqa: F811
) -> None:
    client, github, sink = admitted
    number = 9903
    request_id = _admit(client, github, sink, number)
    _reconcile()
    comment_id = _notices(request_id)[0]["comment_id"]
    sink.requests.clear()

    _start_running(client, request_id)
    for phase, loop_round in (("read_issue", None), ("pin_criteria", None), ("plan", 1)):
        assert report(client, request_id, phase, round=loop_round).status_code == 201
    _reconcile()

    assert _posts(sink) == []
    patches = _patches(sink)
    assert [path for path, _ in patches] == [f"/repos/{REPO}/issues/comments/{comment_id}"]
    body = patches[0][1] or ""
    assert "- [x] Read issue" in body
    assert "- [x] Pin acceptance criteria" in body
    assert "- [ ] **Plan** (in progress, round 1 of 3)" in body
    assert "- [ ] Plan review" in body
    assert "- [ ] Wait for CI" in body
    assert "Status: RUNNING" in body
    assert WAITING not in body
    assert FINAL_MARKER not in body
    # Model notes never reach the Markdown, only the card.
    assert marker_for(request_id) in body
    assert (
        "POST",
        f"/repos/{REPO}/issues/{number}/labels",
        '["curie-factory:running"]',
    ) in sink.requests
    assert (
        "DELETE",
        f"/repos/{REPO}/issues/{number}/labels/curie-factory:queued",
        None,
    ) in sink.requests
    assert _curie_labels(sink, number) == {"curie-factory:running"}
    assert {LABEL, "bug"} <= sink.issue_labels[number]

    sink.requests.clear()
    _reconcile()
    assert _writes(sink) == []


def test_a_note_is_not_rendered_into_the_comment(admitted: Any) -> None:  # noqa: F811
    client, github, sink = admitted
    number = 9904
    request_id = _admit(client, github, sink, number)
    _start_running(client, request_id)
    note = "ping @octocat and see [this](https://evil.example)"
    assert report(client, request_id, "read_issue", note=note).status_code == 201
    _reconcile()
    (comment,) = _marked(sink, request_id)
    assert "@octocat" not in comment["body"]
    assert "evil.example" not in comment["body"]


def test_live_status_comment_and_card_skip_verification_preflight_after_agent_note(
    admitted: Any,  # noqa: F811
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    client, github, sink = admitted
    _set_card_base_url(monkeypatch, tmp_path)
    number = 9948
    request_id = _admit(client, github, sink, number)
    _start_running(client, request_id)
    assert report(client, request_id, "plan", round=1, note="Planning the fix").status_code == 201
    _execute(
        "INSERT INTO curie.execution_request_phase_reports (execution_request_id, phase, note) "
        "VALUES (:id, 'verification_preflight', :note)",
        {"id": request_id, "note": _PREFLIGHT_NOTE},
    )
    _reconcile()

    (comment,) = _marked(sink, request_id)
    body = comment["body"]
    assert "Planning the fix" in body
    assert "blocked_services" not in body
    assert "verification_preflight" not in body
    matched = re.search(
        rf"!\[Curie status\]\({re.escape(CARD_BASE)}(/v1/factory/cards/[0-9a-f]{{64}}\.svg)\)",
        body,
    )
    assert matched is not None
    card = client.get(matched.group(1))
    assert card.status_code == 200, card.text
    assert "Planning the fix" in card.text
    assert "blocked_services" not in card.text


def test_live_status_comment_and_card_show_no_note_when_only_preflight_exists(
    admitted: Any,  # noqa: F811
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    client, github, sink = admitted
    _set_card_base_url(monkeypatch, tmp_path)
    number = 9949
    request_id = _admit(client, github, sink, number)
    _start_running(client, request_id)
    _execute(
        "INSERT INTO curie.execution_request_phase_reports (execution_request_id, phase, note) "
        "VALUES (:id, 'verification_preflight', :note)",
        {"id": request_id, "note": _PREFLIGHT_NOTE},
    )
    _reconcile()

    (comment,) = _marked(sink, request_id)
    body = comment["body"]
    assert "No progress note reported" in body
    assert "blocked_services" not in body
    matched = re.search(
        rf"!\[Curie status\]\({re.escape(CARD_BASE)}(/v1/factory/cards/[0-9a-f]{{64}}\.svg)\)",
        body,
    )
    assert matched is not None
    card = client.get(matched.group(1))
    assert card.status_code == 200, card.text
    assert "No progress note reported" in card.text
    assert "blocked_services" not in card.text


def test_diff_review_failure_keeps_completed_phases_after_renewed_plan_review(
    admitted: Any,  # noqa: F811
) -> None:
    client, github, sink = admitted
    request_id = _admit(client, github, sink, 9924)
    _reconcile()
    comment_id = _notices(request_id)[0]["comment_id"]
    sink.requests.clear()
    epoch = _start_running(client, request_id)
    for phase, loop_round in (
        ("plan", 1),
        ("plan_review", 1),
        ("failing_test", None),
        ("implement", 1),
        ("review_diff", 1),
        ("plan_review", 2),
    ):
        response = report(
            client, request_id, phase, round=loop_round, declaration=STAGED_DECLARATION
        )
        assert response.status_code == 201, response.text
    _finish_failed(client, request_id, epoch, "runner_escalated")
    _reconcile()

    assert _posts(sink) == []
    assert [path for path, _ in _patches(sink)] == [f"/repos/{REPO}/issues/comments/{comment_id}"]
    (comment,) = _marked(sink, request_id)
    body = comment["body"]
    for label in ("Plan", "Plan review", "Failing test", "Implement"):
        assert f"[x] {label}" in body
    assert "[ ] **Review diff** (stopped here)" in body
    assert "in progress" not in body
    assert "[ ] Publish PR" in body
    assert "Status: NEEDS HUMAN" in body
    assert "Status: FAILED" not in body
    assert FINAL_MARKER in body

    token = _notices(request_id)[0]["card_token"]
    card = client.get(f"/v1/factory/cards/{token}.svg")
    assert card.status_code == 200, card.text
    stages = {
        node.get("data-stage"): set((node.get("class") or "").split())
        for node in ET.fromstring(card.text).iter()
        if node.get("data-stage")
    }
    assert all("done" in stages[stage] for stage in ("plan", "plan_review", "implement"))
    assert "blocked" in stages["review_diff"]
    assert "pending" in stages["wait_ci"]


def test_phase_labels_are_markdown_escaped(admitted: Any) -> None:  # noqa: F811
    client, github, sink = admitted
    number = 9905
    request_id = _admit(client, github, sink, number)
    _start_running(client, request_id)
    declaration = {
        "phases": [
            {"id": "look", "label": "Look *here* [x](y)"},
            {"id": "done_now", "label": "Done"},
        ],
        "loops": [],
    }
    assert report(client, request_id, "done_now", declaration=declaration).status_code == 201
    _reconcile()
    (comment,) = _marked(sink, request_id)
    assert r"- [x] Look \*here\* \[x\]\(y\)" in comment["body"]


# --- 3: completed, one comment, no separate final comment ---------------------------------


def test_completion_patches_the_pr_link_and_finalizes(admitted: Any) -> None:  # noqa: F811
    client, github, sink = admitted
    number = 9906
    request_id = _admit(client, github, sink, number)
    _reconcile()
    comment_id = _notices(request_id)[0]["comment_id"]
    _start_running(client, request_id)
    assert report(client, request_id, "publish").status_code == 201
    work_item_id = _request(number)["work_item_id"]
    _attach_publication(work_item_id, status="succeeded", pr=77)
    sink.requests.clear()
    _reconcile()

    assert _request(number)["status"] == "completed"
    assert _posts(sink) == []
    patches = _patches(sink)
    assert patches and {path for path, _ in patches} == {
        f"/repos/{REPO}/issues/comments/{comment_id}"
    }
    body = patches[-1][1] or ""
    pr_url = f"https://github.com/{REPO}/pull/77"
    assert f"Completed: {pr_url}" in body
    assert "Status: SUCCEEDED" in body
    assert "- [x] Wait for CI" in body
    assert (
        body.index("Completed:")
        < body.index("Status: SUCCEEDED")
        < body.index(FINAL_MARKER)
        < body.index(marker_for(request_id))
    )
    assert _notices(request_id)[0]["finalized_at"] is not None
    assert _curie_labels(sink, number) == {"curie-factory:pr-open"}
    assert sink.posts == 1
    assert len(_marked(sink, request_id)) == 1

    sink.requests.clear()
    _reconcile()
    assert _writes(sink) == []


def test_a_preexisting_base_failure_is_named_in_the_final_comment(admitted: Any) -> None:  # noqa: F811
    """#4105 AC5: a check also failing on the base branch completes with a note."""

    client, github, sink = admitted
    number = 9923
    base_head = "d4" * 20
    request_id = _admit(client, github, sink, number)
    _reconcile()
    comment_id = _notices(request_id)[0]["comment_id"]
    _start_running(client, request_id)
    assert report(client, request_id, "publish").status_code == 201
    work_item_id = _request(number)["work_item_id"]
    sink.ci_scripts = {
        HEAD_A: [ci_entry(check_run("pip-audit", conclusion="failure"), check_run("lint"))],
        base_head: [ci_entry(check_run("pip-audit", conclusion="failure"), check_run("lint"))],
    }
    sink.branches = {"main": base_head}
    _attach_publication(work_item_id, status="succeeded", pr=77)
    _set_base_ref(work_item_id, "main")
    sink.requests.clear()
    _reconcile()

    assert _request(number)["status"] == "completed"
    patches = _patches(sink)
    assert patches and {path for path, _ in patches} == {
        f"/repos/{REPO}/issues/comments/{comment_id}"
    }
    body = patches[-1][1] or ""
    assert f"Completed: https://github.com/{REPO}/pull/77" in body
    assert "Status: SUCCEEDED" in body
    assert "Also failing on the base branch, not caused by this change: pip-audit" in body
    assert _notices(request_id)[0]["finalized_at"] is not None


def test_a_pending_publication_shows_publishing_and_stays_live(admitted: Any) -> None:  # noqa: F811
    client, github, sink = admitted
    number = 9907
    request_id = _admit(client, github, sink, number)
    _start_running(client, request_id)
    _attach_publication(_request(number)["work_item_id"], status="approved", pr=None)
    _reconcile()
    (comment,) = _marked(sink, request_id)
    assert FINAL_MARKER not in comment["body"]
    assert "Status: PUBLISHING" in comment["body"]
    assert _notices(request_id)[0]["finalized_at"] is None


# --- the ticket links the pull request once, from the request that opened it (#4744) ---------


class _JiraLinkPorts:
    """The tracker and code host one port pass sees: comments are accepted,
    the pull request is read back from its number, and the link is the real
    Jira tracker writing to the Jira fake, recorded per linking request."""

    def __init__(self, tracker: Any, request_id: uuid.UUID, linked: list[uuid.UUID]) -> None:
        self.jira, self.request_id, self.linked = tracker, request_id, linked
        self.marked_comments = self

    @property
    def capabilities(self) -> Any:
        return self.jira.capabilities

    async def upsert_marked(self, target: Any, marker: str, body: str) -> UpsertResult:
        return UpsertResult(MarkedComment("1", target, body), written=True)

    async def read_pull_request(self, ref: PullRequestRef) -> PullRequest:
        return PullRequest(
            ref=ref,
            head_sha=HEAD_A,
            head_ref="curie/publication",
            base_ref="main",
            state=PullRequestState.OPEN,
            url=f"https://github.com/{REPO}/pull/{ref.number}",
        )

    async def link_pull_request(self, issue: Any, pull: PullRequest) -> None:
        self.linked.append(self.request_id)
        await self.jira.link_pull_request(issue, pull)


def _link_through_jira(
    monkeypatch: pytest.MonkeyPatch, jira: JiraFake
) -> tuple[list[uuid.UUID], Any]:
    """Route every status pass through the port comment sync against a Jira
    ticket; returns the requests that wrote a remote link, in order, and the
    ticket."""

    issue = jira.seed_issue("Ticket")
    linked: list[uuid.UUID] = []

    async def sync_one(client: Any, settings: Any, claim: Any, _verified_repository: Any) -> int:
        if claim.row.finalized_at is not None:
            return 0
        async with jira_client(jira) as http:
            ports = _JiraLinkPorts(
                jira_tracker(jira, client=http), claim.row.execution_request_id, linked
            )
            return await factory_notices._sync_port_comment(
                ports,  # type: ignore[arg-type]
                ports,  # type: ignore[arg-type]
                replace(claim, tracker_issue=jira.ref(issue)),
            )

    monkeypatch.setattr(factory_notices, "_sync_one", sync_one)
    return linked, issue


def _bind_lineage_pr(
    work_item_id: uuid.UUID, pr: int, *, publication_request_id: uuid.UUID
) -> None:
    _execute(
        "WITH bound_lineage AS ("
        "UPDATE curie.thread_publication_lineages AS l SET pr_number = :pr, pr_url = :url, "
        "head_sha = :head, code_host_kind = w.code_host_kind, "
        "code_host_host = w.code_host_host, repository_project_id = w.repository_project_id, "
        "code_host_installation_id = w.code_host_installation_id, code_host_pr_id = :node_id, "
        "base_ref = w.base_branch, base_sha = w.base_commit, version = l.version + 1 "
        "FROM curie.work_items AS w WHERE w.id = :id AND l.id = ("
        "SELECT lineage_id FROM curie.publications WHERE execution_request_id = :request_id) "
        "RETURNING l.id) "
        "UPDATE curie.work_items AS w SET publication_lineage_id = l.id, "
        "version = w.version + 1 FROM bound_lineage AS l WHERE w.id = :id",
        {
            "pr": pr,
            "url": f"https://github.com/{REPO}/pull/{pr}",
            "head": HEAD_A,
            "node_id": f"PR_fixture_{work_item_id.hex}",
            "request_id": publication_request_id,
            "id": work_item_id,
        },
    )


def _second_request(client: Any, work_item_id: uuid.UUID, number: int, objective: str) -> uuid.UUID:
    request_id = _insert_revision(work_item_id, number, objective, ISSUE_REPLY)
    _start_running(client, request_id)
    assert report(client, request_id, "implement", round=1).status_code == 201
    return request_id


def test_failed_first_publication_then_second_opens_pr_links_once(
    admitted: Any,  # noqa: F811
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client, github, sink = admitted
    jira = JiraFake()
    linked, ticket = _link_through_jira(monkeypatch, jira)
    number = 9931
    first = _admit(client, github, sink, number)
    _start_running(client, first)
    work_item_id = _request(number)["work_item_id"]
    # The first publication fails before any push: its lineage has no pull request.
    _attach_publication(work_item_id, status="failed", pr=None)
    _reconcile()
    assert (_request(number)["status"], _request(number)["terminal_cause"]) == (
        "failed",
        "publication_failed",
    )
    assert linked == []

    second = _second_request(client, work_item_id, number, "Fix the parser")
    _bind_lineage_pr(work_item_id, 81, publication_request_id=first)
    _attach_revision_publication(work_item_id, second, head_sha=HEAD_A)
    _reconcile()
    _reconcile()

    assert linked == [second]
    (link,) = jira.issue(ticket.id).remote_links
    assert link["globalId"] == f"https://github.com/{REPO}/pull/81"
    assert len(jira.requests_of("remote_link_create")) == 1


def test_revision_request_does_not_link_again(
    admitted: Any,  # noqa: F811
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client, github, sink = admitted
    jira = JiraFake()
    linked, ticket = _link_through_jira(monkeypatch, jira)
    number = 9932
    first = _admit(client, github, sink, number)
    _start_running(client, first)
    work_item_id = _request(number)["work_item_id"]
    _attach_publication(work_item_id, status="succeeded", pr=82)
    _reconcile()
    assert linked == [first]

    revision = _second_request(
        client, work_item_id, number, _revision_objective(82, "issuecomment-1")
    )
    _attach_revision_publication(work_item_id, revision)
    _reconcile()
    _reconcile()

    assert linked == [first]
    assert len(jira.requests_of("remote_link_create")) == 1
    assert len(jira.issue(ticket.id).remote_links) == 1


# --- 4 and 5: failure and cancel -----------------------------------------------------------


def test_a_failure_patches_the_plain_reason_and_needs_a_human(admitted: Any) -> None:  # noqa: F811
    client, github, sink = admitted
    number = 9908
    request_id = _admit(client, github, sink, number)
    _reconcile()
    epoch = _start_running(client, request_id)
    _finish_failed(
        client, request_id, epoch, "runner_escalated", detail="the tool call kept failing"
    )
    _reconcile()

    (comment,) = _marked(sink, request_id)
    body = comment["body"]
    assert body.startswith("Curie · stopped: Could not complete:")
    assert "## Run outcome" not in body
    assert "## Additional run evidence" not in body
    assert "Details: the tool call kept failing" in body
    assert "Provider message" not in body
    assert "Cause: runner_escalated" in body
    assert "Status: NEEDS HUMAN" in body
    assert "Status: FAILED" not in body
    assert FINAL_MARKER in body
    assert _curie_labels(sink, number) == {"curie-factory:needs-human"}
    assert sink.posts == 1


def test_sandbox_termination_comment_shows_kubernetes_reason(admitted: Any) -> None:  # noqa: F811
    client, github, sink = admitted
    number = 9922
    request_id = _admit(client, github, sink, number)
    _reconcile()
    comment_id = _notices(request_id)[0]["comment_id"]
    sink.requests.clear()

    epoch = _start_running(client, request_id)
    detail = 'Kubernetes reason: Evicted: EmptyDir volume "workspace" exceeded its limit'
    _finish_failed(client, request_id, epoch, "sandbox_terminated", detail=detail)
    _reconcile()

    assert _posts(sink) == []
    assert [path for path, _ in _patches(sink)] == [f"/repos/{REPO}/issues/comments/{comment_id}"]
    (comment,) = _marked(sink, request_id)
    body = comment["body"]
    assert body.startswith("Curie · stopped: Could not complete: the sandbox terminated")
    assert "## Run outcome" not in body
    assert f"Details: {detail}" in body
    assert "Provider message:" not in body
    assert "Cause: sandbox_terminated" in body
    assert "Failure class: sandbox-terminated" in body
    assert "Status: NEEDS HUMAN" in body
    assert "Status: FAILED" not in body
    assert FINAL_MARKER in body
    assert _curie_labels(sink, number) == {"curie-factory:needs-human"}
    token = _notices(request_id)[0]["card_token"]
    card = client.get(f"/v1/factory/cards/{token}.svg")
    assert card.status_code == 200, card.text
    assert "NEEDS HUMAN" in card.text


@pytest.mark.parametrize(
    ("number", "cause"),
    [
        (9930, "publication_failed"),
        (9931, "approval_create_failed"),
        (9933, "no_pull_request"),
        (9934, "runner_escalated"),
    ],
)
def test_every_terminal_failure_cause_shows_needs_human_status(
    admitted: Any,  # noqa: F811
    number: int,
    cause: str,
) -> None:
    client, github, sink = admitted
    request_id = _admit(client, github, sink, number)
    _reconcile()
    epoch = _start_running(client, request_id)
    _finish_failed(client, request_id, epoch, cause)
    _reconcile()

    (comment,) = _marked(sink, request_id)
    body = comment["body"]
    assert "Status: NEEDS HUMAN" in body
    assert "Status: FAILED" not in body
    assert FINAL_MARKER in body
    assert _curie_labels(sink, number) == {"curie-factory:needs-human"}


def _issue_requests(number: int) -> list[dict[str, Any]]:
    return _rows(
        "SELECT r.id, r.sequence, r.status, r.terminal_cause "
        "FROM curie.execution_requests r JOIN curie.work_items w ON w.id = r.work_item_id "
        "WHERE w.tracker_issue_id = :n ORDER BY r.sequence",
        {"n": str(number)},
    )


def _lose_owner(client: Any, request_id: uuid.UUID) -> None:
    """Start the request, lapse its heartbeat, and observe the owner_lost teardown."""

    _start_running(client, request_id)
    _execute(
        "UPDATE curie.execution_requests "
        "SET runtime_heartbeat_expires_at = clock_timestamp() - CAST(:elapsed AS interval) "
        "WHERE id = :id AND status = 'running'",
        {
            "id": request_id,
            "elapsed": timedelta(seconds=get_settings().work_item_runtime_ttl_seconds + 5),
        },
    )
    _reconcile()
    (row,) = _rows(
        "SELECT status, terminal_cause FROM curie.execution_requests WHERE id = :id",
        {"id": request_id},
    )
    assert (row["status"], row["terminal_cause"]) == ("cancellation_requested", "owner_lost")
    _observe_termination(client, request_id)
    _reconcile()


RETRIED = (
    "the worker running this request stopped responding. Curie observed the sandbox "
    "teardown and admitted automatic retry {slot} of 2 as a new run. Work the lost run "
    "already did is not ruled out."
)
LOST = "the worker running this request stopped responding."
EXHAUSTED = "2 of 2 automatic retries used."


def test_a_retried_owner_lost_hands_the_label_to_the_successor(
    admitted: Any,  # noqa: F811
) -> None:
    """ADR 0206: the first loss names the retry; the successor speaks for the issue."""

    client, github, sink = admitted
    number = 9936
    lost_id = _admit(client, github, sink, number)
    _reconcile()
    _lose_owner(client, lost_id)

    requests = _issue_requests(number)
    assert [(r["id"], r["status"], r["terminal_cause"]) for r in requests[:1]] == [
        (lost_id, "failed", "owner_lost")
    ]
    assert len(requests) == 2, requests
    successor_id = requests[1]["id"]
    assert requests[1]["status"] == "waiting"

    (lost,) = _marked(sink, lost_id)
    body = lost["body"]
    assert "Status: RETRYING" in body
    assert f"Retrying: {RETRIED.format(slot=1)}" in body
    assert "Scheduled: the automatic retry starts at or after " in body
    assert "Could not complete:" not in body
    assert "NEEDS HUMAN" not in body
    assert "automatic retries used" not in body
    assert "Cause: owner_lost" in body
    assert FINAL_MARKER in body
    (successor,) = _marked(sink, successor_id)
    assert "Status: QUEUED" in successor["body"]
    assert FINAL_MARKER not in successor["body"]
    assert sink.posts == 2
    assert _curie_labels(sink, number) == {"curie-factory:queued"}


def test_owner_lost_shows_needs_human_status(admitted: Any) -> None:  # noqa: F811
    """ADR 0206 and ADR 0269: two losses spend both retries; the third needs a human."""

    client, github, sink = admitted
    number = 9932
    current = _admit(client, github, sink, number)
    _reconcile()
    lost: list[uuid.UUID] = []
    for slot in (1, 2):
        _lose_owner(client, current)
        lost.append(current)
        requests = _issue_requests(number)
        assert len(requests) == slot + 1, requests
        (comment,) = _marked(sink, current)
        body = comment["body"]
        assert "Status: RETRYING" in body
        assert f"Retrying: {RETRIED.format(slot=slot)}" in body
        assert "Could not complete:" not in body
        assert "NEEDS HUMAN" not in body
        assert "Cause: owner_lost" in body
        assert FINAL_MARKER in body
        assert _curie_labels(sink, number) == {"curie-factory:queued"}
        current = requests[-1]["id"]

    _lose_owner(client, current)
    requests = _issue_requests(number)
    assert [(r["status"], r["terminal_cause"]) for r in requests] == [("failed", "owner_lost")] * 3
    (comment,) = _marked(sink, current)
    body = comment["body"]
    assert f"Could not complete: {LOST}\n{EXHAUSTED}\n" in body
    assert body.count("automatic retries used") == 1
    assert "Retrying:" not in body
    assert "Cause: owner_lost" in body
    assert "Status: NEEDS HUMAN" in body
    assert "Status: FAILED" not in body
    assert FINAL_MARKER in body
    assert _curie_labels(sink, number) == {"curie-factory:needs-human"}
    # The earlier comments keep their retry text once the third loss lands.
    for slot, request_id in zip((1, 2), lost, strict=True):
        (earlier,) = _marked(sink, request_id)
        assert "Status: RETRYING" in earlier["body"]
        assert f"Retrying: {RETRIED.format(slot=slot)}" in earlier["body"]
        assert "Could not complete:" not in earlier["body"]
        assert "NEEDS HUMAN" not in earlier["body"]
        assert "Cause: owner_lost" in earlier["body"]
        assert FINAL_MARKER in earlier["body"]


def test_an_expired_run_shows_needs_human_status(admitted: Any) -> None:  # noqa: F811
    client, github, sink = admitted
    number = 9935
    request_id = _admit(client, github, sink, number)
    _reconcile_later(31)
    row = _request(number)
    assert (row["status"], row["terminal_cause"]) == ("expired", "capacity_wait_expired")

    (comment,) = _marked(sink, request_id)
    body = comment["body"]
    assert "Status: NEEDS HUMAN" in body
    assert "Status: EXPIRED" not in body
    assert FINAL_MARKER in body
    assert _curie_labels(sink, number) == {"curie-factory:needs-human"}


@pytest.mark.parametrize(
    ("number", "detail", "field", "value", "remedy"),
    [
        (
            9916,
            "output token budget exceeded (max_output_tokens_per_run=64000)",
            "max_output_tokens_per_run",
            "64000",
            "curie cluster budget <agent> --output-tokens <tokens>",
        ),
        (
            9917,
            "USD budget exceeded (max_usd_per_day=6.5)",
            "max_usd_per_day",
            "6.5",
            "curie cluster budget <agent> --limit <usd>",
        ),
        (9923, "run failed", None, None, None),
    ],
)
def test_budget_failure_comment_identifies_the_limit_or_admits_it_is_unknown(
    admitted: Any,  # noqa: F811
    number: int,
    detail: str,
    field: str | None,
    value: str | None,
    remedy: str | None,
) -> None:
    client, github, sink = admitted
    request_id = _admit(client, github, sink, number)
    _reconcile()
    comment_id = _notices(request_id)[0]["comment_id"]
    sink.requests.clear()

    epoch = _start_running(client, request_id)
    _finish_failed(client, request_id, epoch, "budget_exceeded", detail=detail)
    _reconcile()

    assert _posts(sink) == []
    assert [path for path, _ in _patches(sink)] == [f"/repos/{REPO}/issues/comments/{comment_id}"]
    (comment,) = _marked(sink, request_id)
    body = comment["body"]
    assert "## Run outcome" not in body
    headline = body.splitlines()[0]
    assert headline.startswith("Curie · stopped: Could not complete:")
    if field is None:
        assert "cannot identify" in headline.lower()
        assert "curie cluster budget" not in body
        assert "--limit" not in body
        assert "--output-tokens" not in body
    else:
        assert field in headline
        assert value is not None and value in headline
        visible = body.split("<details>", 1)[0]
        assert f"`{remedy}`" in visible
        assert body.count(f"`{remedy}`") == 1
        other_remedy = "--limit" if field == "max_output_tokens_per_run" else "--output-tokens"
        assert other_remedy not in body
    assert f"Details: {detail}" in body
    assert "Provider message" not in body
    assert "Cause: budget_exceeded" in body
    assert "Status: NEEDS HUMAN" in body
    assert "Status: FAILED" not in body
    assert FINAL_MARKER in body
    assert _curie_labels(sink, number) == {"curie-factory:needs-human"}
    assert sink.posts == 1
    assert len(_marked(sink, request_id)) == 1


def test_history_capacity_failure_notice_explains_retry(admitted: Any) -> None:  # noqa: F811
    client, github, sink = admitted
    number = 9921
    request_id = _admit(client, github, sink, number)
    _reconcile()
    epoch = _start_running(client, request_id)
    _finish_failed(
        client,
        request_id,
        epoch,
        "history_capacity",
        detail="conversation history capacity exceeded",
    )
    _reconcile()

    (comment,) = _marked(sink, request_id)
    body = comment["body"].lower()
    assert "history capacity exceeded" in body
    assert body.count("history capacity exceeded") == 1
    assert "provider message:" not in body
    assert "retry" in body
    assert "cause: history_capacity" in body
    assert "status: needs human" in body
    assert "status: failed" not in body
    assert _curie_labels(sink, number) == {"curie-factory:needs-human"}


START_FAILED_SENTENCE = (
    "Could not complete: the sandbox did not start after 5 attempts. "
    "Last reason: not_started:classified_failure."
)


def _defer_start(client: Any, request_id: uuid.UUID, times: int) -> None:
    """Drive the real worker defer path: each attempt is acquired, then deferred."""

    async def go() -> None:
        async with client.app.state.sessionmaker() as session:
            for _ in range(times):
                generation = await session.scalar(
                    text("SELECT dispatch_generation FROM curie.execution_requests WHERE id = :id"),
                    {"id": request_id},
                )
                acquired = await acquire(
                    session,
                    request_id,
                    owner="factory-owner",
                    generation=generation,
                    wake=await factory_wake(session, request_id),
                    context=None,
                    client=client.app.state.http_client,
                )
                assert not isinstance(acquired, DispatchConflict), acquired
                deferred = await defer(
                    session,
                    request_id,
                    owner="factory-owner",
                    generation=generation,
                    reason="not_started:classified_failure",
                    capacity=False,
                    start_failure_detail=None,
                )
                assert not isinstance(deferred, DispatchConflict), deferred

    client.portal.call(go)


def test_start_failed_comment_names_the_attempts_and_last_reason(
    admitted: Any,  # noqa: F811
) -> None:
    client, github, sink = admitted
    number = 9936
    request_id = _admit(client, github, sink, number)
    _reconcile()
    comment_id = _notices(request_id)[0]["comment_id"]
    sink.requests.clear()

    _defer_start(client, request_id, 5)
    row = _request(number)
    assert (row["status"], row["terminal_cause"]) == ("failed", "start_failed")
    _reconcile()

    assert _posts(sink) == []
    assert [path for path, _ in _patches(sink)] == [f"/repos/{REPO}/issues/comments/{comment_id}"]
    (comment,) = _marked(sink, request_id)
    body = comment["body"]
    assert body.splitlines()[0] == (
        "Curie · stopped: Could not complete: the sandbox did not start after 5 attempts."
    )
    assert START_FAILED_SENTENCE in body.split("<details>", 1)[1]
    assert "## Run outcome" not in body
    assert "Cause: start_failed" in body
    assert "Provider message:" not in body
    assert "Status: NEEDS HUMAN" in body
    assert FINAL_MARKER in body
    assert _curie_labels(sink, number) == {"curie-factory:needs-human"}
    assert sink.posts == 1


def test_start_failed_result_section_uses_the_detail_as_the_sentence() -> None:
    detail = (
        "the sandbox did not start after 5 attempts. Last reason: not_started:classified_failure."
    )
    body = result_section("start_failed", pr_url=None, detail=detail)
    assert body.startswith(f"{START_FAILED_SENTENCE}\n")
    assert "Cause: start_failed" in body
    assert "Provider message:" not in body
    assert body.count("did not start") == 1


def test_unlabel_while_waiting_stops_and_clears_every_state_label(
    admitted: Any,  # noqa: F811
) -> None:
    client, github, sink = admitted
    number = 9909
    request_id = _admit(client, github, sink, number)
    _reconcile()
    assert _curie_labels(sink, number) == {"curie-factory:queued"}
    github.labels = []
    removed = _post(client, "issues", _issue_event("unlabeled", number, label={"name": LABEL}))
    assert removed.json()["status"] == "factory_cancelled"
    _reconcile()

    (comment,) = _marked(sink, request_id)
    assert "Stopped:" in comment["body"]
    assert "Cause: issue_cancelled" in comment["body"]
    assert "Status: CANCELLED" in comment["body"]
    assert FINAL_MARKER in comment["body"]
    assert _curie_labels(sink, number) == set()
    assert (
        "DELETE",
        f"/repos/{REPO}/issues/{number}/labels/curie-factory:queued",
        None,
    ) in sink.requests
    assert "bug" in sink.issue_labels[number]
    assert sink.posts == 1


def test_a_running_cancellation_shows_stopping(admitted: Any) -> None:  # noqa: F811
    client, github, sink = admitted
    number = 9910
    request_id = _admit(client, github, sink, number)
    _start_running(client, request_id)
    github.labels = []
    _post(client, "issues", _issue_event("unlabeled", number, label={"name": LABEL}))
    _reconcile()
    (comment,) = _marked(sink, request_id)
    assert "Status: STOPPING" in comment["body"]
    assert FINAL_MARKER not in comment["body"]
    assert _curie_labels(sink, number) == {"curie-factory:running"}


# --- 6: relabel supersedes ------------------------------------------------------------------


def test_relabel_while_waiting_finalizes_the_old_comment_and_opens_a_new_one(
    admitted: Any,  # noqa: F811
) -> None:
    client, github, sink = admitted
    number = 9911
    old_id = _admit(client, github, sink, number)
    _reconcile()
    github.advance_label_event(number)
    again = _post(client, "issues", _issue_event("labeled", number, label={"name": LABEL}))
    assert again.json()["status"] == "factory_admitted"
    rows = _rows(
        "SELECT r.id FROM curie.execution_requests r JOIN curie.work_items w "
        "ON w.id = r.work_item_id WHERE w.tracker_issue_id = :n ORDER BY r.sequence",
        {"n": str(number)},
    )
    new_id = rows[1]["id"]
    _reconcile()
    _reconcile()

    (old,) = _marked(sink, old_id)
    assert "a new run replaced this one" in old["body"]
    assert "Cause: issue_cancelled" in old["body"]
    assert FINAL_MARKER in old["body"]
    (new,) = _marked(sink, new_id)
    assert "Status: QUEUED" in new["body"]
    assert FINAL_MARKER not in new["body"]
    assert sink.posts == 2
    assert _curie_labels(sink, number) == {"curie-factory:queued"}
    # The superseded row never cleared the successor's label.
    assert (
        "DELETE",
        f"/repos/{REPO}/issues/{number}/labels/curie-factory:queued",
        None,
    ) not in sink.requests


# --- legacy labels are rewritten on the next pass ---------------------------------------------


def test_legacy_state_label_is_replaced_on_the_next_pass(admitted: Any) -> None:  # noqa: F811
    client, github, sink = admitted
    number = 9916
    request_id = _admit(client, github, sink, number)
    _reconcile()

    # _rows does not commit. This update has to, or the next pass still sees the new name.
    _execute(
        "UPDATE curie.factory_terminal_notices SET applied_label = :label "
        "WHERE execution_request_id = :id",
        {"label": "curie:queued", "id": request_id},
    )
    assert _notices(request_id)[0]["applied_label"] == "curie:queued"
    labels = sink.issue_labels[number]
    labels.discard("curie-factory:queued")
    # LABEL is "factory" in this fixture. "curie-factory" is the admission name a
    # prefix delete would also remove, so it has to stay beside LABEL.
    labels.update({LABEL, "curie-factory", "bug", "curie:queued", "curie:custom"})
    sink.requests.clear()
    _reconcile()

    assert (
        "POST",
        f"/repos/{REPO}/issues/{number}/labels",
        '["curie-factory:queued"]',
    ) in sink.requests
    assert "curie:queued" not in sink.issue_labels[number]
    assert {LABEL, "curie-factory", "curie:custom", "bug"} <= sink.issue_labels[number]


def test_legacy_pr_open_label_is_replaced_after_finalize(admitted: Any) -> None:  # noqa: F811
    client, github, sink = admitted
    number = 9917
    request_id = _admit(client, github, sink, number)
    _reconcile()
    _start_running(client, request_id)
    assert report(client, request_id, "publish").status_code == 201
    work_item_id = _request(number)["work_item_id"]
    _attach_publication(work_item_id, status="succeeded", pr=77)
    _reconcile()
    assert _request(number)["status"] == "completed"
    assert _notices(request_id)[0]["finalized_at"] is not None

    _execute(
        "UPDATE curie.factory_terminal_notices SET applied_label = :label "
        "WHERE execution_request_id = :id",
        {"label": "curie:pr-open", "id": request_id},
    )
    assert _notices(request_id)[0]["applied_label"] == "curie:pr-open"
    labels = sink.issue_labels[number]
    labels.discard("curie-factory:pr-open")
    labels.add("curie:pr-open")
    sink.requests.clear()
    _reconcile()

    assert (
        "POST",
        f"/repos/{REPO}/issues/{number}/labels",
        '["curie-factory:pr-open"]',
    ) in sink.requests
    assert "curie:pr-open" not in sink.issue_labels[number]


# --- 7 and 8: lost edit responses and deleted comments ----------------------------------------


def test_a_failed_edit_is_retried_and_never_becomes_a_second_comment(
    admitted: Any,  # noqa: F811
) -> None:
    client, github, sink = admitted
    number = 9912
    request_id = _admit(client, github, sink, number)
    _reconcile()
    _start_running(client, request_id)
    sink.patch_statuses = [500]
    _reconcile()
    (comment,) = _marked(sink, request_id)
    assert "Status: QUEUED" in comment["body"]
    _reconcile()
    (comment,) = _marked(sink, request_id)
    assert "Status: RUNNING" in comment["body"]
    assert len(_patches(sink)) == 2
    assert sink.posts == 1


def test_a_comment_deleted_by_a_human_is_recreated_once(admitted: Any) -> None:  # noqa: F811
    client, github, sink = admitted
    number = 9913
    request_id = _admit(client, github, sink, number)
    _reconcile()
    first_id = _notices(request_id)[0]["comment_id"]
    sink.delete_comment(first_id)
    _start_running(client, request_id)
    sink.requests.clear()
    _reconcile()
    _reconcile()

    assert sink.posts == 2
    (comment,) = _marked(sink, request_id)
    assert comment["id"] != first_id
    assert "Status: RUNNING" in comment["body"]
    methods = [(method, path) for method, path, _ in sink.requests]
    patch_at = methods.index(("PATCH", f"/repos/{REPO}/issues/comments/{first_id}"))
    list_path = f"/repos/{REPO}/issues/{number}/comments"
    post_at = methods.index(("POST", list_path))
    assert ("GET", list_path) in methods[patch_at:post_at]
    row = _notices(request_id)[0]
    assert row["comment_id"] == comment["id"]

    sink.requests.clear()
    _reconcile()
    assert _posts(sink) == []


# --- 9: revision threads -------------------------------------------------------------------


def test_first_request_status_comment_does_not_claim_to_continue_on_its_own_pr(
    admitted: Any,  # noqa: F811
) -> None:
    client, github, sink = admitted
    request_id = _admit(client, github, sink, 9945)
    _start_running(client, request_id)
    _attach_publication(_request(9945)["work_item_id"], status="running", pr=78)

    _reconcile()

    (comment,) = _marked(sink, request_id)
    assert "Continuing on the existing pull request:" not in comment["body"]
    assert FINAL_MARKER not in comment["body"]
    assert _rows(
        "SELECT status FROM curie.execution_requests WHERE id = :id", {"id": request_id}
    ) == [{"status": "running"}]


@pytest.mark.parametrize("predecessor_status", ["completed", "cancelled"])
def test_later_request_status_comments_continue_on_the_existing_pr_until_terminal(
    admitted: Any,  # noqa: F811
    predecessor_status: str,
) -> None:
    client, github, sink = admitted
    sink.by_path = True
    if predecessor_status == "completed":
        number, pr, first = _published_issue(client, github, sink)
    else:
        number, pr = 9944, 77
        previous_request_id = _admit(client, github, sink, number)
        _start_running(client, previous_request_id)
        first = _request(number)
        _attach_publication(first["work_item_id"], status="succeeded", pr=pr)
        _execute(
            "UPDATE curie.execution_requests SET status = 'cancelled', "
            "terminal_at = clock_timestamp(), terminal_cause = 'issue_cancelled', "
            "termination_observation = 'fixture runtime termination observed' WHERE id = :id",
            {"id": previous_request_id},
        )
        _reconcile()
    continuation = f"Continuing on the existing pull request: https://github.com/{REPO}/pull/{pr}"
    (previous_comment,) = _marked(sink, first["id"])
    frozen_body = previous_comment["body"]
    assert "Continuing on the existing pull request:" not in frozen_body
    assert FINAL_MARKER in frozen_body
    old_request = _rows(
        "SELECT * FROM curie.execution_requests WHERE id = :id", {"id": first["id"]}
    )
    old_publication = _rows(
        "SELECT * FROM curie.publications WHERE execution_request_id = :id",
        {"id": first["id"]},
    )
    successor = _insert_revision(
        first["work_item_id"], number, "Continue the requested issue work", ISSUE_REPLY
    )
    _execute(
        "INSERT INTO curie.factory_terminal_notices (execution_request_id, work_item_id) "
        "VALUES (:request, :item)",
        {"request": successor, "item": first["work_item_id"]},
    )

    _reconcile()

    (queued_comment,) = _marked(sink, successor)
    assert continuation in queued_comment["body"]
    assert FINAL_MARKER not in queued_comment["body"]
    comment_id = queued_comment["id"]
    epoch = _start_running(client, successor)
    assert report(client, successor, "implement").status_code == 201
    _reconcile()

    (running_comment,) = _marked(sink, successor)
    assert running_comment["id"] == comment_id
    assert "Status: RUNNING" in running_comment["body"]
    assert continuation in running_comment["body"]
    # A follow-up on an existing pull request cannot ask questions (#5785), so
    # it leads with the continuation and never claims to be investigating.
    assert running_comment["body"].startswith("Curie · ")
    details = running_comment["body"].split("<details><summary>Details</summary>", 1)[1]
    assert continuation in details
    assert "Investigating this ticket." not in running_comment["body"]
    assert FINAL_MARKER not in running_comment["body"]
    assert _rows(
        "SELECT status FROM curie.execution_requests WHERE id = :id", {"id": successor}
    ) == [{"status": "running"}]
    _finish_failed(client, successor, epoch, "runner_escalated")
    _reconcile()

    (terminal_comment,) = _marked(sink, successor)
    assert terminal_comment["id"] == comment_id
    assert "Continuing on the existing pull request:" not in terminal_comment["body"]
    assert FINAL_MARKER in terminal_comment["body"]
    (previous_comment,) = _marked(sink, first["id"])
    assert previous_comment["body"] == frozen_body
    assert (
        _rows("SELECT * FROM curie.execution_requests WHERE id = :id", {"id": first["id"]})
        == old_request
    )
    assert (
        _rows(
            "SELECT * FROM curie.publications WHERE execution_request_id = :id",
            {"id": first["id"]},
        )
        == old_publication
    )


def test_queued_review_revision_replies_that_it_waits_for_the_current_run(
    admitted: Any,  # noqa: F811
) -> None:
    client, github, sink = admitted
    sink.by_path = True
    number, pr, first = _published_issue(client, github, sink)
    running = _insert_revision(
        first["work_item_id"],
        number,
        _revision_objective(pr, "discussion_r88203"),
        _revision_reply(pr, "discussion_r88203"),
    )
    _start_running(client, running)
    assert report(client, running, "implement", round=1).status_code == 201
    _reconcile()
    assert _curie_labels(sink, number) == {"curie-factory:running"}
    queued = uuid.uuid4()
    _execute(
        "INSERT INTO curie.execution_requests "
        "(id, work_item_id, sequence, status, wait_deadline, objective, requester, reply_kind, "
        f"reply_address, reply_conversation_id, {REVISION_REPLY_COLUMNS}) VALUES "
        "(:id, :work_item, 3, 'queued', NULL, :objective, "
        f"'github:6601:octocat', 'github', :repo, :conversation, {REVISION_REPLY_VALUES})",
        {
            "id": queued,
            "work_item": first["work_item_id"],
            "objective": _revision_objective(pr, "discussion_r88204"),
            "repo": REPO,
            "conversation": f"issue-{number}",
            **_revision_reply(pr, "discussion_r88204"),
        },
    )
    _execute(
        "UPDATE curie.work_items SET next_sequence = 4, version = version + 1 WHERE id = :id",
        {"id": first["work_item_id"]},
    )
    _execute(
        "INSERT INTO curie.factory_terminal_notices "
        "(execution_request_id, work_item_id) VALUES (:id, :work_item)",
        {"id": queued, "work_item": first["work_item_id"]},
    )
    sink.requests.clear()

    _reconcile()

    (comment,) = _marked(sink, queued)
    body = comment["body"].lower()
    assert "waiting" in body and "current run" in body
    assert FINAL_MARKER not in comment["body"]
    assert [path for path, _ in _posts(sink)] == [
        f"/repos/{REPO}/pulls/{pr}/comments/88204/replies"
    ]
    assert _notices(queued)[0]["posted_at"] is not None
    assert _curie_labels(sink, number) == {"curie-factory:running"}

    github.labels = []
    cancelled = _post(client, "issues", _issue_event("unlabeled", number, label={"name": LABEL}))
    assert cancelled.json()["status"] == "factory_cancellation_requested", cancelled.text
    _reconcile()
    queued_row = _rows(
        "SELECT status, terminal_cause FROM curie.execution_requests WHERE id = :id",
        {"id": queued},
    )[0]
    assert queued_row == {"status": "cancelled", "terminal_cause": "issue_cancelled"}
    assert _curie_labels(sink, number) == {"curie-factory:running"}


def test_closed_lineage_queue_keeps_the_completed_runs_pr_open_label(
    admitted: Any,  # noqa: F811
) -> None:
    client, github, sink = admitted
    sink.by_path = True
    number, pr, first = _published_issue(client, github, sink)
    assert _curie_labels(sink, number) == {"curie-factory:pr-open"}
    queued = uuid.uuid4()
    _execute(
        "INSERT INTO curie.execution_requests "
        "(id, work_item_id, sequence, status, wait_deadline, objective, requester, reply_kind, "
        f"reply_address, reply_conversation_id, {REVISION_REPLY_COLUMNS}) VALUES "
        "(:id, :work_item, 2, 'queued', NULL, :objective, "
        f"'github:6601:octocat', 'github', :repo, :conversation, {REVISION_REPLY_VALUES})",
        {
            "id": queued,
            "work_item": first["work_item_id"],
            "objective": _revision_objective(pr, "issuecomment-88205"),
            "repo": REPO,
            "conversation": f"issue-{number}",
            **_revision_reply(pr, "issuecomment-88205"),
        },
    )
    _execute(
        "UPDATE curie.work_items SET next_sequence = 3, version = version + 1 WHERE id = :id",
        {"id": first["work_item_id"]},
    )
    _execute(
        "INSERT INTO curie.factory_terminal_notices "
        "(execution_request_id, work_item_id) VALUES (:id, :work_item)",
        {"id": queued, "work_item": first["work_item_id"]},
    )
    _execute(
        "UPDATE curie.thread_publication_lineages SET status = 'closed', "
        "version = version + 1 WHERE id = "
        "(SELECT publication_lineage_id FROM curie.work_items WHERE id = :work_item)",
        {"work_item": first["work_item_id"]},
    )
    sink.requests.clear()

    _reconcile()

    queued_row = _rows(
        "SELECT status, terminal_cause FROM curie.execution_requests WHERE id = :id",
        {"id": queued},
    )[0]
    assert queued_row == {"status": "cancelled", "terminal_cause": "lineage_closed"}
    assert _curie_labels(sink, number) == {"curie-factory:pr-open"}


def _live_revision(
    client: Any, github: Any, sink: Any, fragment: str
) -> tuple[int, int, uuid.UUID, Any]:
    number, pr, first = _published_issue(client, github, sink)
    sink.requests.clear()
    revision = _insert_revision(
        first["work_item_id"],
        number,
        _revision_objective(pr, fragment),
        _revision_reply(pr, fragment),
    )
    _start_running(client, revision)
    # A revision inserted without a status row gets one from its first report.
    assert report(client, revision, "implement", round=1).status_code == 201
    _reconcile()
    return number, pr, revision, first["work_item_id"]


def test_a_review_thread_revision_replies_then_edits_the_review_comment(
    admitted: Any,  # noqa: F811
) -> None:
    client, github, sink = admitted
    sink.by_path = True
    number, pr, revision, work_item_id = _live_revision(client, github, sink, "discussion_r88201")
    assert [path for path, _ in _posts(sink)] == [
        f"/repos/{REPO}/pulls/{pr}/comments/88201/replies"
    ]
    row = _notices(revision)[0]
    assert row["comment_list"] == "review"
    reply_id = row["comment_id"]

    _attach_revision_publication(work_item_id, revision)
    sink.requests.clear()
    _reconcile()

    assert _posts(sink) == []
    assert {path for path, _ in _patches(sink)} == {f"/repos/{REPO}/pulls/comments/{reply_id}"}
    (comment,) = _marked(sink, revision)
    assert FINAL_MARKER in comment["body"]
    assert "The requested revision is pushed to this pull request as `b2b2b2b`" in comment["body"]
    assert "b2" * 20 in comment["body"]
    assert _curie_labels(sink, pr) == set()
    assert _curie_labels(sink, number) == {"curie-factory:pr-open"}


def test_a_refused_thread_reply_lives_on_and_is_edited_on_the_conversation(
    admitted: Any,  # noqa: F811
) -> None:
    client, github, sink = admitted
    sink.by_path = True
    for candidate in range(501, 600):
        sink.refuse_paths[f"/repos/{REPO}/pulls/{candidate}/comments/88202/replies"] = 422
    number, pr, revision, work_item_id = _live_revision(client, github, sink, "discussion_r88202")
    assert [path for path, _ in _posts(sink)] == [
        f"/repos/{REPO}/pulls/{pr}/comments/88202/replies",
        f"/repos/{REPO}/issues/{pr}/comments",
    ]
    row = _notices(revision)[0]
    assert row["comment_list"] == "issue"

    _attach_revision_publication(work_item_id, revision)
    sink.requests.clear()
    _reconcile()
    assert {path for path, _ in _patches(sink)} == {
        f"/repos/{REPO}/issues/comments/{row['comment_id']}"
    }
    assert _curie_labels(sink, pr) == set()


# --- 10: refusal ---------------------------------------------------------------------------


def test_a_refused_edit_records_the_refusal_and_stops_writing(admitted: Any) -> None:  # noqa: F811
    client, github, sink = admitted
    number = 9914
    request_id = _admit(client, github, sink, number)
    _reconcile()
    epoch = _start_running(client, request_id)
    sink.patch_statuses = [403]
    _reconcile()
    row = _notices(request_id)[0]
    assert row["refused_at"] is not None
    assert row["refusal"] == "http_403"

    _finish_failed(client, request_id, epoch, "runner_failed")
    sink.requests.clear()
    _reconcile()
    _reconcile()
    assert _patches(sink) == []
    assert _posts(sink) == []


# --- 11: a request admitted before the status row existed -----------------------------------------


def test_a_request_without_an_admission_row_still_gets_exactly_one_comment(
    admitted: Any,  # noqa: F811
) -> None:
    client, github, sink = admitted
    number = 9915
    request_id = _admit(client, github, sink, number)
    _execute(
        "DELETE FROM curie.factory_terminal_notices WHERE execution_request_id = :id",
        {"id": request_id},
    )
    github.labels = []
    _post(client, "issues", _issue_event("unlabeled", number, label={"name": LABEL}))
    assert len(_notices(request_id)) == 1
    _reconcile()
    _reconcile()
    assert sink.posts == 1
    (comment,) = _marked(sink, request_id)
    assert "Stopped:" in comment["body"]
    assert FINAL_MARKER in comment["body"]


def test_declaration_fixture_matches_nine_phases() -> None:
    assert len(DECLARATION["phases"]) == 9


def _failed_pr_status(
    fixture: Any, *, number: int = 55830, pr: int = 77
) -> tuple[Any, Any, Any, uuid.UUID]:
    client, github, sink = fixture
    request_id = _admit(client, github, sink, number)
    epoch = _start_running(client, request_id)
    _attach_publication(_request(number)["work_item_id"], status="succeeded", pr=pr)
    _finish_failed(client, request_id, epoch, "runner_escalated", "The fixture cannot be repaired.")
    _reconcile()
    assert _notices(request_id)[0]["finalized_at"] is not None
    assert _curie_labels(sink, number) == {"curie-factory:needs-human"}
    return client, github, sink, request_id


def _observe_lineage_state(client: Any, work_item_id: uuid.UUID, state: str) -> None:
    from curie_api.forges.types import PullRequestState
    from curie_api.lineage_reconciler import LineageReconciler
    from curie_api.models import ThreadPublicationLineage, WorkItem

    async def go() -> None:
        maker = client.app.state.sessionmaker
        async with maker() as session:
            item = await session.get(WorkItem, work_item_id)
            assert item is not None
            lineage = await session.get(ThreadPublicationLineage, item.publication_lineage_id)
            assert lineage is not None
            branch, base_ref, url, head = (
                lineage.branch,
                lineage.base_ref,
                lineage.pr_url,
                lineage.head_sha,
            )

        class Host:
            async def read_pull_request(self, ref: PullRequestRef) -> PullRequest:
                return PullRequest(
                    ref=ref,
                    head_sha=head,
                    head_ref=branch,
                    base_ref=base_ref,
                    state=PullRequestState(state),
                    url=url,
                )

        reconciler = LineageReconciler(
            maker, get_settings(), lambda _repository: Host(), interval_seconds=60
        )
        await reconciler.run_once()

    client.portal.call(go)


@pytest.mark.parametrize("state", ["open", "merged", "closed"])
def test_lineage_state_refreshes_failed_comment_and_label_idempotently(
    admitted: Any,  # noqa: F811
    state: str,
) -> None:
    client, _github, sink, request_id = _failed_pr_status(admitted)
    before = _notices(request_id)[0]
    request = _request(55830)
    sink.requests.clear()

    _observe_lineage_state(client, request["work_item_id"], state)
    _reconcile()

    suffix = "closed without merging" if state == "closed" else state
    (comment,) = _marked(sink, request_id)
    assert f"Pull request: https://github.com/{REPO}/pull/77 ({suffix})" in comment["body"]
    assert "Cause: runner_escalated" in comment["body"]
    assert "The fixture cannot be repaired." in comment["body"]
    first_line = comment["body"].splitlines()[0]
    pill = "MERGED" if state == "merged" else "NEEDS HUMAN"
    if state == "merged":
        assert first_line == f"Curie · PR merged: https://github.com/{REPO}/pull/77"
    else:
        assert first_line.startswith("Curie · stopped: Could not complete:")
    assert f"Status: {pill}" in comment["body"]
    assert pill in _card_text(client, request_id)
    assert _notices(request_id)[0]["comment_id"] == before["comment_id"]
    assert len(_patches(sink)) == (0 if state == "open" else 1)
    assert _posts(sink) == []
    assert _curie_labels(sink, 55830) == (
        set() if state == "merged" else {"curie-factory:needs-human"}
    )
    assert not any(method == "POST" for method, _, _ in _label_writes(sink))
    assert _request(55830) == request
    assert _notices(request_id)[0]["finalized_at"] is not None

    sink.requests.clear()
    _observe_lineage_state(client, request["work_item_id"], state)
    _reconcile()
    _reconcile()
    assert _writes(sink) == []


def test_lineage_state_invalidation_during_stale_sync_is_not_lost(admitted: Any) -> None:  # noqa: F811
    client, _github, sink, request_id = _failed_pr_status(admitted)
    work_item_id = _request(55830)["work_item_id"]

    async def go() -> None:
        async with client.app.state.sessionmaker() as session:
            await factory_notices.mark_status_comment_stale(session, work_item_id)
            await session.execute(
                text(
                    "UPDATE curie.factory_terminal_notices SET subject_title = NULL "
                    "WHERE execution_request_id = :id"
                ),
                {"id": request_id},
            )
            await session.commit()
        async with _blocked_status_sync(client, sink, 55830) as (_sync, released):
            await asyncio.to_thread(_observe_lineage_state, client, work_item_id, "merged")
            released.set()
        async with client.app.state.sessionmaker() as session:
            assert (
                await session.scalar(
                    text(
                        "SELECT finalized_at FROM curie.factory_terminal_notices "
                        "WHERE execution_request_id = :id"
                    ),
                    {"id": request_id},
                )
                is None
            )

    client.portal.call(go)
    _reconcile()
    assert "(merged)" in _marked(sink, request_id)[0]["body"]
    assert _curie_labels(sink, 55830) == set()
    assert _notices(request_id)[0]["finalized_at"] is not None
    sink.requests.clear()
    _reconcile()
    assert _writes(sink) == []


def test_lineage_state_newer_active_request_keeps_its_status(admitted: Any) -> None:  # noqa: F811
    client, _github, sink, first = _failed_pr_status(admitted)
    work_item_id = _request(55830)["work_item_id"]
    second = _second_request(client, work_item_id, 55830, "Repair the checks")
    _reconcile()
    assert _curie_labels(sink, 55830) == {"curie-factory:running"}
    prior_body = _marked(sink, second)[0]["body"]
    sink.requests.clear()

    _observe_lineage_state(client, work_item_id, "merged")
    _reconcile()

    assert _curie_labels(sink, 55830) == {"curie-factory:running"}
    assert _marked(sink, second)[0]["body"] == prior_body
    assert _notices(first)[0]["finalized_at"] is not None
    assert _writes(sink) == []


@pytest.mark.parametrize("terminal", ["cancelled", "expired"])
def test_lineage_state_preserves_cancellation_and_expiry(
    admitted: Any,  # noqa: F811
    terminal: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import curie_api.workitems.lifecycle as lifecycle
    from test_factory_terminus import _observe_termination

    client, github, sink = admitted
    request_id = _admit(client, github, sink, 55832)
    _start_running(client, request_id)
    work_item_id = _request(55832)["work_item_id"]
    _attach_publication(work_item_id, status="succeeded", pr=77)
    if terminal == "cancelled":
        github.labels = []
        removed = _post(client, "issues", _issue_event("unlabeled", 55832, label={"name": LABEL}))
        assert removed.json()["status"] == "factory_cancellation_requested"
    else:
        original = lifecycle.database_now

        async def later(session: AsyncSession) -> Any:
            return await original(session) + timedelta(seconds=1900)

        with monkeypatch.context() as clock:
            clock.setattr(lifecycle, "database_now", later)
            client.portal.call(
                client.app.state.work_item_reconciler._request_deadline_cancellations
            )
    _observe_termination(client, request_id)
    _reconcile()
    assert _request(55832)["status"] == terminal
    cause = "issue_cancelled" if terminal == "cancelled" else "execution_deadline"
    before = _marked(sink, request_id)[0]["body"]
    assert f"Cause: {cause}" in before
    assert "Pull request:" in before and "(open)" in before
    sink.requests.clear()

    _observe_lineage_state(client, work_item_id, "merged")
    _reconcile()

    after = _marked(sink, request_id)[0]["body"]
    assert f"Cause: {cause}" in after
    if terminal == "cancelled":
        assert before.splitlines()[0] == after.splitlines()[0]
        assert "MERGED" not in _card_text(client, request_id)
    else:
        assert after.splitlines()[0] == f"Curie · PR merged: https://github.com/{REPO}/pull/77"
    assert f"Pull request: https://github.com/{REPO}/pull/77 (merged)" in after
    assert _curie_labels(sink, 55832) == set()
    assert len(_patches(sink)) == 1


@pytest.mark.parametrize("writer", ["link", "publication"])
def test_lineage_state_late_adoption_refreshes_a_finalized_failure(
    admitted: Any,  # noqa: F811
    writer: str,
) -> None:
    from curie_api.crud import lineages
    from curie_api.models import Publication, ThreadPublicationLineage
    from curie_api.workitems import lifecycle as workitems
    from sqlalchemy import select

    client, github, sink = admitted
    request_id = _admit(client, github, sink, 55833)
    epoch = _start_running(client, request_id)
    work_item_id = _request(55833)["work_item_id"]
    _attach_publication(work_item_id, status="succeeded", pr=77, bind_lineage=False)
    lineage_id = _rows(
        "SELECT lineage_id FROM curie.publications WHERE execution_request_id = :id",
        {"id": request_id},
    )[0]["lineage_id"]
    _finish_failed(client, request_id, epoch, "runner_escalated")
    _reconcile()
    assert "Pull request:" not in _marked(sink, request_id)[0]["body"]
    before = _notices(request_id)[0]
    request = _request(55833)

    async def link() -> None:
        async with client.app.state.sessionmaker() as session:
            if writer == "publication":
                publication = await session.scalar(
                    select(Publication).where(Publication.execution_request_id == request_id)
                )
                lineage = await session.get(ThreadPublicationLineage, lineage_id)
                assert publication is not None and lineage is not None
                await lineages._bind_running_work_item_lineage(
                    session, publication=publication, lineage=lineage
                )
                await session.commit()
                return
            result = await workitems.link_publication_lineage(
                session,
                work_item_id=work_item_id,
                request_id=request_id,
                publication_lineage_id=lineage_id,
                expected_work_item_version=request["work_version"],
                expected_request_version=request["version"],
            )
            assert isinstance(result, workitems.WorkItemOutcome), result

    client.portal.call(link)
    assert _notices(request_id)[0]["finalized_at"] is None
    sink.requests.clear()
    _reconcile()
    body = _marked(sink, request_id)[0]["body"]
    assert f"Pull request: https://github.com/{REPO}/pull/77 (open)" in body
    assert _notices(request_id)[0]["comment_id"] == before["comment_id"]
    assert len(_patches(sink)) == 1
    assert _curie_labels(sink, 55833) == {"curie-factory:needs-human"}


def test_lineage_state_stale_version_and_another_work_item_do_not_invalidate(
    admitted: Any,  # noqa: F811
) -> None:
    from curie_api.lineage_reconciler import LineageReconciler

    client, _github, sink, request_id = _failed_pr_status(admitted)
    item_id = _request(55830)["work_item_id"]
    lineage_id = _rows(
        "SELECT publication_lineage_id FROM curie.work_items WHERE id = :id",
        {"id": item_id},
    )[0]["publication_lineage_id"]

    async def stale() -> None:
        maker = client.app.state.sessionmaker
        reconciler = LineageReconciler(
            maker,
            get_settings(),
            lambda _repository: pytest.fail("a stale record must not read the provider"),
            interval_seconds=60,
        )
        (pending,) = await reconciler._batch()
        async with maker() as session:
            await session.execute(
                text(
                    "UPDATE curie.thread_publication_lineages SET version = version + 1 "
                    "WHERE id = :id"
                ),
                {"id": lineage_id},
            )
            await session.commit()
        assert not await reconciler._record(pending, "merged")

    client.portal.call(stale)
    assert _notices(request_id)[0]["finalized_at"] is not None
    client, _github, sink, _other = _failed_pr_status(admitted, number=55834, pr=78)
    sink.requests.clear()
    _observe_lineage_state(client, _request(55834)["work_item_id"], "merged")
    assert _notices(request_id)[0]["finalized_at"] is not None
    _reconcile()
    assert all(
        path != f"/repos/{REPO}/issues/comments/{_notices(request_id)[0]['comment_id']}"
        for path, _ in _patches(sink)
    )
    assert _curie_labels(sink, 55830) == {"curie-factory:needs-human"}


@pytest.mark.parametrize("terminal", ["failed", "expired", "completed"])
def test_merged_lineage_state_refreshes_previously_finalized_comments_idempotently(
    admitted: Any,  # noqa: F811
    terminal: str,
    monkeypatch: pytest.MonkeyPatch,  # noqa: F811
) -> None:
    import hashlib

    import curie_api.workitems.lifecycle as lifecycle
    from test_factory_terminus import _observe_termination

    client, github, sink = admitted
    request_id = _admit(client, github, sink, 55835)
    epoch = _start_running(client, request_id)
    work_item_id = _request(55835)["work_item_id"]
    _attach_publication(work_item_id, status="succeeded", pr=77)
    if terminal == "failed":
        _finish_failed(client, request_id, epoch, "runner_escalated")
    elif terminal == "completed":
        pass  # the succeeded publication above completes it on the next pass
    else:
        original = lifecycle.database_now

        async def later(session: AsyncSession) -> Any:
            return await original(session) + timedelta(seconds=1900)

        with monkeypatch.context() as clock:
            clock.setattr(lifecycle, "database_now", later)
            client.portal.call(
                client.app.state.work_item_reconciler._request_deadline_cancellations
            )
        _observe_termination(client, request_id)
    _reconcile()
    request = _request(55835)
    assert request["status"] == terminal
    before = _notices(request_id)[0]
    assert before["finalized_at"] is not None
    (comment,) = _marked(sink, request_id)
    # The stored comment is the pre-merge text: no pull request state line.
    comment["body"] = "\n".join(
        line
        for line in comment["body"].split("\n")
        if not line.startswith(("Pull request:", "Pull request merged:"))
    )
    _execute(
        "UPDATE curie.factory_terminal_notices SET rendered_digest = :digest "
        "WHERE execution_request_id = :id",
        {"digest": hashlib.sha256(comment["body"].encode()).hexdigest(), "id": request_id},
    )
    _execute(
        "UPDATE curie.thread_publication_lineages SET status = 'merged', version = version + 1 "
        "WHERE id = (SELECT publication_lineage_id FROM curie.work_items WHERE id = :id)",
        {"id": work_item_id},
    )
    # No stale mark ran: only the fallback selection can reopen this notice.
    assert _curie_labels(sink, 55835) == {
        "curie-factory:pr-open" if terminal == "completed" else "curie-factory:needs-human"
    }
    sink.requests.clear()

    _reconcile()

    (updated,) = _marked(sink, request_id)
    assert updated["id"] == comment["id"]
    assert updated["body"].splitlines()[0] == (
        f"Curie · PR merged: https://github.com/{REPO}/pull/77"
    )
    assert "Status: MERGED" in updated["body"]
    assert "MERGED" in _card_text(client, request_id)
    if terminal == "completed":
        merged_line = f"Pull request merged: https://github.com/{REPO}/pull/77"
        # The successful run (#5832) opens with its outcome lead: what was
        # delivered, the recorded publication and CI state, and the unknowns
        # named, before the recorded result and its merge line.
        assert "## Run outcome\n" in updated["body"].split("<details>", 1)[1]
        assert "- **Delivered:** a new pull request — " in updated["body"]
        assert "- **Publication:** recorded as succeeded by the platform" in updated["body"]
        # The reconciler's CI gate settled this request on the fixture's green
        # checks, so the platform recorded its own settlement for it.
        assert (
            f"- **Checks:** passed on head `{HEAD_A[:7]}` (platform recorded CI settlement)"
            in updated["body"]
        )
        assert "- **Next owner:** unknown (nothing reported)" in updated["body"]
        assert "- **Next action:** unknown (nothing reported)" in updated["body"]
        assert (
            updated["body"].index("- **Delivered:**")
            < updated["body"].index("### Recorded result")
            < updated["body"].index(f"Completed: https://github.com/{REPO}/pull/77")
        )
        assert "### Acceptance-criteria evidence" not in updated["body"]
        assert updated["body"].splitlines().count(merged_line) == 1
        assert updated["body"].index(merged_line) < updated["body"].index("Status:")
    else:
        assert f"Cause: {request['terminal_cause']}" in updated["body"]
        assert f"Pull request: https://github.com/{REPO}/pull/77 (merged)" in updated["body"]
    assert len(_patches(sink)) == 1
    assert _posts(sink) == []
    assert _curie_labels(sink, 55835) == set()
    assert not any(method == "POST" for method, _, _ in _label_writes(sink))
    assert _request(55835) == request
    assert _notices(request_id)[0]["finalized_at"] is not None
    sink.requests.clear()
    _reconcile()
    assert _writes(sink) == []


@pytest.mark.parametrize("state", ["merged", "closed"])
def test_port_lineage_state_refinalizes_unchanged_completed_comments_idempotently(
    admitted: Any,  # noqa: F811
    state: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client, github, _sink = admitted
    jira = JiraFake()
    ticket = jira.seed_issue("Ticket")
    linked: list[uuid.UUID] = []

    async def sync_one(http: Any, settings: Any, claim: Any, _verified_repository: Any) -> int:
        async with jira_client(jira) as jira_http:
            tracker = jira_tracker(jira, client=jira_http)
            code_host = _JiraLinkPorts(tracker, claim.row.execution_request_id, linked)
            with monkeypatch.context() as adapters:
                adapters.setattr(
                    factory_notices, "tracker_for_work_item", lambda *_a, **_k: tracker
                )
                adapters.setattr(
                    factory_notices, "code_host_for_repository", lambda *_a, **_k: code_host
                )
                issue = jira.ref(ticket)
                return await factory_notices._sync_through_ports(
                    http,
                    settings,
                    replace(claim, tracker_issue=issue, target=replace(claim.target, issue=issue)),
                )

    monkeypatch.setattr(factory_notices, "_sync_one", sync_one)
    request_id = _admit(client, github, _sink, 55836)
    _start_running(client, request_id)
    work_item_id = _request(55836)["work_item_id"]
    _reconcile()
    assert _notices(request_id)[0]["finalized_at"] is None
    _reconcile()
    assert _notices(request_id)[0]["finalized_at"] is None
    _attach_publication(work_item_id, status="succeeded", pr=77)
    _reconcile()
    before = _notices(request_id)[0]
    assert _request(55836)["status"] == "completed"
    assert before["finalized_at"] is not None
    assert before["applied_label"] == "curie-factory:pr-open"
    digest = _rows(
        "SELECT rendered_digest FROM curie.factory_terminal_notices "
        "WHERE execution_request_id = :id",
        {"id": request_id},
    )[0]["rendered_digest"]
    writes = jira.writes

    _observe_lineage_state(client, work_item_id, state)
    assert _notices(request_id)[0]["finalized_at"] is None
    _reconcile()

    after = _notices(request_id)[0]
    assert after["finalized_at"] is not None
    redigest = _rows(
        "SELECT rendered_digest FROM curie.factory_terminal_notices "
        "WHERE execution_request_id = :id",
        {"id": request_id},
    )[0]["rendered_digest"]
    assert (redigest != digest) == (state == "merged")
    assert after["comment_id"] == before["comment_id"]
    assert len(jira.issue(ticket.id).remote_links) == 1
    if state == "merged":
        # A merged pull request ends the factory's label; the body gained its
        # merge line, so the edit is a real write (one-ticket ADR decision 15).
        assert "curie-factory:pr-open" not in jira.issue(ticket.id).labels
        assert jira.writes > writes
        writes = jira.writes
    else:
        assert jira.writes == writes
        assert "curie-factory:pr-open" in jira.issue(ticket.id).labels
    _reconcile()
    repeated = _notices(request_id)[0]
    assert repeated["attempts"] == after["attempts"]
    assert repeated["finalized_at"] == after["finalized_at"]
    assert jira.writes == writes


# --- An implementation request's label after its WorkItem is cancelled ---------------


def _end(request_id: uuid.UUID, status: str, cause: str) -> None:
    """The request's terminal transition, in the shape the lifecycle writes it."""

    observed = status in {"expired", "cancelled"}
    _execute(
        "UPDATE curie.execution_requests SET status = :status, "
        "terminal_at = clock_timestamp(), terminal_cause = :cause, "
        "termination_observation = CASE WHEN :observed "
        "THEN 'fixture runtime termination observed' END WHERE id = :id",
        {"id": request_id, "status": status, "cause": cause, "observed": observed},
    )


def _remove_trigger_label(client: Any, github: Any, number: int) -> None:
    github.labels = []
    removed = _post(client, "issues", _issue_event("unlabeled", number, label={"name": LABEL}))
    assert removed.status_code == 200, removed.text


def test_a_cancelled_work_item_keeps_an_implementation_completed_label(
    admitted: Any,  # noqa: F811
) -> None:
    client, github, sink = admitted
    number = 58610
    request_id = _admit(client, github, sink, number)
    _start_running(client, request_id)
    _end(request_id, "completed", "completed")
    _reconcile()
    assert _curie_labels(sink, number) == {"curie-factory:pr-open"}

    _remove_trigger_label(client, github, number)
    _reconcile()
    assert _request(number)["status"] == "completed"
    assert _curie_labels(sink, number) == {"curie-factory:pr-open"}
    assert _notices(request_id)[0]["applied_label"] == "curie-factory:pr-open"


@pytest.mark.parametrize("mismatch", ["api", "installation", "repository_id", "repository_path"])
def test_poll_status_credential_is_scoped_to_verified_repository(
    admitted: Any,  # noqa: F811
    mismatch: str,
) -> None:
    client, github, sink = admitted
    request_id = _admit(client, github, sink, 55850)
    proof = VerifiedRepository(
        get_settings().github_api_url.rstrip("/"),
        "fixture-installation-token",
        INSTALLATION_ID,
        {"id": REPO_ID, "full_name": REPO},
    )
    if mismatch == "api":
        proof = replace(proof, api="https://api.example.com")
    elif mismatch == "installation":
        proof = replace(proof, installation_id=INSTALLATION_ID + 1)
    elif mismatch == "repository_id":
        proof = replace(proof, repository={"id": REPO_ID + 1, "full_name": REPO})
    else:
        proof = replace(proof, repository={"id": REPO_ID, "full_name": "acme-corp/another-bot"})

    async def go() -> None:
        assert (
            await sync_status_comments(
                client.app.state.sessionmaker,
                get_settings(),
                owner="poll-status-proof",
                limit=1,
                request_ids={request_id},
                verified_repository=proof,
            )
            == 0
        )
        assert sink.requests == []
        assert (
            await sync_status_comments(
                client.app.state.sessionmaker,
                get_settings(),
                owner="status-retry",
                limit=1,
                request_ids={request_id},
            )
            > 0
        )

    client.portal.call(go)
    assert len(_posts(sink)) == 1
    assert _notices(request_id)[0]["attempts"] == 2


# --- #5728: a question on a factory pull request -----------------------------

_NINE_STEPS = (
    "Read issue",
    "Pin acceptance criteria",
    "Plan",
    "Plan review",
    "Failing test",
    "Implement",
    "Review diff",
    "Publish PR",
    "Wait for CI",
)
_READING = "Reading the pull request and its Decisions"


def _checklist_lines(body: str) -> list[str]:
    return [line for line in body.splitlines() if line.startswith("- [")]


def _running_revision(client: Any, github: Any, sink: Any, fragment: str) -> tuple[int, uuid.UUID]:
    sink.by_path = True
    number, pr, first = _published_issue(client, github, sink)
    sink.requests.clear()
    revision = _insert_revision(
        first["work_item_id"],
        number,
        _revision_objective(pr, fragment),
        _revision_reply(pr, fragment),
    )
    _start_running(client, revision)
    _execute(
        "INSERT INTO curie.factory_terminal_notices (execution_request_id, work_item_id) "
        "VALUES (:request, :item)",
        {"request": revision, "item": first["work_item_id"]},
    )
    return number, revision


@pytest.mark.parametrize(
    "fragment",
    ["issuecomment-5728", "discussion_r5728"],
    ids=["pull_request", "review_thread"],
)
def test_a_running_pull_request_follow_up_hides_the_checklist_until_a_later_phase(
    admitted: Any,  # noqa: F811
    fragment: str,
) -> None:
    """#5728 AC2: the nine steps stay hidden through read_issue and preflight."""

    client, github, sink = admitted
    _number, revision = _running_revision(client, github, sink, fragment)

    _reconcile()
    (comment,) = _marked(sink, revision)
    assert _READING in comment["body"]
    assert "Status: RUNNING" in comment["body"]
    assert _checklist_lines(comment["body"]) == []
    assert comment["body"].rstrip().endswith(github_ask_line(MENTION, "pull_request"))

    assert report(client, revision, "read_issue").status_code == 201
    _execute(
        "INSERT INTO curie.execution_request_phase_reports (execution_request_id, phase) "
        "VALUES (:id, 'verification_preflight')",
        {"id": revision},
    )
    sink.requests.clear()
    _reconcile()
    (comment,) = _marked(sink, revision)
    assert _READING in comment["body"]
    assert "Status: RUNNING" in comment["body"]
    assert _checklist_lines(comment["body"]) == []
    assert "**Running · Read issue**" in comment["body"]

    assert report(client, revision, "plan", round=1).status_code == 201
    sink.requests.clear()
    _reconcile()
    (comment,) = _marked(sink, revision)
    assert _READING not in comment["body"]
    assert "Status: RUNNING" in comment["body"]
    checklist = _checklist_lines(comment["body"])
    assert checklist
    for label in _NINE_STEPS:
        assert any(label in line for line in checklist)


def test_an_issue_run_still_shows_the_checklist_at_read_issue(admitted: Any) -> None:  # noqa: F811
    """A tracker-issue run is not a pull request follow-up, so its checklist stays."""

    client, github, sink = admitted
    number = 57281
    request_id = _admit(client, github, sink, number)
    _start_running(client, request_id)
    assert report(client, request_id, "read_issue").status_code == 201
    _reconcile()
    (comment,) = _marked(sink, request_id)
    assert _READING not in comment["body"]
    assert "Status: RUNNING" in comment["body"]
    checklist = _checklist_lines(comment["body"])
    for label in _NINE_STEPS:
        assert any(label in line for line in checklist)


@pytest.mark.parametrize(
    "fragment",
    ["issuecomment-5729", "discussion_r5729"],
    ids=["pull_request", "review_thread"],
)
def test_an_unchanged_follow_up_is_answered_without_a_checklist(
    admitted: Any,  # noqa: F811
    fragment: str,
) -> None:
    """#5728 AC1: the final pill is ANSWERED and the request row stays completed."""

    client, github, sink = admitted
    _number, revision = _running_revision(client, github, sink, fragment)
    assert report(client, revision, "plan", round=1).status_code == 201
    _reconcile()
    (live_comment,) = _marked(sink, revision)
    assert "Running" in live_comment["body"]
    assert "No progress note reported" in live_comment["body"]
    incomplete = client.post(
        f"/v1/work-item-progress/{revision}/handoff",
        headers={"X-API-Key": progress_token(revision)},
        json={
            "next_owner": "human",
            "next_action": "Review the feedback answer",
            "verification": [
                {
                    "check": "Existing decision covers the feedback",
                    "state": "unverified",
                    "source": "agent_reported",
                }
            ],
        },
    )
    assert incomplete.status_code == 422
    handoff = client.post(
        f"/v1/work-item-progress/{revision}/handoff",
        headers={"X-API-Key": progress_token(revision)},
        json={
            "next_owner": "human",
            "next_action": "Review the feedback answer",
            "human_decision": "Confirm the existing decision",
            "findings": [
                {
                    "summary": "Decision confirmation remains open",
                    "owner": "human",
                    "next_step": "Confirm the answer",
                    "source": "agent_reported",
                }
            ],
            "verification": [
                {
                    "check": "Existing decision covers the feedback",
                    "command": "uv run pytest apps/api/tests/test_factory_status_comment.py",
                    "state": "unverified",
                    "source": "agent_reported",
                    "acceptance_criteria": ["AC1"],
                }
            ],
        },
    )
    assert handoff.status_code == 201, handoff.text
    detail = "No changes needed: Decisions entry 2 already records this approach."
    finished = _finish_unpublished(client, revision, cause="no_pull_request", detail=detail)
    assert finished.status_code == 200, finished.text
    sink.requests.clear()
    _reconcile()

    (comment,) = _marked(sink, revision)
    body = comment["body"]
    assert body.startswith("Curie · stopped: No changes needed:")
    assert "## Run outcome\n" in body
    assert "**Next owner:** human (agent reported)" in body
    assert "**Next action:** Review the feedback answer (agent reported)" in body
    assert "Decision confirmation remains open" in body
    assert "**No pull request was published.**" not in body
    assert "**AC1 — Existing decision covers the feedback:** unverified" in body
    assert f"In response to https://github.com/{REPO}/pull/" in body
    assert "Status: ANSWERED" in body
    assert "Status: SUCCEEDED" not in body
    assert detail in body
    assert "Agent's last message:" in body
    assert _checklist_lines(body) == []
    for label in _NINE_STEPS:
        assert label not in body
    row = _rows(
        "SELECT status, terminal_cause FROM curie.execution_requests WHERE id = :id",
        {"id": revision},
    )[0]
    assert row == {"status": "completed", "terminal_cause": "completed"}
