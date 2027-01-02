"""The latest status that a factory Slack root ends with, and the edits that keep it current."""

from __future__ import annotations

import uuid
from types import SimpleNamespace
from typing import Any

import pytest
from curie_internal.factory_draft import UNAPPROVED_DRAFT_LINE
from curie_worker.factory_slack_card import (
    ROOT_CANCELED,
    ROOT_CLOSED,
    ROOT_MERGED,
    ROOT_NEEDS_HELP,
    ROOT_QUESTION,
    ROOT_READY,
    ROOT_WORKING,
    with_latest_status,
)

from apps.api.tests.conftest import _disposable_db as _disposable_db
from apps.api.tests.conftest import clean_db as clean_db
from apps.api.tests.conftest import identity_fence_backend as identity_fence_backend
from apps.api.tests.conftest import identity_fence_key as identity_fence_key
from apps.api.tests.conftest import migrated as migrated
from apps.api.tests.test_factory_slack_runtime import (
    WORKING,
    Stack,
    _rows,
    _seed_succeeded_publication,
)
from apps.api.tests.test_factory_slack_runtime import stack as stack
from apps.worker.tests.test_factory_slack_progress import (
    _ISSUES,
    _PULLS,
    _admit_revision_directly,
    _cancel,
    _end_lineage,
    _finish_questions,
    _kickoff_run,
    _pass_checks,
    _posted_question_round,
)


def _end(request_id: uuid.UUID, status: str, cause: str | None = None) -> None:
    _rows(
        "UPDATE curie.execution_requests SET status = :status, terminal_at = clock_timestamp(), "
        "terminal_cause = :cause, version = version + 1 WHERE id = :id",
        {"id": request_id, "status": status, "cause": cause},
    )


def _rooted(stack: Stack) -> tuple[int, uuid.UUID, uuid.UUID, int, str]:
    """A started run whose root this lane posted: number, request, item, epoch and root ts."""

    number = next(_ISSUES)
    assert stack.enable_destination().status_code == 200
    request_id, work_item_id = stack.admit(number)
    epoch = stack.start(request_id)
    stack.drain()
    (root,) = stack.slack.roots(stack.factory_token)
    assert root.text.endswith(WORKING)
    return number, request_id, work_item_id, epoch, root.response["ts"]


def _pass(stack: Stack) -> int:
    """What the worker does each interval: the posts first, then the statuses."""

    stack.drain()
    return int(stack.client.portal.call(stack.worker.progress.show_statuses))


def _thread(work_item_id: uuid.UUID) -> dict[str, Any]:
    (row,) = _rows(
        "SELECT root_status, COALESCE(root_edit_after > now(), false) AS waits "
        "FROM curie.factory_slack_threads WHERE work_item_id = :id",
        {"id": work_item_id},
    )
    return row


def _statuses(stack: Stack, root_ts: str) -> list[str]:
    """The status lines edited into the root, in order; the rest of its text never changes."""

    (root,) = stack.slack.roots(stack.factory_token)
    opening = root.text.removesuffix(WORKING)
    edits = stack.slack.edits_of(root_ts)
    assert all(edit.text.startswith(f"{opening}\nLatest Status: ") for edit in edits)
    return [edit.text.removeprefix(f"{opening}\nLatest Status: ") for edit in edits]


SEE = "\nPlease see this thread for details."


@pytest.mark.parametrize(
    ("status", "line"),
    [
        (ROOT_WORKING, "⏳ In progress"),
        (ROOT_NEEDS_HELP, f"🙋 Needs help{SEE}"),
        (ROOT_QUESTION, f"❓ Waiting for an answer{SEE}"),
        (ROOT_READY, "✅ Ready for review"),
        (ROOT_MERGED, "👌 Merged"),
        (ROOT_CLOSED, "👌 Closed without merging"),
        (ROOT_CANCELED, "⏹️ Canceled"),
    ],
)
def test_each_status_has_one_short_line(status: str, line: str) -> None:
    assert with_latest_status("root", status) == f"root\nLatest Status: {line}"


def test_a_ticket_shows_its_status_from_start_to_merge(stack: Stack) -> None:
    """Help, a restart, the open pull request and its merge each edit the root once."""

    number, request_id, work_item_id, _epoch, root_ts = _rooted(stack)
    assert _pass(stack) == 0

    _end(request_id, "failed", "runner_failed")
    assert _pass(stack) == 1
    assert _pass(stack) == 0

    revision = uuid.uuid4()
    _admit_revision_directly(stack, number, revision)
    assert _pass(stack) == 1
    # Steps inside a run don't touch the root.
    stack.start(revision)
    stack.report(revision, "implement", "Writing the change")
    assert _pass(stack) == 0

    stack.own_pull_request(work_item_id, next(_PULLS))
    _seed_succeeded_publication(stack, revision)
    # The pull request is open, and its checks still run.
    assert _pass(stack) == 0
    _end(revision, "completed", "completed")
    assert _pass(stack) == 1

    _end_lineage(work_item_id, "merged")
    assert _pass(stack) == 1
    assert _pass(stack) == 0
    assert _statuses(stack, root_ts) == [
        f"🙋 Needs help{SEE}",
        "⏳ In progress",
        "✅ Ready for review",
        "👌 Merged",
    ]


def test_a_question_waits_for_an_answer(stack: Stack) -> None:
    number, request_id, work_item_id, epoch, root_ts = _rooted(stack)
    _posted_question_round(work_item_id, request_id)
    _finish_questions(stack, request_id, epoch)
    assert _pass(stack) == 1
    _admit_revision_directly(stack, number, uuid.uuid4())
    assert _pass(stack) == 1
    assert _statuses(stack, root_ts) == [f"❓ Waiting for an answer{SEE}", "⏳ In progress"]


@pytest.mark.parametrize("end", ["closed", "checks_passed"])
def test_a_stopped_run_with_a_pull_request_follows_it(stack: Stack, end: str) -> None:
    _number, request_id, work_item_id, _epoch, root_ts = _rooted(stack)
    stack.own_pull_request(work_item_id, next(_PULLS))
    _seed_succeeded_publication(stack, request_id)
    _end(request_id, "failed", "ci_unverified")
    assert _pass(stack) == 1
    if end == "closed":
        _end_lineage(work_item_id, "closed")
    else:
        _pass_checks(request_id)
    assert _pass(stack) == 1
    last = "👌 Closed without merging" if end == "closed" else "✅ Ready for review"
    assert _statuses(stack, root_ts) == [f"🙋 Needs help{SEE}", last]


def test_a_label_that_comes_back_is_never_shown_as_canceled(stack: Stack) -> None:
    _number, request_id, work_item_id, _epoch, root_ts = _rooted(stack)
    _cancel(work_item_id, "1")
    assert _pass(stack) == 0
    _cancel(work_item_id, "5")
    assert _pass(stack) == 1
    assert _statuses(stack, root_ts) == ["⏹️ Canceled"]


def test_a_refused_edit_is_tried_again_and_shows_what_holds_then(stack: Stack) -> None:
    _number, request_id, work_item_id, _epoch, root_ts = _rooted(stack)
    _end(request_id, "failed", "runner_failed")
    stack.drain()
    status = stack.worker.progress.show_statuses
    # One refusal for the blocks and one for the plain text it falls back to.
    for _ in range(2):
        stack.slack.fail_next("chat.update", token=stack.factory_token)
    assert stack.client.portal.call(status) == 0
    # The refused edit may still land, so the next one waits and then always goes out.
    assert _thread(work_item_id) == {"root_status": "unknown", "waits": True}
    assert stack.client.portal.call(status) == 0

    _rows("UPDATE curie.factory_slack_threads SET root_edit_after = now()")
    _cancel(work_item_id, "5")
    assert stack.client.portal.call(status) == 1
    assert _thread(work_item_id) == {"root_status": ROOT_CANCELED, "waits": False}
    assert _statuses(stack, root_ts) == ["⏹️ Canceled"]


def test_a_worker_that_stops_after_the_edit_repeats_it(stack: Stack) -> None:
    """The edit reached Slack, but its result was never recorded."""

    _number, request_id, work_item_id, _epoch, root_ts = _rooted(stack)
    emit = stack.worker.progress._replies.emit

    async def stopped(event: Any, **kwargs: Any) -> Any:
        await emit(event, **kwargs)
        if event.target.reply_ref == event.target.conversation_id:
            raise ConnectionError("the worker lost the answer")

    _end(request_id, "failed", "runner_failed")
    stack.drain()
    replies = stack.worker.progress._replies
    stack.worker.progress._replies = SimpleNamespace(emit=stopped)
    status = stack.worker.progress.show_statuses
    assert stack.client.portal.call(status) == 0
    assert _thread(work_item_id) == {"root_status": "unknown", "waits": True}

    stack.worker.progress._replies = replies
    _rows("UPDATE curie.factory_slack_threads SET root_edit_after = now()")
    assert stack.client.portal.call(status) == 1
    assert _thread(work_item_id) == {"root_status": ROOT_NEEDS_HELP, "waits": False}
    assert _statuses(stack, root_ts) == [f"🙋 Needs help{SEE}"] * 2


def test_the_same_status_later_is_a_new_edit(stack: Stack) -> None:
    """The gateway sends one request once, so two edits with the same text need two ids."""

    number, request_id, _item, _epoch, _root_ts = _rooted(stack)
    sent: list[str | None] = []
    emit = stack.worker.progress._replies.emit

    async def recorded(event: Any, **kwargs: Any) -> Any:
        if event.target.reply_ref == event.target.conversation_id:
            sent.append(event.delivery_id)
        return await emit(event, **kwargs)

    stack.worker.progress._replies = SimpleNamespace(emit=recorded)
    _end(request_id, "failed", "runner_failed")
    assert _pass(stack) == 1
    revision = uuid.uuid4()
    _admit_revision_directly(stack, number, revision)
    assert _pass(stack) == 1
    stack.start(revision)
    _end(revision, "failed", "runner_failed")
    assert _pass(stack) == 1
    assert len(sent) == 3 and None not in sent and len(set(sent)) == 3


def test_an_unapproved_draft_is_not_ready_after_a_follow_up_without_changes(stack: Stack) -> None:
    number, request_id, work_item_id, _epoch, root_ts = _rooted(stack)
    stack.own_pull_request(work_item_id, next(_PULLS))
    _seed_succeeded_publication(stack, request_id)
    _rows(
        "UPDATE curie.publications SET body = :body WHERE execution_request_id = :id",
        {"id": request_id, "body": f"{UNAPPROVED_DRAFT_LINE}\n\nDetails"},
    )
    _end(request_id, "failed", "review_not_approved")
    assert _pass(stack) == 1
    revision = uuid.uuid4()
    _admit_revision_directly(stack, number, revision)
    stack.start(revision)
    assert _pass(stack) == 1
    _end(revision, "completed", "completed")
    assert _pass(stack) == 1
    assert _statuses(stack, root_ts) == [
        f"🙋 Needs help{SEE}",
        "⏳ In progress",
        f"🙋 Needs help{SEE}",
    ]


def test_only_a_root_posted_with_a_status_is_ever_edited(stack: Stack) -> None:
    """A person's own message and a root of an earlier release keep their text."""

    _number, kicked, _item, _epoch, kickoff_ts = _kickoff_run(stack)
    _end(kicked, "failed", "runner_failed")
    assert _pass(stack) == 0
    assert stack.slack.edits_of(kickoff_ts) == []

    _number, request_id, work_item_id, _epoch, root_ts = _rooted(stack)
    _rows(
        "UPDATE curie.factory_slack_threads SET root_status = NULL WHERE work_item_id = :id",
        {"id": work_item_id},
    )
    _end(request_id, "failed", "runner_failed")
    assert _pass(stack) == 0
    assert stack.slack.edits_of(root_ts) == []
