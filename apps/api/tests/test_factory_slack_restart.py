"""A stopped run started again from its Slack thread.

The run is reached the production way, as in ``test_factory_question_slack``: a
labelled issue admitted by a signed webhook, acquired, started and finished. Each
mention is one delivery to the steer route's handler with the dispatcher's own
receipt, and the last tests send it through the dispatcher and the worker too.
GitHub and Slack are faked only at their HTTP seams.
"""

# ruff: noqa: F811  (the shared fixtures are imported, then requested)

from __future__ import annotations

import asyncio
import itertools
import uuid
from functools import partial
from typing import Any

import factory_run_support as tr
import httpx
import pytest
from curie_api.config import get_settings
from curie_api.factory_slack import CodeHostUnavailable
from curie_api.factory_slack_restart import asks_restart
from forge_fakes.github import LABEL, REPO, PlantedIssue, _issue_event, _post
from forge_fakes.github_comments import _rows, comments  # noqa: F401  (fixture)
from test_factory_question_ending import _requests, _take_over
from test_factory_question_slack import (
    SECOND_WRITER,
    Reply,
    Thread,
    _map,
    _outstanding,
    waiting_round,
)
from test_factory_slack_runtime import (
    _ISSUES,
    WORKER_TOKEN,
    SteeringStack,
    _switched_progress_pass,
    steering,  # noqa: F401  (fixture)
)
from test_github_answer_intake import (
    MAINTAINER,
    READER,
    WRITER,
    World,
    _ids,
    _poll,
    _running,
    world,  # noqa: F401  (fixture)
)

_NUMBERS = itertools.count(6801)


def _stopped(
    world: World, *, public: bool = False, cause: str = "model_credit_exhausted"
) -> Thread:
    """A run that failed and needs a person, with its Slack root."""

    number = next(_NUMBERS)
    job = _running(world, number)
    tr._finish(job, "failed", cause)
    (request,) = _requests(job.work_item_id)
    assert (request["status"], request["terminal_cause"]) == ("failed", cause), request
    return _map(world, job, number, public=public)


def _message(thread: Thread, user: str, text: str = "restart", *, after: float = 5.0) -> Reply:
    """A message ``after`` seconds after the newest request ended."""

    (row,) = _rows(
        "SELECT extract(epoch FROM max(terminal_at)) AS ended FROM curie.execution_requests "
        "WHERE work_item_id = :id",
        {"id": thread.job.work_item_id},
    )
    ended = float(row["ended"] or 1_800_000_000)
    return Reply(user, text, f"{ended + after:.6f}")


def _ask(thread: Thread, user: str, text: str = "restart", **message: Any) -> dict[str, Any]:
    (answer,) = thread.deliver(thread.data(_message(thread, user, text, **message)))
    return answer


def _refused(answer: dict[str, Any], reason: str) -> None:
    assert (answer["outcome"], answer.get("reason")) == ("restart_refused", reason), answer


def _facts(thread: Thread) -> tuple[dict[str, Any], dict[str, Any]]:
    """What the newest request and its WorkItem say, without ids and times."""

    (request,) = _rows(
        "SELECT * FROM curie.execution_requests WHERE work_item_id = :id "
        "ORDER BY sequence DESC LIMIT 1",
        {"id": thread.job.work_item_id},
    )
    (item,) = _rows(
        "SELECT * FROM curie.work_items WHERE id = :id", {"id": thread.job.work_item_id}
    )
    number = str(thread.number)
    settle = request["base_settle_until"] - request["created_at"]
    wait = request["wait_deadline"] - request["created_at"]
    own = {"id", "work_item_id", "version", "tracker_issue_id", "conversation_id"}
    # The next two name this row's own selection, and the first request.
    own |= {"coding_instructions_selection_id", "base_resolved_request_id"}

    def plain(row: dict[str, Any]) -> dict[str, Any]:
        return {
            key: value.replace(number, "N") if isinstance(value, str) else value
            for key, value in row.items()
            if key not in own
            and not key.endswith("_at")
            and key not in {"base_settle_until", "wait_deadline", "dispatch_not_before"}
        }

    facts = plain(request)
    facts["settle_s"], facts["wait_s"] = round(settle.total_seconds()), round(wait.total_seconds())
    return facts, plain(item)


def test_a_restart_admits_the_run_the_label_would_admit(world: World) -> None:
    here, there = _stopped(world), _stopped(world)
    writer = here.person(WRITER)

    answer = _ask(here, writer)

    assert (answer["outcome"], answer["replayed"]) == ("restart_started", False), answer
    assert _ids(here.job) == [here.job.request_id, uuid.UUID(answer["request_id"])]

    # The same ticket steps on another stopped run: the label off, and on again.
    world.github.issue_number = there.number
    world.github.labels = []
    removed = _post(
        world.client,
        "issues",
        _issue_event("unlabeled", there.number, label={"name": LABEL}, sender=dict(WRITER)),
    )
    assert removed.json()["status"] == "factory_cancelled", removed.text
    world.github.labels = [LABEL]
    world.github.advance_label_event(there.number)
    added = _post(
        world.client,
        "issues",
        _issue_event("labeled", there.number, label={"name": LABEL}, sender=dict(WRITER)),
    )
    assert added.json()["status"] == "factory_admitted", added.text

    request, item = _facts(here)
    expected_request, expected_item = _facts(there)
    # The label event's actor in this fixture is another account.
    requester = f"github:{WRITER['id']}:{WRITER['login']}"
    assert request.pop("requester") == requester
    assert expected_request.pop("requester").startswith("github:")
    assert request == expected_request
    assert item == expected_item
    assert (request["status"], request["sequence"]) == ("waiting", 2)

    # The ticket's label still says the same, so a poll pass changes nothing, and
    # the new run is one that a worker can take.
    world.github.issue_number = here.number
    _poll(world)
    assert len(_ids(here.job)) == 2
    _take_over(here.job, _ids(here.job)[-1])


def test_one_message_starts_one_run_however_often_it_is_delivered(world: World) -> None:
    thread = _stopped(world)
    writer = thread.person(WRITER)
    message = _message(thread, writer)

    answers = thread.deliver(*(thread.data(message) for _ in range(4)))

    assert [answer["outcome"] for answer in answers] == ["restart_started"] * 4, answers
    assert sorted(answer["replayed"] for answer in answers) == [False, True, True, True]
    assert len(_ids(thread.job)) == 2

    # Also after that run stopped as well: only a new message starts another one.
    again = _take_over(thread.job, _ids(thread.job)[-1])
    tr._finish(again, "failed", "model_credit_exhausted")
    (replayed,) = thread.deliver(thread.data(message))
    assert (replayed["outcome"], replayed["replayed"]) == ("restart_started", True), replayed
    assert len(_ids(thread.job)) == 2
    assert _ask(thread, writer)["outcome"] == "restart_started"
    assert len(_ids(thread.job)) == 3


def test_two_people_who_ask_at_once_start_one_run(world: World) -> None:
    thread = _stopped(world)
    first = thread.data(_message(thread, thread.person(WRITER)))
    second = thread.data(_message(thread, thread.person(SECOND_WRITER), "Start again.", after=6))

    answers = thread.deliver(first, second)

    assert sorted((a["outcome"], a.get("reason")) for a in answers) == [
        ("restart_refused", "waiting"),
        ("restart_started", None),
    ], answers
    assert len(_ids(thread.job)) == 2
    assert _requests(thread.job.work_item_id)[-1]["status"] == "waiting"


def test_a_message_from_before_the_stop_starts_nothing(world: World) -> None:
    """A late message asked for nothing the stopped run needs, for example the
    second person's when the first one's run stopped again already."""

    thread = _stopped(world)
    writer = thread.person(WRITER)

    _refused(_ask(thread, writer, after=-1), "before_stop")

    assert _ids(thread.job) == [thread.job.request_id]


def test_only_a_linked_person_with_write_access_restarts(world: World) -> None:
    thread = _stopped(world)
    refusals = {
        "sender_unverified": thread.person({"id": 7300, "login": "zero"}, slack=False),
        "code_host_identity_missing": thread.person(),
        "code_host_identity_ambiguous": thread.person(
            {"id": 7301, "login": "one"}, {"id": 7302, "login": "two"}
        ),
        "answer_not_authorized": thread.person(READER),
    }
    for reason, user in refusals.items():
        answer = _ask(thread, user)
        _refused(answer, reason)
        assert answer["ticket_url"].endswith(f"/{REPO}/issues/{thread.number}")
    assert _ids(thread.job) == [thread.job.request_id]


@pytest.mark.parametrize(
    ("planted", "reason"),
    [
        (PlantedIssue(state="closed", labels=[LABEL]), "ticket_closed"),
        (PlantedIssue(labels=[]), "trigger_label_absent"),
    ],
    ids=["closed", "unlabeled"],
)
def test_a_restart_needs_the_open_labeled_ticket(
    world: World, planted: PlantedIssue, reason: str
) -> None:
    thread = _stopped(world)
    world.github.planted_issues[thread.number] = planted

    _refused(_ask(thread, thread.person(WRITER)), reason)

    assert _ids(thread.job) == [thread.job.request_id]


def test_only_a_stopped_run_is_restarted(world: World) -> None:
    running = _map(world, _running(world, 6901), 6901)
    _refused(_ask(running, running.person(WRITER)), "running")

    asked = _map(world, _outstanding(world, 6902), 6902)
    _refused(_ask(asked, asked.person(SECOND_WRITER)), "waiting_for_answer")
    # "restart" is not copied to the ticket as the answer, and the question still waits.
    asked.still_asks()
    assert asked.copies() == []

    cancelled = _stopped(world)
    world.github.issue_number = cancelled.number
    world.github.labels = []
    _post(
        world.client,
        "issues",
        _issue_event("unlabeled", cancelled.number, label={"name": LABEL}),
    )
    world.github.labels = [LABEL]
    _refused(_ask(cancelled, cancelled.person(MAINTAINER)), "work_item_cancelled")

    for thread in (running, asked, cancelled):
        assert _ids(thread.job) == [thread.job.request_id]


def test_a_ticket_with_two_factory_labels_is_not_restarted(world: World) -> None:
    """As the label is refused (ADR 0215): which one is meant is a person's call."""

    thread = _stopped(world)
    created = world.client.post(
        "/agents",
        headers={"X-API-Key": get_settings().api_key},
        json={
            "name": f"acme-other-{uuid.uuid4().hex[:8]}",
            "channel": {"kind": "github", "address": REPO, "trigger_label": "acme-other"},
        },
    )
    assert created.status_code == 201, created.text
    writer = thread.person(WRITER)
    world.github.planted_issues[thread.number] = PlantedIssue(labels=[LABEL, "acme-other"])

    _refused(_ask(thread, writer), "label_conflict")
    assert _ids(thread.job) == [thread.job.request_id]

    world.github.planted_issues[thread.number] = PlantedIssue(labels=[LABEL])
    assert _ask(thread, writer)["outcome"] == "restart_started"


def test_a_public_thread_gets_no_link(world: World) -> None:
    thread = _stopped(world, public=True)

    assert _ask(thread, thread.person(READER)) == {
        "outcome": "restart_refused",
        "reason": "answer_not_authorized",
        "replayed": False,
    }
    assert _ask(thread, thread.person(WRITER))["outcome"] == "restart_started"


def test_an_unreadable_permission_is_retried_with_nothing_started(world: World) -> None:
    thread = _stopped(world)
    message = _message(thread, thread.person(WRITER))

    async def fail(request: httpx.Request) -> httpx.Response | None:
        if request.url.path.endswith("/permission"):
            return httpx.Response(502, json={"message": "Server Error"})
        return None

    thread.hook = fail
    with pytest.raises(CodeHostUnavailable):
        thread.deliver(thread.data(message))
    assert _ids(thread.job) == [thread.job.request_id]

    thread.hook = None
    (answer,) = thread.deliver(thread.data(message))
    assert (answer["outcome"], answer["replayed"]) == ("restart_started", False), answer


@pytest.mark.parametrize("during", ["link_revoked", "label_removed"])
def test_a_change_during_the_check_starts_nothing(world: World, during: str) -> None:
    """The person or the ticket changes after GitHub answered for both."""

    thread = _stopped(world)
    message = _message(thread, thread.person(WRITER))
    done: list[str] = []

    async def change(request: httpx.Request) -> httpx.Response | None:
        if request.url.path.endswith(f"/issues/{thread.number}") and not done:
            done.append(during)
            if during == "link_revoked":
                await asyncio.to_thread(
                    tr._exec,
                    "UPDATE curie.identity_links SET revoked_at = now() "
                    "WHERE provider_native_id = :id",
                    {"id": str(WRITER["id"])},
                )
            else:
                await asyncio.to_thread(
                    tr._exec,
                    "UPDATE curie.work_items SET cancelled_at = now() WHERE id = :id",
                    {"id": thread.job.work_item_id},
                )
        return None

    thread.hook = change
    (answer,) = thread.deliver(thread.data(message))

    assert done == [during]
    _refused(
        answer, "authority_changed" if during == "link_revoked" else "work_item_cancelled"
    )
    assert _ids(thread.job) == [thread.job.request_id]


def test_a_run_started_from_slack_keeps_having_no_label(world: World) -> None:
    """A kickoff has no label to remove, so the ticket need not carry one."""

    thread = _stopped(world)
    tr._exec(
        "UPDATE curie.work_items SET trigger_label = NULL WHERE id = :id",
        {"id": thread.job.work_item_id},
    )
    tr._exec(
        "UPDATE curie.factory_slack_threads SET origin = 'kickoff' WHERE work_item_id = :id",
        {"id": thread.job.work_item_id},
    )
    world.github.planted_issues[thread.number] = PlantedIssue(labels=[])

    assert _ask(thread, thread.person(WRITER))["outcome"] == "restart_started"

    (item,) = _rows(
        "SELECT trigger_label, cancelled_at FROM curie.work_items WHERE id = :id",
        {"id": thread.job.work_item_id},
    )
    assert item == {"trigger_label": None, "cancelled_at": None}
    assert len(_ids(thread.job)) == 2


@pytest.mark.parametrize(
    "body",
    [
        "<@U0BOT> restart",
        "restart <@U0BOT>",
        "<@U0BOT|curie>: Restart!",
        "<@U0BOT>  start   again.",
        "<@U0BOT> please restart",
        "<@U0BOT> Start again, please",
        '<@U0BOT> "restart"',
        "<@U0BOT> `restart`",
    ],
)
def test_the_exact_words_ask_for_a_restart(body: str) -> None:
    assert asks_restart(body)


@pytest.mark.parametrize(
    "body",
    [
        "<@U0BOT>",
        "<@U0BOT> restart?",
        "<@U0BOT> don't restart",
        "<@U0BOT> restart the service in the test",
        "<@U0BOT> start",
        "<@U0BOT> restarted",
        "<@U0BOT> restart\nand use the second table",
        "<@U0BOT> <@U0ALICE> restart",
        "restart",
        "<@U0BOT> restart" + " " * 40_000 + "x",
    ],
)
def test_any_other_message_does_not(body: str) -> None:
    assert not asks_restart(body)


# --- through the dispatcher and the worker --------------------------------------------

HERE = (
    "You can also restart here, without changing the label. Please mention this app in a reply "
    'with only the word "restart".'
)


def _fail(stack: SteeringStack, request_id: uuid.UUID, epoch: int, cause: str) -> None:
    """The run stops and needs a person, and the thread says so."""

    finished = stack.client.post(
        f"/v1/internal/work-items/requests/{request_id}/finish",
        headers=stack.internal,
        json={
            "runtime_epoch": epoch,
            "outcome": "failed",
            "cause": cause,
            "retry_safety": "uncertain",
        },
    )
    assert finished.json()["terminal_cause"] == cause, finished.text
    # The pass a worker builds from its config: with its token, a reply here works.
    assert stack.client.portal.call(
        partial(
            _switched_progress_pass,
            stack.worker,
            stack.slack.base_url,
            stack.identity,
            stack.factory_token,
            enabled=True,
            api_url=stack.api_hop.url,
            worker_token=WORKER_TOKEN,
        )
    )


def _stop(stack: SteeringStack, *, owner: dict[str, Any] | None = None) -> tuple[int, Any, str]:
    number = next(_ISSUES)
    request_id, work_item_id = stack.admit(number, owner=owner)
    epoch = stack.start(request_id)
    assert stack.enable_destination().status_code == 200
    stack.drain()
    (thread,) = stack.threads(work_item_id)
    _fail(stack, request_id, epoch, "model_credit_exhausted")
    return number, work_item_id, thread["root_ts"]


def test_a_threaded_mention_restarts_through_the_dispatcher_and_the_worker(
    steering: SteeringStack,
) -> None:
    stack = steering
    number, work_item_id, root_ts = _stop(stack)
    ticket = f"https://github.com/{REPO}/issues/{number}"
    (notice,) = [
        call.text
        for call in stack.slack.thread_posts(stack.factory_token, root_ts)
        if call.text.startswith("🙋 This run is paused")
    ]
    assert notice.endswith(f"The run will start from the beginning.\n{HERE}"), notice

    # Known by another sign-in than GitHub's, so no account link is offered.
    unlinked = stack.person(github=False)
    refused = stack.steer_queued(unlinked.slack_user, "restart", thread_ts=root_ts)
    assert refused.new_requests == []
    assert refused.edits[-1].text == (
        "🔗 Your Slack account isn't linked to a GitHub account, so nothing was started.\n"
        "Please remove the factory label from the ticket and add it back, or ask your Curie "
        f"administrator to link your GitHub account:\n{ticket}"
    )

    writer = stack.person()
    longer = stack.steer_queued(
        writer.slack_user, "restart the export after the change", thread_ts=root_ts
    )
    assert longer.new_requests == []
    assert longer.reply is not None and longer.reply["outcome"] != "restart_started"

    started = stack.steer(writer.slack_user, "restart", thread_ts=root_ts)
    assert started.edits[-1].text == (
        "🚀 The work is starting again from the beginning. "
        "This is a new run, so it has its own cost."
    )
    (created,) = started.new_requests
    assert (created["work_item_id"], created["status"]) == (work_item_id, "waiting"), created
    assert created["objective"] == ticket
    assert created["requester"] == writer.requester

    second = stack.steer_queued(stack.person().slack_user, "start again", thread_ts=root_ts)
    assert second.new_requests == []
    assert second.edits[-1].text == (
        "👌 This run is already waiting to start, so nothing more was started.\n"
        "There's nothing more you need to do."
    )


def test_a_question_keeps_waiting_when_someone_says_restart(steering: SteeringStack) -> None:
    stack = steering
    number, _, root_ts = waiting_round(stack)
    asked = stack.steer_queued(stack.person().slack_user, "restart", thread_ts=root_ts)

    assert asked.new_requests == []
    assert asked.edits[-1].text.startswith("⚠️ This run is waiting for an answer, so it wasn't")
    assert number not in stack.github.issue_comments


@pytest.mark.parametrize(
    ("status", "linked", "reason", "text"),
    [
        (
            "open",
            True,
            "pull_request_open",
            "⚠️ This run has an open pull request, so it wasn't restarted from the beginning.\n"
            "To change the pull request, please mention this app in a reply and describe the "
            "change.",
        ),
        (
            # Opened while the run was being canceled, so nothing links it to the ticket.
            "open",
            False,
            "pull_request_unlinked",
            "⚠️ An earlier pull request for this ticket is still open, so nothing was started.\n"
            "Please continue on that pull request, or open a new ticket if more work is needed.",
        ),
        (
            "merged",
            True,
            "completed",
            "⚠️ This run is complete, so nothing was started.\n"
            "Please open a new ticket if more work is needed.",
        ),
        (
            "closed",
            True,
            "pull_request_closed",
            "⚠️ This run's pull request is closed, so nothing was started.\n"
            "Please open a new ticket if more work is needed.",
        ),
    ],
    ids=["open", "unlinked", "merged", "closed"],
)
def test_a_run_with_a_pull_request_is_not_started_over(
    steering: SteeringStack, status: str, linked: bool, reason: str, text: str
) -> None:
    stack = steering
    run = stack.open_steered_run()
    if linked:
        tr._exec(
            "UPDATE curie.thread_publication_lineages SET status = :status WHERE id = :id",
            {"status": status, "id": run.lineage_id},
        )
        since, root_ts = len(stack.slack.calls), run.root_ts
        _fail(stack, run.request_id, run.epoch, "model_credit_exhausted")
    else:
        # The link is write once, so this is another run's ticket with a copy of the row.
        request_id, work_item_id = stack.admit(next(_ISSUES))
        tr._exec(
            "INSERT INTO curie.thread_publication_lineages "
            "SELECT (jsonb_populate_record(l, jsonb_build_object('id', CAST(:id AS text), "
            "'conversation_id', w.conversation_id, 'pr_number', l.pr_number + 5000, "
            "'pr_url', l.pr_url || '5', 'code_host_pr_id', l.code_host_pr_id || '5', "
            "'branch', l.branch || '5'))).* "
            "FROM curie.thread_publication_lineages l, curie.work_items w "
            "WHERE l.id = :copied AND w.id = :item",
            {"id": str(uuid.uuid4()), "copied": run.lineage_id, "item": work_item_id},
        )
        epoch = stack.start(request_id)
        stack.drain()
        (thread,) = stack.threads(work_item_id)
        root_ts = thread["root_ts"]
        since = len(stack.slack.calls)
        _fail(stack, request_id, epoch, "model_credit_exhausted")
    writer = stack.person()

    refused = stack.steer_queued(writer.slack_user, "restart", thread_ts=root_ts)

    assert refused.reply is not None and refused.reply["reason"] == reason
    assert refused.new_requests == []
    assert refused.edits[-1].text == text
    # Nor do the notice and the card offer it.
    said = [call.haystack for call in stack.slack.calls[since:]]
    assert any("account is low on credit" in text for text in said)
    assert not any("You can also restart here" in text for text in said)

    if status == "open" and linked:
        # Any other mention still asks for a revision.
        revised = stack.steer_queued(writer.slack_user, "Please rename it.", thread_ts=run.root_ts)
        assert revised.reply is not None and revised.reply["outcome"] == "admitted"
        assert len(revised.new_requests) == 1


def test_only_its_owner_restarts_a_personal_run(
    steering: SteeringStack, monkeypatch: pytest.MonkeyPatch
) -> None:
    from test_factory_slack_runtime import _enroll, _owner, installation_mode

    stack = steering
    installation_mode(monkeypatch, "personal")
    owner, other = stack.person(), stack.person()
    _enroll(owner.principal_id)
    _, _, root_ts = _stop(stack, owner=_owner(owner.principal_id))

    refused = stack.steer_queued(other.slack_user, "restart", thread_ts=root_ts)
    assert refused.new_requests == []
    assert refused.reply is not None and refused.reply["reason"] == "owner_mismatch"

    started = stack.steer_queued(owner.slack_user, "restart", thread_ts=root_ts)
    assert started.reply is not None and started.reply["outcome"] == "restart_started"
    assert len(started.new_requests) == 1
