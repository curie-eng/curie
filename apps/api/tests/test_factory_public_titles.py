"""The issue title on a public run root: shown for a verified public repository only (ADR 0316).

Each test drives the production admission API, database, worker loop and
channel gateway. Only GitHub and Slack are stand-ins.
"""

from __future__ import annotations

import asyncio
import json
import uuid

import httpx
import pytest
from curie_worker import factory_slack_progress
from curie_worker import run as worker_run
from forge_fakes.github import REPO_ID

from apps.api.tests.factory_slack_kickoff_harness import (
    enrolled,
    fail_github,
    issue_read,
    kick,
    linking,
    next_issue,
    pause_github,
    plant_issue,
)
from apps.api.tests.factory_slack_kickoff_harness import kickoff as kickoff
from apps.api.tests.test_factory_public_notifications import configure_public, drain_public
from apps.api.tests.test_factory_slack_runtime import (
    CHANNEL,
    REPO,
    WORKING,
    SlackCall,
    SteeringStack,
    _rows,
)
from apps.api.tests.test_factory_slack_runtime import steering as steering

TITLE = "Show the ticket title in the public thread"


# A transaction the API left open after it read a WorkItem. PostgreSQL keeps only the
# start of a long statement here, so the match is on its first column.
_OPEN_THREAD_READS = """
    SELECT pid FROM pg_stat_activity
     WHERE datname = current_database() AND state = 'idle in transaction'
       AND query LIKE 'SELECT curie.work_items.%'
"""


def _loop(stack: SteeringStack) -> factory_slack_progress.FactorySlackProgressLoop:
    loop = stack.steerer.runtime.factory_slack_progress
    assert loop is not None
    return loop


def _title_pass(stack: SteeringStack) -> int:
    return stack.client.portal.call(_loop(stack).title_roots)


def _public_run(
    stack: SteeringStack,
    monkeypatch: pytest.MonkeyPatch,
    *,
    title: str = TITLE,
    public: bool = True,
) -> tuple[int, uuid.UUID, uuid.UUID]:
    """A run admitted into a public thread, for an issue with ``title``."""

    configured = configure_public(stack, monkeypatch, CHANNEL)
    assert configured.is_success, configured.text
    stack.github.public_repository = public
    stack.github.issue_title = title
    number = next_issue()
    request, item = stack.admit(number)
    return number, request, item


def _root(stack: SteeringStack) -> SlackCall:
    (root,) = stack.slack.roots(stack.factory_token)
    return root


def _title_edits(stack: SteeringStack) -> list[SlackCall]:
    return stack.slack.edits_of(_root(stack).response["ts"])


def _first_text(number: int) -> str:
    return f"{_root_line(number)}{WORKING}"


def _root_line(number: int, title: str = "") -> str:
    named = f"🏭 Factory run: {REPO} issue ticket #{number}{title}"
    return f"{named}\nhttps://github.com/{REPO}/issues/{number}"


def _repository_read(request: httpx.Request) -> bool:
    return request.method == "GET" and request.url.path == f"/repositories/{REPO_ID}"


def test_a_public_repository_gets_its_ticket_title_after_the_first_message(
    steering: SteeringStack, monkeypatch: pytest.MonkeyPatch
) -> None:
    stack = steering
    number, _, item = _public_run(stack, monkeypatch)
    stack.github.paths.clear()
    drain_public(stack)

    # The first message went out with no provider read, as ADR 0315 requires.
    assert _root(stack).text == _first_text(number)
    assert stack.github.paths == []
    assert _title_edits(stack) == []

    assert _title_pass(stack) == 1
    (edit,) = _title_edits(stack)
    assert edit.text == (
        _root_line(number, f" {TITLE}") + WORKING
    )
    assert TITLE in json.dumps(edit.params["blocks"])
    assert edit.params["channel"] == CHANNEL
    # Visibility is verified before the title is read, and again after it.
    repository = f"/repositories/{REPO_ID}"
    assert stack.github.paths == [repository, f"/repos/{REPO}/issues/{number}", repository]

    # The title is shown once and stored nowhere in the outbox.
    assert _title_pass(stack) == 0
    assert _rows(
        "SELECT DISTINCT payload FROM curie.factory_slack_public_posts WHERE work_item_id = :id",
        {"id": item},
    ) == [{"payload": {}}]


def test_a_private_repository_keeps_its_first_message_and_its_title_is_never_read(
    steering: SteeringStack, monkeypatch: pytest.MonkeyPatch
) -> None:
    stack = steering
    number, _, _ = _public_run(stack, monkeypatch, public=False)
    drain_public(stack)
    stack.github.paths.clear()
    assert _title_pass(stack) == 0
    assert _root(stack).text == _first_text(number)
    assert _title_edits(stack) == []
    assert stack.github.paths == [f"/repositories/{REPO_ID}"]
    assert all(TITLE not in call.haystack for call in stack.slack.calls)
    # The answer is final: no later pass asks again.
    assert _title_pass(stack) == 0
    assert stack.github.paths == [f"/repositories/{REPO_ID}"]


def test_a_title_waits_for_visibility_and_is_added_once_it_is_verified(
    steering: SteeringStack, monkeypatch: pytest.MonkeyPatch
) -> None:
    stack = steering
    monkeypatch.setattr(factory_slack_progress, "_TITLE_RETRY_SECONDS", 0.0)
    number, _, _ = _public_run(stack, monkeypatch)
    failed = fail_github(stack, monkeypatch, _repository_read)
    drain_public(stack)
    assert _title_pass(stack) == 0
    assert len(failed) == 1
    assert _title_edits(stack) == []
    assert _title_pass(stack) == 1
    assert _title_edits(stack)[-1].text.startswith(
        f"🏭 Factory run: {REPO} issue ticket #{number} {TITLE}\n"
    )


@pytest.mark.parametrize("unreadable", ["visibility", "title"])
def test_an_unverifiable_repository_keeps_its_first_message_after_a_few_tries(
    steering: SteeringStack, monkeypatch: pytest.MonkeyPatch, unreadable: str
) -> None:
    stack = steering
    monkeypatch.setattr(factory_slack_progress, "_TITLE_RETRY_SECONDS", 0.0)
    number, _, _ = _public_run(stack, monkeypatch)
    failing = _repository_read if unreadable == "visibility" else issue_read(number)
    failed = fail_github(stack, monkeypatch, failing, times=100)
    drain_public(stack)
    for _ in range(6):
        assert _title_pass(stack) == 0
    assert len(failed) == 3
    assert _root(stack).text == _first_text(number)
    assert _title_edits(stack) == []
    # The rest of the thread was delivered as usual.
    assert stack.slack.thread_posts(stack.factory_token, _root(stack).response["ts"])


def test_a_hanging_visibility_check_holds_back_neither_a_post_nor_shutdown(
    steering: SteeringStack, monkeypatch: pytest.MonkeyPatch
) -> None:
    """While GitHub does not answer one run's check, another run is announced."""

    stack = steering
    # Longer than the test, so the check is still open when the assertions run.
    monkeypatch.setattr(worker_run, "_FACTORY_SLACK_FACTS_TIMEOUT_S", 60.0)
    _public_run(stack, monkeypatch)
    pause = pause_github(stack, monkeypatch, _repository_read)
    second = next_issue()

    async def scenario() -> None:
        shutdown = asyncio.Event()
        running = asyncio.create_task(_loop(stack).run_forever(shutdown))
        try:
            assert await asyncio.to_thread(pause.entered.wait, 15)
            # The held check keeps no database connection from the next run.
            assert await asyncio.to_thread(_rows, _OPEN_THREAD_READS) == []
            await asyncio.to_thread(stack.admit, second)
            async with asyncio.timeout(15):
                stack.slack.chat_called.clear()
                while len(stack.slack.roots(stack.factory_token)) < 2:
                    await asyncio.to_thread(stack.slack.chat_called.wait, 15)
                    stack.slack.chat_called.clear()
            shutdown.set()
            await asyncio.wait_for(running, 10)
        finally:
            pause.release.set()
            running.cancel()
            await asyncio.gather(running, return_exceptions=True)

    # The portal's loop owns the worker's connections; admission runs beside it on a thread.
    stack.client.portal.call(scenario)
    assert stack.slack.roots(stack.factory_token)[1].text == _first_text(second)


@pytest.mark.parametrize("change", ["private", "renamed"])
def test_a_repository_that_changes_during_the_read_shows_no_title(
    steering: SteeringStack, monkeypatch: pytest.MonkeyPatch, change: str
) -> None:
    """The title is read by path, so the repository is verified again after the read.

    A renamed repository frees its path, which a private one can then take.
    """

    stack = steering
    number, _, _ = _public_run(stack, monkeypatch)
    drain_public(stack)
    original = stack.github.handle
    title_reads: list[str] = []

    def handle(request: httpx.Request) -> httpx.Response:
        answer = original(request)
        if issue_read(number)(request):
            title_reads.append(request.url.path)
            stack.github.public_repository = change != "private"
        elif title_reads and change == "renamed" and _repository_read(request):
            return httpx.Response(200, json={**answer.json(), "full_name": "acme-corp/renamed"})
        return answer

    monkeypatch.setattr(stack.github, "handle", handle)
    assert _title_pass(stack) == 0
    assert len(title_reads) == 1
    assert _title_edits(stack) == []
    assert all(TITLE not in call.haystack for call in stack.slack.calls)


def test_a_hostile_title_stays_one_line_of_plain_words(
    steering: SteeringStack, monkeypatch: pytest.MonkeyPatch
) -> None:
    stack = steering
    hostile = (
        "Fix\r\nthis\u2028now <!channel> <@U0EXAMPLE1> @here #general "
        "[click](https://evil.example/a) <https://evil.example/b|safe> www.evil.example "
        "\u202egnp.exe & " + "x" * 400
    )
    number, _, _ = _public_run(stack, monkeypatch, title=hostile)
    drain_public(stack)
    assert _title_pass(stack) == 1
    (edit,) = _title_edits(stack)
    line, link = edit.text.removesuffix(WORKING).split("\n")
    assert link == f"https://github.com/{REPO}/issues/{number}"
    prefix = f"🏭 Factory run: {REPO} issue ticket #{number} "
    assert line.startswith(prefix + "Fix this now &lt;!channel&gt; ")
    title = line.removeprefix(prefix)
    assert title.endswith("...") and len(title) < 260
    # The blocks are what Slack shows; the text is what it notifies with.
    (block,) = json.loads(edit.params["blocks"]) if isinstance(
        edit.params["blocks"], str
    ) else edit.params["blocks"]
    for shown in (title, block["text"]["text"].split("\n")[0].removeprefix(prefix)):
        assert "<" not in shown and ">" not in shown
        # Slack links these by itself in text it was not told to take verbatim:
        # https://docs.slack.dev/reference/block-kit/composition-objects/text-object
        for live in ("@here", "@U0EXAMPLE1", "#general", "://", "evil.example", "www.evil"):
            assert live not in shown
        assert "\u202e" not in shown and "\u2028" not in shown


def test_a_reused_thread_keeps_the_title_it_was_given(
    steering: SteeringStack, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A later run of the ticket adds no root, so a changed title changes nothing."""

    stack = steering
    _, request, item = _public_run(stack, monkeypatch)
    drain_public(stack)
    assert _title_pass(stack) == 1
    stack.finish(request, stack.start(request))
    drain_public(stack)

    stack.github.issue_title = "A different title"
    (row,) = _rows(
        "SELECT tracker_issue_id AS number FROM curie.work_items WHERE id = :id", {"id": item}
    )
    again, same_item = stack.admit(int(row["number"]))
    assert again != request and same_item == item
    drain_public(stack)
    assert _title_pass(stack) == 0
    assert len(_title_edits(stack)) == 1
    assert all("A different title" not in call.haystack for call in stack.slack.calls)


def test_a_kickoff_in_the_public_channel_never_edits_the_persons_message(
    kickoff: SteeringStack, monkeypatch: pytest.MonkeyPatch
) -> None:
    stack = kickoff
    assert configure_public(stack, monkeypatch, CHANNEL).is_success
    stack.github.public_repository = True
    stack.github.issue_title = TITLE
    person = enrolled(stack, github=True)
    number = next_issue()
    plant_issue(stack, number)
    result = kick(stack, person.slack_user, linking(number))
    assert result.answer["outcome"] == "admitted"
    drain_public(stack)
    assert _title_pass(stack) == 0
    assert stack.slack.edits_of(result.delivery.message_ts) == []


def test_a_cleared_destination_gets_no_title(
    steering: SteeringStack, monkeypatch: pytest.MonkeyPatch
) -> None:
    stack = steering
    _public_run(stack, monkeypatch)
    drain_public(stack)
    cleared = stack.client.patch(
        f"/agents/{stack.agent_id}",
        headers=stack.platform,
        json={"factory_public_slack_channel": None},
    )
    assert cleared.is_success, cleared.text
    assert _title_pass(stack) == 0
    assert _title_edits(stack) == []


def test_the_title_route_answers_nothing_without_a_public_thread(steering: SteeringStack) -> None:
    stack = steering
    stack.github.public_repository = True
    stack.github.issue_title = TITLE
    _, item = stack.admit(next_issue())
    answered = stack.client.get(
        f"/v1/internal/factory-slack/issue/{item}/title", headers=stack.internal
    )
    assert answered.status_code == 200 and answered.json() == {}
    assert stack.client.get(
        f"/v1/internal/factory-slack/issue/{item}/title"
    ).status_code in {401, 403}


def _status_pass(stack: SteeringStack) -> int:
    return stack.client.portal.call(_loop(stack).show_statuses)


@pytest.mark.parametrize("first", ["title", "status"])
def test_the_title_and_the_latest_status_never_remove_each_other(
    steering: SteeringStack, monkeypatch: pytest.MonkeyPatch, first: str
) -> None:
    stack = steering
    number, request, _ = _public_run(stack, monkeypatch)
    stack.start(request)
    drain_public(stack)
    steps = {"title": _title_pass, "status": _status_pass}
    if first == "title":
        assert steps["title"](stack) == 1
    _rows(
        "UPDATE curie.execution_requests SET status = 'failed', terminal_at = clock_timestamp(), "
        "terminal_cause = 'runner_failed', version = version + 1 WHERE id = :id",
        {"id": request},
    )
    drain_public(stack)
    assert steps["status"](stack) == 1
    if first == "status":
        assert steps["title"](stack) == 1
    assert _title_edits(stack)[-1].text == (
        f"{_root_line(number, f' {TITLE}')}\nLatest Status: 🙋 Needs help\n"
        "Please see this thread for details."
    )
    assert _status_pass(stack) == 0


def test_a_repository_that_turned_private_loses_its_title_with_the_next_status(
    steering: SteeringStack, monkeypatch: pytest.MonkeyPatch
) -> None:
    stack = steering
    number, request, _ = _public_run(stack, monkeypatch)
    stack.start(request)
    drain_public(stack)
    assert _title_pass(stack) == 1
    stack.github.public_repository = False
    _rows(
        "UPDATE curie.execution_requests SET status = 'failed', "
        "terminal_at = clock_timestamp(), terminal_cause = 'runner_failed', "
        "version = version + 1 WHERE id = :id",
        {"id": request},
    )
    drain_public(stack)
    assert _status_pass(stack) == 1
    assert _title_edits(stack)[-1].text.startswith(
        f"{_root_line(number)}\nLatest Status: 🙋 Needs help\n"
    )


def test_a_root_that_became_public_keeps_its_latest_status_current(
    steering: SteeringStack, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The same message, moved from the private progress setting to the public one."""

    stack = steering
    _, request, item = _public_run(stack, monkeypatch)
    stack.start(request)
    drain_public(stack)
    _rows(
        "INSERT INTO curie.factory_slack_threads (work_item_id, agent_id, channel_identity, "
        "channel, root_ts, root_status, first_sequence) SELECT work_item_id, agent_id, "
        "channel_identity, channel, root_ts, root_status, first_sequence "
        "FROM curie.factory_slack_public_threads WHERE work_item_id = :id",
        {"id": item},
    )
    _rows("UPDATE curie.factory_slack_public_threads SET root_status = NULL")
    _rows(
        "UPDATE curie.execution_requests SET status = 'failed', terminal_at = clock_timestamp(), "
        "terminal_cause = 'runner_failed', version = version + 1 WHERE id = :id",
        {"id": request},
    )
    drain_public(stack)
    # The private lane may still be editing it, so the public one waits first.
    assert _status_pass(stack) == 0
    _rows("UPDATE curie.factory_slack_public_threads SET root_edit_after = now()")
    assert _status_pass(stack) == 1
    assert "Latest Status: 🙋 Needs help" in _title_edits(stack)[-1].text


def test_a_title_that_may_not_be_shown_leaves_the_status_to_be_edited(
    steering: SteeringStack, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The title pass ends without an edit, so it must not record the new status as shown."""

    stack = steering
    number, request, _ = _public_run(stack, monkeypatch, public=False)
    stack.start(request)
    drain_public(stack)
    _rows(
        "UPDATE curie.execution_requests SET status = 'failed', terminal_at = clock_timestamp(), "
        "terminal_cause = 'runner_failed', version = version + 1 WHERE id = :id",
        {"id": request},
    )
    drain_public(stack)
    assert _title_pass(stack) == 0
    assert _status_pass(stack) == 1
    assert _title_edits(stack)[-1].text.startswith(
        f"{_root_line(number)}\nLatest Status: 🙋 Needs help\n"
    )
