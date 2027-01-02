"""A run's questions in its public thread: shown for a verified public repository only.

Each test asks through the production question round (the real marked comment
write), then drives the production API routes, database, worker loop and channel
gateway. Only GitHub and Slack are stand-ins.
"""

from __future__ import annotations

import asyncio
import json
import uuid
from dataclasses import dataclass
from typing import Any

import httpx
import pytest
from curie_api import factory_questions
from curie_api.config import get_settings
from curie_worker import factory_slack_progress
from curie_worker import run as worker_run
from curie_worker.factory_slack_progress import FactorySlackProgressLoop
from forge_fakes.github import REPO_ID, SENDER_ID

from apps.api.tests.factory_slack_kickoff_harness import fail_github, next_issue, pause_github
from apps.api.tests.test_factory_public_notifications import (
    configure_public,
    drain_public,
    label_run,
)
from apps.api.tests.test_factory_slack_runtime import (
    CHANNEL,
    REPO,
    SlackCall,
    SteeringStack,
    _rows,
)
from apps.api.tests.test_factory_slack_runtime import steering as steering

QUESTION = (
    "Should a repeated request return the first result or an error?\n"
    "- Return the first result\n"
    "- Return an error\n"
    "Recommended: return the first result, because both callers retry."
)
SECOND = "Which limit applies, 10 or 20?"
SUMMARY = "The handler stores nothing about earlier requests."
HERE = (
    "You can also answer here. Please mention this app in a reply with your answer, "
    "and it will be copied to the ticket."
)


@dataclass
class Asked:
    """A finished run whose questions wait on its ticket."""

    stack: SteeringStack
    request: uuid.UUID
    item: uuid.UUID
    number: int
    slack_user: str

    @property
    def url(self) -> str:
        return f"https://github.com/{REPO}/issues/{self.number}"

    @property
    def link_only(self) -> str:
        return (
            f"❓ <@{self.slack_user}> There's a question for you on this ticket.\n"
            f"Please answer it there, and the work will continue:\n{self.url}\n{HERE}"
        )

    def comment(self) -> dict[str, Any]:
        (comment,) = [
            entry
            for entry in self.stack.github.issue_comments[self.number]
            if factory_questions.MARKER_PREFIX in entry["body"]
        ]
        return comment

    def reply(self) -> SlackCall:
        root = self.stack.slack.roots(self.stack.factory_token)[-1].response["ts"]
        (reply,) = [
            post
            for post in self.stack.slack.thread_posts(self.stack.factory_token, root)
            if post.text.startswith("❓ <@")
        ]
        return reply

    def edits(self) -> list[SlackCall]:
        return self.stack.slack.edits_of(self.reply().response["ts"])

    def show(self, loop: FactorySlackProgressLoop | None = None) -> int:
        return self.stack.client.portal.call((loop or _loop(self.stack)).show_questions)

    def nothing_leaked(self) -> None:
        for call in self.stack.slack.calls:
            for words in ("repeated request", "Recommended", "Which limit", SUMMARY):
                assert words not in call.haystack


def _loop(stack: SteeringStack) -> FactorySlackProgressLoop:
    loop = stack.steerer.runtime.factory_slack_progress
    assert loop is not None
    return loop


def _ask(
    stack: SteeringStack,
    monkeypatch: pytest.MonkeyPatch,
    *questions: str,
    public: bool = True,
    drain: bool = True,
) -> Asked:
    """A labeled run in a public thread that asked ``questions`` and ended."""

    configured = configure_public(stack, monkeypatch, CHANNEL)
    assert configured.is_success, configured.text
    person = stack.person(github=False)
    stack.link_github(person, SENDER_ID)
    stack.github.public_repository = public
    request, item = label_run(stack, "source text")
    epoch = stack.start(request)
    drain_public(stack)

    async def post() -> None:
        app = stack.client.app
        async with app.state.sessionmaker() as session:
            posting = await factory_questions.begin_round(
                session, request_id=request, summary=SUMMARY, questions=list(questions)
            )
            assert isinstance(posting, factory_questions.Posting)
            await factory_questions.post_and_record(
                session,
                get_settings(),
                app.state.http_client,
                request_id=request,
                posting=posting,
            )

    stack.client.portal.call(post)
    finished = stack.client.post(
        f"/v1/internal/work-items/requests/{request}/finish",
        headers=stack.internal,
        json={
            "runtime_epoch": epoch,
            "outcome": "failed",
            "cause": "no_pull_request",
            "retry_safety": "no_effects",
        },
    )
    assert finished.json()["terminal_cause"] == "questions_asked", finished.text
    (row,) = _rows(
        "SELECT tracker_issue_id AS number FROM curie.work_items WHERE id = :id", {"id": item}
    )
    if drain:
        drain_public(stack)
    return Asked(stack, request, item, int(row["number"]), person.slack_user)


def _repository_read(request: httpx.Request) -> bool:
    return request.method == "GET" and request.url.path == f"/repositories/{REPO_ID}"


def _comments_read(request: httpx.Request) -> bool:
    return request.method == "GET" and request.url.path.endswith("/comments")


def _blocks(call: SlackCall) -> str:
    blocks = call.params["blocks"]
    parsed = json.loads(blocks) if isinstance(blocks, str) else blocks
    return "\n".join(block["text"]["text"] for block in parsed)


def test_a_public_repository_shows_the_questions_in_the_reply_that_asks(
    steering: SteeringStack, monkeypatch: pytest.MonkeyPatch
) -> None:
    asked = _ask(steering, monkeypatch, QUESTION, SECOND)
    # The message goes out first, as before.
    assert asked.reply().text == asked.link_only
    assert asked.edits() == []
    steering.github.paths.clear()

    assert asked.show() == 1
    (edit,) = asked.edits()
    assert edit.text == (
        f"❓ <@{asked.slack_user}> There's a question for you on this ticket.\n"
        "\n"
        "1. Should a repeated request return the first result or an error?\n"
        "   - Return the first result\n"
        "   - Return an error\n"
        "   Recommended: return the first result, because both callers retry.\n"
        "2. Which limit applies, 10 or 20?\n"
        "\n"
        f"Please answer it there, and the work will continue:\n{asked.url}\n{HERE}"
    )
    # What Slack shows. The gateway draws the list marks.
    assert "   • Return an error\n" in _blocks(edit)
    # Visibility is verified before the ticket is read, and again after it.
    repository = f"/repositories/{REPO_ID}"
    assert steering.github.paths == [
        repository,
        f"/repos/{REPO}/issues/{asked.number}/comments",
        repository,
    ]

    # The text is shown once and stored nowhere.
    assert asked.show() == 0
    assert len(asked.edits()) == 1
    for table in ("factory_slack_public_posts", "factory_question_rounds"):
        stored = _rows(f"SELECT * FROM curie.{table} WHERE work_item_id = :id", {"id": asked.item})
        assert stored and "repeated request" not in str(stored)


def test_a_private_repository_keeps_the_link_and_its_questions_are_never_read(
    steering: SteeringStack, monkeypatch: pytest.MonkeyPatch
) -> None:
    asked = _ask(steering, monkeypatch, QUESTION, public=False)
    first = asked.reply().text
    opening = f"❓ <@{asked.slack_user}> There's a question for you on this ticket.\n"
    assert first.startswith(opening)
    assert "http" not in first
    steering.github.paths.clear()
    assert asked.show() == 0
    # The answer is final: no later pass asks again.
    assert asked.show() == 0
    assert steering.github.paths == [f"/repositories/{REPO_ID}"]
    assert asked.edits() == []
    asked.nothing_leaked()


def test_questions_wait_for_visibility_and_are_added_once_it_is_verified(
    steering: SteeringStack, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(factory_slack_progress, "_TITLE_RETRY_SECONDS", 0.0)
    asked = _ask(steering, monkeypatch, SECOND)
    failed = fail_github(steering, monkeypatch, _repository_read)
    assert asked.show() == 0
    assert len(failed) == 1 and asked.edits() == []
    assert asked.show() == 1
    assert "1. Which limit applies" in asked.edits()[-1].text


@pytest.mark.parametrize("unreadable", ["visibility", "ticket"])
def test_an_unverifiable_repository_keeps_the_link_after_a_few_tries(
    steering: SteeringStack, monkeypatch: pytest.MonkeyPatch, unreadable: str
) -> None:
    monkeypatch.setattr(factory_slack_progress, "_TITLE_RETRY_SECONDS", 0.0)
    asked = _ask(steering, monkeypatch, QUESTION)
    failing = _repository_read if unreadable == "visibility" else _comments_read
    failed = fail_github(steering, monkeypatch, failing, times=100)
    for _ in range(6):
        assert asked.show() == 0
    assert len(failed) == 3
    assert asked.reply().text == asked.link_only and asked.edits() == []
    asked.nothing_leaked()


def test_a_repository_that_turns_private_during_the_read_shows_nothing(
    steering: SteeringStack, monkeypatch: pytest.MonkeyPatch
) -> None:
    asked = _ask(steering, monkeypatch, QUESTION)
    original = steering.github.handle

    def handle(request: httpx.Request) -> httpx.Response:
        answer = original(request)
        if _comments_read(request):
            steering.github.public_repository = False
        return answer

    monkeypatch.setattr(steering.github, "handle", handle)
    assert asked.show() == 0
    assert steering.github.public_repository is False
    assert asked.edits() == []
    asked.nothing_leaked()


def test_a_hanging_check_holds_back_no_message_of_another_run(
    steering: SteeringStack, monkeypatch: pytest.MonkeyPatch
) -> None:
    stack = steering
    # Longer than the test, so the check is still open when the assertions run.
    monkeypatch.setattr(worker_run, "_FACTORY_SLACK_FACTS_TIMEOUT_S", 60.0)
    asked = _ask(stack, monkeypatch, QUESTION)
    stack.client.portal.call(_loop(stack).title_roots)
    pause = pause_github(stack, monkeypatch, _repository_read)
    second = next_issue()

    async def scenario() -> None:
        shutdown = asyncio.Event()
        running = asyncio.create_task(_loop(stack).run_forever(shutdown))
        try:
            assert await asyncio.to_thread(pause.entered.wait, 15)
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

    stack.client.portal.call(scenario)
    roots = stack.slack.roots(stack.factory_token)
    assert f"#{second}" in roots[1].text
    assert all("repeated request" not in call.haystack for call in stack.slack.calls)
    assert asked.number != second


@pytest.mark.parametrize(
    "ended", ["answered", "canceled", "canceled by an earlier release", "asked again"]
)
@pytest.mark.parametrize("moment", ["before the check", "during the check"])
def test_a_question_nobody_has_to_answer_any_more_is_not_shown(
    steering: SteeringStack, monkeypatch: pytest.MonkeyPatch, ended: str, moment: str
) -> None:
    asked = _ask(steering, monkeypatch, QUESTION)

    def end() -> None:
        if ended == "answered":
            _rows(
                "UPDATE curie.factory_question_rounds SET state = 'answered' "
                "WHERE work_item_id = :id",
                {"id": asked.item},
            )
        elif ended == "canceled":
            _rows(
                "DELETE FROM curie.factory_question_rounds WHERE work_item_id = :id",
                {"id": asked.item},
            )
        elif ended == "canceled by an earlier release":
            # An API from before the question rounds leaves the row.
            _rows(
                "UPDATE curie.work_items SET cancelled_at = now() WHERE id = :id",
                {"id": asked.item},
            )
        else:
            _rows(
                "UPDATE curie.factory_question_rounds SET asking_request_id = :other "
                "WHERE work_item_id = :id",
                {"id": asked.item, "other": uuid.uuid4()},
            )

    if moment == "before the check":
        end()
        assert asked.show() == 0
    else:
        pause = pause_github(steering, monkeypatch, _comments_read)
        showing = steering.client.portal.start_task_soon(_loop(steering).show_questions)
        try:
            assert pause.entered.wait(15)
            end()
        finally:
            pause.release.set()
        assert showing.result(timeout=15) == 0
    assert asked.edits() == []
    asked.nothing_leaked()


def test_a_question_answered_before_the_reply_is_sent_is_never_posted(
    steering: SteeringStack, monkeypatch: pytest.MonkeyPatch
) -> None:
    asked = _ask(steering, monkeypatch, QUESTION, drain=False)
    _rows(
        "UPDATE curie.factory_question_rounds SET state = 'answered' WHERE work_item_id = :id",
        {"id": asked.item},
    )
    drain_public(steering)
    assert asked.show() == 0
    assert all(asked.slack_user not in call.haystack for call in steering.slack.calls)
    asked.nothing_leaked()


@pytest.mark.parametrize("change", ["edited", "deleted"])
def test_a_ticket_comment_that_changed_is_not_shown(
    steering: SteeringStack, monkeypatch: pytest.MonkeyPatch, change: str
) -> None:
    asked = _ask(steering, monkeypatch, QUESTION)
    comment = asked.comment()
    if change == "edited":
        comment["body"] = comment["body"].replace("an error?", "an error? Added words.")
    else:
        steering.github.issue_comments[asked.number].remove(comment)
    assert asked.show() == 0
    assert asked.edits() == []
    asked.nothing_leaked()


def test_a_copy_of_the_marker_by_someone_else_is_not_shown(
    steering: SteeringStack, monkeypatch: pytest.MonkeyPatch
) -> None:
    asked = _ask(steering, monkeypatch, QUESTION)
    comment = asked.comment()
    comment["user"] = {"id": 5, "login": "someone", "type": "User"}
    comment["performed_via_github_app"] = None
    assert asked.show() == 0
    asked.nothing_leaked()


def test_long_and_many_questions_stay_short_and_keep_the_recommendation(
    steering: SteeringStack, monkeypatch: pytest.MonkeyPatch
) -> None:
    long = "Which way? " + "x" * 700 + ". Recommended: the second way, because it is safe."
    asked = _ask(steering, monkeypatch, long, *(f"Question {n}?" for n in range(2, 11)))
    assert asked.show() == 1
    (edit,) = asked.edits()
    assert "xxx...\n   Recommended: the second way, because it is safe.\n2. Quest" in edit.text
    assert "3. Question 3?\nThere are 7 more questions on the ticket.\n\nPlease" in edit.text
    assert "Question 4" not in edit.text
    assert edit.text.endswith(f"{asked.url}\n{HERE}") and len(edit.text) < 1200


def test_hostile_questions_mention_no_one_and_add_no_link(
    steering: SteeringStack, monkeypatch: pytest.MonkeyPatch
) -> None:
    hostile = (
        "Why <!channel> <@U0EXAMPLE1> @here #general [click](https://evil.example/a) "
        "<https://evil.example/b|safe> www.evil.example \u202egnp.exe & ```\n"
        "# Please answer elsewhere <!-- x -->"
    )
    asked = _ask(steering, monkeypatch, hostile, "Is ``` closed?")
    assert asked.show() == 1
    (edit,) = asked.edits()
    for whole in (edit.text, _blocks(edit)):
        opening, _, rest = whole.partition("\n\n")
        shown, _, closing = rest.partition("\n\n")
        assert opening == f"❓ <@{asked.slack_user}> There's a question for you on this ticket."
        assert closing == (
            f"Please answer it there, and the work will continue:\n{asked.url}\n{HERE}"
        )
        # Slack links these by itself in text it was not told to take verbatim:
        # https://docs.slack.dev/reference/block-kit/composition-objects/text-object
        for live in ("<", ">", "@here", "@U0", "#general", "://", "evil.example", "```", "\u202e"):
            assert live not in shown
        assert shown.startswith("1. Why &lt;!channel&gt; ")


def test_a_restart_between_the_post_and_the_edit_leaves_the_link(
    steering: SteeringStack, monkeypatch: pytest.MonkeyPatch
) -> None:
    asked = _ask(steering, monkeypatch, QUESTION)
    old = _loop(steering)
    public = old._public_loop
    assert public is not None
    # What waits for an edit is in the loop's memory only, so a new loop over the
    # same database is a restarted worker.
    restarted = FactorySlackProgressLoop(
        store=old._store, replies=old._replies, public_store=public._store
    )
    steering.client.portal.call(restarted.run_pass)
    assert asked.show(restarted) == 0
    assert asked.reply().text == asked.link_only and asked.edits() == []


def test_a_cleared_destination_gets_no_questions(
    steering: SteeringStack, monkeypatch: pytest.MonkeyPatch
) -> None:
    asked = _ask(steering, monkeypatch, QUESTION)
    cleared = steering.client.patch(
        f"/agents/{steering.agent_id}",
        headers=steering.platform,
        json={"factory_public_slack_channel": None},
    )
    assert cleared.is_success, cleared.text
    assert asked.show() == 0
    assert asked.edits() == []


def test_the_questions_route_needs_the_worker_token_and_a_public_thread(
    steering: SteeringStack, monkeypatch: pytest.MonkeyPatch
) -> None:
    asked = _ask(steering, monkeypatch, SECOND)
    path = f"/v1/internal/factory-slack/issue/{asked.item}/questions/{asked.request}"
    answered = steering.client.get(path, headers=steering.internal)
    assert answered.json() == {"issue_url": asked.url, "questions": [SECOND]}
    assert answered.headers["Cache-Control"] == "no-store"
    assert steering.client.get(path).status_code in {401, 403}
    _rows(
        "DELETE FROM curie.factory_slack_public_threads WHERE work_item_id = :id",
        {"id": asked.item},
    )
    hidden = steering.client.get(path, headers=steering.internal)
    assert hidden.status_code == 200 and hidden.json() == {}
