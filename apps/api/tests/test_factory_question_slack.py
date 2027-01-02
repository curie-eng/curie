"""The run's questions answered in its Slack thread (ADR 0304 decision 3).

The round is reached the production way, as in ``test_github_answer_intake``: a
labelled issue admitted by a signed webhook, its request started, the questions
asked over HTTP and written by the real GitHub marked-comment write into
``forge_fakes.github.IssueCommentsAPI``, and the asking request finished. Each
Slack reply is one delivery to the steer route's handler
(``factory_slack.steer``) with a receipt whose sender evidence the dispatcher's
own reader builds from an ``app_mention`` event
(https://docs.slack.dev/reference/events/app_mention). The thread and the
identity rows are the ones the progress lane and the identity admin routes
leave. GitHub is faked only at its HTTP seam.
"""

# ruff: noqa: F811  (the shared fixtures are imported, then requested)

from __future__ import annotations

import asyncio
import itertools
import time
import uuid
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from typing import Any

import factory_run_support as tr
import httpx
import pytest
from curie_api import factory_questions
from curie_api.config import get_settings
from curie_api.factory_question_slack import answer_text, compose_copy
from curie_api.factory_slack import GITHUB_HOST_KIND, CodeHostUnavailable, steer
from curie_api.identity.service import find_or_create_namespace
from curie_api.models import (
    DEFAULT_TENANT_ID,
    ChannelIdentity,
    IdentityLink,
    Principal,
    ProviderInstallation,
)
from curie_api.schemas.workitems import FactorySlackSteerIn
from curie_channel_gateway.slack.identity import slack_evidence
from forge_fakes.github import APP_BOT_USER, LABEL, REPO, PlantedIssue
from forge_fakes.github_comments import _rows, comments  # noqa: F401  (fixture)
from sqlalchemy.ext.asyncio import AsyncSession
from test_factory_question_ending import _requests, _round_row, _status_body, _take_over
from test_factory_slack_runtime import (
    _ISSUES,
    SteeringStack,
    steering,  # noqa: F401  (fixture)
)
from test_factory_terminus import _reconcile
from test_github_answer_intake import (
    READER,
    WRITER,
    World,
    _code,
    _deliver,
    _ids,
    _outstanding,
    _poll,
    _running,
    world,  # noqa: F401  (fixture)
)

CHANNEL = "C0EXAMPLE4"
BOT_USER = "U0ANSWERBOT"
SECOND_WRITER = {"id": 7110, "login": "second-writer", "type": "User"}
TEXT = "Replace the rows on a re-run."
# What steering answers in this thread while the run has no pull request.
TODAY = "lineage_closed"
_N = itertools.count(1)


@dataclass
class Reply:
    """One Slack message, which can be delivered more than once."""

    user: str
    text: str
    message_ts: str


@dataclass
class Thread:
    world: World
    job: tr._Run
    number: int
    team: str
    identity: str
    root_ts: str
    # What an HTTP hook does to one GitHub request, or None to answer it as usual.
    hook: Callable[[httpx.Request], Awaitable[httpx.Response | None]] | None = None
    users: dict[str, str] = field(default_factory=dict)

    def call[T](self, work: Callable[[AsyncSession], Awaitable[T]]) -> T:
        async def go() -> T:
            async with self.world.client.app.state.sessionmaker() as session:
                return await work(session)

        result: T = self.world.client.portal.call(go)
        return result

    def person(self, *accounts: dict[str, Any], slack: bool = True) -> str:
        """A person with a Slack link (unless ``slack`` is False) and GitHub links."""

        slack_user = f"U0ANS{next(_N):04d}"

        async def go(session: AsyncSession) -> None:
            principal = Principal(
                tenant_id=DEFAULT_TENANT_ID,
                idp_subject=f"acme-person-{uuid.uuid4().hex}",
                type="human",
            )
            session.add(principal)
            await session.flush()
            host = self.job.issue.host
            links = [("github", host, GITHUB_HOST_KIND, str(a["id"])) for a in accounts]
            if slack:
                links.append(("slack", self.team, "slack_workspace", slack_user))
            for provider, key, kind, native_id in links:
                namespace = await find_or_create_namespace(
                    session,
                    tenant_id=DEFAULT_TENANT_ID,
                    provider=provider,
                    authority="" if provider == "slack" else key,
                    kind=kind,
                    key=key,
                )
                session.add(
                    IdentityLink(
                        tenant_id=DEFAULT_TENANT_ID,
                        identity_namespace_id=namespace.id,
                        provider_native_id=native_id,
                        principal_id=principal.id,
                        created_by_principal_id=principal.id,
                        verification_source="admin_mapped",
                    )
                )
            await session.commit()

        self.call(go)
        return slack_user

    def write(self, user: str, text: str = TEXT, *, after: float = 5.0) -> Reply:
        """A message ``after`` seconds after the question on the tracker's clock."""

        row = _round_row(self.job.work_item_id)
        fence = self.world.github.clock if row is None else row["answer_after"]
        assert fence is not None
        # Whole seconds, rounded down as the question's own second is.
        return Reply(user, text, f"{int(fence.timestamp() + after)}.{next(_N):06d}")

    def data(self, reply: Reply) -> FactorySlackSteerIn:
        delivery_id = f"Ev0ANS{uuid.uuid4().hex[:10].upper()}"
        event = {
            "type": "app_mention",
            "channel": CHANNEL,
            "text": f"<@{BOT_USER}> {reply.text}",
            "ts": reply.message_ts,
            "thread_ts": self.root_ts,
            "team": self.team,
            "user": reply.user,
            "user_team": self.team,
        }
        evidence = slack_evidence(
            {
                "type": "event_callback",
                "event_id": delivery_id,
                "team_id": self.team,
                "is_ext_shared_channel": False,
                "event": event,
            }
        )
        return FactorySlackSteerIn(
            delivery_id=delivery_id,
            channel_identity=self.identity,
            channel=CHANNEL,
            root_ts=self.root_ts,
            author=reply.user,
            receipt={
                "version": 1,
                "delivery_id": delivery_id,
                "channel_identity": self.identity,
                "channel": CHANNEL,
                "root_ts": self.root_ts,
                "message_ts": reply.message_ts,
                "user_id": reply.user,
                "body": event["text"],
                "evidence": evidence,
            },
        )

    def deliver(self, *data: FactorySlackSteerIn) -> list[dict[str, Any]]:
        """Every delivery at once, each on its own session."""

        async def handle(request: httpx.Request) -> httpx.Response:
            if self.hook is not None:
                answered = await self.hook(request)
                if answered is not None:
                    return answered
            # Let the other deliveries reach their own reads.
            await asyncio.sleep(0)
            return await self.world.github.handle_async(request)

        async def one(client: httpx.AsyncClient, item: FactorySlackSteerIn) -> dict[str, Any]:
            async with self.world.client.app.state.sessionmaker() as session:
                answer = await steer(session, item, settings=get_settings(), client=client)
                return answer.model_dump(exclude_none=True)

        async def go() -> list[dict[str, Any]]:
            async with httpx.AsyncClient(transport=httpx.MockTransport(handle)) as client:
                return list(await asyncio.gather(*(one(client, item) for item in data)))

        return self.world.client.portal.call(go)

    def answer(self, user: str, text: str = TEXT, **write: Any) -> dict[str, Any]:
        (result,) = self.deliver(self.data(self.write(user, text, **write)))
        return result

    def copies(self) -> list[dict[str, Any]]:
        """The answer comments the factory's App wrote on the ticket."""

        return [
            comment
            for comment in self.world.github.on_issue(self.number)
            if comment["user"] == APP_BOT_USER and "Answer from Slack" in comment["body"]
        ]

    def receipts(self) -> dict[str, tuple[str, uuid.UUID | None]]:
        rows = _rows(
            "SELECT comment_key, outcome, request_id FROM curie.factory_answer_receipts "
            "WHERE work_item_id = :id",
            {"id": self.job.work_item_id},
        )
        return {
            key if key.isdigit() else "slack": (row["outcome"], row["request_id"])
            for row in rows
            for key in [row["comment_key"]]
        }

    def still_asks(self) -> None:
        """Nothing started, and the round still waits for an answer."""

        assert _ids(self.job) == [self.job.request_id]
        assert self.receipts() == {}
        row = _round_row(self.job.work_item_id)
        assert row is not None and row["state"] == "outstanding", row


def _map(world: World, job: tr._Run, number: int, *, public: bool = False) -> Thread:
    """The run's posted Slack root, and the Slack app that received the mention."""

    tag = uuid.uuid4().hex[:8]
    root_ts = f"1700000000.{next(_N):06d}"
    thread = Thread(world, job, number, f"T0ANS{tag.upper()}", f"factory-answers-{tag}", root_ts)

    async def receiving(session: AsyncSession) -> None:
        installation = ProviderInstallation(
            tenant_id=DEFAULT_TENANT_ID, provider="slack", external_account_id=thread.team
        )
        session.add(installation)
        await session.flush()
        session.add(
            ChannelIdentity(
                tenant_id=DEFAULT_TENANT_ID,
                provider="slack",
                name=thread.identity,
                provider_installation_id=installation.id,
            )
        )
        await session.commit()

    thread.call(receiving)
    world.github.grant(SECOND_WRITER, "write")
    table = "factory_slack_public_threads" if public else "factory_slack_threads"
    tr._exec(
        f"INSERT INTO curie.{table} "
        "(work_item_id, agent_id, channel_identity, channel, root_ts, first_sequence, origin) "
        "SELECT id, agent_id, :identity, :channel, :root, 1, 'configured' "
        "FROM curie.work_items WHERE id = :item",
        {
            "item": job.work_item_id,
            "identity": thread.identity,
            "channel": CHANNEL,
            "root": root_ts,
        },
    )
    return thread


def _asked(world: World, number: int, *, public: bool = False) -> Thread:
    return _map(world, _outstanding(world, number), number, public=public)


def test_a_reply_is_copied_to_the_ticket_and_starts_the_run_once(world: World) -> None:
    thread = _asked(world, 6601)
    writer = thread.person(WRITER)
    reply = thread.write(writer)

    (answer,) = thread.deliver(thread.data(reply))

    assert (answer["outcome"], answer["replayed"]) == ("answer_received", False), answer
    (copy,) = thread.copies()
    assert copy["body"].startswith(
        "### Answer from Slack (round 1 of 3)\n\n"
        f"**{WRITER['login']}** answered the factory's questions in this run's Slack thread:\n\n"
        f"> {TEXT}\n"
    )
    expected = factory_questions.answer_request_id(thread.job.issue, str(copy["id"]))
    assert _ids(thread.job) == [thread.job.request_id, expected]
    # The person started it, exactly as a ticket comment of theirs does.
    (created,) = _rows(
        "SELECT status, requester FROM curie.execution_requests WHERE id = :id", {"id": expected}
    )
    assert created == {
        "status": "waiting",
        "requester": f"github:{WRITER['id']}:{WRITER['login']}",
    }
    assert thread.receipts() == {
        str(copy["id"]): ("admitted", expected),
        "slack": ("admitted", expected),
    }
    assert TEXT not in str(_round_row(thread.job.work_item_id))

    # The same event again, and an edit of the same message: the first outcome.
    edited = Reply(writer, "Do something else instead.", reply.message_ts)
    for again in thread.deliver(thread.data(reply), thread.data(edited)):
        assert (again["outcome"], again["replayed"]) == ("answer_received", True), again
    assert thread.copies() == [copy]

    # GitHub reports the copy to the factory, by both doors: nothing more starts.
    result = _deliver(world, "webhook", copy, 6601)
    assert result is not None and result["status"] == "factory_duplicate", result
    _poll(world)
    assert _ids(thread.job) == [thread.job.request_id, expected]

    # The ticket says that the answer arrived.
    _reconcile()
    assert factory_questions.ANSWER_RECEIVED_LINE in _status_body(world.sink, expected)


def test_the_restarted_run_reads_the_answer_on_the_ticket(world: World) -> None:
    thread = _asked(world, 6602)
    thread.answer(thread.person(WRITER), "Use the *second* table.")
    revision = _ids(thread.job)[-1]

    job = _take_over(thread.job, revision)

    read = world.client.post(
        "/work-items/issue-read", headers={"X-Curie-Issue-Read": job.capability}
    )
    assert read.status_code == 200, read.text
    ticket = read.json()["ticket"]
    question = ticket.index("### Questions from the factory (round 1 of 3)")
    assert ticket.index(f"**{WRITER['login']}** answered the factory's questions") > question
    assert "> Use the *second* table." in ticket


def test_only_a_linked_person_who_may_answer_on_the_ticket_answers_in_slack(world: World) -> None:
    thread = _asked(world, 6603)
    refusals = {
        "sender_unverified": thread.person({"id": 7200, "login": "zero"}, slack=False),
        "code_host_identity_missing": thread.person(),
        "code_host_identity_ambiguous": thread.person(
            {"id": 7201, "login": "one"}, {"id": 7202, "login": "two"}
        ),
        "answer_not_authorized": thread.person(READER),
    }
    for reason, user in refusals.items():
        answer = thread.answer(user)
        assert (answer["outcome"], answer.get("reason")) == ("answer_refused", reason), answer
        assert answer["ticket_url"].endswith(f"/{REPO}/issues/6603")
    assert thread.copies() == []
    thread.still_asks()

    # A person who may answer still can.
    assert thread.answer(thread.person(WRITER))["outcome"] == "answer_received"


@pytest.mark.parametrize(
    ("planted", "reason"),
    [
        (PlantedIssue(state="closed", labels=[LABEL]), "ticket_closed"),
        (PlantedIssue(labels=[]), "trigger_label_absent"),
    ],
    ids=["closed", "unlabelled"],
)
def test_an_answer_needs_the_open_labelled_ticket(
    world: World, planted: PlantedIssue, reason: str
) -> None:
    number = 6604 if reason == "ticket_closed" else 6605
    thread = _asked(world, number)
    world.github.planted_issues[number] = planted

    answer = thread.answer(thread.person(WRITER))

    assert (answer["outcome"], answer["reason"]) == ("answer_refused", reason), answer
    assert thread.copies() == []
    thread.still_asks()


def test_a_public_thread_gets_no_link_and_an_empty_reply_is_told(world: World) -> None:
    thread = _asked(world, 6606, public=True)
    writer = thread.person(WRITER)

    answer = thread.answer(writer, "")

    assert answer == {"outcome": "answer_refused", "reason": "empty", "replayed": False}
    long = thread.answer(writer, "x" * factory_questions.RENDERED_MAX_CHARS)
    assert long == {"outcome": "answer_refused", "reason": "too_long", "replayed": False}
    assert thread.copies() == []
    thread.still_asks()
    assert thread.answer(writer)["outcome"] == "answer_received"


@pytest.mark.parametrize("stored", [False, True], ids=["refused", "response_lost"])
def test_a_failed_copy_starts_nothing(world: World, stored: bool) -> None:
    number = 6608 if stored else 6607
    thread = _asked(world, number)
    writer = thread.person(WRITER)
    reply = thread.write(writer)

    async def refuse(request: httpx.Request) -> httpx.Response | None:
        if request.method != "POST" or not request.url.path.endswith(f"/{number}/comments"):
            return None
        return httpx.Response(403, json={"message": "Resource not accessible by integration"})

    if stored:
        world.github.store_then_fail = 502
    else:
        thread.hook = refuse

    (answer,) = thread.deliver(thread.data(reply))

    assert (answer["outcome"], answer["reason"]) == ("answer_refused", "not_copied"), answer
    thread.still_asks()
    assert len(thread.copies()) == int(stored)
    if stored:
        # The factory's own comment is no answer when GitHub reports it.
        result = _deliver(world, "webhook", thread.copies()[0], number)
        assert _code(result) == "answer_from_bot", result
        _poll(world)
        thread.still_asks()

    # The same message, delivered again once GitHub works, uses the comment it
    # already wrote.
    thread.hook = None
    (again,) = thread.deliver(thread.data(reply))
    assert (again["outcome"], again["replayed"]) == ("answer_received", False), again
    assert len(thread.copies()) == 1
    assert len(_ids(thread.job)) == 2


def test_an_unreadable_permission_is_retried_with_nothing_written(world: World) -> None:
    thread = _asked(world, 6609)
    writer = thread.person(WRITER)
    reply = thread.write(writer)

    async def fail(request: httpx.Request) -> httpx.Response | None:
        if request.url.path.endswith("/permission"):
            return httpx.Response(502, json={"message": "Server Error"})
        return None

    thread.hook = fail
    with pytest.raises(CodeHostUnavailable):
        thread.deliver(thread.data(reply))
    assert thread.copies() == []
    thread.still_asks()

    thread.hook = None
    (answer,) = thread.deliver(thread.data(reply))
    assert answer["outcome"] == "answer_received", answer


def test_one_message_delivered_twice_at_once_is_one_answer(world: World) -> None:
    thread = _asked(world, 6610)
    reply = thread.write(thread.person(WRITER))

    answers = thread.deliver(*(thread.data(reply) for _ in range(4)))

    assert [answer["outcome"] for answer in answers] == ["answer_received"] * 4, answers
    assert sorted(answer["replayed"] for answer in answers) == [False, True, True, True]
    assert len(thread.copies()) == 1
    assert len(_ids(thread.job)) == 2


def test_two_people_answering_at_once_start_one_attempt_that_reads_both(world: World) -> None:
    thread = _asked(world, 6611)
    first = thread.data(thread.write(thread.person(WRITER), "Replace them."))
    second = thread.data(thread.write(thread.person(SECOND_WRITER), "And log the count."))

    answers = thread.deliver(first, second)

    assert [answer["outcome"] for answer in answers] == ["answer_received"] * 2, answers
    assert len(thread.copies()) == 2
    assert len(_ids(thread.job)) == 2


@pytest.mark.parametrize("ticket_first", [True, False], ids=["ticket_first", "slack_first"])
def test_a_ticket_answer_and_a_slack_answer_start_one_attempt(
    world: World, ticket_first: bool
) -> None:
    number = 6612 if ticket_first else 6613
    thread = _asked(world, number)
    writer = thread.person(SECOND_WRITER)
    data = thread.data(thread.write(writer))

    def on_ticket() -> None:
        comment = world.github.add_comment(number, "Replace them.", user=WRITER)
        result = _deliver(world, "webhook", comment, number)
        expected = "factory_admitted" if ticket_first else "factory_coalesced"
        assert result is not None and result["status"] == expected, result

    if ticket_first:
        on_ticket()
    (answer,) = thread.deliver(data)
    if not ticket_first:
        on_ticket()

    assert (answer["outcome"], answer["replayed"]) == ("answer_received", False), answer
    assert len(_ids(thread.job)) == 2


def test_a_ticket_answer_made_during_the_copy_still_starts_one_attempt(world: World) -> None:
    """The webhook admits the ticket's answer after the Slack answer was accepted
    for the round and before its copy is on the ticket."""

    thread = _asked(world, 6614)
    data = thread.data(thread.write(thread.person(SECOND_WRITER)))
    comment = world.github.add_comment(6614, "Replace them.", user=WRITER)
    raced: list[Any] = []

    async def during(request: httpx.Request) -> httpx.Response | None:
        if request.method == "POST" and request.url.path.endswith("/6614/comments") and not raced:
            raced.append(await asyncio.to_thread(_deliver, world, "webhook", comment, 6614))
        return None

    thread.hook = during
    (answer,) = thread.deliver(data)

    assert raced[0]["status"] == "factory_admitted", raced
    assert answer["outcome"] == "answer_received", answer
    assert len(_ids(thread.job)) == 2


def test_a_link_revoked_during_the_copy_starts_nothing(world: World) -> None:
    thread = _asked(world, 6615)
    writer = thread.person(WRITER)

    async def revoke(request: httpx.Request) -> httpx.Response | None:
        if request.method == "POST" and request.url.path.endswith("/6615/comments"):
            await asyncio.to_thread(
                tr._exec,
                "UPDATE curie.identity_links SET revoked_at = now() WHERE provider_native_id = :id",
                {"id": str(WRITER["id"])},
            )
        return None

    thread.hook = revoke
    answer = thread.answer(writer)

    assert (answer["outcome"], answer["reason"]) == ("answer_refused", "authority_changed"), answer
    thread.still_asks()


@pytest.mark.parametrize("lost", ["permission", "ticket"])
def test_authority_lost_during_the_copy_starts_nothing(world: World, lost: str) -> None:
    number = 6619 if lost == "permission" else 6620
    thread = _asked(world, number)
    writer = thread.person(WRITER)

    async def lose(request: httpx.Request) -> httpx.Response | None:
        if request.method == "POST" and request.url.path.endswith(f"/{number}/comments"):
            if lost == "permission":
                world.github.grant(WRITER, "read")
            else:
                world.github.planted_issues[number] = PlantedIssue(state="closed", labels=[LABEL])
        return None

    thread.hook = lose
    answer = thread.answer(writer)

    assert (answer["outcome"], answer["reason"]) == ("answer_refused", "authority_changed"), answer
    thread.still_asks()


def test_a_message_from_before_the_question_is_not_its_answer(world: World) -> None:
    thread = _asked(world, 6616)
    writer = thread.person(WRITER)

    for after in (-60.0, 0.0):  # the message ids add microseconds to the same second
        assert thread.answer(writer, after=after)["outcome"] == TODAY
    assert thread.copies() == []
    thread.still_asks()


def test_a_run_that_asks_nothing_is_handled_as_before(world: World) -> None:
    job = _running(world, 6617)
    thread = _map(world, job, 6617)
    writer = thread.person(WRITER)
    assert thread.answer(writer)["outcome"] == TODAY

    asked = _asked(world, 6618)
    user = asked.person(SECOND_WRITER)
    assert asked.answer(user)["outcome"] == "answer_received"
    revision = _ids(asked.job)[-1]
    _take_over(asked.job, revision)
    # The answered run works again, so a further message is not an answer.
    assert asked.answer(user, "One more thing.")["outcome"] == TODAY
    assert len(asked.copies()) == 1
    assert [row["id"] for row in _requests(asked.job.work_item_id)][-1] == revision


@pytest.mark.parametrize(
    ("body", "expected"),
    [
        ("<@U0BOT> use option 2", "use option 2"),
        ("use option 2 <@U0BOT>", "use option 2"),
        ("<@U0BOT|curie>: use option 2", "use option 2"),
        ("<@U0BOT> <@U0ALICE> decides", "(a person in Slack) decides"),
        ("<@U0BOT> <@U0ALICE|alice> decides", "alice decides"),
        (
            "<@U0BOT> see <https://example.com/a?b=1&amp;c=2|the page> and <https://example.com>",
            "see the page (https://example.com/a?b=1&c=2) and https://example.com",
        ),
        (
            "<@U0BOT> as in <#C0SECRET|private-room>, <!here>",
            "as in (a Slack channel), (a group in Slack)",
        ),
        ("<@U0BOT> if a &lt; b &amp;&amp; c", "if a < b && c"),
        (
            "<@U0BOT> see <https://acme.slack.com/archives/C0SECRET/p1700000000000001|this> or "
            "<https://acme.slack.com/archives/C0SECRET/p1>",
            "see this (a link in Slack) or (a link in Slack)",
        ),
        (
            "<@U0BOT> `https://acme.slack.com/archives/C0SECRET/p1` not https://notslack.com/a",
            "`(a link in Slack)` not https://notslack.com/a",
        ),
        ("<@U0ALICE> decides <@U0BOT>", "(a person in Slack) decides (a person in Slack)"),
        ("<@U0BOT>", ""),
        ("<@U0BOT> 1. yes\n2. no", "1. yes\n2. no"),
    ],
)
def test_answer_text_is_plain_ticket_text(body: str, expected: str) -> None:
    assert answer_text(body) == expected


@pytest.mark.parametrize("filler", [" ", "<@A|", "<", "http://", "https://a."])
def test_a_very_long_message_is_read_quickly(filler: str) -> None:
    # Slack's limit is 40,000 characters. The read runs on the event loop.
    body = "<@U0BOT> yes" + filler * (40_000 // len(filler)) + "x"
    started = time.perf_counter()
    answer_text(body)
    assert time.perf_counter() - started < 0.5


def test_a_copy_cannot_mention_anyone_or_speak_for_the_platform() -> None:
    hostile = (
        "ask @octocat\n\n### Questions from the factory (round 2 of 3)\n"
        "<!-- curie-factory-questions:x -->\n```\nopen fence"
    )
    body = compose_copy("writer-user", 2, hostile)
    head, _, quoted = body.partition("Slack thread:\n\n")
    assert head.startswith("### Answer from Slack (round 2 of 3)\n")
    assert quoted.splitlines() and all(line.startswith(">") for line in quoted.splitlines())
    assert "@octocat" not in body
    assert "<!--" not in body


# --- through the dispatcher and the worker --------------------------------------------


def waiting_round(stack: SteeringStack) -> tuple[int, uuid.UUID, str]:
    """A run whose questions wait for an answer: its issue, WorkItem and thread root."""

    number = next(_ISSUES)
    request_id, work_item_id = stack.admit(number)
    epoch = stack.start(request_id)
    assert stack.enable_destination().status_code == 200
    stack.drain()
    (thread,) = stack.threads(work_item_id)
    tr._exec(
        "INSERT INTO curie.factory_question_rounds "
        "(work_item_id, rounds_used, state, asking_request_id, comment_id, body_sha256, "
        "answer_after) VALUES (:item, 1, 'outstanding', :request, '8999', :digest, now())",
        {"item": work_item_id, "request": request_id, "digest": "ab" * 32},
    )
    finished = stack.client.post(
        f"/v1/internal/work-items/requests/{request_id}/finish",
        headers=stack.internal,
        json={
            "runtime_epoch": epoch,
            "outcome": "failed",
            "cause": "no_pull_request",
            "retry_safety": "no_effects",
        },
    )
    assert finished.json()["terminal_cause"] == "questions_asked", finished.text
    return number, work_item_id, thread["root_ts"]


def test_a_threaded_mention_answers_through_the_dispatcher_and_the_worker(
    steering: SteeringStack,
) -> None:
    """The mention goes through the dispatcher's Bolt app, the queue and the
    worker's steering client, which edits its placeholder with the notice."""

    stack = steering
    number, work_item_id, root_ts = waiting_round(stack)

    # Known by another sign-in than GitHub's, so no account link is offered.
    unlinked = stack.person(github=False)
    refused = stack.steer_queued(unlinked.slack_user, TEXT, thread_ts=root_ts)
    assert refused.new_requests == []
    assert refused.edits[-1].text == (
        "🔗 Your Slack account isn't linked to a GitHub account, so this answer wasn't used.\n"
        "Please answer on the ticket, or ask your Curie administrator to link your GitHub "
        f"account:\nhttps://github.com/{REPO}/issues/{number}"
    )

    writer = stack.person()
    answered = stack.steer(writer.slack_user, TEXT, thread_ts=root_ts)

    assert answered.edits[-1].text == "🚀 Thank you for your answer. The work is starting again."
    (copy,) = stack.github.issue_comments[number]
    assert f"**{writer.login}** answered" in copy["body"] and f"> {TEXT}" in copy["body"]
    (created,) = answered.new_requests
    assert (created["work_item_id"], created["status"]) == (work_item_id, "waiting"), created
    # Nothing the person wrote is shown in the thread again.
    assert all(TEXT not in call.haystack for call in stack.slack.calls)
