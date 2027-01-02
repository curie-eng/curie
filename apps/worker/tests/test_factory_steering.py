"""Slack issue-link kickoff at the worker's steering seam (#5380 AC2, ADR 0268).

``FactorySteeringClient.steer`` is the kernel's one question before any binding,
claim or personal installation guard. It now also starts a factory run: a
Slack mention at a channel root, or in a thread no factory run maps, whose
text links an issue and whose receiving agent holds a GitHub surface asks the
API's kickoff route, and that route's answer is the reply. A mapped root still
steers, except for the kickoff delivery's own redelivery, which replays. Every
other turn takes the ordinary path, and so does a candidate the API answers
``not_factory`` and a candidate on a worker without its internal token.

The boundary is ``test_factory_slack_runtime``'s steering stack: the real API
(``create_app()`` on uvicorn over a disposable migrated Postgres, real Valkey
and RustFS), and the worker as ``run.build`` composes it, consumed one stream
entry at a time through its real ``Consumer``. Cases about native Slack event
shape use Bolt or ``SocketModeHandler``. Worker and API decisions start with
the production receipt writer and enqueue. The kernel holds the production
``FactorySteeringClient``. Only external services are stand-ins: the Slack Web
API (``FakeSlack``), GitHub REST (``GitHubTruth``) and the Kubernetes API
(``KubernetesApi``). An ordinary turn is observed reaching the sandbox
substrate; with the stand-in accepting claims it hands the message to the
claimed sandbox's runner address, the runner stand-in, which answers 503.

Event shapes follow https://docs.slack.dev/reference/events/app_mention. A
bot-authored mention follows the shape observed over Socket Mode on a real
test workspace, 2026-11-12: ``user`` is the sending bot's own bot user,
``bot_id`` and ``bot_profile`` are set, ``team`` is the workspace, and there is
no ``user_team``; the envelope carries ``authorizations`` and
``is_ext_shared_channel: false``. A typed issue URL arrives wrapped as
``<URL>``. Enrollment headers are seeded with raw SQL, standing in for #5377's
enrollment writes. Placeholder identifiers only.

Behavior tests fail with the kickoff source reverted. Regression guards, which
pass before and after: the mapped-root steering test and the ordinary-path
test (each fails if the kickoff branch is widened). The direct message test's
direct message half is a guard of the same kind; its liveness half is not.
"""

from __future__ import annotations

import asyncio
import html
import itertools
import json
import uuid
from collections.abc import Callable
from typing import Any, cast, get_args

import httpx
import pytest
from curie_api.config import get_settings
from curie_api.models import DEFAULT_TENANT_ID
from curie_channel_gateway.slack.identities import delivery_key, minted_adapter
from curie_channel_gateway.slack.marked_actions import MARK
from curie_internal.driver_declaration import DeclaredDriver
from curie_internal.issue_links import find_issue_links
from curie_internal.slack_mention_receipt import kickoff_request_id
from curie_worker import factory_steering as steering_module

from apps.api.tests import test_factory_slack_runtime as runtime
from apps.api.tests.conftest import _disposable_db as _disposable_db
from apps.api.tests.conftest import clean_db as clean_db
from apps.api.tests.conftest import identity_fence_backend as identity_fence_backend
from apps.api.tests.conftest import identity_fence_key as identity_fence_key
from apps.api.tests.conftest import migrated as migrated
from apps.api.tests.test_factory_slack_runtime import (
    APP_TOKEN,
    CHANNEL,
    CHART_POOL,
    CHART_TEMPLATE,
    FACTORY_BOT_ID,
    FACTORY_BOT_USER,
    PLACEHOLDER,
    REPO,
    SIBLING_BOT_ID,
    SIBLING_BOT_USER,
    TEAM,
    Attempt,
    Delivery,
    OwnerTuple,
    Person,
    SteeringStack,
    SteeringWorker,
    _assert_no_sandbox,
    _carry_http_identity,
    _no_false_nothing_queued,
    _reached_sandbox,
    _receipt_from_another_app,
    _receipt_key,
    _rows,
    _seed_principal,
    _set_mapping_readable,
    _spend_budget,
    installation_mode,
    owner_tuples,
    runnable_requests,
)
from apps.api.tests.test_factory_slack_runtime import steering as steering

KICKOFF_PATH = steering_module.KICKOFF_PATH
STEER_PATH = steering_module.STEER_PATH
KICKOFF_EVIDENCE_MISSING = steering_module.KICKOFF_EVIDENCE_MISSING
# The owner's enrollment generation. Not 1, so a tuple that names a default
# generation instead of the enrolled one is caught.
GENERATION = 2
OTHER_REPO = "acme-corp/acme-elsewhere"
DM_CHANNEL = "D0EXAMPLE1"
ALERT_BOT_ID = "B0EXAMPLE7"
ALERT_BOT_USER = "U0EXAMPLE7"
DRIVER_BOT_ID = "B0EXAMPLE5"
DRIVER_BOT_USER = "U0EXAMPLE5"
DRIVER_APP_ID = "A0EXAMPLE5"
OTHER_USER = "U0EXAMPLE6"


@pytest.mark.parametrize(
    "linked,oidc", [(False, True), (True, True), (False, False), (True, False)]
)
def test_connect_plan_private_kickoff_settles_placeholder(
    steering: SteeringStack, monkeypatch: pytest.MonkeyPatch, linked: bool, oidc: bool
) -> None:
    from apps.api.tests.factory_slack_kickoff_harness import (
        kick,
        linking,
        next_issue,
        report_auth_test,
    )
    from apps.api.tests.test_identity_connect import connect_plan_settings

    stack = steering
    report_auth_test(stack)
    connect_plan_settings(monkeypatch, oidc=oidc)
    user = stack.person().slack_user if linked else OTHER_USER
    start = len(stack.slack.calls)
    attempt = kick(stack, user, linking(next_issue()))
    code = "enrollment_inactive" if linked else "sender_unverified"
    assert attempt.answer["outcome"] == code
    private = [c for c in stack.slack.calls[start:] if c.method == "chat.postEphemeral" and c.ok]
    assert len(private) == 1
    post = private[0]
    assert post.params["user"] == user and post.token == stack.factory_token
    assert post.params["thread_ts"] == attempt.delivery.message_ts
    assert f"Code: {code}" not in post.text
    assert "Connect your Claude plan" in post.haystack if oidc else "administrator" in post.text
    blocks = post.params.get("blocks", [])
    if isinstance(blocks, str):
        blocks = json.loads(blocks)
    assert [
        element["text"]
        for block in blocks
        if block.get("type") == "context"
        for element in block.get("elements", [])
    ].count(f"Code: {code}") == 1
    buttons = [
        element
        for block in blocks
        for element in block.get("elements", [])
        if element.get("type") == "button"
    ]
    assert len(buttons) == int(oidc)
    if oidc:
        assert buttons[0]["text"]["text"] == "Connect your Claude plan"
        assert buttons[0]["url"] == attempt.answer["plan_url" if linked else "connect_url"]
    public = (
        "This run didn't start. Please see the private message in this thread for the next step."
    )
    assert [c.text for c in attempt.edits] == [public]
    assert attempt.posts == []
    assert all(code not in c.haystack for c in attempt.edits)
    assert all("/identity/connect/" not in c.haystack for c in attempt.edits)
    _assert_no_sandbox(stack)


_ISSUES = itertools.count(6401)
_TS = itertools.count(1)


# --- small views and inputs --------------------------------------------------------


def _issue_url(number: int, repo: str = REPO) -> str:
    return f"https://github.com/{repo}/issues/{number}"


def _linking(number: int, repo: str = REPO, *, lead: str = "Please start") -> str:
    """Message text naming one issue, as Slack wraps a typed URL."""

    return f"{lead} <{_issue_url(number, repo)}>"


def _root_ts() -> str:
    return f"1800000600.{next(_TS):06d}"


def _thread_ts() -> str:
    """A thread no factory run maps."""

    return f"1800000700.{next(_TS):06d}"


def _event_id(stack: SteeringStack) -> str:
    return f"Ev0{stack.tag.upper()}{uuid.uuid4().hex[:8].upper()}"


def _answers(stack: SteeringStack, path: str) -> list[tuple[int, Any]]:
    return [(status, body) for seen, status, body in stack.api_hop.exchanges if seen == path]


def _expected_request(stack: SteeringStack, delivery: Delivery) -> uuid.UUID:
    return kickoff_request_id(minted_adapter(stack.identity), delivery.delivery_id)


def _enroll(principal_id: uuid.UUID, *, generation: int = GENERATION) -> None:
    """An active enrollment header, standing in for #5377's enrollment writes."""

    _rows(
        "INSERT INTO curie.personal_claude_enrollments "
        "(id, tenant_id, principal_id, generation, active, version) "
        "VALUES (:id, :tenant, :principal, :generation, true, 1)",
        {
            "id": uuid.uuid4(),
            "tenant": DEFAULT_TENANT_ID,
            "principal": principal_id,
            "generation": generation,
        },
    )


def _sender(stack: SteeringStack) -> Person:
    """A Slack-linked, enrolled person with no code host link (kickoff needs none)."""

    person = stack.person(github=False)
    _enroll(person.principal_id)
    return person


def _personal(principal_id: uuid.UUID) -> OwnerTuple:
    return (DEFAULT_TENANT_ID, "personal", principal_id, GENERATION)


def _threads_at(root_ts: str) -> list[dict[str, Any]]:
    return _rows(
        "SELECT work_item_id, channel_identity, channel, root_ts, first_sequence, origin, "
        "card_ts, requester_slack_user "
        "FROM curie.factory_slack_threads WHERE root_ts = :root",
        {"root": root_ts},
    )


def _placeholder(stack: SteeringStack, since: int, thread_ts: str) -> str | None:
    posted = [
        call
        for call in stack.slack.calls[since:]
        if call.method == "chat.postMessage"
        and call.ok
        and call.text == PLACEHOLDER
        and call.params.get("thread_ts") == thread_ts
    ]
    return str(posted[-1].response["ts"]) if posted else None


def _deliver_event(stack: SteeringStack, event: dict[str, Any]) -> Delivery:
    """One native delivery of ``event`` through the dispatcher's Bolt app."""

    event_id = _event_id(stack)
    delivery_id = delivery_key(event_id, stack.identity)
    stack.base.doomed_keys.append(_receipt_key(delivery_id))
    since = len(stack.slack.calls)
    stack._deliver(event, event_id)
    thread = str(event.get("thread_ts") or event["ts"])
    return Delivery(
        event_id, delivery_id, event["ts"], _placeholder(stack, since, thread), event["text"]
    )


def _root_mention(
    stack: SteeringStack, user: str, body: str, *, channel: str = CHANNEL
) -> Delivery:
    """A person's top-level ``app_mention``; the root is the message's own ts."""

    ts = _root_ts()
    return _deliver_event(
        stack,
        {
            "type": "app_mention",
            "channel": channel,
            "text": f"<@{FACTORY_BOT_USER}> {body}",
            "ts": ts,
            "event_ts": ts,
            "team": TEAM,
            "user": user,
            "user_team": TEAM,
        },
    )


def _bot_event(*, bot_id: str, bot_user: str, app_id: str, body: str) -> dict[str, Any]:
    """A bot-authored top-level mention, in the shape observed over Socket Mode."""

    ts = _root_ts()
    return {
        "type": "app_mention",
        "app_id": app_id,
        "bot_id": bot_id,
        "bot_profile": {
            "app_id": app_id,
            "deleted": False,
            "icons": {},
            "id": bot_id,
            "name": "acme-test-sender",
            "team_id": TEAM,
            "updated": 1800000000,
            "user_id": bot_user,
        },
        "channel": CHANNEL,
        "event_ts": ts,
        "team": TEAM,
        "text": f"<@{FACTORY_BOT_USER}> {body}",
        "ts": ts,
        "user": bot_user,
    }


def _deliver_envelope(stack: SteeringStack, event: dict[str, Any]) -> Delivery:
    """``SteeringStack._deliver`` with the whole envelope Slack sends a bot's mention.

    Observed over Socket Mode on a real test workspace, 2026-11-12: the payload
    carries ``authorizations`` (one entry, ``is_bot`` true, no enterprise) and
    ``is_ext_shared_channel: false``, which the sender evidence of a mention
    with no ``user_team`` is judged by.
    """

    from curie_channel_gateway.slack.app import build_app
    from curie_channel_gateway.slack.identities import SlackIdentityCredentials
    from slack_bolt.adapter.socket_mode import SocketModeHandler
    from slack_bolt.authorization import AuthorizeResult
    from slack_sdk.socket_mode.request import SocketModeRequest
    from slack_sdk.web import WebClient

    def authorize(**_kwargs: Any) -> AuthorizeResult:
        return AuthorizeResult(
            enterprise_id=None,
            team_id=TEAM,
            bot_token=stack.factory_token,
            bot_id=FACTORY_BOT_ID,
            bot_user_id=FACTORY_BOT_USER,
        )

    app = build_app(
        stack.dispatcher_config,
        web_client=WebClient(token=stack.factory_token, base_url=stack.slack.base_url),
        redis_client=stack.valkey,
        identity=SlackIdentityCredentials(
            name=stack.identity, app_token=APP_TOKEN, bot_token=stack.factory_token
        ),
        authorize=authorize,
        identity_bots={SIBLING_BOT_ID: SIBLING_BOT_USER},
    )
    errors: list[BaseException] = []

    @app.error
    def _collect(error: Exception) -> None:
        errors.append(error)

    event_id = _event_id(stack)
    delivery_id = delivery_key(event_id, stack.identity)
    stack.base.doomed_keys.append(_receipt_key(delivery_id))
    since = len(stack.slack.calls)
    SocketModeHandler(app, app_token=APP_TOKEN).handle(
        runtime._SocketClient(),
        SocketModeRequest(
            type="events_api",
            envelope_id=f"env-{uuid.uuid4().hex[:8]}",
            payload={
                "type": "event_callback",
                "api_app_id": "A0EXAMPLE1",
                "authorizations": [
                    {
                        "enterprise_id": None,
                        "is_bot": True,
                        "is_enterprise_install": False,
                        "team_id": TEAM,
                        "user_id": FACTORY_BOT_USER,
                    }
                ],
                "event": event,
                "event_context": "4-EXAMPLE",
                "event_id": event_id,
                "event_time": 1800000000,
                "is_ext_shared_channel": False,
                "team_id": TEAM,
            },
        ),
    )
    app.listener_runner.listener_executor.shutdown(wait=True)
    assert errors == []
    thread = str(event.get("thread_ts") or event["ts"])
    return Delivery(
        event_id, delivery_id, event["ts"], _placeholder(stack, since, thread), event["text"]
    )


def _attempt(
    stack: SteeringStack, delivery: Delivery, known: set[Any], answers: int, calls: int
) -> Attempt:
    new = [row for row in stack.requests() if row["id"] not in known]
    edits = [
        call
        for call in stack.slack.calls[calls:]
        if call.method == "chat.update"
        and delivery.placeholder is not None
        and call.params.get("ts") == delivery.placeholder
    ]
    return Attempt(delivery, _answers(stack, KICKOFF_PATH)[answers:], new, edits)


def _kick(
    stack: SteeringStack,
    deliver: Callable[[], Delivery],
    *,
    worker: SteeringWorker | None = None,
    before_consume: Callable[[Delivery], object] | None = None,
) -> Attempt:
    """One native delivery, then one consume by the worker, as one attempt."""

    known = {row["id"] for row in stack.requests()}
    answers = len(_answers(stack, KICKOFF_PATH))
    calls = len(stack.slack.calls)
    delivery = deliver()
    if before_consume is not None:
        before_consume(delivery)
    assert stack.consume(worker) is not None, "the dispatcher enqueued nothing"
    return _attempt(stack, delivery, known, answers, calls)


def _kick_root(stack: SteeringStack, user: str, body: str, **consume: Any) -> Attempt:
    return _kick(stack, lambda: stack.queued_mention(user, body), **consume)


def _kicked_off(
    stack: SteeringStack, attempt: Attempt, *, owner: uuid.UUID, number: int, root_ts: str
) -> dict[str, Any]:
    """One admitted kickoff: the request, its personal WorkItem and its rooted thread."""

    reply = attempt.reply
    assert reply is not None and reply["outcome"] == "admitted", attempt.replies
    assert reply.get("replayed") is not True, reply
    expected = _expected_request(stack, attempt.delivery)
    assert reply["request_id"] == str(expected), reply
    assert reply["issue_url"] == _issue_url(number), reply
    (request,) = attempt.new_requests
    assert request["id"] == expected, request
    assert _issue_url(number) in request["objective"], request
    assert "Please start" not in request["objective"], request
    work_item_id = request["work_item_id"]
    assert str(work_item_id) == reply["work_item_id"], reply
    assert owner_tuples(work_item_id) == {
        work_item_id: _personal(owner),
        expected: _personal(owner),
    }
    (thread,) = _threads_at(root_ts)
    assert thread["work_item_id"] == work_item_id, thread
    assert (thread["channel_identity"], thread["channel"], thread["origin"]) == (
        stack.identity,
        CHANNEL,
        "kickoff",
    )
    # The placeholder is the run's progress card (#5715): the admitted turn
    # neither edits it nor posts a reply, and the thread stores its ts and
    # the sender the card's notify replies mention.
    assert attempt.delivery.placeholder is not None
    assert attempt.edits == [], [call.text for call in attempt.edits]
    assert stack.slack.thread_posts(stack.factory_token, root_ts) == []
    assert thread["card_ts"] == attempt.delivery.placeholder, thread
    assert request["requester"] == f"slack:{thread['requester_slack_user']}", thread
    assert stack.is_terminal(attempt.delivery.delivery_id)
    return request


def _refused_locally(attempt: Attempt, code: str = KICKOFF_EVIDENCE_MISSING) -> None:
    assert attempt.replies == [], "the turn reached the kickoff route"
    assert attempt.new_requests == [], attempt.new_requests
    assert attempt.edits, "the placeholder was not edited with the refusal"
    assert f"Outcome: {code}" in attempt.edits[-1].text, attempt.edits[-1].text
    _no_false_nothing_queued([call.text for call in attempt.edits])


def _went_ordinary(stack: SteeringStack, attempt: Attempt, since: int) -> None:
    """Steering returned None: no kickoff decision, and the turn met the substrate."""

    assert attempt.replies == [], "an ordinary turn reached the kickoff route"
    assert attempt.new_requests == [], attempt.new_requests
    assert _reached_sandbox(stack, since), stack.k8s.requests
    assert _answers(stack, STEER_PATH) == []
    texts = [call.text for call in attempt.edits]
    assert not any("Outcome:" in text_ for text_ in texts), texts


# --- the parity gate ---------------------------------------------------------------


def test_every_api_outcome_has_a_worker_headline() -> None:
    """Every outcome either route can answer has a worker headline, named in its reply.

    Reads the outcome Literals of ``curie_api.schemas.workitems``, so an outcome
    added to a route without a worker headline fails here instead of reaching
    a person as the generic fallback.
    """

    from curie_api.schemas.workitems import FactorySlackKickoffOutcome, FactorySlackSteerOutcome

    steer = set(get_args(FactorySlackSteerOutcome))
    kickoff = set(get_args(FactorySlackKickoffOutcome))
    assert steer and kickoff
    assert steer - set(steering_module._HEADLINES) == set()
    assert kickoff - set(steering_module._KICKOFF_HEADLINES) == {"admitted"}
    local = {
        steering_module.KICKOFF_EVIDENCE_MISSING,
        steering_module.KICKOFF_UNCONFIGURED,
        steering_module.KICKOFF_BUDGET_EXPIRED,
    }
    assert local <= set(steering_module._KICKOFF_HEADLINES)
    # An admitted kickoff has no reply text: its answer is the progress card.
    refusals = (kickoff | local) - {"admitted"}
    assert set(steering_module._KICKOFF_HEADLINES) <= refusals
    for outcome in refusals:
        reply = steering_module.render_kickoff_reply(outcome, reason="example_reason")
        assert f"Outcome: {outcome} (example_reason)" in reply, reply
        _no_false_nothing_queued([reply])


# --- AC2: kickoff ---------------------------------------------------------------------


def test_a_mapped_root_with_an_issue_link_still_steers_through_its_authorization(
    steering: SteeringStack,
) -> None:
    """Regression guard: a link in a factory run's root is steering, judged as steering.

    A writer's mention admits a revision of the same run and an unauthorized
    reader's is refused ``not_authorized``; the kickoff route is never asked
    and no second run or thread appears.
    """

    stack = steering
    writer = stack.person()
    reader = stack.person(permission="read")
    run = stack.open_steered_run()
    threads = len(stack.threads())

    admitted = stack.steer_queued(
        writer.slack_user, _linking(next(_ISSUES), lead="Please also handle"), thread_ts=run.root_ts
    )
    runtime._admitted(admitted)
    (revision,) = admitted.new_requests
    assert revision["work_item_id"] == run.work_item_id, revision
    runtime._api_refused(
        stack.steer_queued(
            reader.slack_user, _linking(next(_ISSUES), lead="Also"), thread_ts=run.root_ts
        ),
        "not_authorized",
    )
    assert _answers(stack, KICKOFF_PATH) == []
    assert len(stack.threads()) == threads
    _assert_no_sandbox(stack)


def test_the_kickoff_delivery_redelivered_after_its_root_is_mapped_replays_and_never_steers(
    steering: SteeringStack,
) -> None:
    """A lost kickoff answer: the redelivery finds its own request on the mapped root.

    Attempt 1's admission commits and the answer is lost after the API
    answered, so the delivery stays pending with the unconfirmed reply and no
    resend invitation. Attempt 2 sees a mapped root holding this delivery's
    kickoff request, replays through kickoff (never the steer route, which
    would refuse it ``lineage_closed``: the new run has no pull request), and
    settles once with one request.
    A new mention in that root reaches the steer route, which refuses it
    because the run has no pull request.
    """

    stack = steering
    sender = _sender(stack)
    writer = stack.person()
    number = next(_ISSUES)

    stack.api_hop.drop_next_answer(KICKOFF_PATH)
    lost = _kick_root(stack, sender.slack_user, _linking(number))
    delivery = lost.delivery
    expected = _expected_request(stack, delivery)
    ((status, answer),) = stack.api_hop.dropped
    assert status == 200 and answer["outcome"] == "admitted", answer
    assert answer["request_id"] == str(expected), answer
    assert lost.replies == [], "the worker read the answer the hop dropped"
    assert [row["id"] for row in lost.new_requests] == [expected]
    texts = stack.placeholder_texts(delivery.placeholder)
    assert texts[-1] == steering_module.KICKOFF_UNCONFIRMED_TEXT, texts
    assert stack.resend_invitations() == []
    assert stack.pending() == 1
    assert not stack.is_terminal(delivery.delivery_id)
    (thread,) = _threads_at(delivery.message_ts)
    assert thread["origin"] == "kickoff", thread

    answers = len(_answers(stack, KICKOFF_PATH))
    assert stack.reclaim() == 1
    ((status, replayed),) = _answers(stack, KICKOFF_PATH)[answers:]
    assert status == 200, replayed
    assert replayed["outcome"] == "admitted" and replayed.get("replayed") is True, replayed
    assert replayed["request_id"] == str(expected), replayed
    assert _answers(stack, STEER_PATH) == [], "the kickoff redelivery was steered"
    # The replay leaves the placeholder to the progress card (#5715), and the
    # thread keeps the card ts the first admission stored.
    assert stack.placeholder_texts(delivery.placeholder) == texts
    assert stack.slack.thread_posts(stack.factory_token, delivery.message_ts) == []
    (thread,) = _threads_at(delivery.message_ts)
    assert thread["card_ts"] == delivery.placeholder, thread
    assert stack.is_terminal(delivery.delivery_id)
    assert stack.pending() == 0
    assert [row["id"] for row in stack.requests()] == [expected]
    assert len(_threads_at(delivery.message_ts)) == 1
    assert stack.resend_invitations() == []

    # Liveness: another delivery in the now mapped root is steering.
    runtime._api_refused(
        stack.steer_queued(
            writer.slack_user, "Please rename the helper.", thread_ts=delivery.message_ts
        ),
        "lineage_closed",
    )
    _assert_no_sandbox(stack)


def test_unrelated_chat_and_a_non_factory_agent_sent_a_github_url_take_the_ordinary_path(
    steering: SteeringStack, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Regression guard: what is not a kickoff candidate is ordinary chat, as before.

    None of these asks the kickoff route. Unrelated chat, a link quoted inert
    from a thread's root context, and an issue link sent to an agent without a
    GitHub surface reach the sandbox substrate (the last one's receipt is never
    read); a repository link that is not issue-shaped gets the workspace
    selection's own answer, as before. On a personal installation the ordinary
    guard still refuses ordinary chat ``personal_owner_required``.
    """

    stack = steering
    sender = _sender(stack)

    since = len(stack.k8s.requests)
    chat = _kick(
        stack, lambda: _root_mention(stack, sender.slack_user, "What does this service do?")
    )
    _went_ordinary(stack, chat, since)
    assert stack.valkey.exists(_receipt_key(chat.delivery.delivery_id)) == 0
    assert stack.valkey.exists(stack.steering_sent_key(chat.delivery.delivery_id)) == 0

    # A repository URL meets the ordinary path's workspace selection, which on
    # this worker (workspaces off) answers before any sandbox claim, as before.
    from curie_worker.workspace import WORKSPACES_DISABLED_REFUSAL

    since = len(stack.k8s.requests)
    repository = _kick_root(stack, sender.slack_user, f"See <https://github.com/{REPO}>")
    assert repository.replies == [], "a repository link reached the kickoff route"
    assert repository.new_requests == [], repository.new_requests
    assert stack.valkey.exists(stack.steering_sent_key(repository.delivery.delivery_id)) == 0
    texts = [call.text for call in repository.edits]
    assert texts and WORKSPACES_DISABLED_REFUSAL in texts[-1], texts
    assert not any("Outcome:" in text_ for text_ in texts), texts
    assert stack.k8s.requests[since:] == []
    assert _threads_at(repository.delivery.message_ts) == []

    # The bot-rooted thread's root names an issue; the reply does not. The
    # dispatcher quotes the root (spec slack-alert-followup-context), escaped
    # with every slash as ``&#x2F;`` (``thread_context.render_prior_reply``), so
    # the quoted link is inert and the turn is not a kickoff candidate.
    quoted_thread = _thread_ts()
    quoted_url = _issue_url(next(_ISSUES))
    answer = stack.slack._answer

    def quoting(method: str, params: dict[str, Any]) -> dict[str, Any]:
        # https://docs.slack.dev/reference/methods/conversations.replies
        if method == "conversations.replies" and params.get("ts") == quoted_thread:
            return {
                "ok": True,
                "messages": [
                    {
                        "ts": quoted_thread,
                        "bot_id": FACTORY_BOT_ID,
                        "text": f"Alert for <{quoted_url}>",
                    }
                ],
                "has_more": False,
            }
        return answer(method, params)

    def queued_with_the_quoted_root(_delivery: Delivery) -> None:
        _entry, fields = stack.valkey.xrange(stack.names["stream"])[-1]
        queued = json.loads(fields["payload"])["text"]
        assert html.escape(quoted_url, quote=False).replace("/", "&#x2F;") in queued, (
            "the queued turn does not quote the root"
        )
        assert find_issue_links(queued) == ()

    monkeypatch.setattr(stack.slack, "_answer", quoting)
    since = len(stack.k8s.requests)
    quoted = _kick(
        stack,
        lambda: stack.mention(
            sender.slack_user, "What does this alert mean?", thread_ts=quoted_thread
        ),
        before_consume=queued_with_the_quoted_root,
    )
    _went_ordinary(stack, quoted, since)
    assert stack.valkey.exists(_receipt_key(quoted.delivery.delivery_id)) == 1

    # Without a GitHub surface the agent serves no repository for the factory.
    removed = stack.client.delete(
        f"/agents/{stack.agent_id}/channels",
        params={"kind": "github", "address": REPO},
        headers=stack.platform,
    )
    assert removed.status_code == 204, removed.text
    since = len(stack.k8s.requests)
    unserved = _kick_root(stack, sender.slack_user, _linking(next(_ISSUES)))
    _went_ordinary(stack, unserved, since)
    key = _receipt_key(unserved.delivery.delivery_id)
    assert stack.valkey.exists(key) == 1
    assert stack.valkey_hop.touched(key) == []

    # A personal installation: the kickoff branch returns None, then the guard refuses.
    installation_mode(monkeypatch, "personal")
    personal = stack.worker_process()
    since = len(stack.k8s.requests)
    guarded = _kick_root(stack, sender.slack_user, "What does this service do?", worker=personal)
    assert guarded.replies == [], guarded.replies
    assert guarded.edits, "the ordinary guard did not answer"
    assert "personal_owner_required" in guarded.edits[-1].text, guarded.edits[-1].text
    assert stack.k8s.requests[since:] == []
    assert runnable_requests() == set()
    assert stack.requests() == []


def test_not_factory_and_a_tokenless_worker_take_the_ordinary_path(
    steering: SteeringStack, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A candidate the API answers ``not_factory``, or cannot be asked about, is ordinary chat.

    Accepted change 4: the worker cannot see the installation's factory
    switch or tracker configuration, so it asks and takes the ordinary path on
    ``not_factory``. On a factory-disabled installation the issue-link mention
    reaches the substrate and, the cluster refusing its sandbox, gets the
    generic not-started notice: the intent marker recorded before the request
    was cleared, so nothing reads the turn as a possibly admitted one. A link
    to a repository the agent does not serve, on a factory installation, is
    handed to the claimed sandbox's runner. A worker without its internal
    token asks nothing and never reads the receipt.
    """

    stack = steering
    sender = _sender(stack)

    monkeypatch.setenv("FACTORY_ENABLED", "false")
    get_settings.cache_clear()
    since = len(stack.k8s.requests)
    disabled = _kick_root(stack, sender.slack_user, _linking(next(_ISSUES)))
    ((status, answer),) = disabled.replies
    assert status == 200 and answer["outcome"] == "not_factory", answer
    assert disabled.new_requests == []
    assert _reached_sandbox(stack, since), stack.k8s.requests
    texts = stack.placeholder_texts(disabled.delivery.placeholder)
    assert texts[-1] == stack.not_started(), texts
    assert stack.valkey.exists(stack.steering_sent_key(disabled.delivery.delivery_id)) == 0
    assert _threads_at(disabled.delivery.message_ts) == []

    tokenless = stack.worker_process(token=False)
    since = len(stack.k8s.requests)
    quiet = _kick_root(stack, sender.slack_user, _linking(next(_ISSUES)), worker=tokenless)
    assert quiet.replies == [] and quiet.new_requests == []
    assert _reached_sandbox(stack, since), stack.k8s.requests
    key = _receipt_key(quiet.delivery.delivery_id)
    assert stack.valkey.exists(key) == 1
    assert stack.valkey_hop.touched(key) == []

    monkeypatch.setenv("FACTORY_ENABLED", "true")
    get_settings.cache_clear()
    stack.k8s.accept(pool=CHART_POOL, template=CHART_TEMPLATE, service_fqdn="127.0.0.1")
    since = len(stack.k8s.requests)
    body = _linking(next(_ISSUES), OTHER_REPO)
    unserved = _kick_root(stack, sender.slack_user, body)
    ((status, answer),) = unserved.replies
    assert status == 200 and answer["outcome"] == "not_factory", answer
    assert unserved.new_requests == []
    assert _reached_sandbox(stack, since), stack.k8s.requests
    delivered = [
        payload
        for method, path, payload in stack.k8s.sandbox_address.requests
        if method == "POST" and path in ("/v1/steer", "/v1/event")
    ]
    assert delivered, stack.k8s.sandbox_address.requests
    assert all(OTHER_REPO in str(payload.get("text")) for payload in delivered), delivered
    assert stack.valkey.exists(stack.steering_sent_key(unserved.delivery.delivery_id)) == 0
    assert stack.requests() == []
    assert stack.threads() == []


def test_missing_tampered_and_cross_identity_receipts_refuse_before_model_work(
    steering: SteeringStack,
) -> None:
    """A candidate without its own receipt is refused locally, never ordinary chat.

    The receipt is deleted, unreadable, names another receiving app, another
    sender or another root: each is refused ``kickoff_evidence_missing`` with
    no kickoff request, no admission and no sandbox. Liveness: an untouched
    mention admits.
    """

    stack = steering
    sender = _sender(stack)
    number = next(_ISSUES)

    def rewrite(change: Callable[[dict[str, Any]], None]) -> Callable[[Delivery], object]:
        def apply(delivery: Delivery) -> None:
            key = _receipt_key(delivery.delivery_id)
            stored = stack.valkey.get(key)
            assert stored is not None, "the dispatcher wrote no root receipt"
            receipt = json.loads(stored)
            change(receipt)
            stack.valkey.set(key, json.dumps(receipt), keepttl=True)

        return apply

    def other_sender(receipt: dict[str, Any]) -> None:
        receipt["user_id"] = OTHER_USER
        receipt["evidence"]["user_id"] = OTHER_USER

    def other_root(receipt: dict[str, Any]) -> None:
        receipt["root_ts"] = _thread_ts()

    def alter_receipt(delivery: Delivery, change: Callable[[Delivery], object]) -> None:
        assert stack.valkey.exists(_receipt_key(delivery.delivery_id)) == 1
        change(delivery)

    cases: list[Callable[[Delivery], object]] = [
        lambda d: stack.valkey.delete(_receipt_key(d.delivery_id)),
        lambda d: stack.valkey.set(_receipt_key(d.delivery_id), "not a receipt", keepttl=True),
        lambda d: _receipt_from_another_app(stack, d),
        rewrite(other_sender),
        rewrite(other_root),
    ]
    for case in cases:
        attempt = _kick_root(
            stack,
            sender.slack_user,
            _linking(number),
            before_consume=lambda delivery, change=case: alter_receipt(delivery, change),
        )
        _refused_locally(attempt)
        assert stack.is_terminal(attempt.delivery.delivery_id)
        assert stack.pending() == 0
        assert stack.valkey.exists(stack.steering_sent_key(attempt.delivery.delivery_id)) == 0
        assert _threads_at(attempt.delivery.message_ts) == []
    assert _answers(stack, STEER_PATH) == []
    _assert_no_sandbox(stack)
    assert stack.requests() == []

    live = _kick(stack, lambda: _root_mention(stack, sender.slack_user, _linking(number)))
    _kicked_off(
        stack, live, owner=sender.principal_id, number=number, root_ts=live.delivery.message_ts
    )
    _assert_no_sandbox(stack)


def test_bots_without_receipts_and_http_selected_turns_refuse_kickoff(
    steering: SteeringStack,
) -> None:
    """A bot's mention carries no receipt, and an HTTP selected turn no native evidence.

    An undeclared alert app's root mention (a turn since #2006) and a sibling
    identity's bot in an unmapped thread are refused ``kickoff_evidence_missing``
    with no kickoff request. An HTTP selected turn is held by the #5444
    identity layer before steering is consulted: no kickoff request, no
    admission, still pending. Liveness: a person's mention admits.
    """

    stack = steering
    sender = _sender(stack)
    number = next(_ISSUES)

    alert = _kick(
        stack,
        lambda: _deliver_event(
            stack,
            _bot_event(
                bot_id=ALERT_BOT_ID,
                bot_user=ALERT_BOT_USER,
                app_id="A0EXAMPLE7",
                body=_linking(number, lead="Alert for"),
            ),
        ),
    )
    assert stack.valkey.exists(_receipt_key(alert.delivery.delivery_id)) == 0
    _refused_locally(alert)

    sibling = _kick(
        stack,
        lambda: stack.mention(
            None, _linking(number, lead="Look at"), thread_ts=_thread_ts(), bot_id=SIBLING_BOT_ID
        ),
    )
    _refused_locally(sibling)
    assert stack.pending() == 0

    carried = _kick_root(
        stack,
        sender.slack_user,
        _linking(number),
        before_consume=lambda _delivery: _carry_http_identity(stack),
    )
    assert carried.replies == [] and carried.new_requests == []
    assert not stack.is_terminal(carried.delivery.delivery_id)
    assert stack.pending() == 1
    _assert_no_sandbox(stack)
    assert stack.requests() == []

    live = _kick_root(stack, sender.slack_user, _linking(number))
    _kicked_off(
        stack, live, owner=sender.principal_id, number=number, root_ts=live.delivery.message_ts
    )
    _assert_no_sandbox(stack)


def test_a_direct_message_with_an_issue_link_stays_ordinary(steering: SteeringStack) -> None:
    """A direct message never kicks off, even to a factory agent bound there.

    The agent is bound in a direct message conversation and holds its GitHub
    surface, so only the channel shape keeps the turn ordinary: no kickoff
    request, the substrate reached. Liveness: the same link at a channel root
    admits.
    """

    stack = steering
    sender = _sender(stack)
    number = next(_ISSUES)
    bound = stack.client.post(
        f"/agents/{stack.agent_id}/channels",
        headers=stack.platform,
        json={"kind": "slack", "address": DM_CHANNEL, "adapter": stack.identity},
    )
    assert bound.status_code == 201, bound.text

    since = len(stack.k8s.requests)
    ts = _root_ts()
    direct = _kick(
        stack,
        lambda: _deliver_event(
            stack,
            {
                "type": "message",
                "channel": DM_CHANNEL,
                "channel_type": "im",
                "user": sender.slack_user,
                "user_team": TEAM,
                "team": TEAM,
                "text": _linking(number),
                "ts": ts,
                "event_ts": ts,
            },
        ),
    )
    _went_ordinary(stack, direct, since)
    assert stack.valkey.exists(_receipt_key(direct.delivery.delivery_id)) == 0

    live = _kick(stack, lambda: _root_mention(stack, sender.slack_user, _linking(number)))
    _kicked_off(
        stack, live, owner=sender.principal_id, number=number, root_ts=live.delivery.message_ts
    )


def test_a_worker_without_its_token_or_budget_decides_kickoff_locally(
    steering: SteeringStack,
) -> None:
    """Neither a tokenless worker nor a spent delivery budget asks the kickoff route.

    A tokenless worker leaves an unmapped candidate to ordinary chat (accepted
    change 4), but refuses the replay of a kickoff whose admission committed
    ``kickoff_unconfigured``, never ordinary chat and never claiming nothing
    started. A candidate whose delivery budget is spent is refused
    ``kickoff_budget_expired`` with no GitHub read. Liveness: the same mention
    with its full budget admits.
    """

    from curie_worker.kernel import constants as kernel_constants

    stack = steering
    sender = _sender(stack)
    tokenless = stack.worker_process(token=False)

    # A kickoff whose answer was lost, redelivered to the tokenless worker.
    stack.api_hop.drop_next_answer(KICKOFF_PATH)
    lost = _kick_root(stack, sender.slack_user, _linking(next(_ISSUES)))
    expected = _expected_request(stack, lost.delivery)
    assert [row["id"] for row in lost.new_requests] == [expected]
    answers = len(_answers(stack, KICKOFF_PATH))
    calls = len(stack.slack.calls)
    assert stack.reclaim(tokenless) == 1
    assert _answers(stack, KICKOFF_PATH)[answers:] == [], "the tokenless worker asked the API"
    edits = [
        call.text
        for call in stack.slack.calls[calls:]
        if call.method == "chat.update" and call.params.get("ts") == lost.delivery.placeholder
    ]
    assert edits and "Outcome: kickoff_unconfigured" in edits[-1], edits
    _no_false_nothing_queued(edits)
    assert stack.is_terminal(lost.delivery.delivery_id)
    assert [row["id"] for row in stack.requests()] == [expected]

    remaining_ms = int(kernel_constants._MIN_ATTEMPT_BUDGET_S * 1000) - 2000
    assert remaining_ms > 0
    github_reads = len(stack.github.paths)
    number = next(_ISSUES)
    spent = _kick_root(
        stack,
        sender.slack_user,
        _linking(number),
        before_consume=lambda _delivery: _spend_budget(stack, remaining_ms),
    )
    _refused_locally(spent, steering_module.KICKOFF_BUDGET_EXPIRED)
    assert stack.github.paths[github_reads:] == []
    assert stack.pending() == 0

    live = _kick_root(stack, sender.slack_user, _linking(number))
    _kicked_off(
        stack, live, owner=sender.principal_id, number=number, root_ts=live.delivery.message_ts
    )
    _assert_no_sandbox(stack)

    # Last, since its failed ordinary turn stays pending: the tokenless worker
    # leaves an unmapped candidate to ordinary chat and never reads its receipt.
    ordinary = _kick_root(stack, sender.slack_user, _linking(next(_ISSUES)), worker=tokenless)
    assert ordinary.replies == [] and ordinary.new_requests == []
    assert _reached_sandbox(stack, 0), stack.k8s.requests
    key = _receipt_key(ordinary.delivery.delivery_id)
    assert stack.valkey.exists(key) == 1
    assert stack.valkey_hop.touched(key) == []


def test_an_unreadable_decision_stays_pending_and_admits_once_on_redelivery(
    steering: SteeringStack, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A mapping that cannot be read, or a code host outage, fails closed and is bounded.

    The worker's mapping read refused: no kickoff request, no intent marker, no
    notice, still pending. The API's GitHub reads failing: the route answers
    503, the reply says the request is unconfirmed without inviting a resend,
    still pending. Each admits exactly once when the consumer's reclaim
    redelivers it after the fault clears.
    """

    stack = steering
    sender = _sender(stack)

    number = next(_ISSUES)
    _set_mapping_readable(stack, False)
    try:
        unread = _kick_root(stack, sender.slack_user, _linking(number))
    finally:
        _set_mapping_readable(stack, True)
    assert unread.replies == [] and unread.new_requests == []
    assert unread.edits == [], [call.text for call in unread.edits]
    assert stack.valkey.exists(stack.steering_sent_key(unread.delivery.delivery_id)) == 0
    assert stack.resend_invitations() == []
    assert stack.pending() == 1
    _redelivered_once(stack, unread)

    number = next(_ISSUES)
    healthy = stack.github.handle

    def outage(request: httpx.Request) -> httpx.Response:
        # https://docs.github.com/en/rest/using-the-rest-api/troubleshooting-the-rest-api
        if request.url.path.startswith(f"/repos/{REPO}"):
            return httpx.Response(503, json={"message": "Service Unavailable"})
        return healthy(request)

    with monkeypatch.context() as patch:
        patch.setattr(stack.github, "handle", outage)
        down = _kick_root(stack, sender.slack_user, _linking(number))
    ((status, answer),) = down.replies
    assert status == 503, (status, answer)
    assert down.new_requests == []
    texts = stack.placeholder_texts(down.delivery.placeholder)
    assert texts[-1] == steering_module.KICKOFF_UNCONFIRMED_TEXT, texts
    assert stack.valkey.exists(stack.steering_sent_key(down.delivery.delivery_id)) == 1
    assert stack.resend_invitations() == []
    assert stack.pending() == 1
    assert not stack.is_terminal(down.delivery.delivery_id)
    _redelivered_once(stack, down)
    _assert_no_sandbox(stack)


def _redelivered_once(stack: SteeringStack, first: Attempt) -> None:
    """The consumer's reclaim admits the pending delivery, once, not as a replay."""

    known = {row["id"] for row in stack.requests()}
    answers = len(_answers(stack, KICKOFF_PATH))
    before = stack.placeholder_texts(first.delivery.placeholder)
    assert stack.reclaim() == 1
    ((status, admitted),) = _answers(stack, KICKOFF_PATH)[answers:]
    assert status == 200 and admitted["outcome"] == "admitted", admitted
    assert admitted.get("replayed") is not True, admitted
    expected = _expected_request(stack, first.delivery)
    assert [row["id"] for row in stack.requests() if row["id"] not in known] == [expected]
    # The admission posts nothing: the placeholder becomes the progress card.
    assert stack.placeholder_texts(first.delivery.placeholder) == before
    (thread,) = _threads_at(first.delivery.message_ts)
    assert thread["card_ts"] == first.delivery.placeholder, thread
    assert stack.is_terminal(first.delivery.delivery_id)
    assert stack.pending() == 0
    assert stack.resend_invitations() == []


def test_a_declared_driver_kickoff_resolves_its_principal_and_steering_refuses_its_receipt(
    steering: SteeringStack, monkeypatch: pytest.MonkeyPatch
) -> None:
    """ADR 0202: a declared test driver kicks off as its prelinked principal, never steers.

    The installation is a test installation at the dispatcher and the API,
    declaring one driver bot in this channel. The driver's marked root mention
    (the observed bot shape: no ``user_team``) admits a run owned by the
    principal its bot user is linked to. Its marked reply in that run's root
    carries a version 2 receipt, which steering refuses locally
    ``steering_evidence_missing`` without asking the steer route. Liveness: a
    person's reply there reaches the steer route.
    """

    stack = steering
    driver = DeclaredDriver(channel_id=CHANNEL, bot_id=DRIVER_BOT_ID, bot_user_id=DRIVER_BOT_USER)
    settings = get_settings()
    monkeypatch.setattr(settings, "test_installation_enabled", True)
    monkeypatch.setattr(settings, "test_installation_drivers", (driver,))
    stack.dispatcher_config = stack.dispatcher_config.model_copy(
        update={"test_installation_enabled": True, "test_installation_drivers": (driver,)}
    )
    # What the dispatcher's preflight reports of its own auth.test, which the
    # sender evidence of a mention with no user_team is judged against.
    reported = stack.client.post(
        "/identity/slack-reports",
        headers=stack.platform,
        json={
            "name": stack.identity,
            "team_id": TEAM,
            "enterprise_id": None,
            "enterprise_id_present": True,
            "is_enterprise_install": False,
        },
    )
    assert reported.status_code == 200, reported.text
    principal_id, _link = _seed_principal(DRIVER_BOT_USER)
    _enroll(principal_id)
    number = next(_ISSUES)

    started = _kick(
        stack,
        lambda: _deliver_envelope(
            stack,
            _bot_event(
                bot_id=DRIVER_BOT_ID,
                bot_user=DRIVER_BOT_USER,
                app_id=DRIVER_APP_ID,
                body=f"{MARK} {_linking(number)}",
            ),
        ),
    )
    receipt = json.loads(str(stack.valkey.get(_receipt_key(started.delivery.delivery_id))))
    assert (receipt["version"], receipt["driver_bot_id"]) == (2, DRIVER_BOT_ID), receipt
    request = _kicked_off(
        stack,
        started,
        owner=principal_id,
        number=number,
        root_ts=started.delivery.message_ts,
    )
    assert request["requester"] == f"slack:{DRIVER_BOT_USER}", request

    root = started.delivery.message_ts
    reply_event = _bot_event(
        bot_id=DRIVER_BOT_ID,
        bot_user=DRIVER_BOT_USER,
        app_id=DRIVER_APP_ID,
        body=f"{MARK} Please also rename the helper.",
    )
    reply_event.update({"thread_ts": root, "parent_user_id": DRIVER_BOT_USER})
    calls = len(stack.slack.calls)
    replied = _deliver_envelope(stack, reply_event)
    assert stack.consume() is not None
    receipt = json.loads(str(stack.valkey.get(_receipt_key(replied.delivery_id))))
    assert receipt["version"] == 2, receipt
    assert _answers(stack, STEER_PATH) == [], "a driver's receipt reached the steer route"
    edits = [
        call.text
        for call in stack.slack.calls[calls:]
        if call.method == "chat.update" and call.params.get("ts") == replied.placeholder
    ]
    assert edits and f"Outcome: {steering_module.EVIDENCE_MISSING}" in edits[-1], edits
    assert [row["id"] for row in stack.requests()] == [request["id"]]

    writer = stack.person()
    runtime._api_refused(
        stack.steer(writer.slack_user, "Please rename the helper.", thread_ts=root),
        "lineage_closed",
    )
    _assert_no_sandbox(stack)


# --- #5715: the admitted kickoff hands its placeholder to the progress card ---------
#
# Pure: the production client over an in-memory HTTP transport, with the stored
# receipt read stubbed. The mapped read and the database are never touched.

_CARD_IDENTITY = "default"
_CARD_ROOT = "1800000900.000100"
_CARD_PLACEHOLDER = "1800000900.000200"


def _card_turn(placeholder: str | None) -> Any:
    from aci_protocol import QueuedTurn, ReplyHandle

    handle = ReplyHandle(kind="slack", channel=CHANNEL, placeholder=placeholder)
    qevent = QueuedTurn(
        event_id="EvCARD-1",
        conversation_id=_CARD_ROOT,
        author="U0EXAMPLE9",
        text=_linking(7),
        reply_handle=handle,
        received_at="2026-11-16T00:00:00+00:00",
    )
    return steering_module._Turn(qevent, handle, _CARD_IDENTITY, _CARD_ROOT)


def _card_receipt(turn: Any, *, thread_reply: bool = False) -> Any:
    from curie_internal.slack_mention_receipt import SlackMentionReceipt

    return SlackMentionReceipt(
        version=1,
        delivery_id=turn.qevent.event_id,
        channel_identity=turn.identity,
        channel=CHANNEL,
        root_ts=_CARD_ROOT,
        message_ts="1800000900.000300" if thread_reply else _CARD_ROOT,
        user_id=turn.qevent.author,
        body=turn.qevent.text,
        evidence={},
    )


def _card_client(
    answer: dict[str, Any], sent: list[tuple[str, dict[str, Any]]]
) -> steering_module.FactorySteeringClient:
    def handle(request: httpx.Request) -> httpx.Response:
        sent.append((request.url.path, json.loads(request.content)))
        return httpx.Response(200, json=answer)

    return steering_module.FactorySteeringClient(
        engine=cast(Any, None),
        schema="curie",
        redis=cast(Any, None),
        api_base_url="http://api.invalid",
        worker_token="example-worker-token",
        client=httpx.AsyncClient(transport=httpx.MockTransport(handle)),
        intent_key=lambda event_id: f"intent:{event_id}",
        replies=runtime.SlackReplyAdapter(
            "example-token", base_url="https://slack.example.com/api/"
        ),
    )


def _card_decide(
    monkeypatch: pytest.MonkeyPatch,
    answer: dict[str, Any],
    *,
    placeholder: str | None,
    steer: bool = False,
    public: bool = False,
    receipt: bool = True,
) -> tuple[steering_module.SteeringReply | None, list[tuple[str, dict[str, Any]]]]:
    turn = _card_turn(placeholder)
    stored = _card_receipt(turn, thread_reply=steer) if receipt else None

    async def read_receipt(_redis: Any, _delivery: str) -> Any:
        return stored

    async def record_intent() -> None:
        return None

    monkeypatch.setattr(steering_module, "read_receipt", read_receipt)
    sent: list[tuple[str, dict[str, Any]]] = []
    client = _card_client(answer, sent)

    async def run() -> steering_module.SteeringReply | None:
        if steer:
            return await client._steer(
                turn, deadline=None, record_intent=record_intent, public=public
            )
        return await client._kickoff(turn, mapped=False, deadline=None, record_intent=record_intent)

    return asyncio.run(run()), sent


_ADMITTED = {
    "outcome": "admitted",
    "request_id": "00000000-0000-4000-8000-000000000001",
    "work_item_id": "00000000-0000-4000-8000-000000000002",
    "issue_url": _issue_url(7),
}


@pytest.mark.parametrize("replayed", [False, True])
@pytest.mark.parametrize("placeholder", [_CARD_PLACEHOLDER, None])
def test_progress_card_admitted_kickoff_sends_its_placeholder_and_has_no_reply_text(
    monkeypatch: pytest.MonkeyPatch, placeholder: str | None, replayed: bool
) -> None:
    """An admitted kickoff, fresh or replayed, is answered by the card, not a reply.

    The kickoff request carries the turn's placeholder ts, null when the
    dispatcher posted none, so the API can store it as the run's card.
    """

    reply, sent = _card_decide(
        monkeypatch, {**_ADMITTED, "replayed": replayed}, placeholder=placeholder
    )
    ((path, body),) = sent
    assert path == KICKOFF_PATH
    assert "placeholder_ts" in body and body["placeholder_ts"] == placeholder, body
    assert reply is not None and reply.admitted and reply.progress_card, reply
    assert reply.text == "", reply.text
    assert reply.request_id == _ADMITTED["request_id"], reply


def test_progress_card_steer_request_carries_no_placeholder(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The steer route's input forbids extra fields, and a revision keeps its reply."""

    answer = {"outcome": "admitted", "request_id": _ADMITTED["request_id"]}
    reply, sent = _card_decide(monkeypatch, answer, placeholder=_CARD_PLACEHOLDER, steer=True)
    ((path, body),) = sent
    assert path == STEER_PATH
    assert "placeholder_ts" not in body, body
    assert reply is not None and reply.admitted and not reply.progress_card, reply
    assert reply.text == steering_module.render_reply("admitted"), reply.text


@pytest.mark.parametrize("outcome", ["issue_closed", "thread_conflict", "admission_refused"])
def test_progress_card_kickoff_refusals_keep_their_reply(
    monkeypatch: pytest.MonkeyPatch, outcome: str
) -> None:
    """A refused kickoff still replies with its headline and outcome code."""

    reply, _sent = _card_decide(
        monkeypatch, {"outcome": outcome, "reason": "example_reason"}, placeholder=None
    )
    assert reply is not None and not reply.admitted and not reply.progress_card, reply
    assert reply.text == steering_module.render_kickoff_reply(outcome, reason="example_reason")
    assert f"Outcome: {outcome} (example_reason)" in reply.text, reply.text


def test_progress_card_local_kickoff_refusal_keeps_its_reply(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A kickoff with no stored receipt is refused locally, with no API call and its reply."""

    reply, sent = _card_decide(monkeypatch, _ADMITTED, placeholder=_CARD_PLACEHOLDER, receipt=False)
    assert sent == []
    assert reply is not None and reply.outcome == KICKOFF_EVIDENCE_MISSING, reply
    assert not reply.progress_card
    assert f"Outcome: {KICKOFF_EVIDENCE_MISSING}" in reply.text, reply.text


def test_progress_card_admitted_kickoff_has_no_rendered_reply() -> None:
    """Nothing renders admitted kickoff text: the card replaces it (decision 9)."""

    with pytest.raises(ValueError, match="progress card"):
        steering_module.render_kickoff_reply("admitted")


@pytest.mark.parametrize("marker", [None, False, "true", 1, True])
def test_public_steering_does_not_render_a_legacy_apis_private_pull_request(
    monkeypatch: pytest.MonkeyPatch,
    marker: object,
) -> None:
    answer = {**_ADMITTED, "pull_request_url": "https://github.com/acme-corp/private/pull/7"}
    if marker is not None:
        answer["pull_request_shareable"] = marker
    reply, _ = _card_decide(
        monkeypatch, answer, placeholder=_CARD_PLACEHOLDER, steer=True, public=True
    )
    assert reply is not None and reply.admitted
    assert reply.pull_request_url is None
    assert answer["pull_request_url"] not in reply.text
    origin, _ = _card_decide(monkeypatch, answer, placeholder=_CARD_PLACEHOLDER, steer=True)
    assert origin is not None and answer["pull_request_url"] in origin.text


@pytest.mark.parametrize(
    ("answer", "expected", "admitted"),
    [
        (
            {"outcome": "answer_received"},
            "🚀 Thank you for your answer. The work is starting again.",
            True,
        ),
        (
            {"outcome": "answer_received", "replayed": True},
            "👌 This answer was already received, so there's nothing more you need to do.",
            True,
        ),
        (
            {
                "outcome": "answer_refused",
                "reason": "code_host_identity_missing",
                "ticket_url": "https://github.com/acme/widgets/issues/7",
            },
            "🔗 Your Slack account isn't linked to a GitHub account, so this answer wasn't used.\n"
            "Please answer on the ticket, or ask your Curie administrator to link your GitHub "
            "account:\nhttps://github.com/acme/widgets/issues/7",
            False,
        ),
        (
            {"outcome": "restart_started"},
            "🚀 The work is starting again from the beginning. This is a new run, so it has its "
            "own cost.",
            True,
        ),
        (
            {"outcome": "restart_started", "replayed": True},
            "👌 This message already restarted the run, so nothing more was started.",
            True,
        ),
        (
            {
                "outcome": "restart_refused",
                "reason": "running",
                "ticket_url": "https://github.com/acme/widgets/issues/7",
            },
            "👌 This run is still working, so nothing new was started.\n"
            "There's nothing you need to do right now.",
            False,
        ),
        (
            {
                "outcome": "restart_refused",
                "reason": "some_new_reason",
                "ticket_url": "https://github.com/acme/widgets/issues/7",
            },
            "⚠️ This run couldn't be restarted here.\n"
            "Please see the ticket for its current state:\n"
            "https://github.com/acme/widgets/issues/7",
            False,
        ),
        (
            # GitHub can store the copy and still answer with an error.
            {
                "outcome": "answer_refused",
                "reason": "not_copied",
                "ticket_url": "https://github.com/acme/widgets/issues/7",
            },
            "⚠️ It couldn't be confirmed that your answer was copied to the ticket, so the run "
            "hasn't started again.\n"
            "Please write your answer as a comment on the ticket, even if a copy of it is already "
            "there:\nhttps://github.com/acme/widgets/issues/7",
            False,
        ),
        (
            # A reason this worker does not know yet still says where to answer.
            {"outcome": "answer_refused", "reason": "some_new_reason"},
            "⚠️ This answer couldn't be used here.\nPlease answer on the ticket.",
            False,
        ),
    ],
    ids=[
        "received",
        "replayed",
        "refused",
        "restarted",
        "restart_replayed",
        "restart_refused",
        "restart_unknown_reason",
        "copy_not_confirmed",
        "unknown_reason",
    ],
)
def test_an_answer_or_restart_reply_is_a_plain_notice(
    monkeypatch: pytest.MonkeyPatch, answer: dict[str, Any], expected: str, admitted: bool
) -> None:
    reply, _sent = _card_decide(monkeypatch, answer, placeholder=_CARD_PLACEHOLDER, steer=True)
    assert reply is not None
    assert (reply.text, reply.admitted) == (expected, admitted)


@pytest.mark.parametrize("public", [False, True])
def test_an_unlinked_answer_names_the_ticket_only_outside_a_public_thread(
    monkeypatch: pytest.MonkeyPatch, public: bool
) -> None:
    url = "https://github.com/acme/widgets/issues/7"
    link = "https://console.example.com/api/identity/connect/EXAMPLE"
    reply, _sent = _card_decide(
        monkeypatch,
        {
            "outcome": "answer_refused",
            "reason": "sender_unverified",
            "ticket_url": url,
            "account_link": {"state": "offered", "url": link},
        },
        placeholder=_CARD_PLACEHOLDER,
        steer=True,
        public=public,
    )
    assert reply is not None and reply.decision and not reply.admitted
    assert "Nothing was copied to the ticket." in reply.text
    assert (url in reply.text) == (not public)
    assert link not in reply.text
