"""A factory work-item decision posted into its run's mapped Slack thread (ADR 0299).

The production ``PostgresFactorySlackStore`` and ``FactorySlackProgressLoop``
(origin and public roles) over a disposable migrated Postgres, posting through
the production ``SlackReplyAdapter`` to ``FakeSlack``, the Slack Web API
stand-in that answers the documented shapes of
https://docs.slack.dev/reference/methods/chat.postMessage and
https://docs.slack.dev/reference/methods/conversations.info.

Each case stores a factory agent bound to one Slack channel under one bot
identity, a GitHub work item and its requests, and the work item's thread:
kickoff-rooted for the origin role, reserved by the production
``reserve_factory_slack_public_root`` for the public role. The decision is
offered, refreshed and answered by the production ``factory_decisions``
functions (``propose_scope``, ``apply_decision``) on a work item the in-memory
governed port governs, with the pilot workflow enrolled by the production store.

The offer's inputs carry the repository, its URL, the category, evidence and
changed paths; the rendered public posts are checked for none of them.
"""

from __future__ import annotations

import asyncio
import sys
import uuid
from collections.abc import Awaitable, Callable, Iterator
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import pytest
from aiohttp import web
from aiohttp.test_utils import TestServer
from curie_api import factory_decisions as fd
from curie_api.config import get_settings
from curie_api.factory_autonomy import (
    AutonomyLevel,
    BoundWorkflow,
    Decision,
    DecisionReceipt,
    FactoryDefault,
    PolicyUpdated,
    ScopeClassification,
)
from curie_api.factory_autonomy_levels import LEVELS
from curie_api.factory_autonomy_store import (
    PostgresPolicySettings,
    compare_and_set_in,
    enroll_workflow_in,
)
from curie_api.forges.registry import forges_registry
from curie_api.forges.types import Actor, RepositoryRef, TrackerIssueRef
from curie_channel_gateway.slack.slack_sink import SlackReplyAdapter
from curie_worker.factory_slack_progress import (
    DECISION_LEVELS,
    FactorySlackProgressLoop,
    PostgresFactorySlackStore,
    render_decision,
)
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine, async_sessionmaker, create_async_engine

from apps.api.tests.conftest import _disposable_db as _disposable_db
from apps.api.tests.conftest import clean_db as clean_db
from apps.api.tests.conftest import identity_fence_backend as identity_fence_backend
from apps.api.tests.conftest import identity_fence_key as identity_fence_key
from apps.api.tests.conftest import migrated as migrated
from apps.api.tests.test_factory_slack_runtime import DEFAULT_TOKEN, FakeSlack, SlackCall

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "api" / "tests"))

from forge_fakes.github import (  # noqa: E402
    INSTALLATION_ID,
    REPO,
    REPO_ID,
    factory_env,
    github_repository_binding,
)

ADMIN = Actor(id="platform-key", login="platform key")


@pytest.mark.parametrize(
    ("level", "question", "reply"),
    [(4, "at the Autonomous level", "4"), (None, "of unknown scope", "unknown")],
)
def test_decision_prompt_is_terse(level: int | None, question: str, reply: str) -> None:
    body = render_decision("D-12345678v1", level, True, category="shared_contract")
    assert body.splitlines()[:2] == [
        f"🙋 This run needs your decision (D-12345678v1): may it make this fix {question}?",
        "Category: shared_contract",
    ]
    assert f"allow once D-12345678v1 level {reply}" in body
    assert ("always allow D-12345678v1 level 4" in body) == (level == 4)
    assert "Proposed level:" not in body
WRITER = Actor(id="583231", login="octocat")
WORKFLOW_ID = 7
BASE_SHA = "c0ffee" + "0" * 34
FACTORY_TOKEN = "xoxb-EXAMPLE-FACTORY"
# What the offer is built from and a restricted surface must never show.
PATH = "services/vault-sentinel/contract.py"
EVIDENCE = f"{PATH}: shared service contract evidence-sentinel"
SHARED = ScopeClassification(
    category="shared_contract", evidence=(EVIDENCE,), required_level=AutonomyLevel.AUTONOMOUS
)
PATCH = (
    f"diff --git a/{PATH} b/{PATH}\n"
    "index 1111111..2222222 100644\n"
    f"--- a/{PATH}\n"
    f"+++ b/{PATH}\n"
    "@@ -1 +1 @@\n"
    "-old\n"
    "+new\n"
).encode()
NEVER_PUBLIC = (REPO, "github.com", "https://", "shared_contract", "evidence-sentinel", PATH)
# The kind filter of a worker from before the decision kinds (this change's base).
OLDER_WORKER_KINDS = (
    "'root', 'card', 'needs_person', 'ready', 'maintenance', "
    "'steering_queued', 'steering_applied', 'steering_refused'"
)


def test_the_worker_levels_mirror_the_api_level_table() -> None:
    assert [(level.name, level.description) for level in LEVELS] == list(DECISION_LEVELS)
    assert [int(level.level) for level in LEVELS] == list(range(len(DECISION_LEVELS)))


# --- fixture state -------------------------------------------------------------------


def _run[T](work: Callable[[AsyncEngine], Awaitable[T]]) -> T:
    async def go() -> T:
        engine = create_async_engine(get_settings().database_url)
        try:
            return await work(engine)
        finally:
            await engine.dispose()

    return asyncio.run(go())


def _sql(statement: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
    async def go(engine: AsyncEngine) -> list[dict[str, Any]]:
        async with engine.begin() as connection:
            result = await connection.execute(text(statement), params or {})
            return [dict(row) for row in result.mappings()] if result.returns_rows else []

    return _run(go)


@dataclass
class Thread:
    """One factory agent, its work item and the work item's Slack thread."""

    agent_id: uuid.UUID
    work_item_id: uuid.UUID
    first_request: uuid.UUID
    identity: str
    channel: str
    root_ts: str
    public: bool
    item: fd.GovernedItem
    slack: FakeSlack = field(default_factory=FakeSlack)
    policy_moves: int = 0

    @property
    def posts_table(self) -> str:
        return "factory_slack_public_posts" if self.public else "factory_slack_posts"

    def posts(self) -> list[dict[str, Any]]:
        return _sql(
            f"SELECT post_key, kind, payload, posted_at, failed_at, last_error, attempts, "
            f"lease_owner FROM curie.{self.posts_table} WHERE work_item_id = :id "
            "ORDER BY sequence, rank, ordinal, id",
            {"id": self.work_item_id},
        )

    def post(self, key: str) -> dict[str, Any]:
        (row,) = [row for row in self.posts() if row["post_key"] == key]
        return row

    def replies(self) -> list[SlackCall]:
        return [
            call
            for call in self.slack.delivered_posts(FACTORY_TOKEN)
            if call.params.get("thread_ts") == self.root_ts
        ]

    def texts(self, prefix: str) -> list[str]:
        return [call.text for call in self.replies() if call.text.startswith(prefix)]

    def offers(self) -> list[str]:
        return self.texts("🙋 This run needs your decision (")

    def store(self, engine: AsyncEngine, owner: str) -> PostgresFactorySlackStore:
        return PostgresFactorySlackStore(
            engine, schema=get_settings().db_schema, lease_owner=owner, public_role=self.public
        )

    def deliver(
        self,
        *,
        owner: str = "decision-worker",
        kinds: str | None = None,
        materialize: bool = True,
    ) -> None:
        """One pass of a worker process: materialize (unless told not to), then deliver.

        ``kinds`` replaces the store's delivered kinds, so the claim and
        earlier-post reads run as a worker built with that filter would.
        """

        async def work(engine: AsyncEngine, slack_url: str) -> None:
            store = self.store(engine, owner)
            if kinds is not None:
                store._delivered_kinds = kinds
            loop = FactorySlackProgressLoop(
                store=store,
                replies=SlackReplyAdapter(
                    DEFAULT_TOKEN,
                    identity_tokens={self.identity: FACTORY_TOKEN},
                    base_url=slack_url,
                ),
                interval_seconds=0.05,
                batch_limit=50,
            )
            if materialize:
                await store.materialize()
            for _ in range(100):
                if not await loop.deliver_once():
                    break

        self._with_slack(work)

    def materialize(self) -> None:
        async def work(engine: AsyncEngine, _slack_url: str) -> None:
            await self.store(engine, "decision-worker").materialize()

        self._with_slack(work)

    def _with_slack(self, work: Callable[[AsyncEngine, str], Awaitable[None]]) -> None:
        async def go(engine: AsyncEngine) -> None:
            app = web.Application()
            app.router.add_route("*", "/api/{method}", self.slack.handle)
            server = TestServer(app, host="127.0.0.1")
            await server.start_server()
            try:
                await work(engine, f"http://127.0.0.1:{server.port}/api/")
            finally:
                await server.close()

        _run(go)


def _thread(*, public: bool) -> Thread:
    tag = uuid.uuid4().hex[:8]
    agent_id, work_item_id, request_id = uuid.uuid4(), uuid.uuid4(), uuid.uuid4()
    identity, channel = f"factory-decisions-{tag}", f"C0DEC{tag.upper()}"
    _sql(
        "INSERT INTO curie.agents (id, name, factory_slack_since, factory_public_slack_channel) "
        "VALUES (:id, :name, now() - interval '1 hour', :public)",
        {"id": agent_id, "name": f"acme-factory-{tag}", "public": channel if public else None},
    )
    _sql(
        "INSERT INTO curie.agent_channels (id, agent_id, kind, address, adapter) "
        "VALUES (:id, :agent, 'slack', :channel, :identity)",
        {"id": uuid.uuid4(), "agent": agent_id, "channel": channel, "identity": identity},
    )
    _sql(
        "INSERT INTO curie.work_items "
        "(id, tracker_kind, tracker_host, tracker_scope_id, tracker_issue_id, "
        "code_host_kind, code_host_host, repository_project_id, repository_path, "
        "code_host_installation_id, agent_id, conversation_id, next_sequence) "
        "VALUES (:id, 'github', 'github.com', :scope, '41', 'github', 'github.com', "
        ":scope, :repo, :installation, :agent, :conversation, 2)",
        {
            "id": work_item_id,
            "scope": str(REPO_ID),
            "repo": REPO,
            "installation": INSTALLATION_ID,
            "agent": agent_id,
            "conversation": f"decisions-{tag}",
        },
    )
    _sql(
        "INSERT INTO curie.execution_requests "
        "(id, work_item_id, sequence, status, wait_deadline, started_at, "
        "execution_deadline, execution_attempts, runtime_owner, runtime_epoch, "
        "runtime_heartbeat_expires_at) "
        "VALUES (:id, :item, 1, 'running', now() + interval '5 minutes', "
        "now() - interval '1 minute', now() + interval '2 hours', 1, 'fixture-runner', 7, "
        "now() + interval '5 minutes')",
        {"id": request_id, "item": work_item_id},
    )
    root_ts = f"1800000300.{uuid.uuid4().int % 10**6:06d}"
    if public:
        # The admission path's reservation, then the public root as its first post.
        _sql(
            "SELECT curie.reserve_factory_slack_public_root(:item, 1, false)",
            {"item": work_item_id},
        )
    else:
        # A kickoff thread is rooted at the person's message, with its card already posted.
        _sql(
            "INSERT INTO curie.factory_slack_threads "
            "(work_item_id, agent_id, channel_identity, channel, root_ts, card_ts, "
            "first_sequence, origin) "
            "VALUES (:item, :agent, :identity, :channel, :root, :card, 1, 'kickoff')",
            {
                "item": work_item_id,
                "agent": agent_id,
                "identity": identity,
                "channel": channel,
                "root": root_ts,
                "card": f"{root_ts}1",
            },
        )
    repository = RepositoryRef("github", "github.com", str(REPO_ID), REPO)
    item = fd.GovernedItem(
        work_item_id=work_item_id,
        factory=agent_id,
        workflow=BoundWorkflow(repository=repository, workflow_id=WORKFLOW_ID),
        base_sha=BASE_SHA,
        issue=TrackerIssueRef("github", "github.com", str(REPO_ID), "41"),
        repository=repository,
        installation_id=INSTALLATION_ID,
    )
    thread = Thread(agent_id, work_item_id, request_id, identity, channel, root_ts, public, item)
    if public:
        thread.slack.public_channels.add(channel)
        thread.deliver()
        (root,) = thread.slack.roots(FACTORY_TOKEN)
        thread.root_ts = str(root.response["ts"])
    return thread


def _offer(thread: Thread) -> fd.DecisionView:
    async def go(engine: AsyncEngine) -> fd.DecisionView:
        sessions = async_sessionmaker(engine, expire_on_commit=False)
        async with sessions.begin() as session:
            forges = forges_registry(get_settings()).config
            await enroll_workflow_in(session, thread.agent_id, thread.item.workflow, ADMIN, forges)
        effective = await PostgresPolicySettings(sessions).resolve(
            thread.agent_id, thread.item.workflow
        )
        async with sessions.begin() as session:
            pending = await fd.propose_scope(
                session,
                request_id=thread.first_request,
                item=thread.item,
                classification=SHARED,
                effective=effective,
                patch=PATCH,
                base_sha=BASE_SHA,
            )
        assert isinstance(pending, fd.DecisionPending), pending
        return pending.view

    return _run(go)


def _answer(thread: Thread, view: fd.DecisionView, choice: str, source: str) -> fd.ApplyOutcome:
    decision = Decision(
        work_item_id=thread.work_item_id,
        question_id=view.id,
        question_version=view.question_version,
        choice=choice,  # type: ignore[arg-type]
        displayed_level=view.required_level,
        actor=WRITER,
        receipt=DecisionReceipt(surface="slack", source_id=source),
    )

    async def go(engine: AsyncEngine) -> fd.ApplyOutcome:
        return await fd.apply_decision(
            async_sessionmaker(engine, expire_on_commit=False),
            decision,
            governed=fd.InMemoryGovernedWorkItems(thread.item),
        )

    return _run(go)


def _move_policy(thread: Thread) -> None:
    """Change the factory default, so an offered "always allow" is re-presented.

    The default starts at Guided; each move flips it, so every move is a change.
    """

    thread.policy_moves += 1
    level = AutonomyLevel.SUPERVISED if thread.policy_moves % 2 else AutonomyLevel.GUIDED

    async def go(engine: AsyncEngine) -> None:
        sessions = async_sessionmaker(engine, expire_on_commit=False)
        current = await PostgresPolicySettings(sessions).resolve(
            thread.agent_id, thread.item.workflow
        )
        async with sessions.begin() as session:
            changed = await compare_and_set_in(
                session,
                thread.agent_id,
                FactoryDefault(level=level),
                current.version,
                ADMIN,
            )
        assert isinstance(changed, PolicyUpdated), changed

    _run(go)


def _refresh(thread: Thread, view: fd.DecisionView) -> fd.DecisionView:
    """The policy moved, so "always allow" re-presents the offer at the next version."""

    _move_policy(thread)
    refreshed = _answer(thread, view, "always", f"refresh-{view.question_version}").view
    assert refreshed is not None and refreshed.question_version == view.question_version + 1
    return refreshed


@pytest.fixture
def factory_db(monkeypatch: pytest.MonkeyPatch, clean_db: None, tmp_path: Path) -> Iterator[None]:
    binding = github_repository_binding(repo=REPO, repo_id=REPO_ID)
    for key, value in factory_env(tmp_path, bindings=[binding]).items():
        monkeypatch.setenv(key, value)
    get_settings.cache_clear()
    try:
        yield
    finally:
        get_settings.cache_clear()


def _never_public(text_: str) -> None:
    for secret in NEVER_PUBLIC:
        assert secret not in text_, (secret, text_)
    assert "<@" not in text_ and "<!" not in text_, text_


# --- the public role ------------------------------------------------------------------


def test_public_decision_posts_render_an_allowlisted_projection_with_empty_payloads(
    factory_db: None,
) -> None:
    thread = _thread(public=True)
    view = _offer(thread)
    ref = view.reference

    thread.deliver()

    (offer,) = thread.offers()
    assert offer == (
        f"🙋 This run needs your decision ({ref}): "
        "may it make this fix at the Autonomous level?\n"
        "Please mention this app in a reply in this thread, with one of these lines:\n"
        f"allow once {ref} level 4\n"
        f"always allow {ref} level 4"
    )
    _never_public(offer)

    _answer(thread, view, "once", "public-1")
    thread.deliver()

    (resolved,) = thread.texts("👌 Decision ")
    assert resolved == (
        f"👌 Decision {ref}: "
        "allowed once at level 4 (Autonomous). There's nothing more you need to do."
    )
    _never_public(resolved)
    decision_posts = [row for row in thread.posts() if row["kind"].startswith("decision")]
    assert [(row["post_key"], row["payload"]) for row in decision_posts] == [
        (f"decision:{view.id}:v1", {}),
        (f"decision_resolved:{view.id}", {}),
    ]
    assert all(row["posted_at"] is not None for row in decision_posts)
    # The origin outbox holds nothing for a public thread.
    assert (
        _sql(
            "SELECT kind FROM curie.factory_slack_posts WHERE work_item_id = :id",
            {"id": thread.work_item_id},
        )
        == []
    )

    # A later pass owes nothing more.
    calls = len(thread.slack.calls)
    thread.deliver()
    assert [call for call in thread.slack.calls[calls:] if call.method == "chat.postMessage"] == []


# --- the origin role and an older worker ------------------------------------------------


def test_an_older_worker_neither_delivers_decision_posts_nor_is_held_back_by_them(
    factory_db: None,
) -> None:
    thread = _thread(public=False)
    view = _offer(thread)
    ref = view.reference
    # A later request ended needing a person: a reply ordered after the decision.
    later = uuid.uuid4()
    _sql(
        "INSERT INTO curie.execution_requests "
        "(id, work_item_id, sequence, status, wait_deadline, started_at, "
        "execution_deadline, execution_attempts, terminal_at, terminal_cause) "
        "VALUES (:id, :item, 2, 'failed', now() + interval '5 minutes', "
        "now() - interval '1 minute', now() + interval '2 hours', 1, now(), "
        "'runner_failed')",
        {"id": later, "item": thread.work_item_id},
    )
    # This version's materialize records both owed replies.
    thread.materialize()
    assert [row["post_key"] for row in thread.posts()] == [
        f"decision:{view.id}:v1",
        f"needs_person:{later}",
    ]

    # An older worker: its claim and earlier-post reads filter the kinds it knows.
    thread.deliver(owner="older-worker", kinds=OLDER_WORKER_KINDS, materialize=False)

    assert thread.post(f"needs_person:{later}")["posted_at"] is not None
    owed = thread.post(f"decision:{view.id}:v1")
    assert (owed["posted_at"], owed["attempts"], owed["lease_owner"]) == (None, 0, None)
    assert thread.offers() == []

    # This version delivers it, with the category on the private thread.
    thread.deliver()

    (offer,) = thread.offers()
    assert offer.startswith(
        f"🙋 This run needs your decision ({ref}): "
        "may it make this fix at the Autonomous level?\n"
        "Category: shared_contract\n"
        "Please mention this app in a reply in this thread, with one of these lines:"
    ), offer
    for secret in (REPO, "https://", "evidence-sentinel", PATH):
        assert secret not in offer, (secret, offer)
    assert thread.post(f"decision:{view.id}:v1")["payload"] == {}


def test_a_refreshed_offer_posts_again_and_an_offer_answered_before_delivery_is_never_sent(
    factory_db: None,
) -> None:
    thread = _thread(public=False)
    first = _offer(thread)
    thread.deliver()
    assert len(thread.offers()) == 1

    second = _refresh(thread, first)
    thread.deliver()
    offers = thread.offers()
    assert [line.split("\n", 1)[0] for line in offers] == [
        f"🙋 This run needs your decision ({first.reference}): "
        "may it make this fix at the Autonomous level?",
        f"🙋 This run needs your decision ({second.reference}): "
        "may it make this fix at the Autonomous level?",
    ]

    # A third offer is recorded, then answered before any worker sends it.
    third = _refresh(thread, second)
    thread.materialize()
    answered = _answer(thread, third, "once", "origin-once")
    assert answered.view is not None and answered.view.state == "allowed_once"
    thread.deliver()

    skipped = thread.post(f"decision:{first.id}:v3")
    assert skipped["posted_at"] is None
    assert (skipped["failed_at"] is not None, skipped["last_error"]) == (
        True,
        "decision_superseded",
    )
    assert thread.offers() == offers
    assert thread.texts("👌 Decision ") == [
        f"👌 Decision {third.reference}: "
        "allowed once at level 4 (Autonomous). There's nothing more you need to do."
    ]


def test_a_root_says_that_help_is_needed_while_a_decision_waits(factory_db: None) -> None:
    thread = _thread(public=False)
    _sql(
        "INSERT INTO curie.factory_slack_posts "
        "(work_item_id, post_key, kind, sequence, rank, ordinal, payload, posted_at) "
        "VALUES (:id, 'root', 'root', 0, 0, 0, '{}'::jsonb, now())",
        {"id": thread.work_item_id},
    )
    _sql(
        "UPDATE curie.factory_slack_threads SET root_status = 'working' WHERE work_item_id = :id",
        {"id": thread.work_item_id},
    )

    async def status(engine: AsyncEngine) -> str | None:
        store = thread.store(engine, "decision-worker")
        async with store.held_root(thread.work_item_id, thread.root_ts) as held:
            return held.status if held is not None else None

    assert _run(status) == "working"
    view = _offer(thread)
    assert _run(status) == "needs_help"
    _answer(thread, view, "once", "status-1")
    assert _run(status) == "working"
