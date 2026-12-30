"""A factory work-item decision answered in its run's mapped Slack thread (ADR 0299).

Two boundaries.

1. The internal steer route's handler (``factory_slack.steer``) on real
   Postgres. Each case stores a factory agent, two GitHub work items with a
   running request and a mapped Slack root each, the receiving Slack identity
   and its installation, and people with Slack and GitHub links, the rows the
   identity admin routes and the dispatch path leave. The factory's pilot
   workflow is enrolled through the production store, and the decision is
   offered by the production policy stop (``factory_decisions.propose_scope``)
   on a work item the in-memory governed port governs. Each delivery carries a
   receipt whose sender evidence the dispatcher's own reader
   (``slack_evidence``) builds from an ``app_mention`` event
   (https://docs.slack.dev/reference/events/app_mention). GitHub REST is
   ``GitHubTruth`` (shapes cited there).
2. ``test_factory_slack_runtime``'s steering stack (real API, Valkey and
   worker): the mention goes through the dispatcher's Bolt app and the
   worker's steering client, which acknowledges the answer in the thread.

A parsed decision reply never steers: no revision is admitted for it and no
steering ledger row is written, whatever its answer.
"""

from __future__ import annotations

import asyncio
import itertools
import uuid
from collections.abc import Awaitable, Callable, Iterator
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import httpx
import pytest
from curie_api import factory_decision_slack
from curie_api import factory_decisions as fd
from curie_api.config import Settings, get_settings
from curie_api.factory_autonomy import AutonomyLevel, BoundWorkflow, ScopeClassification
from curie_api.factory_autonomy_store import PostgresPolicySettings, enroll_workflow_in
from curie_api.factory_slack import GITHUB_HOST_KIND, steer
from curie_api.forges.config import ForgesConfig
from curie_api.forges.registry import build_registry, forges_registry
from curie_api.forges.types import Actor, RepositoryRef, TrackerIssueRef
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
from forge_fakes.github import (
    factory_env,
    fake_installation_tokens,
    forges_document,
    forges_env_json,
    github_repository_binding,
)
from forge_fakes.github_comments import _rows
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from test_factory_slack_runtime import (
    BASE_SHA,
    INSTALLATION_ID,
    REPO,
    REPO_ID,
    Account,
    Attempt,
    GitHubTransport,
    GitHubTruth,
    SteeringStack,
    SteerRun,
    _db,
    steering,  # noqa: F401
)

ADMIN = Actor(id="platform-key", login="platform key")
WORKFLOW_ID = 7
CHANNEL = "C0EXAMPLE8"
BOT_USER = "U0DECISIONBOT"
UNMAPPED_ROOT = "1800000999.000001"
SHARED = ScopeClassification(
    category="shared_contract",
    evidence=("services/api/contract.py: shared service contract",),
    required_level=AutonomyLevel.AUTONOMOUS,
)
PATCH = (
    b"diff --git a/services/api/contract.py b/services/api/contract.py\n"
    b"index 1111111..2222222 100644\n"
    b"--- a/services/api/contract.py\n"
    b"+++ b/services/api/contract.py\n"
    b"@@ -1 +1 @@\n"
    b"-old\n"
    b"+new\n"
)
_PEOPLE = itertools.count(1)
_TS = itertools.count(1)


def _reply(choice: str, reference: str, level: str) -> str:
    if choice == "once":
        return f"allow once {reference} level {level}"
    return f"always allow {reference} level {level}"


async def _offer(
    item: fd.GovernedItem,
    request_id: uuid.UUID,
    engine: Any,
    forges: ForgesConfig | None = None,
) -> fd.DecisionView:
    """The pilot workflow enrolled, then the policy stop offers one decision.

    ``forges`` is the config whose bindings list the repository, this
    process's own by default.
    """

    sessions = async_sessionmaker(engine, expire_on_commit=False)
    if forges is None:
        forges = forges_registry(get_settings()).config
    async with sessions.begin() as session:
        await enroll_workflow_in(session, item.factory, item.workflow, ADMIN, forges)
    effective = await PostgresPolicySettings(sessions).resolve(item.factory, item.workflow)
    async with sessions.begin() as session:
        pending = await fd.propose_scope(
            session,
            request_id=request_id,
            item=item,
            classification=SHARED,
            effective=effective,
            patch=PATCH,
            base_sha=BASE_SHA,
        )
    assert isinstance(pending, fd.DecisionPending), pending
    assert pending.view.offered == ("once", "always")
    return pending.view


def _govern(monkeypatch: pytest.MonkeyPatch, *items: fd.GovernedItem) -> None:
    """The in-memory governed port, composed where the Slack surface reads it."""

    port = fd.InMemoryGovernedWorkItems(*items)
    monkeypatch.setattr(factory_decision_slack, "governed_items", lambda _settings: port)


def _governed(factory: uuid.UUID, work_item_id: uuid.UUID, issue: int) -> fd.GovernedItem:
    repository = RepositoryRef("github", "github.com", str(REPO_ID), REPO)
    return fd.GovernedItem(
        work_item_id=work_item_id,
        factory=factory,
        workflow=BoundWorkflow(repository=repository, workflow_id=WORKFLOW_ID),
        base_sha=BASE_SHA,
        issue=TrackerIssueRef("github", "github.com", str(REPO_ID), str(issue)),
        repository=repository,
        installation_id=INSTALLATION_ID,
    )


def _decision(view: fd.DecisionView) -> dict[str, Any]:
    (row,) = _rows(
        "SELECT * FROM curie.factory_work_item_decisions WHERE id = :id", {"id": view.id}
    )
    return dict(row)


def _receipts(view: fd.DecisionView) -> list[dict[str, Any]]:
    return _rows(
        "SELECT surface, source_id, outcome FROM curie.factory_work_item_decision_receipts "
        "WHERE decision_id = :id ORDER BY created_at",
        {"id": view.id},
    )


def _requests(work_item_id: uuid.UUID) -> list[uuid.UUID]:
    return [
        row["id"]
        for row in _rows(
            "SELECT id FROM curie.execution_requests WHERE work_item_id = :id ORDER BY sequence",
            {"id": work_item_id},
        )
    ]


def _ledger(work_item_id: uuid.UUID) -> list[dict[str, Any]]:
    return _rows(
        "SELECT steering_id FROM curie.factory_steering_ledger WHERE work_item_id = :id",
        {"id": work_item_id},
    )


def _waiting(view: fd.DecisionView) -> None:
    """Nothing was decided: the decision is outstanding with its first offer."""

    row = _decision(view)
    assert (row["state"], row["question_version"]) == ("outstanding", 1), row
    assert row["continuation_request_id"] is None


# --- 1. the steer route's handler on Postgres --------------------------------------------


@dataclass
class Person:
    principal_id: uuid.UUID
    slack_user: str
    account_id: int
    login: str
    github_link_ids: list[uuid.UUID] = field(default_factory=list)


@dataclass
class Run:
    work_item_id: uuid.UUID
    request_id: uuid.UUID
    root_ts: str
    item: fd.GovernedItem


@dataclass
class World:
    """One factory, two governed runs with mapped roots, and a decision on the first."""

    factory: uuid.UUID
    run: Run
    other: Run
    view: fd.DecisionView
    truth: GitHubTruth
    # The receiving workspace and identity; per case, since installations outlive it.
    team: str
    identity: str
    deliveries: list[str] = field(default_factory=list)

    def call[T](self, work: Callable[[Any], Awaitable[T]]) -> T:
        """Run ``work(engine)`` on a loop and engine of its own."""

        async def go() -> T:
            engine = create_async_engine(get_settings().database_url)
            try:
                return await work(engine)
            finally:
                await engine.dispose()

        return asyncio.run(go())

    def person(
        self,
        *,
        slack: bool = True,
        accounts: int = 1,
        permission: str = "write",
    ) -> Person:
        """A principal with a Slack link (unless ``slack`` is False) and GitHub links."""

        n = next(_PEOPLE)
        slack_user = f"U0DEC{n:04d}"

        async def go(engine: Any) -> Person:
            async with async_sessionmaker(engine, expire_on_commit=False)() as session:
                principal = Principal(
                    tenant_id=DEFAULT_TENANT_ID,
                    idp_subject=f"acme-person-{uuid.uuid4().hex}",
                    type="human",
                )
                session.add(principal)
                await session.flush()
                if slack:
                    workspace = await find_or_create_namespace(
                        session,
                        tenant_id=DEFAULT_TENANT_ID,
                        provider="slack",
                        authority="",
                        kind="slack_workspace",
                        key=self.team,
                    )
                    session.add(_link(workspace.id, slack_user, principal.id))
                host = await find_or_create_namespace(
                    session,
                    tenant_id=DEFAULT_TENANT_ID,
                    provider="github",
                    authority="github.com",
                    kind=GITHUB_HOST_KIND,
                    key="github.com",
                )
                person = Person(principal.id, slack_user, 0, "")
                for index in range(accounts):
                    account_id = 7_000_000 + n * 10 + index
                    login = f"acme-dev-{n}-{index}"
                    self.truth.add_account(Account(account_id, login, permission))
                    link = _link(host.id, str(account_id), principal.id)
                    session.add(link)
                    await session.flush()
                    person.github_link_ids.append(link.id)
                    if index == 0:
                        person.account_id, person.login = account_id, login
                await session.commit()
                return person

        return self.call(go)

    def steer(
        self,
        person: Person,
        text_: str,
        *,
        root_ts: str | None = None,
        delivery_id: str | None = None,
        transport: httpx.AsyncBaseTransport | None = None,
    ) -> tuple[str, dict[str, Any]]:
        """One delivery of a threaded mention, decided by the steer route's handler."""

        delivery_id = delivery_id or f"Ev0DEC{uuid.uuid4().hex[:10].upper()}"
        self.deliveries.append(delivery_id)
        root = root_ts or self.run.root_ts
        message_ts = f"1800000700.{next(_TS):06d}"
        event = {
            "type": "app_mention",
            "channel": CHANNEL,
            "text": f"<@{BOT_USER}> {text_}",
            "ts": message_ts,
            "thread_ts": root,
            "team": self.team,
            "user": person.slack_user,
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
        data = FactorySlackSteerIn(
            delivery_id=delivery_id,
            channel_identity=self.identity,
            channel=CHANNEL,
            root_ts=root,
            author=person.slack_user,
            receipt={
                "version": 1,
                "delivery_id": delivery_id,
                "channel_identity": self.identity,
                "channel": CHANNEL,
                "root_ts": root,
                "message_ts": message_ts,
                "user_id": person.slack_user,
                "body": event["text"],
                "evidence": evidence,
            },
        )

        async def go(engine: Any) -> dict[str, Any]:
            async with (
                httpx.AsyncClient(transport=transport or GitHubTransport(self.truth)) as client,
                AsyncSession(bind=engine) as session,
            ):
                answer = await steer(session, data, settings=get_settings(), client=client)
                return answer.model_dump(exclude_none=True)

        return delivery_id, self.call(go)


def _link(namespace_id: uuid.UUID, native_id: str, principal_id: uuid.UUID) -> IdentityLink:
    return IdentityLink(
        tenant_id=DEFAULT_TENANT_ID,
        identity_namespace_id=namespace_id,
        provider_native_id=native_id,
        principal_id=principal_id,
        created_by_principal_id=principal_id,
        verification_source="admin_mapped",
    )


def _store_run(factory: uuid.UUID, identity: str, issue: int, root_ts: str) -> Run:
    """A GitHub work item, its running request and its kickoff-rooted Slack thread."""

    work_item_id, request_id = uuid.uuid4(), uuid.uuid4()
    _rows_write(
        "INSERT INTO curie.work_items "
        "(id, tracker_kind, tracker_host, tracker_scope_id, tracker_issue_id, "
        "code_host_kind, code_host_host, repository_project_id, repository_path, "
        "code_host_installation_id, agent_id, conversation_id, next_sequence) "
        "VALUES (:id, 'github', 'github.com', :scope, :issue, 'github', 'github.com', "
        ":scope, :repo, :installation, :agent, :conversation, 2)",
        {
            "id": work_item_id,
            "scope": str(REPO_ID),
            "issue": str(issue),
            "repo": REPO,
            "installation": INSTALLATION_ID,
            "agent": factory,
            "conversation": f"decisions-{work_item_id.hex}",
        },
    )
    _rows_write(
        "INSERT INTO curie.execution_requests "
        "(id, work_item_id, sequence, status, wait_deadline, started_at, "
        "execution_deadline, execution_attempts, runtime_owner, runtime_epoch, "
        "runtime_heartbeat_expires_at) "
        "VALUES (:id, :item, 1, 'running', now() + interval '5 minutes', "
        "now() - interval '1 minute', now() + interval '2 hours', 1, 'fixture-runner', 7, "
        "now() + interval '5 minutes')",
        {"id": request_id, "item": work_item_id},
    )
    _rows_write(
        "INSERT INTO curie.factory_slack_threads "
        "(work_item_id, agent_id, channel_identity, channel, root_ts, first_sequence, origin) "
        "VALUES (:item, :agent, :identity, :channel, :root, 1, 'kickoff')",
        {
            "item": work_item_id,
            "agent": factory,
            "identity": identity,
            "channel": CHANNEL,
            "root": root_ts,
        },
    )
    return Run(work_item_id, request_id, root_ts, _governed(factory, work_item_id, issue))


def _rows_write(statement: str, params: dict[str, Any]) -> None:
    async def go() -> None:
        engine = create_async_engine(get_settings().database_url)
        try:
            async with engine.begin() as connection:
                await connection.execute(text(statement), params)
        finally:
            await engine.dispose()

    asyncio.run(go())


@pytest.fixture
def world(monkeypatch: pytest.MonkeyPatch, clean_db: None, tmp_path: Path) -> Iterator[World]:
    binding = github_repository_binding(repo=REPO, repo_id=REPO_ID)
    for key, value in factory_env(tmp_path, bindings=[binding]).items():
        monkeypatch.setenv(key, value)
    get_settings.cache_clear()
    fake_installation_tokens(monkeypatch)
    try:
        factory = uuid.uuid4()
        _rows_write(
            "INSERT INTO curie.agents (id, name) VALUES (:id, :name)",
            {"id": factory, "name": f"acme-factory-{factory.hex[:8]}"},
        )
        tag = uuid.uuid4().hex[:8].upper()
        team, identity = f"T0DEC{tag}", f"factory-decisions-{tag.lower()}"
        run = _store_run(factory, identity, 41, "1800000100.000001")
        other = _store_run(factory, identity, 42, "1800000100.000002")

        async def receiving(engine: Any) -> None:
            async with async_sessionmaker(engine, expire_on_commit=False)() as session:
                installation = ProviderInstallation(
                    tenant_id=DEFAULT_TENANT_ID, provider="slack", external_account_id=team
                )
                session.add(installation)
                await session.flush()
                session.add(
                    ChannelIdentity(
                        tenant_id=DEFAULT_TENANT_ID,
                        provider="slack",
                        name=identity,
                        provider_installation_id=installation.id,
                    )
                )
                await session.commit()

        truth = GitHubTruth()
        built = World(factory, run, other, None, truth, team, identity)  # type: ignore[arg-type]
        built.call(receiving)
        built.view = built.call(lambda engine: _offer(run.item, run.request_id, engine))
        _govern(monkeypatch, run.item, other.item)
        yield built
    finally:
        get_settings.cache_clear()


def test_allow_once_from_a_linked_writer_resumes_the_run_once_and_a_redelivery_replays_it(
    world: World,
) -> None:
    view, ref = world.view, world.view.reference
    writer = world.person()

    delivery, answer = world.steer(writer, _reply("once", ref, "4"))

    assert answer == {
        "outcome": "decision_applied",
        "reason": "once",
        "decision_reference": ref,
        "replayed": False,
    }
    row = _decision(view)
    continuation = fd.continuation_request_id(view.id)
    assert row["state"] == "allowed_once"
    assert (row["actor_id"], row["actor_login"]) == (str(writer.account_id), writer.login)
    assert (row["surface"], row["source_id"]) == ("slack", delivery)
    assert row["continuation_request_id"] == continuation
    # The continuation is the one new request: the reply never steered.
    assert _requests(world.run.work_item_id) == [world.run.request_id, continuation]
    assert _ledger(world.run.work_item_id) == []

    # The same delivery again (its answer was lost): the recorded outcome, nothing new.
    _delivery, again = world.steer(writer, _reply("once", ref, "4"), delivery_id=delivery)
    assert again["outcome"] == "decision_applied", again
    assert _requests(world.run.work_item_id) == [world.run.request_id, continuation]
    assert _receipts(view) == [
        {"surface": "slack", "source_id": delivery, "outcome": "allowed_once"}
    ]

    # A later reply by anyone finds it decided and changes nothing.
    _delivery, later = world.steer(world.person(), _reply("once", ref, "4"))
    assert (later["outcome"], later["reason"]) == ("decision_already_decided", "once"), later
    assert _requests(world.run.work_item_id) == [world.run.request_id, continuation]


def test_always_allow_sets_only_this_workflows_override(world: World) -> None:
    view, ref = world.view, world.view.reference
    (before,) = _rows(
        "SELECT t.policy_version AS version, t.default_autonomy_level AS default_level "
        "FROM curie.coworker_teams t "
        "JOIN curie.coworker_team_members m ON m.team_id = t.id WHERE m.agent_id = :id",
        {"id": world.factory},
    )

    _delivery, answer = world.steer(world.person(), _reply("always", ref, "4"))

    assert (answer["outcome"], answer["reason"]) == ("decision_applied", "always"), answer
    row = _decision(view)
    assert row["state"] == "always_allowed"
    assert row["policy_version"] == before["version"] + 1
    (workflow,) = _rows(
        "SELECT tr.workflow_id, wt.autonomy_override AS override_level "
        "FROM curie.coworker_work_types wt "
        "JOIN curie.coworker_work_type_triggers tr ON tr.work_type_id = wt.id "
        "JOIN curie.coworker_team_members m ON m.team_id = wt.team_id "
        "WHERE m.agent_id = :id AND tr.trigger_kind = 'ci_workflow' AND tr.enabled",
        {"id": world.factory},
    )
    assert (workflow["workflow_id"], workflow["override_level"]) == (WORKFLOW_ID, 4)
    (after,) = _rows(
        "SELECT t.default_autonomy_level AS default_level FROM curie.coworker_teams t "
        "JOIN curie.coworker_team_members m ON m.team_id = t.id WHERE m.agent_id = :id",
        {"id": world.factory},
    )
    assert after["default_level"] == before["default_level"]
    assert row["continuation_request_id"] == fd.continuation_request_id(view.id)


def test_refused_replies_leave_the_decision_waiting_for_an_eligible_writer(world: World) -> None:
    view, ref = world.view, world.view.reference
    text_ = _reply("once", ref, "4")
    requests = _requests(world.run.work_item_id)

    unlinked = world.person(accounts=0)
    assert world.steer(unlinked, text_)[1]["outcome"] == "code_host_identity_missing"

    twice = world.person(accounts=2)
    assert world.steer(twice, text_)[1]["outcome"] == "code_host_identity_ambiguous"

    reader = world.person(permission="read")
    refused = world.steer(reader, text_)[1]
    assert (refused["outcome"], refused["reason"]) == (
        "decision_not_eligible",
        "actor_not_eligible",
    )

    stranger = world.person(slack=False)
    assert world.steer(stranger, text_)[1]["outcome"] == "sender_unverified"

    writer = world.person()
    # Another WorkItem's thread names no decision of this reference, and never steers it.
    wrong = world.steer(writer, text_, root_ts=world.other.root_ts)[1]
    assert (wrong["outcome"], wrong["decision_reference"]) == ("decision_not_found", ref)
    assert _requests(world.other.work_item_id) == [world.other.request_id]
    assert _ledger(world.other.work_item_id) == []

    unmapped = world.steer(writer, text_, root_ts=UNMAPPED_ROOT)[1]
    assert (unmapped["outcome"], unmapped["decision_reference"]) == ("not_mapped", ref)

    # A reply naming another level than the one offered changes nothing.
    stale = world.steer(writer, _reply("once", ref, "3"))[1]
    assert stale["outcome"] == "decision_stale", stale
    assert stale["current_decision_reference"] == ref

    _waiting(view)
    assert [row["outcome"] for row in _receipts(view)] == ["stale"]
    assert _requests(world.run.work_item_id) == requests
    assert _ledger(world.run.work_item_id) == []

    # Liveness: the linked writer still decides it.
    assert world.steer(writer, text_)[1]["outcome"] == "decision_applied"
    assert _decision(view)["state"] == "allowed_once"


def test_a_code_host_error_on_the_authority_read_leaves_the_decision_waiting(
    world: World,
) -> None:
    view, ref = world.view, world.view.reference
    writer = world.person()
    failures: list[str] = []

    class Failing(httpx.AsyncBaseTransport):
        async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
            if request.url.path.endswith("/permission"):
                failures.append(request.url.path)
                # A GitHub server error answers JSON with a ``message``:
                # https://docs.github.com/en/rest/using-the-rest-api/troubleshooting-the-rest-api
                return httpx.Response(502, json={"message": "Server Error"})
            return world.truth.handle(request)

    _delivery, answer = world.steer(writer, _reply("once", ref, "4"), transport=Failing())

    assert (answer["outcome"], answer["reason"]) == (
        "decision_unavailable",
        "authority_unavailable",
    ), answer
    assert failures, "the authority read never reached the code host"
    _waiting(view)
    assert _receipts(view) == []
    assert _requests(world.run.work_item_id) == [world.run.request_id]

    # Liveness: once the code host answers, the next reply decides it.
    assert world.steer(writer, _reply("once", ref, "4"))[1]["outcome"] == "decision_applied"


def test_a_link_revoked_between_the_authority_read_and_the_save_writes_nothing(
    world: World,
) -> None:
    view, ref = world.view, world.view.reference
    writer = world.person()
    (link_id,) = writer.github_link_ids

    class RevokingDuringRead(httpx.AsyncBaseTransport):
        """The permission read answers after the link is revoked and committed.

        The revoke is the column the identity admin revoke route sets; that
        route also takes the identity writer lease, which needs Valkey.
        """

        async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
            if request.url.path.endswith("/permission"):
                engine = create_async_engine(get_settings().database_url)
                try:
                    async with engine.begin() as connection:
                        await connection.execute(
                            text(
                                "UPDATE curie.identity_links SET revoked_at = now() WHERE id = :id"
                            ),
                            {"id": link_id},
                        )
                finally:
                    await engine.dispose()
            return world.truth.handle(request)

    _delivery, answer = world.steer(
        writer, _reply("once", ref, "4"), transport=RevokingDuringRead()
    )

    assert (answer["outcome"], answer["reason"]) == (
        "decision_not_eligible",
        "actor_not_eligible",
    ), answer
    _waiting(view)
    assert _receipts(view) == []
    assert _requests(world.run.work_item_id) == [world.run.request_id]

    # Liveness: a writer whose link holds decides it.
    assert world.steer(world.person(), _reply("once", ref, "4"))[1]["outcome"] == (
        "decision_applied"
    )


def test_a_mention_that_is_not_a_decision_reply_still_steers(world: World) -> None:
    writer = world.person()

    _delivery, answer = world.steer(writer, f"please also cover {world.view.reference}")

    assert not answer["outcome"].startswith("decision_"), answer
    assert "decision_reference" not in answer
    _waiting(world.view)


# --- 2. through the dispatcher and the worker (needs Valkey) -----------------------------


def _acknowledged(attempt: Attempt, outcome: str, headline: str) -> dict[str, Any]:
    reply = attempt.reply
    assert reply is not None, "the steer route was never asked"
    assert reply["outcome"] == outcome, f"{reply}"
    assert attempt.edits, "the placeholder was not edited with the answer"
    text_ = attempt.edits[-1].text
    assert headline in text_, text_
    assert f"Outcome: {outcome}" in text_, text_
    return reply


def _stack_item(stack: SteeringStack, run: SteerRun) -> fd.GovernedItem:
    return _governed(uuid.UUID(stack.agent_id), run.work_item_id, run.number)


def test_a_threaded_mention_decides_through_the_dispatcher_and_the_worker(
    steering: SteeringStack,  # noqa: F811
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    stack = steering
    run = stack.open_steered_run()
    other = stack.open_steered_run()
    item = _stack_item(stack, run)
    _govern(monkeypatch, item, _stack_item(stack, other))
    # The stack boots with no binding. A factory work item always comes from
    # one, so enrollment and the decision surface read a config that lists the
    # run's repository, as a deployment's own would.
    with monkeypatch.context() as scoped:
        bound = forges_document(bindings=[github_repository_binding()])
        scoped.setenv("CURIE_FORGES", forges_env_json(bound, tmp_path / "bound"))
        forges = Settings().forges
    registry = build_registry(forges)
    monkeypatch.setattr(factory_decision_slack, "forges_registry", lambda _settings: registry)
    view = _db(lambda engine: _offer(item, run.request_id, engine, forges))
    ref = view.reference
    writer = stack.person()

    # In another run's thread: refused, acknowledged, and that run is not steered.
    wrong = stack.steer(writer.slack_user, _reply("once", ref, "4"), thread_ts=other.root_ts)
    _acknowledged(
        wrong, "decision_not_found", f"No decision {ref} is waiting in this run's thread."
    )
    assert wrong.new_requests == []

    # A Slack account linked to no principal, at the queue boundary.
    stranger = stack.person(slack=False)
    _acknowledged(
        stack.steer_queued(stranger.slack_user, _reply("once", ref, "4"), thread_ts=run.root_ts),
        "sender_unverified",
        "its sender's Slack account is not linked to a GitHub account.",
    )

    stale = stack.steer(writer.slack_user, _reply("once", ref, "3"), thread_ts=run.root_ts)
    reply = _acknowledged(stale, "decision_stale", f"Decision {ref} is out of date")
    assert reply["current_decision_reference"] == ref
    assert f"The current decision is {ref}." in stale.edits[-1].text

    applied = stack.steer(writer.slack_user, _reply("once", ref, "4"), thread_ts=run.root_ts)
    _acknowledged(applied, "decision_applied", f"Decision {ref} recorded: allowed once.")
    continuation = fd.continuation_request_id(view.id)
    assert [request["id"] for request in applied.new_requests] == [continuation]
    assert stack.expected_request_id(applied.delivery) not in {
        request["id"] for request in stack.requests()
    }
    assert _decision(view)["state"] == "allowed_once"
    assert _ledger(run.work_item_id) == []
