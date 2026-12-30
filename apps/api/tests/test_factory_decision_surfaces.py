"""One factory work-item decision across GitHub, Slack and the console (ADR 0299).

The offline acceptance scenario: no model session, and every surface on the
same decision in one process. The real ``create_app()`` with its lifespan and
real OIDC principal sessions (`personal_enrollment_support`) serves the policy
stop (``POST /work-items/scope`` with the ``wir`` capability the internal mint
route issues), the work item read, the autonomy readback and the console
answer route. The GitHub surface runs through the webhook route's factory arm
(`github_factory.handle_factory_delivery`), the poll pass
(`factory_poll_intake.poll_once`) and the webhook-mode retry drain
(`factory_label_reconcile.drain_webhook_answer_retries`). The Slack surface is
the steer route's handler (`factory_slack.steer`) fed the receipt the
dispatcher builds from an ``app_mention``, and the worker's progress loop
(`curie_worker.factory_slack_progress`) renders the decision post.

Stand-ins, each at an external seam and shared by every surface so a person's
GitHub authority answers the same wherever they reply:

1. GitHub REST: `Hub`, the comment store of `forge_fakes.github.IssueCommentsAPI`
   plus ``GET /user/{account_id}``
   (https://docs.github.com/en/rest/users/users#get-a-user-using-their-id) and
   a one-shot 502 on the permission read, as GitHub answers a server error
   (https://docs.github.com/en/rest/using-the-rest-api/troubleshooting-the-rest-api).
2. Slack Web API: ``FakeSlack`` of test_factory_slack_runtime.py.
3. The base commit read: test_factory_scope.py's catalog files.

The governed item port is the production one (`fd.ScheduledGovernedWorkItems`):
every work item here is stored the way scheduled intake leaves it admitted, an
unsettled ``factory_scheduled_items`` row naming the WorkItem, its issue and the
factory's sole GitHub binding, with no trigger label on the WorkItem or its
issue.
"""

from __future__ import annotations

import asyncio
import concurrent.futures
import json
import re
import sys
import time
import uuid
from collections.abc import Iterator
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import httpx
import pytest
from aiohttp import web
from aiohttp.test_utils import TestServer

sys.path.insert(0, str(Path(__file__).resolve().parent))

import factory_run_support as tr
import personal_enrollment_support as enrollment
import test_factory_decision_github as gh
from curie_api import factory_decision_github as fdg
from curie_api import factory_decisions as fd
from curie_api import workitem_dispatch
from curie_api.config import get_settings
from curie_api.factory_autonomy import BoundWorkflow
from curie_api.factory_autonomy_store import enroll_workflow_in
from curie_api.factory_label_reconcile import drain_webhook_answer_retries
from curie_api.forges.hosts import repository_ref
from curie_api.forges.registry import forges_registry
from curie_api.github_app import _RESOLVERS
from curie_api.models import DEFAULT_TENANT_ID, ChannelIdentity, ProviderInstallation
from curie_api.routers import work_item_issue
from curie_channel_gateway.slack.slack_sink import SlackReplyAdapter
from curie_worker.factory_slack_progress import FactorySlackProgressLoop, PostgresFactorySlackStore
from fastapi.testclient import TestClient
from forge_fakes.github import (
    REPO,
    REPO_ID,
    IssueCommentsAPI,
    factory_env,
    fake_installation_tokens,
    github_repository_binding,
)
from forge_fakes.github_comments import _rows
from personal_enrollment_support import FakeCustodyStore, Owner
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, create_async_engine
from test_factory_decision_console import _autonomy, _link, _work_item
from test_factory_decision_github import (
    MAINTAINER,
    READER,
    WRITER,
    Job,
    Site,
    _always,
    _code,
    _decision,
    _decision_comments,
    _deliver,
    _once,
    _override,
    _poll,
    _receipts,
    _requests,
    _status,
)
from test_factory_decision_scope import CONTRACT, SCOPE_URL
from test_factory_decision_scope import _body as _scope_body
from test_factory_decision_slack import CHANNEL, Person, Run, World, _reply
from test_factory_scope import BASE as CATALOG
from test_factory_scope import DictFiles, Opener
from test_factory_slack_runtime import DEFAULT_TOKEN, Account, FakeSlack

WORKFLOW_ID = 7
FACTORY_TOKEN = "xoxb-EXAMPLE-SURFACES"
CONSOLE_WRITER = {"id": 7301, "login": "console-writer", "type": "User"}
CONSOLE_READER = {"id": 7302, "login": "console-reader", "type": "User"}
# What every GitHub write here may be: a comment create on an issue or an edit of one.
COMMENT_WRITE = re.compile(rf"/repos/{re.escape(REPO)}/issues/(\d+/comments|comments/\d+)")
# A rendered mention: GitHub ``@login`` or Slack ``<@U...>`` / ``<!here>``.
MENTION = re.compile(r"@(?!\u200b)|<@|<!(?!--)")


class _ProcessLost(Exception):
    """The API process dies inside the apply transaction."""


# --- the shared GitHub stand-in --------------------------------------------------------


class Hub(IssueCommentsAPI):
    """`IssueCommentsAPI` for every surface: comments and permissions as it keeps
    them, plus the account read by immutable id, one-shot permission failures
    and a log of every write.

    ``add_account`` and ``take_pause`` let the Slack suite's ``World`` and its
    ``GitHubTransport`` serve from here too.
    """

    def __init__(self) -> None:
        super().__init__()
        self.logins: dict[int, str] = {}
        self.permission_failures = 0
        self.writes: list[tuple[str, str, bytes]] = []

    def grant(self, user: dict[str, Any], role: str) -> None:
        super().grant(user, role)
        self.logins[int(user["id"])] = str(user["login"])

    def add_account(self, account: Account) -> None:
        self.grant({"id": account.account_id, "login": account.login}, account.permission)

    def take_pause(self, request: httpx.Request) -> bool:
        return False

    def handle(self, request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if request.method != "GET":
            self.writes.append((request.method, path, request.content))
        if self.permission_failures and path.endswith("/permission"):
            self.permission_failures -= 1
            return httpx.Response(502, json={"message": "Server Error"})
        account = re.fullmatch(r"/user/(\d+)", path)
        if account is not None and request.method == "GET":
            login = self.logins.get(int(account.group(1)))
            if login is None:
                return httpx.Response(404, json={"message": "Not Found"})
            return httpx.Response(
                200, json={"id": int(account.group(1)), "login": login, "type": "User"}
            )
        return super().handle(request)


# --- the stack -------------------------------------------------------------------------


@dataclass
class Stack:
    client: TestClient
    platform: dict[str, str]
    hub: Hub
    site: Site
    issuer: str
    agent_id: uuid.UUID
    other_agent_id: uuid.UUID
    team: str
    identity: str
    slack: FakeSlack = field(default_factory=FakeSlack)

    @property
    def governed(self) -> ScheduledRows:
        return self.site.governed  # type: ignore[return-value]


class ScheduledRows:
    """What `gh._scheduled` adds, stored as scheduled intake admits it, and
    read back only through the production port."""

    def __init__(self) -> None:
        self.items: dict[uuid.UUID, fd.GovernedItem] = {}
        self.port = fd.ScheduledGovernedWorkItems()

    def add(self, item: fd.GovernedItem) -> None:
        (binding,) = _rows(
            "SELECT id FROM curie.agent_channels WHERE agent_id = :agent AND kind = 'github'",
            {"agent": item.factory},
        )
        _sql(
            "INSERT INTO curie.factory_scheduled_items "
            "(id, code_host_kind, code_host_host, repository_project_id, repository_path, "
            "work_item_key, generation, agent_id, binding_id, request_id, policy_level, "
            "policy_version, policy_source, wrapper_workflow_id, wrapper_run_id, "
            "wrapper_attempt, cron, target_ref, child_workflow_id, child_run_id, "
            "child_attempt, job, assertion, head_sha, failed_at, failed_head_sha, "
            "issue_number, work_item_id) "
            "VALUES (:id, :kind, :host, :scope, :path, :key, 1, :agent, :binding, :request, "
            "2, 1, 'default', :workflow, :run, 1, '0 3 * * *', 'main', 77, :run, 1, 'test', "
            "'shared contract holds', :base, now(), :base, :issue, :item)",
            {
                "id": uuid.uuid4(),
                "kind": item.repository.kind,
                "host": item.repository.host,
                "scope": item.repository.project_id,
                "path": item.repository.path,
                "key": f"nightly/{item.issue.issue_id}",
                "agent": item.factory,
                "binding": binding["id"],
                "request": uuid.uuid4(),
                "workflow": item.workflow.workflow_id,
                "run": int(item.issue.issue_id),
                "base": item.base_sha,
                "issue": int(item.issue.issue_id),
                "item": item.work_item_id,
            },
        )
        self.items[item.work_item_id] = item


def _sql(statement: str, params: dict[str, Any]) -> None:
    tr._exec(statement, params)


def _insert_agent(agent_id: uuid.UUID, *, slack_identity: str | None) -> None:
    _sql(
        "INSERT INTO curie.agents (id, tenant_id, name, repo_full_name, factory_slack_since) "
        "VALUES (:id, :tenant, :name, :repo, now() - interval '1 hour')",
        {
            "id": agent_id,
            "tenant": DEFAULT_TENANT_ID,
            "name": f"acme-factory-{agent_id.hex[:8]}",
            "repo": REPO,
        },
    )
    if slack_identity is None:
        return
    # The GitHub surface a poll pass walks, and the Slack route the worker posts to.
    _sql(
        "INSERT INTO curie.agent_channels (id, agent_id, tenant_id, kind, address) "
        "VALUES (:id, :agent, :tenant, 'github', :repo)",
        {"id": uuid.uuid4(), "agent": agent_id, "tenant": DEFAULT_TENANT_ID, "repo": REPO},
    )
    _sql(
        "INSERT INTO curie.agent_channels (id, agent_id, tenant_id, kind, address, adapter) "
        "VALUES (:id, :agent, :tenant, 'slack', :channel, :identity)",
        {
            "id": uuid.uuid4(),
            "agent": agent_id,
            "tenant": DEFAULT_TENANT_ID,
            "channel": CHANNEL,
            "identity": slack_identity,
        },
    )


@pytest.fixture
def stack(clean_db: None, monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> Iterator[Stack]:
    env = factory_env(
        tmp_path,
        intake="webhook",
        bindings=[github_repository_binding(repo=REPO, repo_id=REPO_ID)],
    )
    env["CURIE_WORK_ITEM_WAIT_BUDGET_SECONDS"] = "30"
    fake_installation_tokens(monkeypatch, gh._Credentials())
    hub = Hub()
    for user, role in (
        (WRITER, "write"),
        (MAINTAINER, "maintain"),
        (READER, "read"),
        (CONSOLE_WRITER, "write"),
        (CONSOLE_READER, "read"),
    ):
        hub.grant(user, role)
    # Every surface (the scope route, GitHub, Slack and the console) reads the
    # production port through `fd.governed_work_items`, left unpatched.
    governed = ScheduledRows()
    opener = Opener(DictFiles(CATALOG))
    monkeypatch.setattr(work_item_issue, "scope_base_files", lambda *_args: opener)
    _RESOLVERS.clear()
    tag = uuid.uuid4().hex[:8].upper()
    team, identity = f"T0SRF{tag}", f"factory-surfaces-{tag.lower()}"
    with (
        enrollment.identity_provider() as idp,
        enrollment.environment(env),
        enrollment.enrollment_app(FakeCustodyStore()) as client,
    ):
        app: Any = client.app
        original = app.state.http_client
        app.state.http_client = httpx.AsyncClient(transport=httpx.MockTransport(hub.handle_async))
        agent_id, other_agent_id = uuid.uuid4(), uuid.uuid4()
        _insert_agent(agent_id, slack_identity=identity)
        _insert_agent(other_agent_id, slack_identity=None)
        repository = repository_ref(get_settings(), path=REPO, project_id=REPO_ID)
        workflow = BoundWorkflow(repository=repository, workflow_id=WORKFLOW_ID)
        site = Site(hub, gh.Faults(), agent_id, governed, workflow, hub.handle_async)  # type: ignore[arg-type]

        async def setup() -> None:
            forges = forges_registry(get_settings()).config
            async with site.sessions.begin() as session:
                # The pilot workflow of this factory, and the same workflow
                # enrolled by another factory: the unrelated policy.
                await enroll_workflow_in(session, agent_id, workflow, gh.ADMIN, forges)
                await enroll_workflow_in(session, other_agent_id, workflow, gh.ADMIN, forges)
                # The receiving Slack workspace and the bot identity on it.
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

        site.call(setup)
        try:
            yield Stack(
                client=client,
                platform={"X-API-Key": get_settings().api_key},
                hub=hub,
                site=site,
                issuer=idp.issuer,
                agent_id=agent_id,
                other_agent_id=other_agent_id,
                team=team,
                identity=identity,
            )
        finally:
            closing = app.state.http_client
            app.state.http_client = original
            asyncio.run(closing.aclose())
            # The console owners are principals of the default tenant: leave
            # none behind for a later test on this worker's database.
            assert _drop_console_owners() == 0
    _RESOLVERS.clear()


def _drop_console_owners() -> int:
    """Delete the console owners `enrollment.seed_owner` created and every row
    that references them; return how many survived."""

    mark = {"mark": f"{enrollment.pe.MARK}%"}
    owned = "SELECT id FROM curie.principals WHERE idp_subject LIKE :mark"
    references = _rows(
        "SELECT k.conrelid::regclass::text AS tab, a.attname AS col FROM pg_constraint k "
        "JOIN pg_attribute a ON a.attrelid = k.conrelid AND a.attnum = ANY (k.conkey) "
        "WHERE k.contype = 'f' AND k.confrelid = 'curie.principals'::regclass"
    )
    for reference in references:
        _sql(f"DELETE FROM {reference['tab']} WHERE {reference['col']} IN ({owned})", mark)
    _sql("DELETE FROM curie.principals WHERE idp_subject LIKE :mark", mark)
    (left,) = _rows("SELECT count(*) AS n FROM curie.principals WHERE idp_subject LIKE :mark", mark)
    return int(left["n"])


# --- one stopped run -------------------------------------------------------------------


@dataclass
class Case:
    """A scheduled run stopped at the policy, as each surface reaches it."""

    job: Job
    capability: str
    world: World
    view: fd.DecisionView

    @property
    def work_item_id(self) -> uuid.UUID:
        return self.job.work_item_id


def _stopped(stack: Stack, number: int) -> Case:
    """A running request on a label-less WorkItem with a mapped Slack thread,
    stopped by ``POST /work-items/scope`` with one outstanding decision."""

    job = gh._scheduled(stack.site, number)
    root_ts = f"1800000100.{number:06d}"
    _sql(
        "INSERT INTO curie.factory_slack_threads "
        "(work_item_id, agent_id, channel_identity, channel, root_ts, card_ts, "
        "first_sequence, origin) "
        "VALUES (:item, :agent, :identity, :channel, :root, :card, 1, 'kickoff')",
        {
            "item": job.work_item_id,
            "agent": stack.agent_id,
            "identity": stack.identity,
            "channel": CHANNEL,
            "root": root_ts,
            "card": f"{root_ts}1",
        },
    )
    minted = stack.client.post(
        tr.MINT_URL,
        headers=enrollment.WORKER_HEADERS,
        json={"execution_request_id": str(job.request_id), "publication_recovery": False},
    )
    assert minted.status_code == 200, minted.text
    capability = minted.json()["capability"]

    stop = stack.client.post(
        SCOPE_URL, headers={"X-Curie-Issue-Read": capability}, json=_scope_body(CONTRACT)
    )
    assert stop.status_code == 200, stop.text
    assert stop.json()["outcome"] == "decision_pending", stop.json()

    async def read() -> fd.DecisionView | None:
        async with stack.site.sessions() as session:
            return await fd.decision_view(session, job.work_item_id)

    view = stack.site.call(read)
    assert view is not None and view.outstanding
    assert stop.json()["decision"]["reference"] == view.reference
    item = stack.governed.items[job.work_item_id]
    run = Run(job.work_item_id, job.request_id, root_ts, item)
    world = World(stack.agent_id, run, run, view, stack.hub, stack.team, stack.identity)  # type: ignore[arg-type]
    return Case(job, capability, world, view)


# --- each surface's answer ---------------------------------------------------------------


def _github(
    stack: Stack, case: Case, body: str, user: dict[str, Any], path: str = "webhook"
) -> tuple[dict[str, Any], gh.Answer | None]:
    comment = stack.hub.add_comment(case.job.number, body, user=user)
    return comment, _deliver(stack.site, path, comment, case.job.number)


def _console_owner(stack: Stack, account: dict[str, Any]) -> Owner:
    """A signed-in principal of the factory's tenant linked to ``account``."""

    owner = enrollment.seed_owner(DEFAULT_TENANT_ID, issuer=stack.issuer)
    _link(stack, owner, account_id=int(account["id"]))  # type: ignore[arg-type]
    return owner


def _console(
    stack: Stack, case: Case, owner: Owner, choice: str, *, key: uuid.UUID | None = None
) -> httpx.Response:
    view = case.view
    level = view.required_level
    return stack.client.post(
        f"/agents/{stack.agent_id}/work-items/{case.work_item_id}/decision",
        headers=owner.headers(),
        json={
            "decision_id": str(view.id),
            "question_version": view.question_version,
            "choice": choice,
            "displayed_level": level if level == "unknown" else int(level),
            "request_key": str(key or uuid.uuid4()),
        },
    )


def _slack(case: Case, person: Person, choice: str) -> tuple[str, dict[str, Any]]:
    return case.world.steer(person, _reply(choice, case.view.reference, "4"))


# --- reading back ------------------------------------------------------------------------


def _policy(stack: Stack) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Every policy row of both factories: what an answer may never write but once."""

    return (
        _rows(
            "SELECT m.agent_id, t.policy_version AS version, "
            "t.default_autonomy_level AS default_level, t.updated_by_id "
            "FROM curie.coworker_teams t "
            "JOIN curie.coworker_team_members m ON m.team_id = t.id "
            "ORDER BY m.agent_id"
        ),
        _rows(
            "SELECT m.agent_id, tr.workflow_id, wt.autonomy_override AS override_level, "
            "wt.updated_by_id, wt.updated_by_login "
            "FROM curie.coworker_work_types wt "
            "JOIN curie.coworker_work_type_triggers tr ON tr.work_type_id = wt.id "
            "JOIN curie.coworker_team_members m ON m.team_id = wt.team_id "
            "WHERE tr.trigger_kind = 'ci_workflow' AND tr.enabled "
            "ORDER BY m.agent_id, tr.workflow_id"
        ),
    )


def _policy_version(stack: Stack) -> int:
    (row,) = _rows(
        "SELECT t.policy_version AS version FROM curie.coworker_teams t "
        "JOIN curie.coworker_team_members m ON m.team_id = t.id WHERE m.agent_id = :id",
        {"id": stack.agent_id},
    )
    return int(row["version"])


def _snapshot(stack: Stack, case: Case) -> tuple[Any, ...]:
    return (_decision(case.view), _receipts(case.view), _requests(case.job), _policy(stack))


def _slack_offers(stack: Stack, case: Case) -> list[str]:
    """One worker pass (materialize, then deliver) of the origin role, and the
    replies it posted in the run's thread."""

    async def go() -> None:
        engine = create_async_engine(get_settings().database_url)
        app = web.Application()
        app.router.add_route("*", "/api/{method}", stack.slack.handle)
        server = TestServer(app, host="127.0.0.1")
        await server.start_server()
        try:
            store = PostgresFactorySlackStore(
                engine,
                schema=get_settings().db_schema,
                lease_owner="surfaces-worker",
                public_role=False,
            )
            loop = FactorySlackProgressLoop(
                store=store,
                replies=SlackReplyAdapter(
                    DEFAULT_TOKEN,
                    identity_tokens={stack.identity: FACTORY_TOKEN},
                    base_url=f"http://127.0.0.1:{server.port}/api/",
                ),
                interval_seconds=0.05,
                batch_limit=50,
            )
            await store.materialize()
            for _ in range(100):
                if not await loop.deliver_once():
                    break
        finally:
            await server.close()
            await engine.dispose()

    asyncio.run(go())
    return [
        call.text
        for call in stack.slack.delivered_posts(FACTORY_TOKEN)
        if call.params.get("thread_ts") == case.world.run.root_ts
        and call.text.startswith(f"Factory run {case.work_item_id} needs one call (")
    ]


def _resolved(stack: Stack, case: Case, result: str) -> None:
    """Exactly one answer bound: the decision is ``result`` and the run has its
    one continuation."""

    row = _decision(case.view)
    assert row["state"] == result, row
    continuation = fd.continuation_request_id(case.view.id)
    assert row["continuation_request_id"] == continuation
    assert _requests(case.job) == [case.job.request_id, continuation]
    assert [outcome for *_, outcome in _receipts(case.view)].count(result) == 1


# --- 1. one decision, the same on every surface -------------------------------------------


def test_one_decision_reads_the_same_on_github_slack_and_the_console(stack: Stack) -> None:
    case = _stopped(stack, 8101)
    view, ref = case.view, case.view.reference
    assert (ref, view.question_version, view.offered) == (
        f"D-{view.id.hex[:8]}v1",
        1,
        ("once", "always"),
    )
    once, always = f"allow once {ref} level 4", f"always allow {ref} level 4"

    # GitHub: the one marked comment the scope route delivered after its commit.
    (comment,) = _decision_comments(stack.site, case.job, view)
    assert f"`{once}`" in comment["body"] and f"`{always}`" in comment["body"]
    assert MENTION.search(comment["body"]) is None, comment["body"]

    # Slack: the worker's post in the run's mapped thread.
    (offer,) = _slack_offers(stack, case)
    assert offer.startswith(
        f"Factory run {case.work_item_id} needs one call ({ref}): "
        "allow this repair at Autonomous?"
    )
    assert once in offer.splitlines() and always in offer.splitlines()
    assert MENTION.search(offer) is None, offer

    # The console: the work item read carries the same reference, version and choices.
    decision = _work_item(stack, case)["decision"]  # type: ignore[arg-type]
    assert (decision["id"], decision["reference"], decision["question_version"]) == (
        str(view.id),
        ref,
        1,
    )
    assert (decision["offered"], decision["required_level"], decision["state"]) == (
        ["once", "always"],
        4,
        "outstanding",
    )
    assert MENTION.search(json.dumps(decision)) is None, decision

    # Nobody was assigned or mentioned: GitHub saw only comment writes, none naming anyone.
    assert stack.hub.writes, "the decision comment was never written"
    for method, path, body in stack.hub.writes:
        assert method in ("POST", "PATCH") and COMMENT_WRITE.fullmatch(path), (method, path)
        written = json.loads(body)
        assert set(written) == {"body"}, written
        assert MENTION.search(written["body"]) is None, written["body"]


# --- 2. one surface decides, the others see the outcome ------------------------------------


def test_a_console_allow_once_is_already_decided_on_slack_and_github(stack: Stack) -> None:
    case = _stopped(stack, 8201)
    policy = _policy(stack)
    owner = _console_owner(stack, CONSOLE_WRITER)

    applied = _console(stack, case, owner, "once")
    assert applied.status_code == 200, applied.text
    assert applied.json()["result"] == "allowed_once"

    delivery, slack = _slack(case, case.world.person(), "once")
    assert (slack["outcome"], slack["reason"]) == ("decision_already_decided", "once"), slack
    comment, answer = _github(stack, case, _once(case.view), WRITER)
    assert _code(answer) == fdg.SUPERSEDED

    _resolved(stack, case, "allowed_once")
    assert [(surface, outcome) for surface, _, outcome in _receipts(case.view)] == [
        ("console", "allowed_once"),
        ("slack", "superseded"),
        ("github", "superseded"),
    ]
    assert ("slack", delivery, "superseded") in _receipts(case.view)
    assert ("github", str(comment["id"]), "superseded") in _receipts(case.view)
    assert _policy(stack) == policy
    row = _decision(case.view)
    assert (row["surface"], row["actor_login"]) == ("console", CONSOLE_WRITER["login"])


def test_a_github_always_allow_is_already_decided_on_the_console_and_slack(
    stack: Stack,
) -> None:
    case = _stopped(stack, 8202)
    version = _policy_version(stack)

    _comment, answer = _github(stack, case, _always(case.view), MAINTAINER)
    assert _status(answer) == fdg.ALLOWED_ALWAYS_STATUS
    assert _policy_version(stack) == version + 1
    policy = _policy(stack)

    owner = _console_owner(stack, CONSOLE_WRITER)
    later = _console(stack, case, owner, "always")
    assert later.status_code == 409, later.text
    detail = later.json()["detail"]
    assert detail["code"] == "already_decided"
    assert detail["decision"]["outcome"]["actor"] == {
        "id": str(MAINTAINER["id"]),
        "login": MAINTAINER["login"],
    }
    _delivery, slack = _slack(case, case.world.person(), "always")
    assert (slack["outcome"], slack["reason"]) == ("decision_already_decided", "always"), slack

    _resolved(stack, case, "always_allowed")
    assert [(surface, outcome) for surface, _, outcome in _receipts(case.view)] == [
        ("github", "always_allowed"),
        ("console", "superseded"),
        ("slack", "superseded"),
    ]
    # Exactly one policy write: the later answers changed nothing.
    assert _policy(stack) == policy
    assert _override(stack.site)["override_level"] == 4


# --- 3. people who may not decide, on every surface -----------------------------------------


@pytest.mark.parametrize("decider", ["github", "slack", "console"])
def test_unrelated_actors_are_refused_everywhere_and_an_eligible_one_decides_once(
    stack: Stack, decider: str
) -> None:
    case = _stopped(stack, 8301 + ["github", "slack", "console"].index(decider))
    before = _snapshot(stack, case)

    # GitHub: a collaborator with read access only.
    _comment, answer = _github(stack, case, _once(case.view), READER)
    assert _code(answer) == fdg.NOT_ELIGIBLE
    # Slack: a sender with no linked GitHub account, then one whose account reads only.
    _d, unlinked = _slack(case, case.world.person(accounts=0), "once")
    assert unlinked["outcome"] == "code_host_identity_missing", unlinked
    _d, reader = _slack(case, case.world.person(permission="read"), "once")
    assert (reader["outcome"], reader["reason"]) == ("decision_not_eligible", "actor_not_eligible")
    # The console: a signed-in principal whose linked account reads only.
    refused = _console(stack, case, _console_owner(stack, CONSOLE_READER), "once")
    assert refused.status_code == 403, refused.text
    assert refused.json()["detail"]["code"] == "not_eligible"

    assert _snapshot(stack, case) == before
    assert _decision(case.view)["state"] == "outstanding"

    # Liveness: someone who may start factory work decides it, once.
    if decider == "github":
        _comment, answer = _github(stack, case, _once(case.view), WRITER)
        assert _status(answer) == fdg.ALLOWED_ONCE_STATUS
    elif decider == "slack":
        _d, applied = _slack(case, case.world.person(), "once")
        assert applied["outcome"] == "decision_applied", applied
    else:
        response = _console(stack, case, _console_owner(stack, CONSOLE_WRITER), "once")
        assert response.status_code == 200, response.text
    _resolved(stack, case, "allowed_once")
    assert [surface for surface, _, _ in _receipts(case.view)] == [decider]
    assert _policy(stack) == before[3]


# --- 4. two surfaces at once ------------------------------------------------------------


def _waiting_on_locks(count: int) -> None:
    deadline = time.monotonic() + 30.0
    while time.monotonic() < deadline:
        (row,) = _rows(
            "SELECT count(*) AS waiting FROM pg_stat_activity "
            "WHERE datname = current_database() AND wait_event_type = 'Lock'"
        )
        if row["waiting"] >= count:
            return
        time.sleep(0)  # each pass is a database round trip
    raise AssertionError("the answers never waited on the held WorkItem row")


def test_concurrent_console_and_github_answers_bind_once(stack: Stack) -> None:
    case = _stopped(stack, 8401)
    version = _policy_version(stack)
    owner = _console_owner(stack, CONSOLE_WRITER)
    comment = stack.hub.add_comment(case.job.number, _always(case.view), user=MAINTAINER)

    pool = concurrent.futures.ThreadPoolExecutor(max_workers=2)
    try:
        # A third session holds the WorkItem row until both answers wait on it.
        with enrollment.row_locked(
            "SELECT 1 FROM curie.work_items WHERE id = :id FOR UPDATE", {"id": case.work_item_id}
        ):
            console = pool.submit(_console, stack, case, owner, "always")
            github = pool.submit(_deliver, stack.site, "webhook", comment, case.job.number)
            _waiting_on_locks(2)
            assert not console.done() and not github.done()
        console_answer, github_answer = console.result(timeout=60), github.result(timeout=60)
    finally:
        pool.shutdown(wait=True)

    outcomes = {
        "console": (
            "always_allowed"
            if console_answer.status_code == 200
            else console_answer.json()["detail"]["code"]
        ),
        "github": _status(github_answer) if _code(github_answer) is None else _code(github_answer),
    }
    assert sorted(outcomes.values()) in (
        sorted(["always_allowed", fdg.SUPERSEDED]),
        sorted([fdg.ALLOWED_ALWAYS_STATUS, "already_decided"]),
    ), outcomes
    _resolved(stack, case, "always_allowed")
    assert sorted(outcome for *_, outcome in _receipts(case.view)) == [
        "always_allowed",
        "superseded",
    ]
    assert _policy_version(stack) == version + 1


# --- 5. the readback after always allow ----------------------------------------------------


def test_always_allow_on_github_reads_back_on_the_autonomy_route(stack: Stack) -> None:
    case = _stopped(stack, 8501)
    before = _autonomy(stack, stack.agent_id)  # type: ignore[arg-type]
    other = _autonomy(stack, stack.other_agent_id)  # type: ignore[arg-type]
    (enrolled,) = before["workflows"]
    assert (enrolled["override"], enrolled["effective"]) == (3, {"level": 3, "source": "override"})

    _comment, answer = _github(stack, case, _always(case.view), MAINTAINER)
    assert _status(answer) == fdg.ALLOWED_ALWAYS_STATUS

    after = _autonomy(stack, stack.agent_id)  # type: ignore[arg-type]
    (workflow,) = after["workflows"]
    assert workflow["workflow_id"] == WORKFLOW_ID
    assert workflow["override"] == 4
    assert workflow["effective"] == {"level": 4, "source": "override"}
    assert workflow["updated_by"] == {"id": str(MAINTAINER["id"]), "login": MAINTAINER["login"]}
    assert after["default"]["level"] == before["default"]["level"]
    assert after["version"] == before["version"] + 1
    assert _autonomy(stack, stack.other_agent_id) == other  # type: ignore[arg-type]


# --- 6. a process lost inside the apply ---------------------------------------------------


def test_a_process_lost_after_the_policy_write_resumes_once_from_the_poll_pass(
    stack: Stack, monkeypatch: pytest.MonkeyPatch
) -> None:
    case = _stopped(stack, 8601)
    before = _snapshot(stack, case)
    bumped = _policy_version(stack) + 1
    real = workitem_dispatch.create_answer_request
    reached: list[int] = []

    async def lost(session: AsyncSession, **kwargs: Any) -> Any:
        # The continuation is created after the policy write, in the same transaction.
        version = await session.scalar(
            text(
                "SELECT t.policy_version FROM curie.coworker_teams t "
                "JOIN curie.coworker_team_members m ON m.team_id = t.id WHERE m.agent_id = :id"
            ),
            {"id": stack.agent_id},
        )
        reached.append(int(version))
        raise _ProcessLost

    monkeypatch.setattr(workitem_dispatch, "create_answer_request", lost)
    comment = stack.hub.add_comment(case.job.number, _always(case.view), user=MAINTAINER)
    with pytest.raises(_ProcessLost):
        _deliver(stack.site, "webhook", comment, case.job.number)
    assert reached == [bumped]
    # Nothing the transaction wrote survived it.
    assert _snapshot(stack, case) == before

    # The restarted process's poll pass reads the same comment and applies it once.
    monkeypatch.setattr(workitem_dispatch, "create_answer_request", real)
    _poll(stack.site)
    _resolved(stack, case, "always_allowed")
    assert _receipts(case.view) == [("github", str(comment["id"]), "always_allowed")]
    assert _policy_version(stack) == bumped
    applied = _snapshot(stack, case)

    # Redelivered after the commit, by either door: the receipt answers, nothing new.
    assert _status(_deliver(stack.site, "webhook", comment, case.job.number)) == (
        "factory_duplicate"
    )
    _poll(stack.site)
    assert _snapshot(stack, case) == applied


# --- 7. a label-less scheduled issue -----------------------------------------------------
#
# Every WorkItem in this module is stored the way a scheduled run leaves it, with
# no trigger label on it or its issue, so each GitHub answer above already runs
# on one. test_factory_decision_github.py proves the rest of the scenario on the
# same label-less WorkItem:
# test_allow_once_by_a_write_collaborator_applies[webhook] and [poll] (an
# authorized reply applies through each door),
# test_refused_author_writes_nothing[*-read_collaborator] (an unauthorized one is
# refused, then a writer still applies),
# test_plain_comment_on_a_label_less_decision_issue_is_refused_as_before
# (``ordinary_comment``) and
# test_plain_answer_on_a_label_less_question_issue_is_refused_as_before
# (``trigger_label_absent``).


# --- 8. the webhook-mode answer retry drain --------------------------------------------------


def test_a_webhook_reply_deferred_by_github_is_applied_by_the_webhook_mode_drain(
    stack: Stack,
) -> None:
    case = _stopped(stack, 8801)
    stack.hub.permission_failures = 1

    comment, answer = _github(stack, case, _once(case.view), WRITER)

    assert answer is not None and answer.status_code == 503, answer
    assert _decision(case.view)["state"] == "outstanding" and _receipts(case.view) == []
    key = f"answer-retry:{comment['id']}"
    cursors = _rows("SELECT etags FROM curie.factory_poll_cursors")
    assert any(key in row["etags"] for row in cursors), cursors

    async def drain() -> None:
        await drain_webhook_answer_retries(stack.site.sessions, get_settings(), stack.site.http)

    stack.site.call(drain)

    _resolved(stack, case, "allowed_once")
    assert _receipts(case.view) == [("github", str(comment["id"]), "allowed_once")]
    cursors = _rows("SELECT etags FROM curie.factory_poll_cursors")
    assert not any(key in row["etags"] for row in cursors), cursors


def _refuse_next(stack: Stack, method: str, suffix: str) -> None:
    """The first ``method`` request to a path ending ``suffix`` answers 502."""

    handle = stack.hub.handle
    refused: list[str] = []

    def refusing(request: httpx.Request) -> httpx.Response:
        if request.method == method and request.url.path.endswith(suffix) and not refused:
            refused.append(request.url.path)
            stack.hub.writes.append((request.method, request.url.path, request.content))
            return httpx.Response(502, json={"message": "Server Error"})
        return handle(request)

    stack.hub.handle = refusing  # type: ignore[method-assign]


def _tick(stack: Stack) -> int:
    async def deliver() -> int:
        return await fdg.deliver_owed_decisions(
            stack.site.sessions, get_settings(), stack.site.http
        )

    return stack.site.call(deliver)


def _waits_out_the_retry_interval(stack: Stack, view: fd.DecisionView) -> None:
    """The deferred attempt was just recorded: the tick leaves the row alone
    inside the retry interval, then it is moved back past the interval."""

    assert _decision(view)["github_attempted_at"] is not None
    writes = len(stack.hub.writes)
    assert _tick(stack) == 0
    assert len(stack.hub.writes) == writes
    tr._exec(
        "UPDATE curie.factory_work_item_decisions "
        "SET github_attempted_at = github_attempted_at - make_interval(secs => :back) "
        "WHERE id = :id",
        {"id": view.id, "back": fd.GITHUB_RETRY_INTERVAL.total_seconds() + 1},
    )


def test_a_decision_comment_github_refused_at_the_stop_is_posted_by_the_webhook_mode_tick(
    stack: Stack,
) -> None:
    _refuse_next(stack, "POST", "/comments")
    case = _stopped(stack, 8901)

    assert _decision_comments(stack.site, case.job, case.view) == []
    assert _decision(case.view)["github_comment_state"] == "pending"

    _waits_out_the_retry_interval(stack, case.view)
    assert _tick(stack) == 1

    (comment,) = _decision_comments(stack.site, case.job, case.view)
    assert fdg.decision_marker(case.view.id) in comment["body"]
    assert _decision(case.view)["github_comment_state"] == "posted"
    writes = len(stack.hub.writes)
    assert _tick(stack) == 0
    assert len(stack.hub.writes) == writes


def test_a_resolution_whose_comment_edit_github_refused_is_refreshed_by_the_webhook_mode_tick(
    stack: Stack,
) -> None:
    case = _stopped(stack, 8902)
    (outstanding,) = _decision_comments(stack.site, case.job, case.view)
    _refuse_next(stack, "PATCH", f"/comments/{outstanding['id']}")

    _github(stack, case, _once(case.view), WRITER)

    _resolved(stack, case, "allowed_once")
    assert _decision(case.view)["github_comment_state"] == "pending"
    (comment,) = _decision_comments(stack.site, case.job, case.view)
    assert comment["body"] == outstanding["body"]
    assert "is resolved: allowed once" not in comment["body"]

    _waits_out_the_retry_interval(stack, case.view)
    assert _tick(stack) == 1

    (comment,) = _decision_comments(stack.site, case.job, case.view)
    assert "is resolved: allowed once" in comment["body"]
    assert _decision(case.view)["github_comment_state"] == "posted"
