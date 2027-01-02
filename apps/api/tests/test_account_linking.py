"""A refused person links their own Slack and GitHub accounts in service mode (ADR 0322).

Runs over the factory Slack steering stack (`test_factory_slack_runtime`): the
real API, dispatcher, worker, Postgres and Valkey. Only Slack's Web API and
GitHub are stand-ins. The browser is an HTTP client on the public origin, with
its own cookies.
"""

from __future__ import annotations

import asyncio
import base64
import hashlib
import json
import logging
import re
import types
import uuid
from collections.abc import Callable, Iterator
from typing import Any
from urllib.parse import parse_qs, urlsplit

import httpx
import pytest
from _migration_support import sql_dicts, sql_rows
from curie_api.config import Settings, get_settings
from curie_api.identity import account_linking, github_link
from curie_api.models import DEFAULT_TENANT_ID
from curie_telemetry.redact import RedactingLogFilter
from curie_worker import factory_steering
from fastapi.testclient import TestClient
from pydantic import SecretStr

from apps.api.tests.test_factory_slack_runtime import (
    REPO,
    TEAM,
    Account,
    Attempt,
    SlackCall,
    SteeringStack,
    SteerRun,
    _api_refused,
)
from apps.api.tests.test_factory_slack_runtime import steering as steering

ORIGIN = "https://console.example.com"
CALLBACK = ORIGIN + "/api/identity/connect/github/callback"
CLIENT_ID = "Iv1.example"
CLIENT_SECRET = "EXAMPLE-github-client-secret-sentinel"
USER_TOKEN = "ghu_EXAMPLEuserTokenSentinel0123456789"


class GitHubSignIn:
    """GitHub's sign-in endpoints, one account per authorization code.

    https://docs.github.com/en/apps/creating-github-apps/authenticating-with-a-github-app/generating-a-user-access-token-for-a-github-app
    https://docs.github.com/en/rest/users/users#get-the-authenticated-user
    https://docs.github.com/en/rest/apps/oauth-applications#delete-an-app-token
    """

    def __init__(self) -> None:
        self.codes: dict[str, dict[str, Any]] = {}
        self.challenges: dict[str, str] = {}
        self.account: dict[str, Any] = {}
        self.exchanges = self.revocations = 0
        #: Runs while GitHub answers one code exchange.
        self.during_exchange: Callable[[], None] | None = None

    def approve(self, authorize_url: str, account: Account) -> dict[str, str]:
        """The person signs in as ``account``; the callback query GitHub sends back."""

        url = urlsplit(authorize_url)
        assert f"{url.scheme}://{url.netloc}{url.path}" == (
            "https://github.com/login/oauth/authorize"
        )
        query = {name: values[0] for name, values in parse_qs(url.query).items()}
        assert query["client_id"] == CLIENT_ID
        assert query["redirect_uri"] == CALLBACK
        assert query["code_challenge_method"] == "S256"
        assert query["prompt"] == "select_account"
        code = uuid.uuid4().hex
        self.codes[code] = {"id": account.account_id, "login": account.login}
        self.challenges[code] = query["code_challenge"]
        return {"code": code, "state": query["state"]}

    async def handle(self, request: httpx.Request) -> httpx.Response:
        if request.url.path == "/login/oauth/access_token":
            self.exchanges += 1
            if self.during_exchange is not None:
                await asyncio.to_thread(self.during_exchange)
            form = {name: values[0] for name, values in parse_qs(request.content.decode()).items()}
            assert form["client_secret"] == CLIENT_SECRET
            assert form["redirect_uri"] == CALLBACK
            digest = hashlib.sha256(form["code_verifier"].encode()).digest()
            challenge = base64.urlsafe_b64encode(digest).rstrip(b"=").decode()
            account = self.codes.pop(form["code"], None)
            if account is None or self.challenges[form["code"]] != challenge:
                return httpx.Response(200, json={"error": "bad_verification_code"})
            self.account = account
            return httpx.Response(200, json={"access_token": USER_TOKEN, "token_type": "bearer"})
        if request.url.path == "/user":
            assert request.headers["Authorization"] == f"Bearer {USER_TOKEN}"
            return httpx.Response(200, json=self.account)
        assert request.method == "DELETE", request.url
        assert request.url.path == f"/applications/{CLIENT_ID}/token"
        self.revocations += 1
        return httpx.Response(204)


class Browser:
    """One person's browser on the public origin; ``/api`` is the Console's proxy path."""

    def __init__(self, client: TestClient) -> None:
        self.client = client
        self.cookies: dict[str, str] = {}

    def request(self, method: str, url: str, **kwargs: Any) -> httpx.Response:
        assert url.startswith(ORIGIN + "/api/"), url
        self.client.cookies.clear()
        headers = {"Accept": "text/html", **kwargs.pop("headers", {})}
        if self.cookies:
            headers["Cookie"] = "; ".join(f"{k}={v}" for k, v in self.cookies.items())
        response = self.client.request(
            method,
            ORIGIN + url.removeprefix(ORIGIN + "/api"),
            headers=headers,
            follow_redirects=False,
            **kwargs,
        )
        for header in response.headers.get_list("set-cookie"):
            assert "Secure" in header and "HttpOnly" in header and "samesite=lax" in header.lower()
            name, _, value = header.partition(";")[0].partition("=")
            if "Max-Age=0" in header:
                self.cookies.pop(name, None)
            else:
                self.cookies[name] = value
        self.client.cookies.clear()
        assert response.headers["cache-control"] == "private, no-store"
        return response

    def get(self, url: str, **kwargs: Any) -> httpx.Response:
        return self.request("GET", url, **kwargs)

    def sign_in(self, link: str, github: GitHubSignIn, account: Account) -> httpx.Response:
        """Open the link, sign in to GitHub and return the page to confirm on."""

        page = self.get(link)
        assert page.status_code == 200, page.text
        assert f'href="{urlsplit(link).path}/github"' in page.text
        start = self.get(link + "/github")
        assert start.status_code == 303
        back = self.get(CALLBACK, params=github.approve(start.headers["location"], account))
        assert back.status_code == 303, back.text
        assert ORIGIN + back.headers["location"] == link
        return self.get(link)

    def confirm(self, link: str, page: httpx.Response, origin: str = ORIGIN) -> httpx.Response:
        found = re.search(r'name="csrf" value="([^"]+)"', page.text)
        assert found is not None, page.text
        return self.request(
            "POST", link + "/confirm", data={"csrf": found[1]}, headers={"Origin": origin}
        )


@pytest.fixture
def github(monkeypatch: pytest.MonkeyPatch) -> GitHubSignIn:
    provider = GitHubSignIn()

    def client(**kwargs: Any) -> httpx.AsyncClient:
        return httpx.AsyncClient(
            transport=httpx.MockTransport(provider.handle), follow_redirects=False
        )

    monkeypatch.setattr(
        github_link, "httpx", types.SimpleNamespace(AsyncClient=client, HTTPError=httpx.HTTPError)
    )
    return provider


def _forget_people() -> None:
    """The database outlives a test, and these tests count its tokens, links and people."""

    mine = "(SELECT id FROM curie.principals WHERE idp_issuer LIKE 'github-app:%')"
    for statement in (
        "DELETE FROM curie.identity_connect_tokens",
        f"DELETE FROM curie.identity_audit_events WHERE principal_id IN {mine}",
        f"DELETE FROM curie.identity_links WHERE principal_id IN {mine}",
        f"DELETE FROM curie.principals WHERE id IN {mine}",
        "UPDATE curie.identity_links SET revoked_at = now() WHERE revoked_at IS NULL",
    ):
        sql_rows(statement)


@pytest.fixture
def stack(steering: SteeringStack, monkeypatch: pytest.MonkeyPatch) -> Iterator[SteeringStack]:
    """The steering stack with account linking set up as an operator sets it up."""

    settings = get_settings()
    assert settings.factory_model_auth_mode == "service" and not settings.oidc_enabled
    monkeypatch.setattr(settings, "factory_github_app_client_id", CLIENT_ID)
    monkeypatch.setattr(settings, "factory_github_app_client_secret", SecretStr(CLIENT_SECRET))
    monkeypatch.setattr(settings, "console_origin", ORIGIN)
    _forget_people()
    yield steering
    _forget_people()


_USERS = iter(range(1, 1000))


def _slack_user() -> str:
    return f"U0LINK{next(_USERS):03d}"


def _account(stack: SteeringStack, permission: str = "write") -> Account:
    n = next(_USERS)
    account = Account(81_000_000 + n, f"acme-self-{n}", permission)
    stack.github.add_account(account)
    return account


def _ask(stack: SteeringStack, user: str, run: SteerRun) -> tuple[Attempt, SlackCall | None]:
    """Mention the app in the run's thread; the attempt and the private message."""

    since = len(stack.slack.calls)
    attempt = stack.steer_queued(user, "Please rename the helper", thread_ts=run.root_ts)
    private = [c for c in stack.slack.calls[since:] if c.method == "chat.postEphemeral" and c.ok]
    assert len(private) <= 1
    return attempt, private[0] if private else None


def _button(call: SlackCall) -> str | None:
    blocks = call.params.get("blocks") or []
    blocks = json.loads(blocks) if isinstance(blocks, str) else blocks
    buttons = [
        element
        for block in blocks
        for element in block.get("elements", [])
        if element.get("type") == "button"
    ]
    if not buttons:
        return None
    (button,) = buttons
    assert button["text"]["text"] == "Link your accounts"
    return str(button["url"])


def _offered(stack: SteeringStack, user: str, run: SteerRun) -> str:
    attempt, private = _ask(stack, user, run)
    assert attempt.reply is not None and attempt.new_requests == []
    assert private is not None and private.ok and private.params["user"] == user
    link = _button(private)
    assert link is not None and link.startswith(ORIGIN + "/api/identity/connect/")
    return link


def _expire_spacing() -> None:
    """Let the next link be issued now, as a minute of waiting would."""

    sql_rows(
        "UPDATE curie.identity_connect_tokens SET created_at = created_at - interval '2 minutes'"
    )


def _links() -> list[dict[str, Any]]:
    return sql_dicts(
        "SELECT l.id, l.principal_id, l.provider_native_id, l.verification_source, "
        "l.display_label, n.provider, n.key FROM curie.identity_links l "
        "JOIN curie.identity_namespaces n ON n.id = l.identity_namespace_id "
        "WHERE l.revoked_at IS NULL ORDER BY n.provider"
    )


def _principals() -> list[dict[str, Any]]:
    return sql_dicts(
        "SELECT id, idp_issuer, idp_subject FROM curie.principals "
        "WHERE idp_issuer LIKE 'github-app:%'"
    )


def test_a_refused_person_links_both_accounts_and_is_then_accepted(
    stack: SteeringStack, github: GitHubSignIn
) -> None:
    # Other test files share this database and leave account_connected rows behind.
    prior_audit_ids = {
        row["id"]
        for row in sql_dicts(
            "SELECT id FROM curie.identity_audit_events "
            "WHERE event_type = 'identity.account_connected'"
        )
    }
    run, user, account = stack.open_steered_run(), _slack_user(), _account(stack)
    since = len(stack.slack.calls)
    refused, private = _ask(stack, user, run)
    _api_refused(refused, "sender_unverified")
    assert private is not None and private.params["user"] == user
    assert private.params["thread_ts"] == run.root_ts
    link = _button(private)
    assert link is not None
    # Nobody else in the thread sees the link.
    token = link.rsplit("/", 1)[1]
    others = [c for c in stack.slack.calls[since:] if c is not private]
    assert others and all(token not in c.haystack for c in others)
    [row] = sql_dicts("SELECT * FROM curie.identity_connect_tokens")
    assert row["token_hash"] == hashlib.sha256(token.encode()).hexdigest()
    assert row["provider_native_id"] == user and token not in str(row)

    browser = Browser(stack.client)
    page = browser.sign_in(link, github, account)
    assert user in page.text and TEAM in page.text and f"@{account.login}" in page.text
    assert "Confirm only if both accounts are yours." in page.text
    assert _links() == []  # signing in alone links nothing
    done = browser.confirm(link, page)
    assert done.status_code == 200 and "Accounts linked" in done.text
    assert browser.cookies == {}
    assert github.revocations == 1

    [person] = _principals()
    assert person["idp_subject"] == str(account.account_id)
    assert [
        (r["provider"], r["key"], r["provider_native_id"], r["principal_id"]) for r in _links()
    ] == [
        ("github", "github.com", str(account.account_id), person["id"]),
        ("slack", TEAM, user, person["id"]),
    ]
    assert {r["verification_source"] for r in _links()} == {"provider_event_verified"}
    audit = sql_dicts(
        "SELECT id, principal_id, actor FROM curie.identity_audit_events "
        "WHERE event_type = 'identity.account_connected'"
    )
    added = [row for row in audit if row["id"] not in prior_audit_ids]
    assert [(a["principal_id"], a["actor"]) for a in added] == [
        (person["id"], f"principal:{person['id']}")
    ] * 2

    accepted, private = _ask(stack, user, run)
    assert private is None and accepted.reply is not None
    assert accepted.reply["outcome"] == "admitted"
    (request,) = accepted.new_requests
    assert request["requester"] == f"github:{account.account_id}:{account.login}"
    # The link worked once.
    assert Browser(stack.client).get(link).status_code == 400
    # Signing in made no Console session and no administrator.
    assert not sql_rows(
        "SELECT id FROM curie.console_sessions WHERE principal_id = :id", {"id": person["id"]}
    )


def test_an_unlinked_person_links_and_then_answers_the_factorys_questions(
    stack: SteeringStack, github: GitHubSignIn
) -> None:
    from test_factory_question_slack import waiting_round

    number, work_item_id, root_ts = waiting_round(stack)
    user, account, text = _slack_user(), _account(stack), "Replace the rows on a re-run."
    since = len(stack.slack.calls)
    refused = stack.steer_queued(user, text, thread_ts=root_ts)
    assert refused.reply is not None and refused.new_requests == []
    assert (refused.reply["outcome"], refused.reply["reason"]) == (
        "answer_refused",
        "sender_unverified",
    )
    assert refused.edits[-1].text == (
        "🔗 Your Slack account isn't linked to a GitHub account, so this answer wasn't used. "
        "Nothing was copied to the ticket.\n"
        "Please see the private message in this thread for the next step, or answer on the "
        f"ticket:\nhttps://github.com/{REPO}/issues/{number}"
    )
    assert number not in stack.github.issue_comments
    (private,) = [c for c in stack.slack.calls[since:] if c.method == "chat.postEphemeral"]
    link = _button(private)
    assert private.params["user"] == user and link is not None

    browser = Browser(stack.client)
    assert browser.confirm(link, browser.sign_in(link, github, account)).status_code == 200
    # Linking alone answers nothing.
    assert number not in stack.github.issue_comments

    answered = stack.steer(user, text, thread_ts=root_ts)
    assert answered.edits[-1].text == "🚀 Thank you for your answer. The work is starting again."
    (copy,) = stack.github.issue_comments[number]
    assert f"**{account.login}** answered" in copy["body"] and f"> {text}" in copy["body"]
    (created,) = answered.new_requests
    assert (created["work_item_id"], created["status"]) == (work_item_id, "waiting"), created
    assert created["requester"] == f"github:{account.account_id}:{account.login}"


def test_an_unlinked_person_links_and_then_restarts_a_stopped_run(
    stack: SteeringStack, github: GitHubSignIn
) -> None:
    from test_factory_slack_restart import _stop

    _, _, root_ts = _stop(stack)
    user, account = _slack_user(), _account(stack)
    since = len(stack.slack.calls)
    refused = stack.steer_queued(user, "restart", thread_ts=root_ts)
    assert refused.reply is not None and refused.new_requests == []
    assert refused.reply["reason"] == "sender_unverified"
    assert "Please see the private message in this thread" in refused.edits[-1].text
    (private,) = [c for c in stack.slack.calls[since:] if c.method == "chat.postEphemeral"]
    link = _button(private)
    assert private.params["user"] == user and link is not None

    browser = Browser(stack.client)
    assert browser.confirm(link, browser.sign_in(link, github, account)).status_code == 200
    started = stack.steer_queued(user, "restart", thread_ts=root_ts)
    assert started.reply is not None and started.reply["outcome"] == "restart_started"
    (created,) = started.new_requests
    assert created["requester"] == f"github:{account.account_id}:{account.login}"


@pytest.mark.parametrize("why", ["off", "personal"])
def test_an_answer_keeps_the_ticket_notice_where_no_link_is_offered(
    stack: SteeringStack, monkeypatch: pytest.MonkeyPatch, why: str
) -> None:
    from test_factory_question_slack import waiting_round

    number, _, root_ts = waiting_round(stack)
    if why == "off":
        monkeypatch.setattr(get_settings(), "factory_account_linking_enabled", False)
    else:
        monkeypatch.setattr(get_settings(), "factory_model_auth_mode", "personal")
    since = len(stack.slack.calls)
    refused = stack.steer_queued(_slack_user(), "Yes.", thread_ts=root_ts)
    assert refused.edits[-1].text == (
        "🔗 Your Slack account isn't linked in Curie, so this answer wasn't used.\n"
        "Please answer on the ticket, or ask your Curie administrator to link your GitHub "
        f"account:\nhttps://github.com/{REPO}/issues/{number}"
    )
    assert not [c for c in stack.slack.calls[since:] if c.method == "chat.postEphemeral"]


def test_linking_gives_no_permission_the_github_account_does_not_have(
    stack: SteeringStack, github: GitHubSignIn
) -> None:
    run, user, reader = stack.open_steered_run(), _slack_user(), _account(stack, "read")
    link, browser = _offered(stack, user, run), Browser(stack.client)
    assert browser.confirm(link, browser.sign_in(link, github, reader)).status_code == 200
    refused, private = _ask(stack, user, run)
    _api_refused(refused, "not_authorized")
    assert private is None
    # The permission is read at each use, not at linking.
    reader.permission = "write"
    accepted, _ = _ask(stack, user, run)
    assert accepted.reply is not None and accepted.reply["outcome"] == "admitted"


@pytest.mark.parametrize(
    "setting,value,named",
    [
        ("factory_github_app_client_id", "", "factory.githubAppClientId"),
        (
            "factory_github_app_client_secret",
            SecretStr(""),
            "factory.githubAppClientSecretExistingSecret",
        ),
        ("console_origin", "", "console.origin (an https address)"),
        ("console_origin", "http://console.example.com", "console.origin (an https address)"),
        (
            "oidc_redirect_uri",
            "http://console.example.com/api/console/oidc/callback",
            "CURIE_OIDC_REDIRECT_URI (an https address)",
        ),
    ],
)
def test_a_missing_setting_is_named_and_no_link_is_issued(
    stack: SteeringStack, monkeypatch: pytest.MonkeyPatch, setting: str, value: Any, named: str
) -> None:
    monkeypatch.setattr(get_settings(), setting, value)
    refused, private = _ask(stack, _slack_user(), stack.open_steered_run())
    _api_refused(refused, "sender_unverified")
    assert private is not None and _button(private) is None
    assert f"Please ask the operator to set {named}." in private.text
    assert sql_dicts("SELECT * FROM curie.identity_connect_tokens") == []


def test_turning_linking_off_stops_new_and_open_links(
    stack: SteeringStack, github: GitHubSignIn, monkeypatch: pytest.MonkeyPatch
) -> None:
    run, account = stack.open_steered_run(), _account(stack)
    linked, late = _slack_user(), _slack_user()
    link, browser = _offered(stack, linked, run), Browser(stack.client)
    assert browser.confirm(link, browser.sign_in(link, github, account)).status_code == 200
    open_link, open_browser = _offered(stack, late, run), Browser(stack.client)
    page = open_browser.sign_in(open_link, github, _account(stack))

    monkeypatch.setattr(get_settings(), "factory_account_linking_enabled", False)
    assert open_browser.confirm(open_link, page).status_code in {400, 401}
    assert open_browser.get(open_link).status_code == 400
    refused, private = _ask(stack, late, run)
    _api_refused(refused, "sender_unverified")
    assert private is None
    assert "Your Slack account couldn't be verified for this workspace." in refused.edits[-1].text
    # A person linked before stays recognized.
    accepted, _ = _ask(stack, linked, run)
    assert accepted.reply is not None and accepted.reply["outcome"] == "admitted"


def test_a_second_mention_within_a_minute_points_to_the_first_link(stack: SteeringStack) -> None:
    run, user = stack.open_steered_run(), _slack_user()
    _offered(stack, user, run)
    refused, private = _ask(stack, user, run)
    _api_refused(refused, "sender_unverified")
    assert private is not None and _button(private) is None
    assert "A private link was already created for you" in private.text


@pytest.mark.parametrize("slow", [False, True])
def test_an_undelivered_private_message_is_said_in_the_thread(
    stack: SteeringStack, monkeypatch: pytest.MonkeyPatch, slow: bool
) -> None:
    run = stack.open_steered_run()
    if slow:
        monkeypatch.setattr(factory_steering, "_LINK_NOTICE_S", 0.2)
        stack.slack.hold_next(lambda method, _: method == "chat.postEphemeral")
    else:
        for _ in range(10):  # the gateway retries a refused post
            stack.slack.fail_next("chat.postEphemeral", token=None, error="user_not_in_channel")
    try:
        refused, _ = _ask(stack, _slack_user(), run)
        assert stack.slack.hold_entered.is_set() == slow
        _api_refused(refused, "sender_unverified")
        assert "could not be delivered" in refused.edits[-1].text
        assert stack.pending() == 0
    finally:
        stack.slack.hold_release.set()


@pytest.mark.parametrize("bad", ["forwarded", "replayed", "state", "verifier", "cancelled"])
def test_a_callback_that_is_not_this_browsers_own_sign_in_binds_nobody(
    stack: SteeringStack, github: GitHubSignIn, bad: str
) -> None:
    link, browser = _offered(stack, _slack_user(), stack.open_steered_run()), Browser(stack.client)
    browser.get(link)
    start = browser.get(link + "/github")
    params = github.approve(start.headers["location"], _account(stack))
    victim = browser
    if bad == "forwarded":
        # Someone else opens the callback URL, or an authorize URL started elsewhere.
        victim = Browser(stack.client)
    elif bad == "replayed":
        cookies = dict(browser.cookies)
        assert browser.get(CALLBACK, params=params).status_code == 303
        browser.cookies = cookies
    elif bad == "state":
        params["state"] = "A" * 43
    elif bad == "verifier":
        name = "__Host-curie_identity_connect_github"
        state = browser.cookies[name].split(".")[0]
        browser.cookies[name] = f"{state}.{'B' * 43}"
    else:
        params = {"state": params["state"], "error": "access_denied"}
    exchanges, people = github.exchanges, len(_principals())
    response = victim.get(CALLBACK, params=params)
    assert response.status_code == 400
    assert "This link can&#x27;t be used" in response.text or "can't be used" in response.text
    assert github.exchanges == exchanges
    assert len(_principals()) == people and _links() == []


def test_an_older_sign_in_cannot_replace_a_newer_one(
    stack: SteeringStack, github: GitHubSignIn
) -> None:
    """The person starts again while GitHub still answers the first callback."""

    link, browser = _offered(stack, _slack_user(), stack.open_steered_run()), Browser(stack.client)
    old, new = _account(stack), _account(stack)
    browser.get(link)
    first = github.approve(browser.get(link + "/github").headers["location"], old)
    second = Browser(stack.client)

    def overtake() -> None:
        github.during_exchange = None
        assert second.sign_in(link, github, new).status_code == 200

    github.during_exchange = overtake
    assert browser.get(CALLBACK, params=first).status_code == 400
    page = second.get(link)
    assert f"@{new.login}" in page.text
    assert second.confirm(link, page).status_code == 200
    assert str(new.account_id) in {r["provider_native_id"] for r in _links()}
    assert str(old.account_id) not in {p["idp_subject"] for p in _principals()}


def test_a_person_from_another_sign_in_gets_no_link_that_must_fail(stack: SteeringStack) -> None:
    run, person = stack.open_steered_run(), stack.person(github=False)
    refused, private = _ask(stack, person.slack_user, run)
    _api_refused(refused, "code_host_identity_missing")
    assert private is None


def test_a_person_of_another_github_host_gets_no_link_that_must_fail(
    stack: SteeringStack,
) -> None:
    run, person = stack.open_steered_run(), stack.person(github=False)
    sql_rows(
        "UPDATE curie.principals SET idp_issuer = 'github-app:ghe.example.com' WHERE id = :id",
        {"id": person.principal_id},
    )
    refused, private = _ask(stack, person.slack_user, run)
    _api_refused(refused, "code_host_identity_missing")
    assert private is None


def test_the_confirmation_needs_this_browsers_proof_and_origin(
    stack: SteeringStack, github: GitHubSignIn
) -> None:
    link, browser = _offered(stack, _slack_user(), stack.open_steered_run()), Browser(stack.client)
    page = browser.sign_in(link, github, _account(stack))
    stranger = Browser(stack.client)
    other_page = stranger.get(link)
    assert "Sign in with GitHub" in other_page.text and 'name="csrf"' not in other_page.text
    assert stranger.confirm(link, page).status_code == 401
    assert browser.confirm(link, page, origin="https://foreign.example.com").status_code == 403
    assert _links() == []
    assert browser.confirm(link, page).status_code == 200


def test_an_account_that_belongs_to_someone_is_never_moved(
    stack: SteeringStack, github: GitHubSignIn
) -> None:
    run, alice, account = stack.open_steered_run(), _slack_user(), _account(stack)
    link, browser = _offered(stack, alice, run), Browser(stack.client)
    assert browser.confirm(link, browser.sign_in(link, github, account)).status_code == 200
    before = _links()

    # A linked person cannot be talked into lending their permission to another
    # Slack account: one person holds one Slack account in a workspace.
    mallory = _offered(stack, _slack_user(), run)
    tricked = browser.confirm(mallory, browser.sign_in(mallory, github, account))
    assert tricked.status_code == 409 and "Account already linked" in tricked.text
    assert _links() == before

    # An account an operator mapped to someone stays theirs.
    mapped = stack.person(slack=False)
    assert mapped.account_id is not None and mapped.login is not None
    before = _links()
    _expire_spacing()
    other = _offered(stack, _slack_user(), run)
    taken = browser.confirm(
        other, browser.sign_in(other, github, Account(mapped.account_id, mapped.login, "write"))
    )
    assert taken.status_code == 409
    assert _links() == before


def test_an_operator_sees_and_removes_a_link_and_the_person_can_link_again(
    stack: SteeringStack, github: GitHubSignIn
) -> None:
    run, user, account = stack.open_steered_run(), _slack_user(), _account(stack)
    link, browser = _offered(stack, user, run), Browser(stack.client)
    assert browser.confirm(link, browser.sign_in(link, github, account)).status_code == 200
    listed = stack.client.get(f"/identity/admin/{DEFAULT_TENANT_ID}/links", headers=stack.platform)
    active = {
        item["provider_native_id"]: item
        for item in listed.json()["items"]
        if item["revoked_at"] is None
    }
    assert active[str(account.account_id)]["display_label"] == account.login

    for native_id, code in (
        (str(account.account_id), "code_host_identity_missing"),
        (user, "sender_unverified"),
    ):
        (removed,) = [r for r in _links() if r["provider_native_id"] == native_id]
        stack.revoke(removed["id"])
        _expire_spacing()
        refused, private = _ask(stack, user, run)
        _api_refused(refused, code)
        assert private is not None
        again = _button(private)
        assert again is not None
        # Another GitHub account cannot take over a Slack account that is still linked.
        if code == "code_host_identity_missing":
            wrong = browser.confirm(again, browser.sign_in(again, github, _account(stack)))
            assert wrong.status_code == 409
            # The same page lets the person pick the right account.
            assert "Use a different GitHub account" in browser.get(again).text
        assert browser.confirm(again, browser.sign_in(again, github, account)).status_code == 200
        accepted, _ = _ask(stack, user, run)
        assert accepted.reply is not None and accepted.reply["outcome"] == "admitted"
    assert len(_principals()) == 2  # the person, and the refused GitHub account's


def test_personal_mode_offers_no_service_link(
    stack: SteeringStack, monkeypatch: pytest.MonkeyPatch
) -> None:
    run = stack.open_steered_run()
    monkeypatch.setattr(get_settings(), "factory_model_auth_mode", "personal")
    refused, private = _ask(stack, _slack_user(), run)
    _api_refused(refused, "sender_unverified")
    assert private is None
    assert sql_dicts("SELECT * FROM curie.identity_connect_tokens") == []


@pytest.mark.parametrize(
    "oidc,origin,base",
    [
        ("", "https://console.example.com/", "https://console.example.com/api"),
        ("", "https://console.example.com:8443", "https://console.example.com:8443/api"),
        ("", "https://console.example.com/path", None),
        ("", "https://user@console.example.com", None),
        ("", "", None),
        ("https://sso.example.com/x/console/oidc/callback", "", "https://sso.example.com/x"),
        ("http://sso.example.com/console/oidc/callback", "https://console.example.com", None),
    ],
)
def test_public_api_base(oidc: str, origin: str, base: str | None) -> None:
    settings = Settings.model_construct(oidc_redirect_uri=oidc, console_origin=origin)
    assert account_linking.public_api_base(settings) == base


def test_the_callback_query_never_reaches_the_access_log() -> None:
    record = logging.LogRecord(
        "uvicorn.access",
        logging.INFO,
        "",
        1,
        '%s - "%s %s HTTP/%s" %d',
        (
            "127.0.0.1",
            "GET",
            "/api/identity/connect/github/callback?code=EXAMPLEcode&state=EXAMPLEstate",
            "1.1",
            303,
        ),
        None,
    )
    RedactingLogFilter().filter(record)
    assert "EXAMPLEcode" not in record.getMessage()
    assert "EXAMPLEstate" not in record.getMessage()
