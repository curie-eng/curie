"""Mutation-killing tests for ``curie_api.github_review_truth``.

Only GitHub HTTP is replaced, through an in-process ``httpx.MockTransport``.
Every test asserts an exact value, refusal code or request path so a flipped
comparison, changed message, altered constant or dropped call argument in the
module under test makes the test fail while the unmodified module passes.
"""

import asyncio
import copy
from dataclasses import FrozenInstanceError, replace
from typing import Any
from urllib.parse import urlsplit

import httpx
import pytest
from curie_api.config import Settings
from curie_api.github_app import GitHubAppError, GitHubInstallationRefused
from curie_api.github_review_events import (
    FeedbackIgnored,
    FeedbackUnavailable,
    UnverifiedFeedback,
    parse_feedback,
)
from curie_api.github_review_truth import (
    BoundReviewLineage,
    VerifiedRepository,
    check_feedback_lineage,
    verify_feedback_in_repository,
    verify_feedback_truth,
    verify_repository,
    verify_sender_write_permission,
)

from apps.api.tests.test_github_review_events import (
    DELIVERY,
    HEAD,
    REPO,
    feedback_payload,
)

REPO_PATH = f"/repos/{REPO}"
PR_PATH = f"{REPO_PATH}/pulls/17"
PERMISSION_PATH = f"{REPO_PATH}/collaborators/example-reviewer/permission"
ISSUE_COMMENT_PATH = f"{REPO_PATH}/issues/comments/71"
REVIEW_COMMENT_PATH = f"{REPO_PATH}/pulls/comments/71"
REVIEW_PATH = f"{PR_PATH}/reviews/71"
TOKEN = "fixture-app-token-private-sentinel"


class StubCredentials:
    """The narrow credential surface ``verify_repository`` depends on."""

    def __init__(self, token: str = TOKEN, error: Exception | None = None) -> None:
        self.token = token
        self.error = error
        self.calls: list[tuple[str, int]] = []

    def token_for_verified_installation(
        self, repo_full_name: str, expected_installation_id: int
    ) -> str:
        self.calls.append((repo_full_name, expected_installation_id))
        if self.error is not None:
            raise self.error
        return self.token


class Provider:
    """Canned GitHub REST answers for one review family, with call recording."""

    def __init__(
        self,
        event: str = "issue_comment",
        *,
        api_url: str = "https://api.github.com",
        empty_review_body: bool = False,
        body: str | None = None,
    ) -> None:
        self.event = event
        self.api_url = api_url
        self.prefix = urlsplit(api_url).path.rstrip("/")
        self.settings = Settings(github_api_url=api_url)
        self.html_base = self.settings.github_html_base
        self.payload = feedback_payload(event)
        source = "review" if event == "pull_request_review" else "comment"
        self.payload[source]["html_url"] = self.payload[source]["html_url"].replace(
            "https://github.com", self.html_base
        )
        if empty_review_body:
            self.payload["review"]["body"] = ""
        if body is not None:
            self.payload[source]["body"] = body
        if event == "issue_comment":
            self.payload["issue"]["pull_request"]["html_url"] = f"{self.html_base}/{REPO}/pull/17"
        else:
            self.payload["pull_request"]["html_url"] = f"{self.html_base}/{REPO}/pull/17"
        self.feedback = parse_feedback(
            event,
            self.payload,
            DELIVERY,
            github_html_base=self.html_base,
            allow_empty_review=empty_review_body,
        )
        self.lineage = BoundReviewLineage(
            REPO, 17, "curie/example", HEAD, 21, 11, "PR_example_17", "main"
        )
        self.repository: dict[str, Any] = {"id": 21, "full_name": REPO}
        self.pr: dict[str, Any] = copy.deepcopy(
            feedback_payload("pull_request_review")["pull_request"]
        )
        self.pr["merged"] = False
        self.pr["node_id"] = "PR_example_17"
        self.pr["base"]["ref"] = "main"
        self.pr["html_url"] = f"{self.html_base}/{REPO}/pull/17"
        self.current: dict[str, Any] = copy.deepcopy(self.payload[source])
        self.current["issue_url"] = f"{self.api_url.rstrip('/')}{REPO_PATH}/issues/17"
        self.current["pull_request_url"] = f"{self.api_url.rstrip('/')}{PR_PATH}"
        self.permission: dict[str, Any] = {
            "permission": "write",
            "role_name": "write",
            "user": {"id": 41, "login": "example-reviewer", "type": "User"},
        }
        self.token = TOKEN
        self.failures: dict[str, int] = {}
        self.requests: list[httpx.Request] = []

    def _kind(self, relative: str) -> str:
        if relative == REPO_PATH:
            return "repository"
        if relative == PR_PATH:
            return "pull_request"
        if relative in (ISSUE_COMMENT_PATH, REVIEW_COMMENT_PATH, REVIEW_PATH):
            return "feedback"
        if relative.endswith("/permission"):
            return "permission"
        return "unknown"

    def handle(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        path = request.url.path
        relative = path[len(self.prefix) :] if self.prefix else path
        kind = self._kind(relative)
        failure = self.failures.get(kind)
        if failure is not None:
            return httpx.Response(failure, json={"message": "fixture failure"})
        if kind == "repository":
            return httpx.Response(200, json=self.repository)
        if kind == "pull_request":
            return httpx.Response(200, json=self.pr)
        if kind == "feedback":
            return httpx.Response(200, json=self.current)
        if kind == "permission":
            return httpx.Response(200, json=self.permission)
        return httpx.Response(404, json={"message": "unexpected fixture read"})

    def relative_paths(self) -> list[str]:
        paths = []
        for request in self.requests:
            path = request.url.path
            paths.append(path[len(self.prefix) :] if self.prefix else path)
        return paths

    def verified(self) -> VerifiedRepository:
        return VerifiedRepository(
            self.api_url.rstrip("/"),
            self.token,
            self.lineage.installation_id,
            self.repository,
        )

    def permission_client(self) -> httpx.AsyncClient:
        return httpx.AsyncClient(transport=httpx.MockTransport(self.handle))


async def in_repository(
    provider: Provider,
    *,
    feedback: UnverifiedFeedback | None = None,
    lineage: BoundReviewLineage | None = None,
    verified: VerifiedRepository | None = None,
) -> str:
    async with httpx.AsyncClient(transport=httpx.MockTransport(provider.handle)) as client:
        return await verify_feedback_in_repository(
            provider.feedback if feedback is None else feedback,
            provider.lineage if lineage is None else lineage,
            provider.verified() if verified is None else verified,
            settings=provider.settings,
            client=client,
        )


async def feedback_truth(
    provider: Provider,
    *,
    lineage: BoundReviewLineage | None = None,
    credentials: StubCredentials | None = None,
    api_url: str | None = None,
) -> str:
    async with httpx.AsyncClient(transport=httpx.MockTransport(provider.handle)) as client:
        return await verify_feedback_truth(
            provider.feedback,
            provider.lineage if lineage is None else lineage,
            settings=provider.settings,
            client=client,
            credentials=credentials or StubCredentials(),
            api_url=provider.settings.github_api_url if api_url is None else api_url,
        )


# --------------------------------------------------------------------------
# Data carriers
# --------------------------------------------------------------------------


def test_bound_review_lineage_keeps_each_positional_field() -> None:
    lineage = BoundReviewLineage(REPO, 17, "curie/example", HEAD, 21, 11, "PR_example_17", "main")
    assert lineage.repo_full_name == REPO
    assert lineage.pr_number == 17
    assert lineage.branch == "curie/example"
    assert lineage.head_sha == HEAD
    assert lineage.repository_id == 21
    assert lineage.installation_id == 11
    assert lineage.pr_node_id == "PR_example_17"
    assert lineage.base_ref == "main"
    with pytest.raises(FrozenInstanceError):
        lineage.pr_number = 18  # type: ignore[misc]


def test_verified_repository_keeps_each_positional_field() -> None:
    repository = {"id": 21, "full_name": REPO}
    verified = VerifiedRepository("https://api.github.com", TOKEN, 11, repository)
    assert verified.api == "https://api.github.com"
    assert verified.token == TOKEN
    assert verified.installation_id == 11
    assert verified.repository is repository


# --------------------------------------------------------------------------
# check_feedback_lineage
# --------------------------------------------------------------------------


def test_lineage_exact_identity_is_admitted() -> None:
    provider = Provider("issue_comment")
    assert check_feedback_lineage(provider.feedback, provider.lineage) is None


def test_lineage_repository_name_comparison_is_case_insensitive() -> None:
    provider = Provider("issue_comment")
    feedback = replace(provider.feedback, repo_full_name="ACME-CORP/Acme-BOT")
    assert check_feedback_lineage(feedback, provider.lineage) is None


@pytest.mark.parametrize(
    "changed",
    [
        {"repo_full_name": "acme-corp/other-bot"},
        {"pr_number": 18},
        {"repository_id": 22},
        {"installation_id": 12},
    ],
)
def test_lineage_field_mismatch_reports_lineage_mismatch(changed: dict) -> None:
    provider = Provider("issue_comment")
    feedback = replace(provider.feedback, **changed)
    with pytest.raises(FeedbackIgnored) as caught:
        check_feedback_lineage(feedback, provider.lineage)
    assert caught.value.code == "lineage_mismatch"
    assert str(caught.value) == "lineage_mismatch"


# --------------------------------------------------------------------------
# verify_sender_write_permission
# --------------------------------------------------------------------------


@pytest.mark.parametrize("permission", ["write", "admin"])
def test_sender_permission_accepts_write_and_admin(permission: str) -> None:
    provider = Provider("issue_comment")
    provider.permission.update(permission=permission, role_name="custom-role")

    async def exercise() -> None:
        async with provider.permission_client() as client:
            assert (
                await verify_sender_write_permission(
                    client,
                    api=provider.settings.github_api_url,
                    token=TOKEN,
                    repo_path=REPO_PATH,
                    sender_id=41,
                    sender_login="example-reviewer",
                )
                is None
            )

    asyncio.run(exercise())
    assert provider.relative_paths() == [PERMISSION_PATH]
    assert provider.requests[0].headers["Authorization"] == f"Bearer {TOKEN}"


def test_sender_permission_path_uses_the_supplied_api_repo_and_login() -> None:
    provider = Provider("issue_comment")

    async def exercise() -> None:
        async with provider.permission_client() as client:
            await verify_sender_write_permission(
                client,
                api="https://ghe.example.com/api/v3",
                token="other-token",
                repo_path="/repos/acme-corp/acme-bot",
                sender_id=41,
                sender_login="other-reviewer",
            )

    asyncio.run(exercise())
    request = provider.requests[0]
    assert request.url.path == (
        "/api/v3/repos/acme-corp/acme-bot/collaborators/other-reviewer/permission"
    )
    assert request.headers["Authorization"] == "Bearer other-token"


@pytest.mark.parametrize("user", [None, [], {}, {"id": 42}, {"id": True}, {"id": "41"}])
def test_sender_permission_requires_the_exact_immutable_user(user: Any) -> None:
    provider = Provider("issue_comment")
    provider.permission["user"] = user

    async def exercise() -> None:
        async with provider.permission_client() as client:
            with pytest.raises(FeedbackIgnored) as caught:
                await verify_sender_write_permission(
                    client,
                    api=provider.settings.github_api_url,
                    token=TOKEN,
                    repo_path=REPO_PATH,
                    sender_id=41,
                    sender_login="example-reviewer",
                )
            assert caught.value.code == "sender_permission_identity_mismatch"

    asyncio.run(exercise())


@pytest.mark.parametrize("permission", ["read", "none", "maintain", None, True, [], {}])
def test_sender_permission_refuses_unproved_permission(permission: Any) -> None:
    provider = Provider("issue_comment")
    provider.permission.update(permission=permission, role_name="admin")

    async def exercise() -> None:
        async with provider.permission_client() as client:
            with pytest.raises(FeedbackIgnored) as caught:
                await verify_sender_write_permission(
                    client,
                    api=provider.settings.github_api_url,
                    token=TOKEN,
                    repo_path=REPO_PATH,
                    sender_id=41,
                    sender_login="example-reviewer",
                )
            assert caught.value.code == "sender_permission_refused"

    asyncio.run(exercise())


def test_sender_permission_checks_identity_before_permission() -> None:
    provider = Provider("issue_comment")
    provider.permission.update(permission="read", user={"id": 42, "login": "example-reviewer"})

    async def exercise() -> None:
        async with provider.permission_client() as client:
            with pytest.raises(FeedbackIgnored) as caught:
                await verify_sender_write_permission(
                    client,
                    api=provider.settings.github_api_url,
                    token=TOKEN,
                    repo_path=REPO_PATH,
                    sender_id=41,
                    sender_login="example-reviewer",
                )
            # The identity refusal wins; a reordered check would report refused.
            assert caught.value.code == "sender_permission_identity_mismatch"

    asyncio.run(exercise())


@pytest.mark.parametrize("status", [401, 403, 404, 429, 500])
def test_sender_permission_outage_is_retryable(status: int) -> None:
    provider = Provider("issue_comment")
    provider.failures["permission"] = status

    async def exercise() -> None:
        async with provider.permission_client() as client:
            with pytest.raises(FeedbackUnavailable) as caught:
                await verify_sender_write_permission(
                    client,
                    api=provider.settings.github_api_url,
                    token=TOKEN,
                    repo_path=REPO_PATH,
                    sender_id=41,
                    sender_login="example-reviewer",
                )
            assert caught.value.code == "sender_permission_unavailable"

    asyncio.run(exercise())


def test_sender_permission_non_retryable_status_is_a_plain_refusal() -> None:
    provider = Provider("issue_comment")
    provider.failures["permission"] = 400

    async def exercise() -> None:
        async with provider.permission_client() as client:
            with pytest.raises(FeedbackIgnored) as caught:
                await verify_sender_write_permission(
                    client,
                    api=provider.settings.github_api_url,
                    token=TOKEN,
                    repo_path=REPO_PATH,
                    sender_id=41,
                    sender_login="example-reviewer",
                )
            assert type(caught.value) is FeedbackIgnored
            assert caught.value.code == "sender_permission_unavailable"

    asyncio.run(exercise())


# --------------------------------------------------------------------------
# verify_repository
# --------------------------------------------------------------------------


def test_verify_repository_returns_the_fresh_identity_and_reads_arguments() -> None:
    provider = Provider("issue_comment")
    credentials = StubCredentials()

    async def exercise() -> None:
        async with httpx.AsyncClient(transport=httpx.MockTransport(provider.handle)) as client:
            verified = await verify_repository(
                provider.lineage,
                client=client,
                credentials=credentials,  # type: ignore[arg-type]
                api_url=provider.settings.github_api_url,
            )
        assert verified.api == "https://api.github.com"
        assert verified.token == TOKEN
        assert verified.installation_id == 11
        assert verified.repository == provider.repository

    asyncio.run(exercise())
    assert credentials.calls == [(REPO, 11)]
    assert provider.relative_paths() == [REPO_PATH]
    assert provider.requests[0].headers["Authorization"] == f"Bearer {TOKEN}"


def test_verify_repository_strips_a_trailing_slash_from_the_api() -> None:
    provider = Provider("issue_comment", api_url="https://api.github.com///")
    credentials = StubCredentials()

    async def exercise() -> None:
        async with httpx.AsyncClient(transport=httpx.MockTransport(provider.handle)) as client:
            verified = await verify_repository(
                provider.lineage,
                client=client,
                credentials=credentials,  # type: ignore[arg-type]
                api_url=provider.settings.github_api_url,
            )
        assert verified.api == "https://api.github.com"
        assert verified.token == TOKEN

    asyncio.run(exercise())
    assert provider.requests[0].url.host == "api.github.com"
    assert provider.relative_paths() == [REPO_PATH]


def test_verify_repository_preserves_an_enterprise_api_path() -> None:
    provider = Provider("issue_comment", api_url="https://ghe.example.com/api/v3")
    credentials = StubCredentials()

    async def exercise() -> None:
        async with httpx.AsyncClient(transport=httpx.MockTransport(provider.handle)) as client:
            verified = await verify_repository(
                provider.lineage,
                client=client,
                credentials=credentials,  # type: ignore[arg-type]
                api_url=provider.settings.github_api_url,
            )
        assert verified.api == "https://ghe.example.com/api/v3"

    asyncio.run(exercise())
    assert provider.requests[0].url.path == f"/api/v3{REPO_PATH}"


def test_installation_refusal_is_ignored_and_not_retryable() -> None:
    provider = Provider("issue_comment")
    credentials = StubCredentials(error=GitHubInstallationRefused("refused"))

    async def exercise() -> None:
        async with httpx.AsyncClient(transport=httpx.MockTransport(provider.handle)) as client:
            with pytest.raises(FeedbackIgnored) as caught:
                await verify_repository(
                    provider.lineage,
                    client=client,
                    credentials=credentials,  # type: ignore[arg-type]
                    api_url=provider.settings.github_api_url,
                )
            assert type(caught.value) is FeedbackIgnored
            assert caught.value.code == "installation_unverified"
            assert caught.value.__cause__ is None

    asyncio.run(exercise())
    assert provider.requests == []


def test_value_error_from_credentials_is_ignored_not_retryable() -> None:
    provider = Provider("issue_comment")
    credentials = StubCredentials(error=ValueError("bad binding"))

    async def exercise() -> None:
        async with httpx.AsyncClient(transport=httpx.MockTransport(provider.handle)) as client:
            with pytest.raises(FeedbackIgnored) as caught:
                await verify_repository(
                    provider.lineage,
                    client=client,
                    credentials=credentials,  # type: ignore[arg-type]
                    api_url=provider.settings.github_api_url,
                )
            assert type(caught.value) is FeedbackIgnored
            assert caught.value.code == "installation_unverified"

    asyncio.run(exercise())
    assert provider.requests == []


def test_app_error_from_credentials_is_unavailable() -> None:
    provider = Provider("issue_comment")
    credentials = StubCredentials(error=GitHubAppError("outage"))

    async def exercise() -> None:
        async with httpx.AsyncClient(transport=httpx.MockTransport(provider.handle)) as client:
            with pytest.raises(FeedbackUnavailable) as caught:
                await verify_repository(
                    provider.lineage,
                    client=client,
                    credentials=credentials,  # type: ignore[arg-type]
                    api_url=provider.settings.github_api_url,
                )
            assert caught.value.code == "installation_unavailable"

    asyncio.run(exercise())
    assert provider.requests == []


@pytest.mark.parametrize("status", [401, 403, 404, 429, 503])
def test_repository_read_outage_is_retryable(status: int) -> None:
    provider = Provider("issue_comment")
    provider.failures["repository"] = status

    async def exercise() -> None:
        async with httpx.AsyncClient(transport=httpx.MockTransport(provider.handle)) as client:
            with pytest.raises(FeedbackUnavailable) as caught:
                await verify_repository(
                    provider.lineage,
                    client=client,
                    credentials=StubCredentials(),  # type: ignore[arg-type]
                    api_url=provider.settings.github_api_url,
                )
            assert caught.value.code == "repository_unavailable"

    asyncio.run(exercise())
    assert provider.relative_paths() == [REPO_PATH]


# --------------------------------------------------------------------------
# verify_feedback_truth
# --------------------------------------------------------------------------


def test_verify_feedback_truth_returns_the_lineage_head_and_reads_in_order() -> None:
    provider = Provider("issue_comment")
    credentials = StubCredentials()

    assert asyncio.run(feedback_truth(provider, credentials=credentials)) == HEAD
    assert credentials.calls == [(REPO, 11)]
    assert provider.relative_paths() == [
        REPO_PATH,
        PR_PATH,
        ISSUE_COMMENT_PATH,
        PERMISSION_PATH,
    ]


def test_verify_feedback_truth_refuses_lineage_before_minting_or_reading() -> None:
    provider = Provider("issue_comment")
    credentials = StubCredentials()
    lineage = replace(provider.lineage, repo_full_name="acme-corp/other-bot")

    with pytest.raises(FeedbackIgnored) as caught:
        asyncio.run(feedback_truth(provider, lineage=lineage, credentials=credentials))
    assert caught.value.code == "lineage_mismatch"
    assert credentials.calls == []
    assert provider.requests == []


def test_verify_feedback_truth_accepts_a_trailing_slash_api() -> None:
    provider = Provider("issue_comment", api_url="https://api.github.com/")

    assert asyncio.run(feedback_truth(provider, api_url=provider.settings.github_api_url)) == HEAD
    assert all(request.url.host == "api.github.com" for request in provider.requests)
    assert provider.relative_paths() == [
        REPO_PATH,
        PR_PATH,
        ISSUE_COMMENT_PATH,
        PERMISSION_PATH,
    ]


# --------------------------------------------------------------------------
# verify_feedback_in_repository
# --------------------------------------------------------------------------


def test_in_repository_refuses_a_different_installation() -> None:
    provider = Provider("issue_comment")
    verified = replace(provider.verified(), installation_id=12)

    with pytest.raises(FeedbackIgnored) as caught:
        asyncio.run(in_repository(provider, verified=verified))
    assert caught.value.code == "installation_unverified"
    assert provider.requests == []


def test_in_repository_checks_lineage_before_installation() -> None:
    provider = Provider("issue_comment")
    lineage = replace(provider.lineage, pr_number=18)
    verified = replace(provider.verified(), installation_id=12)

    with pytest.raises(FeedbackIgnored) as caught:
        asyncio.run(in_repository(provider, lineage=lineage, verified=verified))
    assert caught.value.code == "lineage_mismatch"


def test_in_repository_refuses_a_repository_identity_mismatch_before_the_pr() -> None:
    provider = Provider("issue_comment")
    provider.repository["id"] = 22

    with pytest.raises(FeedbackIgnored) as caught:
        asyncio.run(in_repository(provider))
    assert caught.value.code == "repository_mismatch"
    assert provider.requests == []


def test_in_repository_refuses_a_repository_name_mismatch() -> None:
    provider = Provider("issue_comment")
    provider.repository["full_name"] = "acme-corp/other-bot"

    with pytest.raises(FeedbackIgnored) as caught:
        asyncio.run(in_repository(provider))
    assert caught.value.code == "repository_mismatch"
    assert provider.requests == []


@pytest.mark.parametrize("status", [401, 403, 404, 429, 503])
def test_in_repository_pull_request_outage_is_retryable(status: int) -> None:
    provider = Provider("issue_comment")
    provider.failures["pull_request"] = status

    with pytest.raises(FeedbackUnavailable) as caught:
        asyncio.run(in_repository(provider))
    assert caught.value.code == "pull_request_unavailable"
    assert provider.relative_paths() == [PR_PATH]


def test_in_repository_pull_request_non_retryable_status_is_a_plain_refusal() -> None:
    provider = Provider("issue_comment")
    provider.failures["pull_request"] = 400

    with pytest.raises(FeedbackIgnored) as caught:
        asyncio.run(in_repository(provider))
    assert type(caught.value) is FeedbackIgnored
    assert caught.value.code == "pull_request_unavailable"


def _set_head_none(provider: Provider) -> None:
    provider.pr["head"] = None


def _set_base_none(provider: Provider) -> None:
    provider.pr["base"] = None


def _set_number_bool(provider: Provider) -> None:
    provider.pr["number"] = True


def _set_number_float(provider: Provider) -> None:
    provider.pr["number"] = 17.0


def _set_number_other(provider: Provider) -> None:
    provider.pr["number"] = 18


def _set_node_id_other(provider: Provider) -> None:
    provider.pr["node_id"] = "PR_other_identity"


def _set_base_ref_other(provider: Provider) -> None:
    provider.pr["base"]["ref"] = "release"


def _set_html_url_not_str(provider: Provider) -> None:
    provider.pr["html_url"] = 17


def _set_html_url_other_pr(provider: Provider) -> None:
    provider.pr["html_url"] = f"https://github.com/{REPO}/pull/18"


def _set_html_url_other_repo(provider: Provider) -> None:
    provider.pr["html_url"] = "https://github.com/acme-corp/other-bot/pull/17"


def _set_head_ref_other(provider: Provider) -> None:
    provider.pr["head"]["ref"] = "other-branch"


@pytest.mark.parametrize(
    "mutation",
    [
        _set_head_none,
        _set_base_none,
        _set_number_bool,
        _set_number_float,
        _set_number_other,
        _set_node_id_other,
        _set_base_ref_other,
        _set_html_url_not_str,
        _set_html_url_other_pr,
        _set_html_url_other_repo,
        _set_head_ref_other,
    ],
)
def test_in_repository_pull_request_shape_mismatch_is_refused(mutation) -> None:
    provider = Provider("issue_comment")
    mutation(provider)

    with pytest.raises(FeedbackIgnored) as caught:
        asyncio.run(in_repository(provider))
    assert caught.value.code == "pull_request_mismatch"


def test_in_repository_html_url_comparison_is_case_insensitive() -> None:
    provider = Provider("issue_comment")
    provider.pr["html_url"] = provider.pr["html_url"].upper()

    assert asyncio.run(in_repository(provider)) == HEAD


@pytest.mark.parametrize("side", ["head", "base"])
def test_in_repository_head_or_base_repository_identity_is_refused(side: str) -> None:
    provider = Provider("issue_comment")
    provider.pr[side]["repo"] = {"id": 22, "full_name": REPO}

    with pytest.raises(FeedbackIgnored) as caught:
        asyncio.run(in_repository(provider))
    assert caught.value.code == "repository_mismatch"


@pytest.mark.parametrize(
    "mutation",
    [
        lambda t: t.pr.update(state="closed"),
        lambda t: t.pr.update(state="OPEN"),
        lambda t: t.pr.update(merged=True),
        lambda t: t.pr.update(merged=None),
    ],
)
def test_in_repository_terminal_pull_request_is_refused(mutation) -> None:
    provider = Provider("issue_comment")
    mutation(provider)

    with pytest.raises(FeedbackIgnored) as caught:
        asyncio.run(in_repository(provider))
    assert caught.value.code == "terminal_pull_request"


def test_in_repository_stale_provider_head_is_refused() -> None:
    provider = Provider("issue_comment")
    provider.pr["head"]["sha"] = "b" * 40

    with pytest.raises(FeedbackIgnored) as caught:
        asyncio.run(in_repository(provider))
    assert caught.value.code == "stale_feedback_head"


def test_in_repository_stale_claimed_head_is_refused_when_present() -> None:
    provider = Provider("issue_comment")
    feedback = replace(provider.feedback, head_sha="b" * 40)

    with pytest.raises(FeedbackIgnored) as caught:
        asyncio.run(in_repository(provider, feedback=feedback))
    assert caught.value.code == "stale_feedback_head"


def test_in_repository_issue_comment_with_no_claimed_head_is_admitted() -> None:
    provider = Provider("issue_comment")
    assert provider.feedback.head_sha is None
    assert asyncio.run(in_repository(provider)) == HEAD


@pytest.mark.parametrize(
    ("event", "feedback_path"),
    [
        ("issue_comment", ISSUE_COMMENT_PATH),
        ("pull_request_review_comment", REVIEW_COMMENT_PATH),
        ("pull_request_review", REVIEW_PATH),
    ],
)
def test_in_repository_reads_the_event_specific_feedback_path(
    event: str, feedback_path: str
) -> None:
    provider = Provider(event)

    assert asyncio.run(in_repository(provider)) == HEAD
    assert provider.relative_paths() == [
        PR_PATH,
        feedback_path,
        PERMISSION_PATH,
    ]


def test_in_repository_issue_comment_target_mismatch_is_refused() -> None:
    provider = Provider("issue_comment")
    provider.current["issue_url"] = f"https://api.github.com{REPO_PATH}/issues/18"

    with pytest.raises(FeedbackIgnored) as caught:
        asyncio.run(in_repository(provider))
    assert caught.value.code == "feedback_target_mismatch"


def test_in_repository_review_comment_target_mismatch_is_refused() -> None:
    provider = Provider("pull_request_review_comment")
    provider.current["pull_request_url"] = f"https://api.github.com{REPO_PATH}/pulls/18"

    with pytest.raises(FeedbackIgnored) as caught:
        asyncio.run(in_repository(provider))
    assert caught.value.code == "feedback_target_mismatch"


def test_in_repository_review_comment_does_not_require_an_issue_url() -> None:
    provider = Provider("pull_request_review_comment")
    provider.current["issue_url"] = "https://api.github.com/repos/other/other/issues/9"

    assert asyncio.run(in_repository(provider)) == HEAD


def test_in_repository_empty_review_body_is_admitted() -> None:
    provider = Provider("pull_request_review", empty_review_body=True)
    assert provider.feedback.body == ""
    assert provider.current["body"] == ""

    assert asyncio.run(in_repository(provider)) == HEAD


def test_in_repository_empty_body_on_a_comment_is_refused() -> None:
    provider = Provider("issue_comment")
    provider.current["body"] = ""
    feedback = replace(provider.feedback, body="")

    with pytest.raises(FeedbackIgnored) as caught:
        asyncio.run(in_repository(provider, feedback=feedback))
    assert caught.value.code == "empty_feedback"


def test_in_repository_review_stored_without_a_review_id_still_verifies() -> None:
    provider = Provider("pull_request_review")
    feedback = replace(provider.feedback, review_id=None)

    assert asyncio.run(in_repository(provider, feedback=feedback)) == HEAD


def test_in_repository_review_comment_with_a_different_stored_review_id_is_changed() -> None:
    provider = Provider("pull_request_review_comment")
    feedback = replace(provider.feedback, review_id=None)

    with pytest.raises(FeedbackIgnored) as caught:
        asyncio.run(in_repository(provider, feedback=feedback))
    assert caught.value.code == "feedback_changed"


def test_in_repository_accepts_canonical_repository_casing() -> None:
    provider = Provider("issue_comment")
    provider.repository["full_name"] = "ACME-CORP/ACME-BOT"

    assert asyncio.run(in_repository(provider)) == HEAD


def test_in_repository_admits_an_author_association_drift_on_the_fresh_read() -> None:
    # Issue #2794: the signed association is a claim; the fresh read may name a
    # different allowed value. ``expected`` normalizes it so the feedback is not
    # treated as changed.
    provider = Provider("issue_comment")
    feedback = replace(provider.feedback, author_association="CONTRIBUTOR")
    provider.current["author_association"] = "MEMBER"

    assert asyncio.run(in_repository(provider, feedback=feedback)) == HEAD


def test_in_repository_returns_the_lineage_head_not_another_value() -> None:
    provider = Provider("issue_comment")
    provider.lineage = replace(provider.lineage, head_sha="d" * 40)
    provider.pr["head"]["sha"] = "d" * 40

    assert asyncio.run(in_repository(provider)) == "d" * 40


def test_in_repository_reads_permission_for_the_fetched_sender() -> None:
    provider = Provider("issue_comment")

    assert asyncio.run(in_repository(provider)) == HEAD
    assert PERMISSION_PATH in provider.relative_paths()
    permission = provider.requests[-1]
    assert permission.headers["Authorization"] == f"Bearer {TOKEN}"
