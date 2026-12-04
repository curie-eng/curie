"""Mutation-focused coverage for ``publication_authority``.

Every assertion here pins a literal, a boundary, a branch, an exact error
message or a call argument that the existing GitHub identity guard tests leave
unaudited, so a flipped operator, a changed constant, an emptied message or a
dropped argument in the module is caught.
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass, field
from typing import Any

import httpx
import pytest
from curie_api import publication_authority as authority
from curie_api.config import Settings
from curie_api.forges.errors import ForgeError, NotFound, Unavailable
from curie_api.forges.types import (
    GITHUB,
    PullRequest,
    PullRequestRef,
    PullRequestState,
    RepositoryRef,
)
from curie_api.github_app import GitHubAppError, GitHubInstallationRefused
from curie_api.publication_authority import (
    AuthorityRefused,
    AuthorityUnavailable,
    CodeHostPublicationIdentity,
    PublicationRemoteTerminal,
    VerifiedPublicationIdentity,
    _positive_id,
    validated_identity,
)
from curie_api.schemas.publications import PublicationLineageAdvance

REPO_FULL_NAME = "acme-corp/acme-bot"
BRANCH = "curie/publication-example"
HEAD_SHA = "a" * 40
INSTALLATION_ID = 41
PR_NUMBER = 123
HTML_BASE = "https://github.com"
IDENTITY_REFUSED = "publication GitHub identity was refused"
REPOSITORY_REFUSED = "publication GitHub repository identity was refused"
STATE_REFUSED = "publication GitHub state was refused"
BASE_REF_REFUSED = "publication GitHub base reference was refused"
UNAVAILABLE = "publication GitHub identity could not be verified"


@pytest.fixture
def anyio_backend() -> str:
    return "asyncio"


# --- validated_identity payload helpers -------------------------------------


def _payloads(
    *,
    html_base: str = HTML_BASE,
    number: int = PR_NUMBER,
    branch: str = BRANCH,
    head_sha: str = HEAD_SHA,
    state: str = "open",
    merged: bool = False,
) -> tuple[dict[str, Any], dict[str, Any]]:
    repo = {"id": 9001, "full_name": REPO_FULL_NAME}
    pr: dict[str, Any] = {
        "number": number,
        "node_id": f"PR_example_{number}",
        "html_url": f"{html_base}/{REPO_FULL_NAME}/pull/{number}",
        "state": state,
        "merged": merged,
        "head": {"sha": head_sha, "ref": branch, "repo": dict(repo)},
        "base": {"ref": "main", "repo": dict(repo)},
    }
    return repo, pr


def _validate(repo: Any, pr: Any, **overrides: Any) -> VerifiedPublicationIdentity:
    kwargs: dict[str, Any] = {
        "github_html_base": HTML_BASE,
        "installation_id": INSTALLATION_ID,
        "repo_full_name": REPO_FULL_NAME,
        "pr_number": PR_NUMBER,
        "branch": BRANCH,
        "head_sha": HEAD_SHA,
        "state": "open",
    }
    kwargs.update(overrides)
    return validated_identity(repo, pr, **kwargs)


def _refused(repo: Any, pr: Any, message: str, **overrides: Any) -> AuthorityRefused:
    with pytest.raises(AuthorityRefused) as excinfo:
        _validate(repo, pr, **overrides)
    assert type(excinfo.value) is AuthorityRefused
    assert str(excinfo.value) == message
    return excinfo.value


# --- _positive_id -----------------------------------------------------------


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        (1, True),
        (2**63 - 1, True),
        (0, False),
        (-1, False),
        (2**63, False),
        (True, False),
        (False, False),
        (1.0, False),
        ("1", False),
        (None, False),
    ],
)
def test_positive_id_boundaries(value: Any, expected: bool) -> None:
    assert _positive_id(value) is expected


# --- dataclass projections --------------------------------------------------


def test_verified_identity_projects_the_github_columns() -> None:
    proof = VerifiedPublicationIdentity(
        host="github.com",
        repository_id=9001,
        installation_id=INSTALLATION_ID,
        pr_node_id="PR_example_123",
        base_ref="main",
    )

    assert proof.lineage_values() == {
        "code_host_kind": GITHUB,
        "code_host_host": "github.com",
        "repository_project_id": "9001",
        "code_host_installation_id": INSTALLATION_ID,
        "code_host_pr_id": "PR_example_123",
        "base_ref": "main",
    }


def test_verified_identity_projects_the_constant_github_kind() -> None:
    proof = VerifiedPublicationIdentity("github.com", 1, 2, "PR", "main")

    values = proof.lineage_values()

    assert values["code_host_kind"] == "github"
    assert isinstance(values["repository_project_id"], str)


def test_code_host_identity_projects_the_port_columns() -> None:
    repository = RepositoryRef("gitlab", "gitlab.example.test", "42", "group/proj")
    identity = CodeHostPublicationIdentity(repository, "7", "https://gitlab.example.test/7", "main")

    assert identity.lineage_values() == {
        "code_host_kind": "gitlab",
        "code_host_host": "gitlab.example.test",
        "repository_project_id": "42",
        "code_host_installation_id": None,
        "code_host_pr_id": "7",
        "base_ref": "main",
    }


def test_code_host_identity_uses_the_repositories_own_kind_and_host() -> None:
    repository = RepositoryRef("bitbucket_dc", "bb.example.test", "abc", "team/repo")
    identity = CodeHostPublicationIdentity(
        repository, "11", "https://bb.example.test/11", "develop"
    )

    values = identity.lineage_values()

    assert values["code_host_kind"] == "bitbucket_dc"
    assert values["code_host_host"] == "bb.example.test"
    assert values["repository_project_id"] == "abc"
    assert values["code_host_pr_id"] == "11"
    assert values["base_ref"] == "develop"


# --- remote terminal --------------------------------------------------------


@pytest.mark.parametrize("state", ["merged", "closed"])
def test_remote_terminal_carries_state_and_message(state: str) -> None:
    exc = PublicationRemoteTerminal(state)  # type: ignore[arg-type]

    assert isinstance(exc, AuthorityRefused)
    assert exc.state == state
    assert str(exc) == f"publication pull request is already {state}"


def test_authority_errors_are_runtime_errors() -> None:
    assert issubclass(AuthorityRefused, RuntimeError)
    assert issubclass(AuthorityUnavailable, RuntimeError)
    assert not issubclass(AuthorityUnavailable, AuthorityRefused)
    assert issubclass(PublicationRemoteTerminal, AuthorityRefused)


# --- validated_identity structure guards ------------------------------------


@pytest.mark.parametrize("bad", [[], "x", None, 3])
def test_non_mapping_repository_is_refused(bad: Any) -> None:
    _repo, pr = _payloads()

    _refused(bad, pr, IDENTITY_REFUSED)


@pytest.mark.parametrize("bad", [[], "x", None, 3])
def test_non_mapping_pull_request_is_refused(bad: Any) -> None:
    repo, _pr = _payloads()

    _refused(repo, bad, IDENTITY_REFUSED)


@pytest.mark.parametrize("installation_id", [0, -1, True, 2**63, "41"])
def test_installation_id_must_be_a_positive_id(installation_id: Any) -> None:
    repo, pr = _payloads()

    _refused(repo, pr, IDENTITY_REFUSED, installation_id=installation_id)


@pytest.mark.parametrize(
    "node_id",
    ["", 5, None, "x" * 257],
)
def test_node_id_must_be_bounded_text(node_id: Any) -> None:
    repo, pr = _payloads()
    pr["node_id"] = node_id

    _refused(repo, pr, IDENTITY_REFUSED)


def test_node_id_of_exactly_256_characters_is_accepted() -> None:
    repo, pr = _payloads()
    pr["node_id"] = "n" * 256

    assert _validate(repo, pr).pr_node_id == "n" * 256


@pytest.mark.parametrize("number", [0, -1, True, "123", 124])
def test_pull_request_number_must_match_the_positive_outcome(number: Any) -> None:
    repo, pr = _payloads()
    pr["number"] = number

    _refused(repo, pr, IDENTITY_REFUSED)


def test_repository_full_name_comparison_is_case_insensitive() -> None:
    repo, pr = _payloads()
    repo["full_name"] = "ACME-CORP/ACME-BOT"
    pr["head"]["repo"] = dict(repo)
    pr["base"]["repo"] = dict(repo)

    assert _validate(repo, pr).repository_id == 9001


def test_side_repository_full_name_mismatch_names_the_repository() -> None:
    repo, pr = _payloads()
    pr["base"]["repo"]["full_name"] = "acme-corp/other"

    _refused(repo, pr, REPOSITORY_REFUSED)


def test_branch_comparison_is_case_sensitive() -> None:
    repo, pr = _payloads()
    pr["head"]["ref"] = BRANCH.upper()

    _refused(repo, pr, IDENTITY_REFUSED)


@pytest.mark.parametrize("side", ["head", "base"])
def test_side_repository_must_be_a_positive_repository(side: str) -> None:
    repo, pr = _payloads()
    pr[side]["repo"] = None

    _refused(repo, pr, REPOSITORY_REFUSED)


@pytest.mark.parametrize("side", ["head", "base"])
def test_side_repository_id_must_match(side: str) -> None:
    repo, pr = _payloads()
    pr[side]["repo"]["id"] = 9002

    _refused(repo, pr, REPOSITORY_REFUSED)


@pytest.mark.parametrize("side", ["head", "base"])
def test_side_repository_rejects_a_non_mapping(side: str) -> None:
    repo, pr = _payloads()
    pr[side]["repo"] = "acme-corp/acme-bot"

    _refused(repo, pr, REPOSITORY_REFUSED)


@pytest.mark.parametrize("sha", [123, None, "a" * 39])
def test_head_sha_must_be_a_matching_string(sha: Any) -> None:
    repo, pr = _payloads()
    pr["head"]["sha"] = sha

    _refused(repo, pr, IDENTITY_REFUSED)


def test_head_sha_comparison_ignores_case() -> None:
    repo, pr = _payloads()
    pr["head"]["sha"] = HEAD_SHA.upper()

    assert _validate(repo, pr).repository_id == 9001


@pytest.mark.parametrize(
    "base_ref",
    [None, "", 5, "b" * 1025],
)
def test_base_ref_must_be_bounded_text(base_ref: Any) -> None:
    repo, pr = _payloads()
    pr["base"]["ref"] = base_ref

    _refused(repo, pr, BASE_REF_REFUSED)


def test_base_ref_of_exactly_1024_characters_is_accepted() -> None:
    repo, pr = _payloads()
    pr["base"]["ref"] = "b" * 1024

    assert _validate(repo, pr).base_ref == "b" * 1024


@pytest.mark.anyio
async def test_github_verifier_does_not_follow_a_redirect(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    resolver = _Resolver()
    monkeypatch.setattr(authority, "credentials_for", lambda _settings: resolver)
    settings = _settings()
    repo, pr = _payloads(html_base="https://api.example.test")

    def handle(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith(f"/pulls/{PR_NUMBER}"):
            return httpx.Response(200, json=pr)
        return httpx.Response(
            302,
            headers={"Location": "https://api.example.test/repos/elsewhere"},
        )

    async with httpx.AsyncClient(transport=httpx.MockTransport(handle)) as client:
        with pytest.raises(AuthorityRefused) as excinfo:
            await authority.verify_publication_identity(_Lineage(), _advance(), settings, client)

    assert type(excinfo.value) is AuthorityRefused
    assert str(excinfo.value) == IDENTITY_REFUSED
    assert repo["id"] == 9001


@pytest.mark.anyio
async def test_github_verifier_uses_the_fresh_installation_id_in_the_identity(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    resolver = _Resolver(result=(INSTALLATION_ID, "fixture-token"))
    monkeypatch.setattr(authority, "credentials_for", lambda _settings: resolver)
    settings = _settings()
    repo, pr = _payloads(html_base="https://api.example.test")

    async with httpx.AsyncClient(transport=httpx.MockTransport(_handler(repo, pr))) as client:
        proof = await authority.verify_publication_identity(
            _Lineage(code_host_installation_id=999), _advance(), settings, client
        )

    assert resolver.calls == [(REPO_FULL_NAME, 999)]
    assert proof.installation_id == INSTALLATION_ID


@pytest.mark.anyio
async def test_the_outcome_number_builds_the_pull_request_path(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    resolver = _Resolver()
    monkeypatch.setattr(authority, "credentials_for", lambda _settings: resolver)
    settings = _settings()
    repo, pr = _payloads(html_base="https://api.example.test")
    paths: list[str] = []

    def handle(request: httpx.Request) -> httpx.Response:
        paths.append(request.url.path)
        if "/pulls/" in request.url.path:
            return httpx.Response(200, json=pr)
        return httpx.Response(200, json=repo)

    async with httpx.AsyncClient(transport=httpx.MockTransport(handle)) as client:
        with pytest.raises(AuthorityRefused) as excinfo:
            await authority.verify_publication_identity(
                _Lineage(), _advance(pr_number=PR_NUMBER + 1), settings, client
            )

    assert paths == [
        "/api/v3/repos/acme-corp/acme-bot",
        f"/api/v3/repos/acme-corp/acme-bot/pulls/{PR_NUMBER + 1}",
    ]
    assert type(excinfo.value) is AuthorityRefused
    assert str(excinfo.value) == IDENTITY_REFUSED


@pytest.mark.anyio
async def test_refused_installation_suppresses_its_cause(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    resolver = _Resolver(error=GitHubInstallationRefused("nope"))
    monkeypatch.setattr(authority, "credentials_for", lambda _settings: resolver)
    settings = _settings()

    async with httpx.AsyncClient(transport=httpx.MockTransport(_handler(*_payloads()))) as client:
        with pytest.raises(AuthorityRefused) as excinfo:
            await authority.verify_publication_identity(_Lineage(), _advance(), settings, client)

    assert excinfo.value.__cause__ is None
    assert excinfo.value.__suppress_context__ is True


@pytest.mark.anyio
async def test_unverifiable_app_suppresses_its_cause(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    resolver = _Resolver(error=GitHubAppError("boom"))
    monkeypatch.setattr(authority, "credentials_for", lambda _settings: resolver)
    settings = _settings()

    async with httpx.AsyncClient(transport=httpx.MockTransport(_handler(*_payloads()))) as client:
        with pytest.raises(AuthorityUnavailable) as excinfo:
            await authority.verify_publication_identity(_Lineage(), _advance(), settings, client)

    assert excinfo.value.__cause__ is None
    assert excinfo.value.__suppress_context__ is True


@pytest.mark.anyio
async def test_transport_failure_suppresses_its_cause(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    resolver = _Resolver()
    monkeypatch.setattr(authority, "credentials_for", lambda _settings: resolver)
    settings = _settings()

    def handle(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("fixture down", request=request)

    async with httpx.AsyncClient(transport=httpx.MockTransport(handle)) as client:
        with pytest.raises(AuthorityUnavailable) as excinfo:
            await authority.verify_publication_identity(_Lineage(), _advance(), settings, client)

    assert excinfo.value.__cause__ is None
    assert excinfo.value.__suppress_context__ is True


@pytest.mark.anyio
async def test_good_repository_with_bad_pull_payload_is_refused(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    resolver = _Resolver()
    monkeypatch.setattr(authority, "credentials_for", lambda _settings: resolver)
    settings = _settings()
    repo, pr = _payloads(html_base="https://api.example.test")

    async with httpx.AsyncClient(transport=httpx.MockTransport(_handler(repo, pr))) as client:
        with pytest.raises(AuthorityRefused) as excinfo:
            await authority.verify_publication_identity(
                _Lineage(), _advance(state="closed"), settings, client
            )

    assert type(excinfo.value) is AuthorityRefused
    assert str(excinfo.value) == STATE_REFUSED


@pytest.mark.anyio
async def test_the_lineages_branch_is_the_expected_head_ref(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    resolver = _Resolver()
    monkeypatch.setattr(authority, "credentials_for", lambda _settings: resolver)
    settings = _settings()
    repo, pr = _payloads(html_base="https://api.example.test")

    async with httpx.AsyncClient(transport=httpx.MockTransport(_handler(repo, pr))) as client:
        with pytest.raises(AuthorityRefused) as excinfo:
            await authority.verify_publication_identity(
                _Lineage(branch="other-branch"), _advance(), settings, client
            )

    assert type(excinfo.value) is AuthorityRefused
    assert str(excinfo.value) == IDENTITY_REFUSED


@pytest.mark.anyio
async def test_the_lineages_repo_full_name_is_the_expected_repository(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    resolver = _Resolver()
    monkeypatch.setattr(authority, "credentials_for", lambda _settings: resolver)
    settings = _settings()
    repo, pr = _payloads(html_base="https://api.example.test")

    async with httpx.AsyncClient(transport=httpx.MockTransport(_handler(repo, pr))) as client:
        with pytest.raises(AuthorityRefused) as excinfo:
            await authority.verify_publication_identity(
                _Lineage(repo_full_name="acme-corp/other"), _advance(), settings, client
            )

    assert type(excinfo.value) is AuthorityRefused
    assert str(excinfo.value) == IDENTITY_REFUSED
    assert resolver.calls == [("acme-corp/other", INSTALLATION_ID)]


@pytest.mark.anyio
async def test_the_configured_html_base_is_the_expected_pull_url(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    resolver = _Resolver()
    monkeypatch.setattr(authority, "credentials_for", lambda _settings: resolver)
    settings = _settings()
    repo, pr = _payloads(html_base="https://github.com")

    async with httpx.AsyncClient(transport=httpx.MockTransport(_handler(repo, pr))) as client:
        with pytest.raises(AuthorityRefused) as excinfo:
            await authority.verify_publication_identity(_Lineage(), _advance(), settings, client)

    assert type(excinfo.value) is AuthorityRefused
    assert str(excinfo.value) == IDENTITY_REFUSED


@pytest.mark.anyio
async def test_the_configured_timeout_reaches_both_reads(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    resolver = _Resolver()
    monkeypatch.setattr(authority, "credentials_for", lambda _settings: resolver)
    settings = _settings(github_api_url="https://api.example.test", github_app_timeout_seconds=2.25)
    repo, pr = _payloads(html_base="https://api.example.test")
    calls: list[httpx.Request] = []

    async with httpx.AsyncClient(
        transport=httpx.MockTransport(_handler(repo, pr, calls=calls))
    ) as client:
        await authority.verify_publication_identity(_Lineage(), _advance(), settings, client)

    assert [call.extensions["timeout"]["read"] for call in calls] == [2.25, 2.25]


def test_repository_without_a_full_name_is_refused() -> None:
    repo, pr = _payloads()
    del repo["full_name"]

    _refused(repo, pr, IDENTITY_REFUSED)


def test_pull_request_without_an_html_url_is_refused() -> None:
    repo, pr = _payloads()
    del pr["html_url"]

    _refused(repo, pr, IDENTITY_REFUSED)


@pytest.mark.parametrize("side", ["head", "base"])
def test_side_must_be_a_mapping(side: str) -> None:
    repo, pr = _payloads()
    pr[side] = None

    _refused(repo, pr, IDENTITY_REFUSED)


@pytest.mark.parametrize("side", ["head", "base"])
def test_side_repository_id_must_be_an_integer_even_when_equal(side: str) -> None:
    repo, pr = _payloads()
    repo["id"] = 9001
    pr[side]["repo"]["id"] = 9001.0

    _refused(repo, pr, REPOSITORY_REFUSED)


# --- validated_identity state machine ---------------------------------------


@pytest.mark.parametrize("merged", ["false", 0, 1, None, "true"])
def test_merged_must_be_a_real_boolean(merged: Any) -> None:
    repo, pr = _payloads()
    pr["merged"] = merged

    _refused(repo, pr, STATE_REFUSED)


@pytest.mark.parametrize("remote_state", ["merged", "OPEN", "unknown", None])
def test_remote_state_must_be_open_or_closed(remote_state: Any) -> None:
    repo, pr = _payloads()
    pr["state"] = remote_state

    _refused(repo, pr, STATE_REFUSED)


def test_merged_pull_request_reported_open_is_a_corrupt_payload() -> None:
    repo, pr = _payloads(state="open", merged=True)

    _refused(repo, pr, STATE_REFUSED)


@pytest.mark.parametrize("remote_state", ["closed", "merged"])
def test_open_outcome_on_a_terminal_remote_is_a_remote_terminal(remote_state: str) -> None:
    repo, pr = _payloads(
        state="closed" if remote_state == "merged" else remote_state,
        merged=remote_state == "merged",
    )

    with pytest.raises(PublicationRemoteTerminal) as excinfo:
        _validate(repo, pr)

    expected = "merged" if remote_state == "merged" else "closed"
    assert excinfo.value.state == expected
    assert str(excinfo.value) == f"publication pull request is already {expected}"


@pytest.mark.parametrize(
    ("outcome", "remote_state", "merged"),
    [
        ("closed", "merged", True),
        ("merged", "closed", False),
        ("merged", "open", False),
    ],
)
def test_other_state_mismatches_are_plain_refusals(
    outcome: str, remote_state: str, merged: bool
) -> None:
    repo, pr = _payloads(state=remote_state, merged=merged)

    with pytest.raises(AuthorityRefused) as excinfo:
        _validate(repo, pr, state=outcome)

    assert type(excinfo.value) is AuthorityRefused
    assert not isinstance(excinfo.value, PublicationRemoteTerminal)
    assert str(excinfo.value) == STATE_REFUSED


@pytest.mark.parametrize(
    ("outcome", "remote_state", "merged"),
    [
        ("merged", "closed", True),
        ("closed", "closed", False),
        ("open", "open", False),
    ],
)
def test_matching_outcome_states_are_accepted(
    outcome: str, remote_state: str, merged: bool
) -> None:
    repo, pr = _payloads(state=remote_state, merged=merged)

    proof = _validate(repo, pr, state=outcome)

    assert proof.repository_id == 9001
    assert proof.base_ref == "main"


def test_html_url_comparison_is_case_insensitive_and_configured() -> None:
    repo, pr = _payloads(html_base=HTML_BASE)
    pr["html_url"] = f"https://GITHUB.COM/{REPO_FULL_NAME.upper()}/pull/{PR_NUMBER}"

    assert _validate(repo, pr).repository_id == 9001


def test_identity_host_is_the_lowercased_html_authority() -> None:
    repo, pr = _payloads(html_base="https://GitHub.Example.COM/forge")
    pr["html_url"] = f"https://github.example.com/forge/{REPO_FULL_NAME}/pull/{PR_NUMBER}"

    proof = _validate(repo, pr, github_html_base="https://GitHub.Example.COM/forge")

    assert proof.host == "github.example.com"


def test_identity_returns_every_provider_field() -> None:
    repo, pr = _payloads(html_base="https://github.example.com/forge")
    pr["html_url"] = f"https://github.example.com/forge/{REPO_FULL_NAME}/pull/{PR_NUMBER}"

    proof = _validate(
        repo,
        pr,
        github_html_base="https://github.example.com/forge",
        installation_id=77,
    )

    assert proof == VerifiedPublicationIdentity(
        host="github.example.com",
        repository_id=9001,
        installation_id=77,
        pr_node_id=f"PR_example_{PR_NUMBER}",
        base_ref="main",
    )


# --- verify_publication_identity helpers ------------------------------------


@dataclass
class _Lineage:
    binding_id: Any = field(default_factory=uuid.uuid4)
    pr_number: int | None = PR_NUMBER
    repository_project_id: str | None = "9001"
    repo_full_name: str = REPO_FULL_NAME
    code_host_installation_id: int | None = INSTALLATION_ID
    branch: str = BRANCH


def _advance(**overrides: Any) -> PublicationLineageAdvance:
    values: dict[str, Any] = {
        "expected_version": 1,
        "expected_head_sha": HEAD_SHA,
        "expected_publication_version": 1,
        "lease_owner": "worker-example",
        "state": "open",
        "pr_number": PR_NUMBER,
        "pr_url": f"https://github.com/{REPO_FULL_NAME}/pull/{PR_NUMBER}",
        "head_sha": HEAD_SHA,
        "metadata_updated_at": None,
    }
    values.update(overrides)
    return PublicationLineageAdvance(**values)


def _settings(**overrides: Any) -> Settings:
    values: dict[str, Any] = {
        "environment": "dev",
        "github_api_url": "https://api.example.test/api/v3",
        "github_app_timeout_seconds": 7.5,
    }
    values.update(overrides)
    return Settings(**values)


class _Resolver:
    def __init__(
        self,
        *,
        app_configured: bool = True,
        result: tuple[int, str] | None = None,
        error: BaseException | None = None,
    ) -> None:
        self.app_configured = app_configured
        self.result = result if result is not None else (INSTALLATION_ID, "fixture-token")
        self.error = error
        self.calls: list[tuple[str, int | None]] = []

    def fresh_installation_token(
        self, repo_full_name: str, expected_installation_id: int | None
    ) -> tuple[int, str]:
        self.calls.append((repo_full_name, expected_installation_id))
        if self.error is not None:
            raise self.error
        return self.result


def _handler(
    repo: dict[str, Any],
    pr: dict[str, Any],
    *,
    calls: list[httpx.Request] | None = None,
):  # type: ignore[no-untyped-def]
    def handle(request: httpx.Request) -> httpx.Response:
        if calls is not None:
            calls.append(request)
        if request.url.path.endswith(f"/pulls/{PR_NUMBER}"):
            return httpx.Response(200, json=pr)
        return httpx.Response(200, json=repo)

    return handle


# --- verify_publication_identity eligibility --------------------------------


@pytest.mark.anyio
async def test_github_verifier_returns_none_without_a_binding(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    resolver = _Resolver()
    monkeypatch.setattr(authority, "credentials_for", lambda _settings: resolver)
    settings = _settings()
    async with httpx.AsyncClient(transport=httpx.MockTransport(_handler(*_payloads()))) as client:
        result = await authority.verify_publication_identity(
            _Lineage(binding_id=None), _advance(), settings, client
        )

    assert result is None
    assert resolver.calls == []


@pytest.mark.anyio
async def test_github_verifier_returns_none_for_a_pr_without_a_project_id(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    resolver = _Resolver()
    monkeypatch.setattr(authority, "credentials_for", lambda _settings: resolver)
    settings = _settings()
    async with httpx.AsyncClient(transport=httpx.MockTransport(_handler(*_payloads()))) as client:
        result = await authority.verify_publication_identity(
            _Lineage(pr_number=PR_NUMBER, repository_project_id=None),
            _advance(),
            settings,
            client,
        )

    assert result is None
    assert resolver.calls == []


@pytest.mark.anyio
async def test_github_verifier_proceeds_without_a_pr_or_project_id(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    resolver = _Resolver()
    monkeypatch.setattr(authority, "credentials_for", lambda _settings: resolver)
    settings = _settings()
    repo, pr = _payloads(html_base="https://api.example.test")
    async with httpx.AsyncClient(transport=httpx.MockTransport(_handler(repo, pr))) as client:
        proof = await authority.verify_publication_identity(
            _Lineage(pr_number=None, repository_project_id=None), _advance(), settings, client
        )

    assert isinstance(proof, VerifiedPublicationIdentity)
    assert proof.installation_id == INSTALLATION_ID


@pytest.mark.anyio
async def test_unconfigured_app_with_a_project_id_is_unavailable(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    resolver = _Resolver(app_configured=False)
    monkeypatch.setattr(authority, "credentials_for", lambda _settings: resolver)
    settings = _settings()
    async with httpx.AsyncClient(transport=httpx.MockTransport(_handler(*_payloads()))) as client:
        with pytest.raises(AuthorityUnavailable) as excinfo:
            await authority.verify_publication_identity(_Lineage(), _advance(), settings, client)

    assert str(excinfo.value) == "publication App identity is not configured"
    assert resolver.calls == []


@pytest.mark.anyio
async def test_unconfigured_app_without_a_project_id_returns_none(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    resolver = _Resolver(app_configured=False)
    monkeypatch.setattr(authority, "credentials_for", lambda _settings: resolver)
    settings = _settings()
    async with httpx.AsyncClient(transport=httpx.MockTransport(_handler(*_payloads()))) as client:
        result = await authority.verify_publication_identity(
            _Lineage(repository_project_id=None), _advance(), settings, client
        )

    assert result is None
    assert resolver.calls == []


@pytest.mark.anyio
async def test_refused_installation_maps_to_a_refusal(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    resolver = _Resolver(error=GitHubInstallationRefused("nope"))
    monkeypatch.setattr(authority, "credentials_for", lambda _settings: resolver)
    settings = _settings()
    async with httpx.AsyncClient(transport=httpx.MockTransport(_handler(*_payloads()))) as client:
        with pytest.raises(AuthorityRefused) as excinfo:
            await authority.verify_publication_identity(_Lineage(), _advance(), settings, client)

    assert type(excinfo.value) is AuthorityRefused
    assert str(excinfo.value) == "publication App installation identity was refused"


@pytest.mark.parametrize("error", [GitHubAppError("boom"), ValueError("boom")])
@pytest.mark.anyio
async def test_unverifiable_app_identity_maps_to_unavailable(
    monkeypatch: pytest.MonkeyPatch, error: BaseException
) -> None:
    resolver = _Resolver(error=error)
    monkeypatch.setattr(authority, "credentials_for", lambda _settings: resolver)
    settings = _settings()
    async with httpx.AsyncClient(transport=httpx.MockTransport(_handler(*_payloads()))) as client:
        with pytest.raises(AuthorityUnavailable) as excinfo:
            await authority.verify_publication_identity(_Lineage(), _advance(), settings, client)

    assert str(excinfo.value) == "publication App identity could not be verified"


# --- verify_publication_identity request shape ------------------------------


@pytest.mark.anyio
async def test_github_verifier_reads_repository_then_pull_with_credentials(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    resolver = _Resolver(result=(INSTALLATION_ID, "fixture-token"))
    monkeypatch.setattr(authority, "credentials_for", lambda _settings: resolver)
    settings = _settings(github_api_url="https://api.example.test/api/v3/")
    repo, pr = _payloads(html_base="https://api.example.test")
    calls: list[httpx.Request] = []

    async with httpx.AsyncClient(
        transport=httpx.MockTransport(_handler(repo, pr, calls=calls))
    ) as client:
        proof = await authority.verify_publication_identity(
            _Lineage(), _advance(), settings, client
        )

    assert isinstance(proof, VerifiedPublicationIdentity)
    assert len(calls) == 2
    assert str(calls[0].url) == "https://api.example.test/api/v3/repos/acme-corp/acme-bot"
    assert str(calls[1].url) == "https://api.example.test/api/v3/repos/acme-corp/acme-bot/pulls/123"
    assert calls[0].headers["authorization"] == "Bearer fixture-token"
    assert calls[0].headers["accept"] == "application/vnd.github+json"
    assert calls[0].headers["x-github-api-version"] == "2022-11-28"
    assert calls[1].headers["authorization"] == "Bearer fixture-token"
    assert calls[0].extensions["timeout"]["read"] == 7.5
    assert resolver.calls == [(REPO_FULL_NAME, INSTALLATION_ID)]
    assert (proof.host, proof.repository_id, proof.installation_id) == (
        "api.example.test",
        9001,
        INSTALLATION_ID,
    )
    assert proof.pr_node_id == f"PR_example_{PR_NUMBER}"
    assert proof.base_ref == "main"


@pytest.mark.parametrize("status", [401, 403, 404, 429, 500, 503, 599])
@pytest.mark.anyio
async def test_unavailable_statuses_map_to_unavailable(
    monkeypatch: pytest.MonkeyPatch, status: int
) -> None:
    resolver = _Resolver()
    monkeypatch.setattr(authority, "credentials_for", lambda _settings: resolver)
    settings = _settings()
    calls: list[httpx.Request] = []

    def handle(request: httpx.Request) -> httpx.Response:
        calls.append(request)
        return httpx.Response(status, json={"message": "fixture"})

    async with httpx.AsyncClient(transport=httpx.MockTransport(handle)) as client:
        with pytest.raises(AuthorityUnavailable) as excinfo:
            await authority.verify_publication_identity(_Lineage(), _advance(), settings, client)

    assert str(excinfo.value) == UNAVAILABLE
    assert len(calls) == 1


@pytest.mark.parametrize("status", [400, 201, 204, 302])
@pytest.mark.anyio
async def test_non_200_statuses_map_to_a_refusal(
    monkeypatch: pytest.MonkeyPatch, status: int
) -> None:
    resolver = _Resolver()
    monkeypatch.setattr(authority, "credentials_for", lambda _settings: resolver)
    settings = _settings()

    def handle(request: httpx.Request) -> httpx.Response:
        return httpx.Response(status, json={"message": "fixture"})

    async with httpx.AsyncClient(transport=httpx.MockTransport(handle)) as client:
        with pytest.raises(AuthorityRefused) as excinfo:
            await authority.verify_publication_identity(_Lineage(), _advance(), settings, client)

    assert type(excinfo.value) is AuthorityRefused
    assert str(excinfo.value) == IDENTITY_REFUSED


@pytest.mark.anyio
async def test_a_failing_pull_read_is_unavailable_after_a_good_repository(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    resolver = _Resolver()
    monkeypatch.setattr(authority, "credentials_for", lambda _settings: resolver)
    settings = _settings()
    repo, _pr = _payloads()
    calls: list[httpx.Request] = []

    def handle(request: httpx.Request) -> httpx.Response:
        calls.append(request)
        if request.url.path.endswith(f"/pulls/{PR_NUMBER}"):
            return httpx.Response(404, json={"message": "gone"})
        return httpx.Response(200, json=repo)

    async with httpx.AsyncClient(transport=httpx.MockTransport(handle)) as client:
        with pytest.raises(AuthorityUnavailable) as excinfo:
            await authority.verify_publication_identity(_Lineage(), _advance(), settings, client)

    assert str(excinfo.value) == UNAVAILABLE
    assert len(calls) == 2


@pytest.mark.anyio
async def test_transport_error_is_unavailable(monkeypatch: pytest.MonkeyPatch) -> None:
    resolver = _Resolver()
    monkeypatch.setattr(authority, "credentials_for", lambda _settings: resolver)
    settings = _settings()

    def handle(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("fixture down", request=request)

    async with httpx.AsyncClient(transport=httpx.MockTransport(handle)) as client:
        with pytest.raises(AuthorityUnavailable) as excinfo:
            await authority.verify_publication_identity(_Lineage(), _advance(), settings, client)

    assert str(excinfo.value) == UNAVAILABLE


@pytest.mark.anyio
async def test_unreadable_json_is_unavailable(monkeypatch: pytest.MonkeyPatch) -> None:
    resolver = _Resolver()
    monkeypatch.setattr(authority, "credentials_for", lambda _settings: resolver)
    settings = _settings()

    def handle(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, content=b"{not json")

    async with httpx.AsyncClient(transport=httpx.MockTransport(handle)) as client:
        with pytest.raises(AuthorityUnavailable) as excinfo:
            await authority.verify_publication_identity(_Lineage(), _advance(), settings, client)

    assert str(excinfo.value) == UNAVAILABLE


@pytest.mark.anyio
async def test_non_mapping_payload_is_a_refusal(monkeypatch: pytest.MonkeyPatch) -> None:
    resolver = _Resolver()
    monkeypatch.setattr(authority, "credentials_for", lambda _settings: resolver)
    settings = _settings()

    def handle(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json=["not", "a", "mapping"])

    async with httpx.AsyncClient(transport=httpx.MockTransport(handle)) as client:
        with pytest.raises(AuthorityRefused) as excinfo:
            await authority.verify_publication_identity(_Lineage(), _advance(), settings, client)

    assert type(excinfo.value) is AuthorityRefused
    assert str(excinfo.value) == IDENTITY_REFUSED


@pytest.mark.anyio
async def test_outcome_head_sha_is_checked_against_provider_truth(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    resolver = _Resolver()
    monkeypatch.setattr(authority, "credentials_for", lambda _settings: resolver)
    settings = _settings()
    repo, pr = _payloads(html_base="https://api.example.test", head_sha="b" * 40)
    async with httpx.AsyncClient(transport=httpx.MockTransport(_handler(repo, pr))) as client:
        with pytest.raises(AuthorityRefused) as excinfo:
            await authority.verify_publication_identity(_Lineage(), _advance(), settings, client)

    assert type(excinfo.value) is AuthorityRefused
    assert str(excinfo.value) == IDENTITY_REFUSED


@pytest.mark.anyio
async def test_open_outcome_on_a_merged_pull_is_terminal(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    resolver = _Resolver()
    monkeypatch.setattr(authority, "credentials_for", lambda _settings: resolver)
    settings = _settings()
    repo, pr = _payloads(html_base="https://api.example.test", state="closed", merged=True)
    async with httpx.AsyncClient(transport=httpx.MockTransport(_handler(repo, pr))) as client:
        with pytest.raises(PublicationRemoteTerminal) as excinfo:
            await authority.verify_publication_identity(_Lineage(), _advance(), settings, client)

    assert excinfo.value.state == "merged"
    assert str(excinfo.value) == "publication pull request is already merged"


@pytest.mark.anyio
async def test_outcome_state_is_passed_through_to_the_validator(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    resolver = _Resolver()
    monkeypatch.setattr(authority, "credentials_for", lambda _settings: resolver)
    settings = _settings()
    repo, pr = _payloads(html_base="https://api.example.test", state="closed", merged=True)
    async with httpx.AsyncClient(transport=httpx.MockTransport(_handler(repo, pr))) as client:
        proof = await authority.verify_publication_identity(
            _Lineage(), _advance(state="merged"), settings, client
        )

    assert isinstance(proof, VerifiedPublicationIdentity)


# --- verify_code_host_identity helpers --------------------------------------

REPO_REF = RepositoryRef("gitlab", "gitlab.example.test", "42", "group/proj")
RESOLVED = RepositoryRef("gitlab", "gitlab.example.test", "42", "group/proj")
CH_PR_NUMBER = 7
CH_URL = f"https://gitlab.example.test/group/proj/-/merge_requests/{CH_PR_NUMBER}"
HISTORICAL = "historical lineage identity cannot be reconstructed"
CH_REFUSED = "publication code host identity was refused"
CH_UNAVAILABLE = "publication code host identity could not be verified"
CH_STATE_REFUSED = "publication code host state was refused"


def _ch_data(**overrides: Any) -> PublicationLineageAdvance:
    values: dict[str, Any] = {
        "expected_version": 1,
        "expected_head_sha": HEAD_SHA,
        "expected_publication_version": 1,
        "lease_owner": "worker-example",
        "state": "open",
        "pr_number": CH_PR_NUMBER,
        "pr_url": CH_URL,
        "head_sha": HEAD_SHA,
        "metadata_updated_at": None,
    }
    values.update(overrides)
    return PublicationLineageAdvance(**values)


class _CodeHost:
    def __init__(
        self, *, pull: PullRequest | None = None, error: BaseException | None = None
    ) -> None:
        self.pull = pull
        self.error = error
        self.calls: list[PullRequestRef] = []

    async def read_pull_request(self, ref: PullRequestRef) -> PullRequest:
        self.calls.append(ref)
        if self.error is not None:
            raise self.error
        assert self.pull is not None
        return self.pull


def _pull(
    *,
    number: str = str(CH_PR_NUMBER),
    head_ref: str = BRANCH,
    head_sha: str = HEAD_SHA,
    state: PullRequestState = PullRequestState.OPEN,
    url: str = CH_URL,
    base_ref: str = "main",
    repository: RepositoryRef = RESOLVED,
) -> PullRequest:
    return PullRequest(
        PullRequestRef(repository, number),
        head_sha,
        head_ref,
        base_ref,
        state,
        url,
    )


def _patch_resolve(
    monkeypatch: pytest.MonkeyPatch,
    *,
    resolved: RepositoryRef = RESOLVED,
    error: BaseException | None = None,
) -> list[tuple[Any, RepositoryRef]]:
    calls: list[tuple[Any, RepositoryRef]] = []

    async def fake_resolve(code_host: Any, repository: RepositoryRef) -> RepositoryRef:
        calls.append((code_host, repository))
        if error is not None:
            raise error
        return resolved

    monkeypatch.setattr(authority, "resolve_stored", fake_resolve)
    return calls


def _ch_lineage(**overrides: Any) -> _Lineage:
    values: dict[str, Any] = {
        "pr_number": CH_PR_NUMBER,
        "repository_project_id": "42",
        "branch": BRANCH,
    }
    values.update(overrides)
    return _Lineage(**values)


async def _verify_ch(
    monkeypatch: pytest.MonkeyPatch,
    *,
    host: _CodeHost,
    lineage: _Lineage | None = None,
    data: PublicationLineageAdvance | None = None,
    resolve_error: BaseException | None = None,
) -> CodeHostPublicationIdentity:
    _patch_resolve(monkeypatch, error=resolve_error)
    return await authority.verify_code_host_identity(
        lineage if lineage is not None else _ch_lineage(),
        data if data is not None else _ch_data(),
        host,
        REPO_REF,
    )


# --- verify_code_host_identity eligibility ----------------------------------


@pytest.mark.anyio
async def test_code_host_verifier_refuses_a_lineage_without_a_binding(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    host = _CodeHost(pull=_pull())
    with pytest.raises(AuthorityRefused) as excinfo:
        await _verify_ch(monkeypatch, host=host, lineage=_ch_lineage(binding_id=None))

    assert type(excinfo.value) is AuthorityRefused
    assert str(excinfo.value) == HISTORICAL
    assert host.calls == []


@pytest.mark.anyio
async def test_code_host_verifier_refuses_a_pr_without_a_project_id(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    host = _CodeHost(pull=_pull())
    with pytest.raises(AuthorityRefused) as excinfo:
        await _verify_ch(monkeypatch, host=host, lineage=_ch_lineage(repository_project_id=None))

    assert type(excinfo.value) is AuthorityRefused
    assert str(excinfo.value) == HISTORICAL
    assert host.calls == []


@pytest.mark.anyio
async def test_code_host_verifier_proceeds_without_a_pr_or_project_id(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    host = _CodeHost(pull=_pull())

    identity = await _verify_ch(
        monkeypatch, host=host, lineage=_ch_lineage(pr_number=None, repository_project_id=None)
    )

    assert host.calls[0].number == str(CH_PR_NUMBER)
    assert identity.pr_id == str(CH_PR_NUMBER)


# --- verify_code_host_identity failure mapping ------------------------------


@pytest.mark.anyio
async def test_not_found_while_resolving_is_a_refusal(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    host = _CodeHost(pull=_pull())
    with pytest.raises(AuthorityRefused) as excinfo:
        await _verify_ch(monkeypatch, host=host, resolve_error=NotFound("gone"))

    assert type(excinfo.value) is AuthorityRefused
    assert str(excinfo.value) == CH_REFUSED
    assert host.calls == []


@pytest.mark.parametrize("error", [Unavailable("later"), ForgeError("boom")])
@pytest.mark.anyio
async def test_forge_error_while_resolving_is_unavailable(
    monkeypatch: pytest.MonkeyPatch, error: BaseException
) -> None:
    host = _CodeHost(pull=_pull())
    with pytest.raises(AuthorityUnavailable) as excinfo:
        await _verify_ch(monkeypatch, host=host, resolve_error=error)

    assert str(excinfo.value) == CH_UNAVAILABLE
    assert host.calls == []


@pytest.mark.anyio
async def test_not_found_while_reading_the_pull_is_a_refusal(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    host = _CodeHost(error=NotFound("gone"))
    with pytest.raises(AuthorityRefused) as excinfo:
        await _verify_ch(monkeypatch, host=host)

    assert type(excinfo.value) is AuthorityRefused
    assert str(excinfo.value) == CH_REFUSED


@pytest.mark.parametrize("error", [Unavailable("later"), ForgeError("boom")])
@pytest.mark.anyio
async def test_forge_error_while_reading_the_pull_is_unavailable(
    monkeypatch: pytest.MonkeyPatch, error: BaseException
) -> None:
    host = _CodeHost(error=error)
    with pytest.raises(AuthorityUnavailable) as excinfo:
        await _verify_ch(monkeypatch, host=host)

    assert str(excinfo.value) == CH_UNAVAILABLE


# --- verify_code_host_identity reads and call arguments ---------------------


@pytest.mark.anyio
async def test_code_host_verifier_reads_the_stored_repository_and_returns_identity(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    host = _CodeHost(pull=_pull())
    resolve_calls = _patch_resolve(monkeypatch)

    identity = await authority.verify_code_host_identity(_ch_lineage(), _ch_data(), host, REPO_REF)

    assert resolve_calls == [(host, REPO_REF)]
    assert len(host.calls) == 1
    assert host.calls[0].repository is RESOLVED
    assert host.calls[0].number == str(CH_PR_NUMBER)
    assert isinstance(identity, CodeHostPublicationIdentity)
    assert identity.repository is RESOLVED
    assert identity.pr_id == str(CH_PR_NUMBER)
    assert identity.pr_url == CH_URL
    assert identity.base_ref == "main"


@pytest.mark.anyio
async def test_pull_ref_number_is_the_text_of_the_outcome_number(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    host = _CodeHost(pull=_pull(number="17"))
    _patch_resolve(monkeypatch)

    with pytest.raises(AuthorityRefused) as excinfo:
        await authority.verify_code_host_identity(_ch_lineage(), _ch_data(), host, REPO_REF)

    assert host.calls[0].number == "7"
    assert str(excinfo.value) == CH_REFUSED


@pytest.mark.anyio
async def test_pull_ref_number_comes_from_the_outcome_not_the_lineage(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    host = _CodeHost(pull=_pull(number=str(CH_PR_NUMBER)))
    _patch_resolve(monkeypatch)

    identity = await authority.verify_code_host_identity(
        _ch_lineage(pr_number=CH_PR_NUMBER + 90), _ch_data(), host, REPO_REF
    )

    assert host.calls[0].number == str(CH_PR_NUMBER)
    assert identity.pr_id == str(CH_PR_NUMBER)


# --- verify_code_host_identity identity guards ------------------------------


@pytest.mark.parametrize(
    ("pull_kwargs", "message"),
    [
        ({"number": "8"}, CH_REFUSED),
        ({"head_ref": "other"}, CH_REFUSED),
        ({"head_sha": "b" * 40}, CH_REFUSED),
        ({"url": ""}, CH_REFUSED),
        ({"base_ref": ""}, CH_REFUSED),
        ({"base_ref": "b" * 1025}, CH_REFUSED),
    ],
)
@pytest.mark.anyio
async def test_code_host_identity_mismatches_are_refused(
    monkeypatch: pytest.MonkeyPatch, pull_kwargs: dict[str, Any], message: str
) -> None:
    host = _CodeHost(pull=_pull(**pull_kwargs))
    with pytest.raises(AuthorityRefused) as excinfo:
        await _verify_ch(monkeypatch, host=host)

    assert type(excinfo.value) is AuthorityRefused
    assert str(excinfo.value) == message


@pytest.mark.anyio
async def test_code_host_head_sha_comparison_ignores_case(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    host = _CodeHost(pull=_pull(head_sha=HEAD_SHA.upper()))

    identity = await _verify_ch(monkeypatch, host=host)

    assert identity.pr_id == str(CH_PR_NUMBER)


@pytest.mark.anyio
async def test_code_host_base_ref_of_exactly_1024_is_accepted(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    base_ref = "b" * 1024
    host = _CodeHost(pull=_pull(base_ref=base_ref))

    identity = await _verify_ch(monkeypatch, host=host)

    assert identity.base_ref == base_ref


# --- verify_code_host_identity state machine --------------------------------


@pytest.mark.parametrize(
    ("state", "expected_terminal"),
    [
        (PullRequestState.MERGED, "merged"),
        (PullRequestState.CLOSED, "closed"),
    ],
)
@pytest.mark.anyio
async def test_open_outcome_on_a_terminal_pull_is_a_remote_terminal(
    monkeypatch: pytest.MonkeyPatch,
    state: PullRequestState,
    expected_terminal: str,
) -> None:
    host = _CodeHost(pull=_pull(state=state))

    with pytest.raises(PublicationRemoteTerminal) as excinfo:
        await _verify_ch(monkeypatch, host=host)

    assert excinfo.value.state == expected_terminal
    assert str(excinfo.value) == f"publication pull request is already {expected_terminal}"


@pytest.mark.parametrize(
    ("outcome", "state"),
    [
        ("closed", PullRequestState.MERGED),
        ("merged", PullRequestState.CLOSED),
        ("merged", PullRequestState.OPEN),
    ],
)
@pytest.mark.anyio
async def test_non_terminal_code_host_state_mismatch_is_a_plain_refusal(
    monkeypatch: pytest.MonkeyPatch, outcome: str, state: PullRequestState
) -> None:
    host = _CodeHost(pull=_pull(state=state))

    with pytest.raises(AuthorityRefused) as excinfo:
        await _verify_ch(monkeypatch, host=host, data=_ch_data(state=outcome))

    assert type(excinfo.value) is AuthorityRefused
    assert not isinstance(excinfo.value, PublicationRemoteTerminal)
    assert str(excinfo.value) == CH_STATE_REFUSED


@pytest.mark.parametrize(
    ("outcome", "state"),
    [
        ("merged", PullRequestState.MERGED),
        ("closed", PullRequestState.CLOSED),
    ],
)
@pytest.mark.anyio
async def test_matching_code_host_outcome_states_are_accepted(
    monkeypatch: pytest.MonkeyPatch, outcome: str, state: PullRequestState
) -> None:
    host = _CodeHost(pull=_pull(state=state))

    identity = await _verify_ch(monkeypatch, host=host, data=_ch_data(state=outcome))

    assert isinstance(identity, CodeHostPublicationIdentity)
    assert identity.pr_url == CH_URL


@pytest.mark.anyio
async def test_code_host_not_found_suppresses_its_cause(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    host = _CodeHost(error=NotFound("gone"))

    with pytest.raises(AuthorityRefused) as excinfo:
        await _verify_ch(monkeypatch, host=host)

    assert excinfo.value.__cause__ is None
    assert excinfo.value.__suppress_context__ is True


@pytest.mark.anyio
async def test_code_host_forge_error_suppresses_its_cause(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    host = _CodeHost(error=Unavailable("later"))

    with pytest.raises(AuthorityUnavailable) as excinfo:
        await _verify_ch(monkeypatch, host=host)

    assert excinfo.value.__cause__ is None
    assert excinfo.value.__suppress_context__ is True


@pytest.mark.anyio
async def test_code_host_identity_records_the_resolved_repository_not_the_input(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    moved = RepositoryRef("gitlab", "gitlab.example.test", "42", "group/renamed")
    host = _CodeHost(pull=_pull(repository=moved))
    _patch_resolve(monkeypatch, resolved=moved)

    identity = await authority.verify_code_host_identity(_ch_lineage(), _ch_data(), host, REPO_REF)

    assert identity.repository is moved
    assert identity.lineage_values()["code_host_kind"] == "gitlab"
    assert identity.lineage_values()["code_host_host"] == "gitlab.example.test"
    assert identity.lineage_values()["repository_project_id"] == "42"
