"""The GitHub CodeHost adapter against a scripted GitHub (ADR 0197, #3831).

The pull request, branch and commit cases are the publication worker's former
GitHub tests, moved here with the calls: the worker now asks the API, and the
API asks GitHub through this adapter (`curie_api.publication_pulls`).
"""

from __future__ import annotations

import asyncio
import base64
import json
import logging
import uuid
from collections.abc import Callable, Coroutine
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from typing import Any

import httpx
import pytest
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import rsa
from curie_api import factory_ci
from curie_api.config import Settings
from curie_api.forges import types
from curie_api.forges.capabilities import (
    CODE_HOST_OPERATIONS,
    Operation,
    Support,
    validate_declaration,
)
from curie_api.forges.errors import Ambiguous, NotFound, Unauthorized, Unavailable
from curie_api.forges.github import code_host as code_host_module
from curie_api.forges.github.code_host import (
    PLAN_GATED_BRANCH_RULES_MESSAGE,
    GitHubCodeHost,
)
from curie_api.forges.hosts import github_host, repository_ref, resolve_stored
from curie_api.forges.ports import CodeHost
from curie_api.forges.types import (
    Actor,
    CheckState,
    CredentialScope,
    FeedbackKind,
    PullRequestRef,
    PullRequestState,
    RollupState,
)
from curie_api.github_app import GitHubAuth, GitHubCredentials
from curie_api.publication_pulls import (
    PullRequestContract,
    PullRequestRefused,
    adopt_or_open,
    revision_refusal,
)
from forge_fakes.github import GitHubRepositoryFake

REPO = "acme-corp/acme-bot"
REPO_ID = 4401
OUTSIDER_REPO_ID = 4402
BRANCH = "curie/thread-lineage-example"
PR_URL = f"https://github.com/{REPO}/pull/123"
REVISION_ID = uuid.UUID("44444444-4444-4444-8444-444444444444")
PRIOR_HEAD = "a" * 40
REVISION_HEAD = "b" * 40
GIT_HEADER = "Basic " + base64.b64encode(b"x-access-token:fixture-installation-token").decode()
TITLE = "Update repository"
BODY = "Approved platform publication."

Handler = Callable[[httpx.Request], httpx.Response]


def _settings(**overrides: Any) -> Settings:
    return Settings(**overrides)


@pytest.fixture(autouse=True)
def _git_credential(monkeypatch: pytest.MonkeyPatch) -> None:
    def resolve(repo_full_name: str, *, html_base: str, credentials: Any) -> tuple[str, str]:
        return f"{html_base}/{repo_full_name}.git", GIT_HEADER

    monkeypatch.setattr(code_host_module, "resolve_repository_credential", resolve)


def _code_host(
    client: httpx.AsyncClient,
    settings: Settings | None = None,
    *,
    credentials: Any = None,
    installations: dict[str, int] | None = None,
) -> GitHubCodeHost:
    """The adapter as an install's GitHub code host builds it (#4397): its API,
    HTML base and timeout, minting through ``credentials`` (the install's App
    credential unless a test supplies a fake)."""

    settings = settings or _settings()
    return GitHubCodeHost(
        client,
        api_url=settings.github_api_url,
        html_base=settings.github_html_base,
        timeout_s=settings.github_app_timeout_seconds,
        credentials=(
            credentials
            if credentials is not None
            else GitHubCredentials(auth=GitHubAuth.from_settings(settings))
        ),
        installations=installations,
    )


def _with_host[T](
    handler: Handler,
    body: Callable[[GitHubCodeHost], Coroutine[Any, Any, T]],
    *,
    settings: Settings | None = None,
    credentials: Any = None,
) -> T:
    async def run() -> T:
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
            return await body(_code_host(client, settings, credentials=credentials))

    return asyncio.run(run())


def _with_ci_host[T](
    credentials: Any,
    handler: Handler,
    body: Callable[[GitHubCodeHost], Coroutine[Any, Any, T]],
) -> T:
    return _with_host(handler, body, credentials=credentials)


def _repository(settings: Settings | None = None) -> types.RepositoryRef:
    return repository_ref(settings or _settings(), path=REPO, project_id=REPO_ID)


def _pull(**overrides: Any) -> dict[str, Any]:
    # https://docs.github.com/en/rest/pulls/pulls#get-a-pull-request
    # head.repo.id and base.repo.id are the repository's integer id.
    pull: dict[str, Any] = {
        "number": 123,
        "html_url": PR_URL,
        "state": "open",
        "merged_at": None,
        "title": TITLE,
        "body": BODY,
        "head": {"ref": BRANCH, "sha": REVISION_HEAD, "repo": {"id": REPO_ID, "full_name": REPO}},
        "base": {"ref": "main", "repo": {"id": REPO_ID, "full_name": REPO}},
    }
    pull.update(overrides)
    return pull


def _contract(*, base: str = "main", draft: bool = False) -> PullRequestContract:
    return PullRequestContract(branch=BRANCH, base=base, title=TITLE, body=BODY, draft=draft)


async def _recover(
    host: GitHubCodeHost, *, base: str | None = None, draft: bool = False
) -> types.PullRequest | None:
    """What the internal recovery route does: the WorkItem base, else the default."""

    repository = _repository()
    resolved = base or (await resolve_stored(host, repository)).default_branch
    assert resolved is not None
    return await adopt_or_open(
        host,
        repository,
        _contract(base=resolved, draft=draft),
        expected_head_sha=REVISION_HEAD,
        adopt_only=False,
        before_open=_open_clear,
    )


async def _open_clear() -> None:
    """A publish-time check that finds no other publication."""


def _repo_payload() -> dict[str, Any]:
    return {"id": REPO_ID, "full_name": REPO, "default_branch": "main"}


# --- declaration ------------------------------------------------------------------


def test_every_operation_is_declared_supported() -> None:
    async def body(host: GitHubCodeHost) -> None:
        port: CodeHost = host
        validate_declaration(port.capabilities, CODE_HOST_OPERATIONS)
        assert set(port.capabilities.values()) == {Support.SUPPORTED}
        # UI evidence hosting (the Git Data API) is declared like every other op.
        assert port.capabilities[Operation.STORE_EVIDENCE] is Support.SUPPORTED
        assert port.capabilities[Operation.DELETE_EVIDENCE] is Support.SUPPORTED
        assert (port.kind, port.host) == (types.GITHUB, "github.com")

    _with_host(lambda request: httpx.Response(500), body)


def test_the_identity_host_keeps_a_ghe_port_like_the_tracker_and_stored_rows() -> None:
    settings = _settings(GITHUB_API_URL="https://GHE.example.com:8443/api/v3")

    host = _with_host(
        lambda request: httpx.Response(500),
        lambda host: asyncio.sleep(0, result=host.host),
        settings=settings,
    )

    assert host == github_host(settings) == "ghe.example.com:8443"


# --- pull requests (formerly the worker's GitHubPublicationLookup) -----------------


def test_stored_pull_number_is_the_only_identity_used_for_lineage_truth() -> None:
    requests: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        assert request.url.path == f"/repos/{REPO}/pulls/123"
        return httpx.Response(
            200,
            json=_pull(
                title="A human may edit this without changing identity",
                body="Mutable prose is not a recovery key.",
                head={
                    "ref": BRANCH,
                    "sha": REVISION_HEAD,
                    "repo": {"id": REPO_ID, "full_name": REPO},
                },
                base={"ref": "main", "repo": {"id": REPO_ID, "full_name": REPO}},
            ),
        )

    observed = _with_host(
        handler, lambda host: host.read_pull_request(PullRequestRef(_repository(), "123"))
    )

    assert len(requests) == 1
    assert requests[0].headers["Authorization"] == GIT_HEADER
    assert observed.ref.number == "123"
    assert observed.url == PR_URL
    assert observed.state is PullRequestState.OPEN
    assert observed.head_sha == REVISION_HEAD
    assert observed.head_ref == BRANCH


def test_add_pull_request_labels_uses_the_documented_issue_endpoint_and_credential() -> None:
    github = GitHubRepositoryFake()
    github.branches[BRANCH] = REVISION_HEAD

    async def body(host: GitHubCodeHost) -> None:
        pull = await host.open_pull_request(
            _repository(), head_ref=BRANCH, base_ref="main", title=TITLE, body=BODY, draft=False
        )
        await host.add_pull_request_labels(pull.ref, ["SMOKE", "ready"])

    _with_host(github.handle, body)

    [request] = github.label_requests
    assert request.method == "POST"
    assert request.url.path == f"/repos/{REPO}/issues/1/labels"
    assert request.headers["Authorization"] == GIT_HEADER
    assert json.loads(request.content) == {"labels": ["SMOKE", "ready"]}
    assert github.issues[1]["labels"] == [{"name": "SMOKE"}, {"name": "ready"}]


def test_close_and_reopen_pull_request_cycles_state_on_the_same_head() -> None:
    github = GitHubRepositoryFake()
    github.branches[BRANCH] = REVISION_HEAD
    requests: list[httpx.Request] = []

    def handle(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return github.handle(request)

    async def body(host: GitHubCodeHost) -> None:
        pull = await host.open_pull_request(
            _repository(), head_ref=BRANCH, base_ref="main", title=TITLE, body=BODY, draft=False
        )
        reopened = await host.close_and_reopen_pull_request(
            pull.ref, expected_head_sha=REVISION_HEAD
        )
        assert reopened.ref.number == pull.ref.number
        assert reopened.state is PullRequestState.OPEN
        assert reopened.head_sha == REVISION_HEAD

    _with_host(handle, body)

    patches = [request for request in requests if request.method == "PATCH"]
    assert [json.loads(request.content).get("state") for request in patches] == ["closed", "open"]
    assert github.pulls[1]["state"] == "open"


def test_close_and_reopen_retries_a_failed_reopen_once() -> None:
    github = GitHubRepositoryFake()
    github.branches[BRANCH] = REVISION_HEAD
    open_attempts = 0

    def handle(request: httpx.Request) -> httpx.Response:
        nonlocal open_attempts
        if request.method == "PATCH" and json.loads(request.content).get("state") == "open":
            open_attempts += 1
            if open_attempts == 1:
                return httpx.Response(503, json={"message": "provider payload stays private"})
        return github.handle(request)

    async def body(host: GitHubCodeHost) -> None:
        pull = await host.open_pull_request(
            _repository(), head_ref=BRANCH, base_ref="main", title=TITLE, body=BODY, draft=False
        )
        reopened = await host.close_and_reopen_pull_request(
            pull.ref, expected_head_sha=REVISION_HEAD
        )
        assert reopened.state is PullRequestState.OPEN

    _with_host(handle, body)
    assert open_attempts == 2


def test_close_and_reopen_refuses_a_moved_head_after_reopening() -> None:
    github = GitHubRepositoryFake()
    github.branches[BRANCH] = REVISION_HEAD

    async def body(host: GitHubCodeHost) -> None:
        pull = await host.open_pull_request(
            _repository(), head_ref=BRANCH, base_ref="main", title=TITLE, body=BODY, draft=False
        )
        await host.close_and_reopen_pull_request(pull.ref, expected_head_sha="f" * 40)

    with pytest.raises(Unavailable):
        _with_host(github.handle, body)

    # The refusal never leaves the pull request closed.
    assert github.pulls[1]["state"] == "open"


def test_add_pull_request_labels_reports_an_external_forge_failure() -> None:
    requests: list[httpx.Request] = []

    def unavailable(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return httpx.Response(503, json={"message": "provider payload stays private"})

    with pytest.raises(Unavailable):
        _with_host(
            unavailable,
            lambda host: host.add_pull_request_labels(
                PullRequestRef(_repository(), "123"), ["SMOKE"]
            ),
        )

    assert len(requests) == 1


@pytest.mark.parametrize(
    "returned_base", ["https://github.example.com/forge", "https://github.com"]
)
def test_enterprise_lineage_lookup_validates_the_configured_html_origin(
    returned_base: str,
) -> None:
    settings = _settings(GITHUB_API_URL="https://github.example.com/forge/api/v3")
    requests: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return httpx.Response(
            200,
            json=_pull(
                html_url=f"{returned_base}/{REPO}/pull/123",
                head={
                    "ref": BRANCH,
                    "sha": REVISION_HEAD,
                    "repo": {"id": REPO_ID, "full_name": REPO},
                },
                base={"ref": "main", "repo": {"id": REPO_ID, "full_name": REPO}},
            ),
        )

    async def body(host: GitHubCodeHost) -> types.PullRequest:
        return await host.read_pull_request(PullRequestRef(_repository(settings), "123"))

    if returned_base == "https://github.com":
        with pytest.raises(Unavailable, match="pull_request_mismatch"):
            _with_host(handler, body, settings=settings)
    else:
        pull = _with_host(handler, body, settings=settings)
        assert pull.url == f"{returned_base}/{REPO}/pull/123"

    assert [str(request.url) for request in requests] == [
        f"https://github.example.com/forge/api/v3/repos/{REPO}/pulls/123"
    ]


@pytest.mark.parametrize(
    ("state", "merged_at", "expected"),
    [
        ("closed", None, PullRequestState.CLOSED),
        ("closed", "2026-09-03T00:00:00Z", PullRequestState.MERGED),
    ],
)
def test_stored_pull_number_reports_terminal_state_without_title_matching(
    state: str, merged_at: str | None, expected: PullRequestState
) -> None:
    def handler(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            json=_pull(state=state, merged_at=merged_at, title="Edited", body="Edited body"),
        )

    observed = _with_host(
        handler, lambda host: host.read_pull_request(PullRequestRef(_repository(), "123"))
    )

    assert observed.state is expected


@pytest.mark.parametrize(
    ("message", "parent", "error"),
    [
        ("Approved revision without a trailer", PRIOR_HEAD, "revision marker"),
        (f"Approved revision\n\nCurie-Revision: {REVISION_ID}", "c" * 40, "expected parent"),
    ],
    ids=("missing-marker", "wrong-parent"),
)
def test_lost_response_adopts_only_the_marked_revision_with_expected_parent(
    message: str, parent: str, error: str
) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        assert request.url.path == f"/repos/{REPO}/git/commits/{REVISION_HEAD}"
        return httpx.Response(
            200, json={"sha": REVISION_HEAD, "message": message, "parents": [{"sha": parent}]}
        )

    commit = _with_host(handler, lambda host: host.read_commit(_repository(), REVISION_HEAD))

    refusal = revision_refusal(
        commit,
        commit_sha=REVISION_HEAD,
        revision_ids=frozenset({REVISION_ID}),
        expected_parent=PRIOR_HEAD,
    )
    assert refusal is not None and error in refusal


def test_lost_response_adopts_the_exact_marked_revision_commit() -> None:
    def handler(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            json={
                "sha": REVISION_HEAD,
                "message": f"Approved revision\n\nCurie-Revision: {REVISION_ID}",
                "parents": [{"sha": PRIOR_HEAD}],
            },
        )

    commit = _with_host(handler, lambda host: host.read_commit(_repository(), REVISION_HEAD))

    assert commit.sha == REVISION_HEAD
    assert (
        revision_refusal(
            commit,
            commit_sha=REVISION_HEAD,
            revision_ids=frozenset({REVISION_ID}),
            expected_parent=PRIOR_HEAD,
        )
        is None
    )


_PREDECESSOR_REVISION = uuid.UUID("99999999-9999-4999-8999-999999999999")
_UNRELATED_REVISION = uuid.UUID("cccccccc-cccc-4ccc-8ccc-cccccccccccc")


@pytest.mark.parametrize(
    ("revision_ids", "parents", "refused"),
    [
        (frozenset({REVISION_ID, _PREDECESSOR_REVISION}), [PRIOR_HEAD], None),
        (frozenset({REVISION_ID}), [PRIOR_HEAD], "revision marker"),
        (frozenset({REVISION_ID, _UNRELATED_REVISION}), [PRIOR_HEAD], "revision marker"),
        (frozenset({REVISION_ID, _PREDECESSOR_REVISION}), ["c" * 40], "expected parent"),
        (
            frozenset({REVISION_ID, _PREDECESSOR_REVISION}),
            [PRIOR_HEAD, "c" * 40],
            "expected parent",
        ),
    ],
    ids=("adoptable", "own-only", "outside-set", "wrong-parent", "two-parents"),
)
def test_recovery_accepts_an_adoptable_marker_only_on_the_expected_parent(
    revision_ids: frozenset[uuid.UUID], parents: list[str], refused: str | None
) -> None:
    """A predecessor's pushed commit stands for a recovery only by its marker (#5429)."""

    def handler(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            json={
                "sha": REVISION_HEAD,
                "message": f"Approved revision\n\nCurie-Revision: {_PREDECESSOR_REVISION}",
                "parents": [{"sha": parent} for parent in parents],
            },
        )

    commit = _with_host(handler, lambda host: host.read_commit(_repository(), REVISION_HEAD))

    refusal = revision_refusal(
        commit, commit_sha=REVISION_HEAD, revision_ids=revision_ids, expected_parent=PRIOR_HEAD
    )
    if refused is None:
        assert refusal is None
    else:
        assert refusal is not None and refused in refusal


def test_missing_job_recovery_reads_the_exact_lineage_branch_head() -> None:
    requests: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return httpx.Response(200, json={"object": {"sha": REVISION_HEAD}})

    head = _with_host(handler, lambda host: host.branch_head(_repository(), BRANCH))

    assert head == REVISION_HEAD
    assert len(requests) == 1
    assert requests[0].url.raw_path.decode() == (
        f"/repos/{REPO}/git/ref/heads/curie%2Fthread-lineage-example"
    )
    assert requests[0].headers["Authorization"] == GIT_HEADER


def test_an_absent_branch_has_no_head() -> None:
    # Contents read is required by this endpoint, which returns matching refs:
    # https://docs.github.com/en/rest/git/refs#list-matching-references
    # https://docs.github.com/en/rest/authentication/permissions-required-for-fine-grained-personal-access-tokens#repository-permissions-for-contents
    requests: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        if "/git/matching-refs/heads/" in request.url.path:
            return httpx.Response(200, json=[])
        return httpx.Response(404, json={"message": "Not Found"})

    head = _with_host(handler, lambda host: host.branch_head(_repository(), BRANCH))

    assert head is None
    assert len(requests) == 2
    assert requests[1].url.raw_path.decode() == (
        f"/repos/{REPO}/git/matching-refs/heads/curie%2Fthread-lineage-example"
    )
    assert all(request.headers["Authorization"] == GIT_HEADER for request in requests)


@pytest.mark.parametrize("status", [401, 403, 404, 409, 503])
def test_ref_404_requires_contents_access(status: int) -> None:
    # GitHub hides inaccessible resources behind the same 404 as missing refs:
    # https://docs.github.com/en/rest/using-the-rest-api/troubleshooting-the-rest-api
    def handler(request: httpx.Request) -> httpx.Response:
        if "/git/matching-refs/heads/" in request.url.path:
            return httpx.Response(status, json={"message": "Not Found"})
        return httpx.Response(404, json={"message": "Not Found"})

    error = Unauthorized if status in (401, 403) else NotFound if status == 404 else Unavailable
    with pytest.raises(error):
        _with_host(handler, lambda host: host.branch_head(_repository(), BRANCH))


@pytest.mark.parametrize("exact", [False, True])
def test_ref_404_matching_references_distinguishes_exact_branch(exact: bool) -> None:
    # Matching refs also returns names that merely share the requested prefix:
    # https://docs.github.com/en/rest/git/refs#list-matching-references
    def handler(request: httpx.Request) -> httpx.Response:
        if "/git/matching-refs/heads/" in request.url.path:
            return httpx.Response(
                200,
                json=[
                    {
                        "ref": f"refs/heads/{BRANCH}" + ("" if exact else "-other"),
                        "object": {"type": "commit", "sha": REVISION_HEAD},
                    }
                ],
            )
        return httpx.Response(404, json={"message": "Not Found"})

    head = _with_host(handler, lambda host: host.branch_head(_repository(), BRANCH))
    assert head == (REVISION_HEAD if exact else None)


@pytest.mark.parametrize(
    "payload",
    [
        {},
        [None],
        [{"ref": f"refs/heads/{BRANCH}"}],
        [{"ref": f"refs/heads/{BRANCH}", "object": {"sha": "invalid"}}],
    ],
)
def test_ref_404_malformed_contents_response_is_unavailable(payload: Any) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        if "/git/matching-refs/heads/" in request.url.path:
            return httpx.Response(200, json=payload)
        return httpx.Response(404, json={"message": "Not Found"})

    with pytest.raises(Unavailable, match="malformed_response"):
        _with_host(handler, lambda host: host.branch_head(_repository(), BRANCH))


@pytest.mark.parametrize(
    ("state", "merged_at", "terminal"),
    [
        ("closed", None, PullRequestState.CLOSED),
        ("closed", "2026-09-03T00:00:00Z", PullRequestState.MERGED),
    ],
)
def test_first_pr_recovery_recognizes_exact_terminal_pull_without_posting(
    state: str, merged_at: str | None, terminal: PullRequestState
) -> None:
    requests: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        if request.url.path == f"/repos/{REPO}":
            return httpx.Response(200, json=_repo_payload())
        assert request.url.path == f"/repos/{REPO}/pulls"
        assert request.url.params["state"] == "all"
        assert request.url.params["head"] == f"acme-corp:{BRANCH}"
        return httpx.Response(200, json=[_pull(state=state, merged_at=merged_at)])

    recovered = _with_host(handler, _recover)

    assert recovered is not None
    assert (
        recovered.ref.number,
        recovered.url,
        recovered.state,
        recovered.head_sha,
        recovered.head_ref,
    ) == ("123", PR_URL, terminal, REVISION_HEAD, BRANCH)
    assert [request.method for request in requests] == ["GET", "GET"]


def test_first_pr_recovery_rejects_pull_whose_head_was_replaced() -> None:
    requests: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        if request.url.path == f"/repos/{REPO}":
            return httpx.Response(200, json=_repo_payload())
        assert request.url.path == f"/repos/{REPO}/pulls"
        return httpx.Response(
            200,
            json=[
                _pull(
                    head={
                        "ref": BRANCH,
                        "sha": "c" * 40,
                        "repo": {"id": REPO_ID, "full_name": REPO},
                    }
                )
            ],
        )

    with pytest.raises(PullRequestRefused, match="expected commit"):
        _with_host(handler, _recover)

    assert [request.method for request in requests] == ["GET", "GET"]


def test_lost_create_response_recognizes_terminal_pull_without_second_post() -> None:
    requests: list[httpx.Request] = []
    pull_queries = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal pull_queries
        requests.append(request)
        if request.url.path == f"/repos/{REPO}":
            return httpx.Response(200, json=_repo_payload())
        if request.url.raw_path.decode().endswith("/git/ref/heads/curie%2Fthread-lineage-example"):
            return httpx.Response(200, json={"object": {"sha": REVISION_HEAD}})
        if request.method == "POST":
            raise httpx.ReadError("create response was lost", request=request)
        assert request.url.path == f"/repos/{REPO}/pulls"
        pull_queries += 1
        if pull_queries == 1:
            return httpx.Response(200, json=[])
        return httpx.Response(200, json=[_pull(state="closed")])

    recovered = _with_host(handler, _recover)

    assert recovered is not None
    assert recovered.state is PullRequestState.CLOSED
    assert recovered.head_sha == REVISION_HEAD
    assert [request.method for request in requests].count("POST") == 1
    assert pull_queries == 2


def test_lost_create_response_adopts_exact_open_pull_once() -> None:
    requests: list[httpx.Request] = []
    pull_queries = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal pull_queries
        requests.append(request)
        if request.url.path == f"/repos/{REPO}":
            return httpx.Response(200, json=_repo_payload())
        if request.url.raw_path.decode().endswith("/git/ref/heads/curie%2Fthread-lineage-example"):
            return httpx.Response(200, json={"object": {"sha": REVISION_HEAD}})
        if request.method == "POST":
            raise httpx.ReadError("create response was lost", request=request)
        assert request.url.path == f"/repos/{REPO}/pulls"
        assert request.url.params["state"] == "all"
        pull_queries += 1
        if pull_queries == 1:
            return httpx.Response(200, json=[])
        return httpx.Response(200, json=[_pull()])

    recovered = _with_host(handler, _recover)

    assert recovered is not None
    assert (
        recovered.ref.number,
        recovered.url,
        recovered.state,
        recovered.head_sha,
        recovered.head_ref,
    ) == ("123", PR_URL, PullRequestState.OPEN, REVISION_HEAD, BRANCH)
    assert [request.method for request in requests].count("POST") == 1
    assert pull_queries == 2


def test_a_lost_create_with_nothing_found_raises_the_create_failure() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == f"/repos/{REPO}":
            return httpx.Response(200, json=_repo_payload())
        if request.url.raw_path.decode().endswith("/git/ref/heads/curie%2Fthread-lineage-example"):
            return httpx.Response(200, json={"object": {"sha": REVISION_HEAD}})
        if request.method == "POST":
            return httpx.Response(422, json={"message": "Validation Failed"})
        return httpx.Response(200, json=[])

    with pytest.raises(Unavailable, match="github_error"):
        _with_host(handler, _recover)


def test_draft_recovery_posts_draft_and_refuses_a_non_draft_pull() -> None:
    posts: list[dict[str, object]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == f"/repos/{REPO}":
            return httpx.Response(200, json=_repo_payload())
        if request.url.raw_path.decode().endswith("/git/ref/heads/curie%2Fthread-lineage-example"):
            return httpx.Response(200, json={"object": {"sha": REVISION_HEAD}})
        if request.method == "POST":
            posts.append(json.loads(request.content))
            return httpx.Response(201, json=_pull(draft=False))
        return httpx.Response(200, json=[])

    async def body(host: GitHubCodeHost) -> types.PullRequest | None:
        return await _recover(host, draft=True)

    with pytest.raises(PullRequestRefused, match="required draft"):
        _with_host(handler, body)

    assert posts == [{"title": TITLE, "head": BRANCH, "base": "main", "body": BODY, "draft": True}]


def test_recovery_posts_with_the_given_base_and_never_reads_the_repository() -> None:
    requests: list[httpx.Request] = []
    posted: list[dict[str, Any]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        assert request.url.path != f"/repos/{REPO}", "repository default branch was read"
        if request.url.raw_path.decode().endswith("/git/ref/heads/curie%2Fthread-lineage-example"):
            return httpx.Response(200, json={"object": {"sha": REVISION_HEAD}})
        assert request.url.path == f"/repos/{REPO}/pulls"
        if request.method == "POST":
            body = json.loads(request.content)
            posted.append(body)
            return httpx.Response(
                201,
                json=_pull(
                    base={"ref": body["base"], "repo": {"id": REPO_ID, "full_name": REPO}},
                    title=body["title"],
                    body=body["body"],
                ),
            )
        return httpx.Response(200, json=[])

    async def body(host: GitHubCodeHost) -> types.PullRequest | None:
        return await _recover(host, base="next")

    recovered = _with_host(handler, body)

    assert recovered is not None
    assert recovered.ref.number == "123"
    assert [body["base"] for body in posted] == ["next"]
    assert all(request.url.path != f"/repos/{REPO}" for request in requests)


def test_a_fork_pull_request_from_the_branch_is_never_adopted() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == f"/repos/{REPO}":
            return httpx.Response(200, json=_repo_payload())
        return httpx.Response(
            200,
            json=[
                _pull(
                    head={
                        "ref": BRANCH,
                        "sha": REVISION_HEAD,
                        "repo": {"id": OUTSIDER_REPO_ID, "full_name": "outsider/acme-bot"},
                    }
                )
            ],
        )

    with pytest.raises(Unavailable, match="pull_request_mismatch"):
        _with_host(handler, _recover)


def test_several_pull_requests_from_the_branch_are_refused_without_picking_one() -> None:
    """As the worker's lookup did before the port: more than one listed is an error.

    The listing is not narrowed or ordered first, so neither the newest nor the
    one that matches the contract is adopted, and nothing is opened.
    """

    requests: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        if request.url.path == f"/repos/{REPO}":
            return httpx.Response(200, json=_repo_payload())
        assert request.url.path == f"/repos/{REPO}/pulls"
        return httpx.Response(
            200,
            json=[_pull(number=124, html_url=f"https://github.com/{REPO}/pull/124"), _pull()],
        )

    with pytest.raises(Ambiguous, match="multiple_pull_requests"):
        _with_host(handler, lambda host: host.find_pull_request(_repository(), head_ref=BRANCH))
    with pytest.raises(PullRequestRefused, match="more than one pull request") as refused:
        _with_host(handler, _recover)

    assert refused.value.code == "multiple_pull_requests"
    assert all(request.method == "GET" for request in requests)
    assert not any("/git/ref/" in request.url.path for request in requests)


def test_the_one_pull_request_listed_is_held_to_the_contract_branch() -> None:
    """The single listed pull request is adopted or refused, never filtered away."""

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == f"/repos/{REPO}":
            return httpx.Response(200, json=_repo_payload())
        assert request.method == "GET", "a pull request was opened"
        return httpx.Response(
            200,
            json=[
                _pull(
                    head={
                        "ref": "other",
                        "sha": REVISION_HEAD,
                        "repo": {"id": REPO_ID, "full_name": REPO},
                    }
                )
            ],
        )

    with pytest.raises(PullRequestRefused, match="approved publication contract"):
        _with_host(handler, _recover)


# --- ancestry (#5094) ---------------------------------------------------------------

# A root, a side branch merged back, and an unrelated branch off the root.
ROOT = "1" * 40
SIDE = "2" * 40
MAINLINE = "3" * 40
MERGE = "4" * 40
FORK = "5" * 40
GRAPH: dict[str, tuple[str, ...]] = {
    ROOT: (),
    SIDE: (ROOT,),
    MAINLINE: (ROOT,),
    MERGE: (MAINLINE, SIDE),
    FORK: (ROOT,),
}


def _reaches(descendant: str, ancestor: str) -> bool:
    pending, seen = [descendant], set()
    while pending:
        sha = pending.pop()
        if sha == ancestor:
            return True
        if sha not in seen:
            seen.add(sha)
            pending.extend(GRAPH[sha])
    return False


def _compare_handler(requests: list[httpx.Request]) -> Handler:
    """GitHub REST "Compare two commits": GET /repos/{owner}/{repo}/compare/{base}...{head}.

    ``status`` is identical, ahead (head is base plus commits), behind, or diverged.
    The fake answers from its own graph and replays the documented top-level fields.
    """

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        prefix = f"/repos/{REPO}/compare/"
        assert request.url.path.startswith(prefix), request.url.path
        base, head = request.url.path.removeprefix(prefix).split("...")
        if base not in GRAPH or head not in GRAPH:
            return httpx.Response(404, json={"message": "Not Found"})
        if base == head:
            status = "identical"
        elif _reaches(head, base):
            status = "ahead"
        elif _reaches(base, head):
            status = "behind"
        else:
            status = "diverged"
        return httpx.Response(
            200,
            json={
                "url": f"https://api.github.com/repos/{REPO}/compare/{base}...{head}",
                "status": status,
                "ahead_by": 0 if status in ("identical", "behind") else 1,
                "behind_by": 0 if status in ("identical", "ahead") else 1,
                "total_commits": 0,
                "base_commit": {"sha": base},
                "merge_base_commit": {"sha": ROOT},
                "commits": [],
                "files": [],
            },
        )

    return handler


def test_is_ancestor_of_identical_shas_is_true_without_a_request() -> None:
    requests: list[httpx.Request] = []

    assert _with_host(
        _compare_handler(requests), lambda host: host.is_ancestor(_repository(), MERGE, MERGE)
    )
    assert requests == []


@pytest.mark.parametrize(
    ("ancestor", "descendant", "expected"),
    [
        (ROOT, MAINLINE, True),
        (SIDE, MERGE, True),
        (ROOT, MERGE, True),
        (MERGE, ROOT, False),
        (FORK, MERGE, False),
    ],
    ids=("ahead", "merge-parent", "through-merge", "behind", "diverged"),
)
def test_is_ancestor_reads_one_three_dot_compare_status(
    ancestor: str, descendant: str, expected: bool
) -> None:
    requests: list[httpx.Request] = []

    answer = _with_host(
        _compare_handler(requests),
        lambda host: host.is_ancestor(_repository(), ancestor, descendant),
    )

    assert answer is expected
    [request] = requests
    assert request.method == "GET"
    assert request.url.path == f"/repos/{REPO}/compare/{ancestor}...{descendant}"
    assert request.headers["Authorization"] == GIT_HEADER


@pytest.mark.parametrize(
    "payload",
    [{}, {"status": "unknown"}, {"status": None}, ["ahead"]],
    ids=("missing", "unknown", "null", "not-an-object"),
)
def test_is_ancestor_on_a_malformed_compare_is_unavailable_not_false(payload: Any) -> None:
    with pytest.raises(Unavailable):
        _with_host(
            lambda _request: httpx.Response(200, json=payload),
            lambda host: host.is_ancestor(_repository(), ROOT, MERGE),
        )


def test_is_ancestor_on_a_missing_commit_is_unavailable_not_false() -> None:
    requests: list[httpx.Request] = []

    with pytest.raises(Unavailable):
        _with_host(
            _compare_handler(requests),
            lambda host: host.is_ancestor(_repository(), "6" * 40, MERGE),
        )
    assert len(requests) == 1


# --- repository and credential -----------------------------------------------------


def test_a_stored_repository_resolves_by_path_and_refuses_a_changed_id() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        assert request.url.path == f"/repos/{REPO}"
        return httpx.Response(200, json={**_repo_payload(), "id": REPO_ID + 1})

    with pytest.raises(NotFound, match="repository_mismatch"):
        _with_host(handler, lambda host: resolve_stored(host, _repository()))

    resolved = _with_host(
        handler,
        lambda host: resolve_stored(host, repository_ref(_settings(), path=REPO, project_id=None)),
    )
    assert (resolved.project_id, resolved.path, resolved.default_branch) == (
        str(REPO_ID + 1),
        REPO,
        "main",
    )


def test_a_numeric_id_without_a_bound_path_is_not_found() -> None:
    with pytest.raises(NotFound, match="repository_not_bound"):
        _with_host(
            lambda _request: httpx.Response(500),
            lambda host: host.resolve_repository(str(REPO_ID)),
        )


def test_the_credential_renders_the_same_git_header_for_both_scopes() -> None:
    async def body(host: GitHubCodeHost) -> list[types.Credential]:
        return [await host.credential(_repository(), scope) for scope in CredentialScope]

    credentials = _with_host(lambda _request: httpx.Response(500), body)

    for credential in credentials:
        assert credential.origin == "https://github.com"
        assert f"Authorization: {GIT_HEADER}" == credential.git_header()
        assert "fixture-installation-token" not in repr(credential)


@pytest.fixture(scope="module")
def installation_key() -> str:
    return (
        rsa.generate_private_key(public_exponent=65537, key_size=2048)
        .private_bytes(
            serialization.Encoding.PEM,
            serialization.PrivateFormat.PKCS8,
            serialization.NoEncryption(),
        )
        .decode()
    )


def test_current_installation_credential_revalidates_a_cached_token(
    monkeypatch: pytest.MonkeyPatch, installation_key: str
) -> None:
    # App installation discovery and mint responses follow GitHub REST:
    # https://docs.github.com/en/rest/apps/apps#get-a-repository-installation-for-the-authenticated-app
    # https://docs.github.com/en/rest/apps/installations#create-an-installation-access-token
    installation = 5501
    discovery_status = 200
    calls: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        calls.append(request)
        if request.url.path == f"/repos/{REPO}/installation":
            return httpx.Response(discovery_status, json={"id": installation})
        if request.url.path == f"/app/installations/{installation}/access_tokens":
            return httpx.Response(
                201,
                json={
                    "token": f"fixture-installation-{installation}",
                    "expires_at": (datetime.now(UTC) + timedelta(hours=1)).isoformat(),
                },
            )
        return httpx.Response(404)

    class AppClient(httpx.Client):
        def __init__(self, *args: Any, **kwargs: Any) -> None:
            kwargs["transport"] = httpx.MockTransport(handler)
            super().__init__(*args, **kwargs)

    monkeypatch.setattr(httpx, "Client", AppClient)
    credentials = GitHubCredentials(
        GitHubAuth(
            app_id="51",
            private_key=installation_key,
            token="fixture-operator-token",
            api_url="https://api.github.com",
            timeout_s=1,
            ca_bundle="",
        )
    )

    async def run() -> None:
        nonlocal installation, discovery_status
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
            host: CodeHost = _code_host(client, credentials=credentials)
            first = await host.current_installation_credential(_repository())
            assert first.secret == "fixture-installation-5501"
            installation = 5502
            second = await host.current_installation_credential(_repository())
            assert second.secret == "fixture-installation-5502"
            assert second.scope is CredentialScope.PUSH
            discovery_status = 503
            with pytest.raises(Unavailable, match="installation_credential_unavailable"):
                await host.current_installation_credential(_repository())
            before = len(calls)
            with pytest.raises(NotFound):
                await host.current_installation_credential(
                    replace(_repository(), host="other.example.com")
                )
            assert len(calls) == before

    asyncio.run(run())
    assert [request.url.path for request in calls] == [
        f"/repos/{REPO}/installation",
        "/app/installations/5501/access_tokens",
        f"/repos/{REPO}/installation",
        "/app/installations/5502/access_tokens",
        f"/repos/{REPO}/installation",
    ]


def test_current_installation_credential_refuses_an_operator_token() -> None:
    credentials = GitHubCredentials(
        GitHubAuth(
            app_id="",
            private_key="",
            token="fixture-operator-token",
            api_url="https://api.github.com",
            timeout_s=1,
            ca_bundle="",
        )
    )
    calls: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        calls.append(request)
        return httpx.Response(500)

    with pytest.raises(Unauthorized, match="installation_credential_refused"):
        _with_host(
            handler,
            lambda host: host.current_installation_credential(_repository()),
            credentials=credentials,
        )
    assert calls == []


# --- CI ------------------------------------------------------------------------------


class _CiCredentials:
    app_configured = True

    def fresh_installation_token(
        self, repo_full_name: str, expected_installation_id: int | None = None
    ) -> tuple[int, str]:
        assert repo_full_name == REPO
        return 41, "fixture-ci-token"


def _ci_handler(
    runs: list[dict[str, Any]],
    statuses: list[dict[str, Any]] | None = None,
    *,
    rerun_status: int = 201,
    seen: list[httpx.Request] | None = None,
) -> Handler:
    def handler(request: httpx.Request) -> httpx.Response:
        if seen is not None:
            seen.append(request)
        path = request.url.path
        if path.endswith("/check-runs"):
            return httpx.Response(200, json={"total_count": len(runs), "check_runs": runs})
        if path.endswith("/status"):
            return httpx.Response(
                200,
                json={
                    "state": "success",
                    "statuses": statuses or [],
                    "total_count": len(statuses or []),
                },
            )
        if path.endswith("/annotations"):
            return httpx.Response(
                200, json=[{"path": "src/app.py", "start_line": 7, "message": "assert 1 == 2"}]
            )
        if path.endswith("/rerun-failed-jobs"):
            return httpx.Response(rerun_status)
        return httpx.Response(404)

    return handler


def _run(name: str, conclusion: str | None, **extra: Any) -> dict[str, Any]:
    run = {
        "id": extra.pop("id", 9001),
        "name": name,
        "status": "completed" if conclusion is not None else "in_progress",
        "conclusion": conclusion,
        "head_sha": REVISION_HEAD,
    }
    run.update(extra)
    return run


@pytest.fixture
def ci_credentials() -> _CiCredentials:
    return _CiCredentials()


def test_observe_ci_keys_check_runs_by_name_and_statuses_by_context(
    ci_credentials: _CiCredentials,
) -> None:
    runs = [_run("unit", "success"), _run("status:lint", "success", id=9002)]
    statuses = [{"context": "lint", "state": "failure", "target_url": "https://ci.example/1"}]

    rollup = _with_ci_host(
        ci_credentials,
        _ci_handler(runs, statuses),
        lambda host: host.observe_ci(_repository(), REVISION_HEAD),
    )

    assert {check.key: check.state for check in rollup.checks} == {
        "unit": CheckState.SUCCESS,
        "check:status:lint": CheckState.SUCCESS,
        "status:lint": CheckState.FAILURE,
    }
    assert rollup.state is RollupState.FAILURE


def test_observe_ci_drops_a_check_reported_for_another_head(ci_credentials: _CiCredentials) -> None:
    runs = [_run("unit", "failure", head_sha=PRIOR_HEAD), _run("lint", "success", id=9002)]

    rollup = _with_ci_host(
        ci_credentials,
        _ci_handler(runs),
        lambda host: host.observe_ci(_repository(), REVISION_HEAD),
    )

    assert [check.key for check in rollup.checks] == ["lint"]
    assert rollup.state is RollupState.SUCCESS


def test_a_refused_call_logs_github_diagnostics_but_raises_only_a_reason(
    caplog: pytest.LogCaptureFixture,
) -> None:
    # GitHub documents the JSON ``message`` and the X-GitHub-Request-Id header:
    # https://docs.github.com/en/rest/using-the-rest-api/troubleshooting-the-rest-api
    message = "Validation Failed " + "x" * 300

    def handler(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            500,
            json={"message": message},
            headers={"X-GitHub-Request-Id": "EXAMPLE:REQUEST:ID"},
        )

    caplog.set_level(logging.WARNING, logger="curie_api.forges.github.code_host")
    with pytest.raises(Unavailable, match="^github_error$") as caught:
        _with_host(
            handler, lambda host: host.read_pull_request(PullRequestRef(_repository(), "123"))
        )

    assert "EXAMPLE" not in str(caught.value)
    (record,) = [r for r in caplog.records if r.name == "curie_api.forges.github.code_host"]
    logged = record.getMessage()
    assert "status=500" in logged
    assert "request_id=EXAMPLE:REQUEST:ID" in logged
    assert f"message={message[:200]}" in logged
    assert message[:201] not in logged


def test_a_ci_read_mints_only_for_the_installation_stored_for_the_repository() -> None:
    expected: list[int | None] = []

    class Recording(_CiCredentials):
        def fresh_installation_token(
            self, repo_full_name: str, expected_installation_id: int | None = None
        ) -> tuple[int, str]:
            expected.append(expected_installation_id)
            return super().fresh_installation_token(repo_full_name, expected_installation_id)

    recording = Recording()

    async def run() -> None:
        handler = _ci_handler([_run("unit", "success")])
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
            stored = _code_host(client, credentials=recording, installations={REPO.upper(): 41})
            await stored.observe_ci(_repository(), REVISION_HEAD)
            unknown = _code_host(client, credentials=recording)
            await unknown.observe_ci(_repository(), REVISION_HEAD)

    asyncio.run(run())

    assert expected == [41, None]


# --- mergeability (#4263) -----------------------------------------------------------
# https://docs.github.com/en/rest/pulls/pulls#get-a-pull-request: ``mergeable`` is
# null until GitHub computes it, and ``mergeable_state`` "dirty" is a conflict.


@pytest.mark.parametrize(
    ("fields", "expected"),
    [
        ({"mergeable": False, "mergeable_state": "dirty"}, True),
        ({"mergeable": True, "mergeable_state": "clean"}, False),
        ({"mergeable": None, "mergeable_state": "unknown"}, None),
        ({"mergeable": False, "mergeable_state": "blocked"}, None),
        ({"mergeable": 0, "mergeable_state": "dirty"}, None),
        ({"mergeable": "true", "mergeable_state": 1}, None),
        ({}, None),
    ],
)
def test_read_pull_request_reports_a_conflict_only_for_a_dirty_unmergeable_head(
    fields: dict[str, Any], expected: bool | None
) -> None:
    pull = _with_host(
        lambda _request: httpx.Response(200, json=_pull(**fields)),
        lambda host: host.read_pull_request(PullRequestRef(_repository(), "123")),
    )

    assert pull.conflicted is expected


# A captured repository id accepts only that integer on both sides.
# https://docs.github.com/en/rest/pulls/pulls#get-a-pull-request


def _read_pull(payload: dict[str, Any]) -> types.PullRequest:
    return _with_host(
        lambda _request: httpx.Response(200, json=payload),
        lambda host: host.read_pull_request(PullRequestRef(_repository(), "123")),
    )


def _pull_with_defect(side: str, defect: str) -> dict[str, Any]:
    pull = _pull()
    if defect == "repo_none":
        pull[side] = {**pull[side], "repo": None}
        return pull
    repo = dict(pull[side]["repo"])
    if defect == "missing_key":
        del repo["id"]
    elif defect == "null":
        repo["id"] = None
    elif defect == "string":
        repo["id"] = str(REPO_ID)
    elif defect == "boolean":
        repo["id"] = True
    elif defect == "float":
        repo["id"] = 4401.0
    elif defect == "other_int":
        repo["id"] = OUTSIDER_REPO_ID
    else:
        raise AssertionError(defect)
    pull[side] = {**pull[side], "repo": repo}
    return pull


@pytest.mark.parametrize("side", ["head", "base"])
@pytest.mark.parametrize(
    "defect",
    ["missing_key", "null", "string", "boolean", "float", "other_int", "repo_none"],
)
def test_a_pull_request_without_the_captured_repository_id_is_refused(
    side: str, defect: str
) -> None:
    live = _read_pull(_pull())
    assert live.ref == PullRequestRef(_repository(), "123")
    with pytest.raises(Unavailable, match="pull_request_mismatch"):
        _read_pull(_pull_with_defect(side, defect))


def test_a_path_only_repository_reads_its_pull_request_by_path() -> None:
    """A row that predates its captured id has no id to compare (unchanged)."""

    repository = repository_ref(_settings(), path=REPO, project_id=None)
    payload = _pull()
    base_repo = dict(payload["base"]["repo"])
    del base_repo["id"]
    payload["base"] = {**payload["base"], "repo": base_repo}
    payload["head"] = {**payload["head"], "repo": None}
    pull = _with_host(
        lambda _request: httpx.Response(200, json=payload),
        lambda host: host.read_pull_request(PullRequestRef(repository, "123")),
    )

    assert pull.ref.repository.project_id.startswith("path:")


def _observe_with_pull(
    credentials: Any, handler: Handler, *, pull_request: bool = True
) -> tuple[factory_ci.CiView, list[httpx.Request]]:
    seen: list[httpx.Request] = []

    def record(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        return handler(request)

    async def body(host: GitHubCodeHost) -> factory_ci.CiView:
        repository = _repository()
        return await factory_ci.observe(
            host,
            repository,
            REVISION_HEAD,
            diagnostics=False,
            pull_request=PullRequestRef(repository, "123") if pull_request else None,
        )

    return _with_host(record, body, credentials=credentials), seen


def test_the_gate_observation_reads_a_dirty_pull_request_beside_its_checks(
    ci_credentials: _CiCredentials,
) -> None:
    checks = _ci_handler([_run("unit", "success")])

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == f"/repos/{REPO}/pulls/123":
            return httpx.Response(
                200, json=_pull(mergeable=False, mergeable_state="dirty", merged=False)
            )
        return checks(request)

    view, seen = _observe_with_pull(ci_credentials, handler)

    assert view.reason is None
    assert (view.conflicted, view.merged) == (True, False)
    assert [check.key for check in view.checks] == ["unit"]
    assert [r.url.path for r in seen].count(f"/repos/{REPO}/pulls/123") == 1


@pytest.mark.parametrize("failure", ["404", "500", "timeout", "malformed", "non_object"])
def test_an_unreadable_pull_request_leaves_mergeability_unknown_and_keeps_the_checks(
    failure: str,
    ci_credentials: _CiCredentials,
) -> None:
    checks = _ci_handler([_run("unit", "failure")])

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == f"/repos/{REPO}/pulls/123":
            if failure == "timeout":
                raise httpx.ReadTimeout("pull read timed out", request=request)
            if failure == "malformed":
                return httpx.Response(200, content=b"not json")
            if failure == "non_object":
                return httpx.Response(200, json=[])
            return httpx.Response(int(failure), json={"message": "fixture refusal"})
        return checks(request)

    view, _seen = _observe_with_pull(ci_credentials, handler)

    assert view.reason is None
    assert (view.conflicted, view.merged) == (None, None)
    assert [check.key for check in view.checks] == ["unit"]


def test_an_observation_without_a_pull_request_reads_no_pull(
    ci_credentials: _CiCredentials,
) -> None:
    view, seen = _observe_with_pull(
        ci_credentials, _ci_handler([_run("unit", "success")]), pull_request=False
    )

    assert (view.conflicted, view.merged) == (None, None)
    assert not any("/pulls/" in request.url.path for request in seen)


@pytest.mark.parametrize(
    ("status", "error", "reason"),
    [
        (403, Unauthorized, "github_forbidden_list_check_runs"),
        (404, NotFound, "github_not_found"),
        (429, Unavailable, "github_rate_limited"),
        (502, Unavailable, "github_error"),
    ],
)
def test_observe_ci_failures_carry_a_fixed_reason(
    status: int,
    error: type[Exception],
    reason: str,
    ci_credentials: _CiCredentials,
) -> None:
    with pytest.raises(error, match=f"^{reason}$"):
        _with_ci_host(
            ci_credentials,
            lambda _request: httpx.Response(status, text="BODYTEXT ghs_secret"),
            lambda host: host.observe_ci(_repository(), REVISION_HEAD),
        )


def test_a_status_read_403_is_attributed_to_the_combined_status_read(
    ci_credentials: _CiCredentials,
) -> None:
    """#5222: the head check runs read succeeded, so the refusal is the statuses read.

    https://docs.github.com/en/rest/commits/statuses#get-the-combined-status-for-a-ref
    documents a 403 for a read the App cannot make; the body is GitHub's own
    "Resource not accessible by integration" text.
    """

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/check-runs"):
            return httpx.Response(200, json={"total_count": 0, "check_runs": []})
        return httpx.Response(403, json={"message": "Resource not accessible by integration"})

    with pytest.raises(Unauthorized, match="^github_forbidden_get_combined_status$"):
        _with_ci_host(
            ci_credentials,
            handler,
            lambda host: host.observe_ci(_repository(), REVISION_HEAD),
        )


def test_a_check_runs_403_is_attributed_to_the_check_runs_read(
    ci_credentials: _CiCredentials,
) -> None:
    """https://docs.github.com/en/rest/checks/runs#list-check-runs-for-a-git-reference"""

    with pytest.raises(Unauthorized, match="^github_forbidden_list_check_runs$"):
        _with_ci_host(
            ci_credentials,
            lambda _request: httpx.Response(403, json={"message": "refused"}),
            lambda host: host.observe_ci(_repository(), REVISION_HEAD),
        )


def test_observe_ci_without_an_app_is_unauthorized() -> None:
    class _NoApp:
        app_configured = False

    with pytest.raises(Unauthorized, match="app_not_configured"):
        _with_host(
            lambda _request: httpx.Response(500),
            lambda host: host.observe_ci(_repository(), REVISION_HEAD),
            credentials=_NoApp(),
        )


def test_ci_diagnostics_carry_output_and_annotations_for_failing_checks(
    ci_credentials: _CiCredentials,
) -> None:
    runs = [
        _run("unit", "failure", output={"title": "Tests failed", "summary": "1 failed"}),
        _run("lint", "success", id=9002),
    ]

    report = _with_ci_host(
        ci_credentials,
        _ci_handler(runs),
        lambda host: host.ci_diagnostics(_repository(), REVISION_HEAD, base_ref=None),
    )
    diagnostics = report.diagnostics

    # One read answers both the checks and what the failing ones said.
    assert report.rollup.state is RollupState.FAILURE
    assert [diagnostic.check_key for diagnostic in diagnostics] == ["unit"]
    assert "Tests failed" in diagnostics[0].excerpt
    assert "src/app.py:7: assert 1 == 2" in diagnostics[0].excerpt


def test_rerun_failed_reruns_each_failing_actions_workflow_once(
    ci_credentials: _CiCredentials,
) -> None:
    actions = {"slug": "github-actions"}
    run_url = f"https://github.com/{REPO}/actions/runs/77/job/9001"
    runs = [
        _run("unit", "failure", app=actions, details_url=run_url),
        _run("unit-2", "failure", id=9002, app=actions, details_url=run_url),
        _run("external", "failure", id=9003, app={"slug": "other-ci"}),
    ]
    seen: list[httpx.Request] = []

    async def rerun(host: GitHubCodeHost) -> types.RerunRecord:
        rollup = await host.observe_ci(_repository(), REVISION_HEAD)
        jobs = types.failed_native_jobs(rollup.checks)
        assert [job.check_id for job in jobs] == ["9001", "9002"]
        return await host.rerun_failed(_repository(), jobs)

    record = _with_ci_host(ci_credentials, _ci_handler(runs, seen=seen), rerun)

    assert record.attempts == (types.RerunAttempt("77", types.RerunOutcome.ACCEPTED),)
    assert [job.unit for job in record.jobs] == ["77", "77"]
    posts = [request for request in seen if request.method == "POST"]
    assert [request.url.path for request in posts] == [
        f"/repos/{REPO}/actions/runs/77/rerun-failed-jobs"
    ]
    # The rerun carries an App installation token, as the CI read does.
    assert posts[0].headers["Authorization"] == "Bearer fixture-ci-token"


def test_a_refused_rerun_records_its_reason(ci_credentials: _CiCredentials) -> None:
    job = types.RerunJob("9001", "unit", f"https://github.com/{REPO}/actions/runs/77/job/9001")

    record = _with_ci_host(
        ci_credentials,
        _ci_handler([], rerun_status=403),
        lambda host: host.rerun_failed(_repository(), [job]),
    )

    assert record.attempts == (
        types.RerunAttempt("77", types.RerunOutcome.REFUSED, "github_forbidden"),
    )


def test_a_rerun_asks_for_its_workflow_run_when_the_url_does_not_name_it(
    ci_credentials: _CiCredentials,
) -> None:
    seen: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        if request.url.path == f"/repos/{REPO}/actions/jobs/9001":
            return httpx.Response(200, json={"run_id": 88})
        return httpx.Response(201)

    job = types.RerunJob("9001", "unit", f"https://github.com/{REPO}/runs/9001")
    record = _with_ci_host(
        ci_credentials, handler, lambda host: host.rerun_failed(_repository(), [job])
    )

    assert [job.unit for job in record.jobs] == ["88"]
    assert [(request.method, request.url.path) for request in seen] == [
        ("GET", f"/repos/{REPO}/actions/jobs/9001"),
        ("POST", f"/repos/{REPO}/actions/runs/88/rerun-failed-jobs"),
    ]


def test_a_lost_rerun_answer_is_unconfirmed_and_ends_the_pass(
    ci_credentials: _CiCredentials,
) -> None:
    posts: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        posts.append(request.url.path)
        raise httpx.ReadTimeout("answer lost", request=request)

    jobs = [
        types.RerunJob("1", "a", f"https://github.com/{REPO}/actions/runs/11/job/1"),
        types.RerunJob("2", "b", f"https://github.com/{REPO}/actions/runs/12/job/2"),
    ]
    record = _with_ci_host(
        ci_credentials, handler, lambda host: host.rerun_failed(_repository(), jobs)
    )

    assert record.attempts == (types.RerunAttempt("11", types.RerunOutcome.UNCONFIRMED, "timeout"),)
    assert posts == [f"/repos/{REPO}/actions/runs/11/rerun-failed-jobs"]


# --- review feedback and write access ---------------------------------------------


WRITER = Actor(id="6601", login="octo-writer")


def _feedback_handler(*, permission: str = "write", user_id: int = 6601) -> Handler:
    user = {"id": 6601, "login": "octo-writer", "type": "User"}
    bot = {"id": 7701, "login": "curie[bot]", "type": "Bot"}

    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path == f"/repos/{REPO}/pulls/123":
            return httpx.Response(200, json=_pull())
        if path.endswith("/issues/123/comments"):
            return httpx.Response(
                200,
                json=[
                    {
                        "id": 11,
                        "user": user,
                        "body": "please fix",
                        "created_at": "2026-10-01T00:00:01Z",
                    },
                    {"id": 12, "user": bot, "body": "status", "created_at": "2026-10-01T00:00:02Z"},
                ],
            )
        if path.endswith("/pulls/123/comments"):
            return httpx.Response(
                200,
                json=[
                    {
                        "id": 21,
                        "user": user,
                        "body": "nit",
                        "created_at": "2026-10-01T00:00:03Z",
                        "commit_id": REVISION_HEAD,
                    }
                ],
            )
        if path.endswith("/pulls/123/reviews"):
            return httpx.Response(200, json=[])
        if path.endswith("/issues/comments/11"):
            return httpx.Response(
                200,
                json={
                    "id": 11,
                    "user": user,
                    "body": "please fix",
                    "issue_url": f"https://api.github.com/repos/{REPO}/issues/123",
                },
            )
        if path.endswith("/permission"):
            return httpx.Response(
                200,
                json={"permission": permission, "user": {"id": user_id, "login": "octo-writer"}},
            )
        return httpx.Response(404)

    return handler


def test_review_feedback_lists_humans_since_the_cursor() -> None:
    pull_request = PullRequestRef(_repository(), "123")

    page = _with_host(
        _feedback_handler(), lambda host: host.list_review_feedback(pull_request, None)
    )

    assert [(item.id, item.kind) for item in page.items] == [
        ("11", FeedbackKind.COMMENT),
        ("21", FeedbackKind.REVIEW_COMMENT),
    ]
    later = _with_host(
        _feedback_handler(), lambda host: host.list_review_feedback(pull_request, page.cursor)
    )
    assert later.items == ()


def test_review_feedback_is_verified_against_the_current_comment() -> None:
    pull_request = PullRequestRef(_repository(), "123")

    async def body(host: GitHubCodeHost) -> tuple[bool, bool]:
        page = await host.list_review_feedback(pull_request, None)
        comment = page.items[0]
        edited = type(comment)(**{**comment.__dict__, "body": "something else"})
        return await host.verify_feedback(comment), await host.verify_feedback(edited)

    assert _with_host(_feedback_handler(), body) == (True, False)


@pytest.mark.parametrize(
    ("permission", "user_id", "expected"),
    [("write", 6601, True), ("admin", 6601, True), ("read", 6601, False), ("write", 9, False)],
)
def test_write_access_is_read_for_the_immutable_account(
    permission: str, user_id: int, expected: bool
) -> None:
    allowed = _with_host(
        _feedback_handler(permission=permission, user_id=user_id),
        lambda host: host.user_can_write(_repository(), WRITER),
    )

    assert allowed is expected


def _required_handler(
    rules_status: int,
    rules_body: Any,
    branch_status: int = 200,
    branch_body: Any | None = None,
) -> Handler:
    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path.endswith("/rules/branches/main"):
            return httpx.Response(rules_status, json=rules_body)
        if path.endswith("/branches/main"):
            payload = {"name": "main"} if branch_body is None else branch_body
            return httpx.Response(branch_status, json=payload)
        return httpx.Response(404, json={"message": "missing"})

    return handler


def test_required_checks_unions_ruleset_and_protection_contexts() -> None:
    rules = [
        {"type": "pull_request", "parameters": {}},
        {
            "type": "required_status_checks",
            "parameters": {
                "required_status_checks": [
                    {"context": "unit"},
                    {"context": "label-gate"},
                ]
            },
        },
    ]
    branch = {
        "name": "main",
        "protection": {"required_status_checks": {"contexts": ["label-gate", "lint"]}},
    }

    async def body(host: GitHubCodeHost) -> frozenset[str]:
        return await host.required_checks(_repository(), "main")

    assert _with_host(_required_handler(200, rules, branch_body=branch), body) == frozenset(
        {"unit", "label-gate", "lint"}
    )


def test_required_checks_rules_not_found_keeps_protection_only() -> None:
    branch = {"name": "main", "protection": {"required_status_checks": {"contexts": ["lint"]}}}

    async def body(host: GitHubCodeHost) -> frozenset[str]:
        return await host.required_checks(_repository(), "main")

    found = _with_host(_required_handler(404, {"message": "Not Found"}, branch_body=branch), body)
    assert found == frozenset({"lint"})


def test_required_checks_empty_rules_and_missing_protection_add_no_names() -> None:
    async def body(host: GitHubCodeHost) -> frozenset[str]:
        return await host.required_checks(_repository(), "main")

    assert _with_host(_required_handler(200, [], branch_body={"name": "main"}), body) == frozenset()


def test_required_checks_branch_not_found_is_unreadable() -> None:
    async def body(host: GitHubCodeHost) -> frozenset[str]:
        return await host.required_checks(_repository(), "main")

    with pytest.raises(NotFound) as refused:
        _with_host(
            _required_handler(200, [], branch_status=404, branch_body={"message": "Not Found"}),
            body,
        )
    assert str(refused.value) == "github_not_found"


def test_required_checks_rules_forbidden_names_the_rules_read_and_returns_no_names() -> None:
    """#5222: a refused rules read is never an empty required-check set.

    https://docs.github.com/en/rest/branches/rules#get-rules-for-a-branch
    """

    branch = {"name": "main", "protection": {"required_status_checks": {"contexts": ["lint"]}}}

    async def body(host: GitHubCodeHost) -> frozenset[str]:
        return await host.required_checks(_repository(), "main")

    with pytest.raises(Unauthorized) as refused:
        _with_host(
            _required_handler(
                403,
                {"message": "Resource not accessible by integration"},
                branch_body=branch,
            ),
            body,
        )
    assert str(refused.value) == "github_forbidden_get_branch_rules"
    assert refused.value.provider_message == "Resource not accessible by integration"


def _visibility_handler(
    rules_status: int,
    rules_body: Any,
    *,
    private: bool | str | None = False,
    repo_status: int = 200,
    branch_status: int = 200,
    branch_body: Any | None = None,
    rules_headers: dict[str, str] | None = None,
) -> Handler:
    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path.endswith("/rules/branches/main"):
            return httpx.Response(rules_status, json=rules_body, headers=rules_headers)
        if path.endswith("/branches/main"):
            payload = {"name": "main"} if branch_body is None else branch_body
            return httpx.Response(branch_status, json=payload)
        if path == f"/repos/{REPO}":
            if repo_status != 200:
                return httpx.Response(repo_status, json={"message": "unavailable"})
            body: dict[str, Any] = {"id": REPO_ID, "full_name": REPO}
            if private is not None:
                body["private"] = private
            return httpx.Response(200, json=body)
        return httpx.Response(404, json={"message": "missing"})

    return handler


def test_plan_gated_rules_on_a_private_repo_keep_protection_contexts() -> None:
    """A private plan-upgrade 403 contributes no ruleset names.

    https://docs.github.com/en/rest/repos/rules#get-rules-for-a-branch
    https://docs.github.com/en/repositories/configuring-branches-and-merges-in-your-repository/managing-rulesets/available-rules-for-rulesets
    https://docs.github.com/en/rest/repos/repos#get-a-repository
    """

    branch = {"name": "main", "protection": {"required_status_checks": {"contexts": ["lint"]}}}

    async def body(host: GitHubCodeHost) -> frozenset[str]:
        return await host.required_checks(_repository(), "main")

    found = _with_host(
        _visibility_handler(
            403,
            {"message": PLAN_GATED_BRANCH_RULES_MESSAGE},
            private=True,
            branch_body=branch,
        ),
        body,
    )
    assert found == frozenset({"lint"})


def test_plan_gated_rules_message_with_a_trailing_period_is_the_same_refusal() -> None:
    async def body(host: GitHubCodeHost) -> frozenset[str]:
        return await host.required_checks(_repository(), "main")

    found = _with_host(
        _visibility_handler(
            403,
            {"message": PLAN_GATED_BRANCH_RULES_MESSAGE + "."},
            private=True,
            branch_body={"name": "main"},
        ),
        body,
    )
    assert found == frozenset()


def test_plan_gated_rules_message_on_a_public_repo_stays_refused() -> None:
    async def body(host: GitHubCodeHost) -> frozenset[str]:
        return await host.required_checks(_repository(), "main")

    with pytest.raises(Unauthorized) as refused:
        _with_host(
            _visibility_handler(
                403,
                {"message": PLAN_GATED_BRANCH_RULES_MESSAGE},
                private=False,
                branch_body={
                    "name": "main",
                    "protection": {"required_status_checks": {"contexts": ["lint"]}},
                },
            ),
            body,
        )
    assert str(refused.value) == "github_forbidden_get_branch_rules"
    assert refused.value.provider_message == PLAN_GATED_BRANCH_RULES_MESSAGE


def test_another_rules_403_on_a_private_repo_stays_refused() -> None:
    async def body(host: GitHubCodeHost) -> frozenset[str]:
        return await host.required_checks(_repository(), "main")

    with pytest.raises(Unauthorized) as refused:
        _with_host(
            _visibility_handler(
                403,
                {"message": "Resource not accessible by integration"},
                private=True,
            ),
            body,
        )
    assert str(refused.value) == "github_forbidden_get_branch_rules"
    assert refused.value.provider_message == "Resource not accessible by integration"


def test_plan_gated_rules_with_unreadable_visibility_stay_refused() -> None:
    async def body(host: GitHubCodeHost) -> frozenset[str]:
        return await host.required_checks(_repository(), "main")

    for repo_status, private in ((500, True), (200, "true"), (200, None)):
        with pytest.raises(Unauthorized) as refused:
            _with_host(
                _visibility_handler(
                    403,
                    {"message": PLAN_GATED_BRANCH_RULES_MESSAGE},
                    private=private,
                    repo_status=repo_status,
                ),
                body,
            )
        assert str(refused.value) == "github_forbidden_get_branch_rules"
        assert refused.value.provider_message == PLAN_GATED_BRANCH_RULES_MESSAGE


def test_rate_limited_branch_rules_403_never_takes_the_plan_gated_fallback() -> None:
    """An exhausted budget stays a transient rate limit, even with the plan message.

    https://docs.github.com/en/rest/using-the-rest-api/rate-limits-for-the-rest-api#exceeding-the-rate-limit
    A private repository and the plan-upgrade text do not turn this 403 into an
    empty rules list. The wait keeps retrying and ends ``ci_timeout``.
    """

    async def body(host: GitHubCodeHost) -> frozenset[str]:
        return await host.required_checks(_repository(), "main")

    with pytest.raises(Unavailable) as refused:
        _with_host(
            _visibility_handler(
                403,
                {"message": PLAN_GATED_BRANCH_RULES_MESSAGE},
                private=True,
                rules_headers={"x-ratelimit-remaining": "0"},
                branch_body={
                    "name": "main",
                    "protection": {"required_status_checks": {"contexts": ["lint"]}},
                },
            ),
            body,
        )
    assert str(refused.value) == "github_rate_limited"


def test_a_near_miss_of_the_plan_message_stays_refused() -> None:
    async def body(host: GitHubCodeHost) -> frozenset[str]:
        return await host.required_checks(_repository(), "main")

    with pytest.raises(Unauthorized) as refused:
        _with_host(
            _visibility_handler(
                403,
                {"message": PLAN_GATED_BRANCH_RULES_MESSAGE + " today"},
                private=True,
            ),
            body,
        )
    assert str(refused.value) == "github_forbidden_get_branch_rules"


def test_plan_gated_private_rules_still_refuse_a_later_branch_403() -> None:
    async def body(host: GitHubCodeHost) -> frozenset[str]:
        return await host.required_checks(_repository(), "main")

    with pytest.raises(Unauthorized) as refused:
        _with_host(
            _visibility_handler(
                403,
                {"message": PLAN_GATED_BRANCH_RULES_MESSAGE},
                private=True,
                branch_status=403,
                branch_body={"message": "Resource not accessible by integration"},
            ),
            body,
        )
    assert str(refused.value) == "github_forbidden_get_branch"
    assert refused.value.provider_message == "Resource not accessible by integration"


@pytest.mark.parametrize(
    ("status", "error", "reason"),
    [
        (401, Unauthorized, "github_unauthorized"),
        (500, Unavailable, "github_error"),
        (404, None, "empty"),
    ],
)
def test_rules_401_404_and_5xx_are_unchanged(
    status: int, error: type[Exception] | None, reason: str
) -> None:
    """404 still contributes no names. 401 and 5xx stay unreadable."""

    branch = {"name": "main", "protection": {"required_status_checks": {"contexts": ["lint"]}}}

    async def body(host: GitHubCodeHost) -> frozenset[str]:
        return await host.required_checks(_repository(), "main")

    handler = _required_handler(status, {"message": "unchanged"}, branch_body=branch)
    if error is None:
        assert _with_host(handler, body) == frozenset({"lint"})
        return
    with pytest.raises(error) as refused:
        _with_host(handler, body)
    assert str(refused.value) == reason


def test_required_checks_branch_forbidden_names_the_branch_read() -> None:
    """https://docs.github.com/en/rest/branches/branches#get-a-branch"""

    rules = [
        {
            "type": "required_status_checks",
            "parameters": {"required_status_checks": [{"context": "unit"}]},
        }
    ]

    async def body(host: GitHubCodeHost) -> frozenset[str]:
        return await host.required_checks(_repository(), "main")

    with pytest.raises(Unauthorized) as refused:
        _with_host(
            _required_handler(200, rules, branch_status=403, branch_body={"message": "refused"}),
            body,
        )
    assert str(refused.value) == "github_forbidden_get_branch"


def test_a_refused_required_check_read_logs_only_fixed_refusal_fields(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """#5222: the status comment and CI logs stay free of response bodies and paths."""

    async def body(host: GitHubCodeHost) -> frozenset[str]:
        return await host.required_checks(_repository(), "main")

    with caplog.at_level(logging.WARNING, logger="curie_api.forges.github.code_host"):
        with pytest.raises(Unauthorized):
            _with_host(
                _required_handler(403, {"message": f"forbidden {REPO} internal/path"}),
                body,
            )

    logged = "\n".join(record.getMessage() for record in caplog.records)
    assert "status=403" in logged
    assert "get_branch_rules" in logged
    assert REPO not in logged
    assert "internal/path" not in logged
