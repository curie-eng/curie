"""refresh_text replaces only the pull request text parts the code host last confirmed."""

from __future__ import annotations

import hashlib
from dataclasses import dataclass, field

import pytest
from curie_api.forges.types import (
    PullRequest,
    PullRequestRef,
    PullRequestState,
    RepositoryRef,
)
from curie_api.publication_pulls import PullRequestContract, refresh_text

REPO = RepositoryRef("github", "github.com", "101", "acme-corp/acme-bot")
REF = PullRequestRef(REPO, "123")
BRANCH = "curie/thread-lineage-example"
BASE = "main"
HEAD = "b" * 40
URL = f"https://github.com/{REPO.path}/pull/123"

pytestmark = pytest.mark.anyio


@pytest.fixture
def anyio_backend() -> str:
    return "asyncio"


def _sha(text: str) -> str:
    return hashlib.sha256(text.encode()).hexdigest()


@dataclass
class _CodeHost:
    title: str = "Old title"
    body: str = "Old body"
    state: PullRequestState = PullRequestState.OPEN
    head_ref: str = BRANCH
    base_ref: str = BASE
    head_sha: str = HEAD
    response_title: str | None = None
    response_body: str | None = None
    reads: int = 0
    updates: list[dict[str, str | None]] = field(default_factory=list)

    async def read_pull_request(self, pull_request: PullRequestRef) -> PullRequest:
        assert pull_request == REF
        self.reads += 1
        return self._pull()

    async def update_pull_request(
        self, pull_request: PullRequestRef, *, title: str | None, body: str | None
    ) -> PullRequest:
        assert pull_request == REF
        self.updates.append({"title": title, "body": body})
        if title is not None:
            self.title = title
        if body is not None:
            self.body = body
        return self._pull(
            title=self.response_title if self.response_title is not None else self.title,
            body=self.response_body if self.response_body is not None else self.body,
        )

    def _pull(self, *, title: str | None = None, body: str | None = None) -> PullRequest:
        return PullRequest(
            ref=REF,
            head_sha=self.head_sha,
            head_ref=self.head_ref,
            base_ref=self.base_ref,
            state=self.state,
            url=URL,
            title=self.title if title is None else title,
            body=self.body if body is None else body,
        )


def _contract(*, title: str = "New title", body: str = "New body") -> PullRequestContract:
    return PullRequestContract(branch=BRANCH, base=BASE, title=title, body=body, draft=False)


async def test_refresh_text_replaces_both_parts_when_both_match_the_remembered_digests() -> None:
    host = _CodeHost(title="Old title", body="Old body")

    result = await refresh_text(
        host,
        REF,
        _contract(),
        expected_head_sha=HEAD,
        published_title_sha256=_sha("Old title"),
        published_body_sha256=_sha("Old body"),
    )

    assert host.updates == [{"title": "New title", "body": "New body"}]
    assert (result.pull.title, result.pull.body) == ("New title", "New body")
    assert result.published_title_sha256 == _sha("New title")
    assert result.published_body_sha256 == _sha("New body")


async def test_refresh_text_leaves_a_person_edited_title_and_replaces_the_unedited_body() -> None:
    host = _CodeHost(title="Person title", body="Old body")

    result = await refresh_text(
        host,
        REF,
        _contract(),
        expected_head_sha=HEAD,
        published_title_sha256=_sha("Old title"),
        published_body_sha256=_sha("Old body"),
    )

    assert host.updates == [{"title": None, "body": "New body"}]
    assert (result.pull.title, result.pull.body) == ("Person title", "New body")
    assert result.published_title_sha256 == _sha("Old title")
    assert result.published_body_sha256 == _sha("New body")


async def test_refresh_text_leaves_a_person_edited_body_and_replaces_the_unedited_title() -> None:
    host = _CodeHost(title="Old title", body="Person body")

    result = await refresh_text(
        host,
        REF,
        _contract(),
        expected_head_sha=HEAD,
        published_title_sha256=_sha("Old title"),
        published_body_sha256=_sha("Old body"),
    )

    assert host.updates == [{"title": "New title", "body": None}]
    assert (result.pull.title, result.pull.body) == ("New title", "Person body")
    assert result.published_title_sha256 == _sha("New title")
    assert result.published_body_sha256 == _sha("Old body")


async def test_refresh_text_leaves_everything_when_nothing_is_remembered() -> None:
    host = _CodeHost(title="Old title", body="Old body")

    result = await refresh_text(
        host,
        REF,
        _contract(),
        expected_head_sha=HEAD,
        published_title_sha256=None,
        published_body_sha256=None,
    )

    assert host.updates == []
    assert (result.pull.title, result.pull.body) == ("Old title", "Old body")
    assert result.published_title_sha256 is None
    assert result.published_body_sha256 is None


@pytest.mark.parametrize(
    ("remembered_title", "remembered_body"),
    [(None, None), (_sha("Old title"), _sha("Old body"))],
)
async def test_refresh_text_does_nothing_when_both_parts_are_already_new(
    remembered_title: str | None, remembered_body: str | None
) -> None:
    host = _CodeHost(title="New title", body="New body")

    result = await refresh_text(
        host,
        REF,
        _contract(),
        expected_head_sha=HEAD,
        published_title_sha256=remembered_title,
        published_body_sha256=remembered_body,
    )

    assert host.updates == []
    assert (result.pull.title, result.pull.body) == ("New title", "New body")
    assert result.published_title_sha256 == remembered_title
    assert result.published_body_sha256 == remembered_body


async def test_refresh_text_does_not_claim_an_already_matching_title_it_did_not_send() -> None:
    host = _CodeHost(title="New title", body="Old body")

    result = await refresh_text(
        host,
        REF,
        _contract(),
        expected_head_sha=HEAD,
        published_title_sha256=_sha("Old title"),
        published_body_sha256=_sha("Old body"),
    )

    assert host.updates == [{"title": None, "body": "New body"}]
    assert result.published_title_sha256 == _sha("Old title")
    assert result.published_body_sha256 == _sha("New body")

    later = await refresh_text(
        host,
        REF,
        _contract(title="Third title", body="Third body"),
        expected_head_sha=HEAD,
        published_title_sha256=result.published_title_sha256,
        published_body_sha256=result.published_body_sha256,
    )

    assert host.updates[-1] == {"title": None, "body": "Third body"}
    assert (later.pull.title, later.pull.body) == ("New title", "Third body")


@pytest.mark.parametrize(
    "change",
    [
        {"state": PullRequestState.MERGED},
        {"state": PullRequestState.CLOSED},
        {"head_ref": "curie/another-branch"},
        {"base_ref": "release"},
        {"head_sha": "c" * 40},
    ],
)
async def test_refresh_text_does_nothing_unless_open_on_the_expected_branch_base_and_head(
    change: dict[str, object],
) -> None:
    host = _CodeHost(title="Old title", body="Old body", **change)  # type: ignore[arg-type]

    result = await refresh_text(
        host,
        REF,
        _contract(),
        expected_head_sha=HEAD,
        published_title_sha256=_sha("Old title"),
        published_body_sha256=_sha("Old body"),
    )

    assert host.updates == []
    assert (result.pull.title, result.pull.body) == ("Old title", "Old body")
    assert result.published_title_sha256 == _sha("Old title")
    assert result.published_body_sha256 == _sha("Old body")


async def test_refresh_text_keeps_the_previous_digest_for_an_unconfirmed_field() -> None:
    host = _CodeHost(
        title="Old title",
        body="Old body",
        response_title="Old title",
        response_body="New body",
    )

    result = await refresh_text(
        host,
        REF,
        _contract(),
        expected_head_sha=HEAD,
        published_title_sha256=_sha("Old title"),
        published_body_sha256=_sha("Old body"),
    )

    assert host.reads == 1, "confirmation uses the update response, never a second read"
    assert host.updates == [{"title": "New title", "body": "New body"}]
    assert (result.pull.title, result.pull.body) == ("Old title", "New body")
    assert result.published_title_sha256 == _sha("Old title")
    assert result.published_body_sha256 == _sha("New body")
