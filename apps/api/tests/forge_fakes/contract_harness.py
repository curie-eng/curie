"""The harness the forge contract suite drives every adapter pair through.

The suite under ``apps/api/tests/forges/contract`` calls only port methods and
this harness. Each adapter pair supplies one harness: today the in-memory pair
in two declarations, the GitHub tracker and code host over the fake in
``forge_fakes/github.py``, and the Jira Cloud and Linear trackers over the
fakes in ``forge_fakes/jira.py`` and ``forge_fakes/linear.py``, each paired
with that GitHub code host. Each joins the registry in
``apps/api/tests/forges/contract/conftest.py`` without editing any vector.
"""

from __future__ import annotations

import base64
import hashlib
from collections.abc import Mapping, Sequence
from datetime import datetime
from typing import Any, Protocol

import httpx
import pytest
from curie_api.config import Settings
from curie_api.forges import types
from curie_api.forges.capabilities import (
    CODE_HOST_OPERATIONS,
    TRACKER_OPERATIONS,
    Operation,
    Support,
)
from curie_api.forges.github import code_host as github_code_host
from curie_api.forges.github.code_host import GitHubCodeHost
from curie_api.forges.github.comments import GitHubMarkedComments, static_token
from curie_api.forges.github.tracker import GitHubTracker
from curie_api.forges.linear.comments import LinearMarkedComments
from curie_api.forges.memory import (
    InMemoryCodeHost,
    InMemoryMarkedComments,
    InMemoryTracker,
    PageFaults,
    WriteLedger,
    all_supported,
)
from curie_api.forges.ports import CodeHost, Tracker
from curie_api.forges.types import (
    Actor,
    CheckState,
    EvidenceFile,
    FeedbackKind,
    PullRequest,
    PullRequestRef,
    PullRequestState,
    ReplyTarget,
    RepositoryRef,
    StoredEvidence,
    TrackerIssueRef,
)

from forge_fakes import jira as jira_fake
from forge_fakes import linear as linear_fake
from forge_fakes.github import (
    CONTRACT_APP_ID,
    CONTRACT_BOT,
    REPO,
    REPO_ID,
    GitHubRepositoryFake,
)


class AdapterHarness(Protocol):
    """Seeds and observes one tracker and code host pair from outside the ports."""

    name: str
    tracker: Tracker
    code_host: CodeHost
    label: str
    repository: RepositoryRef
    base_branch: str
    writer: Actor
    outsider: Actor
    feedback_kinds: frozenset[FeedbackKind]
    """The feedback kinds the code host can return; vectors that need another
    kind skip on this pair."""

    def check_key(self, name: str) -> str:
        """The key the adapter reports for a check reported under ``name``."""

    def seed_issue(self, title: str, body: str) -> TrackerIssueRef: ...

    def issue_link_suffix(self, issue: TrackerIssueRef) -> str:
        """How the tracker's web link to ``issue`` ends (``Tracker.issue_url``)."""

    def apply_label(self, issue: TrackerIssueRef, actor: Actor) -> None:
        """``actor`` applies the factory label."""

    def remove_label(self, issue: TrackerIssueRef, actor: Actor) -> None:
        """``actor`` removes the factory label."""

    def set_write_access(self, actor: Actor, allowed: bool) -> None:
        """Grant or revoke the authority the pairing checks: repository write
        access, and on a tracker-only pairing the binding's allowlists too."""

    def feedback_allowlist(self) -> frozenset[str]:
        """The binding's code-host account allowlist for review feedback."""

    def push_head(self, branch: str) -> str:
        """Push a new commit to ``branch``; returns its sha."""

    def report_checks(self, sha: str, checks: Mapping[str, CheckState]) -> None: ...

    def add_review_feedback(
        self, pull_request: PullRequestRef, author: Actor, body: str, kind: FeedbackKind
    ) -> None: ...

    def review_thread(self, pull_request: PullRequestRef) -> str:
        """The id of a review thread a person opened on ``pull_request``."""

    def close_pull_request(self, pull_request: PullRequestRef, *, merged: bool) -> None:
        """Someone closes ``pull_request``, merging it when ``merged``."""

    def add_foreign_comment(
        self, target: ReplyTarget, author: Actor, marker: str, body: str
    ) -> None:
        """``author`` posts ``body`` carrying ``marker`` embedded exactly as the
        adapter embeds it, so only identity can tell it from our own."""

    def comment_bodies(self, target: ReplyTarget) -> list[tuple[Actor, str]]:
        """Comments posted on ``target``; on a thread, the replies in it."""

    def add_comment(self, issue: TrackerIssueRef, actor: Actor, body: str) -> str:
        """``actor`` posts a plain comment ``body`` (no mention, no marker) on
        ``issue`` from outside the port; returns the tracker's comment id as
        the intake hands it to the answer core (on GitLab the bare note id)."""

    def fail_next_page(self, *, after: int = 0) -> None:
        """The listing page read after ``after`` more successful reads fails once.

        Listings page at two items, so three seeded items span two pages."""

    def write_count(self) -> int:
        """Forge writes made through port calls so far."""

    def push_head_with_tree(self, branch: str, tree: str) -> str | None:
        """Push a commit to ``branch`` whose tree id is ``tree``; returns its sha,
        or None on a host whose commit read reports no tree."""

    def evidence_ref(self, key: str) -> str | None:
        """The commit the UI evidence ref named by ``key`` points to, read from
        outside the port, or None when no such ref exists."""

    def evidence_raw(self, url: str) -> bytes | None:
        """The bytes an image URL `CodeHost.store_evidence` returned serves, or
        None when it serves nothing."""


async def open_pull(harness: AdapterHarness, branch: str) -> PullRequest:
    """Push ``branch`` and open a pull request from it through the port."""

    harness.push_head(branch)
    return await harness.code_host.open_pull_request(
        harness.repository,
        head_ref=branch,
        base_ref=harness.base_branch,
        title="Factory change",
        body="Change body",
    )


WRITER = Actor(id="6601", login="octo-writer")
OUTSIDER = Actor(id="6602", login="drive-by")
LABEL = "factory"
ALL_FEEDBACK_KINDS = frozenset(FeedbackKind)


class InMemoryHarness:
    """The in-memory pair. ``minimal`` declares the optional operations no-op or
    unsupported and pairs a tracker-only kind, the shape a Jira and Bitbucket
    binding has, so the suite proves the no-op and fallback paths too."""

    base_branch = "main"
    writer = WRITER
    outsider = OUTSIDER
    label = LABEL
    feedback_kinds = ALL_FEEDBACK_KINDS

    def __init__(self, *, minimal: bool) -> None:
        self.name = "memory-minimal" if minimal else "memory"
        self._ledger = WriteLedger()
        self._faults = PageFaults()
        tracker_caps: dict[Operation, Support] = all_supported(TRACKER_OPERATIONS)
        code_caps: dict[Operation, Support] = all_supported(CODE_HOST_OPERATIONS)
        # Code host account ids map to logins only on GitHub (#5414, ADR 0198).
        # The member arrives with production; until then the in-memory host has
        # nothing to refuse and the existing contract stays on today's operations.
        account_login = getattr(Operation, "ACCOUNT_LOGIN", None)
        if account_login is not None:
            code_caps[account_login] = Support.UNSUPPORTED
        if minimal:
            tracker_caps[Operation.LINK_PULL_REQUEST] = Support.NOOP
            tracker_caps[Operation.DEPENDENCIES] = Support.NOOP
            tracker_caps[Operation.GROUP_MEMBERSHIP] = Support.UNSUPPORTED
            code_caps[Operation.RERUN_FAILED] = Support.NOOP
            code_caps[Operation.CURRENT_INSTALLATION_CREDENTIAL] = Support.UNSUPPORTED
            code_caps[Operation.CI_DIAGNOSTICS] = Support.UNSUPPORTED
            code_caps[Operation.USER_CAN_WRITE] = Support.UNSUPPORTED
            code_caps[Operation.REQUIRED_CHECKS] = Support.UNSUPPORTED
            code_caps[Operation.STORE_EVIDENCE] = Support.UNSUPPORTED
            code_caps[Operation.DELETE_EVIDENCE] = Support.UNSUPPORTED
        self._tracker = InMemoryTracker(
            kind=types.MEMORY_TRACKER_ONLY if minimal else types.MEMORY,
            label=LABEL,
            capabilities=tracker_caps,
            ledger=self._ledger,
            faults=self._faults,
        )
        self._code_host = _ObservedEvidenceCodeHost(
            capabilities=code_caps, ledger=self._ledger, faults=self._faults
        )
        self.tracker: Tracker = self._tracker
        self.code_host: CodeHost = self._code_host
        self.repository = self._code_host.seed_repository("acme-corp/acme-bot")
        self._code_host.push(self.repository, self.base_branch, "initial")
        self._allowlist: set[str] = set()
        self._minimal = minimal

    def check_key(self, name: str) -> str:
        return name

    def seed_issue(self, title: str, body: str) -> TrackerIssueRef:
        return self._tracker.seed_issue(title, body)

    def issue_link_suffix(self, issue: TrackerIssueRef) -> str:
        return f"/issues/{issue.issue_id}"

    def apply_label(self, issue: TrackerIssueRef, actor: Actor) -> None:
        self._tracker.apply_label(issue, LABEL, actor)

    def remove_label(self, issue: TrackerIssueRef, actor: Actor) -> None:
        self._tracker.remove_label(issue, LABEL, actor)

    def set_write_access(self, actor: Actor, allowed: bool) -> None:
        self._tracker.grant(actor, allowed)
        self._code_host.grant(self.repository, actor, allowed)
        if self._minimal:
            (self._allowlist.add if allowed else self._allowlist.discard)(actor.id)

    def feedback_allowlist(self) -> frozenset[str]:
        return frozenset(self._allowlist)

    def push_head(self, branch: str) -> str:
        return self._code_host.push(self.repository, branch)

    def report_checks(self, sha: str, checks: Mapping[str, CheckState]) -> None:
        self._code_host.report_checks(sha, checks, excerpt="assertion failed")

    def add_review_feedback(
        self, pull_request: PullRequestRef, author: Actor, body: str, kind: FeedbackKind
    ) -> None:
        thread = "t1" if kind is FeedbackKind.REVIEW_COMMENT else None
        self._code_host.seed_feedback(pull_request, author, body, kind, thread_id=thread)

    def review_thread(self, pull_request: PullRequestRef) -> str:
        return "t1"

    def close_pull_request(self, pull_request: PullRequestRef, *, merged: bool) -> None:
        state = PullRequestState.MERGED if merged else PullRequestState.CLOSED
        self._code_host.set_state(pull_request, state)

    def _comments_side(self, target: ReplyTarget) -> InMemoryMarkedComments:
        if target.kind == "issue":
            return self._tracker.marked_comments
        return self._code_host.marked_comments

    def add_foreign_comment(
        self, target: ReplyTarget, author: Actor, marker: str, body: str
    ) -> None:
        side = self._comments_side(target)
        side.seed_comment(target, author, side.embed(marker, body))

    def add_comment(self, issue: TrackerIssueRef, actor: Actor, body: str) -> str:
        return self._tracker.comment(issue, actor, body)

    def comment_bodies(self, target: ReplyTarget) -> list[tuple[Actor, str]]:
        return self._comments_side(target).comments(target)

    def fail_next_page(self, *, after: int = 0) -> None:
        self._faults.fail_next_page(after=after)

    def write_count(self) -> int:
        return self._ledger.writes

    def push_head_with_tree(self, branch: str, tree: str) -> str | None:
        return self._code_host.push(self.repository, branch, tree=tree)

    def evidence_ref(self, key: str) -> str | None:
        return self._code_host.evidence_commits.get(key)

    def evidence_raw(self, url: str) -> bytes | None:
        return self._code_host.raw(url)


class _ObservedEvidenceCodeHost(InMemoryCodeHost):
    """The in-memory code host, unchanged, noting which commit each evidence
    key's ref names after every successful store or delete. The in-memory host
    keeps no ref the harness can read from outside, so this is its stand-in."""

    def __init__(self, **kwargs: Any) -> None:
        super().__init__(**kwargs)
        self.evidence_commits: dict[str, str] = {}

    async def store_evidence(
        self,
        repository: RepositoryRef,
        *,
        key: str,
        files: Sequence[EvidenceFile],
        message: str,
        stamp: datetime,
    ) -> StoredEvidence:
        stored = await super().store_evidence(
            repository, key=key, files=files, message=message, stamp=stamp
        )
        self.evidence_commits[key] = stored.commit_sha
        return stored

    async def delete_evidence(self, repository: RepositoryRef, *, key: str) -> bool:
        deleted = await super().delete_evidence(repository, key=key)
        self.evidence_commits.pop(key, None)
        return deleted


def _github_user(actor: Actor) -> dict[str, Any]:
    return {"id": int(actor.id), "login": actor.login, "type": "User"}


_GIT_HEADER = "Basic " + base64.b64encode(b"x-access-token:fixture-installation-token").decode()


class _AppCredentials:
    """The App installation token mint, without the App (`curie_api.github_app`)."""

    app_configured = True

    def fresh_installation_token(
        self, repo_full_name: str, expected_installation_id: int | None = None
    ) -> tuple[int, str]:
        assert repo_full_name == REPO
        return 5501, "fixture-installation-token"


class GitHubHarness:
    """The GitHub tracker and code host over `GitHubRepositoryFake`, paging at two.

    The code host's two credential sources, the repository git credential and
    the App installation token mint, are replaced with fixtures; every other
    call goes over HTTP to the fake.
    """

    name = "github"
    base_branch = "main"
    writer = WRITER
    outsider = OUTSIDER
    label = LABEL
    feedback_kinds = ALL_FEEDBACK_KINDS

    def __init__(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setattr(
            github_code_host,
            "resolve_repository_credential",
            lambda path, *, html_base, credentials: (f"{html_base}/{path}.git", _GIT_HEADER),
        )
        self.fake = GitHubRepositoryFake()
        client = httpx.AsyncClient(transport=httpx.MockTransport(self.fake.handle))
        token = static_token("fixture-installation-token")
        self._tracker = GitHubTracker(
            client,
            api="https://api.github.com",
            html_base="https://github.com",
            repo_full_name=REPO,
            repository_id=REPO_ID,
            token=token,
            label=LABEL,
            mention="curie",
            app_id=str(CONTRACT_APP_ID),
            own_login=static_token(str(CONTRACT_BOT["login"])),
            page_size=2,
        )
        settings = Settings(github_api_url="https://api.github.com")
        self._code_host = GitHubCodeHost(
            client,
            api_url=settings.github_api_url,
            html_base="https://github.com",
            timeout_s=settings.github_app_timeout_seconds,
            credentials=_AppCredentials(),
            marked_comments=GitHubMarkedComments(
                client,
                api="https://api.github.com",
                host="github.com",
                repo_full_name=REPO,
                repository_id=REPO_ID,
                token=token,
                app_id=str(CONTRACT_APP_ID),
            ),
            repository_paths={str(REPO_ID): REPO},
            page_size=2,
        )
        self.tracker: Tracker = self._tracker
        self.code_host: CodeHost = self._code_host
        self.repository = RepositoryRef(
            types.GITHUB, self._code_host.host, str(REPO_ID), REPO, default_branch="main"
        )

    def check_key(self, name: str) -> str:
        return name

    def seed_issue(self, title: str, body: str) -> TrackerIssueRef:
        return self._tracker.issue(self.fake.seed_issue(title, body))

    def issue_link_suffix(self, issue: TrackerIssueRef) -> str:
        return f"/issues/{issue.issue_id}"

    def apply_label(self, issue: TrackerIssueRef, actor: Actor) -> None:
        self.fake.label_event(int(issue.issue_id), "labeled", LABEL, _github_user(actor))

    def remove_label(self, issue: TrackerIssueRef, actor: Actor) -> None:
        self.fake.label_event(int(issue.issue_id), "unlabeled", LABEL, _github_user(actor))

    def set_write_access(self, actor: Actor, allowed: bool) -> None:
        self.fake.permissions[actor.login] = (int(actor.id), "write" if allowed else "read")

    def seed_account(self, account_id: str, login: str, *, payload_id: int | None = None) -> None:
        """What `GET /user/{account_id}` answers; ``payload_id`` names another
        account, the mismatch an id check must refuse (#5414).

        Shape: https://docs.github.com/en/rest/users/users#get-a-user-using-their-id
        """

        self.fake.accounts[account_id] = {
            "id": int(account_id) if payload_id is None else payload_id,
            "login": login,
            "type": "User",
        }

    def feedback_allowlist(self) -> frozenset[str]:
        return frozenset()

    def push_head(self, branch: str) -> str:
        return self.fake.push_head(branch)

    def report_checks(self, sha: str, checks: Mapping[str, CheckState]) -> None:
        for key, state in checks.items():
            self.fake.report_check(sha, key, state.value)

    def add_review_feedback(
        self, pull_request: PullRequestRef, author: Actor, body: str, kind: FeedbackKind
    ) -> None:
        number, user = int(pull_request.number), _github_user(author)
        if kind is FeedbackKind.COMMENT:
            self.fake.add_comment(number, user, body, app=False)
        elif kind is FeedbackKind.REVIEW_COMMENT:
            self.fake.add_review_comment(number, user, body, app=False)
        else:
            self.fake.add_review(number, user, body)

    def review_thread(self, pull_request: PullRequestRef) -> str:
        opened = self.fake.add_review_comment(
            int(pull_request.number), _github_user(WRITER), "Why this way?", app=False
        )
        return str(opened["id"])

    def close_pull_request(self, pull_request: PullRequestRef, *, merged: bool) -> None:
        self.fake.set_pull_state(int(pull_request.number), merged=merged)

    def add_foreign_comment(
        self, target: ReplyTarget, author: Actor, marker: str, body: str
    ) -> None:
        text = GitHubMarkedComments.embed(marker, body)
        user = _github_user(author)
        if target.issue is not None:
            self.fake.add_comment(int(target.issue.issue_id), user, text, app=False)
            return
        assert target.pull_request is not None
        number = int(target.pull_request.number)
        if target.thread_id is None:
            self.fake.add_comment(number, user, text, app=False)
        else:
            self.fake.add_review_comment(
                number, user, text, app=False, in_reply_to=int(target.thread_id)
            )

    def add_comment(self, issue: TrackerIssueRef, actor: Actor, body: str) -> str:
        added = self.fake.add_comment(int(issue.issue_id), _github_user(actor), body, app=False)
        return str(added["id"])

    def comment_bodies(self, target: ReplyTarget) -> list[tuple[Actor, str]]:
        if target.thread_id is not None:
            thread = int(target.thread_id)
            listed = [c for c in self.fake.review_comments if c.get("in_reply_to_id") == thread]
        else:
            ref = target.issue.issue_id if target.issue is not None else None
            if ref is None:
                assert target.pull_request is not None
                ref = target.pull_request.number
            listed = [c for c in self.fake.comments if c["_number"] == int(ref)]
        return [(Actor(str(c["user"]["id"]), c["user"]["login"]), c["body"]) for c in listed]

    def fail_next_page(self, *, after: int = 0) -> None:
        self.fake.fail_next_page(after=after)

    def write_count(self) -> int:
        return self.fake.writes

    def push_head_with_tree(self, branch: str, tree: str) -> str | None:
        return self.fake.push_head(branch, tree=tree)

    def evidence_ref(self, key: str) -> str | None:
        return self.fake.evidence_ref(key)

    def evidence_raw(self, url: str) -> bytes | None:
        response = self.fake.handle(httpx.Request("GET", url))
        return response.content if response.status_code == 200 else None


class JiraGitHubHarness:
    """The Jira Cloud tracker over `jira_fake.JiraFake`, paired with the GitHub
    code host of `GitHubHarness` (#4358 AC 1).

    The tracker is built the production way, `build_registry` then
    ``binding_tracker(...).for_binding``, and reaches the Jira fake over HTTP
    through ASGI. The fake caps every listing page at two, as Jira may cap a
    page below the requested ``maxResults``. Start authority is the binding's
    group ``starters``, so write access on this pairing is that group's
    membership in Jira plus write permission on the GitHub fake. Issue targets
    live on Jira; every pull request target is the GitHub harness's.
    """

    name = "jira-github"
    base_branch = "main"
    writer = WRITER
    outsider = OUTSIDER
    label = LABEL
    feedback_kinds = ALL_FEEDBACK_KINDS

    def __init__(self, monkeypatch: pytest.MonkeyPatch) -> None:
        self._github = GitHubHarness(monkeypatch)
        self.jira = jira_fake.JiraFake(page_cap=2)
        for actor in (WRITER, OUTSIDER):
            self.jira.user_for(actor)
        self.tracker: Tracker = jira_fake.jira_tracker(self.jira, label=LABEL)
        self.code_host: CodeHost = self._github.code_host
        self.repository = self._github.repository

    def seed_account(self, account_id: str, login: str, *, payload_id: int | None = None) -> None:
        self._github.seed_account(account_id, login, payload_id=payload_id)

    def check_key(self, name: str) -> str:
        return self._github.check_key(name)

    def seed_issue(self, title: str, body: str) -> TrackerIssueRef:
        return self.jira.ref(self.jira.seed_issue(title, body))

    def issue_link_suffix(self, issue: TrackerIssueRef) -> str:
        # Decision 18: Jira links browse to the issue's current key.
        return f"/browse/{issue.display_key}"

    def apply_label(self, issue: TrackerIssueRef, actor: Actor) -> None:
        self.jira.add_label(issue, LABEL, self.jira.user_for(actor))

    def remove_label(self, issue: TrackerIssueRef, actor: Actor) -> None:
        self.jira.remove_label(issue, LABEL, self.jira.user_for(actor))

    def set_write_access(self, actor: Actor, allowed: bool) -> None:
        self.jira.user_for(actor)
        self.jira.set_group_member(jira_fake.STARTERS, actor.id, allowed)
        self._github.set_write_access(actor, allowed)

    def feedback_allowlist(self) -> frozenset[str]:
        return self._github.feedback_allowlist()

    def push_head(self, branch: str) -> str:
        return self._github.push_head(branch)

    def report_checks(self, sha: str, checks: Mapping[str, CheckState]) -> None:
        self._github.report_checks(sha, checks)

    def add_review_feedback(
        self, pull_request: PullRequestRef, author: Actor, body: str, kind: FeedbackKind
    ) -> None:
        self._github.add_review_feedback(pull_request, author, body, kind)

    def review_thread(self, pull_request: PullRequestRef) -> str:
        return self._github.review_thread(pull_request)

    def close_pull_request(self, pull_request: PullRequestRef, *, merged: bool) -> None:
        self._github.close_pull_request(pull_request, merged=merged)

    def add_foreign_comment(
        self, target: ReplyTarget, author: Actor, marker: str, body: str
    ) -> None:
        if target.issue is None:
            self._github.add_foreign_comment(target, author, marker, body)
            return
        # Embedded exactly as the adapter embeds it (decision 15): the marker
        # and body digest in the comment's `curie.factory` entity property.
        digest = hashlib.sha256(body.encode()).hexdigest()
        self.jira.add_comment(
            target.issue,
            self.jira.user_for(author),
            body,
            properties={"curie.factory": {"marker": marker, "body_sha256": digest}},
        )

    def add_comment(self, issue: TrackerIssueRef, actor: Actor, body: str) -> str:
        # One ADF paragraph of text, no mention node, by the mapped Jira person.
        return self.jira.add_comment(issue, self.jira.user_for(actor), body)

    def comment_bodies(self, target: ReplyTarget) -> list[tuple[Actor, str]]:
        if target.issue is None:
            return self._github.comment_bodies(target)
        return [
            (comment.author.actor, jira_fake.flatten(comment.body))
            for comment in self.jira.issue(target.issue).comments
        ]

    def fail_next_page(self, *, after: int = 0) -> None:
        self.jira.fail_next_page(after=after)
        self._github.fail_next_page(after=after)

    def write_count(self) -> int:
        return self.jira.writes + self._github.write_count()

    def push_head_with_tree(self, branch: str, tree: str) -> str | None:
        return self._github.push_head_with_tree(branch, tree)

    def evidence_ref(self, key: str) -> str | None:
        return self._github.evidence_ref(key)

    def evidence_raw(self, url: str) -> bytes | None:
        return self._github.evidence_raw(url)


class LinearGitHubHarness:
    """The Linear tracker over `linear_fake.LinearFake`, paired with the GitHub
    code host of `GitHubHarness` (#6111 AC 1 and 5).

    The tracker is built the production way, `build_registry` then
    ``binding_tracker(...).for_binding``, and reaches the Linear fake over HTTP
    through ASGI. The fake caps every connection page at two. Start authority is
    the binding's allowlist of Linear user ids, so write access on this pairing
    is a place on that allowlist plus write permission on the GitHub fake; the
    tracker is rebuilt from the changed binding, as a config reload would. A
    harness actor's Linear user id is its own id, so one actor is the same
    person on both sides. Issue targets live on Linear; every pull request
    target is the GitHub harness's.
    """

    name = "linear-github"
    base_branch = "main"
    writer = WRITER
    outsider = OUTSIDER
    label = LABEL
    feedback_kinds = ALL_FEEDBACK_KINDS
    # The allowlist is never empty; this id names nobody the vectors act as.
    _PLACEHOLDER = "00000000-0000-4000-8000-0000000000ff"

    def __init__(self, monkeypatch: pytest.MonkeyPatch) -> None:
        self._github = GitHubHarness(monkeypatch)
        self.linear = linear_fake.LinearFake(page_cap=2)
        for actor in (WRITER, OUTSIDER):
            self.linear.user_for(actor)
        self._client = linear_fake.fake_client(self.linear)
        self._allowed: set[str] = set()
        self.tracker: Tracker = self._build()
        self.code_host: CodeHost = self._github.code_host
        self.repository = self._github.repository

    def _build(self) -> Tracker:
        accounts = (self._PLACEHOLDER, *sorted(self._allowed))
        tracker: Tracker = linear_fake.linear_tracker(
            self.linear, client=self._client, label=LABEL, accounts=accounts
        )
        return tracker

    def seed_account(self, account_id: str, login: str, *, payload_id: int | None = None) -> None:
        self._github.seed_account(account_id, login, payload_id=payload_id)

    def check_key(self, name: str) -> str:
        return self._github.check_key(name)

    def seed_issue(self, title: str, body: str) -> TrackerIssueRef:
        return self.linear.ref(self.linear.seed_issue(title, body))

    def issue_link_suffix(self, issue: TrackerIssueRef) -> str:
        return f"/{linear_fake.URL_KEY}/issue/{issue.display_key}"

    def apply_label(self, issue: TrackerIssueRef, actor: Actor) -> None:
        self.linear.add_label(issue, LABEL, self.linear.user_for(actor))

    def remove_label(self, issue: TrackerIssueRef, actor: Actor) -> None:
        self.linear.remove_label(issue, LABEL, self.linear.user_for(actor))

    def set_write_access(self, actor: Actor, allowed: bool) -> None:
        self.linear.user_for(actor)
        (self._allowed.add if allowed else self._allowed.discard)(actor.id)
        self.tracker = self._build()
        self._github.set_write_access(actor, allowed)

    def feedback_allowlist(self) -> frozenset[str]:
        return self._github.feedback_allowlist()

    def push_head(self, branch: str) -> str:
        return self._github.push_head(branch)

    def report_checks(self, sha: str, checks: Mapping[str, CheckState]) -> None:
        self._github.report_checks(sha, checks)

    def add_review_feedback(
        self, pull_request: PullRequestRef, author: Actor, body: str, kind: FeedbackKind
    ) -> None:
        self._github.add_review_feedback(pull_request, author, body, kind)

    def review_thread(self, pull_request: PullRequestRef) -> str:
        return self._github.review_thread(pull_request)

    def close_pull_request(self, pull_request: PullRequestRef, *, merged: bool) -> None:
        self._github.close_pull_request(pull_request, merged=merged)

    def add_foreign_comment(
        self, target: ReplyTarget, author: Actor, marker: str, body: str
    ) -> None:
        if target.issue is None:
            self._github.add_foreign_comment(target, author, marker, body)
            return
        self.linear.add_comment(
            target.issue, self.linear.user_for(author), LinearMarkedComments.embed(marker, body)
        )

    def add_comment(self, issue: TrackerIssueRef, actor: Actor, body: str) -> str:
        return self.linear.add_comment(issue, self.linear.user_for(actor), body)

    def comment_bodies(self, target: ReplyTarget) -> list[tuple[Actor, str]]:
        if target.issue is None:
            return self._github.comment_bodies(target)
        return [
            (comment.user.actor, comment.body)
            for comment in self.linear.issue(target.issue).comments
            if comment.user is not None
        ]

    def fail_next_page(self, *, after: int = 0) -> None:
        self.linear.fail_next_page(after=after)
        self._github.fail_next_page(after=after)

    def write_count(self) -> int:
        return self.linear.writes + self._github.write_count()

    def push_head_with_tree(self, branch: str, tree: str) -> str | None:
        return self._github.push_head_with_tree(branch, tree)

    def evidence_ref(self, key: str) -> str | None:
        return self._github.evidence_ref(key)

    def evidence_raw(self, url: str) -> bytes | None:
        return self._github.evidence_raw(url)


def _conforms(
    harness: InMemoryHarness | GitHubHarness | JiraGitHubHarness | LinearGitHubHarness,
) -> AdapterHarness:
    """Type-checked proof that each harness satisfies the protocol."""

    return harness
