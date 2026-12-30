"""Reserve the public Slack destination while its new request still holds the item lock."""

import uuid
from collections.abc import Awaitable, Callable

import httpx
from sqlalchemy import select, text
from sqlalchemy.ext.asyncio import AsyncSession

from .config import Settings
from .db import SCHEMA
from .factory_questions import OUTSTANDING, asked_questions, marker_for
from .forges.errors import ForgeError
from .forges.hosts import factory_code_host_entry
from .forges.paths import valid_repository_path
from .forges.ports import CodeHost, Tracker
from .forges.registry import forges_registry
from .forges.trackers import issue_link, tracker_for_work_item
from .forges.types import CiRollup, PullRequestRef, ReplyTarget, RepositoryRef
from .models import (
    FactoryQuestionRound,
    FactorySlackPublicThread,
    ThreadPublicationLineage,
    WorkItem,
)


async def reserve_public_root(
    session: AsyncSession, work_item_id: uuid.UUID, sequence: int
) -> None:
    await session.execute(
        text(f"SELECT {SCHEMA}.reserve_factory_slack_public_root(:item, :sequence, false)"),
        {"item": work_item_id, "sequence": sequence},
    )


async def _verified_public_repository(
    repository: RepositoryRef,
    installation: int | None,
    *,
    settings: Settings,
    client: httpx.AsyncClient,
) -> tuple[CodeHost, str, RepositoryRef] | None:
    """The stored GitHub repository resolved through the installation, when public.

    Raises ``ForgeError`` when the code host did not answer, so a caller can
    tell "not public" from "not known".
    """

    if repository.kind != "github" or not repository.project_id.isdecimal() or installation is None:
        return None
    entry = factory_code_host_entry(forges_registry(settings))
    if (
        entry.config.host != repository.host
        or await entry.installation_for(repository) != installation
    ):
        return None
    host = entry.adapter(
        client, installations={repository.path: installation}, repository=repository
    )
    resolved = await host.resolve_repository(repository.project_id)
    if (
        resolved != repository
        or resolved.path.casefold() != repository.path.casefold()
        or not resolved.is_public
    ):
        return None
    return host, entry.html_base, resolved


async def _shareable_github_repository(
    repository: RepositoryRef,
    installation: int | None,
    *,
    settings: Settings,
    client: httpx.AsyncClient,
) -> tuple[CodeHost, str, RepositoryRef] | None:
    """The verified public repository, or None when it is not public or not known."""

    try:
        return await _verified_public_repository(
            repository, installation, settings=settings, client=client
        )
    except ForgeError:
        return None


async def _public_thread_item(session: AsyncSession, work_item_id: uuid.UUID) -> WorkItem | None:
    """The WorkItem, only when it has a public Slack thread."""

    return await session.scalar(
        select(WorkItem)
        .join(FactorySlackPublicThread, FactorySlackPublicThread.work_item_id == WorkItem.id)
        .where(WorkItem.id == work_item_id)
    )


async def public_issue_reference(
    session: AsyncSession, work_item_id: uuid.UUID, *, settings: Settings
) -> dict[str, str]:
    """The public root's issue facts from the stored GitHub identity, with no provider read."""

    item = await _public_thread_item(session, work_item_id)
    return {} if item is None else _issue_reference(item, settings=settings)


async def public_issue_title(
    session: AsyncSession, work_item_id: uuid.UUID, *, settings: Settings, client: httpx.AsyncClient
) -> dict[str, str]:
    """The public root's issue facts with the issue's title, for a public repository only.

    The code host verifies now that the repository is publicly readable, and
    only then is the title read. Any other repository answers nothing. Raises
    ``ForgeError`` when a read failed, so the caller may ask again.
    """

    item = await _public_thread_item(session, work_item_id)
    reference = {} if item is None else _issue_reference(item, settings=settings)
    if item is None or not reference:
        return {}
    issue = item.tracker_issue
    # The title is read from the tracker, never from a stored copy: a copy may
    # hold words the issue's author removed before the repository was public.
    content = await _read_public_ticket(
        session,
        item,
        lambda tracker: tracker.read_source_content(issue),
        settings=settings,
        client=client,
    )
    return {} if content is None else {**reference, "title": content.title}


async def public_questions(
    session: AsyncSession,
    work_item_id: uuid.UUID,
    request_id: uuid.UUID,
    *,
    settings: Settings,
    client: httpx.AsyncClient,
) -> dict[str, str | list[str]]:
    """The questions ``request_id`` still waits on and the issue's URL, for a
    public repository only.

    Curie stores no question text (ADR 0286 decision 4), so the questions are
    read back from the ticket, after the repository is verified. Answers
    nothing for any other repository, for a round that no longer waits, and for
    a comment that changed since the run posted it. Raises ``ForgeError`` when a
    read failed, so the caller may ask again.
    """

    item = await _public_thread_item(session, work_item_id)
    reference = {} if item is None else _issue_reference(item, settings=settings)
    digest = await session.scalar(
        select(FactoryQuestionRound.body_sha256).where(
            FactoryQuestionRound.work_item_id == work_item_id,
            FactoryQuestionRound.asking_request_id == request_id,
            FactoryQuestionRound.state == OUTSTANDING,
        )
    )
    if item is None or not reference or digest is None:
        return {}
    target = ReplyTarget.on_issue(item.tracker_issue)
    comment = await _read_public_ticket(
        session,
        item,
        lambda tracker: tracker.marked_comments.find_marked(target, marker_for(request_id)),
        settings=settings,
        client=client,
    )
    if comment is None:
        return {}
    questions = asked_questions(comment.body, request_id=request_id, digest=digest)
    return {"issue_url": reference["issue_url"], "questions": questions} if questions else {}


async def _read_public_ticket[T](
    session: AsyncSession,
    item: WorkItem,
    read: Callable[[Tracker], Awaitable[T]],
    *,
    settings: Settings,
    client: httpx.AsyncClient,
) -> T | None:
    """What ``read`` answers from the WorkItem's tracker, or None unless its
    repository is verified as public before the read and again after it."""

    issue, repository = item.tracker_issue, item.repository
    installation = item.code_host_installation_id
    # Give the connection back before asking the code host. A slow answer must
    # not hold one that the next run's first message needs.
    await session.rollback()
    if (
        await _verified_public_repository(
            repository, installation, settings=settings, client=client
        )
        is None
    ):
        return None
    tracker = tracker_for_work_item(
        forges_registry(settings), client, issue, repository, installation
    )
    answer = await read(tracker)
    # The ticket is read by repository path. Verifying again proves the path still
    # named this public repository, not a private one that took a freed name.
    if (
        await _verified_public_repository(
            repository, installation, settings=settings, client=client
        )
        is None
    ):
        return None
    return answer


def _issue_reference(item: WorkItem, *, settings: Settings) -> dict[str, str]:
    """The WorkItem's GitHub issue facts, or nothing when its stored identity is not usable."""

    repository = item.repository
    issue = item.tracker_issue
    if (
        issue.kind != "github"
        or repository.kind != "github"
        or issue.host != repository.host
        or issue.scope_id != repository.project_id
        or not issue.issue_id.isdecimal()
        or not repository.project_id.isdecimal()
        or not valid_repository_path(repository.kind, repository.path)
    ):
        return {}
    registry = forges_registry(settings)
    try:
        entry = factory_code_host_entry(registry)
    except ForgeError:
        return {}
    if entry.config.host != repository.host:
        return {}
    try:
        url = issue_link(registry, issue, repository)
    except ForgeError:
        return {}
    return {
        "repository_path": repository.path,
        "issue_id": issue.issue_id,
        "issue_url": url,
    }


async def public_publication(
    session: AsyncSession, work_item_id: uuid.UUID, *, settings: Settings, client: httpx.AsyncClient
) -> dict[str, str | int]:
    """What a public message may show of a repository verified as shareable.

    The issue URL, and the pull request with its checks while one is open. A
    private or unverifiable repository answers nothing.
    """

    row = (
        await session.execute(
            select(WorkItem, ThreadPublicationLineage)
            .join(FactorySlackPublicThread, FactorySlackPublicThread.work_item_id == WorkItem.id)
            .outerjoin(
                ThreadPublicationLineage,
                ThreadPublicationLineage.id == WorkItem.publication_lineage_id,
            )
            .where(WorkItem.id == work_item_id)
        )
    ).one_or_none()
    if row is None:
        return {}
    item, lineage = row
    repository = item.repository
    installation = item.code_host_installation_id
    shared = await _shareable_github_repository(
        repository, installation, settings=settings, client=client
    )
    if shared is None:
        return {}
    host, _html_base, resolved = shared
    reference = _issue_reference(item, settings=settings)
    issue: dict[str, str | int] = {"issue_url": reference["issue_url"]} if reference else {}
    if (
        lineage is None
        or lineage.repository != repository
        or lineage.code_host_installation_id != installation
        or not lineage.pr_number
        or lineage.status != "open"
    ):
        return issue
    try:
        ref = PullRequestRef(resolved, str(lineage.pr_number))
        pull = await host.read_pull_request(ref)
        if pull.ref != ref or pull.head_ref != lineage.branch or pull.state != "open":
            return issue
        facts: dict[str, str | int] = {
            **issue,
            "url": pull.url,
            "number": lineage.pr_number,
            "head_sha": pull.head_sha,
        }
        try:
            observed = await host.observe_ci(resolved, pull.head_sha)
        except ForgeError:
            return facts
        if observed.head_sha == pull.head_sha:
            facts["checks"] = CiRollup.on_head(pull.head_sha, observed.checks).state.value
        return facts
    except ForgeError:
        return issue
