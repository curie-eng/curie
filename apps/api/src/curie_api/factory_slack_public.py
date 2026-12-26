"""Reserve the public Slack destination while its new request still holds the item lock."""

import uuid

import httpx
from sqlalchemy import select, text
from sqlalchemy.ext.asyncio import AsyncSession

from .config import Settings
from .db import SCHEMA
from .forges.errors import ForgeError
from .forges.github.code_host import GitHubCodeHost
from .forges.github.tracker import issue_url as github_issue_url
from .forges.hosts import factory_code_host_entry
from .forges.registry import forges_registry
from .forges.types import CiRollup, PullRequestRef, RepositoryRef
from .models import FactorySlackPublicThread, ThreadPublicationLineage, WorkItem


async def reserve_public_root(
    session: AsyncSession, work_item_id: uuid.UUID, sequence: int
) -> None:
    await session.execute(
        text(f"SELECT {SCHEMA}.reserve_factory_slack_public_root(:item, :sequence, false)"),
        {"item": work_item_id, "sequence": sequence},
    )


async def _shareable_github_repository(
    repository: RepositoryRef,
    installation: int | None,
    *,
    settings: Settings,
    client: httpx.AsyncClient,
) -> tuple[GitHubCodeHost, str, RepositoryRef] | None:
    """The stored GitHub repository resolved through the installation, when public."""

    if (
        repository.kind != "github"
        or not repository.project_id.isdecimal()
        or installation is None
    ):
        return None
    try:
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
    except ForgeError:
        return None
    if (
        resolved != repository
        or resolved.path.casefold() != repository.path.casefold()
        or not resolved.is_public
    ):
        return None
    return host, entry.html_base, resolved


async def public_issue_reference(
    session: AsyncSession, work_item_id: uuid.UUID, *, settings: Settings, client: httpx.AsyncClient
) -> dict[str, str]:
    """The public root's issue facts, only for a verified shareable GitHub issue."""

    item = await session.scalar(
        select(WorkItem)
        .join(FactorySlackPublicThread, FactorySlackPublicThread.work_item_id == WorkItem.id)
        .where(WorkItem.id == work_item_id)
    )
    if item is None:
        return {}
    repository = item.repository
    if (
        item.tracker_kind != "github"
        or item.tracker_host != repository.host
        or item.tracker_scope_id != repository.project_id
    ):
        return {}
    shared = await _shareable_github_repository(
        repository, item.code_host_installation_id, settings=settings, client=client
    )
    if shared is None:
        return {}
    _host, html_base, resolved = shared
    try:
        url = github_issue_url(html_base, resolved.path, item.tracker_issue)
    except ForgeError:
        return {}
    return {
        "repository_path": resolved.path,
        "issue_id": item.tracker_issue_id,
        "issue_url": url,
    }


async def public_publication(
    session: AsyncSession, work_item_id: uuid.UUID, *, settings: Settings, client: httpx.AsyncClient
) -> dict[str, str | int]:
    row = (
        await session.execute(
            select(WorkItem, ThreadPublicationLineage)
            .join(FactorySlackPublicThread, FactorySlackPublicThread.work_item_id == WorkItem.id)
            .join(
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
    if (
        repository.kind != "github"
        or not repository.project_id.isdecimal()
        or installation is None
        or lineage.repository != repository
        or lineage.code_host_installation_id != installation
        or not lineage.pr_number
        or lineage.status != "open"
    ):
        return {}
    shared = await _shareable_github_repository(
        repository, installation, settings=settings, client=client
    )
    if shared is None:
        return {}
    host, _html_base, resolved = shared
    try:
        ref = PullRequestRef(resolved, str(lineage.pr_number))
        pull = await host.read_pull_request(ref)
        if pull.ref != ref or pull.head_ref != lineage.branch or pull.state != "open":
            return {}
        facts: dict[str, str | int] = {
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
        return {}
