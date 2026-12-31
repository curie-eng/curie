"""The person behind a Slack mention, as someone who may act on the run's GitHub ticket.

Answering a run's questions (`factory_question_slack`) and restarting a stopped
run (`factory_slack_restart`) start the same paid work, so both decide who the
sender is, and whether they may, here:

1. `ticket_sender` resolves an active principal of the receiving workspace with
   exactly one active link on the repository's code host.
2. `ticket_account` reads that account's login, and that the repository is still
   the bound one.
3. `ticket_refusal` applies the ticket's own rule (`github_factory.answer_ticket_refusal`).
4. `sender_changed` checks the first step again under the admission's locks.

Only a GitHub ticket on the repository's own host is served (`on_github_ticket`):
an account link names a code host account, which another tracker's start
authority does not know.
"""

from __future__ import annotations

import uuid
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Final

import httpx
from sqlalchemy.ext.asyncio import AsyncSession

from . import github_factory
from .config import Settings
from .crud.console import principal_is_active
from .factory_slack import (
    CodeHostUnavailable,
    SlackSource,
    code_host_links,
    linked_code_host,
    receiving_team,
    resolve_slack_principal,
    thread_mapping,
)
from .forges.errors import ForgeError
from .forges.registry import ForgeRegistry
from .forges.trackers import github_tracker_for_work_item, issue_link
from .forges.types import GITHUB
from .github_app import GitHubAppError
from .github_review_events import FeedbackUnavailable
from .identity.service import Resolution
from .identity.slack import SlackEvidence
from .models import DEFAULT_TENANT_ID, Principal, WorkItem
from .schemas.workitems import FactorySlackSteerOut

if TYPE_CHECKING:
    from .factory_slack import CodeHostLink
    from .forges.ports import CodeHost

TICKET_ONLY: Final = "ticket_only"


@dataclass(frozen=True)
class TicketSender:
    """A linked person, from stored facts only."""

    item: WorkItem
    source: SlackSource
    mapping: tuple[uuid.UUID, str]
    principal_id: uuid.UUID
    resolution: Resolution
    code_host: CodeHost
    link: CodeHostLink


@dataclass(frozen=True)
class TicketAccount:
    """The sender's code host account."""

    account_id: str
    login: str

    @property
    def requester(self) -> str:
        return f"{GITHUB}:{self.account_id}:{self.login}"


def on_github_ticket(item: WorkItem) -> bool:
    issue, repository = item.tracker_issue, item.repository
    return (
        issue.kind == GITHUB
        and repository.kind == GITHUB
        and issue.host == repository.host
        and issue.scope_id == repository.project_id
    )


def written_at(source: SlackSource) -> datetime | None:
    """When the message was written, on Slack's clock."""

    try:
        return datetime.fromtimestamp(float(source.message_ts), UTC)
    except (ValueError, OverflowError, OSError):
        return None


def ticket_url(registry: ForgeRegistry, item: WorkItem, role: str) -> str | None:
    """The ticket's link, or None in a public thread, whose notices carry no URL
    (ADR 0291 decision 2)."""

    if role == "public":
        return None
    try:
        return issue_link(registry, item.tracker_issue, item.repository)
    except ForgeError:
        return None


async def ticket_sender(
    reader: AsyncSession,
    source: SlackSource,
    item: WorkItem,
    mapping: tuple[uuid.UUID, str],
    *,
    settings: Settings,
    registry: ForgeRegistry,
    client: httpx.AsyncClient,
) -> TicketSender | str:
    """The linked person who wrote ``source``, or the refusal's reason."""

    resolution = await resolve_slack_principal(reader, source, _evidence(source))
    if resolution.status != "resolved" or resolution.principal_id is None:
        return "sender_unverified"
    if source.team_id is not None and await receiving_team(reader, resolution) != source.team_id:
        return "sender_unverified"
    refusal = await github_factory.answer_item_refusal(
        reader,
        settings,
        item,
        repo_full_name=item.repository_path,
        installation_id=item.code_host_installation_id,
    )
    if refusal is not None:
        return refusal
    linked = await linked_code_host(
        reader,
        registry,
        client,
        resolution.principal_id,
        item.repository,
        item.code_host_installation_id,
    )
    if isinstance(linked, FactorySlackSteerOut):
        return linked.outcome
    code_host, link = linked
    return TicketSender(item, source, mapping, resolution.principal_id, resolution, code_host, link)


async def ticket_account(
    sender: TicketSender, *, registry: ForgeRegistry, client: httpx.AsyncClient
) -> TicketAccount | str:
    """The sender's account as GitHub names it now, or the refusal's reason.

    Raises `CodeHostUnavailable` when GitHub could not say.
    """

    item = sender.item

    async def read() -> TicketAccount | str:
        tracker = github_tracker_for_work_item(
            registry, client, item.tracker_issue, item.repository, item.code_host_installation_id
        )
        if tracker is None:
            return TICKET_ONLY
        # A renamed repository's reused name must not answer for the bound one.
        if not await tracker.repository_is_bound():
            return "repository_mismatch"
        login = await sender.code_host.account_login(item.repository, sender.link.account_id)
        if login is None:
            return "code_host_identity_missing"
        return TicketAccount(sender.link.account_id, login)

    return await _reading(read)


async def ticket_refusal(
    session: AsyncSession,
    sender: TicketSender,
    account: TicketAccount,
    *,
    registry: ForgeRegistry,
    client: httpx.AsyncClient,
) -> str | None:
    """The ticket's own rule for this person, read from GitHub now.

    Raises `CodeHostUnavailable` when GitHub could not say.
    """

    item = sender.item

    async def read() -> str | None:
        tracker = github_tracker_for_work_item(
            registry, client, item.tracker_issue, item.repository, item.code_host_installation_id
        )
        if tracker is None:
            return TICKET_ONLY
        return await github_factory.answer_ticket_refusal(
            session,
            registry,
            tracker,
            item,
            issue_number=int(item.tracker_issue.issue_id),
            actor_id=int(account.account_id),
            actor_login=account.login,
        )

    return await _reading(read)


async def ticket_labels(
    item: WorkItem, *, registry: ForgeRegistry, client: httpx.AsyncClient
) -> frozenset[str]:
    """The labels on the ticket now. Raises `CodeHostUnavailable` as above."""

    async def read() -> frozenset[str]:
        tracker = github_tracker_for_work_item(
            registry, client, item.tracker_issue, item.repository, item.code_host_installation_id
        )
        if tracker is None:
            return frozenset()
        return (await tracker.issue_state(int(item.tracker_issue.issue_id))).labels

    return await _reading(read)


async def sender_changed(session: AsyncSession, sender: TicketSender) -> bool:
    """Whether the person, their link or the thread is no longer what was resolved.

    The caller holds the identity fence (`identity_fence.lock_identity_reader`),
    so until it commits no link can be revoked or changed.
    """

    source = sender.source
    principal = await session.get(Principal, sender.principal_id, populate_existing=True)
    return (
        principal is None
        or principal.tenant_id != DEFAULT_TENANT_ID
        or not await principal_is_active(session, principal)
        or await resolve_slack_principal(session, source, _evidence(source)) != sender.resolution
        or await code_host_links(session, sender.principal_id, sender.item.repository)
        != [sender.link]
        or await thread_mapping(session, source) != sender.mapping
    )


def _evidence(source: SlackSource) -> SlackEvidence:
    return SlackEvidence.model_validate_json(source.evidence_json)


async def _reading[T](read: Callable[[], Awaitable[T]]) -> T:
    try:
        return await read()
    except FeedbackUnavailable as exc:
        raise CodeHostUnavailable(exc.code) from None
    except (ForgeError, GitHubAppError) as exc:
        raise CodeHostUnavailable(type(exc).__name__) from None
    except httpx.HTTPError:
        raise CodeHostUnavailable("transport") from None
