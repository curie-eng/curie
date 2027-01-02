"""Admit factory-labeled issues whose label delivery never arrived (#3081).

GitHub does not redeliver a webhook that failed, for example while a tunnel
returned 502. Without this pass the label is simply lost. The reconciler asks
GitHub for open issues carrying each trigger label bound on every bound
repository (one listing per effective label, #4361 decision 14),
and admits the ones that have no WorkItem through the same verification the
webhook path uses: the current installation, the issue state and label, and
the labeling user's current write permission.

Reconciliation is idempotent with delivery. It only admits an issue with no
WorkItem, checked again under the per-issue lock the webhook path holds, and
only once the label is older than a grace period, so a delivery that is merely
in flight lands first. Its request id derives from GitHub's labeled event id,
so replicas and repeated passes converge on one request.

The GitHub tracker adapter (`curie_api.forges.github.tracker`) makes the
reads: the open labeled issues and each issue's events.
"""

from __future__ import annotations

import logging
from datetime import datetime, timedelta
from typing import Any

import httpx
from sqlalchemy import and_, func, or_, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from sqlalchemy.sql.elements import ColumnElement
from starlette.concurrency import run_in_threadpool

from . import factory_intake_notices, github_factory
from . import github_factory as _github_factory
from .config import Settings
from .factory_admission_hold import clear_holds, post_hold
from .forges.errors import Unavailable
from .forges.github.binding import GITHUB_CHANNEL_KIND
from .forges.github.comments import static_token
from .forges.github.tracker import GitHubTracker, last_label_event, read_repository
from .forges.hosts import factory_credentials, factory_tracker
from .forges.identity import reconcile_delivery_id
from .forges.registry import forges_registry
from .forges.surfaces import bound_labels
from .forges.types import GITHUB
from .github_app import GitHubAppError, GitHubInstallationRefused
from .github_factory_events import FactoryNotice
from .github_review_events import FeedbackIgnored, FeedbackUnavailable
from .models import AgentChannel, FactoryPollCursor, ThreadTranscript, WorkItem
from .repo_full_name import InvalidRepoFullName, normalize_repo_full_name
from .workspace_policy import repository_is_allowed

logger = logging.getLogger(__name__)


def parse_time(value: Any) -> datetime | None:
    if not isinstance(value, str):
        return None
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None
    return parsed if parsed.tzinfo is not None else None


async def bound_repositories(session: AsyncSession) -> list[str]:
    """The polled set is the distinct addresses of GitHub bindings (ADR 0214
    decision 5); callers filter it by the allowlist."""
    rows = await session.scalars(
        select(AgentChannel.address).where(AgentChannel.kind == GITHUB_CHANNEL_KIND).distinct()
    )
    return list(rows)


def cancellable_github_item() -> ColumnElement[bool]:
    """An open item or one whose retained resume transcript still needs close handling."""

    retained = (
        select(ThreadTranscript.id)
        .where(
            ThreadTranscript.agent_id == WorkItem.agent_id,
            ThreadTranscript.binding_scope.is_(None),
            ThreadTranscript.thread_key == WorkItem.conversation_id,
        )
        .exists()
    )
    return or_(
        WorkItem.cancelled_at.is_(None),
        and_(WorkItem.model_auth_mode == "personal", retained),
    )


async def open_work_item_repositories(session: AsyncSession) -> list[str]:
    """The repositories of GitHub WorkItems that still need cancellation checks.

    Cancellation never resolves a binding, so a repository whose last surface
    was removed still owes its open WorkItems a cancellation pass; callers
    filter it by the allowlist.
    """

    rows = await session.scalars(
        select(WorkItem.repository_path)
        .where(WorkItem.tracker_kind == GITHUB, cancellable_github_item())
        .distinct()
    )
    return list(rows)


async def tracker_work_item_repositories(session: AsyncSession) -> list[str]:
    """The GitHub repositories of open non-GitHub tracker WorkItems with a pull
    request (#4358 plan D10).

    Their review feedback is on the GitHub code host, so the GitHub poll pass
    walks them for feedback only; their intake is the tracker's own pass.
    Callers filter it by the allowlist.
    """

    rows = await session.scalars(
        select(WorkItem.repository_path)
        .where(
            WorkItem.tracker_kind != GITHUB,
            WorkItem.code_host_kind == GITHUB,
            WorkItem.cancelled_at.is_(None),
            WorkItem.publication_lineage_id.is_not(None),
        )
        .distinct()
    )
    return list(rows)


async def reconcile_missed_labels(
    sessionmaker: async_sessionmaker[AsyncSession],
    settings: Settings,
    client: httpx.AsyncClient,
    *,
    now: datetime,
) -> int:
    """Admit labeled open issues with no WorkItem. Returns how many were admitted."""

    async with sessionmaker() as session:
        repositories = await bound_repositories(session)
    admitted = 0
    for repository in repositories:
        try:
            repo = normalize_repo_full_name(repository)
        except InvalidRepoFullName:
            continue
        if not repository_is_allowed(repo, settings.github_repo_allowlist):
            continue
        try:
            admitted += await _reconcile_repository(sessionmaker, settings, client, repo, now)
        except Unavailable as exc:
            logger.info("factory label reconcile for %s deferred: %s unavailable", repo, exc)
        except (GitHubAppError, GitHubInstallationRefused, ValueError):
            logger.info("factory label reconcile for %s deferred: no installation", repo)
    return admitted


async def drain_webhook_answer_retries(
    sessionmaker: async_sessionmaker[AsyncSession],
    settings: Settings,
    client: httpx.AsyncClient,
) -> None:
    """Read again the answers a webhook deferred with a 503 (#5787).

    GitHub never redelivers that 503 by itself, so in webhook mode the work
    item reconciler calls this on every tick, whatever the label sweep's
    interval; in poll mode the poll pass drains the same keys. One query finds
    the cursor rows holding any ``answer-retry:`` key, so a tick with none
    costs only that. Each scope is read with its repository's installation
    token and tracker, as the label sweep reads it.
    """

    keys = func.jsonb_object_keys(FactoryPollCursor.etags).table_valued("key").render_derived()
    async with sessionmaker() as session:
        rows = (
            await session.execute(
                select(FactoryPollCursor.tracker_scope_id, FactoryPollCursor.scope_path).where(
                    FactoryPollCursor.tracker_kind == GITHUB,
                    select(keys.c.key)
                    .where(keys.c.key.startswith(github_factory.ANSWER_RETRY))
                    .exists(),
                )
            )
        ).all()
    if not rows:
        return
    from .factory_poll_intake import drain_answer_retries

    registry = forges_registry(settings)
    intake = factory_tracker(registry)
    for scope_id, scope_path in rows:
        try:
            repo = normalize_repo_full_name(scope_path)
        except InvalidRepoFullName:
            continue
        if not repository_is_allowed(repo, settings.github_repo_allowlist):
            continue
        try:
            installation_id, token = await run_in_threadpool(
                factory_credentials(registry).fresh_installation_token, repo, None
            )
            repository = await read_repository(
                client, api=intake.config.api_url, repo_full_name=repo, token=token
            )
            repository_id = repository.get("id")
            if type(repository_id) is not int or str(repository_id) != scope_id:
                # Renamed away or replaced: this scope is not this name now.
                logger.info("factory answer retries for %s deferred: scope moved", repo)
                continue
            await drain_answer_retries(
                sessionmaker,
                settings,
                intake.for_repository(
                    client,
                    repo_full_name=repo,
                    repository_id=repository_id,
                    token=static_token(token),
                ),
                installation_id=installation_id,
                client=client,
            )
        except Unavailable as exc:
            logger.info("factory answer retries for %s deferred: %s unavailable", repo, exc)
        except (GitHubAppError, GitHubInstallationRefused, ValueError):
            logger.info("factory answer retries for %s deferred: no installation", repo)


async def _reconcile_repository(
    sessionmaker: async_sessionmaker[AsyncSession],
    settings: Settings,
    client: httpx.AsyncClient,
    repo: str,
    now: datetime,
) -> int:
    registry = forges_registry(settings)
    intake = factory_tracker(registry)
    async with sessionmaker() as session:
        labels = sorted(await bound_labels(session, registry, GITHUB_CHANNEL_KIND, repo))
    if not labels:
        return 0
    installation_id, token = await run_in_threadpool(
        factory_credentials(registry).fresh_installation_token, repo, None
    )
    repository = await read_repository(
        client, api=intake.config.api_url, repo_full_name=repo, token=token
    )
    repository_id = repository.get("id")
    if type(repository_id) is not int or repository_id <= 0:
        raise Unavailable(f"/repos/{repo}")
    async with sessionmaker() as session:
        rule_labels = await _github_factory.rule_pickup_labels(
            session, repo, repository_id
        )
    if rule_labels:
        labels = sorted(set(labels) | rule_labels)
    admitted = 0
    for label in labels:
        tracker = intake.for_repository(
            client,
            repo_full_name=repo,
            repository_id=repository_id,
            token=static_token(token),
            label=label,
        )
        admitted += await _reconcile_label(
            sessionmaker, settings, client, tracker, installation_id, now, repository
        )
    await clear_holds(
        sessionmaker, tracker, scope_id=str(repository_id), scope_path=repo
    )
    return admitted


async def _reconcile_label(
    sessionmaker: async_sessionmaker[AsyncSession],
    settings: Settings,
    client: httpx.AsyncClient,
    tracker: GitHubTracker,
    installation_id: int,
    now: datetime,
    repository: dict[str, Any],
) -> int:
    """Admit the open issues carrying ``tracker.label`` that have no WorkItem.

    Each admission is confirmed with the pass's ``tracker`` and against its one
    ``repository`` read (#4361 decision 14); only the issue is re-read.
    """

    repo, repository_id, label = tracker.repo_full_name, tracker.repository_id, tracker.label
    issues, _etag = await tracker.labeled_open_issues(None)
    numbers = [
        issue["number"]
        for issue in issues or []
        if isinstance(issue, dict)
        and "pull_request" not in issue
        and type(issue.get("number")) is int
        and issue["number"] > 0
    ]
    if not numbers:
        return 0
    grace = timedelta(seconds=settings.factory_reconcile_grace_s)
    admitted = 0
    for number in numbers:
        try:
            events = await tracker.issue_events(number)
        except Unavailable:
            # One unreadable issue must not hold up the rest of the repository.
            continue
        event = last_label_event(events, label)
        if event is None or type(event.get("id")) is not int:
            continue
        labeled_at = parse_time(event.get("created_at"))
        if labeled_at is not None and labeled_at > now - grace:
            # A delivery may still be in flight; let it land first.
            continue
        notice = FactoryNotice(
            reconcile_delivery_id(tracker.issue(number), str(event["id"])),
            "issues",
            "labeled",
            "admit",
            installation_id,
            repository_id,
            repo,
            number,
            0,
            "",
            label_event_at=labeled_at,
            label=label,
            label_event_id=event["id"],
        )
        notice = factory_intake_notices.observe_label(notice, event, app_id=tracker.app_id)
        if notice.actor_refusal is not None:
            logger.info(
                "factory label actor refused %s#%d: %s", repo, number, notice.actor_refusal
            )
        if await _admit(sessionmaker, settings, client, notice, tracker, repository):
            admitted += 1
    return admitted


async def _admit(
    sessionmaker: async_sessionmaker[AsyncSession],
    settings: Settings,
    client: httpx.AsyncClient,
    notice: FactoryNotice,
    tracker: GitHubTracker,
    repository: dict[str, Any],
) -> bool:
    async with sessionmaker() as session:
        try:
            issue = github_factory.notice_issue(notice, forges_registry(settings))
            await github_factory.lock_issue(session, issue)
            verified = await github_factory.verify_polled(
                notice,
                settings=settings,
                client=client,
                tracker=tracker,
                repository=repository,
            )
            outcome = await github_factory.admit_notice(
                session, notice, settings, verified, client=client, reconcile_only=True
            )
        except (FeedbackUnavailable, FeedbackIgnored) as exc:
            await session.rollback()
            logger.info(
                "factory label reconcile skipped %s#%d: %s",
                notice.repo_full_name,
                notice.issue_number,
                exc.code,
            )
            if isinstance(exc, github_factory.AdmissionHeld):
                await post_hold(session, exc)
            return False
        await session.commit()
    await factory_intake_notices.sync_intake_notices(
        sessionmaker,
        settings,
        owner="label-reconcile",
        client=client,
    )
    if outcome.status != "factory_admitted":
        return False
    logger.warning(
        "factory label reconcile admitted %s#%d; its label delivery never arrived",
        notice.repo_full_name,
        notice.issue_number,
    )
    return True
