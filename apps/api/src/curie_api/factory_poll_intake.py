"""Poll GitHub for factory intake (#3745).

Polling is the default door. One pass lists labeled issues, mentions, and
review feedback for each bound repository, then admits through the same
verification the webhook uses. It does not write a delivery receipt.

A repository may serve several trigger labels, one per surface (#4361 decision
14). The pass still makes one repository read and mints one installation token
per repository, then lists open issues once per effective label under the ETag
key ``issues:<label>``. A repository with open WorkItems and no surface left is
walked for cancellation. If it also hosts another tracker's open pull requests
it is walked for review feedback too (conversation comments, review comments
and reviews on owned pull requests), but nothing serves it, so no issue intake
is listed or admitted there (#4910).

Cursors live in ``curie.factory_poll_cursors``, keyed by tracker scope. ``since`` moves only to the
newest timestamp on a page that was applied, because GitHub's ``since`` is
inclusive. An ETag is stored only after that apply. A 304 creates no work.
Two kinds of ETag key carry a comment the pass must read again instead:
``facts-retry:<id>`` (ADR 0280) and ``answer-retry:<id>``, an answer whose
authority or round could not be read yet (#5787); each is dropped once
settled. ``admission-hold:<issue>`` names a ticket whose hold comment may
stand (`factory_admission_hold`).

The pass holds ``pg_try_advisory_lock(3745, 187)`` on one connection. A
replica that does not get the lock makes no GitHub request.

List and conditional reads follow:
https://docs.github.com/en/rest/issues/issues#list-repository-issues
https://docs.github.com/en/rest/issues/events#list-issue-events
https://docs.github.com/en/rest/issues/comments#list-issue-comments-for-a-repository
https://docs.github.com/en/rest/pulls/comments#list-review-comments-in-a-repository
https://docs.github.com/en/rest/pulls/reviews#list-reviews-for-a-pull-request
https://docs.github.com/en/rest/using-the-rest-api/getting-started-with-the-rest-api#conditional-requests
"""

from __future__ import annotations

import asyncio
import logging
import uuid
from collections.abc import Awaitable, Callable, Iterable
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime
from typing import Any, Literal

import httpx
from curie_telemetry import record_metric
from sqlalchemy import desc, select, text
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from sqlalchemy.sql.elements import ColumnElement
from starlette.concurrency import run_in_threadpool

from curie_api.factory_label_reconcile import (
    bound_repositories,
    cancellable_github_item,
    open_work_item_repositories,
    parse_time,
    tracker_work_item_repositories,
)

from . import (
    factory_decision_github,
    factory_intake_notices,
    factory_notices,
    factory_questions,
    factory_rediscovery,
    factory_scheduled_intake,
    github_factory,
)
from .code_host_trust import code_host_verify
from .config import Settings
from .factory_admission_hold import clear_holds, post_hold
from .factory_facts import FACTS_DEADLINE_SECONDS
from .factory_facts_exchange import FactsExchange
from .factory_facts_schema import REQUEST_MARKER
from .forges.errors import ForgeError, NotFound, Unavailable
from .forges.github.binding import GITHUB_CHANNEL_KIND
from .forges.github.comments import static_token
from .forges.github.review_polling import (
    Cursor,
    admit_one_feedback,
    admit_review_comments,
    admit_reviews,
    advance,
    human_actor,
    open_pulls,
    read_pull,
    repository_payload,
    since_param,
    trailing_id,
)
from .forges.github.tracker import (
    GitHubTracker,
    label_names,
    last_event_of_kind,
    last_label_event,
    read_repository,
)
from .forges.github.transport import PollUnavailable
from .forges.hosts import factory_credentials, factory_tracker, repository_ref
from .forges.registry import forges_registry
from .forges.surfaces import bound_labels
from .forges.types import TrackerIssueRef
from .github_app import GitHubAppError, GitHubInstallationRefused
from .github_factory_events import FactoryNotice, is_voice_body, mentions_factory
from .github_review_events import FeedbackIgnored, FeedbackUnavailable
from .github_review_truth import VerifiedRepository
from .models import (
    ExecutionRequest,
    FactoryIntakeNotice,
    FactoryPollCursor,
    FactoryQuestionRound,
    FactoryStatusComment,
    SignalOccurrence,
    WorkItem,
)
from .repo_full_name import InvalidRepoFullName, normalize_repo_full_name, repo_url_path
from .signal_occurrences import (
    NO_SUB_RESULT,
    TRACKER_ISSUE_SELECTED,
    record_tracker_selection,
)
from .workspace_policy import repository_is_allowed

logger = logging.getLogger(__name__)

_LOCK = text("SELECT pg_try_advisory_lock(CAST(:classid AS integer), CAST(:objid AS integer))")
_UNLOCK = text("SELECT pg_advisory_unlock(CAST(:classid AS integer), CAST(:objid AS integer))")
_LOCK_ARGS = {"classid": 3745, "objid": 187}


REPOSITORY_CONCURRENCY = 10
ISSUE_CONCURRENCY = 10
# The cursor key prefix of an answer comment to read again (#5787).
ANSWER_RETRY = github_factory.ANSWER_RETRY
LABEL_PASS_AGE = "curie.factory.intake.label_pass.age_seconds"


@dataclass
class IntakeClock:
    time: Callable[[], float]
    wait: Callable[[float], Awaitable[None]]

    @classmethod
    def production(cls) -> IntakeClock:
        return cls(asyncio.get_running_loop().time, asyncio.sleep)


@dataclass
class Cadence:
    clock: IntakeClock
    interval: float
    due: float = 0.0
    next_repository: str | None = None
    next_scheduled: str | None = None
    last_clean: dict[str, float] = field(default_factory=dict)


async def run_forever(
    sessionmaker: async_sessionmaker[AsyncSession],
    settings: Settings,
    *,
    clock: IntakeClock | None = None,
) -> None:
    tracker = forges_registry(settings).github_tracker()
    if not settings.factory_enabled or settings.factory_intake != "poll" or tracker is None:
        return
    interval = tracker.config.poll_interval_s
    if interval <= 0:
        return
    cadence = Cadence(clock or IntakeClock.production(), interval)
    async with httpx.AsyncClient(
        timeout=settings.github_app_timeout_seconds, verify=code_host_verify(settings)
    ) as client:
        while True:
            cadence.due = cadence.clock.time() + interval
            try:
                await poll_once(sessionmaker, settings, client, cadence=cadence)
            except Exception:
                logger.exception("factory intake pass failed")
            await cadence.clock.wait(max(0.0, cadence.due - cadence.clock.time()))


async def _until_due(work: Awaitable[None], cadence: Cadence) -> None:
    task = asyncio.ensure_future(work)
    timer = asyncio.ensure_future(cadence.clock.wait(max(0.0, cadence.due - cadence.clock.time())))
    try:
        done, _ = await asyncio.wait((task, timer), return_when=asyncio.FIRST_COMPLETED)
        if task in done:
            await task
    finally:
        for pending in (task, timer):
            pending.cancel()
        await asyncio.gather(task, timer, return_exceptions=True)


def _engine(sessionmaker: async_sessionmaker[AsyncSession]) -> Any:
    bind = sessionmaker.kw.get("bind")
    if bind is not None:
        return bind
    raise RuntimeError("factory poll sessionmaker has no bind")


async def _label_already_admitted(
    sessionmaker: async_sessionmaker[AsyncSession],
    issue: TrackerIssueRef,
    event: dict[str, Any],
    installation_id: int,
    *,
    label: str,
    labels: set[str] | None,
    repository: dict[str, Any],
    agent_id: uuid.UUID | None,
    settings: Settings,
) -> tuple[bool, bool]:
    """Return prior admission and whether its unchanged selection is answered.

    Requests admitted through a webhook use the delivery id, not the timeline
    event id. Treating that same label as a new admission would cancel the
    live run. A later label event still readmits.
    """

    event_at = parse_time(event.get("created_at"))
    if event_at is None:
        return False, False
    async with sessionmaker() as session:
        item = await github_factory.work_item_for(session, issue)
        if (
            item is None
            or item.cancelled_at is not None
            or item.code_host_installation_id != installation_id
        ):
            return False, False
        latest = (
            await session.execute(
                select(
                    ExecutionRequest.id,
                    ExecutionRequest.created_at,
                    FactoryStatusComment.posted_at,
                )
                .outerjoin(
                    FactoryStatusComment,
                    FactoryStatusComment.execution_request_id == ExecutionRequest.id,
                )
                .where(ExecutionRequest.work_item_id == item.id)
                .order_by(desc(ExecutionRequest.sequence))
                .limit(1)
            )
        ).one_or_none()
        if latest is None or event_at > latest.created_at:
            return False, False
        if (
            latest.posted_at is None
            or agent_id != item.agent_id
            or item.trigger_label != label
            or labels is None
            or label not in labels
            or item.repository_path != repository.get("full_name")
            or item.repository_project_id != str(repository.get("id"))
            or item.base_resolved_request_id not in (None, latest.id)
        ):
            return True, False
        from .factory_base_reconcile import base_selection_unchanged

        return True, await base_selection_unchanged(
            session,
            item,
            labels=labels,
            default_branch=repository.get("default_branch"),
            settings=settings,
        )


class _PassPermissions:
    """One repository label pass's shared provider actor-permission reads.

    Every eligible already-answered issue in a pass may backfill its occurrence,
    but the provider permission is a property of the actor and repository. The
    first caller starts one task for the read and concurrent or later callers in
    the same pass await that task, so they share its result or failure and a
    provider outage does not retry serially inside the pass. Awaiting the task
    is a dependency the simulated cadence clock already recognizes. Each result
    is still only reused after the issue's own eligibility checks, and the next
    pass builds a new cache and retries.
    """

    def __init__(self) -> None:
        self._reads: dict[tuple[int, str], asyncio.Task[str | None]] = {}

    async def check(self, tracker: GitHubTracker, notice: FactoryNotice) -> str | None:
        key = (notice.sender_id, notice.sender_login)
        read = self._reads.get(key)
        if read is None:
            read = asyncio.create_task(tracker.label_permission(notice))
            self._reads[key] = read
        return await read


async def _selection_backfill_allowed(
    sessionmaker: async_sessionmaker[AsyncSession],
    tracker: GitHubTracker,
    notice: FactoryNotice,
    issue: TrackerIssueRef,
    permissions: _PassPermissions,
) -> bool:
    """Whether this unchanged canonical label event may backfill an occurrence.

    Records of a refusal (posted or not yet posted) always win over backfill.
    The WorkItem must carry the request admitted for this exact canonical
    timeline event, and the provider must still confirm the actor's repository
    write authority before the occurrence is inserted. A failed provider read
    lets the caller keep the already-answered replay outcome.
    """

    assert notice.label_event_id is not None
    async with sessionmaker() as session:
        stored = await session.scalar(
            select(SignalOccurrence.id).where(
                SignalOccurrence.signal_key == TRACKER_ISSUE_SELECTED,
                SignalOccurrence.source_system_kind == issue.kind,
                SignalOccurrence.source_host == issue.host,
                SignalOccurrence.resource_native_id == issue.scope_id,
                SignalOccurrence.subject_native_id == issue.issue_id,
                SignalOccurrence.provider_event_id == str(notice.label_event_id),
                SignalOccurrence.sub_result_key == NO_SUB_RESULT,
            )
        )
        if stored is not None:
            # Already recorded: no provider read and no rewrite on refresh.
            return False
        if (
            await session.scalar(
                select(FactoryIntakeNotice.id).where(
                    *factory_intake_notices.event_key(issue, notice.label_event_id)
                )
            )
            is not None
        ):
            return False
        item = await github_factory.work_item_for(session, issue)
        request = await session.get(ExecutionRequest, notice.request_id)
        if item is None or request is None or request.work_item_id != item.id:
            return False
    if notice.actor_refusal is not None:
        return False
    return await permissions.check(tracker, notice) is None


async def poll_once(
    sessionmaker: async_sessionmaker[AsyncSession],
    settings: Settings,
    client: httpx.AsyncClient,
    *,
    cadence: Cadence | None = None,
) -> None:
    """One locked poll pass. Returns without a GitHub read when the lock is held."""

    engine = _engine(sessionmaker)
    async with engine.connect() as connection:
        locked = (await connection.execute(_LOCK, _LOCK_ARGS)).scalar()
        await connection.commit()
        if not locked:
            return
        try:
            await _poll_locked(sessionmaker, settings, client, cadence=cadence)
        finally:
            await connection.execute(_UNLOCK, _LOCK_ARGS)
            await connection.commit()


async def _poll_locked(
    sessionmaker: async_sessionmaker[AsyncSession],
    settings: Settings,
    client: httpx.AsyncClient,
    *,
    cadence: Cadence | None,
) -> None:
    async with sessionmaker() as session:
        bound = await bound_repositories(session)
        open_items = await open_work_item_repositories(session)
        tracker_items = await tracker_work_item_repositories(session)
        scheduled_owed = await factory_scheduled_intake.scheduled_repositories(session, settings)
    served: dict[str, bool] = {}
    for repository, serves in [*((r, True) for r in bound), *((r, False) for r in open_items)]:
        try:
            repo = normalize_repo_full_name(repository)
        except InvalidRepoFullName:
            continue
        served[repo] = served.get(repo, False) or serves
    # Repositories that host another tracker's open pull requests are walked
    # for review feedback (#4358 plan D10); their intake is that tracker's pass.
    feedback_only: set[str] = set()
    for repository in tracker_items:
        try:
            repo = normalize_repo_full_name(repository)
        except InvalidRepoFullName:
            continue
        feedback_only.add(repo)
        served.setdefault(repo, False)
    # A repository still owing scheduled work keeps its pass with no binding
    # or WorkItem left, so every scheduled row settles (#6065).
    for repository in scheduled_owed:
        try:
            repo = normalize_repo_full_name(repository)
        except InvalidRepoFullName:
            continue
        served.setdefault(repo, False)
    clock = cadence.clock if cadence else IntakeClock.production()
    last_clean = cadence.last_clean if cadence else {}
    limit = asyncio.Semaphore(REPOSITORY_CONCURRENCY)
    traffic: dict[str, Callable[[], Awaitable[None]]] = {}
    scheduled: dict[str, Callable[[], Awaitable[None]]] = {}

    async def labels(repo: str, serves: bool) -> None:
        if not repository_is_allowed(repo, settings.github_repo_allowlist):
            return
        last_clean.setdefault(repo, clock.time())
        clean = False
        async with limit:
            try:
                traffic[repo], clean, step = await _poll_repository(
                    sessionmaker,
                    settings,
                    client,
                    repo,
                    serves=serves,
                    feedback=serves or repo in feedback_only,
                )
                if step is not None:
                    scheduled[repo] = step
            except (
                Unavailable,
                PollUnavailable,
                FeedbackUnavailable,
                GitHubAppError,
                GitHubInstallationRefused,
                ValueError,
            ):
                logger.info("factory poll for %s deferred", repo)
            finally:
                record_metric(
                    LABEL_PASS_AGE,
                    max(0.0, clock.time() - last_clean[repo]),
                    attributes={"repository": repo},
                )
                if clean:
                    last_clean[repo] = clock.time()

    async with asyncio.TaskGroup() as tasks:
        for repo, serves in served.items():
            tasks.create_task(labels(repo, serves))
    order = [repo for repo in served if repo in traffic]
    if cadence and cadence.next_repository in order:
        start = order.index(cadence.next_repository)
        order = order[start:] + order[:start]
    for index, repo in enumerate(order):
        if cadence:
            cadence.next_repository = order[(index + 1) % len(order)]
            if clock.time() >= cadence.due:
                break
        try:
            if cadence:
                await _until_due(traffic[repo](), cadence)
            else:
                await traffic[repo]()
        except (
            Unavailable,
            PollUnavailable,
            FeedbackUnavailable,
            GitHubAppError,
            GitHubInstallationRefused,
            ValueError,
        ):
            logger.info("factory feedback for %s deferred", repo)
        if cadence:
            if clock.time() >= cadence.due:
                break
            cadence.next_repository = order[(index + 1) % len(order)]
    await _poll_scheduled(scheduled, cadence)


async def _poll_scheduled(
    steps: dict[str, Callable[[], Awaitable[None]]], cadence: Cadence | None
) -> None:
    """Scheduled CI intake, after every repository's ordinary pass (#6065).

    It takes only what is left of the pass budget, starting where the last
    pass stopped; a failure or an overrun ends that repository's step alone.
    """

    order = list(steps)
    if cadence and cadence.next_scheduled in order:
        start = order.index(cadence.next_scheduled)
        order = order[start:] + order[:start]
    for index, repo in enumerate(order):
        if cadence:
            cadence.next_scheduled = repo
            if cadence.clock.time() >= cadence.due:
                logger.info(
                    "factory scheduled intake deferred for %s repositories: pass budget spent",
                    len(order) - index,
                )
                return
        try:
            if cadence:
                await _until_due(steps[repo](), cadence)
            else:
                await steps[repo]()
        except Exception:
            logger.exception("factory scheduled intake for %s failed", repo)
        if cadence:
            cadence.next_scheduled = order[(index + 1) % len(order)]


async def _poll_repository(
    sessionmaker: async_sessionmaker[AsyncSession],
    settings: Settings,
    client: httpx.AsyncClient,
    repo: str,
    *,
    serves: bool,
    feedback: bool,
) -> tuple[Callable[[], Awaitable[None]], bool, Callable[[], Awaitable[None]] | None]:
    """One repository's pass, plus its scheduled CI step when a configured
    source names it (run by the caller after every repository's pass).
    ``serves`` is False for a repository no surface binds any more: it gets
    the cancellation pass alone, plus the review feedback pass when
    ``feedback`` (it hosts another tracker's open pull requests, #4358 plan
    D10). Feedback includes pull request conversation
    comments; issue mentions are admitted only when ``serves`` (#4910)."""

    now = datetime.now(UTC)
    registry = forges_registry(settings)
    intake = factory_tracker(registry)
    async with sessionmaker() as session:
        labels = (
            sorted(await bound_labels(session, registry, GITHUB_CHANNEL_KIND, repo))
            if serves
            else []
        )
    installation_id, token = await run_in_threadpool(
        factory_credentials(registry).fresh_installation_token, repo, None
    )
    api = intake.config.api_url.rstrip("/")
    repo_path = f"/repos/{repo_url_path(repo)}"
    repository = await read_repository(client, api=api, repo_full_name=repo, token=token)
    repository_id = repository.get("id")
    if type(repository_id) is not int or repository_id <= 0:
        raise Unavailable(repo_path)
    if not isinstance(repository.get("full_name"), str):
        raise Unavailable(repo_path)
    scheduled: Callable[[], Awaitable[None]] | None = None
    if factory_scheduled_intake.sources_for(settings, repository_id):
        # A configured scheduled source names this repository by its id
        # (#6065): its step reuses this pass's token, client and read.
        async def scheduled_step() -> None:
            await factory_scheduled_intake.poll_scheduled(
                sessionmaker,
                settings,
                client,
                repo=repo,
                api=api,
                token=token,
                installation_id=installation_id,
                repository=repository,
            )

        scheduled = scheduled_step
    # Review feedback reuses this pass's installation check and repository
    # read; each piece still reads its pull request and author permission.
    verified = VerifiedRepository(api, token, installation_id, repository)
    tracker = intake.for_repository(
        client,
        repo_full_name=repo,
        repository_id=repository_id,
        token=static_token(token),
    )
    # The cursor belongs to the tracker scope, the repository's immutable id,
    # so a rename keeps it (ADR 0197).
    scope = _Scope(tracker.kind, tracker.host, str(repository_id), repo)
    cursor = await _load_cursor(sessionmaker, scope)
    # The single-label key a release before #4361 kept, and the keys of labels
    # no surface binds now, are dropped; the next listing is unconditional.
    for key in list(cursor.etags):
        if key == "issues" or (key.startswith("issues:") and key[7:] not in labels):
            del cursor.etags[key]
    publications = factory_rediscovery.PassPublications()
    issues = asyncio.Semaphore(ISSUE_CONCURRENCY)
    clean = True
    for label in labels:
        clean = (
            await _admit_labeled(
                sessionmaker,
                settings,
                client,
                cursor,
                intake.for_repository(
                    client,
                    repo_full_name=repo,
                    repository_id=repository_id,
                    token=static_token(token),
                    label=label,
                ),
                installation_id=installation_id,
                repository=repository,
                publications=publications,
                verified_repository=verified,
                limit=issues,
            )
            and clean
        )
    await _save_cursor(sessionmaker, scope, cursor, labels=True)
    await clear_holds(sessionmaker, tracker, scope_id=scope.scope_id, scope_path=repo)

    async def traffic() -> None:
        try:
            await _poll_traffic(
                sessionmaker,
                settings,
                client,
                cursor,
                tracker,
                now=now,
                api=api,
                token=token,
                repo=repo,
                repo_path=repo_path,
                repository_id=repository_id,
                installation_id=installation_id,
                repository=repository,
                verified=verified,
                serves=serves,
                feedback=feedback,
            )
        finally:
            await _save_cursor(sessionmaker, scope, cursor, labels=False)

    return traffic, clean, scheduled


async def _poll_traffic(
    sessionmaker: async_sessionmaker[AsyncSession],
    settings: Settings,
    client: httpx.AsyncClient,
    cursor: Cursor,
    tracker: GitHubTracker,
    *,
    now: datetime,
    api: str,
    token: str,
    repo: str,
    repo_path: str,
    repository_id: int,
    installation_id: int,
    repository: dict[str, Any],
    verified: VerifiedRepository,
    serves: bool,
    feedback: bool,
) -> None:
    # An issue whose question is open is cancelled only after this pass has
    # judged its comments as answers: a close or label removal found with an
    # answer in the same pass refuses that answer as such (``ticket_closed``,
    # ``trigger_label_absent``), as when the answer is read first (#5787
    # criterion 4), instead of the cancellation deleting its round unseen.
    # Every decision comment of this repository still owed is delivered first
    # (ADR 0299); a failure leaves it owed for the next pass.
    await factory_decision_github.reconcile_decisions(
        sessionmaker,
        settings,
        client,
        repository_ref(settings, path=repo, project_id=repository_id),
        tracker=tracker,
    )
    answering = (
        await _answering_issue_numbers(sessionmaker, tracker) if serves and feedback else set()
    )
    deferred = await _cancel_stale(
        sessionmaker,
        settings,
        client,
        cursor,
        tracker,
        installation_id=installation_id,
        repository=repository,
        defer=answering,
    )
    if not feedback:
        return
    try:
        await _admit_mentions(
            sessionmaker,
            settings,
            client,
            cursor,
            tracker,
            now=now,
            api=api,
            token=token,
            repo_path=repo_path,
            installation_id=installation_id,
            repository=repository,
            verified=verified,
            serves=serves,
        )
    finally:
        if deferred:
            await _cancel_stale(
                sessionmaker,
                settings,
                client,
                cursor,
                tracker,
                installation_id=installation_id,
                repository=repository,
                only=deferred,
            )
    owned = await open_pulls(
        sessionmaker, repository_ref(settings, path=repo, project_id=repository_id)
    )
    await admit_review_comments(
        sessionmaker,
        settings,
        client,
        cursor,
        now=now,
        api=api,
        token=token,
        repo=repo,
        repo_path=repo_path,
        repository_id=repository_id,
        installation_id=installation_id,
        owned=owned,
        verified=verified,
    )
    await admit_reviews(
        sessionmaker,
        settings,
        client,
        cursor,
        api=api,
        token=token,
        repo=repo,
        repo_path=repo_path,
        repository_id=repository_id,
        installation_id=installation_id,
        owned=owned,
        verified=verified,
    )


async def _admit_labeled(
    sessionmaker: async_sessionmaker[AsyncSession],
    settings: Settings,
    client: httpx.AsyncClient,
    cursor: Cursor,
    tracker: GitHubTracker,
    *,
    installation_id: int,
    repository: dict[str, Any],
    publications: factory_rediscovery.PassPublications,
    verified_repository: VerifiedRepository,
    limit: asyncio.Semaphore,
) -> bool:
    label = tracker.label
    key = f"issues:{label}"
    repo, repository_id = tracker.repo_full_name, tracker.repository_id
    listed, etag = await tracker.labeled_open_issues(cursor.etags.get(key))
    if listed is None:
        return True
    async with sessionmaker() as session:
        bindings = await bound_labels(session, forges_registry(settings), GITHUB_CHANNEL_KIND, repo)
        matches = bindings.get(label, [])
        agent_id = matches[0].agent_id if len(matches) == 1 else None

    held: set[int] = set()
    permissions = _PassPermissions()

    async def admit(issue: Any) -> bool:
        if not isinstance(issue, dict) or "pull_request" in issue:
            return True
        number = issue.get("number")
        if type(number) is not int or number <= 0:
            return True
        async with limit:
            return await apply(number, label_names(issue))

    async def apply(number: int, labels: set[str] | None) -> bool:
        try:
            events = await tracker.issue_events(number)
            event = last_label_event(events, label)
            if event is None:
                raise FeedbackUnavailable("label_events_unavailable")
            notice = FactoryNotice(
                uuid.uuid4(),
                "issues",
                "labeled",
                "admit",
                installation_id,
                repository_id,
                repo,
                number,
                0,
                "",
                label_event_at=parse_time(event.get("created_at")),
                label=label,
            )
            notice = factory_intake_notices.observe_label(notice, event, app_id=tracker.app_id)
            assert notice.label_event_id is not None
            if notice.actor_refusal is not None:
                logger.info(
                    "factory label actor refused %s#%d: %s", repo, number, notice.actor_refusal
                )
            async with sessionmaker() as session:
                answered = await session.scalar(
                    select(FactoryIntakeNotice.posted_at).where(
                        *factory_intake_notices.event_key(
                            tracker.issue(number), notice.label_event_id
                        )
                    )
                )
            if answered is not None:
                return True
            admitted, unchanged = await _label_already_admitted(
                sessionmaker,
                tracker.issue(number),
                event,
                installation_id,
                label=label,
                labels=labels,
                repository=repository,
                agent_id=agent_id,
                settings=settings,
            )
            if unchanged and notice.actor_refusal is None:
                # The event is already answered and its canonical timeline
                # event id is unchanged. Backfill the normalized occurrence
                # only after the terminal replay checks above, only when the
                # WorkItem holds this event's own request and the provider
                # confirms actor write authority. A backfill failure never
                # turns the answered event into a retry or a new admission.
                try:
                    issue = tracker.issue(number)
                    if await _selection_backfill_allowed(
                        sessionmaker, tracker, notice, issue, permissions
                    ):
                        issue_url: str | None
                        try:
                            issue_url = tracker.issue_url(issue)
                        except ForgeError:
                            issue_url = None
                        async with sessionmaker() as session:
                            await record_tracker_selection(
                                session,
                                issue=issue,
                                label=label,
                                provider_event_id=str(notice.label_event_id),
                                occurred_at=notice.label_event_at,
                                actor_id=(
                                    str(notice.sender_id) if notice.sender_id > 0 else None
                                ),
                                actor_login=notice.sender_login or None,
                                issue_url=issue_url,
                                connection_provenance={
                                    "tracker_kind": tracker.kind,
                                    "tracker_host": tracker.host,
                                    "repository_id": repository_id,
                                    "repository_path": repo,
                                    "code_host_installation_id": installation_id,
                                    "repository_head_default_branch": repository.get(
                                        "default_branch"
                                    ),
                                },
                            )
                except Exception:  # noqa: BLE001 - keep the answered outcome, retry later
                    logger.exception(
                        "factory labeled issue poll for %s issue %s occurrence backfill failed",
                        repo,
                        number,
                    )
                    # Do not save this listing's ETag: the same unchanged issue
                    # must be listed again so the missing occurrence can be
                    # backfilled once the provider read succeeds.
                    return False
                return True
            if admitted:
                # Reconcile an observed base edit on the existing work item.
                notice = replace(notice, previously_admitted=True)
            await _apply_notice(
                sessionmaker,
                settings,
                client,
                notice,
                tracker,
                repository,
                publications=publications,
                verified_repository=verified_repository,
            )
        except github_factory.AdmissionHeld:
            # Judged, not deferred: the label pass is still clean.
            held.add(number)
            return True
        except (Unavailable, FeedbackUnavailable, FeedbackIgnored):
            logger.info("factory labeled issue poll for %s issue %s deferred", repo, number)
            return False
        return True

    async with asyncio.TaskGroup() as group:
        tasks = [group.create_task(admit(issue)) for issue in listed]
    clean = all(task.result() for task in tasks)
    if held:
        # No 304 may hide a held ticket: the next pass lists and judges it again.
        cursor.etags.pop(key, None)
    elif etag and clean:
        cursor.etags[key] = etag

    return clean


async def _cancel_stale(
    sessionmaker: async_sessionmaker[AsyncSession],
    settings: Settings,
    client: httpx.AsyncClient,
    cursor: Cursor,
    tracker: GitHubTracker,
    *,
    installation_id: int,
    repository: dict[str, Any],
    defer: set[int] | None = None,
    only: set[int] | None = None,
) -> set[int]:
    """Cancel each watched WorkItem whose issue a person closed or unlabeled.

    An issue in ``defer`` found closed or unlabeled is left for a later call
    and returned; ``only`` limits the pass to those issues. Its ETag is never
    kept, so the later call reads it in full.
    """

    repo, repository_id = tracker.repo_full_name, tracker.repository_id
    registry = forges_registry(settings)
    deferred: set[int] = set()
    async with sessionmaker() as session:
        items = list(
            await session.scalars(
                select(WorkItem).where(
                    *_in_scope(tracker),
                    cancellable_github_item(),
                )
            )
        )
        kickoff = await github_factory.kickoff_work_items(session, [item.id for item in items])
        # Each WorkItem against the label that admitted it (#4361 decision 10).
        # A Slack kickoff's WorkItem has none (#5380): it is watched for its
        # issue closing alone, so no label removal, earlier or later, cancels it.
        watched: dict[int, tuple[str | None, bool]] = {}
        for item in items:
            label = github_factory.admitting_label(registry, item, kickoff_items=kickoff)
            if label is not None or item.id in kickoff:
                watched[int(item.tracker_issue_id)] = (label, item.cancelled_at is not None)
    keys = {_etag_key(number, label) for number, (label, _) in watched.items()}
    if only is None:
        for key in list(cursor.etags):
            if key.startswith("issue:") and key not in keys:
                del cursor.etags[key]
    for number in sorted(watched):
        if only is not None and number not in only:
            continue
        label, cancelled = watched[number]
        key = _etag_key(number, label)
        try:
            issue, etag = await tracker.conditional_issue(number, cursor.etags.get(key))
            if issue is None or "pull_request" in issue:
                continue
            names = label_names(issue)
            if names is None or issue.get("state") not in {"open", "closed"}:
                raise Unavailable(f"issue {number}")
            if issue.get("state") == "closed":
                action, kind = "closed", "closed"
            elif not cancelled and label is not None and label not in names:
                action, kind = "unlabeled", "unlabeled"
            else:
                if etag:
                    cursor.etags[key] = etag
                continue
            # Retry cancellation authority on every pass until it succeeds.
            # A cached issue must not hide a later permission or event repair.
            cursor.etags.pop(key, None)
            if defer is not None and number in defer:
                deferred.add(number)
                continue
            events = await tracker.issue_events(number)
            event = last_event_of_kind(events, kind, label=label if kind == "unlabeled" else None)
            if event is None:
                continue
            sender = human_actor(event)
            if sender is None:
                continue
            sender_id, sender_login = sender
            notice = FactoryNotice(
                uuid.uuid4(),
                "issues",
                action,
                "cancel",
                installation_id,
                repository_id,
                repo,
                number,
                sender_id,
                sender_login,
                label_event_at=None,
                label=label,
            )
            await _apply_notice(sessionmaker, settings, client, notice, tracker, repository)
        except (Unavailable, FeedbackUnavailable, FeedbackIgnored):
            logger.info("factory stale issue poll for %s issue %s deferred", repo, number)
    return deferred


def _etag_key(number: int, label: str | None) -> str:
    """The ETag key of one watched issue; a kickoff's carries no label (#5380)."""

    return f"issue:{number}" if label is None else f"issue:{number}:{label}"


def _in_scope(tracker: GitHubTracker) -> tuple[ColumnElement[bool], ...]:
    """The WorkItems keyed under this tracker's scope (its repository id)."""

    return (
        WorkItem.tracker_kind == tracker.kind,
        WorkItem.tracker_host == tracker.host,
        WorkItem.tracker_scope_id == str(tracker.repository_id),
    )


async def _issue_numbers(
    sessionmaker: async_sessionmaker[AsyncSession], tracker: GitHubTracker
) -> set[int]:
    async with sessionmaker() as session:
        rows = await session.scalars(select(WorkItem.tracker_issue_id).where(*_in_scope(tracker)))
    return {int(number) for number in rows}


async def _answering_issue_numbers(
    sessionmaker: async_sessionmaker[AsyncSession], tracker: GitHubTracker
) -> set[int]:
    """Issues whose WorkItem has a question round a comment can answer (#5787):
    ``outstanding``, ``answered``, or ``posting`` (its comment may already be
    on the ticket). One query per pass."""

    async with sessionmaker() as session:
        rows = await session.scalars(
            select(WorkItem.tracker_issue_id)
            .join(FactoryQuestionRound, FactoryQuestionRound.work_item_id == WorkItem.id)
            .where(
                *_in_scope(tracker),
                FactoryQuestionRound.state.in_(
                    (
                        factory_questions.POSTING,
                        factory_questions.OUTSTANDING,
                        factory_questions.ANSWERED,
                    )
                ),
            )
        )
    return {int(number) for number in rows}


def _answer_notice(
    comment: dict[str, Any],
    tracker: GitHubTracker,
    *,
    installation_id: int,
    mention: bool,
) -> FactoryNotice | None:
    """The notice a listed or re-read issue comment makes for the answer
    intake, or None when it names no issue comment. Its sender is only a
    claim; `github_factory.admit_answer_notice` judges the comment itself."""

    comment_id = comment.get("id")
    number = trailing_id(comment.get("issue_url"))
    if type(comment_id) is not int or comment_id <= 0 or number is None:
        return None
    sender_id, sender_login = human_actor({"user": comment.get("user")}) or (0, "")
    body = comment.get("body")
    return FactoryNotice(
        uuid.uuid4(),
        "issue_comment",
        "created",
        "mention" if mention else "comment",
        installation_id,
        tracker.repository_id,
        tracker.repo_full_name,
        number,
        sender_id,
        sender_login,
        label_event_at=None,
        comment_id=comment_id,
        comment_body=body if isinstance(body, str) else None,
    )


async def _admit_decision(
    sessionmaker: async_sessionmaker[AsyncSession],
    settings: Settings,
    client: httpx.AsyncClient,
    tracker: GitHubTracker,
    comment: dict[str, Any],
    *,
    repository_id: int,
    defer: bool = True,
) -> bool:
    """Offer one listed or re-read issue comment to the decision reply intake
    (ADR 0299). True when it was decided as a decision reply, False when it is
    not one. A reply that cannot be decided yet is kept under an
    ``answer-retry:`` key when ``defer`` (the listing), and raises
    `FeedbackUnavailable` otherwise (the retry, which keeps its key)."""

    comment_id = comment.get("id")
    number = trailing_id(comment.get("issue_url"))
    if type(comment_id) is not int or comment_id <= 0 or number is None:
        return False
    claimed = human_actor({"user": comment.get("user")})
    try:
        result = await factory_decision_github.admit_decision_reply(
            sessionmaker,
            settings,
            client,
            issue=tracker.issue(number),
            comment_id=comment_id,
            claimed_body=comment.get("body"),
            claimed_author_id=None if claimed is None else claimed[0],
            tracker=tracker,
        )
    except (ForgeError, FeedbackUnavailable):
        if not defer:
            raise
        async with sessionmaker() as session:
            await github_factory.add_answer_retry(
                session,
                kind=tracker.kind,
                host=tracker.host,
                scope_id=str(repository_id),
                scope_path=tracker.repo_full_name,
                comment_id=comment_id,
            )
            await session.commit()
        logger.info("factory decision reply deferred comment=%s", comment_id)
        return True
    return result is not None


async def _admit_answer(
    sessionmaker: async_sessionmaker[AsyncSession],
    settings: Settings,
    tracker: GitHubTracker,
    notice: FactoryNotice,
    comment: dict[str, Any],
) -> bool:
    """Run one comment through the shared answer intake under its issue lock.

    True when it was handled as an answer (admitted, a replay, or refused),
    False when it is not one and today's mention rules apply. Raises
    `FeedbackUnavailable` when the answer cannot be decided yet; nothing is
    written then.
    """

    async with sessionmaker() as session:
        try:
            await github_factory.lock_issue(
                session, github_factory.notice_issue(notice, forges_registry(settings))
            )
            result = await github_factory.admit_answer_notice(
                session, settings, tracker, notice, comment
            )
        except FeedbackUnavailable:
            await session.rollback()
            raise
        except FeedbackIgnored as exc:
            await session.rollback()
            logger.info("factory answer ignored reason=%s comment=%s", exc.code, notice.comment_id)
            return True
        except BaseException:
            await session.rollback()
            raise
        await session.commit()
    return result is not None


RetryResult = Literal["handled", "settled", "deferred"]


async def retry_answers(
    sessionmaker: async_sessionmaker[AsyncSession],
    settings: Settings,
    tracker: GitHubTracker,
    *,
    installation_id: int,
    comment_ids: Iterable[int],
    client: httpx.AsyncClient | None = None,
) -> dict[int, RetryResult]:
    """Read each deferred answer comment again and offer it to the answer
    intake (#5787); the one retry rule of the poll pass and of the webhook
    mode reconciler.

    ``handled``: decided as an answer (admitted, a replay or refused);
    ``settled``: gone, or not an answer (its round ended, or its body is now a
    facts request), so the key goes and a listing may still apply the mention
    or facts rules to it; ``deferred``: still undecidable, the key stays.

    A decision reply (ADR 0299) shares the key and is decided first; it needs
    ``client`` for its authority check, so without one it stays ``deferred``.
    """

    results: dict[int, RetryResult] = {}
    for comment_id in comment_ids:
        try:
            value = await tracker.issue_comment(comment_id)
            if settings.factory_voice_enabled and is_voice_body(
                value.get("body"), tracker.mention, await tracker.app_slug()
            ):
                results[comment_id] = "settled"
                continue
            number = trailing_id(value.get("issue_url"))
            if number is not None and await factory_decision_github.is_decision_reply(
                sessionmaker, tracker.issue(number), value.get("body")
            ):
                if client is None:
                    results[comment_id] = "deferred"
                    continue
                if await _admit_decision(
                    sessionmaker,
                    settings,
                    client,
                    tracker,
                    value,
                    repository_id=tracker.repository_id,
                    defer=False,
                ):
                    results[comment_id] = "handled"
                    continue
            notice = _answer_notice(value, tracker, installation_id=installation_id, mention=False)
            handled = notice is not None and await _admit_answer(
                sessionmaker, settings, tracker, notice, value
            )
        except NotFound:
            results[comment_id] = "settled"
        except (ForgeError, FeedbackUnavailable):
            logger.info("factory answer deferred comment=%s", comment_id)
            results[comment_id] = "deferred"
        else:
            results[comment_id] = "handled" if handled else "settled"
    return results


async def drain_answer_retries(
    sessionmaker: async_sessionmaker[AsyncSession],
    settings: Settings,
    tracker: GitHubTracker,
    *,
    installation_id: int,
    serves: bool = True,
    client: httpx.AsyncClient | None = None,
) -> set[int]:
    """Retry the ``answer-retry:`` keys of ``tracker``'s scope (#5787) and
    return the comment ids decided as answers.

    The poll pass calls this before its listing; in webhook mode, where the
    webhook records the keys (a 503 GitHub never redelivers), the work item
    reconciler does. The keys are read from the row as it is now, and each
    settled key is removed on its own (jsonb ``-``), never by rewriting the
    cursor, so a key a webhook adds meanwhile is kept. A repository no surface
    serves drops its keys unread.
    """

    scope = (tracker.kind, tracker.host, str(tracker.repository_id))
    async with sessionmaker() as session:
        row = await session.get(FactoryPollCursor, scope)
        etags = row.etags if row is not None and isinstance(row.etags, dict) else {}
    keys = {
        key: trailing_id(key.replace(":", "/")) for key in etags if key.startswith(ANSWER_RETRY)
    }
    results = (
        await retry_answers(
            sessionmaker,
            settings,
            tracker,
            installation_id=installation_id,
            comment_ids=[comment_id for comment_id in keys.values() if comment_id is not None],
            client=client,
        )
        if serves
        else {}
    )
    handled = {comment_id for comment_id, result in results.items() if result == "handled"}
    done = [
        key
        for key, comment_id in keys.items()
        if comment_id is None or results.get(comment_id) != "deferred"
    ]
    if not done:
        return handled
    async with sessionmaker() as session:
        for key in done:
            await github_factory.drop_cursor_key(
                session, key, kind=scope[0], host=scope[1], scope_id=scope[2]
            )
        await session.commit()
    return handled


async def _written_before_label(
    sessionmaker: async_sessionmaker[AsyncSession],
    settings: Settings,
    tracker: GitHubTracker,
    number: int,
    comment: dict[str, Any],
) -> bool:
    """Whether a mention is older than the label that started the issue's work.

    One pass admits a new label before it reads the comments, so a mention
    written just before the label finds a WorkItem. The run reads that comment
    with the ticket; it asks for no revision. The label's history is read only
    for a comment older than the WorkItem. An edited comment counts from its
    edit. A WorkItem that no label started is compared with its own start.
    """

    written = parse_time(comment.get("updated_at")) or parse_time(comment.get("created_at"))
    async with sessionmaker() as session:
        item = await session.scalar(
            select(WorkItem).where(*_in_scope(tracker), WorkItem.tracker_issue_id == str(number))
        )
        if item is None or written is None or written >= item.created_at:
            return False
        kickoff = await github_factory.kickoff_work_items(session, [item.id])
        label = github_factory.admitting_label(
            forges_registry(settings), item, kickoff_items=kickoff
        )
    if label is None:
        return True
    earlier = [
        event
        for event in await tracker.issue_events(number)
        if isinstance(event, dict)
        and (at := parse_time(event.get("created_at"))) is not None
        and at <= written
    ]
    added = last_event_of_kind(earlier, "labeled", label=label)
    removed = last_event_of_kind(earlier, "unlabeled", label=label)
    if added is None:
        return True
    return removed is not None and earlier.index(removed) > earlier.index(added)


def _edited(comment: dict[str, Any], threshold: datetime | None) -> bool:
    """Whether a listed comment has been edited, so it is never an answer.

    The webhook refuses an edit as ``unsupported_action`` and decides a
    comment only from its ``created`` delivery, so the poll pass refuses any
    comment whose listing already shows an ``updated_at`` later than its
    ``created_at``: one edited before a pass first saw it (a facts request
    edited into plain text, say) is no more an answer than one edited after.
    A reply posted in the threshold's own second, never edited, is new. A
    comment created before the threshold is listed only for a newer
    ``updated_at`` and is an edit too.
    """

    created = parse_time(comment.get("created_at"))
    if created is None:
        return False
    updated = parse_time(comment.get("updated_at"))
    if updated is not None and updated > created:
        return True
    return threshold is not None and created < threshold


async def _admit_mentions(
    sessionmaker: async_sessionmaker[AsyncSession],
    settings: Settings,
    client: httpx.AsyncClient,
    cursor: Cursor,
    tracker: GitHubTracker,
    *,
    now: datetime,
    api: str,
    token: str,
    repo_path: str,
    installation_id: int,
    repository: dict[str, Any],
    verified: VerifiedRepository,
    serves: bool,
) -> None:
    """Walk issue comments since the cursor. A comment on an owned open pull
    request is review feedback, read wherever ``feedback`` is (#4910); a
    mention on a factory issue is intake, read only where a surface serves the
    repository, and so is any comment on an issue whose question is open,
    which is offered to the answer intake first (#5787)."""

    repo, repository_id = tracker.repo_full_name, tracker.repository_id
    facts = FactsExchange(sessionmaker, settings, tracker.facts)
    if serves:
        await facts.recover_owed()
    retried: set[int] = set()
    for key in list(cursor.etags):
        if not key.startswith("facts-retry:"):
            continue
        retry_id = trailing_id(key.replace(":", "/"))
        if retry_id is None:
            cursor.etags.pop(key, None)
            continue
        retried.add(retry_id)
        try:
            async with asyncio.timeout(FACTS_DEADLINE_SECONDS):
                comment = await tracker.read_comment(retry_id)
                if not await facts.observe(comment, serves=serves):
                    retried.discard(retry_id)
        except NotFound:
            cursor.etags.pop(key, None)
        except Exception:  # noqa: BLE001 - retry one facts comment without replaying feedback
            logger.info("factory facts observation deferred reason=unreadable")
        else:
            cursor.etags.pop(key, None)
    # A comment decided as an answer here is not decided again by the listing.
    retried |= await drain_answer_retries(
        sessionmaker,
        settings,
        tracker,
        installation_id=installation_id,
        serves=serves,
        client=client,
    )
    since = since_param(cursor.comments_since, now)
    listed, etag = await tracker.issue_comments_since(since, cursor.etags.get("issue-comments"))
    threshold = parse_time(since)
    if listed is None:
        await facts.deliver_owed()
        return
    factory_issues = await _issue_numbers(sessionmaker, tracker) if serves else set()
    answering = await _answering_issue_numbers(sessionmaker, tracker) if serves else set()
    deciding = await factory_decision_github.decision_issue_numbers(sessionmaker, tracker)
    owned_pulls = set(
        await open_pulls(
            sessionmaker, repository_ref(settings, path=repo, project_id=repository_id)
        )
    )
    app_slug = await tracker.app_slug()
    factory_conversations = factory_issues | owned_pulls
    for comment in listed:
        if not isinstance(comment, dict):
            continue
        body = comment.get("body")
        answer_on = trailing_id(comment.get("issue_url"))
        if comment.get("id") in retried or (
            settings.factory_voice_enabled
            and answer_on in factory_conversations
            and is_voice_body(body, tracker.mention, app_slug)
        ):
            continue
        if answer_on in deciding and answer_on not in owned_pulls:
            # A decision reply is decided whatever the question round and the
            # trigger label (ADR 0299); any other comment goes on unchanged.
            decided = await _admit_decision(
                sessionmaker, settings, client, tracker, comment, repository_id=repository_id
            )
            if decided:
                continue
        if (
            isinstance(body, str)
            and REQUEST_MARKER in body
            and trailing_id(comment.get("issue_url")) not in owned_pulls
        ):
            try:
                if await facts.observe(tracker.facts_comment(comment), serves=serves):
                    continue
            except (Unavailable, FeedbackUnavailable):
                comment_id = comment.get("id")
                if type(comment_id) is int and comment_id > 0:
                    cursor.etags[f"facts-retry:{comment_id}"] = "pending"
                logger.info("factory facts observation deferred reason=unreadable")
                continue
        # While a question is open on the issue, any comment, from anyone and
        # with or without a mention, goes to the answer intake first (#5787
        # decisions 4 and 8). So does a mention on any factory issue: one that
        # was already decided as an answer replays its receipt and is never
        # also a mention after the round ends. A comment on an owned pull
        # request stays review feedback.
        mentioned = isinstance(body, str) and mentions_factory(body, tracker.mention, app_slug)
        if (
            answer_on is not None
            and answer_on not in owned_pulls
            and (answer_on in answering or (mentioned and answer_on in factory_issues))
        ):
            if answer_on in answering and _edited(comment, threshold):
                continue
            notice = _answer_notice(
                comment, tracker, installation_id=installation_id, mention=mentioned
            )
            if notice is not None:
                try:
                    if await _admit_answer(sessionmaker, settings, tracker, notice, comment):
                        continue
                except (ForgeError, FeedbackUnavailable):
                    assert notice.comment_id is not None
                    async with sessionmaker() as session:
                        await github_factory.add_answer_retry(
                            session,
                            kind=tracker.kind,
                            host=tracker.host,
                            scope_id=str(repository_id),
                            scope_path=repo,
                            comment_id=notice.comment_id,
                        )
                        await session.commit()
                    logger.info("factory answer deferred comment=%s", notice.comment_id)
                    continue
        if comment.get("performed_via_github_app") is not None:
            continue
        sender = human_actor({"user": comment.get("user")})
        if sender is None:
            continue
        body = comment.get("body")
        comment_id = comment.get("id")
        number = trailing_id(comment.get("issue_url"))
        if (
            not isinstance(body, str)
            or type(comment_id) is not int
            or number is None
            or not body.strip()
        ):
            continue
        if number in owned_pulls:
            pull = await read_pull(client, api=api, token=token, repo_path=repo_path, number=number)
            await admit_one_feedback(
                sessionmaker,
                settings,
                client,
                event="issue_comment",
                payload={
                    "action": "created",
                    "installation": {"id": installation_id},
                    "repository": repository_payload(repository_id, repo),
                    "sender": comment.get("user"),
                    "issue": {
                        "number": number,
                        "state": pull.get("state"),
                        "pull_request": {},
                    },
                    "comment": comment,
                },
                verified=verified,
            )
            continue
        if number not in factory_issues or not mentions_factory(body, tracker.mention, app_slug):
            continue
        if await _written_before_label(sessionmaker, settings, tracker, number, comment):
            continue
        sender_id, sender_login = sender
        notice = FactoryNotice(
            uuid.uuid4(),
            "issue_comment",
            "created",
            "mention",
            installation_id,
            repository_id,
            repo,
            number,
            sender_id,
            sender_login,
            label_event_at=None,
            comment_id=comment_id,
            comment_body=body,
        )
        await _apply_notice(sessionmaker, settings, client, notice, tracker, repository)
    await facts.deliver_owed()
    cursor.comments_since = advance(cursor.comments_since, listed, "created_at", "updated_at")
    if etag:
        cursor.etags["issue-comments"] = etag


async def _apply_notice(
    sessionmaker: async_sessionmaker[AsyncSession],
    settings: Settings,
    client: httpx.AsyncClient,
    notice: FactoryNotice,
    tracker: GitHubTracker,
    repository: dict[str, Any],
    *,
    publications: factory_rediscovery.PassPublications | None = None,
    verified_repository: VerifiedRepository | None = None,
) -> None:
    """Apply one polled notice, confirmed with the pass's token and against
    its one repository read (#4361 decision 14)."""

    async with sessionmaker() as session:
        try:
            await github_factory.lock_issue(
                session, github_factory.notice_issue(notice, forges_registry(settings))
            )
            verified = await github_factory.verify_polled(
                notice,
                settings=settings,
                client=client,
                tracker=tracker,
                repository=repository,
            )
            if notice.disposition == "cancel":
                await github_factory.cancel_notice(session, notice, settings)
            elif notice.disposition == "base_label":
                await github_factory.record_base_label_notice(
                    session, notice, verified, settings, client=client
                )
            else:
                await github_factory.admit_notice(
                    session, notice, settings, verified, client=client, publications=publications
                )
        except FeedbackUnavailable as exc:
            await session.rollback()
            if isinstance(exc, github_factory.AdmissionHeld):
                await post_hold(session, exc)
            raise
        except FeedbackIgnored:
            await session.rollback()
            return
        await session.commit()
    if notice.disposition == "admit":
        assert notice.label_event_id is not None
        await factory_intake_notices.sync_intake_notices(
            sessionmaker,
            settings,
            owner="poll-intake",
            client=client,
            issue=tracker.issue(notice.issue_number),
        )
        await factory_notices.sync_status_comments(
            sessionmaker,
            settings,
            owner=f"poll-intake:{notice.request_id}",
            request_ids={notice.request_id},
            verified_repository=verified_repository,
        )
        async with sessionmaker() as session:
            status = await session.get(FactoryStatusComment, notice.request_id)
            owed = await session.scalar(
                select(FactoryIntakeNotice.id).where(
                    *factory_intake_notices.event_key(
                        tracker.issue(notice.issue_number), notice.label_event_id
                    ),
                    FactoryIntakeNotice.posted_at.is_(None),
                )
            )
            if owed is not None or (
                status is not None and status.posted_at is None and status.refused_at is None
            ):
                raise FeedbackUnavailable("label_answer_unavailable")


@dataclass(frozen=True)
class _Scope:
    """A cursor's key (kind, host, scope id) and the path it is displayed by."""

    kind: str
    host: str
    scope_id: str
    path: str

    @property
    def key(self) -> tuple[str, str, str]:
        return (self.kind, self.host, self.scope_id)


async def _load_cursor(sessionmaker: async_sessionmaker[AsyncSession], scope: _Scope) -> Cursor:
    async with sessionmaker() as session:
        row = await session.get(FactoryPollCursor, scope.key)
        if row is None:
            return Cursor()
        raw = row.etags if isinstance(row.etags, dict) else {}
        # ``answer-retry:`` and ``admission-hold:`` keys are read from the row
        # when they are settled, never carried in the pass's cursor (#5787).
        etags = {
            str(key): value
            for key, value in raw.items()
            if isinstance(value, str) and not str(key).startswith(github_factory.CURSOR_ROW_KEYS)
        }
        return Cursor(
            comments_since=row.comments_since,
            review_comments_since=row.review_comments_since,
            reviews_since=row.reviews_since,
            etags=etags,
        )


async def _save_cursor(
    sessionmaker: async_sessionmaker[AsyncSession], scope: _Scope, cursor: Cursor, *, labels: bool
) -> None:
    """Write the pass's share of the scope's cursor row.

    The row is read FOR UPDATE, so this read-modify-write of the other keys
    cannot interleave with another writer. ``answer-retry:`` and
    ``admission-hold:`` keys belong to neither half: they are kept as the row
    holds them now, since only `github_factory.add_cursor_key` and
    `github_factory.drop_cursor_key` change them (#5787).
    """

    async with sessionmaker() as session:
        await session.execute(
            pg_insert(FactoryPollCursor)
            .values(
                tracker_kind=scope.kind,
                tracker_host=scope.host,
                tracker_scope_id=scope.scope_id,
                scope_path=scope.path,
                comments_since=cursor.comments_since,
                review_comments_since=cursor.review_comments_since,
                reviews_since=cursor.reviews_since,
                etags={},
                updated_at=datetime.now(UTC),
            )
            .on_conflict_do_nothing(
                index_elements=[
                    FactoryPollCursor.tracker_kind,
                    FactoryPollCursor.tracker_host,
                    FactoryPollCursor.tracker_scope_id,
                ]
            )
        )
        row = await session.get(
            FactoryPollCursor, scope.key, with_for_update=True, populate_existing=True
        )
        assert row is not None
        row.scope_path = scope.path
        if not labels:
            row.comments_since = cursor.comments_since
            row.review_comments_since = cursor.review_comments_since
            row.reviews_since = cursor.reviews_since

        def owned(key: str) -> bool:
            if key.startswith(github_factory.CURSOR_ROW_KEYS):
                return False
            return (key == "issues" or key.startswith("issues:")) == labels

        previous = row.etags if isinstance(row.etags, dict) else {}
        row.etags = {
            **{key: value for key, value in previous.items() if not owned(key)},
            **{key: value for key, value in cursor.etags.items() if owned(key)},
        }
        row.updated_at = datetime.now(UTC)
        await session.commit()
