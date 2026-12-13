"""Resumable factory work-item decisions (ADR 0299).

The record, the policy stop and the one apply operation every surface calls.

The policy stop (`propose_scope`) runs when a governed work item proposes a
repair scope. A scope the effective policy admits proceeds. A scope an
earlier "allow once" of the same work item covers proceeds. Anything else
records one outstanding decision (or returns the one already outstanding) and
the run halts until a person answers.

The cover rule (`authorized_by_decision` exports it): a decision resolved
"allow once" on the same work item, at the same base commit, whose approved
paths include every path the new patch changes, with the same category and a
required level known and no higher than the approved one, or both unknown.
When the approved patch could not be parsed, only identical patch bytes are
covered. Unknown never becomes permission: only an explicit "allow once"
covers it, and "always allow" is never offered for it.

`apply_decision` is the one answer. Each surface authenticates the person and
decides their authority (`decision_authority`) before it, since provider reads
never happen under a lock. In one transaction it runs the surface's
``revalidate`` fence, then takes the agent row ``FOR KEY SHARE``, locks the
co-worker team ``FOR UPDATE`` before reading it when answering "always allow",
rechecks the governed item through the port, locks the WorkItem, then the
asking request and decision row ``FOR UPDATE``, and writes the override through
`set_work_type_autonomy_in`. Exactly once comes from three things together: the
deterministic continuation request id, the receipt per (decision, surface,
source) and the decision row lock. A replayed answer returns its recorded
result and writes nothing.

The governed item comes through the `GovernedWorkItems` port. In production
that is `ScheduledGovernedWorkItems`: only a WorkItem a scheduled source
admitted, while its scheduled item is unsettled and its binding still serves
it, consults the policy; every other WorkItem is not governed.
"""

from __future__ import annotations

import hashlib
import re
import uuid
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import Any, Final, Literal, Protocol, cast

import httpx
from sqlalchemy import Text, delete, exists, func, or_, select, update
from sqlalchemy import cast as sql_cast
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from . import coworker_policy, coworker_team_store
from .config import Settings, get_settings
from .factory_autonomy import (
    AllowedOnce,
    AlwaysAllowed,
    AutonomyLevel,
    BoundWorkflow,
    Decision,
    DecisionReceipt,
    DecisionRefused,
    DecisionResult,
    DecisionStale,
    DecisionSuperseded,
    EffectivePolicy,
    PolicyConflict,
    PolicySource,
    ScopeClassification,
)
from .factory_autonomy_levels import LEVELS
from .factory_scope import UnparseablePatch, admits, changed_paths
from .forges.authority import may_start_with
from .forges.errors import ForgeError
from .forges.ports import RepositoryBound
from .forges.registry import ForgeRegistry, forges_registry
from .forges.surfaces import SURFACE_KIND
from .forges.trackers import binding_for_scope, issue_link, reply_route, tracker_for_work_item
from .forges.types import GITHUB, Actor, RepositoryRef, TrackerIssueRef
from .github_app import GitHubAppError
from .models import (
    Agent,
    AgentChannel,
    ExecutionRequest,
    FactoryScheduledItem,
    FactoryWorkItemDecision,
    FactoryWorkItemDecisionReceipt,
    Publication,
    WorkItem,
)

__all__ = [
    "GITHUB_RETRY_INTERVAL",
    "ApplyOutcome",
    "AskingRequestClosed",
    "AuthorityUnavailable",
    "ContinuationUnavailable",
    "DecisionClosed",
    "DecisionHook",
    "DecisionNotFound",
    "DecisionPending",
    "DecisionView",
    "GovernedItem",
    "GovernedWorkItems",
    "InMemoryGovernedWorkItems",
    "ScheduledGovernedWorkItems",
    "ParsedReply",
    "Proceed",
    "apply_decision",
    "authorized_by_decision",
    "continuation_request_id",
    "decision_authority",
    "decision_view",
    "close_removed_binding_decisions",
    "delete_for_cancellation",
    "decisions_needing_github",
    "decisions_owing_github",
    "governed_work_items",
    "has_outstanding_decision",
    "mark_github_attempted",
    "mark_github_posted",
    "outstanding_decision_asked_by",
    "outstanding_decisions_asked_by",
    "parse_reply",
    "patch_sha256",
    "permitted_by",
    "propose_scope",
    "reference_for",
    "refused",
    "request_asked_decision",
    "resolve_reference",
]

OUTSTANDING: Final = "outstanding"
ALLOWED_ONCE: Final = "allowed_once"
ALWAYS_ALLOWED: Final = "always_allowed"
BINDING_REMOVED: Final = "binding_removed"

GITHUB_RETRY_INTERVAL: Final = timedelta(seconds=60)
"""How long a decision whose comment delivery deferred waits before the
reconciler's tick tries it again."""

type DecisionState = Literal["outstanding", "allowed_once", "always_allowed", "binding_removed"]
type Choice = Literal["once", "always"]
type Surface = Literal["github", "slack", "console"]
type RequiredLevel = AutonomyLevel | Literal["unknown"]


# The governed item port ---------------------------------------------------------


@dataclass(frozen=True)
class GovernedItem:
    """The admitted item the policy governs."""

    work_item_id: uuid.UUID
    factory: uuid.UUID  # agent id that owns the policy
    workflow: BoundWorkflow  # repository + scheduled wrapper workflow id
    base_sha: str  # the admitted failing commit
    issue: TrackerIssueRef  # the tracking issue
    repository: RepositoryRef
    installation_id: int | None


class GovernedWorkItems(Protocol):
    async def lookup(self, session: AsyncSession, work_item_id: uuid.UUID) -> GovernedItem | None:
        """The governed item of ``work_item_id``, or None when nothing governs it."""
        ...

    async def recheck(self, session: AsyncSession, item: GovernedItem) -> bool:
        """At save, under the agent lock and before the WorkItem lock: whether the
        item is still governed (not settled terminal, its binding still serving
        the repository for that agent)."""
        ...


class InMemoryGovernedWorkItems:
    """A test fake keyed by work item id; ``governed`` answers `recheck`."""

    def __init__(self, *items: GovernedItem) -> None:
        self.items: dict[uuid.UUID, GovernedItem] = {item.work_item_id: item for item in items}
        self.governed = True
        self.rechecked = 0

    def add(self, item: GovernedItem) -> None:
        self.items[item.work_item_id] = item

    async def lookup(self, session: AsyncSession, work_item_id: uuid.UUID) -> GovernedItem | None:
        return self.items.get(work_item_id)

    async def recheck(self, session: AsyncSession, item: GovernedItem) -> bool:
        self.rechecked += 1
        return self.governed and item.work_item_id in self.items


class ScheduledGovernedWorkItems:
    """The production port: a WorkItem a scheduled source admitted (#6065).

    Governed means the `FactoryScheduledItem` that admitted the WorkItem has
    not settled (no terminal reason, no freshness stop, no settlement) and its
    binding is still the repository's sole binding for the item's agent, the
    rule scheduled intake ends an item ``binding_changed`` by.
    """

    async def lookup(self, session: AsyncSession, work_item_id: uuid.UUID) -> GovernedItem | None:
        row = (
            await session.execute(
                select(FactoryScheduledItem, WorkItem)
                .join(WorkItem, WorkItem.id == FactoryScheduledItem.work_item_id)
                .where(FactoryScheduledItem.work_item_id == work_item_id)
            )
        ).one_or_none()
        if row is None:
            return None
        item, work_item = row
        if not _unsettled(item) or item.issue_number is None:
            return None
        repository = RepositoryRef(
            kind=item.code_host_kind,
            host=item.code_host_host,
            project_id=item.repository_project_id,
            path=item.repository_path,
        )
        return GovernedItem(
            work_item_id=work_item.id,
            factory=item.agent_id,
            workflow=BoundWorkflow(repository=repository, workflow_id=item.wrapper_workflow_id),
            base_sha=item.head_sha,
            issue=TrackerIssueRef(
                kind=work_item.tracker_kind,
                host=work_item.tracker_host,
                scope_id=work_item.tracker_scope_id,
                issue_id=work_item.tracker_issue_id,
            ),
            repository=repository,
            installation_id=work_item.code_host_installation_id,
        )

    async def recheck(self, session: AsyncSession, item: GovernedItem) -> bool:
        """Under the agent lock and before the WorkItem lock: the scheduled
        item row ``FOR UPDATE``, then the repository's binding rows held
        against deletion and the binding pair lock, the order scheduled
        admission and the binding writers take, and the bindings read again
        under it. Each lock is held to the caller's commit, so no settlement
        or binding change lands between this answer and the save."""

        from .crud.channels import lock_pair

        locked = await session.scalar(
            select(FactoryScheduledItem)
            .where(FactoryScheduledItem.work_item_id == item.work_item_id)
            .with_for_update()
            .execution_options(populate_existing=True)
        )
        if locked is None or not _unsettled(locked) or locked.agent_id != item.factory:
            return False
        surface = SURFACE_KIND[GITHUB]
        bindings = select(AgentChannel.id, AgentChannel.agent_id).where(
            AgentChannel.kind == surface, AgentChannel.address == locked.repository_path
        )
        await session.execute(bindings.with_for_update(read=True, key_share=True))
        await lock_pair(session, surface, locked.repository_path)
        current = (await session.execute(bindings)).all()
        return len(current) == 1 and (current[0].id, current[0].agent_id) == (
            locked.binding_id,
            locked.agent_id,
        )


def _unsettled(item: FactoryScheduledItem) -> bool:
    return item.terminal_reason is None and item.fixed_at is None and item.settled_at is None


def governed_work_items(settings: Settings) -> GovernedWorkItems:
    """The production port over scheduled intake's admitted work items."""

    del settings
    return ScheduledGovernedWorkItems()


# Views and results --------------------------------------------------------------


def reference_for(decision_id: uuid.UUID, question_version: int) -> str:
    """The displayed reference ``D-<first 8 hex of the id>v<question version>``."""

    return f"D-{decision_id.hex[:8]}v{question_version}"


def permitted_by(level: AutonomyLevel) -> str:
    """The plain-language decisions ``level`` permits, from the one copy in `LEVELS`."""

    return LEVELS[level].description


@dataclass(frozen=True)
class DecisionView:
    """One decision as the surfaces read it.

    ``evidence`` and ``category`` are for private surfaces only; a public or
    restricted surface never renders the evidence.
    """

    id: uuid.UUID
    work_item_id: uuid.UUID
    agent_id: uuid.UUID
    asking_request_id: uuid.UUID
    reference: str
    question_version: int
    state: DecisionState
    category: str
    evidence: tuple[str, ...]
    required_level: RequiredLevel
    offered: tuple[Choice, ...]
    effective: EffectivePolicy  # version is the policy version the offer showed
    workflow: BoundWorkflow
    base_sha: str
    approved_paths: tuple[str, ...]
    paths_known: bool
    patch_sha256: str
    choice: Choice | None = None
    actor: Actor | None = None
    surface: Surface | None = None
    source_id: str | None = None
    policy_version: int | None = None
    continuation_request_id: uuid.UUID | None = None
    resolved_at: datetime | None = None
    github_comment_id: str | None = None
    github_comment_state: Literal["pending", "posted"] = "pending"
    github_body_sha256: str | None = field(default=None)

    @property
    def offered_policy_version(self) -> int:
        return self.effective.version

    @property
    def outstanding(self) -> bool:
        return self.state == OUTSTANDING

    def permitted_by(self, level: AutonomyLevel) -> str:
        return permitted_by(level)


@dataclass(frozen=True)
class Proceed:
    reason: Literal["policy", "allowed_once"]
    effective: EffectivePolicy


@dataclass(frozen=True)
class DecisionPending:
    view: DecisionView


@dataclass(frozen=True)
class DecisionClosed:
    """The decision can no longer be answered; nothing was written.

    ``work_item_cancelled``: its WorkItem was cancelled. ``not_governed``: the
    governed item settled, its binding no longer serves the repository, or
    its asking request is gone or has published.
    Surfaces render it as "no longer open".
    """

    reason: Literal["work_item_cancelled", "not_governed"]


@dataclass(frozen=True)
class ApplyOutcome:
    """What `apply_decision` answered, and the decision as it stands after commit.

    ``view`` is None only when the surface's ``revalidate`` refused before
    the decision was read.
    """

    result: DecisionResult | DecisionClosed
    view: DecisionView | None


class DecisionNotFound(LookupError):
    """No decision with this id on this work item (or its agent or WorkItem is gone)."""


class AskingRequestClosed(Exception):
    """The asking request is gone or has published, so it may not hold a decision."""


class ContinuationUnavailable(Exception):
    """The continuation request could not be created; the whole apply rolled back.

    Retryable: the decision stays outstanding and no receipt was written.
    """

    def __init__(self, code: str) -> None:
        self.code = code
        super().__init__(f"factory decision continuation unavailable: {code}")


class AuthorityUnavailable(Exception):
    """The forge could not answer whether the actor may decide; retry later."""


type DecisionHook = Callable[[AsyncSession, DecisionView], Awaitable[None]]
type Revalidate = Callable[[AsyncSession], Awaitable[DecisionRefused | None]]


def refused(reason: Literal["actor_not_eligible", "authority_unavailable"]) -> DecisionRefused:
    """A refusal a surface decided before applying: it writes nothing and binds no
    receipt, so the decision stays outstanding and the same source may answer
    again. A ``revalidate`` fence may return one too."""

    return DecisionRefused(reason=reason)


def _level(value: int | None) -> RequiredLevel:
    return "unknown" if value is None else AutonomyLevel(value)


def _view(row: FactoryWorkItemDecision) -> DecisionView:
    actor = (
        Actor(id=row.actor_id, login=row.actor_login)
        if row.actor_id is not None and row.actor_login is not None
        else None
    )
    offered: tuple[Choice, ...] = ("once", "always") if row.offered_always else ("once",)
    if row.state == BINDING_REMOVED:
        offered = ()
    return DecisionView(
        id=row.id,
        work_item_id=row.work_item_id,
        agent_id=row.agent_id,
        asking_request_id=row.asking_request_id,
        reference=reference_for(row.id, row.question_version),
        question_version=row.question_version,
        state=cast(DecisionState, row.state),
        category=row.category,
        evidence=tuple(row.evidence),
        required_level=_level(row.required_level),
        offered=offered,
        effective=EffectivePolicy(
            level=AutonomyLevel(row.effective_level),
            version=row.offered_policy_version,
            source=cast(PolicySource, row.effective_source),
        ),
        workflow=BoundWorkflow(
            repository=RepositoryRef(
                kind=row.repo_kind,
                host=row.repo_host,
                project_id=row.repo_project_id,
                path=row.repo_path,
            ),
            workflow_id=row.workflow_id,
        ),
        base_sha=row.base_sha,
        approved_paths=tuple(row.approved_paths),
        paths_known=row.paths_known,
        patch_sha256=row.patch_sha256,
        choice=cast(Choice | None, row.choice),
        actor=actor,
        surface=cast(Surface | None, row.surface),
        source_id=row.source_id,
        policy_version=row.policy_version,
        continuation_request_id=row.continuation_request_id,
        resolved_at=row.resolved_at,
        github_comment_id=row.github_comment_id,
        github_comment_state=cast(Literal["pending", "posted"], row.github_comment_state),
        github_body_sha256=row.github_body_sha256,
    )


# Reads ----------------------------------------------------------------------------


async def decision_view(session: AsyncSession, work_item_id: uuid.UUID) -> DecisionView | None:
    """The work item's outstanding decision, else its latest resolved one, else None."""

    row = await session.scalar(
        select(FactoryWorkItemDecision)
        .where(FactoryWorkItemDecision.work_item_id == work_item_id)
        .order_by(
            (FactoryWorkItemDecision.state == OUTSTANDING).desc(),
            FactoryWorkItemDecision.resolved_at.desc().nulls_last(),
            FactoryWorkItemDecision.created_at.desc(),
        )
        .limit(1)
        .execution_options(populate_existing=True)
    )
    return None if row is None else _view(row)


async def request_asked_decision(session: AsyncSession, request_id: uuid.UUID) -> bool:
    """Whether ``request_id`` asked a decision (outstanding or resolved since)."""

    return bool(
        await session.scalar(
            select(exists().where(FactoryWorkItemDecision.asking_request_id == request_id))
        )
    )


async def outstanding_decisions_asked_by(
    session: AsyncSession, request_ids: Sequence[uuid.UUID]
) -> set[uuid.UUID]:
    """The subset of ``request_ids`` that asked a still-outstanding decision."""

    if not request_ids:
        return set()
    return set(
        (
            await session.scalars(
                select(FactoryWorkItemDecision.asking_request_id).where(
                    FactoryWorkItemDecision.asking_request_id.in_(request_ids),
                    FactoryWorkItemDecision.state == OUTSTANDING,
                )
            )
        ).all()
    )


async def outstanding_decision_asked_by(session: AsyncSession, request_id: uuid.UUID) -> bool:
    """Whether ``request_id`` asked a decision that is still outstanding."""

    return request_id in await outstanding_decisions_asked_by(session, [request_id])


async def has_outstanding_decision(session: AsyncSession, work_item_id: uuid.UUID) -> bool:
    """Whether ``work_item_id`` has a decision still waiting for an answer."""

    return bool(
        await session.scalar(
            select(
                exists().where(
                    FactoryWorkItemDecision.work_item_id == work_item_id,
                    FactoryWorkItemDecision.state == OUTSTANDING,
                )
            )
        )
    )


async def delete_for_cancellation(session: AsyncSession, work_item_id: uuid.UUID) -> None:
    """Delete the WorkItem's outstanding decision in its cancellation transaction.

    Cancellation is sticky (ADR 0161): after it no reply is an answer, so the
    question goes, its receipts with it (``ON DELETE CASCADE``), and a pending
    Slack post of it renders as no longer open. Resolved decisions are
    history and stay. A readmission asks afresh rather than reviving the
    cancelled question. The caller holds the WorkItem lock.
    """

    await session.execute(
        delete(FactoryWorkItemDecision).where(
            FactoryWorkItemDecision.work_item_id == work_item_id,
            FactoryWorkItemDecision.state == OUTSTANDING,
        )
    )


_REFERENCE = re.compile(r"D-([0-9a-f]{8})v([0-9]{1,9})")


async def resolve_reference(
    session: AsyncSession, work_item_id: uuid.UUID, reference: str
) -> uuid.UUID | None:
    """The id of the decision ``reference`` (``D-<8 hex>vN``) names on this work item.

    None when it names none, or when the prefix matches two of its decisions.
    The version is not matched here: `apply_decision` answers a stale one.
    """

    match = _REFERENCE.fullmatch(reference)
    if match is None:
        return None
    found = (
        await session.scalars(
            select(FactoryWorkItemDecision.id)
            .where(
                FactoryWorkItemDecision.work_item_id == work_item_id,
                func.left(sql_cast(FactoryWorkItemDecision.id, Text), 8) == match.group(1),
            )
            .limit(2)
        )
    ).all()
    return found[0] if len(found) == 1 else None


async def decisions_needing_github(
    session: AsyncSession, repository: RepositoryRef
) -> list[DecisionView]:
    """Every decision of ``repository`` the GitHub reconciliation must look at.

    Each view carries ``github_comment_state`` and ``github_body_sha256``: a
    ``pending`` comment is owed, and a ``posted`` one whose stored digest
    differs from the body the caller renders now (refreshed or resolved) is
    owed an edit. The caller renders and decides.
    """

    rows = (
        await session.scalars(
            select(FactoryWorkItemDecision)
            .where(
                FactoryWorkItemDecision.repo_kind == repository.kind,
                FactoryWorkItemDecision.repo_host == repository.host,
                FactoryWorkItemDecision.repo_project_id == repository.project_id,
            )
            .order_by(FactoryWorkItemDecision.created_at, FactoryWorkItemDecision.id)
            .execution_options(populate_existing=True)
        )
    ).all()
    return [_view(row) for row in rows]


async def close_removed_binding_decisions(session: AsyncSession) -> None:
    """Close unanswered questions when the exact binding that admitted them is gone
    or no longer serves the item's repository."""
    # The same identity `recheck` holds: a binding moved in place keeps its id
    # but no longer serves the repository, so the id alone is not enough.
    original_binding = exists().where(
        AgentChannel.id == FactoryScheduledItem.binding_id,
        AgentChannel.agent_id == FactoryScheduledItem.agent_id,
        AgentChannel.kind == SURFACE_KIND[GITHUB],
        AgentChannel.address == FactoryScheduledItem.repository_path,
    )
    binding_removed = exists().where(
        FactoryScheduledItem.work_item_id == FactoryWorkItemDecision.work_item_id,
        ~original_binding,
    )
    await session.execute(
        update(FactoryWorkItemDecision)
        .where(FactoryWorkItemDecision.state == OUTSTANDING, binding_removed)
        .values(
            state=BINDING_REMOVED,
            resolved_at=func.clock_timestamp(),
            updated_at=func.clock_timestamp(),
            github_comment_state="pending",
            github_body_sha256=None,
            github_attempted_at=None,
        )
    )


async def decisions_owing_github(
    session: AsyncSession, *, limit: int, closed_only: bool = False
) -> list[uuid.UUID]:
    """Ids of the decisions whose GitHub comment is owed and due for an attempt.

    ``pending`` means owed for every reason: never posted, resolved since, or
    refreshed since. A row whose last attempt deferred waits
    `GITHUB_RETRY_INTERVAL` before it is due again. Never attempted rows come
    first, then the longest waiting, so rows that keep failing cannot hold
    the ``limit`` against the rest. Needs no repository, so webhook intake
    can ask it too.
    """

    attempted = FactoryWorkItemDecision.github_attempted_at
    eligible = (FactoryWorkItemDecision.state == BINDING_REMOVED,) if closed_only else ()
    return list(
        (
            await session.scalars(
                select(FactoryWorkItemDecision.id)
                .where(
                    FactoryWorkItemDecision.github_comment_state == "pending",
                    *eligible,
                    or_(
                        attempted.is_(None),
                        attempted <= func.clock_timestamp() - GITHUB_RETRY_INTERVAL,
                    ),
                )
                .order_by(
                    attempted.asc().nulls_first(),
                    FactoryWorkItemDecision.created_at,
                    FactoryWorkItemDecision.id,
                )
                .limit(limit)
            )
        ).all()
    )


async def mark_github_attempted(session: AsyncSession, decision_id: uuid.UUID) -> None:
    """Record, at the database clock, a delivery attempt that did not post.

    `decisions_owing_github` skips the row until `GITHUB_RETRY_INTERVAL`
    has passed. Runs in the caller's transaction and never commits.
    """

    await session.execute(
        update(FactoryWorkItemDecision)
        .where(FactoryWorkItemDecision.id == decision_id)
        .values(github_attempted_at=func.clock_timestamp())
    )


async def mark_github_posted(
    session: AsyncSession,
    decision_id: uuid.UUID,
    comment_id: str,
    body_sha256: str,
    *,
    state: str,
    question_version: int,
) -> bool:
    """Record the decision comment GitHub accepted and the digest of the body sent.

    ``state`` and ``question_version`` are those of the view the body was
    rendered from. A resolution or refresh that committed since leaves the row
    ``pending`` (it renders differently now) and this returns False; True when
    the row was marked. Runs in the caller's transaction and never commits.
    """

    if not comment_id.strip():
        raise ValueError("a posted decision comment needs its comment id")
    marked = await session.scalar(
        update(FactoryWorkItemDecision)
        .where(
            FactoryWorkItemDecision.id == decision_id,
            FactoryWorkItemDecision.state == state,
            FactoryWorkItemDecision.question_version == question_version,
        )
        .values(
            github_comment_state="posted",
            github_comment_id=comment_id,
            github_body_sha256=body_sha256,
            updated_at=func.clock_timestamp(),
        )
        .returning(FactoryWorkItemDecision.id)
    )
    return marked is not None


# The reply grammar --------------------------------------------------------------


@dataclass(frozen=True)
class ParsedReply:
    """A recognized decision reply; ``level`` is the displayed level it names."""

    choice: Choice
    reference: str
    level: RequiredLevel

    @property
    def prefix(self) -> str:
        return self.reference[2:10]

    @property
    def version(self) -> int:
        return int(self.reference[11:])


_MENTION = r"(?:<@[A-Z0-9]+(?:\|[^>\n]*)?>|@[A-Za-z0-9](?:[A-Za-z0-9-]{0,38})(?:\[bot\])?)"
_REF = r"D-(?P<prefix>[0-9a-f]{8})v(?P<version>[0-9]{1,9})"
_REPLY = re.compile(
    rf"(?:{_MENTION}[ \t]+)?"
    rf"(?:allow[ \t]+once[ \t]+{_REF}[ \t]+level[ \t]+(?P<once_level>[0-4]|unknown)"
    rf"|always[ \t]+allow[ \t]+{_REF.replace('prefix', 'aprefix').replace('version', 'aversion')}"
    rf"[ \t]+level[ \t]+(?P<always_level>[0-4]))",
    re.IGNORECASE,
)


def parse_reply(text: str) -> ParsedReply | None:
    """The one reply grammar for GitHub and Slack; parse only.

    One non-empty line, surrounding whitespace and one leading mention
    (``<@U...>`` or ``@login``) ignored, case-insensitive:
    ``allow once D-xxxxxxxxvN level L`` (L from 0 to 4, or ``unknown``) or
    ``always allow D-xxxxxxxxvN level L`` with L from 0 to 4. Both choices name
    the displayed level, so a reply binds to the offer it read. Anything else,
    a missing level, extra words, both choices or two references included, is
    None.
    """

    line = text.strip()
    if not line or "\n" in line or "\r" in line:
        return None
    match = _REPLY.fullmatch(line)
    if match is None:
        return None
    if match.group("prefix") is not None:
        prefix, version = match.group("prefix"), match.group("version")
        choice: Choice = "once"
        raw = match.group("once_level")
    else:
        prefix, version = match.group("aprefix"), match.group("aversion")
        choice = "always"
        raw = match.group("always_level")
    level: RequiredLevel = "unknown" if raw.lower() == "unknown" else AutonomyLevel(int(raw))
    return ParsedReply(choice=choice, reference=f"D-{prefix.lower()}v{int(version)}", level=level)


# Authority ------------------------------------------------------------------------


async def decision_authority(
    registry: ForgeRegistry, client: httpx.AsyncClient, item: GovernedItem, actor: Actor
) -> bool:
    """Whether ``actor`` may decide for ``item``: the start authority of the binding
    serving the item's issue, which must also list the admitted repository.

    Nothing else counts: not a mention, an assignment, code owners, ownership or
    an approver list. Forge and transport errors raise `AuthorityUnavailable`,
    so an unanswerable check leaves the decision outstanding.
    """

    binding = binding_for_scope(registry, item.issue)
    if binding is None:
        return False
    listed = registry.binding_repository_policy(binding, item.repository)
    # Matched by immutable identity: a path that now names another project never counts.
    if listed is None or listed.project_id != item.repository.project_id:
        return False
    try:
        tracker = tracker_for_work_item(
            registry, client, item.issue, item.repository, item.installation_id
        )
        # A renamed repository's reused name must not answer for the bound one.
        if isinstance(tracker, RepositoryBound) and not await tracker.repository_is_bound():
            return False
        return await may_start_with(binding.start_authority, item.issue, actor, tracker=tracker)
    except (ForgeError, GitHubAppError, httpx.HTTPError) as exc:
        raise AuthorityUnavailable(type(exc).__name__) from exc


# The cover rule -----------------------------------------------------------------


def patch_sha256(patch: bytes) -> str:
    return hashlib.sha256(patch).hexdigest()


def _paths(patch: bytes) -> tuple[str, ...] | None:
    """The sorted changed paths, or None when the patch cannot be parsed."""

    try:
        return changed_paths(patch)
    except UnparseablePatch:
        return None


def _covers(
    row: FactoryWorkItemDecision,
    *,
    base_sha: str,
    paths: tuple[str, ...] | None,
    digest: str,
    classification: ScopeClassification,
) -> bool:
    if row.state != ALLOWED_ONCE or row.base_sha != base_sha:
        return False
    if row.paths_known:
        if paths is None or not set(paths) <= set(row.approved_paths):
            return False
    elif digest != row.patch_sha256:
        return False
    if classification.category != row.category:
        return False
    required = classification.required_level
    if row.required_level is None:
        return required == "unknown"
    return required != "unknown" and int(required) <= row.required_level


async def _covered(
    session: AsyncSession,
    work_item_id: uuid.UUID,
    base_sha: str,
    patch: bytes,
    classification: ScopeClassification,
) -> bool:
    rows = (
        await session.scalars(
            select(FactoryWorkItemDecision)
            .where(
                FactoryWorkItemDecision.work_item_id == work_item_id,
                FactoryWorkItemDecision.state == ALLOWED_ONCE,
            )
            .execution_options(populate_existing=True)
        )
    ).all()
    if not rows:
        return False
    paths, digest = _paths(patch), patch_sha256(patch)
    return any(
        _covers(row, base_sha=base_sha, paths=paths, digest=digest, classification=classification)
        for row in rows
    )


async def authorized_by_decision(
    session: AsyncSession,
    work_item_id: uuid.UUID,
    base_sha: str,
    patch: bytes,
    *,
    classification: ScopeClassification,
) -> bool:
    """Whether an "allow once" of this work item authorizes ``patch`` at ``base_sha``.

    The cover rule: same base commit, every changed path among the approved
    ones (identical patch bytes when the approved patch could not be parsed;
    an unparseable new patch is
    otherwise never covered), and the same category with a required level
    known and no higher than the approved one, or both unknown.
    ``classification`` is required: paths alone never authorize, since the
    same path can change type (a regular file replaced by a symlink
    classifies unknown).
    """

    return await _covered(session, work_item_id, base_sha, patch, classification)


# The policy stop --------------------------------------------------------------------


async def _lock_agent(session: AsyncSession, agent_id: uuid.UUID) -> bool:
    found = await session.scalar(
        select(Agent.id).where(Agent.id == agent_id).with_for_update(read=True, key_share=True)
    )
    return found is not None


async def _lock_work_item(session: AsyncSession, work_item_id: uuid.UUID) -> WorkItem | None:
    from .workitems.lifecycle import lock_work_item

    return await lock_work_item(session, work_item_id)


async def _asking_request_open(
    session: AsyncSession, request_id: uuid.UUID
) -> ExecutionRequest | None:
    """Lock the asking request row ``FOR UPDATE``, the row publication creation
    locks before its decision fence, and return it when it may still hold a
    decision: the row exists and no publication names it. A request that
    ended on its question stays open; one that published, or is gone, can
    never be continued by an answer."""

    from .workitems.lifecycle import lock_request_by_id

    locked = await lock_request_by_id(session, request_id)
    if locked is None:
        return None
    published = await session.scalar(
        select(exists().where(Publication.execution_request_id == request_id))
    )
    return None if published else locked


def _offer_binding_payload(
    decision_id: uuid.UUID, policy: coworker_policy.WorkTypePolicy
) -> dict[str, Any]:
    return {
        "kind": "decision_offer",
        "decision_id": str(decision_id),
        "team_id": str(policy.team_id),
        "work_type_id": str(policy.work_type_id),
        "policy_version": policy.effective.version,
    }


def _offer_binding(
    asking_request: ExecutionRequest, decision_id: uuid.UUID
) -> tuple[str, str] | None:
    raw = asking_request.publication_scope_verdict
    if not isinstance(raw, dict):
        return None
    if raw.get("kind") != "decision_offer" or raw.get("decision_id") != str(decision_id):
        return None
    team_id = raw.get("team_id")
    work_type_id = raw.get("work_type_id")
    if not isinstance(team_id, str) or not isinstance(work_type_id, str):
        return None
    return team_id, work_type_id


async def propose_scope(
    session: AsyncSession,
    *,
    request_id: uuid.UUID,
    item: GovernedItem,
    classification: ScopeClassification,
    effective: EffectivePolicy,
    patch: bytes,
    base_sha: str,
    on_change: Sequence[DecisionHook] = (),
    resolved_policy: coworker_policy.WorkTypePolicy | None = None,
) -> Proceed | DecisionPending:
    """The policy stop for one proposed repair scope, in the caller's transaction.

    1. The effective policy admits the scope: ``Proceed("policy")``.
    2. An "allow once" of this work item covers it: ``Proceed("allowed_once")``.
    3. Otherwise the decision this request already asked, else the work item's
       outstanding decision, else a new outstanding one: ``DecisionPending``.
       ``on_change`` runs only when a new decision row was written.

    Takes the agent row ``FOR KEY SHARE``, the governing co-worker team row
    ``FOR SHARE``, the WorkItem row and the asking request row, in that order,
    matching the scheduled-intake lock order. The request lock serializes the
    stop with publication creation, which locks the same row before it checks
    the decision fence: a publication either sees the decision this stop
    records or waits until the stop has committed. A request that is gone, or
    that a publication already names, raises `AskingRequestClosed` with
    nothing written. Never commits: the caller commits, then does its
    post-commit work with the returned view.
    """

    if not await _lock_agent(session, item.factory):
        raise DecisionNotFound(f"agent {item.factory}")
    if resolved_policy is None:
        pre_work_type_id = await session.scalar(
            select(WorkItem.work_type_id).where(WorkItem.id == item.work_item_id)
        )
        policy = await coworker_policy.resolve_work_type_policy_in(
            session,
            agent_id=item.factory,
            work_type_id=pre_work_type_id,
            workflow=item.workflow,
            lock="share",
        )
        if policy is not None:
            effective = policy.effective
    else:
        pre_work_type_id = None
        policy = resolved_policy
        effective = policy.effective
    if admits(effective.level, classification):
        return Proceed(reason="policy", effective=effective)
    work_item = await _lock_work_item(session, item.work_item_id)
    if work_item is None:
        raise DecisionNotFound(f"work item {item.work_item_id}")
    if resolved_policy is None and work_item.work_type_id != pre_work_type_id:
        raise AskingRequestClosed(f"request {request_id}")
    asking_request = await _asking_request_open(session, request_id)
    if asking_request is None:
        raise AskingRequestClosed(f"request {request_id}")
    if await _covered(session, item.work_item_id, base_sha, patch, classification):
        return Proceed(reason="allowed_once", effective=effective)
    existing = await _existing_for(session, item.work_item_id, request_id)
    if existing is not None:
        return DecisionPending(view=_view(existing))
    paths = _paths(patch)
    required = classification.required_level
    workflow = item.workflow
    repository = workflow.repository
    offered_always = required != "unknown" and admits(required, classification)
    if offered_always and (
        policy is None
        or (
            policy.has_other_enabled_trigger
            and await coworker_policy.spans_other_repositories_in(
                session, policy.team_id, item.repository
            )
        )
    ):
        offered_always = False
    decision_id = uuid.uuid4()
    inserted = await session.scalar(
        insert(FactoryWorkItemDecision)
        .values(
            id=decision_id,
            work_item_id=item.work_item_id,
            agent_id=item.factory,
            asking_request_id=request_id,
            repo_kind=repository.kind,
            repo_host=repository.host,
            repo_project_id=repository.project_id,
            repo_path=repository.path,
            workflow_id=workflow.workflow_id,
            base_sha=base_sha,
            approved_paths=list(paths or ()),
            paths_known=paths is not None,
            patch_sha256=patch_sha256(patch),
            category=classification.category,
            evidence=list(classification.evidence),
            required_level=None if required == "unknown" else int(required),
            offered_always=offered_always,
            effective_level=int(effective.level),
            effective_source=effective.source,
            offered_policy_version=effective.version,
            question_version=1,
            state=OUTSTANDING,
        )
        .on_conflict_do_nothing()
        .returning(FactoryWorkItemDecision.id)
    )
    if inserted is None:
        # Unreachable while the WorkItem lock is held; kept for a writer that
        # does not take it.
        existing = await _existing_for(session, item.work_item_id, request_id)
        if existing is None:
            raise RuntimeError("factory decision insert conflicted with no row")
        return DecisionPending(view=_view(existing))
    if policy is not None:
        asking_request.publication_scope_verdict = _offer_binding_payload(decision_id, policy)
        await session.flush()
    row = await _decision_row(session, decision_id)
    assert row is not None
    view = _view(row)
    for hook in on_change:
        await hook(session, view)
    return DecisionPending(view=view)


async def _existing_for(
    session: AsyncSession, work_item_id: uuid.UUID, request_id: uuid.UUID
) -> FactoryWorkItemDecision | None:
    """This request's decision, else the work item's outstanding one."""

    asked = await session.scalar(
        select(FactoryWorkItemDecision)
        .where(
            FactoryWorkItemDecision.work_item_id == work_item_id,
            FactoryWorkItemDecision.asking_request_id == request_id,
        )
        .execution_options(populate_existing=True)
    )
    if asked is not None:
        return asked
    found: FactoryWorkItemDecision | None = await session.scalar(
        select(FactoryWorkItemDecision)
        .where(
            FactoryWorkItemDecision.work_item_id == work_item_id,
            FactoryWorkItemDecision.state == OUTSTANDING,
        )
        .execution_options(populate_existing=True)
    )
    return found


async def _decision_row(
    session: AsyncSession, decision_id: uuid.UUID, *, lock: bool = False
) -> FactoryWorkItemDecision | None:
    statement = select(FactoryWorkItemDecision).where(FactoryWorkItemDecision.id == decision_id)
    if lock:
        statement = statement.with_for_update()
    row: FactoryWorkItemDecision | None = await session.scalar(
        statement.execution_options(populate_existing=True)
    )
    return row


# Apply ----------------------------------------------------------------------------


def continuation_request_id(decision_id: uuid.UUID) -> uuid.UUID:
    """The id of the one request a resolved decision creates."""

    return uuid.uuid5(uuid.NAMESPACE_URL, f"curie-factory-decision:{decision_id}")


def _resolution(row: FactoryWorkItemDecision) -> AllowedOnce | AlwaysAllowed:
    """The resolving answer, rebuilt from the decision row's outcome columns."""

    assert row.choice is not None and row.actor_id is not None and row.actor_login is not None
    assert row.surface is not None and row.source_id is not None
    decision = Decision(
        work_item_id=row.work_item_id,
        question_id=row.id,
        question_version=row.question_version,
        choice=cast(Choice, row.choice),
        displayed_level=_level(row.required_level),
        actor=Actor(id=row.actor_id, login=row.actor_login),
        receipt=DecisionReceipt(surface=cast(Surface, row.surface), source_id=row.source_id),
    )
    if row.state == ALWAYS_ALLOWED:
        assert row.policy_version is not None
        return AlwaysAllowed(decision=decision, policy_version=row.policy_version)
    return AllowedOnce(decision=decision)


def _replayed(
    receipt: FactoryWorkItemDecisionReceipt, row: FactoryWorkItemDecision
) -> DecisionResult:
    outcome = receipt.outcome
    if outcome in (ALLOWED_ONCE, ALWAYS_ALLOWED):
        return _resolution(row)
    if outcome == "superseded":
        return DecisionSuperseded(by=_resolution(row))
    if outcome == "stale":
        return DecisionStale(
            question_version=receipt.question_version,
            required_level=_level(receipt.required_level),
        )
    return DecisionRefused(reason="choice_not_offered")


async def _receipt(
    session: AsyncSession, decision: Decision
) -> FactoryWorkItemDecisionReceipt | None:
    found: FactoryWorkItemDecisionReceipt | None = await session.scalar(
        select(FactoryWorkItemDecisionReceipt)
        .where(
            FactoryWorkItemDecisionReceipt.decision_id == decision.question_id,
            FactoryWorkItemDecisionReceipt.surface == decision.receipt.surface,
            FactoryWorkItemDecisionReceipt.source_id == decision.receipt.source_id,
        )
        .execution_options(populate_existing=True)
    )
    return found


def _record(
    session: AsyncSession, decision: Decision, row: FactoryWorkItemDecision, outcome: str
) -> None:
    session.add(
        FactoryWorkItemDecisionReceipt(
            decision_id=row.id,
            surface=decision.receipt.surface,
            source_id=decision.receipt.source_id,
            outcome=outcome,
            question_version=row.question_version,
            required_level=row.required_level,
        )
    )


class _RetryApplyLock(Exception):
    """Internal retry when work_item.work_type_id was stamped before the item lock."""


async def apply_decision(
    sessions: async_sessionmaker[AsyncSession],
    decision: Decision,
    *,
    governed: GovernedWorkItems,
    revalidate: Revalidate | None = None,
    on_change: Sequence[DecisionHook] = (),
) -> ApplyOutcome:
    """Apply one authorized answer, exactly once, in one transaction it owns.

    The caller has already authenticated the actor and decided their
    authority; a surface refusal is `refused` and never reaches here.
    ``revalidate`` runs first (the surface's identity fence); a refusal it
    returns rolls back and is answered with nothing written. Then: the
    agent row ``FOR KEY SHARE``, the co-worker team row ``FOR UPDATE`` when
    answering ``always`` (before reading the team or locking any item row,
    matching the scheduled-intake lock order), ``governed.recheck`` (False:
    ``DecisionClosed("not_governed")``), the WorkItem lock (cancelled:
    ``DecisionClosed("work_item_cancelled")``), the asking request row (gone,
    or named by a publication: ``DecisionClosed("not_governed")``; a request
    that ended on its question stays answerable) and the decision row
    ``FOR UPDATE``. First rule wins:

    1. A receipt for (decision, surface, source): its recorded result, no write.
    2. Not outstanding: ``DecisionSuperseded`` by the recorded resolution.
    3. Another question version or displayed level: ``DecisionStale``.
    4. "always" not offered: ``DecisionRefused("choice_not_offered")``.
    5. "always" whose workflow left the policy: ``choice_not_offered``. "always"
       when the team, work type, or policy version moved since the offer: the
       offer is refreshed (question version bumped, current effective policy
       and binding stored) and ``DecisionStale`` answered; no policy write.
       Else the work type's override is set to the required level through
       `set_work_type_autonomy_in`.
    6. The decision is resolved and its continuation request created.

    Rules 2 to 6 write a receipt; ``on_change`` runs after a decision row
    write, inside the transaction. A continuation that cannot be created
    raises `ContinuationUnavailable` with nothing written. Never performs a
    provider read.
    """

    for attempt in range(2):
        async with sessions() as session:
            try:
                outcome = await _apply(session, decision, governed, revalidate, on_change)
                await session.commit()
                return outcome
            except _RetryApplyLock:
                await session.rollback()
                if attempt == 1:
                    raise RuntimeError("work_item.work_type_id moved across lock retries") from None
            except BaseException:
                await session.rollback()
                raise
    raise AssertionError("unreachable")


async def _apply(
    session: AsyncSession,
    decision: Decision,
    governed: GovernedWorkItems,
    revalidate: Revalidate | None,
    on_change: Sequence[DecisionHook],
) -> ApplyOutcome:
    if revalidate is not None:
        fenced = await revalidate(session)
        if fenced is not None:
            await session.rollback()
            return ApplyOutcome(result=fenced, view=None)
    # The receipt is read before the row, each in its own statement: a
    # receipt a concurrent apply committed is then never replayed against the
    # row as it stood before that apply.
    receipt = await _receipt(session, decision)
    row = await _decision_row(session, decision.question_id)
    if row is None or row.work_item_id != decision.work_item_id:
        raise DecisionNotFound(str(decision.question_id))
    if receipt is not None:
        return ApplyOutcome(result=_replayed(receipt, row), view=_view(row))
    pre_work_type_id = await session.scalar(
        select(WorkItem.work_type_id).where(WorkItem.id == row.work_item_id)
    )
    if not await _lock_agent(session, row.agent_id):
        raise DecisionNotFound(f"agent {row.agent_id}")
    need_team_lock = decision.choice == "always" and row.state == OUTSTANDING and row.offered_always
    policy: coworker_policy.WorkTypePolicy | None = None
    if need_team_lock:
        policy = await _locked_effective(session, row, pre_work_type_id)
    item = await governed.lookup(session, row.work_item_id)
    if item is None or not await governed.recheck(session, item):
        return ApplyOutcome(result=DecisionClosed(reason="not_governed"), view=_view(row))
    work_item = await _lock_work_item(session, row.work_item_id)
    if work_item is None:
        raise DecisionNotFound(f"work item {row.work_item_id}")
    if work_item.cancelled_at is not None:
        return ApplyOutcome(result=DecisionClosed(reason="work_item_cancelled"), view=_view(row))
    if need_team_lock and work_item.work_type_id != pre_work_type_id:
        raise _RetryApplyLock()
    asking_request = await _asking_request_open(session, row.asking_request_id)
    if asking_request is None:
        return ApplyOutcome(result=DecisionClosed(reason="not_governed"), view=_view(row))
    row = await _decision_row(session, decision.question_id, lock=True)
    if row is None:
        raise DecisionNotFound(str(decision.question_id))
    receipt = await _receipt(session, decision)
    if receipt is not None:
        return ApplyOutcome(result=_replayed(receipt, row), view=_view(row))

    if row.state == BINDING_REMOVED:
        return ApplyOutcome(result=DecisionClosed(reason="not_governed"), view=_view(row))
    if row.state != OUTSTANDING:
        _record(session, decision, row, "superseded")
        return ApplyOutcome(result=DecisionSuperseded(by=_resolution(row)), view=_view(row))
    required = _level(row.required_level)
    if decision.question_version != row.question_version or decision.displayed_level != required:
        _record(session, decision, row, "stale")
        stale = DecisionStale(question_version=row.question_version, required_level=required)
        return ApplyOutcome(result=stale, view=_view(row))
    if decision.choice == "always" and not row.offered_always:
        _record(session, decision, row, "choice_not_offered")
        return ApplyOutcome(result=DecisionRefused(reason="choice_not_offered"), view=_view(row))

    policy_version: int | None = None
    if decision.choice == "always":
        assert isinstance(required, AutonomyLevel)
        if policy is None or (
            policy.has_other_enabled_trigger
            and await coworker_policy.spans_other_repositories_in(
                session, policy.team_id, _view(row).workflow.repository
            )
        ):
            _record(session, decision, row, "choice_not_offered")
            refusal = DecisionRefused(reason="choice_not_offered")
            return ApplyOutcome(result=refusal, view=_view(row))
        current = policy.effective
        bound = _offer_binding(asking_request, row.id)
        if current.version != row.offered_policy_version or bound != (
            str(policy.team_id),
            str(policy.work_type_id),
        ):
            return await _refresh(session, decision, row, asking_request, policy, on_change)
        changed = await coworker_team_store.set_work_type_autonomy_in(
            session,
            policy.team_id,
            policy.work_type_id,
            required,
            current.version,
            decision.actor,
        )
        if isinstance(changed, PolicyConflict):
            # Unreachable: the team row is locked by this transaction.
            raise RuntimeError(f"policy moved under its lock: {changed}")
        policy_version = changed.version

    continuation = await _continue(session, work_item, row, decision.actor)
    await session.execute(
        update(FactoryWorkItemDecision)
        .where(FactoryWorkItemDecision.id == row.id)
        .values(
            state=ALWAYS_ALLOWED if decision.choice == "always" else ALLOWED_ONCE,
            choice=decision.choice,
            actor_id=decision.actor.id,
            actor_login=decision.actor.login,
            surface=decision.receipt.surface,
            source_id=decision.receipt.source_id,
            policy_version=policy_version,
            continuation_request_id=continuation,
            resolved_at=func.clock_timestamp(),
            github_comment_state="pending",
            github_body_sha256=None,
            updated_at=func.clock_timestamp(),
        )
    )
    row = await _decision_row(session, row.id)
    assert row is not None
    _record(session, decision, row, row.state)
    await session.flush()
    view = _view(row)
    for hook in on_change:
        await hook(session, view)
    return ApplyOutcome(result=_resolution(row), view=view)


async def _locked_effective(
    session: AsyncSession,
    row: FactoryWorkItemDecision,
    work_type_id: uuid.UUID | None,
) -> coworker_policy.WorkTypePolicy | None:
    """The governing work type's policy under the team ``FOR UPDATE`` lock; None when gone.
    The caller holds the agent row ``FOR KEY SHARE`` and takes no item row lock yet."""

    return await coworker_policy.resolve_work_type_policy_in(
        session,
        agent_id=row.agent_id,
        work_type_id=work_type_id,
        workflow=_view(row).workflow,
        lock="update",
    )


async def _refresh(
    session: AsyncSession,
    decision: Decision,
    row: FactoryWorkItemDecision,
    asking_request: ExecutionRequest,
    policy: coworker_policy.WorkTypePolicy,
    on_change: Sequence[DecisionHook],
) -> ApplyOutcome:
    """Re-present the offer under the current policy; nothing else is written."""

    current = policy.effective
    await session.execute(
        update(FactoryWorkItemDecision)
        .where(FactoryWorkItemDecision.id == row.id)
        .values(
            question_version=FactoryWorkItemDecision.question_version + 1,
            effective_level=int(current.level),
            effective_source=current.source,
            offered_policy_version=current.version,
            github_comment_state="pending",
            github_body_sha256=None,
            updated_at=func.clock_timestamp(),
        )
    )
    asking_request.publication_scope_verdict = _offer_binding_payload(row.id, policy)
    refreshed = await _decision_row(session, row.id)
    assert refreshed is not None
    _record(session, decision, refreshed, "stale")
    await session.flush()
    view = _view(refreshed)
    for hook in on_change:
        await hook(session, view)
    stale = DecisionStale(
        question_version=refreshed.question_version,
        required_level=_level(refreshed.required_level),
    )
    return ApplyOutcome(result=stale, view=view)


async def _continue(
    session: AsyncSession, work_item: WorkItem, row: FactoryWorkItemDecision, actor: Actor
) -> uuid.UUID:
    """Create the continuation request in a savepoint (the lifecycle calls commit)."""

    from . import workitem_dispatch
    from .workitems.lifecycle import WorkItemOutcome

    registry = forges_registry(get_settings())
    kind, address, conversation = reply_route(
        registry, work_item.tracker_issue, work_item.repository.path
    )
    revision = workitem_dispatch.TicketRevision(
        objective=issue_link(registry, work_item.tracker_issue, work_item.repository),
        requester=f"{work_item.tracker_kind}:{actor.id}:{actor.login}",
        kind=kind,
        address=address,
        reply_conversation_id=conversation,
    )
    request_id = continuation_request_id(row.id)
    async with AsyncSession(
        bind=await session.connection(),
        join_transaction_mode="create_savepoint",
        expire_on_commit=False,
    ) as transaction:
        created = await workitem_dispatch.create_answer_request(
            transaction, work_item=work_item, request_id=request_id, revision=revision
        )
    if not isinstance(created, WorkItemOutcome):
        raise ContinuationUnavailable(str(created.code))
    return request_id
