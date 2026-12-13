"""Co-worker team store: the tenant-scoped team and work type authority (ADR 0307)."""

from __future__ import annotations

import re
import uuid
from collections import defaultdict
from dataclasses import dataclass
from datetime import datetime
from enum import Enum
from typing import Any, Final, Literal, cast

from sqlalchemy import func, select, update
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from .factory_autonomy import (
    INITIAL_FACTORY_LEVEL,
    AutonomyLevel,
    BoundWorkflow,
    EffectivePolicy,
    PolicyConflict,
    PolicySource,
    PolicyUpdated,
)
from .factory_autonomy_levels import MAX_WORKFLOW_ID
from .forges.config import ForgesConfig
from .forges.types import Actor, RepositoryRef
from .models import (
    Agent,
    AgentChannel,
    CoworkerTeam,
    CoworkerTeamMember,
    CoworkerTeamOwner,
    CoworkerTeamScope,
    CoworkerWorkType,
    CoworkerWorkTypeTrigger,
    Principal,
)

SELECTED_ISSUE_SLUG: Final = "selected-issue"
SCHEDULED_CI_REPAIR_SLUG: Final = "scheduled-ci-repair"
type ScopeKind = Literal["repository", "tracker", "connection"]
type TriggerKind = Literal["label", "ci_workflow", "slack_kickoff", "manual_api"]
type AdmissionMode = Literal["allow", "deny"]

_SELECTED_ISSUE_DEFAULTS: Final[dict[str, str]] = {
    "name": "Selected issue",
    "objective": "Implement the requested tracker issue or kickoff task.",
    "acceptable_result": "A reviewed pull request addressing the issue with checks passing.",
    "admission_rule": "Admit labelled tracker issues, Slack kickoffs, and manual API admissions.",
}
_SCHEDULED_CI_DEFAULTS: Final[dict[str, str]] = {
    "name": "Scheduled CI repair",
    "objective": "Investigate and fix a failing scheduled CI workflow test.",
    "acceptable_result": "A pull request resolving the failing CI test with checks passing.",
    "admission_rule": "Admit failures from enrolled scheduled CI workflows.",
}


class _Unset(Enum):
    UNSET = "unset"


UNSET: Final = _Unset.UNSET


class TeamNotFound(LookupError):
    """Unknown team, or outside the tenant filter."""


class WorkTypeNotFound(LookupError):
    """Unknown work type on the team."""


class AgentNotFound(LookupError):
    """Unknown or other-tenant agent."""


class PrincipalNotFound(LookupError):
    """Unknown or other-tenant owner principal."""


class TeamSlugExists(ValueError):
    """A team with this slug already exists in the tenant."""


class WorkTypeSlugExists(ValueError):
    """A work type with this slug already exists on the team."""


class AgentAlreadyAssigned(ValueError):
    """The agent already belongs to a co-worker team."""

    def __init__(self, agent_id: uuid.UUID) -> None:
        super().__init__(str(agent_id))
        self.agent_id = agent_id


class TriggerConflict(ValueError):
    """The trigger set conflicts with an enabled trigger on the team."""


class WorkTypeInUse(ValueError):
    """A work item still references the work type."""


class TeamInUse(ValueError):
    """A work item still references the team."""


class TeamHasMembers(ValueError):
    """The team still has member agents."""


class RepositoryNotBound(ValueError):
    """No binding of this deployment's forges config lists the repository."""


def repository_bound(forges: ForgesConfig, repository: RepositoryRef) -> bool:
    """Whether a binding of this deployment's forges config lists ``repository``.

    Matched by immutable identity only: the code host's kind and host, and the
    project id. The path never decides.
    """

    for binding in forges.bindings:
        for repo in binding.repos:
            host = forges.code_host(repo.code_host)
            if (host.kind, host.host, repo.project_id) == (
                repository.kind,
                repository.host,
                repository.project_id,
            ):
                return True
    return False


@dataclass(frozen=True)
class ScopeSpec:
    resource_kind: ScopeKind
    provider_kind: str
    host: str
    external_id: str
    display_name: str


@dataclass(frozen=True)
class TriggerSpec:
    trigger_kind: TriggerKind
    workflow: BoundWorkflow | None = None
    enabled: bool = True


@dataclass(frozen=True)
class WorkTypeSpec:
    slug: str
    name: str
    objective: str
    acceptable_result: str
    admission_rule: str
    triggers: tuple[TriggerSpec, ...] = ()
    admission_mode: AdmissionMode = "allow"
    autonomy_override: AutonomyLevel | None = None
    question_policy: str | None = None


@dataclass(frozen=True)
class TeamCreate:
    tenant_id: uuid.UUID
    slug: str
    name: str
    description: str = ""
    owner_principal_ids: tuple[uuid.UUID, ...] = ()
    scopes: tuple[ScopeSpec, ...] = ()
    member_agent_ids: tuple[uuid.UUID, ...] = ()
    default_autonomy_level: AutonomyLevel = INITIAL_FACTORY_LEVEL
    default_question_policy: str = ""


@dataclass(frozen=True)
class TeamPatch:
    name: str | _Unset = UNSET
    description: str | _Unset = UNSET
    owner_principal_ids: tuple[uuid.UUID, ...] | _Unset = UNSET
    scopes: tuple[ScopeSpec, ...] | _Unset = UNSET
    member_agent_ids: tuple[uuid.UUID, ...] | _Unset = UNSET
    default_autonomy_level: AutonomyLevel | _Unset = UNSET
    default_question_policy: str | _Unset = UNSET


@dataclass(frozen=True)
class DefaultTeamSeed:
    default_level: AutonomyLevel = INITIAL_FACTORY_LEVEL
    policy_version: int = 1
    legacy_policy_version: int | None = None
    ci_workflow: BoundWorkflow | None = None
    ci_override: AutonomyLevel | None = None
    actor: Actor | None = None


@dataclass(frozen=True)
class OwnerReadback:
    principal_id: uuid.UUID
    display_name: str | None
    email: str | None


@dataclass(frozen=True)
class ScopeReadback:
    id: uuid.UUID
    resource_kind: ScopeKind
    provider_kind: str
    host: str
    external_id: str
    display_name: str


@dataclass(frozen=True)
class MemberReadback:
    agent_id: uuid.UUID
    agent_name: str
    assigned_at: datetime


@dataclass(frozen=True)
class TriggerReadback:
    id: uuid.UUID
    trigger_kind: TriggerKind
    workflow: BoundWorkflow | None
    enabled: bool
    created_at: datetime


@dataclass(frozen=True)
class WorkTypeReadback:
    id: uuid.UUID
    slug: str
    name: str
    objective: str
    acceptable_result: str
    triggers: tuple[TriggerReadback, ...]
    admission_mode: AdmissionMode
    admission_rule: str
    autonomy_override: AutonomyLevel | None
    effective: EffectivePolicy
    question_policy: str | None
    effective_question_policy: str
    updated_by: Actor | None
    updated_at: datetime | None


@dataclass(frozen=True)
class TeamReadback:
    id: uuid.UUID
    tenant_id: uuid.UUID
    slug: str
    name: str
    description: str
    owners: tuple[OwnerReadback, ...]
    scopes: tuple[ScopeReadback, ...]
    members: tuple[MemberReadback, ...]
    memory_scope_key: str
    default_autonomy_level: AutonomyLevel
    default_question_policy: str
    work_types: tuple[WorkTypeReadback, ...]
    seeded_selected_work_type_id: uuid.UUID | None
    seeded_ci_work_type_id: uuid.UUID | None
    version: int
    policy_version: int
    created_at: datetime
    updated_by: Actor | None
    updated_at: datetime | None


@dataclass(frozen=True)
class TeamWritten:
    team: TeamReadback
    changed: bool


@dataclass(frozen=True)
class TeamConflict:
    current: TeamReadback


@dataclass(frozen=True)
class EnsuredTeam:
    team_id: uuid.UUID
    created: bool


def _level(value: object) -> AutonomyLevel:
    if isinstance(value, bool) or not isinstance(value, int):
        raise ValueError(f"an autonomy level is an integer 0..4, not {value!r}")
    return AutonomyLevel(value)


def _validate_actor(actor: Actor) -> None:
    if not actor.id.strip() or not actor.login.strip():
        raise ValueError("actor id and login must not be blank")


def _validate_workflow(workflow: BoundWorkflow) -> None:
    repository = workflow.repository
    for name, value in (
        ("kind", repository.kind),
        ("host", repository.host),
        ("project_id", repository.project_id),
        ("path", repository.path),
    ):
        if not value.strip():
            raise ValueError(f"repository {name} must not be blank")
    workflow_id = workflow.workflow_id
    if isinstance(workflow_id, bool) or not 1 <= workflow_id <= MAX_WORKFLOW_ID:
        raise ValueError(f"workflow_id must be an integer from 1 to {MAX_WORKFLOW_ID}")


def _actor_or_none(updated_by_id: str | None, updated_by_login: str | None) -> Actor | None:
    if updated_by_id is None or updated_by_login is None:
        return None
    return Actor(id=updated_by_id, login=updated_by_login)


def _effective(
    default_level: int, override_level: int | None, policy_version: int
) -> EffectivePolicy:
    source: PolicySource = "default" if override_level is None else "override"
    level = default_level if override_level is None else override_level
    return EffectivePolicy(level=AutonomyLevel(level), version=policy_version, source=source)


def _seeded_slug(agent_name: str, team_id: uuid.UUID) -> str:
    slugified = re.sub(r"[^a-z0-9]+", "-", agent_name.lower()).strip("-")
    slugified = slugified[:48].rstrip("-")
    if slugified:
        return f"{slugified}-{team_id.hex[:8]}"
    return f"team-{team_id.hex[:8]}"


def _seeded_name(agent_name: str, fallback_slug: str) -> str:
    trimmed = agent_name.strip()
    if not trimmed:
        return fallback_slug
    return agent_name[:120] if len(agent_name) > 120 else agent_name


def _constraint_name(exc: IntegrityError) -> str | None:
    obj: Any = getattr(exc, "orig", None)
    seen: set[int] = set()
    while obj is not None and id(obj) not in seen:
        seen.add(id(obj))
        value = getattr(obj, "constraint_name", None)
        if value is not None:
            return str(value)
        obj = getattr(obj, "__cause__", None)
    return None


def _raise_mapped_integrity_error(
    exc: IntegrityError, *, agent_id_hint: uuid.UUID | None = None
) -> None:
    name = _constraint_name(exc)
    if name is None:
        raise exc
    if name.startswith("uq_coworker_triggers_"):
        raise TriggerConflict(name) from exc
    if name == "uq_coworker_work_types_team_slug":
        raise WorkTypeSlugExists(name) from exc
    if name == "uq_coworker_teams_tenant_slug":
        raise TeamSlugExists(name) from exc
    if name == "uq_coworker_team_members_agent_id" and agent_id_hint is not None:
        raise AgentAlreadyAssigned(agent_id_hint) from exc
    raise exc


async def _hydrate_teams_in(
    session: AsyncSession, teams: list[CoworkerTeam]
) -> tuple[TeamReadback, ...]:
    if not teams:
        return ()
    team_ids = [team.id for team in teams]

    owner_rows = (
        await session.execute(
            select(
                CoworkerTeamOwner.team_id,
                CoworkerTeamOwner.principal_id,
                Principal.display_name,
                Principal.email,
            )
            .join(Principal, Principal.id == CoworkerTeamOwner.principal_id)
            .where(CoworkerTeamOwner.team_id.in_(team_ids))
            .order_by(CoworkerTeamOwner.added_at, CoworkerTeamOwner.principal_id)
        )
    ).all()
    owners_by_team: dict[uuid.UUID, list[OwnerReadback]] = defaultdict(list)
    for owner_row in owner_rows:
        owners_by_team[owner_row.team_id].append(
            OwnerReadback(
                principal_id=owner_row.principal_id,
                display_name=owner_row.display_name,
                email=owner_row.email,
            )
        )

    scope_rows = (
        await session.execute(
            select(
                CoworkerTeamScope.team_id,
                CoworkerTeamScope.id,
                CoworkerTeamScope.resource_kind,
                CoworkerTeamScope.provider_kind,
                CoworkerTeamScope.host,
                CoworkerTeamScope.external_id,
                CoworkerTeamScope.display_name,
            )
            .where(CoworkerTeamScope.team_id.in_(team_ids))
            .order_by(
                CoworkerTeamScope.resource_kind,
                CoworkerTeamScope.provider_kind,
                CoworkerTeamScope.host,
                CoworkerTeamScope.external_id,
                CoworkerTeamScope.id,
            )
        )
    ).all()
    scopes_by_team: dict[uuid.UUID, list[ScopeReadback]] = defaultdict(list)
    for scope_row in scope_rows:
        scopes_by_team[scope_row.team_id].append(
            ScopeReadback(
                id=scope_row.id,
                resource_kind=cast(ScopeKind, scope_row.resource_kind),
                provider_kind=scope_row.provider_kind,
                host=scope_row.host,
                external_id=scope_row.external_id,
                display_name=scope_row.display_name,
            )
        )

    member_rows = (
        await session.execute(
            select(
                CoworkerTeamMember.team_id,
                CoworkerTeamMember.agent_id,
                Agent.name,
                CoworkerTeamMember.assigned_at,
            )
            .join(Agent, Agent.id == CoworkerTeamMember.agent_id)
            .where(CoworkerTeamMember.team_id.in_(team_ids))
            .order_by(Agent.name, CoworkerTeamMember.agent_id)
        )
    ).all()
    members_by_team: dict[uuid.UUID, list[MemberReadback]] = defaultdict(list)
    for member_row in member_rows:
        members_by_team[member_row.team_id].append(
            MemberReadback(
                agent_id=member_row.agent_id,
                agent_name=member_row.name,
                assigned_at=member_row.assigned_at,
            )
        )

    trigger_rows = (
        await session.execute(
            select(
                CoworkerWorkTypeTrigger.work_type_id,
                CoworkerWorkTypeTrigger.id,
                CoworkerWorkTypeTrigger.trigger_kind,
                CoworkerWorkTypeTrigger.repo_kind,
                CoworkerWorkTypeTrigger.repo_host,
                CoworkerWorkTypeTrigger.repo_project_id,
                CoworkerWorkTypeTrigger.repo_path,
                CoworkerWorkTypeTrigger.workflow_id,
                CoworkerWorkTypeTrigger.enabled,
                CoworkerWorkTypeTrigger.created_at,
            )
            .where(CoworkerWorkTypeTrigger.team_id.in_(team_ids))
            .order_by(
                CoworkerWorkTypeTrigger.trigger_kind,
                CoworkerWorkTypeTrigger.repo_kind,
                CoworkerWorkTypeTrigger.repo_host,
                CoworkerWorkTypeTrigger.repo_project_id,
                CoworkerWorkTypeTrigger.workflow_id,
                CoworkerWorkTypeTrigger.id,
            )
        )
    ).all()
    triggers_by_wt: dict[uuid.UUID, list[TriggerReadback]] = defaultdict(list)
    for trigger_row in trigger_rows:
        workflow: BoundWorkflow | None = None
        if trigger_row.trigger_kind == "ci_workflow":
            assert (
                trigger_row.repo_kind is not None
                and trigger_row.repo_host is not None
                and trigger_row.repo_project_id is not None
                and trigger_row.repo_path is not None
                and trigger_row.workflow_id is not None
            )
            workflow = BoundWorkflow(
                repository=RepositoryRef(
                    kind=trigger_row.repo_kind,
                    host=trigger_row.repo_host,
                    project_id=trigger_row.repo_project_id,
                    path=trigger_row.repo_path,
                ),
                workflow_id=int(trigger_row.workflow_id),
            )
        triggers_by_wt[trigger_row.work_type_id].append(
            TriggerReadback(
                id=trigger_row.id,
                trigger_kind=cast(TriggerKind, trigger_row.trigger_kind),
                workflow=workflow,
                enabled=bool(trigger_row.enabled),
                created_at=trigger_row.created_at,
            )
        )

    wt_rows = (
        await session.execute(
            select(CoworkerWorkType)
            .where(CoworkerWorkType.team_id.in_(team_ids))
            .order_by(CoworkerWorkType.slug)
            .execution_options(populate_existing=True)
        )
    ).scalars().all()
    wts_by_team: dict[uuid.UUID, list[CoworkerWorkType]] = defaultdict(list)
    for wt in wt_rows:
        wts_by_team[wt.team_id].append(wt)

    readbacks: list[TeamReadback] = []
    for team in sorted(teams, key=lambda item: (item.slug, item.id)):
        work_types = tuple(
            WorkTypeReadback(
                id=wt.id,
                slug=wt.slug,
                name=wt.name,
                objective=wt.objective,
                acceptable_result=wt.acceptable_result,
                triggers=tuple(triggers_by_wt.get(wt.id, ())),
                admission_mode=cast(AdmissionMode, wt.admission_mode),
                admission_rule=wt.admission_rule,
                autonomy_override=(
                    None if wt.autonomy_override is None else AutonomyLevel(wt.autonomy_override)
                ),
                effective=_effective(
                    team.default_autonomy_level, wt.autonomy_override, team.policy_version
                ),
                question_policy=wt.question_policy,
                effective_question_policy=(
                    team.default_question_policy
                    if wt.question_policy is None
                    else wt.question_policy
                ),
                updated_by=_actor_or_none(wt.updated_by_id, wt.updated_by_login),
                updated_at=wt.updated_at,
            )
            for wt in wts_by_team.get(team.id, ())
        )
        readbacks.append(
            TeamReadback(
                id=team.id,
                tenant_id=team.tenant_id,
                slug=team.slug,
                name=team.name,
                description=team.description,
                owners=tuple(owners_by_team.get(team.id, ())),
                scopes=tuple(scopes_by_team.get(team.id, ())),
                members=tuple(members_by_team.get(team.id, ())),
                memory_scope_key=team.memory_scope_key,
                default_autonomy_level=AutonomyLevel(team.default_autonomy_level),
                default_question_policy=team.default_question_policy,
                work_types=work_types,
                seeded_selected_work_type_id=team.seeded_selected_work_type_id,
                seeded_ci_work_type_id=team.seeded_ci_work_type_id,
                version=team.version,
                policy_version=team.policy_version,
                created_at=team.created_at,
                updated_by=_actor_or_none(team.updated_by_id, team.updated_by_login),
                updated_at=team.updated_at,
            )
        )
    return tuple(readbacks)


async def team_id_for_agent_in(session: AsyncSession, agent_id: uuid.UUID) -> uuid.UUID | None:
    result: uuid.UUID | None = await session.scalar(
        select(CoworkerTeamMember.team_id).where(CoworkerTeamMember.agent_id == agent_id)
    )
    return result


async def lock_team_in(session: AsyncSession, team_id: uuid.UUID, *, share: bool = False) -> bool:
    stmt = select(CoworkerTeam.id).where(CoworkerTeam.id == team_id)
    stmt = stmt.with_for_update(read=True) if share else stmt.with_for_update()
    return (await session.scalar(stmt)) is not None


async def lock_team_for_agent_in(
    session: AsyncSession, agent_id: uuid.UUID, *, share: bool = False
) -> uuid.UUID | None:
    seen: set[uuid.UUID] = set()
    while True:
        team_id = await team_id_for_agent_in(session, agent_id)
        if team_id is None:
            return None
        if team_id in seen:
            return team_id
        locked = await lock_team_in(session, team_id, share=share)
        seen.add(team_id)
        current = await team_id_for_agent_in(session, agent_id)
        if locked and current == team_id:
            return team_id
        if current is None:
            return None


async def read_team_in(
    session: AsyncSession, team_id: uuid.UUID, *, tenant_id: uuid.UUID | None = None
) -> TeamReadback:
    stmt = select(CoworkerTeam).where(CoworkerTeam.id == team_id)
    if tenant_id is not None:
        stmt = stmt.where(CoworkerTeam.tenant_id == tenant_id)
    team = (
        await session.execute(
            stmt.with_for_update(read=True).execution_options(populate_existing=True)
        )
    ).scalar_one_or_none()
    if team is None:
        raise TeamNotFound(str(team_id))
    (readback,) = await _hydrate_teams_in(session, [team])
    return readback


async def read_team_for_agent_in(
    session: AsyncSession, agent_id: uuid.UUID, *, tenant_id: uuid.UUID | None = None
) -> TeamReadback | None:
    agent_stmt = select(Agent.id).where(Agent.id == agent_id)
    if tenant_id is not None:
        agent_stmt = agent_stmt.where(Agent.tenant_id == tenant_id)
    if await session.scalar(agent_stmt) is None:
        raise AgentNotFound(str(agent_id))
    team_id = await lock_team_for_agent_in(session, agent_id, share=True)
    if team_id is None:
        return None
    return await read_team_in(session, team_id, tenant_id=tenant_id)


async def list_teams_in(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID | None,
    agent_id: uuid.UUID | None = None,
) -> tuple[TeamReadback, ...]:
    if agent_id is not None:
        team = await read_team_for_agent_in(session, agent_id, tenant_id=tenant_id)
        return () if team is None else (team,)
    stmt = select(CoworkerTeam)
    if tenant_id is not None:
        stmt = stmt.where(CoworkerTeam.tenant_id == tenant_id)
    # Lock in ascending id order for deadlock freedom; hydrate sorts by slug.
    teams = list(
        (
            await session.execute(
                stmt.order_by(CoworkerTeam.id)
                .with_for_update(read=True)
                .execution_options(populate_existing=True)
            )
        )
        .scalars()
        .all()
    )
    return await _hydrate_teams_in(session, teams)


async def create_team_in(session: AsyncSession, data: TeamCreate, actor: Actor) -> TeamReadback:
    raise NotImplementedError


async def patch_team_in(
    session: AsyncSession,
    team_id: uuid.UUID,
    patch: TeamPatch,
    expected_version: int,
    actor: Actor,
    *,
    tenant_id: uuid.UUID | None = None,
) -> TeamWritten | TeamConflict:
    raise NotImplementedError


async def delete_team_in(
    session: AsyncSession,
    team_id: uuid.UUID,
    expected_version: int,
    *,
    tenant_id: uuid.UUID | None = None,
) -> TeamConflict | None:
    raise NotImplementedError


async def upsert_work_type_in(
    session: AsyncSession,
    team_id: uuid.UUID,
    work_type_id: uuid.UUID | None,
    spec: WorkTypeSpec,
    expected_version: int,
    actor: Actor,
    forges: ForgesConfig,
    *,
    tenant_id: uuid.UUID | None = None,
) -> TeamWritten | TeamConflict:
    raise NotImplementedError


async def delete_work_type_in(
    session: AsyncSession,
    team_id: uuid.UUID,
    work_type_id: uuid.UUID,
    expected_version: int,
    actor: Actor,
    *,
    tenant_id: uuid.UUID | None = None,
) -> TeamWritten | TeamConflict:
    raise NotImplementedError


async def ensure_default_team_in(
    session: AsyncSession, agent_id: uuid.UUID, seed: DefaultTeamSeed = DefaultTeamSeed()
) -> EnsuredTeam:
    default_level = _level(seed.default_level)
    if isinstance(seed.policy_version, bool) or seed.policy_version < 1:
        raise ValueError(f"policy_version must be >= 1, not {seed.policy_version!r}")
    if seed.legacy_policy_version is not None and (
        isinstance(seed.legacy_policy_version, bool) or seed.legacy_policy_version < 0
    ):
        raise ValueError(
            f"legacy_policy_version must be >= 0, not {seed.legacy_policy_version!r}"
        )
    if seed.ci_workflow is not None:
        _validate_workflow(seed.ci_workflow)
    ci_override_int = None if seed.ci_override is None else int(_level(seed.ci_override))
    if seed.actor is not None:
        _validate_actor(seed.actor)

    # Caller already holds agents FOR KEY SHARE; do not acquire an agent lock here.
    agent_row = (
        await session.execute(
            select(Agent.id, Agent.tenant_id, Agent.name).where(Agent.id == agent_id)
        )
    ).one_or_none()
    if agent_row is None:
        raise AgentNotFound(str(agent_id))

    while True:
        existing_team_id = await team_id_for_agent_in(session, agent_id)
        if existing_team_id is not None:
            return EnsuredTeam(team_id=existing_team_id, created=False)

        team_id = uuid.uuid4()
        slug = _seeded_slug(agent_row.name, team_id)
        team_name = _seeded_name(agent_row.name, slug)
        team_values: dict[str, Any] = {
            "id": team_id,
            "tenant_id": agent_row.tenant_id,
            "slug": slug,
            "name": team_name,
            "description": "",
            "memory_scope_key": f"team:{team_id}",
            "default_autonomy_level": int(default_level),
            "default_question_policy": "",
            "legacy_policy_version": seed.legacy_policy_version,
            "version": 1,
            "policy_version": seed.policy_version,
        }
        if seed.actor is not None:
            team_values |= {
                "updated_by_id": seed.actor.id,
                "updated_by_login": seed.actor.login,
                "updated_at": func.now(),
            }

        won = False
        async with session.begin_nested() as savepoint:
            await session.execute(pg_insert(CoworkerTeam).values(**team_values))
            inserted_agent = await session.scalar(
                pg_insert(CoworkerTeamMember)
                .values(team_id=team_id, tenant_id=agent_row.tenant_id, agent_id=agent_id)
                .on_conflict_do_nothing(index_elements=[CoworkerTeamMember.agent_id])
                .returning(CoworkerTeamMember.agent_id)
            )
            if inserted_agent is None:
                await savepoint.rollback()
            else:
                won = True
                selected_wt_id = uuid.uuid4()
                ci_wt_id = uuid.uuid4()
                await session.execute(
                    pg_insert(CoworkerWorkType).values(
                        id=selected_wt_id,
                        team_id=team_id,
                        tenant_id=agent_row.tenant_id,
                        slug=SELECTED_ISSUE_SLUG,
                        name=_SELECTED_ISSUE_DEFAULTS["name"],
                        objective=_SELECTED_ISSUE_DEFAULTS["objective"],
                        acceptable_result=_SELECTED_ISSUE_DEFAULTS["acceptable_result"],
                        admission_mode="allow",
                        admission_rule=_SELECTED_ISSUE_DEFAULTS["admission_rule"],
                        autonomy_override=None,
                        question_policy=None,
                    )
                )
                await session.execute(
                    pg_insert(CoworkerWorkTypeTrigger).values(
                        [
                            {
                                "id": uuid.uuid4(),
                                "tenant_id": agent_row.tenant_id,
                                "team_id": team_id,
                                "work_type_id": selected_wt_id,
                                "trigger_kind": kind,
                                "enabled": True,
                            }
                            for kind in ("label", "slack_kickoff", "manual_api")
                        ]
                    )
                )

                ci_wt_values: dict[str, Any] = {
                    "id": ci_wt_id,
                    "team_id": team_id,
                    "tenant_id": agent_row.tenant_id,
                    "slug": SCHEDULED_CI_REPAIR_SLUG,
                    "name": _SCHEDULED_CI_DEFAULTS["name"],
                    "objective": _SCHEDULED_CI_DEFAULTS["objective"],
                    "acceptable_result": _SCHEDULED_CI_DEFAULTS["acceptable_result"],
                    "admission_mode": "allow",
                    "admission_rule": _SCHEDULED_CI_DEFAULTS["admission_rule"],
                    "autonomy_override": ci_override_int,
                    "question_policy": None,
                }
                if seed.actor is not None and (
                    seed.ci_workflow is not None or ci_override_int is not None
                ):
                    ci_wt_values |= {
                        "updated_by_id": seed.actor.id,
                        "updated_by_login": seed.actor.login,
                        "updated_at": func.now(),
                    }
                await session.execute(pg_insert(CoworkerWorkType).values(**ci_wt_values))
                if seed.ci_workflow is not None:
                    repo = seed.ci_workflow.repository
                    await session.execute(
                        pg_insert(CoworkerWorkTypeTrigger).values(
                            id=uuid.uuid4(),
                            tenant_id=agent_row.tenant_id,
                            team_id=team_id,
                            work_type_id=ci_wt_id,
                            trigger_kind="ci_workflow",
                            repo_kind=repo.kind,
                            repo_host=repo.host,
                            repo_project_id=repo.project_id,
                            repo_path=repo.path,
                            workflow_id=seed.ci_workflow.workflow_id,
                            enabled=True,
                        )
                    )

                await session.execute(
                    update(CoworkerTeam)
                    .where(CoworkerTeam.id == team_id)
                    .values(
                        seeded_selected_work_type_id=selected_wt_id,
                        seeded_ci_work_type_id=ci_wt_id,
                    )
                )

                channel_rows = (
                    await session.execute(
                        select(AgentChannel.kind, AgentChannel.address).where(
                            AgentChannel.agent_id == agent_id
                        )
                    )
                ).all()
                seen_scopes: set[tuple[str, str, str, str]] = set()
                scope_values: list[dict[str, Any]] = []
                for kind, address in channel_rows:
                    scope = scope_for_binding(kind, address)
                    if scope is None or not scope.external_id.strip():
                        continue
                    key = (
                        scope.resource_kind,
                        scope.provider_kind,
                        scope.host,
                        scope.external_id,
                    )
                    if key in seen_scopes:
                        continue
                    seen_scopes.add(key)
                    scope_values.append(
                        {
                            "id": uuid.uuid4(),
                            "tenant_id": agent_row.tenant_id,
                            "team_id": team_id,
                            "resource_kind": scope.resource_kind,
                            "provider_kind": scope.provider_kind,
                            "host": scope.host,
                            "external_id": scope.external_id,
                            "display_name": scope.display_name,
                        }
                    )
                if scope_values:
                    await session.execute(
                        pg_insert(CoworkerTeamScope)
                        .values(scope_values)
                        .on_conflict_do_nothing(constraint="uq_coworker_team_scopes_identity")
                    )

        if won:
            return EnsuredTeam(team_id=team_id, created=True)
        winner_team_id = await team_id_for_agent_in(session, agent_id)
        if winner_team_id is not None:
            return EnsuredTeam(team_id=winner_team_id, created=False)


async def add_binding_scope_in(
    session: AsyncSession, agent_id: uuid.UUID, kind: str, address: str
) -> bool:
    scope = scope_for_binding(kind, address)
    if scope is None:
        return False
    if not scope.external_id.strip():
        raise ValueError("binding address must not be blank")
    team_id = await lock_team_for_agent_in(session, agent_id, share=False)
    if team_id is None:
        return False
    tenant_id = await session.scalar(
        select(CoworkerTeam.tenant_id).where(CoworkerTeam.id == team_id)
    )
    if tenant_id is None:
        return False
    async with session.begin_nested():
        inserted = await session.scalar(
            pg_insert(CoworkerTeamScope)
            .values(
                id=uuid.uuid4(),
                tenant_id=tenant_id,
                team_id=team_id,
                resource_kind=scope.resource_kind,
                provider_kind=scope.provider_kind,
                host=scope.host,
                external_id=scope.external_id,
                display_name=scope.display_name,
            )
            .on_conflict_do_nothing(constraint="uq_coworker_team_scopes_identity")
            .returning(CoworkerTeamScope.id)
        )
        if inserted is None:
            return False
        await session.execute(
            update(CoworkerTeam)
            .where(CoworkerTeam.id == team_id)
            .values(version=CoworkerTeam.version + 1)
        )
    return True


def scope_for_binding(kind: str, address: str) -> ScopeSpec | None:
    """The team scope a channel binding seeds, or None for kinds outside github, gitlab, jira."""
    if kind in ("github", "gitlab"):
        resource_kind: ScopeKind = "repository"
    elif kind == "jira":
        resource_kind = "tracker"
    else:
        return None
    return ScopeSpec(
        resource_kind=resource_kind,
        provider_kind=kind,
        host="",
        external_id=address,
        display_name=address,
    )


async def set_default_autonomy_in(
    session: AsyncSession,
    team_id: uuid.UUID,
    level: AutonomyLevel,
    expected_policy_version: int,
    actor: Actor,
) -> PolicyUpdated | PolicyConflict:
    validated_level = _level(level)
    _validate_actor(actor)
    row = (
        await session.execute(
            select(
                CoworkerTeam.default_autonomy_level,
                CoworkerTeam.policy_version,
            )
            .where(CoworkerTeam.id == team_id)
            .with_for_update()
        )
    ).one_or_none()
    if row is None:
        raise TeamNotFound(str(team_id))
    if row.policy_version != expected_policy_version:
        return PolicyConflict(current_version=row.policy_version)
    if row.default_autonomy_level == int(validated_level):
        return PolicyUpdated(version=row.policy_version)
    async with session.begin_nested():
        new_policy_version = await session.scalar(
            update(CoworkerTeam)
            .where(CoworkerTeam.id == team_id)
            .values(
                default_autonomy_level=int(validated_level),
                version=CoworkerTeam.version + 1,
                policy_version=CoworkerTeam.policy_version + 1,
                updated_by_id=actor.id,
                updated_by_login=actor.login,
                updated_at=func.now(),
            )
            .returning(CoworkerTeam.policy_version)
        )
    assert new_policy_version is not None
    return PolicyUpdated(version=int(new_policy_version))


async def set_work_type_autonomy_in(
    session: AsyncSession,
    team_id: uuid.UUID,
    work_type_id: uuid.UUID,
    override: AutonomyLevel | None,
    expected_policy_version: int,
    actor: Actor,
) -> PolicyUpdated | PolicyConflict:
    validated_override = None if override is None else _level(override)
    _validate_actor(actor)
    team_row = (
        await session.execute(
            select(CoworkerTeam.policy_version)
            .where(CoworkerTeam.id == team_id)
            .with_for_update()
        )
    ).one_or_none()
    if team_row is None:
        raise TeamNotFound(str(team_id))
    wt_row = (
        await session.execute(
            select(CoworkerWorkType.id, CoworkerWorkType.autonomy_override).where(
                CoworkerWorkType.team_id == team_id,
                CoworkerWorkType.id == work_type_id,
            )
        )
    ).one_or_none()
    if wt_row is None:
        raise WorkTypeNotFound(str(work_type_id))
    if team_row.policy_version != expected_policy_version:
        return PolicyConflict(current_version=team_row.policy_version)
    target_int = None if validated_override is None else int(validated_override)
    if wt_row.autonomy_override == target_int:
        return PolicyUpdated(version=team_row.policy_version)
    async with session.begin_nested():
        await session.execute(
            update(CoworkerWorkType)
            .where(
                CoworkerWorkType.team_id == team_id,
                CoworkerWorkType.id == work_type_id,
            )
            .values(
                autonomy_override=target_int,
                updated_by_id=actor.id,
                updated_by_login=actor.login,
                updated_at=func.now(),
            )
        )
        new_policy_version = await session.scalar(
            update(CoworkerTeam)
            .where(CoworkerTeam.id == team_id)
            .values(
                version=CoworkerTeam.version + 1,
                policy_version=CoworkerTeam.policy_version + 1,
                updated_by_id=actor.id,
                updated_by_login=actor.login,
                updated_at=func.now(),
            )
            .returning(CoworkerTeam.policy_version)
        )
    assert new_policy_version is not None
    return PolicyUpdated(version=int(new_policy_version))


async def enroll_ci_workflow_in(
    session: AsyncSession,
    team_id: uuid.UUID,
    workflow: BoundWorkflow,
    override: AutonomyLevel | None,
    actor: Actor,
    forges: ForgesConfig,
) -> TeamWritten:
    _validate_workflow(workflow)
    validated_override = None if override is None else _level(override)
    _validate_actor(actor)
    if not repository_bound(forges, workflow.repository):
        raise RepositoryNotBound(repr(workflow.repository))

    team_row = (
        await session.execute(
            select(
                CoworkerTeam.id,
                CoworkerTeam.tenant_id,
                CoworkerTeam.seeded_ci_work_type_id,
            )
            .where(CoworkerTeam.id == team_id)
            .with_for_update()
        )
    ).one_or_none()
    if team_row is None:
        raise TeamNotFound(str(team_id))

    repo = workflow.repository
    already_enabled = await session.scalar(
        select(CoworkerWorkTypeTrigger.id).where(
            CoworkerWorkTypeTrigger.team_id == team_id,
            CoworkerWorkTypeTrigger.trigger_kind == "ci_workflow",
            CoworkerWorkTypeTrigger.enabled.is_(True),
            CoworkerWorkTypeTrigger.repo_kind == repo.kind,
            CoworkerWorkTypeTrigger.repo_host == repo.host,
            CoworkerWorkTypeTrigger.repo_project_id == repo.project_id,
            CoworkerWorkTypeTrigger.workflow_id == workflow.workflow_id,
        )
    )
    if already_enabled is not None:
        return TeamWritten(team=await read_team_in(session, team_id), changed=False)

    target_wt_id: uuid.UUID | None = None
    if team_row.seeded_ci_work_type_id is not None:
        target_wt_id = await session.scalar(
            select(CoworkerWorkType.id).where(
                CoworkerWorkType.team_id == team_id,
                CoworkerWorkType.id == team_row.seeded_ci_work_type_id,
            )
        )
    if target_wt_id is None:
        target_wt_id = await session.scalar(
            select(CoworkerWorkType.id).where(
                CoworkerWorkType.team_id == team_id,
                CoworkerWorkType.slug == SCHEDULED_CI_REPAIR_SLUG,
            )
        )

    override_int = None if validated_override is None else int(validated_override)
    try:
        async with session.begin_nested():
            created_wt = target_wt_id is None
            if target_wt_id is None:
                target_wt_id = uuid.uuid4()
                await session.execute(
                    pg_insert(CoworkerWorkType).values(
                        id=target_wt_id,
                        team_id=team_id,
                        tenant_id=team_row.tenant_id,
                        slug=SCHEDULED_CI_REPAIR_SLUG,
                        name=_SCHEDULED_CI_DEFAULTS["name"],
                        objective=_SCHEDULED_CI_DEFAULTS["objective"],
                        acceptable_result=_SCHEDULED_CI_DEFAULTS["acceptable_result"],
                        admission_mode="allow",
                        admission_rule=_SCHEDULED_CI_DEFAULTS["admission_rule"],
                        autonomy_override=override_int,
                        question_policy=None,
                        updated_by_id=actor.id,
                        updated_by_login=actor.login,
                        updated_at=func.now(),
                    )
                )

            existing_disabled_id = await session.scalar(
                select(CoworkerWorkTypeTrigger.id).where(
                    CoworkerWorkTypeTrigger.team_id == team_id,
                    CoworkerWorkTypeTrigger.work_type_id == target_wt_id,
                    CoworkerWorkTypeTrigger.trigger_kind == "ci_workflow",
                    CoworkerWorkTypeTrigger.repo_kind == repo.kind,
                    CoworkerWorkTypeTrigger.repo_host == repo.host,
                    CoworkerWorkTypeTrigger.repo_project_id == repo.project_id,
                    CoworkerWorkTypeTrigger.workflow_id == workflow.workflow_id,
                )
            )
            if existing_disabled_id is not None:
                await session.execute(
                    update(CoworkerWorkTypeTrigger)
                    .where(CoworkerWorkTypeTrigger.id == existing_disabled_id)
                    .values(enabled=True, repo_path=repo.path)
                )
            else:
                await session.execute(
                    pg_insert(CoworkerWorkTypeTrigger).values(
                        id=uuid.uuid4(),
                        tenant_id=team_row.tenant_id,
                        team_id=team_id,
                        work_type_id=target_wt_id,
                        trigger_kind="ci_workflow",
                        repo_kind=repo.kind,
                        repo_host=repo.host,
                        repo_project_id=repo.project_id,
                        repo_path=repo.path,
                        workflow_id=workflow.workflow_id,
                        enabled=True,
                    )
                )

            if not created_wt:
                await session.execute(
                    update(CoworkerWorkType)
                    .where(
                        CoworkerWorkType.team_id == team_id,
                        CoworkerWorkType.id == target_wt_id,
                    )
                    .values(
                        autonomy_override=override_int,
                        updated_by_id=actor.id,
                        updated_by_login=actor.login,
                        updated_at=func.now(),
                    )
                )

            team_update: dict[str, Any] = {
                "version": CoworkerTeam.version + 1,
                "policy_version": CoworkerTeam.policy_version + 1,
                "updated_by_id": actor.id,
                "updated_by_login": actor.login,
                "updated_at": func.now(),
            }
            if created_wt:
                team_update["seeded_ci_work_type_id"] = target_wt_id
            await session.execute(
                update(CoworkerTeam)
                .where(CoworkerTeam.id == team_id)
                .values(**team_update)
            )
    except IntegrityError as exc:
        _raise_mapped_integrity_error(exc)

    return TeamWritten(team=await read_team_in(session, team_id), changed=True)
