"""Co-worker team store: the tenant-scoped team and work type authority (ADR 0307)."""

from __future__ import annotations

import re
import uuid
from collections import defaultdict
from dataclasses import dataclass
from datetime import datetime
from enum import Enum
from typing import Any, Final, Literal, cast

from sqlalchemy import delete, func, select, update
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from . import coworker_intake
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
    COWORKER_SLUG_REGEX,
    Agent,
    AgentChannel,
    CoworkerIntakeRule,
    CoworkerTeam,
    CoworkerTeamMember,
    CoworkerTeamOwner,
    CoworkerTeamScope,
    CoworkerWorkType,
    CoworkerWorkTypeTrigger,
    Principal,
    WorkItem,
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


class IntakeRuleNotFound(LookupError):
    """Unknown intake rule on the team."""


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
    intake_rules: tuple[coworker_intake.IntakeRuleReadback, ...]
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
    return trimmed[:120].rstrip()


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


_SLUG_RE: Final = re.compile(COWORKER_SLUG_REGEX)
_SCOPE_KINDS: Final = ("repository", "tracker", "connection")
_TRIGGER_KINDS: Final = ("label", "ci_workflow", "slack_kickoff", "manual_api")
_ADMISSION_MODES: Final = ("allow", "deny")

type _ScopeIdentity = tuple[str, str, str, str]
type _TriggerIdentity = tuple[str, str | None, str | None, str | None, int | None]


def _validate_slug(slug: str) -> None:
    if not isinstance(slug, str) or not _SLUG_RE.fullmatch(slug):
        raise ValueError(f"invalid slug {slug!r}")


def _validate_bounded_text(
    value: str, *, field: str, min_trimmed: int, max_len: int
) -> None:
    if not isinstance(value, str) or "\x00" in value:
        raise ValueError(f"{field} must be a string without NUL bytes")
    if len(value) > max_len:
        raise ValueError(f"{field} must be at most {max_len} characters")
    if min_trimmed > 0 and len(value.strip()) < min_trimmed:
        raise ValueError(f"{field} must not be blank")


def _scope_identity(scope: ScopeSpec) -> _ScopeIdentity:
    return (scope.resource_kind, scope.provider_kind, scope.host, scope.external_id)


def _validate_scopes(scopes: tuple[ScopeSpec, ...]) -> list[ScopeSpec]:
    validated: list[ScopeSpec] = []
    seen: set[_ScopeIdentity] = set()
    for scope in scopes:
        if scope.resource_kind not in _SCOPE_KINDS:
            raise ValueError(f"invalid scope resource_kind {scope.resource_kind!r}")
        _validate_bounded_text(
            scope.provider_kind, field="provider_kind", min_trimmed=1, max_len=512
        )
        _validate_bounded_text(scope.host, field="host", min_trimmed=0, max_len=512)
        _validate_bounded_text(
            scope.external_id, field="external_id", min_trimmed=1, max_len=512
        )
        _validate_bounded_text(
            scope.display_name, field="display_name", min_trimmed=1, max_len=512
        )
        key = _scope_identity(scope)
        if key in seen:
            raise ValueError(f"duplicate scope identity {key!r}")
        seen.add(key)
        validated.append(scope)
    return validated


def _trigger_spec_identity(spec: TriggerSpec) -> _TriggerIdentity:
    if spec.trigger_kind == "ci_workflow":
        assert spec.workflow is not None
        repo = spec.workflow.repository
        return (
            spec.trigger_kind,
            repo.kind,
            repo.host,
            repo.project_id,
            spec.workflow.workflow_id,
        )
    return (spec.trigger_kind, None, None, None, None)


def _trigger_row_identity(row: CoworkerWorkTypeTrigger) -> _TriggerIdentity:
    if row.trigger_kind == "ci_workflow":
        return (
            row.trigger_kind,
            row.repo_kind,
            row.repo_host,
            row.repo_project_id,
            None if row.workflow_id is None else int(row.workflow_id),
        )
    return (row.trigger_kind, None, None, None, None)


def _validate_triggers(
    triggers: tuple[TriggerSpec, ...], forges: ForgesConfig
) -> list[TriggerSpec]:
    enabled_ci = 0
    seen: dict[_TriggerIdentity, bool] = {}
    validated: list[TriggerSpec] = []
    for trigger in triggers:
        if trigger.trigger_kind not in _TRIGGER_KINDS:
            raise ValueError(f"invalid trigger_kind {trigger.trigger_kind!r}")
        if not isinstance(trigger.enabled, bool):
            raise ValueError("trigger enabled must be a bool")
        if trigger.trigger_kind == "ci_workflow":
            if trigger.workflow is None:
                raise ValueError("ci_workflow trigger requires a workflow")
            _validate_workflow(trigger.workflow)
            if not repository_bound(forges, trigger.workflow.repository):
                raise RepositoryNotBound(repr(trigger.workflow.repository))
            if trigger.enabled:
                enabled_ci += 1
        elif trigger.workflow is not None:
            raise ValueError("only ci_workflow triggers carry a workflow")
        if enabled_ci > 1:
            raise ValueError("at most one enabled ci_workflow trigger per work type")
        key = _trigger_spec_identity(trigger)
        if key in seen:
            if seen[key] and trigger.enabled:
                raise TriggerConflict(f"duplicate enabled trigger {key!r}")
            raise ValueError(f"duplicate trigger identity {key!r}")
        seen[key] = trigger.enabled
        validated.append(trigger)
    return validated


def _trigger_insert_values(
    tenant_id: uuid.UUID,
    team_id: uuid.UUID,
    work_type_id: uuid.UUID,
    trigger: TriggerSpec,
) -> dict[str, Any]:
    if trigger.trigger_kind == "ci_workflow":
        assert trigger.workflow is not None
        repo = trigger.workflow.repository
        return {
            "id": uuid.uuid4(),
            "tenant_id": tenant_id,
            "team_id": team_id,
            "work_type_id": work_type_id,
            "trigger_kind": trigger.trigger_kind,
            "repo_kind": repo.kind,
            "repo_host": repo.host,
            "repo_project_id": repo.project_id,
            "repo_path": repo.path,
            "workflow_id": trigger.workflow.workflow_id,
            "enabled": trigger.enabled,
        }
    return {
        "id": uuid.uuid4(),
        "tenant_id": tenant_id,
        "team_id": team_id,
        "work_type_id": work_type_id,
        "trigger_kind": trigger.trigger_kind,
        "enabled": trigger.enabled,
    }


def _raise_mapped_integrity_error(
    exc: IntegrityError,
    *,
    agent_id_hint: uuid.UUID | None = None,
    team_id_hint: uuid.UUID | None = None,
    work_type_id_hint: uuid.UUID | None = None,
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
    if name == "coworker_team_owners_tenant_principal_fkey":
        raise PrincipalNotFound(name) from exc
    if name == "coworker_team_members_tenant_agent_fkey":
        raise AgentNotFound(str(agent_id_hint) if agent_id_hint is not None else name) from exc
    if name == "work_items_team_work_type_fkey" and work_type_id_hint is not None:
        raise WorkTypeInUse(str(work_type_id_hint)) from exc
    if name in (
        "work_items_team_id_fkey",
        "work_items_tenant_team_fkey",
        "work_items_team_work_type_fkey",
    ) and team_id_hint is not None:
        raise TeamInUse(str(team_id_hint)) from exc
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

    rules_by_team = await coworker_intake.rules_for_team_in(session, team_ids)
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
                intake_rules=rules_by_team.get(team.id, ()),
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
    while True:
        team_id = await team_id_for_agent_in(session, agent_id)
        if team_id is None:
            return None
        # Lock inside a savepoint so a membership-mismatch retry drops the stale team lock
        # before locking the new team, avoiding deadlocks against id-ordered readers.
        async with session.begin_nested() as savepoint:
            locked = await lock_team_in(session, team_id, share=share)
            current = await team_id_for_agent_in(session, agent_id)
            if locked and current == team_id:
                return team_id
            await savepoint.rollback()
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
    _validate_actor(actor)
    _validate_slug(data.slug)
    _validate_bounded_text(data.name, field="name", min_trimmed=1, max_len=120)
    _validate_bounded_text(data.description, field="description", min_trimmed=0, max_len=1000)
    _validate_bounded_text(
        data.default_question_policy,
        field="default_question_policy",
        min_trimmed=0,
        max_len=1000,
    )
    default_level = _level(data.default_autonomy_level)
    scopes = _validate_scopes(data.scopes)
    member_ids = sorted(set(data.member_agent_ids))
    owner_ids = sorted(set(data.owner_principal_ids))

    if member_ids:
        found_agent_ids = set(
            (
                await session.execute(
                    select(Agent.id)
                    .where(Agent.tenant_id == data.tenant_id, Agent.id.in_(member_ids))
                    .order_by(Agent.id)
                    .with_for_update(read=True, key_share=True)
                )
            )
            .scalars()
            .all()
        )
        for agent_id in member_ids:
            if agent_id not in found_agent_ids:
                raise AgentNotFound(str(agent_id))

    if owner_ids:
        found_principal_ids = set(
            (
                await session.execute(
                    select(Principal.id).where(
                        Principal.tenant_id == data.tenant_id,
                        Principal.id.in_(owner_ids),
                    )
                )
            )
            .scalars()
            .all()
        )
        for principal_id in owner_ids:
            if principal_id not in found_principal_ids:
                raise PrincipalNotFound(str(principal_id))

    team_id = uuid.uuid4()
    offending_agent: uuid.UUID | None = None
    try:
        async with session.begin_nested():
            await session.execute(
                pg_insert(CoworkerTeam).values(
                    id=team_id,
                    tenant_id=data.tenant_id,
                    slug=data.slug,
                    name=data.name,
                    description=data.description,
                    memory_scope_key=f"team:{team_id}",
                    default_autonomy_level=int(default_level),
                    default_question_policy=data.default_question_policy,
                    version=1,
                    policy_version=1,
                    updated_by_id=actor.id,
                    updated_by_login=actor.login,
                    updated_at=func.now(),
                )
            )
            if owner_ids:
                await session.execute(
                    pg_insert(CoworkerTeamOwner).values(
                        [
                            {
                                "team_id": team_id,
                                "tenant_id": data.tenant_id,
                                "principal_id": principal_id,
                            }
                            for principal_id in owner_ids
                        ]
                    )
                )
            if scopes:
                await session.execute(
                    pg_insert(CoworkerTeamScope).values(
                        [
                            {
                                "id": uuid.uuid4(),
                                "tenant_id": data.tenant_id,
                                "team_id": team_id,
                                "resource_kind": scope.resource_kind,
                                "provider_kind": scope.provider_kind,
                                "host": scope.host,
                                "external_id": scope.external_id,
                                "display_name": scope.display_name,
                            }
                            for scope in scopes
                        ]
                    )
                )
            for agent_id in member_ids:
                offending_agent = agent_id
                await session.execute(
                    pg_insert(CoworkerTeamMember).values(
                        team_id=team_id,
                        tenant_id=data.tenant_id,
                        agent_id=agent_id,
                    )
                )
    except IntegrityError as exc:
        _raise_mapped_integrity_error(exc, agent_id_hint=offending_agent)

    return await read_team_in(session, team_id)


async def patch_team_in(
    session: AsyncSession,
    team_id: uuid.UUID,
    patch: TeamPatch,
    expected_version: int,
    actor: Actor,
    *,
    tenant_id: uuid.UUID | None = None,
) -> TeamWritten | TeamConflict:
    _validate_actor(actor)
    if not isinstance(patch.name, _Unset):
        _validate_bounded_text(patch.name, field="name", min_trimmed=1, max_len=120)
    if not isinstance(patch.description, _Unset):
        _validate_bounded_text(patch.description, field="description", min_trimmed=0, max_len=1000)
    validated_level: AutonomyLevel | None = None
    if not isinstance(patch.default_autonomy_level, _Unset):
        validated_level = _level(patch.default_autonomy_level)
    if not isinstance(patch.default_question_policy, _Unset):
        _validate_bounded_text(
            patch.default_question_policy,
            field="default_question_policy",
            min_trimmed=0,
            max_len=1000,
        )
    validated_scopes: list[ScopeSpec] | None = None
    if not isinstance(patch.scopes, _Unset):
        validated_scopes = _validate_scopes(patch.scopes)
    requested_owners: list[uuid.UUID] | None = (
        None
        if isinstance(patch.owner_principal_ids, _Unset)
        else sorted(set(patch.owner_principal_ids))
    )
    requested_members: list[uuid.UUID] | None = (
        None
        if isinstance(patch.member_agent_ids, _Unset)
        else sorted(set(patch.member_agent_ids))
    )

    # Resolve the team's tenant without locking the team so we filter agent locks to the
    # team's tenant while preserving global lock order (agents FOR KEY SHARE before team).
    team_tenant_stmt = select(CoworkerTeam.tenant_id).where(CoworkerTeam.id == team_id)
    if tenant_id is not None:
        team_tenant_stmt = team_tenant_stmt.where(CoworkerTeam.tenant_id == tenant_id)
    team_tenant_id = await session.scalar(team_tenant_stmt)
    if team_tenant_id is None:
        raise TeamNotFound(str(team_id))

    found_agent_ids: set[uuid.UUID] = set()
    if requested_members:
        found_agent_ids = set(
            (
                await session.execute(
                    select(Agent.id)
                    .where(Agent.tenant_id == team_tenant_id, Agent.id.in_(requested_members))
                    .order_by(Agent.id)
                    .with_for_update(read=True, key_share=True)
                )
            )
            .scalars()
            .all()
        )

    team = (
        await session.execute(
            select(CoworkerTeam)
            .where(CoworkerTeam.id == team_id, CoworkerTeam.tenant_id == team_tenant_id)
            .with_for_update()
            .execution_options(populate_existing=True)
        )
    ).scalar_one_or_none()
    if team is None:
        raise TeamNotFound(str(team_id))

    if team.version != expected_version:
        return TeamConflict(current=await read_team_in(session, team_id, tenant_id=tenant_id))

    if requested_members is not None:
        for agent_id in requested_members:
            if agent_id not in found_agent_ids:
                raise AgentNotFound(str(agent_id))

    if requested_owners is not None and requested_owners:
        found_principal_ids = set(
            (
                await session.execute(
                    select(Principal.id).where(
                        Principal.tenant_id == team.tenant_id,
                        Principal.id.in_(requested_owners),
                    )
                )
            )
            .scalars()
            .all()
        )
        for principal_id in requested_owners:
            if principal_id not in found_principal_ids:
                raise PrincipalNotFound(str(principal_id))

    scalar_updates: dict[str, Any] = {}
    policy_changed = False
    if not isinstance(patch.name, _Unset) and patch.name != team.name:
        scalar_updates["name"] = patch.name
    if not isinstance(patch.description, _Unset) and patch.description != team.description:
        scalar_updates["description"] = patch.description
    if (
        not isinstance(patch.default_question_policy, _Unset)
        and patch.default_question_policy != team.default_question_policy
    ):
        scalar_updates["default_question_policy"] = patch.default_question_policy
    if validated_level is not None and int(validated_level) != team.default_autonomy_level:
        scalar_updates["default_autonomy_level"] = int(validated_level)
        policy_changed = True

    owners_to_remove: set[uuid.UUID] = set()
    owners_to_add: list[uuid.UUID] = []
    if requested_owners is not None:
        current_owners = set(
            (
                await session.execute(
                    select(CoworkerTeamOwner.principal_id).where(
                        CoworkerTeamOwner.team_id == team_id
                    )
                )
            )
            .scalars()
            .all()
        )
        requested_owner_set = set(requested_owners)
        owners_to_remove = current_owners - requested_owner_set
        owners_to_add = sorted(requested_owner_set - current_owners)

    scopes_to_delete: list[uuid.UUID] = []
    scopes_to_update: list[tuple[uuid.UUID, str]] = []
    scopes_to_insert: list[ScopeSpec] = []
    if validated_scopes is not None:
        current_scope_rows = (
            await session.execute(
                select(
                    CoworkerTeamScope.id,
                    CoworkerTeamScope.resource_kind,
                    CoworkerTeamScope.provider_kind,
                    CoworkerTeamScope.host,
                    CoworkerTeamScope.external_id,
                    CoworkerTeamScope.display_name,
                ).where(CoworkerTeamScope.team_id == team_id)
            )
        ).all()
        existing_scopes: dict[_ScopeIdentity, tuple[uuid.UUID, str]] = {
            (row.resource_kind, row.provider_kind, row.host, row.external_id): (
                row.id,
                row.display_name,
            )
            for row in current_scope_rows
        }
        requested_scope_map = {_scope_identity(scope): scope for scope in validated_scopes}
        for key, (scope_id, display_name) in existing_scopes.items():
            target = requested_scope_map.get(key)
            if target is None:
                scopes_to_delete.append(scope_id)
            elif target.display_name != display_name:
                scopes_to_update.append((scope_id, target.display_name))
        for key, scope in requested_scope_map.items():
            if key not in existing_scopes:
                scopes_to_insert.append(scope)

    members_to_remove: set[uuid.UUID] = set()
    members_to_add: list[uuid.UUID] = []
    if requested_members is not None:
        current_members = set(
            (
                await session.execute(
                    select(CoworkerTeamMember.agent_id).where(CoworkerTeamMember.team_id == team_id)
                )
            )
            .scalars()
            .all()
        )
        requested_member_set = set(requested_members)
        members_to_remove = current_members - requested_member_set
        members_to_add = sorted(requested_member_set - current_members)

    changed = bool(
        scalar_updates
        or owners_to_remove
        or owners_to_add
        or scopes_to_delete
        or scopes_to_update
        or scopes_to_insert
        or members_to_remove
        or members_to_add
    )
    if not changed:
        return TeamWritten(
            team=await read_team_in(session, team_id, tenant_id=tenant_id), changed=False
        )

    offending_agent: uuid.UUID | None = None
    try:
        async with session.begin_nested():
            if owners_to_remove:
                await session.execute(
                    delete(CoworkerTeamOwner).where(
                        CoworkerTeamOwner.team_id == team_id,
                        CoworkerTeamOwner.principal_id.in_(owners_to_remove),
                    )
                )
            if owners_to_add:
                await session.execute(
                    pg_insert(CoworkerTeamOwner).values(
                        [
                            {
                                "team_id": team_id,
                                "tenant_id": team.tenant_id,
                                "principal_id": principal_id,
                            }
                            for principal_id in owners_to_add
                        ]
                    )
                )
            if scopes_to_delete:
                await session.execute(
                    delete(CoworkerTeamScope).where(
                        CoworkerTeamScope.team_id == team_id,
                        CoworkerTeamScope.id.in_(scopes_to_delete),
                    )
                )
            for scope_id, display_name in scopes_to_update:
                await session.execute(
                    update(CoworkerTeamScope)
                    .where(CoworkerTeamScope.id == scope_id)
                    .values(display_name=display_name)
                )
            if scopes_to_insert:
                await session.execute(
                    pg_insert(CoworkerTeamScope).values(
                        [
                            {
                                "id": uuid.uuid4(),
                                "tenant_id": team.tenant_id,
                                "team_id": team_id,
                                "resource_kind": scope.resource_kind,
                                "provider_kind": scope.provider_kind,
                                "host": scope.host,
                                "external_id": scope.external_id,
                                "display_name": scope.display_name,
                            }
                            for scope in scopes_to_insert
                        ]
                    )
                )
            if members_to_remove:
                await session.execute(
                    delete(CoworkerTeamMember).where(
                        CoworkerTeamMember.team_id == team_id,
                        CoworkerTeamMember.agent_id.in_(members_to_remove),
                    )
                )
            # Insert in ascending agent_id order so concurrent cross-team claims cannot deadlock.
            for agent_id in members_to_add:
                offending_agent = agent_id
                await session.execute(
                    pg_insert(CoworkerTeamMember).values(
                        team_id=team_id,
                        tenant_id=team.tenant_id,
                        agent_id=agent_id,
                    )
                )
            team_update: dict[str, Any] = {
                **scalar_updates,
                "version": CoworkerTeam.version + 1,
                "updated_by_id": actor.id,
                "updated_by_login": actor.login,
                "updated_at": func.now(),
            }
            if policy_changed:
                team_update["policy_version"] = CoworkerTeam.policy_version + 1
            await session.execute(
                update(CoworkerTeam).where(CoworkerTeam.id == team_id).values(**team_update)
            )
    except IntegrityError as exc:
        _raise_mapped_integrity_error(exc, agent_id_hint=offending_agent)

    return TeamWritten(
        team=await read_team_in(session, team_id, tenant_id=tenant_id), changed=True
    )


async def delete_team_in(
    session: AsyncSession,
    team_id: uuid.UUID,
    expected_version: int,
    *,
    tenant_id: uuid.UUID | None = None,
) -> TeamConflict | None:
    team_stmt = select(CoworkerTeam.id, CoworkerTeam.version).where(CoworkerTeam.id == team_id)
    if tenant_id is not None:
        team_stmt = team_stmt.where(CoworkerTeam.tenant_id == tenant_id)
    team_row = (await session.execute(team_stmt.with_for_update())).one_or_none()
    if team_row is None:
        raise TeamNotFound(str(team_id))

    if team_row.version != expected_version:
        return TeamConflict(current=await read_team_in(session, team_id, tenant_id=tenant_id))

    has_member = await session.scalar(
        select(CoworkerTeamMember.agent_id).where(CoworkerTeamMember.team_id == team_id).limit(1)
    )
    if has_member is not None:
        raise TeamHasMembers(str(team_id))

    in_use = await session.scalar(
        select(WorkItem.id).where(WorkItem.team_id == team_id).limit(1)
    )
    if in_use is not None:
        raise TeamInUse(str(team_id))

    try:
        async with session.begin_nested():
            await session.execute(
                update(CoworkerTeam)
                .where(CoworkerTeam.id == team_id)
                .values(seeded_selected_work_type_id=None, seeded_ci_work_type_id=None)
            )
            await session.execute(delete(CoworkerTeam).where(CoworkerTeam.id == team_id))
    except IntegrityError as exc:
        _raise_mapped_integrity_error(exc, team_id_hint=team_id)

    return None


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
    _validate_actor(actor)
    _validate_slug(spec.slug)
    _validate_bounded_text(spec.name, field="name", min_trimmed=1, max_len=120)
    _validate_bounded_text(spec.objective, field="objective", min_trimmed=1, max_len=1000)
    _validate_bounded_text(
        spec.acceptable_result, field="acceptable_result", min_trimmed=1, max_len=1000
    )
    _validate_bounded_text(
        spec.admission_rule, field="admission_rule", min_trimmed=1, max_len=1000
    )
    if spec.admission_mode not in _ADMISSION_MODES:
        raise ValueError(f"invalid admission_mode {spec.admission_mode!r}")
    override_int = None if spec.autonomy_override is None else int(_level(spec.autonomy_override))
    if spec.question_policy is not None:
        _validate_bounded_text(
            spec.question_policy, field="question_policy", min_trimmed=0, max_len=1000
        )
    validated_triggers = _validate_triggers(spec.triggers, forges)

    team_stmt = select(CoworkerTeam.id, CoworkerTeam.tenant_id, CoworkerTeam.version).where(
        CoworkerTeam.id == team_id
    )
    if tenant_id is not None:
        team_stmt = team_stmt.where(CoworkerTeam.tenant_id == tenant_id)
    team_row = (await session.execute(team_stmt.with_for_update())).one_or_none()
    if team_row is None:
        raise TeamNotFound(str(team_id))

    if team_row.version != expected_version:
        return TeamConflict(current=await read_team_in(session, team_id, tenant_id=tenant_id))

    if work_type_id is None:
        policy_changed = (override_int is not None) or any(
            trigger.trigger_kind == "ci_workflow" for trigger in validated_triggers
        )
        new_wt_id = uuid.uuid4()
        try:
            async with session.begin_nested():
                await session.execute(
                    pg_insert(CoworkerWorkType).values(
                        id=new_wt_id,
                        team_id=team_id,
                        tenant_id=team_row.tenant_id,
                        slug=spec.slug,
                        name=spec.name,
                        objective=spec.objective,
                        acceptable_result=spec.acceptable_result,
                        admission_mode=spec.admission_mode,
                        admission_rule=spec.admission_rule,
                        autonomy_override=override_int,
                        question_policy=spec.question_policy,
                        updated_by_id=actor.id,
                        updated_by_login=actor.login,
                        updated_at=func.now(),
                    )
                )
                if validated_triggers:
                    await session.execute(
                        pg_insert(CoworkerWorkTypeTrigger).values(
                            [
                                _trigger_insert_values(
                                    team_row.tenant_id, team_id, new_wt_id, trigger
                                )
                                for trigger in validated_triggers
                            ]
                        )
                    )
                team_update: dict[str, Any] = {
                    "version": CoworkerTeam.version + 1,
                    "updated_by_id": actor.id,
                    "updated_by_login": actor.login,
                    "updated_at": func.now(),
                }
                if policy_changed:
                    team_update["policy_version"] = CoworkerTeam.policy_version + 1
                await session.execute(
                    update(CoworkerTeam).where(CoworkerTeam.id == team_id).values(**team_update)
                )
        except IntegrityError as exc:
            _raise_mapped_integrity_error(exc)

        return TeamWritten(
            team=await read_team_in(session, team_id, tenant_id=tenant_id), changed=True
        )

    existing_wt = (
        await session.execute(
            select(CoworkerWorkType)
            .where(CoworkerWorkType.team_id == team_id, CoworkerWorkType.id == work_type_id)
            .execution_options(populate_existing=True)
        )
    ).scalar_one_or_none()
    if existing_wt is None:
        raise WorkTypeNotFound(str(work_type_id))
    if spec.slug != existing_wt.slug:
        raise ValueError("work type slug is immutable")

    existing_triggers = list(
        (
            await session.execute(
                select(CoworkerWorkTypeTrigger)
                .where(
                    CoworkerWorkTypeTrigger.team_id == team_id,
                    CoworkerWorkTypeTrigger.work_type_id == work_type_id,
                )
                .order_by(CoworkerWorkTypeTrigger.created_at, CoworkerWorkTypeTrigger.id)
                .execution_options(populate_existing=True)
            )
        )
        .scalars()
        .all()
    )
    existing_by_key: dict[_TriggerIdentity, list[CoworkerWorkTypeTrigger]] = defaultdict(list)
    for row in existing_triggers:
        existing_by_key[_trigger_row_identity(row)].append(row)

    requested_by_key = {_trigger_spec_identity(trigger): trigger for trigger in validated_triggers}

    delete_ids: list[uuid.UUID] = []
    disable_updates: list[tuple[uuid.UUID, dict[str, Any]]] = []
    enable_or_path_updates: list[tuple[uuid.UUID, dict[str, Any]]] = []
    inserts: list[TriggerSpec] = []
    ci_trigger_changed = False

    for key, rows in existing_by_key.items():
        req = requested_by_key.get(key)
        if req is None:
            for row in rows:
                delete_ids.append(row.id)
                if row.trigger_kind == "ci_workflow":
                    ci_trigger_changed = True
            continue
        # Keep one row's id for the unchanged identity; drop any pre-existing duplicates.
        keeper = next((r for r in rows if bool(r.enabled) == req.enabled), rows[0])
        for row in rows:
            if row.id != keeper.id:
                delete_ids.append(row.id)
                if row.trigger_kind == "ci_workflow":
                    ci_trigger_changed = True
        row_updates: dict[str, Any] = {}
        if bool(keeper.enabled) != req.enabled:
            row_updates["enabled"] = req.enabled
            if req.trigger_kind == "ci_workflow":
                ci_trigger_changed = True
        if req.trigger_kind == "ci_workflow":
            assert req.workflow is not None
            if keeper.repo_path != req.workflow.repository.path:
                row_updates["repo_path"] = req.workflow.repository.path
        if row_updates:
            if row_updates.get("enabled") is False:
                disable_updates.append((keeper.id, row_updates))
            else:
                enable_or_path_updates.append((keeper.id, row_updates))

    for key, req in requested_by_key.items():
        if key not in existing_by_key:
            inserts.append(req)
            if req.trigger_kind == "ci_workflow":
                ci_trigger_changed = True

    wt_fields_changed = (
        spec.name != existing_wt.name
        or spec.objective != existing_wt.objective
        or spec.acceptable_result != existing_wt.acceptable_result
        or spec.admission_mode != existing_wt.admission_mode
        or spec.admission_rule != existing_wt.admission_rule
        or override_int != existing_wt.autonomy_override
        or spec.question_policy != existing_wt.question_policy
    )
    triggers_changed = bool(delete_ids or disable_updates or enable_or_path_updates or inserts)
    if not wt_fields_changed and not triggers_changed:
        return TeamWritten(
            team=await read_team_in(session, team_id, tenant_id=tenant_id), changed=False
        )

    policy_changed = (override_int != existing_wt.autonomy_override) or ci_trigger_changed
    try:
        async with session.begin_nested():
            if delete_ids:
                await session.execute(
                    delete(CoworkerWorkTypeTrigger).where(
                        CoworkerWorkTypeTrigger.id.in_(delete_ids)
                    )
                )
            for trigger_id, values in disable_updates:
                await session.execute(
                    update(CoworkerWorkTypeTrigger)
                    .where(CoworkerWorkTypeTrigger.id == trigger_id)
                    .values(**values)
                )
            for trigger_id, values in enable_or_path_updates:
                await session.execute(
                    update(CoworkerWorkTypeTrigger)
                    .where(CoworkerWorkTypeTrigger.id == trigger_id)
                    .values(**values)
                )
            if inserts:
                await session.execute(
                    pg_insert(CoworkerWorkTypeTrigger).values(
                        [
                            _trigger_insert_values(
                                team_row.tenant_id, team_id, work_type_id, trigger
                            )
                            for trigger in inserts
                        ]
                    )
                )
            await session.execute(
                update(CoworkerWorkType)
                .where(
                    CoworkerWorkType.team_id == team_id,
                    CoworkerWorkType.id == work_type_id,
                )
                .values(
                    name=spec.name,
                    objective=spec.objective,
                    acceptable_result=spec.acceptable_result,
                    admission_mode=spec.admission_mode,
                    admission_rule=spec.admission_rule,
                    autonomy_override=override_int,
                    question_policy=spec.question_policy,
                    updated_by_id=actor.id,
                    updated_by_login=actor.login,
                    updated_at=func.now(),
                )
            )
            team_update = {
                "version": CoworkerTeam.version + 1,
                "updated_by_id": actor.id,
                "updated_by_login": actor.login,
                "updated_at": func.now(),
            }
            if policy_changed:
                team_update["policy_version"] = CoworkerTeam.policy_version + 1
            await session.execute(
                update(CoworkerTeam).where(CoworkerTeam.id == team_id).values(**team_update)
            )
    except IntegrityError as exc:
        _raise_mapped_integrity_error(exc)

    return TeamWritten(
        team=await read_team_in(session, team_id, tenant_id=tenant_id), changed=True
    )


async def delete_work_type_in(
    session: AsyncSession,
    team_id: uuid.UUID,
    work_type_id: uuid.UUID,
    expected_version: int,
    actor: Actor,
    *,
    tenant_id: uuid.UUID | None = None,
) -> TeamWritten | TeamConflict:
    _validate_actor(actor)
    team_stmt = select(CoworkerTeam.id, CoworkerTeam.version).where(CoworkerTeam.id == team_id)
    if tenant_id is not None:
        team_stmt = team_stmt.where(CoworkerTeam.tenant_id == tenant_id)
    team_row = (await session.execute(team_stmt.with_for_update())).one_or_none()
    if team_row is None:
        raise TeamNotFound(str(team_id))

    if team_row.version != expected_version:
        return TeamConflict(current=await read_team_in(session, team_id, tenant_id=tenant_id))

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

    in_use = await session.scalar(
        select(WorkItem.id)
        .where(WorkItem.team_id == team_id, WorkItem.work_type_id == work_type_id)
        .limit(1)
    )
    if in_use is not None:
        raise WorkTypeInUse(str(work_type_id))

    has_ci_trigger = (
        await session.scalar(
            select(CoworkerWorkTypeTrigger.id)
            .where(
                CoworkerWorkTypeTrigger.work_type_id == work_type_id,
                CoworkerWorkTypeTrigger.trigger_kind == "ci_workflow",
            )
            .limit(1)
        )
    ) is not None
    policy_changed = (wt_row.autonomy_override is not None) or has_ci_trigger

    try:
        async with session.begin_nested():
            await session.execute(
                delete(CoworkerWorkType).where(
                    CoworkerWorkType.team_id == team_id,
                    CoworkerWorkType.id == work_type_id,
                )
            )
            team_update: dict[str, Any] = {
                "version": CoworkerTeam.version + 1,
                "updated_by_id": actor.id,
                "updated_by_login": actor.login,
                "updated_at": func.now(),
            }
            if policy_changed:
                team_update["policy_version"] = CoworkerTeam.policy_version + 1
            await session.execute(
                update(CoworkerTeam).where(CoworkerTeam.id == team_id).values(**team_update)
            )
    except IntegrityError as exc:
        _raise_mapped_integrity_error(exc, work_type_id_hint=work_type_id)

    return TeamWritten(
        team=await read_team_in(session, team_id, tenant_id=tenant_id), changed=True
    )


async def _validate_rule_scope_in(
    session: AsyncSession,
    *,
    team_id: uuid.UUID,
    work_type_id: uuid.UUID,
    agent_id: uuid.UUID,
    spec: coworker_intake.IntakeRuleSpec,
) -> None:
    work_type = await session.scalar(
        select(CoworkerWorkType.id).where(
            CoworkerWorkType.team_id == team_id,
            CoworkerWorkType.id == work_type_id,
        )
    )
    if work_type is None:
        raise WorkTypeNotFound(str(work_type_id))
    member = await session.scalar(
        select(CoworkerTeamMember.agent_id).where(
            CoworkerTeamMember.team_id == team_id,
            CoworkerTeamMember.agent_id == agent_id,
        )
    )
    if member is None:
        raise ValueError("assigned co-worker must be a member of this team")
    scopes = (
        await session.execute(
            select(
                CoworkerTeamScope.resource_kind,
                CoworkerTeamScope.provider_kind,
                CoworkerTeamScope.host,
                CoworkerTeamScope.external_id,
                CoworkerTeamScope.display_name,
            ).where(CoworkerTeamScope.team_id == team_id)
        )
    ).all()
    matching = any(
        scope.provider_kind == spec.provider_kind
        and (not scope.host or not spec.source_host or scope.host == spec.source_host)
        and scope.resource_kind in (
            ("tracker", "repository")
            if spec.signal_key == "tracker.issue_selected"
            else ("repository",)
        )
        and scope.external_id in {spec.resource_native_id, spec.resource_path}
        for scope in scopes
    )
    if not matching:
        raise coworker_intake.IntakeRuleError(
            "resource_out_of_scope",
            "The selected resource is outside this team's scope.",
        )


async def upsert_intake_rule_in(
    session: AsyncSession,
    team_id: uuid.UUID,
    rule_id: uuid.UUID | None,
    spec: coworker_intake.IntakeRuleSpec,
    expected_version: int,
    actor: Actor,
    forges: ForgesConfig,
    *,
    tenant_id: uuid.UUID | None = None,
) -> TeamWritten | TeamConflict:
    _validate_actor(actor)
    validated = coworker_intake.validate_rule_spec(spec, forges=forges)
    if validated.work_type_id is None or validated.agent_id is None:
        raise ValueError("work type and co-worker are required")
    team_stmt = select(CoworkerTeam.id, CoworkerTeam.tenant_id, CoworkerTeam.version).where(
        CoworkerTeam.id == team_id
    )
    if tenant_id is not None:
        team_stmt = team_stmt.where(CoworkerTeam.tenant_id == tenant_id)
    team_row = (await session.execute(team_stmt.with_for_update())).one_or_none()
    if team_row is None:
        raise TeamNotFound(str(team_id))
    if team_row.version != expected_version:
        return TeamConflict(current=await read_team_in(session, team_id, tenant_id=tenant_id))
    await _validate_rule_scope_in(
        session,
        team_id=team_id,
        work_type_id=validated.work_type_id,
        agent_id=validated.agent_id,
        spec=validated,
    )
    labels = list(validated.pickup_labels)
    conditions = [condition.as_dict() for condition in validated.conditions]
    values: dict[str, Any] = {
        "work_type_id": validated.work_type_id,
        "agent_id": validated.agent_id,
        "signal_key": validated.signal_key,
        "provider_kind": validated.provider_kind,
        "source_host": validated.source_host,
        "connection_name": validated.connection_name,
        "binding_name": validated.binding_name,
        "resource_kind": validated.resource_kind,
        "resource_native_id": validated.resource_native_id,
        "resource_display_name": validated.resource_display_name,
        "pickup_labels": labels,
        "conditions": conditions,
        "notes": validated.notes,
        "enabled": validated.enabled,
        "legacy_trigger_id": None,
        "updated_by_id": actor.id,
        "updated_by_login": actor.login,
        "updated_at": func.now(),
    }
    existing: CoworkerIntakeRule | None = None
    if rule_id is not None:
        existing = (
            await session.execute(
                select(CoworkerIntakeRule)
                .where(
                    CoworkerIntakeRule.id == rule_id,
                    CoworkerIntakeRule.team_id == team_id,
                )
                .execution_options(populate_existing=True)
            )
        ).scalar_one_or_none()
        if existing is None:
            raise IntakeRuleNotFound(str(rule_id))
        changed = any(
            getattr(existing, key) != value
            for key, value in {
                "work_type_id": values["work_type_id"],
                "agent_id": values["agent_id"],
                "signal_key": values["signal_key"],
                "provider_kind": values["provider_kind"],
                "source_host": values["source_host"],
                "connection_name": values["connection_name"],
                "binding_name": values["binding_name"],
                "resource_kind": values["resource_kind"],
                "resource_native_id": values["resource_native_id"],
                "resource_display_name": values["resource_display_name"],
                "pickup_labels": labels,
                "conditions": conditions,
                "notes": values["notes"],
                "enabled": values["enabled"],
            }.items()
        )
        if not changed:
            return TeamWritten(
                team=await read_team_in(session, team_id, tenant_id=tenant_id), changed=False
            )
    try:
        async with session.begin_nested():
            if existing is None:
                await session.execute(
                    pg_insert(CoworkerIntakeRule).values(
                        id=uuid.uuid4(),
                        tenant_id=team_row.tenant_id,
                        team_id=team_id,
                        created_at=func.now(),
                        **values,
                    )
                )
            else:
                await session.execute(
                    update(CoworkerIntakeRule)
                    .where(CoworkerIntakeRule.id == rule_id)
                    .values(**values)
                )
            # Legacy triggers remain untouched: saving a typed rule is additive
            # and must not silently change or retire an existing admission path.
            await session.execute(
                update(CoworkerTeam)
                .where(CoworkerTeam.id == team_id)
                .values(
                    version=CoworkerTeam.version + 1,
                    policy_version=CoworkerTeam.policy_version + 1,
                    updated_by_id=actor.id,
                    updated_by_login=actor.login,
                    updated_at=func.now(),
                )
            )
    except IntegrityError as exc:
        _raise_mapped_integrity_error(exc)
    return TeamWritten(
        team=await read_team_in(session, team_id, tenant_id=tenant_id), changed=True
    )


async def delete_intake_rule_in(
    session: AsyncSession,
    team_id: uuid.UUID,
    rule_id: uuid.UUID,
    expected_version: int,
    actor: Actor,
    *,
    tenant_id: uuid.UUID | None = None,
) -> TeamWritten | TeamConflict:
    _validate_actor(actor)
    team_stmt = select(CoworkerTeam.id, CoworkerTeam.version).where(
        CoworkerTeam.id == team_id
    )
    if tenant_id is not None:
        team_stmt = team_stmt.where(CoworkerTeam.tenant_id == tenant_id)
    team_row = (await session.execute(team_stmt.with_for_update())).one_or_none()
    if team_row is None:
        raise TeamNotFound(str(team_id))
    if team_row.version != expected_version:
        return TeamConflict(current=await read_team_in(session, team_id, tenant_id=tenant_id))
    row = (
        await session.execute(
            select(CoworkerIntakeRule)
            .where(
                CoworkerIntakeRule.id == rule_id,
                CoworkerIntakeRule.team_id == team_id,
            )
            .execution_options(populate_existing=True)
        )
    ).scalar_one_or_none()
    if row is None:
        raise IntakeRuleNotFound(str(rule_id))
    try:
        async with session.begin_nested():
            await session.execute(
                delete(CoworkerIntakeRule).where(CoworkerIntakeRule.id == rule_id)
            )
            # Deleting a rule does not touch existing legacy trigger settings.
            await session.execute(
                update(CoworkerTeam)
                .where(CoworkerTeam.id == team_id)
                .values(
                    version=CoworkerTeam.version + 1,
                    policy_version=CoworkerTeam.policy_version + 1,
                    updated_by_id=actor.id,
                    updated_by_login=actor.login,
                    updated_at=func.now(),
                )
            )
    except IntegrityError as exc:
        _raise_mapped_integrity_error(exc)
    return TeamWritten(
        team=await read_team_in(session, team_id, tenant_id=tenant_id), changed=True
    )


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
        if seed.actor is None:
            raise ValueError("ci_workflow requires an actor")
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
    """The team scope a channel binding seeds, or None for a kind that is not a
    tracker surface (github, gitlab, jira, linear)."""
    if kind in ("github", "gitlab"):
        resource_kind: ScopeKind = "repository"
    elif kind in ("jira", "linear"):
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
