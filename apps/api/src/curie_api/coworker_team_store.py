"""Co-worker team store: the tenant-scoped team and work type authority (ADR 0307)."""

from __future__ import annotations

import uuid
from dataclasses import dataclass
from datetime import datetime
from enum import Enum
from typing import Final, Literal

from sqlalchemy.ext.asyncio import AsyncSession

from .factory_autonomy import (
    INITIAL_FACTORY_LEVEL,
    AutonomyLevel,
    BoundWorkflow,
    EffectivePolicy,
    PolicyConflict,
    PolicyUpdated,
)
from .forges.config import ForgesConfig
from .forges.types import Actor, RepositoryRef

SELECTED_ISSUE_SLUG: Final = "selected-issue"
SCHEDULED_CI_REPAIR_SLUG: Final = "scheduled-ci-repair"
type ScopeKind = Literal["repository", "tracker", "connection"]
type TriggerKind = Literal["label", "ci_workflow", "slack_kickoff", "manual_api"]
type AdmissionMode = Literal["allow", "deny"]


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


async def team_id_for_agent_in(session: AsyncSession, agent_id: uuid.UUID) -> uuid.UUID | None:
    raise NotImplementedError


async def lock_team_in(session: AsyncSession, team_id: uuid.UUID, *, share: bool = False) -> bool:
    raise NotImplementedError


async def lock_team_for_agent_in(
    session: AsyncSession, agent_id: uuid.UUID, *, share: bool = False
) -> uuid.UUID | None:
    raise NotImplementedError


async def read_team_in(
    session: AsyncSession, team_id: uuid.UUID, *, tenant_id: uuid.UUID | None = None
) -> TeamReadback:
    raise NotImplementedError


async def read_team_for_agent_in(
    session: AsyncSession, agent_id: uuid.UUID, *, tenant_id: uuid.UUID | None = None
) -> TeamReadback | None:
    raise NotImplementedError


async def list_teams_in(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID | None,
    agent_id: uuid.UUID | None = None,
) -> tuple[TeamReadback, ...]:
    raise NotImplementedError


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
    raise NotImplementedError


async def add_binding_scope_in(
    session: AsyncSession, agent_id: uuid.UUID, kind: str, address: str
) -> bool:
    raise NotImplementedError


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
    raise NotImplementedError


async def set_work_type_autonomy_in(
    session: AsyncSession,
    team_id: uuid.UUID,
    work_type_id: uuid.UUID,
    override: AutonomyLevel | None,
    expected_policy_version: int,
    actor: Actor,
) -> PolicyUpdated | PolicyConflict:
    raise NotImplementedError


async def enroll_ci_workflow_in(
    session: AsyncSession,
    team_id: uuid.UUID,
    workflow: BoundWorkflow,
    override: AutonomyLevel | None,
    actor: Actor,
    forges: ForgesConfig,
) -> TeamWritten:
    raise NotImplementedError
