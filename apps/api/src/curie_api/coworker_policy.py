"""Co-worker team admission and policy resolution (ADR 0307)."""

from __future__ import annotations

import uuid
from dataclasses import dataclass
from typing import Literal

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from .coworker_team_store import TriggerKind
from .factory_autonomy import AutonomyLevel, BoundWorkflow, EffectivePolicy, PolicySource
from .forges.types import RepositoryRef


@dataclass(frozen=True)
class AdmissionSignal:
    kind: TriggerKind
    workflow: BoundWorkflow | None = None

    def __post_init__(self) -> None:
        if self.kind == "ci_workflow" and self.workflow is None:
            raise ValueError("AdmissionSignal: ci_workflow requires a workflow")
        if self.kind != "ci_workflow" and self.workflow is not None:
            raise ValueError("AdmissionSignal: only ci_workflow carries a workflow")


type AdmissionRefusalReason = Literal[
    "policy_off", "admission_denied", "trigger_unmatched", "no_team"
]


@dataclass(frozen=True)
class AdmissionGranted:
    team_id: uuid.UUID
    work_type_id: uuid.UUID
    work_type_slug: str
    level: AutonomyLevel
    source: PolicySource
    policy_version: int


@dataclass(frozen=True)
class AdmissionRefused:
    reason: AdmissionRefusalReason
    team_id: uuid.UUID | None = None
    work_type_id: uuid.UUID | None = None


@dataclass(frozen=True)
class WorkTypePolicy:
    team_id: uuid.UUID
    work_type_id: uuid.UUID
    effective: EffectivePolicy
    has_other_enabled_trigger: bool


async def resolve_admission_in(
    session: AsyncSession, agent_id: uuid.UUID, signal: AdmissionSignal
) -> AdmissionGranted | AdmissionRefused:
    raise NotImplementedError


async def resolve_admission(
    sessions: async_sessionmaker[AsyncSession], agent_id: uuid.UUID, signal: AdmissionSignal
) -> AdmissionGranted | AdmissionRefused:
    raise NotImplementedError


async def resolve_work_type_policy_in(
    session: AsyncSession,
    *,
    agent_id: uuid.UUID,
    work_type_id: uuid.UUID | None,
    workflow: BoundWorkflow | None,
    lock: Literal["none", "share", "update"],
) -> WorkTypePolicy | None:
    raise NotImplementedError


async def spans_other_repositories_in(
    session: AsyncSession, team_id: uuid.UUID, repository: RepositoryRef
) -> bool:
    raise NotImplementedError
