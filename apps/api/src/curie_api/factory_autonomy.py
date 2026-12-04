"""Interfaces for policy, admission and decisions about factory work."""

from dataclasses import dataclass
from enum import IntEnum
from typing import Literal, Protocol
from uuid import UUID

from .forges.types import Actor, RepositoryRef


class AutonomyLevel(IntEnum):
    OFF = 0
    SUPERVISED = 1
    GUIDED = 2
    TRUSTED = 3
    AUTONOMOUS = 4


INITIAL_FACTORY_LEVEL = AutonomyLevel.GUIDED
PILOT_CI_OVERRIDE = AutonomyLevel.TRUSTED
type WorkflowOverride = AutonomyLevel | Literal["inherit"]
type PolicySource = Literal["default", "override"]


@dataclass(frozen=True)
class BoundWorkflow:
    repository: RepositoryRef
    workflow_id: int


@dataclass(frozen=True)
class EffectivePolicy:
    level: AutonomyLevel
    version: int
    source: PolicySource


@dataclass(frozen=True)
class FactoryDefault:
    level: AutonomyLevel


@dataclass(frozen=True)
class WorkflowSetting:
    workflow: BoundWorkflow
    override: WorkflowOverride


@dataclass(frozen=True)
class PolicyUpdated:
    version: int


@dataclass(frozen=True)
class PolicyConflict:
    current_version: int


class PolicySettings(Protocol):
    async def resolve(self, factory: UUID, workflow: BoundWorkflow) -> EffectivePolicy: ...

    async def compare_and_set(
        self,
        factory: UUID,
        change: FactoryDefault | WorkflowSetting,
        expected_version: int,
        actor: Actor,
    ) -> PolicyUpdated | PolicyConflict: ...


@dataclass(frozen=True)
class ChildRun:
    workflow_id: int
    run_id: int
    attempt: int


@dataclass(frozen=True)
class FailingTest:
    job: str
    assertion: str


@dataclass(frozen=True)
class ScheduledAdmission:
    repository: RepositoryRef
    child: ChildRun
    head_sha: str
    failing_test: FailingTest
    work_item_key: str


@dataclass(frozen=True)
class DecisionReceipt:
    surface: Literal["github", "slack", "console"]
    source_id: str


@dataclass(frozen=True)
class Decision:
    work_item_id: UUID
    question_id: UUID
    question_version: int
    choice: Literal["once", "always"]
    displayed_level: AutonomyLevel
    actor: Actor
    receipt: DecisionReceipt


@dataclass(frozen=True)
class Verification:
    head_sha: str
    run_id: int
    job_id: int
    attempt: int
    original_assertion: Literal["passed", "failed", "unverified"]


@dataclass(frozen=True)
class ScopeClassification:
    category: str
    evidence: tuple[str, ...]
    required_level: AutonomyLevel | Literal["unknown"]


class AdmitScheduledWork(Protocol):
    async def __call__(self, admission: ScheduledAdmission) -> UUID: ...


class ApplyDecision(Protocol):
    async def __call__(self, decision: Decision) -> bool: ...


class ObserveVerification(Protocol):
    async def __call__(
        self, repository: RepositoryRef, head_sha: str, test: FailingTest
    ) -> Verification: ...


class ClassifyScope(Protocol):
    async def __call__(
        self, repository: RepositoryRef, base_sha: str, patch: bytes
    ) -> ScopeClassification: ...
