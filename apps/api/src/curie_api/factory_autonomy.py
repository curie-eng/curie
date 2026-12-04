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
class WrapperRun:
    workflow_id: int
    run_id: int
    attempt: int
    cron: str  # schedule expression that fired, verbatim


@dataclass(frozen=True)
class ScheduledSource:
    workflow: BoundWorkflow  # workflow_id is the scheduled wrapper
    cron: str  # the only expression that may admit
    target_ref: str
    child_workflow_id: int
    job: str
    test_step: str


type ExclusionReason = Literal[
    "not_scheduled",
    "wrapper_rerun",
    "cron_not_selected",
    "wrong_branch",
    "no_child",
    "job_not_failed",
    "failed_before_tests",
    "no_assertion",
    "too_many_failures",
    "already_fixed",
    "unresolved",
]


@dataclass(frozen=True)
class ScheduledExclusion:
    repository: RepositoryRef
    wrapper_run_id: int
    reason: ExclusionReason


@dataclass(frozen=True)
class ScheduledAdmission:
    repository: RepositoryRef
    wrapper: WrapperRun
    target_ref: str
    child: ChildRun
    head_sha: str
    failing_test: FailingTest  # assertion = check-run annotation title
    work_item_key: str  # never includes cron or wrapper run


class ResolveScheduledRun(Protocol):
    async def __call__(
        self, source: ScheduledSource, wrapper_run_id: int
    ) -> tuple[ScheduledAdmission, ...] | ScheduledExclusion: ...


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
class AllowedOnce:
    decision: Decision


@dataclass(frozen=True)
class AlwaysAllowed:
    decision: Decision
    policy_version: int


@dataclass(frozen=True)
class DecisionRefused:
    reason: Literal["actor_not_eligible", "authority_unavailable", "choice_not_offered"]


@dataclass(frozen=True)
class DecisionStale:
    question_version: int
    required_level: AutonomyLevel | Literal["unknown"]


@dataclass(frozen=True)
class DecisionSuperseded:
    by: AllowedOnce | AlwaysAllowed


type DecisionResult = (
    AllowedOnce | AlwaysAllowed | DecisionRefused | DecisionStale | DecisionSuperseded
)


@dataclass(frozen=True)
class FullNightly:
    workflow_id: int
    run_id: int
    attempt: int
    head_sha: str
    origin: Literal["factory_dispatch", "scheduled_wrapper"]
    conclusion: Literal["success", "failure", "incomplete"]
    required_job: Literal["success", "failure", "skipped", "missing"]
    failed_jobs: tuple[str, ...]


@dataclass(frozen=True)
class Verification:
    head_sha: str
    run_id: int
    job_id: int
    attempt: int
    original_assertion: Literal["passed", "failed", "unverified"]
    full_nightly: FullNightly | None


@dataclass(frozen=True)
class ScopeClassification:
    category: str
    evidence: tuple[str, ...]
    required_level: AutonomyLevel | Literal["unknown"]


class AdmitScheduledWork(Protocol):
    async def __call__(self, admission: ScheduledAdmission) -> UUID: ...


class ApplyDecision(Protocol):
    async def __call__(self, decision: Decision) -> DecisionResult: ...


class ObserveVerification(Protocol):
    async def __call__(
        self, repository: RepositoryRef, head_sha: str, test: FailingTest
    ) -> Verification: ...


class ClassifyScope(Protocol):
    async def __call__(
        self, repository: RepositoryRef, base_sha: str, patch: bytes
    ) -> ScopeClassification: ...
