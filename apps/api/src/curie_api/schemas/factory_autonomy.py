"""Factory autonomy settings wire shapes (ADR 0299)."""

from datetime import datetime
from typing import Annotated, Literal

from pydantic import AfterValidator, BaseModel, ConfigDict, Field

# `factory_autonomy_policies.version` is a Postgres integer.
MAX_VERSION = 2_147_483_647
# `factory_autonomy_workflows.workflow_id` is a bigint, but the console parses
# JSON as JavaScript numbers, which carry integers exactly only up to
# 2**53 - 1. A larger id would come back rounded and name another workflow, so
# the API refuses it. GitHub workflow ids are far below this bound.
MAX_WORKFLOW_ID = 9_007_199_254_740_991


def _text(value: str) -> str:
    if not value.strip():
        raise ValueError("must not be blank")
    if "\x00" in value:
        raise ValueError("must not contain NUL")
    return value


IdentityText = Annotated[str, Field(min_length=1, max_length=512), AfterValidator(_text)]
PathText = Annotated[str, Field(min_length=1, max_length=1024), AfterValidator(_text)]
Level = Annotated[int, Field(ge=0, le=4)]
WorkflowId = Annotated[int, Field(ge=1, le=MAX_WORKFLOW_ID)]
ExpectedVersion = Annotated[int, Field(ge=0, le=MAX_VERSION)]
Override = Literal["inherit"] | Level


class _In(BaseModel):
    model_config = ConfigDict(strict=True, extra="forbid", hide_input_in_errors=True)


class FactoryAutonomyRepositoryIdentity(_In):
    """A repository by its immutable identity; the path never decides identity."""

    kind: IdentityText
    host: IdentityText
    project_id: IdentityText


class FactoryAutonomyRepositoryIn(FactoryAutonomyRepositoryIdentity):
    path: PathText


class FactoryAutonomyDefaultIn(_In):
    """Set the factory default; ``expected_version`` is the version last read."""

    level: Level
    expected_version: ExpectedVersion


class FactoryAutonomyWorkflowIn(_In):
    """Set one enrolled workflow's override, or ``inherit`` to follow the default."""

    repository: FactoryAutonomyRepositoryIdentity
    workflow_id: WorkflowId
    override: Override
    expected_version: ExpectedVersion


class FactoryAutonomyEnrollIn(_In):
    """Enroll one CI workflow; it starts at the pilot override."""

    repository: FactoryAutonomyRepositoryIn
    workflow_id: WorkflowId


class FactoryAutonomyActorOut(BaseModel):
    id: str
    login: str


class FactoryAutonomyDefaultOut(BaseModel):
    level: Level
    # Null until a person sets the default itself.
    updated_by: FactoryAutonomyActorOut | None
    updated_at: datetime | None


class FactoryAutonomyRepositoryOut(BaseModel):
    kind: str
    host: str
    project_id: str
    path: str


class FactoryAutonomyEffectiveOut(BaseModel):
    level: Level
    source: Literal["default", "override"]


class FactoryAutonomyWorkflowOut(BaseModel):
    repository: FactoryAutonomyRepositoryOut
    workflow_id: int
    override: Override
    effective: FactoryAutonomyEffectiveOut
    enrolled_at: datetime
    updated_by: FactoryAutonomyActorOut
    updated_at: datetime


class FactoryAutonomyLevelOut(BaseModel):
    level: Level
    name: str
    description: str


class FactoryAutonomyOut(BaseModel):
    """The factory's whole policy: send ``version`` back as ``expected_version``."""

    version: int
    default: FactoryAutonomyDefaultOut
    workflows: list[FactoryAutonomyWorkflowOut]
    levels: list[FactoryAutonomyLevelOut]
    always_ask: str


class FactoryAutonomyConflictDetail(BaseModel):
    code: Literal["policy_version_conflict"]
    current_version: int
    current: FactoryAutonomyOut


class FactoryAutonomyConflict(BaseModel):
    detail: FactoryAutonomyConflictDetail


class FactoryAutonomyRefusalDetail(BaseModel):
    code: Literal[
        "factory_not_found",
        "workflow_not_enrolled",
        "repository_not_bound",
        "pilot_workflow_already_enrolled",
    ]
    message: str


class FactoryAutonomyRefusal(BaseModel):
    detail: FactoryAutonomyRefusalDetail
