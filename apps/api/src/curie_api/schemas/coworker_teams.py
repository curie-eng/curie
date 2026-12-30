"""Co-worker team wire shapes (ADR 0307)."""

from __future__ import annotations

import uuid
from datetime import datetime
from typing import Annotated, Literal

from pydantic import BaseModel, ConfigDict, Field

from ..coworker_team_store import AdmissionMode, ScopeKind, TriggerKind
from .factory_autonomy import (
    FactoryAutonomyActorOut,
    FactoryAutonomyEffectiveOut,
    FactoryAutonomyLevelOut,
    FactoryAutonomyRepositoryIn,
    FactoryAutonomyRepositoryOut,
    IdentityText,
    Level,
    Override,
    WorkflowId,
)

MAX_VERSION = 2_147_483_647
# UUIDs arrive as JSON strings; strict mode would require UUID instances.
JsonUuid = Annotated[uuid.UUID, Field(strict=False)]
ExpectedVersion = Annotated[int, Field(ge=1, le=MAX_VERSION)]
Slug = Annotated[
    str,
    Field(pattern=r"^[a-z0-9](?:[a-z0-9-]{0,62}[a-z0-9])?$", min_length=1, max_length=64),
]
Name = Annotated[str, Field(min_length=1, max_length=120)]
ShortText = Annotated[str, Field(min_length=1, max_length=1000)]
Description = Annotated[str, Field(max_length=1000)]
QuestionPolicy = Annotated[str, Field(max_length=1000)]

CoworkerTeamRefusalCode = Literal[
    "coworker_team_not_found",
    "work_type_not_found",
    "agent_not_found",
    "principal_not_found",
    "team_slug_exists",
    "work_type_slug_exists",
    "agent_already_assigned",
    "trigger_conflict",
    "work_type_in_use",
    "team_in_use",
    "team_has_members",
    "repository_not_bound",
]


class _In(BaseModel):
    model_config = ConfigDict(strict=True, extra="forbid", hide_input_in_errors=True)


class CoworkerTeamScopeIn(_In):
    resource_kind: ScopeKind
    provider_kind: IdentityText
    host: str = ""
    external_id: IdentityText
    display_name: IdentityText


class CoworkerTeamCreateIn(_In):
    slug: Slug
    name: Name
    description: Description = ""
    owner_principal_ids: list[JsonUuid] = Field(default_factory=list)
    scopes: list[CoworkerTeamScopeIn] = Field(default_factory=list)
    member_agent_ids: list[JsonUuid] = Field(default_factory=list)
    default_autonomy_level: Level = 2
    default_question_policy: QuestionPolicy = ""


class CoworkerTeamPatchIn(_In):
    expected_version: ExpectedVersion
    name: Name | None = None
    description: Description | None = None
    owner_principal_ids: list[JsonUuid] | None = None
    scopes: list[CoworkerTeamScopeIn] | None = None
    member_agent_ids: list[JsonUuid] | None = None
    default_autonomy_level: Level | None = None
    default_question_policy: QuestionPolicy | None = None


class CoworkerWorkTypeTriggerIn(_In):
    trigger_kind: TriggerKind
    repository: FactoryAutonomyRepositoryIn | None = None
    workflow_id: WorkflowId | None = None
    enabled: bool = True


class CoworkerWorkTypeIn(_In):
    expected_version: ExpectedVersion
    slug: Slug
    name: Name
    objective: ShortText
    acceptable_result: ShortText
    triggers: list[CoworkerWorkTypeTriggerIn] = Field(default_factory=list)
    admission_mode: AdmissionMode = "allow"
    admission_rule: ShortText
    autonomy_override: Override = "inherit"
    question_policy: QuestionPolicy | None = None


class CoworkerTeamBackfillIn(_In):
    batch_size: Annotated[int, Field(ge=1, le=2000)] = 500


class CoworkerTeamOwnerOut(BaseModel):
    principal_id: uuid.UUID
    display_name: str | None
    email: str | None


class CoworkerTeamScopeOut(BaseModel):
    id: uuid.UUID
    resource_kind: ScopeKind
    provider_kind: str
    host: str
    external_id: str
    display_name: str


class CoworkerTeamMemberOut(BaseModel):
    agent_id: uuid.UUID
    agent_name: str
    assigned_at: datetime


class CoworkerWorkTypeTriggerOut(BaseModel):
    id: uuid.UUID
    trigger_kind: TriggerKind
    repository: FactoryAutonomyRepositoryOut | None
    workflow_id: int | None
    enabled: bool


class CoworkerWorkTypeOut(BaseModel):
    id: uuid.UUID
    slug: str
    name: str
    objective: str
    acceptable_result: str
    triggers: list[CoworkerWorkTypeTriggerOut]
    admission_mode: AdmissionMode
    admission_rule: str
    autonomy_override: Override
    effective_autonomy: FactoryAutonomyEffectiveOut
    question_policy: str | None
    effective_question_policy: str
    updated_by: FactoryAutonomyActorOut | None
    updated_at: datetime | None


class CoworkerTeamOut(BaseModel):
    id: uuid.UUID
    tenant_id: uuid.UUID
    slug: str
    name: str
    description: str
    owners: list[CoworkerTeamOwnerOut]
    scopes: list[CoworkerTeamScopeOut]
    members: list[CoworkerTeamMemberOut]
    memory_scope_key: str
    default_autonomy_level: Level
    default_question_policy: str
    work_types: list[CoworkerWorkTypeOut]
    levels: list[FactoryAutonomyLevelOut]
    always_ask: str
    answer_surfaces: list[Literal["github", "slack", "console"]]
    version: int
    policy_version: int
    created_at: datetime
    updated_by: FactoryAutonomyActorOut | None
    updated_at: datetime | None


class CoworkerTeamListOut(BaseModel):
    items: list[CoworkerTeamOut]


class CoworkerTeamConflictDetail(BaseModel):
    code: Literal["team_version_conflict"]
    current_version: int
    current: CoworkerTeamOut


class CoworkerTeamConflict(BaseModel):
    detail: CoworkerTeamConflictDetail


class CoworkerTeamRefusalDetail(BaseModel):
    code: CoworkerTeamRefusalCode
    message: str


class CoworkerTeamRefusal(BaseModel):
    detail: CoworkerTeamRefusalDetail


class CoworkerTeamBackfillOut(BaseModel):
    teams_created: int
    work_types_created: int
    legacy_policies_reconciled: int
    work_items_updated: int
    work_items_untyped: int
    skipped_no_team: int
    skipped_deleted_work_type: int
    remaining: int
