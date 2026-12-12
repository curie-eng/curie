"""Wire shapes of a factory work-item decision on the console (ADR 0299).

The read (`WorkItemDecisionOut`) rides on ``GET /work-items/{id}`` as the
work item's ``decision``; the answer is
``POST /agents/{agent_id}/work-items/{work_item_id}/decision``. The evidence a
decision records is never part of either.
"""

from __future__ import annotations

import uuid
from datetime import datetime
from typing import Annotated, Literal

from pydantic import BaseModel, ConfigDict, Field, StrictInt

DecisionState = Literal["outstanding", "allowed_once", "always_allowed", "binding_removed"]
DecisionChoice = Literal["once", "always"]
DecisionSurface = Literal["github", "slack", "console"]
Level = Annotated[StrictInt, Field(ge=0, le=4)]

# Every coded refusal the answer route gives.
FactoryDecisionRefusalCode = Literal[
    "invalid_request",
    "not_found",
    "link_required",
    "link_ambiguous",
    "not_eligible",
    "authority_unavailable",
    "already_decided",
    "stale",
    "closed",
    "choice_not_offered",
    "unavailable",
]


class FactoryDecisionLevelOut(BaseModel):
    """One autonomy level by name, and the decisions it permits."""

    level: int
    name: str
    permits: str


class FactoryDecisionEffectiveOut(BaseModel):
    """The workflow's effective level when the offer was made, and where it came from."""

    level: int
    name: str
    # "default": inherited from the factory default; "override": set on the workflow.
    source: Literal["default", "override"]
    policy_version: int


class FactoryDecisionRepositoryOut(BaseModel):
    kind: str
    host: str
    project_id: str
    path: str


class FactoryDecisionWorkflowOut(BaseModel):
    """The CI workflow whose level "always allow" sets."""

    repository: FactoryDecisionRepositoryOut
    workflow_id: int


class FactoryDecisionActorOut(BaseModel):
    """The code host account that decided: immutable id and the login it had."""

    id: str
    login: str


class FactoryDecisionOutcomeOut(BaseModel):
    choice: DecisionChoice
    actor: FactoryDecisionActorOut
    surface: DecisionSurface
    resolved_at: datetime
    # The policy version "always allow" wrote; null for "allow once".
    policy_version: int | None


class WorkItemDecisionOut(BaseModel):
    """A work item's outstanding decision, else its latest resolved one."""

    id: uuid.UUID
    # The displayed reference, ``D-<first 8 hex of the id>v<question version>``.
    reference: str
    question_version: int
    state: DecisionState
    url: str | None
    category: str
    # The level the proposed scope needs; "unknown" when it cannot be established.
    required_level: int | Literal["unknown"]
    offered: list[DecisionChoice]
    effective: FactoryDecisionEffectiveOut
    # The required level by name and what it permits; null when unknown.
    proposed: FactoryDecisionLevelOut | None
    workflow: FactoryDecisionWorkflowOut
    # Null while outstanding.
    outcome: FactoryDecisionOutcomeOut | None


class FactoryDecisionIn(BaseModel):
    """One answer to the decision the console showed.

    ``question_version`` and ``displayed_level`` are what the person saw; a
    refreshed offer answers ``stale``. ``request_key`` names this submission:
    sending it again returns the recorded result.
    """

    model_config = ConfigDict(extra="forbid")

    decision_id: uuid.UUID
    question_version: Annotated[StrictInt, Field(ge=1)]
    choice: DecisionChoice
    displayed_level: Level | Literal["unknown"]
    request_key: uuid.UUID


class FactoryDecisionOut(BaseModel):
    """An applied answer and the decision as it now stands."""

    result: Literal["allowed_once", "always_allowed"]
    decision: WorkItemDecisionOut


class FactoryDecisionRefusalDetail(BaseModel):
    code: FactoryDecisionRefusalCode
    message: str
    # The decision as it stands, on ``already_decided`` (with who decided) and
    # ``stale`` (the refreshed offer to ask again with).
    decision: WorkItemDecisionOut | None = None


class FactoryDecisionRefusal(BaseModel):
    detail: FactoryDecisionRefusalDetail


class FactoryDecisionAuthRefusal(BaseModel):
    detail: str
