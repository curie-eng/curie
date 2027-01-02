import uuid
from datetime import datetime
from decimal import Decimal
from typing import Annotated, Any, Literal

from curie_internal.requester_coding_instructions import AbsenceReason
from pydantic import (
    AwareDatetime,
    BaseModel,
    ConfigDict,
    Field,
    StrictBool,
    StringConstraints,
)

from curie_api.factory_retry_policy import RetrySafety
from curie_api.schemas.factory_decisions import WorkItemDecisionOut


class IssueReadContextMint(BaseModel):
    """Trusted worker identity for one factory execution's issue read (ADR 0187)."""

    model_config = ConfigDict(extra="forbid")

    execution_request_id: uuid.UUID
    # True only for a publication recovery request's own execute delivery
    # (#5429): its runner learns from the capability to construct no model
    # session. A later CI fix or review turn on the same request mints false.
    publication_recovery: StrictBool


class IssueReadContext(BaseModel):
    """The execution scoped capability and the one issue it names: ``issue`` is
    how a person names it (``curie-eng/curie#12`` on GitHub, ``PROJ-12`` on Jira)."""

    work_item_id: uuid.UUID
    execution_request_id: uuid.UUID
    issue: str
    capability: str


class IssueReadResult(BaseModel):
    """The ticket as its tracker renders it in markdown (title, description and
    comments), its link, and the execution deadline and total allowed seconds.
    ``draft_publication`` says that this API opens a change that review did not
    approve as a draft pull request, and that this run may still open one (ADR 0321).

    The platform parses and stores none of the ticket content.
    """

    issue: str
    url: str
    ticket: str
    execution_deadline: AwareDatetime
    execution_seconds: int
    draft_publication: bool = False


class ExecutionBindingOut(BaseModel):
    """The execution a runner process is bound to (ADR 0278, #5592).

    The runner checks the worker's requester context envelope against it, and
    its presence tells the runner to wait for one before any model work.
    """

    tenant_id: uuid.UUID
    work_item_id: uuid.UUID
    execution_request_id: uuid.UUID
    execution_fence: int


class CompletionContractOut(BaseModel):
    """How the execution completes: by a pull request (``implementation``), or
    by publishing a retained publication candidate with no model run
    (``publication_recovery``, #5429).

    ``execution`` is the ADR 0278 binding of an ``implementation`` execution.
    A ``publication_recovery`` answer carries none: that process runs no
    model, so it waits for no requester context.
    """

    completion_contract: Literal["implementation", "publication_recovery"]
    execution: ExecutionBindingOut | None
    # Whether this execution may propose one learned rule (#5796, ADR 0287):
    # true exactly when the request is a revision admitted from reviewer
    # feedback, its agent has ``memory_rule_proposals`` on, its WorkItem's
    # pull request lineage is open and the WorkItem is not cancelled, at the
    # time of the call. Always false for ``publication_recovery``. The runner
    # mounts ``propose_rule`` only when it is true. A permanent field: later
    # narrowings of this answer keep it, with this meaning.
    rule_proposal: bool


class QuestionsSubmission(BaseModel):
    """The runner question tool's call (#5785): what the investigation found and
    the numbered questions. The API checks the bounds and composes the comment;
    input outside them, a missing field, a field of another type or a body that
    is not one JSON object included, is refused 409 ``invalid_questions`` with
    nothing echoed, as is a comment that would pass 25,000 characters once
    composed and redacted."""

    summary: Any = Field(
        default=None,
        description="What the investigation found, 1 to 600 characters, including a "
        "reproduction result when there is one.",
    )
    questions: Any = Field(
        default=None,
        description="1 to 10 questions, each 1 to 1,000 characters with no blank line.",
    )


class RuleProposalSubmission(BaseModel):
    """The runner ``propose_rule`` tool's call (#5796): one standing rule for the
    repository and why it is general, each one line of at most 240 UTF-8 bytes
    with no reserved heading or section marker. Exactly these two string
    fields; any other body is refused 422 ``invalid_body`` with nothing echoed.
    The agent, scope, source and proposer come from the capability and the
    stored request, never from the body."""

    model_config = ConfigDict(extra="forbid")

    rule: str = Field(description="The rule, one sentence of at most 240 UTF-8 bytes.")
    reason: str = Field(
        description="Why the feedback states a general rule, at most 240 UTF-8 bytes."
    )


class RuleProposalOut(BaseModel):
    """A stored proposal: a hidden candidate, shown to a person only after the
    pull request merges."""

    status: Literal["candidate"]


class QuestionsOut(BaseModel):
    """The posted round: ``round`` of ``rounds_limit`` for the WorkItem."""

    round: int
    rounds_limit: int


WorkItemOutcomeState = Literal[
    "queued",
    "waiting",
    "running",
    "cancellation_requested",
    "cancelled",
    "expired",
    "failed",
    "awaiting_approval",
    "publishing",
    "published",
    "completed_unpublished",
]
WorkItemCiState = Literal["passing", "failing", "pending", "none", "unavailable", "not_applicable"]
# Who an execution's model calls are billed to (#5376, ADR 0268).
ModelAuthMode = Literal["service", "personal"]
RetryKind = Literal["owner_loss", "failure"]


class ResourceGateOut(BaseModel):
    """The raised limit a blocked retry of a resource failure waits for (#5427).

    ``failed_limit`` is the limit the failed attempt actually had; the retry
    starts only when the limit delivered to its own sandbox is larger.
    ``volume`` names the scratch volume for a scratch gate.
    """

    condition: str
    dimension: Literal[
        "memory",
        "ephemeral_storage",
        "scratch",
        "max_turns",
        "history_capacity",
        "execution_seconds",
    ]
    volume: str | None
    failed_limit: int


class CodingInstructionsMetadata(BaseModel):
    """Public selection metadata; the private snapshot text is never serialized."""

    state: Literal["absent", "selected"]
    absence_reason: AbsenceReason | None = None
    revision: int | None = None
    sha256: str | None = None
    format_version: Literal[1] | None = None


class MemoryRulesMetadata(BaseModel):
    """The learned rules pinned at admission (#5798): numbers and digest, never the text."""

    state: Literal["absent", "selected"]
    count: int = 0
    rule_numbers: list[int] = Field(default_factory=list)
    sha256: str | None = None
    format_version: Literal[1] | None = None


class WorkItemRequestOut(BaseModel):
    """Operator view of one ExecutionRequest (#2577). Built from an explicit
    allowlist dict, never from an ORM row, so no runtime-owner field leaks."""

    sequence: int
    status: str
    created_at: datetime
    wait_deadline: datetime | None
    started_at: datetime | None
    execution_deadline: datetime | None
    terminal_at: datetime | None
    terminal_cause: str | None
    termination_observation: str | None
    capacity_deferrals: int
    last_deferral_reason: str | None
    last_start_failure_detail: str | None
    # The owner tuple this request snapshotted at insertion (#5376).
    tenant_id: uuid.UUID | None = None
    model_auth_mode: ModelAuthMode = "service"
    owner_principal_id: uuid.UUID | None = None
    enrollment_generation: int | None = None
    coding_instructions_selection_id: uuid.UUID | None = None
    coding_instructions_evidence: Literal["none", "pending", "applied", "failed"] = "none"
    # Whether this request's runner loaded the WorkItem's pinned learned rules (#5798).
    memory_rules_evidence: Literal["none", "pending", "applied", "failed"] = "none"
    # Automatic retry lineage (ADR 0269): the request this one retries, and
    # whether it was admitted after owner loss or after an ordinary failure.
    retry_of_request_id: uuid.UUID | None
    retry_kind: RetryKind | None
    # The earliest time the reconciler dispatches the request; a blocked retry
    # stores its waiting deadline here.
    dispatch_not_before: datetime
    # The named condition a blocked retry waits for; null when nothing blocks it.
    blocked_on: str | None
    # The raised limit a resource gated retry waits for; null when ungated.
    resource_gate: ResourceGateOut | None
    # The worker's side effect fact from this request's finish; null when the
    # request did not end through a worker finish or its worker sent no fact,
    # as a worker from an earlier release does.
    retry_safety: RetrySafety | None


class WorkItemPrOut(BaseModel):
    number: int
    url: str
    status: str


class WorkItemPublicationOut(BaseModel):
    status: str
    revision_number: int | None
    approval_status: str | None


class WorkItemCorrectnessOut(BaseModel):
    """The platform never asserts correctness; the bundle owns it (ADR 0162)."""

    asserted: Literal[False] = False
    owner: Literal["bundle"] = "bundle"


class WorkItemCiOut(BaseModel):
    """A live, unpersisted CI observation of the published head."""

    state: WorkItemCiState
    reason: str | None = None
    head_sha: str | None = None
    observed_at: datetime | None = None


class WorkItemUsageRole(BaseModel):
    """Tokens and estimate of one role (#3223). The estimate covers priced rows only."""

    tokens: int = 0
    estimated_cost_usd: Decimal | None = None
    cost_complete: bool = True


class WorkItemUsageModel(BaseModel):
    model: str
    role: Literal["implementer", "reviewer"]
    input_tokens: int = 0
    cached_input_tokens: int = 0
    cache_write_tokens: int = 0
    output_tokens: int = 0
    estimated_cost_usd: Decimal | None = None


class WorkItemUsageRequest(BaseModel):
    request_id: uuid.UUID
    tokens: int = 0
    estimated_cost_usd: Decimal | None = None


class WorkItemUsagePriceSource(BaseModel):
    source: str
    as_of: datetime


class WorkItemUsageOut(BaseModel):
    """Token usage and estimated cost summed over every request of a WorkItem (#3223).

    ``cost_complete`` is false when any reported model had no price, and then
    ``estimated_cost_usd`` covers only the priced models. It is also false when
    ``requests_without_usage`` (started requests with no usage report) is > 0, or
    ``requests_with_partial_usage`` (requests with a turn that is not reported).
    ``runs`` counts the started requests that could use a model, so a
    publication recovery is not one.
    """

    work_item_id: uuid.UUID
    total_tokens: int
    estimated_cost_usd: Decimal | None
    cost_complete: bool
    requests_without_usage: int = 0
    requests_with_partial_usage: int = 0
    runs: int = 0
    roles: dict[str, WorkItemUsageRole]
    models: list[WorkItemUsageModel]
    requests: list[WorkItemUsageRequest]
    price_sources: list[WorkItemUsagePriceSource]
    pr_number: int | None = None
    pr_url: str | None = None


class WorkItemCostSummaryOut(BaseModel):
    """Cost per merged pull request over one period (#6515).

    ``total_estimated_cost_usd`` is the sum of the priced estimates of every
    ticket whose first run was admitted in the period; it is zero when no priced
    row exists. ``incomplete_cost_tickets`` counts tickets whose cost is not
    complete (an unpriced model with tokens, or a started request with no usage
    report), so the total is a lower bound while it is positive.
    ``average_per_merged_pull_request_usd`` is null when no pull request merged.
    """

    days: int
    tickets: int
    pull_requests: int
    merged_pull_requests: int
    total_estimated_cost_usd: Decimal
    average_per_merged_pull_request_usd: Decimal | None
    incomplete_cost_tickets: int


WorkItemStageState = Literal["done", "current", "redo", "blocked", "pending"]


class WorkItemStageOut(BaseModel):
    """One stage of the factory progress strip, as the status card shows it."""

    id: str
    label: str
    state: WorkItemStageState
    round_label: str | None


class WorkItemProgressOut(BaseModel):
    """The latest execution's progress, derived by ``factory_phase_view.phase_view``."""

    current: str | None
    note: str | None
    stages: list[WorkItemStageOut]


class WorkItemTrackerOut(BaseModel):
    """The tracker issue that keys the WorkItem (ADR 0197).

    ``scope_id`` and ``issue_id`` are the tracker's immutable ids as text;
    ``display_key`` (a Jira key) is for display only. ``url`` is the tracker's
    own link to the issue.
    """

    kind: str
    host: str
    scope_id: str
    issue_id: str
    display_key: str | None
    url: str


class WorkItemRepositoryOut(BaseModel):
    """The repository frozen on the WorkItem at admission; ``path`` is display."""

    code_host_kind: str
    host: str
    project_id: str
    path: str


class WorkItemCiObservationOut(BaseModel):
    """Item-level observation; the failed execution remains historical truth."""

    status: Literal["observing", "completed", "expired", "invalidated"]
    head_sha: str
    reason: str | None
    created_at: datetime
    expires_at: datetime
    observed_at: datetime | None


class WorkItemMaintenanceEventOut(BaseModel):
    id: int
    recorded_at: datetime
    lineage_id: uuid.UUID
    source_request_id: uuid.UUID
    repair_request_id: uuid.UUID | None
    reason: str
    outcome: str
    head_sha: str
    base_ref: str | None
    base_sha: str | None


class WorkItemWorkTypeOut(BaseModel):
    """The co-worker work type stamped on the WorkItem at admission (ADR 0307)."""

    id: uuid.UUID
    slug: str
    name: str
    source: Literal["admitted", "derived_backfill"]


class WorkItemOutcomeOut(BaseModel):
    id: uuid.UUID
    agent_id: uuid.UUID
    origin: Literal["ci_signal", "selected", "unknown"]
    origin_workflow_id: int | None
    tracker: WorkItemTrackerOut
    repository: WorkItemRepositoryOut
    cancelled_at: datetime | None
    created_at: datetime
    updated_at: datetime
    state: WorkItemOutcomeState
    actionable_cause: str
    objective: str | None
    objective_truncated: bool
    requester: str | None
    pr: WorkItemPrOut | None
    publication: WorkItemPublicationOut | None
    correctness: WorkItemCorrectnessOut
    # Null on the list route: CI is observed live on the detail route only.
    ci: WorkItemCiOut | None
    ci_observation: WorkItemCiObservationOut | None = None
    maintenance_history: list[WorkItemMaintenanceEventOut] = Field(default_factory=list)
    requests: list[WorkItemRequestOut]
    # ``derive_outcome`` stays pure and leaves these null; ``_views`` fills
    # them from the factory status comment rows and phase reports.
    title: str | None = None
    progress: WorkItemProgressOut | None = None
    # Who the WorkItem's executions run as (#5376, ADR 0268): the tenant, the
    # mode, and for a personal WorkItem its owner principal and the bound
    # enrollment generation. Identifiers only, never a credential.
    tenant_id: uuid.UUID | None = None
    model_auth_mode: ModelAuthMode = "service"
    owner_principal_id: uuid.UUID | None = None
    enrollment_generation: int | None = None
    requester_principal_id: uuid.UUID | None = None
    coding_instructions: CodingInstructionsMetadata
    memory_rules: MemoryRulesMetadata
    # The WorkItem's lifetime automatic retry allowance (ADR 0269): slots spent
    # by owner loss and ordinary failures together, and the limit.
    automatic_retries_used: int
    automatic_retry_limit: int
    # The factory decision this work item waits on, else its latest resolved
    # one (ADR 0299). Null on the list route and when it never asked one.
    decision: WorkItemDecisionOut | None = None
    waiting_on_people: bool
    team_id: uuid.UUID | None = None
    work_type: WorkItemWorkTypeOut | None = None
    autonomy_level_at_intake: int | None = None


class WorkItemOutcomeList(BaseModel):
    items: list[WorkItemOutcomeOut]
    limit: int
    truncated: bool


# Every answer the factory Slack steering route gives (#5414). Each refusal is
# final for its delivery; only an unavailable code host answers 503.
FactorySlackSteerOutcome = Literal[
    "admitted",
    "queued",
    "applied",
    "source_changed",
    "target_mismatch",
    "guidance_queue_full",
    "guidance_expired",
    "invalid_text",
    "not_mapped",
    "receipt_mismatch",
    "sender_unverified",
    "code_host_identity_missing",
    "code_host_identity_ambiguous",
    "code_host_identity_unsupported",
    "code_host_mismatch",
    "repository_mismatch",
    "not_authorized",
    "work_item_cancelled",
    "lineage_closed",
    "no_pull_request",
    "pull_request_not_open",
    "pull_request_branch_mismatch",
    "authority_changed",
    "objective_too_large",
    "admission_refused",
    # A decision reply in the run's thread (ADR 0299); it never steers.
    "decision_applied",
    "decision_already_decided",
    "decision_stale",
    "decision_not_eligible",
    "decision_unavailable",
    "decision_not_found",
    # A reply to the run's outstanding questions (ADR 0304 decision 3); it never
    # steers. ``reason`` says why one was refused.
    "answer_received",
    "answer_refused",
    # A request to start a stopped run again; it never steers. ``reason`` says why
    # one was refused.
    "restart_started",
    "restart_refused",
]


class FactorySlackSteerIn(BaseModel):
    """One threaded Slack mention in a factory run's root, as the worker consumed it.

    ``receipt`` is the dispatcher's verified mention receipt
    (``curie_internal.slack_mention_receipt.SlackMentionReceipt``), validated by
    the route so a malformed one is a refusal, not a retry. ``author`` is the
    turn's Slack user id; the receipt must name the same delivery, route and
    sender.
    """

    model_config = ConfigDict(extra="forbid")

    delivery_id: str = Field(min_length=1, max_length=256)
    channel_identity: str = Field(min_length=1, max_length=256)
    channel: str = Field(min_length=1, max_length=64)
    root_ts: str = Field(min_length=1, max_length=64)
    author: str = Field(min_length=1, max_length=64)
    receipt: dict[str, Any]


class FactoryAccountLinkOut(BaseModel):
    """What a person without account links can do now (ADR 0322).

    ``offered`` carries a single-use ``url`` for that person alone: it goes only
    into a private message, never into a thread, a log or a stored row.
    ``recent`` means a link was issued to them moments ago. ``setup_needed``
    names the settings the operator has not filled in.
    """

    state: Literal["offered", "recent", "setup_needed"]
    url: str | None = None
    missing: list[str] = Field(default_factory=list)


class FactorySlackSteerOut(BaseModel):
    outcome: FactorySlackSteerOutcome
    request_id: str | None = None
    request_status: str | None = None
    replayed: bool = False
    pull_request_url: str | None = Field(default=None, exclude_if=lambda value: value is None)
    reason: str | None = None
    # A decision reply's reference as the person typed it, and for
    # ``decision_stale`` the reference of the current offer.
    decision_reference: str | None = Field(default=None, exclude_if=lambda value: value is None)
    current_decision_reference: str | None = Field(
        default=None, exclude_if=lambda value: value is None
    )
    account_link: FactoryAccountLinkOut | None = Field(
        default=None, exclude_if=lambda value: value is None
    )
    # The ticket, for ``answer_refused`` and ``restart_refused`` outside a public thread.
    ticket_url: str | None = Field(default=None, exclude_if=lambda value: value is None)


class FactorySlackVoiceOut(BaseModel):
    outcome: Literal["pending", "draft", "confirmed", "rejected", "refused"]
    disposition: Literal["queued", "applied"] | None = None
    replayed: bool = False
    reason: str | None = None


# Every answer the factory Slack kickoff route gives (#5380). ``not_factory``
# sends the mention down the ordinary chat path; every other refusal is final
# for its delivery and is replied in its thread. Only an unavailable code host
# or store answers 503.
FactorySlackKickoffOutcome = Literal[
    "admitted",
    "not_factory",
    "receipt_mismatch",
    "test_driver_refused",
    "binding_missing",
    "binding_ambiguous",
    "link_missing",
    "link_multiple",
    "link_malformed",
    "link_host_unsupported",
    "link_pull_request",
    "sender_unverified",
    "enrollment_inactive",
    "issue_inaccessible",
    "issue_closed",
    "publication_exists",
    "base_refused",
    "thread_conflict",
    "authority_changed",
    "admission_refused",
]


class FactorySlackKickoffIn(BaseModel):
    """One Slack mention linking an issue, at a channel root or in a thread no
    factory run owns, as the worker consumed it.

    ``receipt`` is the dispatcher's verified mention receipt
    (``curie_internal.slack_mention_receipt.SlackMentionReceipt``, version 1
    for a person, 2 for a declared test driver), validated by the route so a
    malformed one is a refusal, not a retry. ``root_ts`` is the thread's ts, or
    the message's own at root. ``author`` is the turn's Slack user id; the
    receipt must name the same delivery, route and sender.
    ``placeholder_ts`` is the ts of the dispatcher's placeholder reply under
    the mention, None when it posted none; an admission stores it as the
    run's progress card.
    """

    model_config = ConfigDict(extra="forbid")

    delivery_id: str = Field(min_length=1, max_length=256)
    channel_identity: str = Field(min_length=1, max_length=256)
    channel: str = Field(min_length=1, max_length=64)
    root_ts: str = Field(min_length=1, max_length=64)
    author: str = Field(min_length=1, max_length=64)
    receipt: dict[str, Any]
    placeholder_ts: str | None = Field(default=None, min_length=1, max_length=64)


class FactorySlackKickoffOut(BaseModel):
    """The kickoff decision. ``reason`` is the resolver's reason for
    ``sender_unverified``, the base refusal code for ``base_refused`` and the
    admission refusal code for ``admission_refused``."""

    outcome: FactorySlackKickoffOutcome
    request_id: str | None = None
    request_status: str | None = None
    work_item_id: str | None = None
    issue_url: str | None = None
    replayed: bool = False
    reason: str | None = None
    connect_url: str | None = None
    plan_url: str | None = None


# The operator's reason for a retry, stripped before validation, hashing and storage.
RetryReason = Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=500)]


class WorkItemRetryIn(BaseModel):
    """An operator's request to admit one fresh request for a failed WorkItem (#5431).

    ``request_id`` is the operator's idempotency key. ``expected_version`` is
    the WorkItem version the operator read. ``dry_run`` answers the exact plan
    and writes nothing, reserving neither the key nor a retry slot.
    """

    model_config = ConfigDict(extra="forbid")

    request_id: uuid.UUID
    expected_version: int = Field(ge=1)
    reason: RetryReason
    dry_run: StrictBool = False


class WorkItemRetryOut(BaseModel):
    """The admission an operator retry made, would make (dry run) or made before (replay).

    ``disposition`` is the successor's kind: ``implementation`` reruns the
    work, ``publication_recovery`` publishes the retained candidate without a
    model run. ``retries_used`` counts the slot this admission spends.
    ``successor_request_id`` and ``recorded_at`` are null in a dry run.
    """

    work_item_id: uuid.UUID
    request_id: uuid.UUID
    dry_run: bool
    replayed: bool
    disposition: Literal["implementation", "publication_recovery"]
    predecessor_request_id: uuid.UUID
    predecessor_cause: str
    successor_request_id: uuid.UUID | None
    successor_dispatch_not_before: datetime
    successor_blocked_on: str | None
    work_item_version: int
    retries_used: int
    retry_limit: int
    actor_kind: Literal["platform_key", "console_session"]
    recorded_at: datetime | None
