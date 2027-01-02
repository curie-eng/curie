"""SQLAlchemy models: agents, agent_versions, deployments.

Kept deliberately minimal (see docs/build-orchestration-plan.md). B2 added the
bundle columns; J1 added the git-flow columns (agents.repo_full_name,
agent_versions.commit_sha, deployments.bot_identity/commit_sha).
"""

from __future__ import annotations

import enum
import secrets
import uuid
from datetime import datetime
from decimal import Decimal
from typing import Any

from sqlalchemy import (
    CHAR,
    BigInteger,
    Boolean,
    CheckConstraint,
    ColumnElement,
    DateTime,
    Enum,
    ForeignKey,
    ForeignKeyConstraint,
    Identity,
    Index,
    Integer,
    LargeBinary,
    Numeric,
    SmallInteger,
    String,
    Text,
    UniqueConstraint,
    func,
    text,
)
from sqlalchemy.dialects.postgresql import ARRAY, JSONB, UUID
from sqlalchemy.ext.hybrid import hybrid_property
from sqlalchemy.orm import Mapped, mapped_column, relationship, validates

from .approval_wording import approval_display, describe_approval
from .db import SCHEMA, Base
from .forges.types import RepositoryRef, TrackerIssueRef
from .repo_full_name import normalize_repo_full_name
from .sealed_snapshot import is_sealed_envelope

# Work-item execution deadline bounds (#3071). An agent's
# `execution_deadline_seconds` NULL means the default; a set value is bounded
# by the minimum and maximum, and the ExecutionRequest CHECK caps every row at
# the maximum.
DEFAULT_EXECUTION_DEADLINE_SECONDS = 1800
MIN_EXECUTION_DEADLINE_SECONDS = 60
MAX_EXECUTION_DEADLINE_SECONDS = 43200

GIT_FLOW_CREATED_BY = "git-flow"


class DeployNoticeOutbox(Base):
    """Credential-free, installation-scoped notice owed after git-flow settles."""

    __tablename__ = "deploy_notice_outbox"
    __table_args__ = (
        Index(
            "ix_deploy_notice_outbox_pending",
            "stream",
            "created_at",
            postgresql_where=text("enqueued_at IS NULL"),
        ),
        Index("ix_deploy_notice_outbox_enqueued_at", "enqueued_at"),
        Index("ix_deploy_notice_outbox_repo_window", "stream", "repo", "created_at"),
        {"schema": SCHEMA},
    )

    key: Mapped[str] = mapped_column(String(64), primary_key=True)
    stream: Mapped[str] = mapped_column(Text)
    # Case-folded repository full name, which the per-repository notice bound
    # counts by (docs/operations.md).
    repo: Mapped[str] = mapped_column(Text)
    payload: Mapped[str] = mapped_column(Text)
    attempts: Mapped[int] = mapped_column(server_default="0", default=0)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    enqueued_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), default=None)


# The tenant self-host auto-provisions (migration 0051), at a fixed id so later
# migrations and server defaults can name it without a lookup.
DEFAULT_TENANT_ID = uuid.UUID("00000000-0000-0000-0000-000000000001")


class AgentStatus(enum.StrEnum):
    """Lifecycle of a bot (ADR 0166 decision 3). A plain string column checked by
    ``agents_status_ck``. Nothing routes on it yet: which states still answer a
    channel event is decided where inbound events are authorized (#2914)."""

    active = "active"
    paused = "paused"
    draining = "draining"
    retired = "retired"


class Environment(enum.StrEnum):
    prod = "prod"
    dev = "dev"


class ApprovalStatus(enum.StrEnum):
    """Lifecycle of a durable approval (ADR-0010). Stored as a plain string
    column (like ``Deployment.status``) so the resolve-once compare-and-set is
    a conditional UPDATE on the value, with these constants as the vocabulary."""

    pending = "pending"
    approved = "approved"
    rejected = "rejected"
    expired = "expired"
    # The issuing connector reported its requester withdrew the request before
    # any decision: neither an approver's answer nor a deadline lapse.
    withdrawn = "withdrawn"


class ActionStatus(enum.StrEnum):
    """Lifecycle of one recorded action (ADR-0117).

    Two frames make one record. ``pending`` is the opening frame: the call was
    made and its result has not arrived. A turn that dies here leaves the row at
    ``pending`` forever, which is the honest state -- something may have changed
    and nothing came back to say what.
    """

    pending = "pending"
    succeeded = "succeeded"
    failed = "failed"


# ADR 0271 decision 1: a route map carrying an ``approver_ticket`` key (even a
# malformed one, as ``approver_tickets.has_selector`` reads it) keeps the
# requester flag on, for every writer. Migration 0153 carries a frozen copy.
AGENT_SELECTOR_REQUIRES_REQUESTER_IDENTITY_CHECK = (
    "connector_requester_identity OR NOT COALESCE(jsonb_path_exists(approval_routes, "
    "'strict $.* ? (@.type() == \"object\" && exists(@.approver_ticket))', '{}', true), false)"
)
# ADR 0297: the same holds for a ``source_ticket_signer`` key. Migration 0202
# carries a frozen copy.
AGENT_SIGNER_REQUIRES_REQUESTER_IDENTITY_CHECK = (
    "connector_requester_identity OR NOT COALESCE(jsonb_path_exists(approval_routes, "
    "'strict $.* ? (@.type() == \"object\" && exists(@.source_ticket_signer))', '{}', true), "
    "false)"
)


class Agent(Base):
    __tablename__ = "agents"
    __table_args__ = (
        CheckConstraint(
            "publication_policy IN ('approve', 'auto')",
            name="agents_publication_policy_ck",
        ),
        CheckConstraint(
            "publication_policy_version >= 1",
            name="agents_publication_policy_version_ck",
        ),
        CheckConstraint(
            "publication_branch_prefix IS NULL OR ("
            "char_length(publication_branch_prefix) BETWEEN 2 AND 64 "
            "AND publication_branch_prefix ~ '^[A-Za-z0-9][A-Za-z0-9._-]{0,62}/$' "
            "AND publication_branch_prefix NOT LIKE '%..%' "
            "AND publication_branch_prefix NOT LIKE '%.lock/' "
            "AND publication_branch_prefix NOT LIKE '%./')",
            name="agents_publication_branch_prefix_ck",
        ),
        CheckConstraint(
            "execution_deadline_seconds IS NULL OR execution_deadline_seconds "
            f"BETWEEN {MIN_EXECUTION_DEADLINE_SECONDS} AND {MAX_EXECUTION_DEADLINE_SECONDS}",
            name="agents_execution_deadline_seconds_ck",
        ),
        CheckConstraint(
            "status IN ('active', 'paused', 'draining', 'retired')",
            name="agents_status_ck",
        ),
        CheckConstraint(
            "connector_requester_identity_version >= 1",
            name="agents_connector_requester_identity_version_ck",
        ),
        CheckConstraint(
            AGENT_SELECTOR_REQUIRES_REQUESTER_IDENTITY_CHECK,
            name="agents_approver_ticket_requires_requester_identity_ck",
        ),
        CheckConstraint(
            "factory_public_slack_channel IS NULL OR "
            "(factory_slack_channel IS NULL AND "
            "factory_public_slack_channel ~ '^[CG][A-Z0-9]{6,}$')",
            name="agents_factory_public_slack_channel_ck",
        ),
        CheckConstraint(
            AGENT_SIGNER_REQUIRES_REQUESTER_IDENTITY_CHECK,
            name="agents_source_ticket_signer_requires_requester_identity_ck",
        ),
        CheckConstraint(
            "factory_slack_channel IS NULL OR factory_slack_channel ~ '^[CG][A-Z0-9]{6,}$'",
            name="agents_factory_slack_channel_ck",
        ),
        # Carries tenant_id, so the owning team must be a team of the same tenant.
        ForeignKeyConstraint(
            ["tenant_id", "owning_team_id"],
            [f"{SCHEMA}.teams.tenant_id", f"{SCHEMA}.teams.id"],
            name="agents_owning_team_fkey",
        ),
        Index("ix_agents_owning_team_id", "owning_team_id"),
        # Target of a tenant-carrying reference to a bot, such as an identity
        # link's bot target (ADR 0198 decision 5).
        UniqueConstraint("tenant_id", "id", name="agents_tenant_id_id_key"),
    )

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    # The bot's tenant (ADR 0166 decision 3, migration 0101). The server default is
    # the default tenant so an N-1 writer inside the schema window, which names
    # no tenant, still lands its row somewhere valid. The worker's binding
    # resolver matches only its own tenant's agents.
    tenant_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey(f"{SCHEMA}.tenants.id", name="agents_tenant_id_fkey"),
        default=DEFAULT_TENANT_ID,
        server_default=text(f"'{DEFAULT_TENANT_ID}'::uuid"),
    )
    status: Mapped[str] = mapped_column(
        default=AgentStatus.active.value, server_default=AgentStatus.active.value
    )
    owning_team_id: Mapped[uuid.UUID | None] = mapped_column(UUID(as_uuid=True), default=None)
    # Opaque references into policy stores that do not exist yet. Nothing
    # dereferences them in this release.
    topic_policy_ref: Mapped[str | None] = mapped_column(default=None)
    data_classification_ref: Mapped[str | None] = mapped_column(default=None)
    retention_policy_ref: Mapped[str | None] = mapped_column(default=None)
    name: Mapped[str] = mapped_column(unique=True)
    # The GitHub repo (owner/name) whose pushes deploy this agent (J1).
    #
    # NOT unique (ADR-0091, #1070). One repository legitimately builds several
    # agents -- a dev bot and a prod bot are the same bundle on two channels,
    # which is what a dev/prod split of a Slack bot is. Which agent a push
    # deploys to is answered by the bundle's `deploy.yaml`, not by the schema.
    # Indexed because git-flow looks agents up by this column on every webhook.
    #
    # Deliberately asymmetric with the `channel` binding below: two agents
    # sharing a repository is intended, two sharing a channel is silent
    # shadowing.
    repo_full_name: Mapped[str | None] = mapped_column(default=None, index=True)
    # Success notices are opt-in; a rejected push is always reported to bound
    # Slack channels because no deployment row may exist to inspect afterward.
    deploy_notifications: Mapped[bool] = mapped_column(default=False, server_default="false")

    @validates("repo_full_name")
    def _validate_repo_full_name(self, _key: str, value: str | None) -> str | None:
        if value is None:
            return None
        return normalize_repo_full_name(value)

    # Per-agent budget (L1). Field names match the frozen ACI SessionConfig
    # CURIE_BUDGET so the worker passes them straight through at sandbox boot;
    # NULL means platform defaults apply.
    max_usd_per_day: Mapped[float | None] = mapped_column(default=None)
    max_output_tokens_per_run: Mapped[int | None] = mapped_column(default=None)
    # Per-agent model id (#254). Forwarded as CURIE_MODEL at sandbox boot so a
    # single agent can be pinned to a specific model (BYO-model, #24); NULL means
    # the platform/worker default model applies. The value is passed straight
    # through to the runner, which resolves it against its configured provider.
    model: Mapped[str | None] = mapped_column(default=None)
    # Per-agent reviewer model (#4120). NULL lets the runner choose the
    # credential's default; a value becomes the SDK's Opus alias target.
    reviewer_model: Mapped[str | None] = mapped_column(default=None)
    # Per-agent thinking depth (#1182, ADR-0098). Forwarded as CURIE_THINKING at
    # sandbox boot; NULL means the worker's CURIE_THINKING default applies, and
    # unset at both layers means the runner sends no thinking configuration and
    # the model's own default stands. Operator-owned like `model` above: a bundle
    # has no surface for it at any tier. The vocabulary is the runner's
    # (`curie_runner.thinking`), not this column's -- stored as a plain string so
    # the persistence layer does not have to track the harness.
    thinking: Mapped[str | None] = mapped_column(default=None)
    # Per-agent work-item execution deadline in seconds (#3071). Operator-owned
    # like `model`/`thinking`; NULL means DEFAULT_EXECUTION_DEADLINE_SECONDS.
    execution_deadline_seconds: Mapped[int | None] = mapped_column(default=None)
    # Per-agent runner cpu, memory, and ephemeral-storage (#3209). NULL means
    # the chart agentSandbox.runner.resources block. A set value is applied on
    # the next sandbox claim, not by resizing a sandbox that is already running.
    runner_resources: Mapped[dict[str, Any] | None] = mapped_column(JSONB, default=None)
    # Per-agent behavior packs: declarative, opt-in UX touches the worker applies
    # around a turn (a sampled "working..." line, a canned greeting reply). Stored
    # as JSON here and resolved onto the deployment by the worker's binding layer;
    # NULL means no packs (the platform default). The shape is validated by
    # schemas.agents.BehaviorPacksConfig on write and parsed by
    # curie_worker.behaviorpacks.BehaviorPacks on read.
    behavior_packs: Mapped[dict[str, Any] | None] = mapped_column(JSONB, default=None)
    # Per-agent permission gates (#245, ADR-0010): tool names whose calls
    # require human approval. Forwarded by the worker binding as
    # CURIE_APPROVAL_REQUIRED_TOOLS at sandbox boot; the runner's
    # can_use_tool callback blocks these calls and ends the turn
    # awaiting-approval. NULL means no permission gates (the bypass posture).
    approval_required_tools: Mapped[list[str] | None] = mapped_column(JSONB, default=None)
    # Per-agent approval route bindings (#247, ADR-0010): the workspace half of
    # the split policy. The bundle manifest declares gate points and route
    # NAMES (versioned with the agent); this maps each declared name to
    # workspace specifics: one Slack-only resolution target and an optional
    # channel-neutral notification target. The worker posts the sole resolving
    # card at ``resolution`` (whose address is persisted on the Approval row for
    # authorization) and may send a text-only ping at ``notification``. NULL
    # means no bindings; a named unbound route escalates rather than widening to
    # the requesting channel.
    approval_routes: Mapped[dict[str, Any] | None] = mapped_column(JSONB, default=None)
    # Per-agent connector secrets (ADR-0009, #429): the named secret VALUES the
    # bundle's authed MCP servers need (e.g. GITHUB_PERSONAL_ACCESS_TOKEN). The
    # bundle declares the NAMES (plugin-format `secrets`); values are supplied at
    # deploy and stored here for the LOCAL tier. The worker binding injects them
    # by name into the sandbox boot env, where `.mcp.json` `${VAR}` expansion
    # consumes them. NULL means no connector secrets. (The cluster tier delivers
    # values via a per-agent K8s Secret instead; only the names live here there.)
    secrets: Mapped[dict[str, Any] | None] = mapped_column(JSONB, default=None)
    # Rotation counter for this agent's inbound hook secret (ADR-0079, #269).
    #
    # NOT a secret, which is the point. The secret an upstream signs with is
    # DERIVED from the platform key, this agent's id and this number
    # (`hook_secret.derive`), so nothing a reader of this table finds lets them
    # forge a delivery. Bumping the counter rotates exactly one agent's hook
    # secret; storing the secret itself would have meant a third-party credential
    # sitting in plaintext in the control plane, and rotating it any other way
    # means rotating the platform key for every agent at once.
    hook_generation: Mapped[int] = mapped_column(default=0, server_default="0")
    # Which of this agent's hooks fan out, and by what (ADR-0134, amending
    # ADR-0079): hook name -> ``{"pointer": <RFC 6901 pointer>}``, the pointer
    # naming the field of a delivery body that identifies the thing the delivery
    # is about. NULL means no hook on this agent partitions, which is the
    # behavior every hook had before the column existed: one thread per hook.
    #
    # The pointer must name a STABLE identity of that thing -- a pull request
    # number, a ticket key, a thread ts -- and never a run id or a timestamp. A
    # partition IS a thread and owns a transcript, so an identity that changes
    # per delivery makes every transcript single-use and grows the state store
    # without bound. Nothing secret belongs here either (the neighboring
    # `hook_generation` comment's discipline): a pointer is configuration, and it
    # must not be extended into anything carrying a VALUE from the payload.
    hook_partitions: Mapped[dict[str, Any] | None] = mapped_column(JSONB, default=None)
    # Operator-controlled workload to repository map for inbound hooks (#2572).
    # Hook name -> ``{"workload_pointer": <RFC 6901>, "map": {workload: {repository,
    # revision}}}``. NULL means no hook on this agent selects a coding target
    # from a delivery: investigation may still run, coding does not guess a repo.
    source_bindings: Mapped[dict[str, Any] | None] = mapped_column(JSONB, default=None)
    # Who resolves a publication approval (ADR 0147). ``approve`` is today's
    # human gate and the value every pre-existing row receives. ``auto`` makes
    # the platform resolve the same approval row under the recorded policy.
    # The version increments when the operator changes the policy or its bounds,
    # so an in-flight auto approval cannot redeem after that change.
    publication_policy: Mapped[str] = mapped_column(
        default="approve", server_default="approve"
    )
    publication_policy_version: Mapped[int] = mapped_column(default=1, server_default="1")
    publication_draft: Mapped[bool] = mapped_column(default=False, server_default="false")
    publication_branch_prefix: Mapped[str | None] = mapped_column(default=None)
    # Whether this agent's bindings share one workflow-state namespace or each
    # get their own (#1525 follow-up). Cardinality alone (ADR-0118 decision 2)
    # governs routing and agent-scoped controls (budget, kill state, bundle
    # version) unconditionally -- those are never gated by this column. This
    # ONLY decides `workflow_state_entries.binding_scope`: False (default) keys
    # every binding's state store separately, so an agent invited to a second
    # channel it never explicitly opted into sharing does not silently start
    # mixing that channel's state into the first's. True shares one namespace
    # across every binding. Existing single-binding agents are unaffected
    # either way, since there is nothing else to share with.
    memory: Mapped[bool] = mapped_column(default=False, server_default="false")
    # Whether the runner mounts its remember/update/forget memory tools for this
    # agent (#1461, ADR-0167). Operator-owned; off by default. When on, the
    # worker hands the runner the binding-scoped channel memory URL.
    memory_writes: Mapped[bool] = mapped_column(default=False, server_default="false")
    # Whether the agent may propose learned memory rules (#5795). It gates
    # proposals only: a rule a person accepted applies whatever this says.
    memory_rule_proposals: Mapped[bool] = mapped_column(default=False, server_default="false")
    # Whether this agent's connector calls carry the verified human requester
    # (ADR 0270 decision 1, @spec CONNECTOR-REQUESTER-1). Operator-owned and
    # off by default. Written only by the `PATCH /agents/{id}` compare-and-set
    # on the version below, which every accepted write bumps
    # (`crud.agents.update_agent_connector_requester_identity`).
    connector_requester_identity: Mapped[bool] = mapped_column(
        default=False, server_default="false"
    )
    connector_requester_identity_version: Mapped[int] = mapped_column(default=1, server_default="1")
    # The one Slack channel this agent's factory runs post progress to (#5414).
    # The posting identity is the agent's single Slack binding for that channel,
    # checked on write. NULL posts nothing. ``factory_slack_since`` is the
    # database time it was last set, so only runs live from then on are posted;
    # both are cleared together.
    factory_public_slack_channel: Mapped[str | None] = mapped_column(Text, default=None)
    factory_slack_channel: Mapped[str | None] = mapped_column(Text, default=None)
    factory_slack_since: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), default=None
    )
    created_at: Mapped[datetime] = mapped_column(server_default=func.now())

    versions: Mapped[list[AgentVersion]] = relationship(
        back_populates="agent", cascade="all, delete-orphan"
    )
    # The agent's channel bindings (ADR-0096, #1459; PLURAL since ADR-0118,
    # migration 0030): an agent may hold more than one, so the API surface is a
    # list rather than an object.
    #
    # `order_by` is load-bearing, not cosmetic: `agent_channels` has no
    # `created_at` to fall back on, so without an explicit order the serialized
    # list's element order is whatever Postgres happens to return, and two
    # identical GETs could differ. `(kind, address, adapter)` is used because it
    # is the route every other layer keys by (`agent_channels_route_key`).
    #
    # `lazy="selectin"` is load-bearing, not a preference: every read path builds
    # `AgentOut` from this attribute after its session has been handed back, and
    # the default lazy strategy RAISES on attribute access outside an await under
    # asyncio instead of loading. Dropping it turns all three read endpoints into
    # 500s while the crud-level tests, which hold a live session, stay green.
    channels: Mapped[list[AgentChannel]] = relationship(
        back_populates="agent",
        cascade="all, delete-orphan",
        order_by="(AgentChannel.kind, AgentChannel.address, AgentChannel.adapter)",
        lazy="selectin",
    )


# The surface kinds a trigger label may sit on: every tracker surface (#4361,
# #4397 decision 10). Migration 0216 freezes the same rule.
TRIGGER_LABEL_KINDS = ("github", "gitlab", "jira", "linear")
TRIGGER_LABEL_CHECK = (
    "trigger_label IS NULL OR kind IN ('github', 'gitlab', 'jira', 'linear')"
)
MAX_TRIGGER_LABEL_LENGTH = 50


class AgentChannel(Base):
    """Where one agent listens: a channel KIND and an ADDRESS (ADR-0096, #1459).

    Replaces `agents.slack_channel` (migration 0021) so an agent can bind a
    channel kind the platform has never heard of without a schema change.

    `kind` names the owning adapter, selects the address-shape validator
    (`schemas.channels.validate_channel_binding`), AND routes: since ADR-0096 phase 2 the
    queue wire carries a required `ReplyHandle.kind`, so the worker resolves on
    the PAIR and the uniqueness below widened to match (migration 0023). The
    widening was only safe once no address-only consumer could run -- a
    pair-unique constraint under an address-only lookup would let two agents hold
    one address while the resolver could not tell them apart, which is #38's
    silent misrouting wearing a different hat. That ordering is why 0023 lands
    after the cutover proves no old worker is running. Migration 0070 widens the
    key to `(kind, address, adapter)` (ADR-0168 decision 3).

    `endpoint`/`adapter` are the server-controlled reply route: where this kind's
    replies go back through, and which egress credential authenticates them. They
    are set here by the platform and never accepted from an ingress request body.
    `generation` counts rotations: `update_channel_binding` mutates this row IN
    PLACE, and `POST /channels/token` bumps it on every mint, so the row id is a
    stable identity and the generation is the only thing that makes a rebind or
    remint observable to a credential minted before it.

    `allowed_callers` (ADR 0175, migration 0068) is who may start a turn through
    this binding: NULL for everyone, else the exact caller ids `admission.admit`
    matches. It is written only by its own endpoint, which leaves `generation`
    alone, because who may use a route is a separate question from the route.
    """

    __tablename__ = "agent_channels"
    __table_args__ = (
        # One agent per ROUTE, the `(kind, address, adapter)` triple (ADR-0168
        # decision 3, migration 0070; 0023 keyed the pair, 0021 the address).
        # A second agent bound to the same route could never respond -- it
        # would be silently shadowed (#38). Enforced here so it fails at create
        # time. The pair leads so `(kind, address)` lookups keep the index
        # prefix, and NULLS NOT DISTINCT keeps two route-less non-Slack rows
        # colliding on the pair.
        #
        # Migration 0105 widens it by `trigger_label` (#4361, #4397 decision
        # 10): two agents may share a tracker location under different labels.
        # Two unlabeled rows still collide; an explicit label equal to the
        # configured tracker label beside an unlabeled row does not collide
        # here, so `crud.channels.refuse_label_overlap` guards that case under
        # the pair advisory lock.
        UniqueConstraint(
            "kind",
            "address",
            "adapter",
            "trigger_label",
            name="agent_channels_route_key",
            postgresql_nulls_not_distinct=True,
        ),
        # A trigger label belongs only on a tracker surface (migration 0105).
        CheckConstraint(TRIGGER_LABEL_CHECK, name="agent_channels_trigger_label_ck"),
        CheckConstraint(
            "reply_wire_version IS NULL OR reply_wire_version IN ('1.5', '1.6')",
            name="agent_channels_reply_wire_version_ck",
        ),
        CheckConstraint(
            "(kind = 'slack' AND adapter IS NOT NULL AND endpoint IS NULL) "
            "OR (kind <> 'slack' AND (endpoint IS NULL) = (adapter IS NULL))",
            name="agent_channels_route_ck",
        ),
        # No agent_id uniqueness here (ADR-0118, migration 0030): an agent may
        # hold more than one binding now. ADR-0089's "one agent still binds one
        # channel" is amended in part -- the route key above is what stops two
        # agents claiming the same route; nothing stops one agent from claiming
        # several.
        #
        # PLAIN index on agent_id, because dropping that uniqueness dropped the
        # column's only index with it (migration 0030 recreates it as this).
        # `crud.channels.lock_agent_bindings` filters and orders by agent_id under
        # `FOR UPDATE` on every add, move and delete; unindexed, each of those
        # scans the whole table while holding locks.
        Index("ix_agent_channels_agent_id", "agent_id"),
    )

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    agent_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey(f"{SCHEMA}.agents.id", ondelete="CASCADE")
    )
    kind: Mapped[str]
    address: Mapped[str]
    # The agent's tenant, copied onto the row by every write path. The resolver
    # requires both to match, so a row out of step with its agent fails closed.
    tenant_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey(f"{SCHEMA}.tenants.id", name="agent_channels_tenant_id_fkey"),
        server_default=text(f"'{DEFAULT_TENANT_ID}'::uuid"),
    )
    # The work-item topic this binding serves; its foreign key arrives with the
    # work-item subsystem.
    topic_id: Mapped[uuid.UUID | None] = mapped_column(UUID(as_uuid=True), default=None)
    # The reply route (migration 0024) and, for `slack`, the bot identity
    # (ADR-0168 decision 3): a Slack row names its identity in `adapter` and has
    # no `endpoint`; any other kind sets both or neither.
    # `agent_channels_route_ck` states it at the database so a half-configured
    # route cannot be written out of band.
    endpoint: Mapped[str | None] = mapped_column(default=None)
    adapter: Mapped[str | None] = mapped_column(default=None)
    # Rotation counter (ADR-0096 D5, #2379). Bumped on every write to the ROUTE
    # (a move or re-assert through `update_channel_binding`, including one that
    # changes nothing) and on every `POST /channels/token` mint: re-asserting a
    # binding or reminting its credential both invalidate outstanding tokens.
    # Editing `allowed_callers` below does NOT bump it (ADR 0175 decision 4).
    generation: Mapped[int] = mapped_column(server_default="0", default=0)
    # Who may start a turn through this binding (ADR 0175, migration 0068).
    # NULL means everyone; a list is never empty (the API refuses it and
    # `agent_channels_allowed_callers_ck` states it at the database).
    # `none_as_null` is load-bearing: without it a Python None is stored as the
    # JSON value `null`, which is not SQL NULL and fails that CHECK.
    allowed_approvers: Mapped[list[str] | None] = mapped_column(JSONB(none_as_null=True))
    allowed_callers: Mapped[list[str] | None] = mapped_column(
        JSONB(none_as_null=True), default=None
    )
    # The label that starts factory work through this tracker surface (#4361,
    # migration 0105). NULL serves the configured tracker label;
    # `forges.surfaces.effective_trigger_label` is the only reader. Set only
    # when the binding is added; a move keeps it.
    trigger_label: Mapped[str | None] = mapped_column(
        String(MAX_TRIGGER_LABEL_LENGTH), default=None
    )
    # NULL keeps pause notices on the previous reply wire. "1.5" opts this
    # binding into pending_approval_id (migration 0210); "1.6" adds structured
    # approval_status updates (ADR 0309, migration 0215).
    reply_wire_version: Mapped[str | None] = mapped_column(String(8), default=None)

    agent: Mapped[Agent] = relationship(back_populates="channels")


class AgentVersion(Base):
    __tablename__ = "agent_versions"

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    agent_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey(f"{SCHEMA}.agents.id", ondelete="CASCADE"), index=True
    )
    # Row scoping only: the agent's tenant, copied by the write path.
    tenant_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey(f"{SCHEMA}.tenants.id", name="agent_versions_tenant_id_fkey"),
        server_default=text(f"'{DEFAULT_TENANT_ID}'::uuid"),
    )
    version_label: Mapped[str]
    bundle_ref: Mapped[str | None] = mapped_column(default=None)
    bundle_sha256: Mapped[str | None] = mapped_column(default=None)
    # The git commit this version was built from (J1); lets promote reuse the
    # already-built bundle instead of rebuilding.
    commit_sha: Mapped[str | None] = mapped_column(default=None, index=True)
    created_by: Mapped[str]
    created_at: Mapped[datetime] = mapped_column(server_default=func.now())

    agent: Mapped[Agent] = relationship(back_populates="versions")


class Deployment(Base):
    __tablename__ = "deployments"

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    agent_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey(f"{SCHEMA}.agents.id", ondelete="CASCADE"), index=True
    )
    version_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey(f"{SCHEMA}.agent_versions.id", ondelete="CASCADE"), index=True
    )
    # Row scoping only: the agent's tenant, copied by the write path.
    tenant_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey(f"{SCHEMA}.tenants.id", name="deployments_tenant_id_fkey"),
        server_default=text(f"'{DEFAULT_TENANT_ID}'::uuid"),
    )
    environment: Mapped[Environment] = mapped_column(
        Enum(Environment, name="environment", schema=SCHEMA)
    )
    commit_sha: Mapped[str | None] = mapped_column(default=None)
    # A deployment-level capability. The concrete repository is selected from
    # the opening thread message and stored in ThreadWorkspace only after the
    # operator allowlist authorizes it.
    workspace_enabled: Mapped[bool] = mapped_column(default=False)
    status: Mapped[str] = mapped_column(server_default="active")
    deployed_at: Mapped[datetime] = mapped_column(server_default=func.now())


class ThreadWorkspace(Base):
    """One immutable repository selection for an agent conversation."""

    __tablename__ = "thread_workspaces"

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    agent_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey(f"{SCHEMA}.agents.id", ondelete="CASCADE"), index=True
    )
    selected_by_deployment_id: Mapped[uuid.UUID | None] = mapped_column(
        ForeignKey(f"{SCHEMA}.deployments.id", ondelete="SET NULL"), default=None
    )
    conversation_id: Mapped[str]
    repo_full_name: Mapped[str]
    revision: Mapped[str | None] = mapped_column(default=None)
    selected_by: Mapped[str]
    created_at: Mapped[datetime] = mapped_column(server_default=func.now())

    __table_args__ = (
        UniqueConstraint(
            "agent_id", "conversation_id", name="thread_workspaces_agent_conversation_key"
        ),
    )


# ADR 0297: an approved flagged row stores the acknowledgment of exactly the
# snapshotted revision. Migration 0202 carries a frozen copy.
APPROVAL_SOURCE_ACK_CHECK = (
    "(source_provenance IS NULL OR status <> 'approved' "
    "OR (source_provenance -> 'ai_transcribed') = 'false'::jsonb "
    "OR (jsonb_typeof(proof_source_ack -> 'source_revision') = 'string' "
    "AND length(proof_source_ack ->> 'source_revision') > 0 "
    "AND (proof_source_ack ->> 'source_revision') = (source_provenance ->> 'source_revision'))"
    ") IS TRUE"
)
APPROVAL_SELECTION_MODE_CHECK = "selection_mode IN ('ordinary', 'dynamic')"
_SELECTION_SNAPSHOT_COLUMNS = (
    "selection_requester",
    "selection_connector",
    "selection_tool",
    "selection_key_id",
    "selection_nonce",
    "selection_arguments_sha256",
    "selected_approvers",
)
APPROVAL_SELECTION_SNAPSHOT_CHECK = (
    "(selection_mode = 'dynamic' AND "
    + " AND ".join(f"{column} IS NOT NULL" for column in _SELECTION_SNAPSHOT_COLUMNS)
    + ") OR (selection_mode = 'ordinary' AND "
    + " AND ".join(f"{column} IS NULL" for column in _SELECTION_SNAPSHOT_COLUMNS)
    + ")"
)


class Approval(Base):
    """A durable approval request (#244, ADR-0010).

    Created by the worker when a run ends ``awaiting-approval``; the session is
    suspended while this row is pending, so the record must carry everything a
    later resume needs (the conversation key and the reply handle) -- the pause
    survives full component restarts because nothing lives in memory.

    Resolve-once claim semantics: resolution is a conditional UPDATE guarded on
    ``status = 'pending'`` (compare-and-set), so exactly one resolver wins and
    losers are told who resolved it. ``dedupe_key`` (the triggering event id)
    makes record creation idempotent under the worker's at-least-once redelivery.
    """

    __tablename__ = "approvals"
    answer_policy_version: Mapped[int] = mapped_column(SmallInteger, server_default="1")
    note_admitted: Mapped[bool] = mapped_column(server_default=text("false"))
    __table_args__ = (
        Index(
            "ix_approvals_next_remind_at",
            "next_remind_at",
            "id",
            postgresql_where=text("next_remind_at IS NOT NULL"),
        ),
        # @spec HTTP-APPROVAL-CONTINUITY-5. Private, bounded provenance.
        CheckConstraint(
            "identity_context IS NULL OR octet_length(identity_context) <= 16384",
            name="approvals_identity_context_length_ck",
        ),
        CheckConstraint(
            "remind_every_s IS NULL OR remind_every_s > 0",
            name="approvals_remind_every_s_positive_ck",
        ),
        CheckConstraint(
            "(policy_identity IS NULL AND policy_version IS NULL) OR "
            "(policy_identity = 'publication:auto' AND policy_version >= 1)",
            name="approvals_policy_identity_ck",
        ),
        # ADR 0271 decision 4 (plan D10): the two selection modes stay explicit
        # in storage. Migration 0153 carries a frozen copy of both checks.
        CheckConstraint(
            APPROVAL_SELECTION_MODE_CHECK, name="approvals_selection_mode_ck",
        ),
        CheckConstraint(
            APPROVAL_SELECTION_SNAPSHOT_CHECK, name="approvals_selection_snapshot_ck",
        ),
        CheckConstraint(
            "proof_request IS NULL OR status <> 'approved' OR proof_approver IS NOT NULL",
            name="approvals_connector_decision_required_ck",
        ),
        CheckConstraint(APPROVAL_SOURCE_ACK_CHECK, name="approvals_source_ack_required_ck"),
        # ADR 0297: a provenance snapshot spends its ticket nonce once per agent.
        Index(
            "approvals_source_nonce_key",
            "agent_id",
            text("(source_provenance ->> 'nonce')"),
            unique=True,
            postgresql_where=text("source_provenance IS NOT NULL"),
        ),
        # A ticket nonce is single use per agent, only among rows that carry one.
        Index(
            "approvals_selection_nonce_key",
            "agent_id",
            "selection_nonce",
            unique=True,
            postgresql_where=text("selection_nonce IS NOT NULL"),
        ),
    )

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    # Nullable: a run without a deployment binding (the generic/dev path) can
    # still gate on a human decision.
    agent_id: Mapped[uuid.UUID | None] = mapped_column(
        ForeignKey(f"{SCHEMA}.agents.id", ondelete="CASCADE"),
        index=True,
        default=None,
    )
    # Adapter-native, bare conversation identity. The resume path combines it
    # with the stored reply kind/channel when it needs the worker's scoped
    # thread key; adapter egress continues to receive this unmodified value.
    conversation_id: Mapped[str] = mapped_column(index=True)
    # Who authored the turn that raised the request. ADR-0106 permits that same
    # authenticated principal to resolve only when the selected set admits it.
    author: Mapped[str]
    # The human-readable statement of what needs approval, from the run's
    # approval request (the ACI final's approval_summary).
    summary: Mapped[str]

    @property
    def source_revision(self) -> str | None:
        """The flagged revision an approval must acknowledge (ADR 0297), for display."""
        provenance = self.source_provenance
        if not isinstance(provenance, dict) or provenance.get("ai_transcribed") is not True:
            return None
        revision = provenance.get("source_revision")
        return revision if isinstance(revision, str) else None

    @property
    def display_summary(self) -> str:
        """Computed presentation; grants still bind to the stored exact fields.

        A dynamic row describes its stored grant, never its summary text
        (ADR 0271 decision 8); the describer leaves out opaque metadata.
        """
        if self.selection_mode == "dynamic":
            return describe_approval(self.granted_tool, self.granted_arguments)
        return approval_display(self.summary, self.granted_tool, self.granted_arguments)

    # The reply handle of the requesting turn, replayed onto the resume turn so
    # the resumed run streams into the same placeholder message.
    #
    # `reply_kind` is the durable twin of `ReplyHandle.kind` (ADR-0096 phase 2):
    # NOT NULL with no default, because a resume rebuilt from a fabricated kind
    # is the silent misroute at its least observable point. Its safety on
    # pre-existing rows comes from migration 0022's provenance preflight and the
    # quiescent cutover, not from a claim that every old approval was Slack.
    # `reply_adapter` is the durable twin of `ReplyHandle.adapter`, nullable
    # because `slack` legitimately has none.
    reply_kind: Mapped[str]
    reply_channel: Mapped[str]
    reply_placeholder: Mapped[str | None] = mapped_column(nullable=True)
    reply_endpoint: Mapped[str | None] = mapped_column(default=None)
    reply_adapter: Mapped[str | None] = mapped_column(default=None)
    reply_identity: Mapped[str | None] = mapped_column(default=None)
    # The approval route the request named (#247), and the channel the card
    # was actually routed to after binding resolution. The authorizer proves
    # channel membership against card_channel (falling back to reply_channel
    # when NULL, the pre-route behavior).
    route: Mapped[str | None] = mapped_column(default=None)
    card_channel: Mapped[str | None] = mapped_column(default=None)
    # Idempotency: the triggering event id. A reclaimed/redelivered turn that
    # re-requests the same approval adopts the existing row instead of forking.
    dedupe_key: Mapped[str] = mapped_column(unique=True)
    # Private W3C carrier for the worker turn that created this record. It is
    # deliberately absent from every request/response DTO: the authenticated
    # ingress route derives it from the HTTP header, and terminal/recovery paths
    # use it only to reconnect telemetry after the human pause.
    traceparent: Mapped[str | None] = mapped_column(String(55), default=None)
    # @spec HTTP-APPROVAL-CONTINUITY-5. Never part of a public approval DTO.
    identity_context: Mapped[str | None] = mapped_column(Text, nullable=True, default=None)
    status: Mapped[str] = mapped_column(server_default=ApprovalStatus.pending, index=True)
    # Optional SLA: past this instant the record can no longer be approved or
    # rejected; a resolve attempt flips it to expired instead.
    expires_at: Mapped[datetime | None] = mapped_column(default=None)
    remind_every_s: Mapped[int | None] = mapped_column(default=None)
    next_remind_at: Mapped[datetime | None] = mapped_column(default=None)
    resolved_by: Mapped[str | None] = mapped_column(default=None)
    resolution_note: Mapped[str | None] = mapped_column(default=None)
    created_at: Mapped[datetime] = mapped_column(server_default=func.now())
    resolved_at: Mapped[datetime | None] = mapped_column(default=None)
    # Set once the resume turn is enqueued onto the runs stream (#411); NULL on a
    # resolved record means the wake is still owed (the reconciler's work-list).
    resumed_at: Mapped[datetime | None] = mapped_column(default=None)
    # Durable gate provenance (#544, Decision C), written by the runner -- the
    # only component that knows which tool ``can_use_tool`` denied. ``gate_kind``
    # is ``'permission'`` when the tool-permission gate denied a real tool call,
    # ``'policy'`` when the model asked for a business-decision approval; it is
    # the column the worker branches on instead of sniffing the summary prefix.
    # ``granted_tool`` is the tool name a resume-turn grant is bound to. It is set
    # for ``gate_kind='permission'`` and, since #558, for a ``gate_kind='policy'``
    # gate the operator opted into grantability (grantableViaPolicy) -- the runner
    # stamps the manifest tool onto it for those gates and leaves it NULL for
    # every other policy gate. Both NULL from an older runner that predates them,
    # which is the rolling-deploy window the worker's prefix fallback covers.
    gate_kind: Mapped[str | None] = mapped_column(default=None)
    granted_tool: Mapped[str | None] = mapped_column(default=None)
    # Canonical arguments of the denied permission gated call. NULL on old
    # approvals and policy gates; an empty object is a real argument value.
    # Kept private to the worker's resume lookup bound to the agent.
    granted_arguments: Mapped[dict[str, Any] | None] = mapped_column(
        JSONB(none_as_null=True), default=None
    )
    # Server-owned purpose. ``publication`` and ``remediation`` (an argument-bound
    # remediation call, AUTOMATED-REMEDIATION-15, or the undo offered for an
    # unverified one, AUTOMATED-REMEDIATION-19) suppress the ordinary model
    # wake; requester equality follows the same approver-set rule for every purpose.
    purpose: Mapped[str] = mapped_column(server_default="session", default="session")
    # Set only when the platform resolved this row under ADR 0147. Human
    # resolutions leave both NULL so they stay distinguishable in the audit.
    policy_identity: Mapped[str | None] = mapped_column(default=None)
    policy_version: Mapped[int | None] = mapped_column(default=None)
    # ADR 0271 decision 4: ``dynamic`` rows were created from a verified approver
    # ticket and carry the immutable selection below; ``ordinary`` rows carry
    # none of it. Private: no public approval DTO exposes these columns, and the
    # record digest covers them only on dynamic rows, so ordinary seals are
    # unchanged (``identity.http_approval.approval_record_digest``).
    selection_mode: Mapped[str] = mapped_column(
        Text, default="ordinary", server_default="ordinary"
    )
    selection_requester: Mapped[dict[str, Any] | None] = mapped_column(
        JSONB(none_as_null=True), default=None
    )
    selection_connector: Mapped[str | None] = mapped_column(Text, default=None)
    selection_tool: Mapped[str | None] = mapped_column(Text, default=None)
    selection_key_id: Mapped[str | None] = mapped_column(Text, default=None)
    selection_nonce: Mapped[str | None] = mapped_column(Text, default=None)
    selection_arguments_sha256: Mapped[str | None] = mapped_column(Text, default=None)
    selected_approvers: Mapped[list[dict[str, Any]] | None] = mapped_column(
        JSONB(none_as_null=True), default=None
    )

    # Private connector proof facts. Unsealed historical and non-proof rows keep SQL NULL.
    proof_request: Mapped[dict[str, Any] | None] = mapped_column(JSONB(none_as_null=True))
    proof_approver: Mapped[dict[str, Any] | None] = mapped_column(JSONB(none_as_null=True))
    proof_source_ack: Mapped[dict[str, Any] | None] = mapped_column(JSONB(none_as_null=True))
    proof_destination_audience: Mapped[str | None] = mapped_column(Text)
    # ADR 0297 source provenance, snapshotted from a verified ``cat2`` preparation
    # ticket at creation (``approver_tickets.provenance_for``). Private like the
    # selection columns; NULL on every row created without a ``cat2`` ticket.
    source_provenance: Mapped[dict[str, Any] | None] = mapped_column(
        JSONB(none_as_null=True), default=None
    )

    publication: Mapped[Publication | None] = relationship(back_populates="approval", uselist=False)


# The lineage's code host identity: all unset, or complete. Migration 0103
# carries a frozen copy. IS TRUE because a NULL CHECK expression passes.
LINEAGE_CODE_HOST_IDENTITY_CHECK = (
    "((code_host_kind IS NULL AND code_host_host IS NULL AND repository_project_id IS NULL "
    "AND code_host_installation_id IS NULL AND code_host_pr_id IS NULL AND base_ref IS NULL) "
    "OR (length(btrim(code_host_kind)) > 0 AND length(btrim(code_host_host)) > 0 "
    "AND length(btrim(repository_project_id)) > 0 "
    "AND (code_host_installation_id IS NULL OR code_host_installation_id > 0) "
    "AND (code_host_kind <> 'github' OR (repository_project_id ~ '^[1-9][0-9]*$' "
    "AND code_host_installation_id IS NOT NULL)) "
    "AND length(code_host_pr_id) > 0 AND pr_number IS NOT NULL "
    "AND length(base_ref) > 0)) IS TRUE"
)


class ThreadPublicationLineage(Base):
    """One durable pull-request identity owned by an agent conversation."""

    __tablename__ = "thread_publication_lineages"
    __table_args__ = (
        CheckConstraint(
            "status IN ('open', 'merged', 'closed')",
            name="thread_publication_lineages_status_ck",
        ),
        CheckConstraint(
            "version >= 1",
            name="thread_publication_lineages_version_ck",
        ),
        CheckConstraint(
            "latest_revision >= 1",
            name="thread_publication_lineages_latest_revision_ck",
        ),
        CheckConstraint(
            "(pr_number IS NULL) = (pr_url IS NULL)",
            name="thread_publication_lineages_pr_identity_ck",
        ),
        Index(
            "uq_active_thread_publication_lineage",
            "agent_id",
            "conversation_id",
            "repo_full_name",
            unique=True,
            postgresql_where=text("status = 'open'"),
        ),
        CheckConstraint(
            LINEAGE_CODE_HOST_IDENTITY_CHECK,
            name="thread_publication_lineages_code_host_identity_ck",
        ),
        Index(
            "uq_publication_code_host_pr_owner",
            "code_host_kind",
            "code_host_host",
            "repository_project_id",
            "pr_number",
            unique=True,
        ),
        Index(
            "uq_active_publication_code_host_conversation",
            "agent_id",
            "conversation_id",
            "code_host_kind",
            "code_host_host",
            "repository_project_id",
            unique=True,
            postgresql_where=text("status = 'open'"),
        ),
    )

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    agent_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey(f"{SCHEMA}.agents.id", ondelete="CASCADE"), index=True
    )
    deployment_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey(f"{SCHEMA}.deployments.id", ondelete="CASCADE"), index=True
    )
    conversation_id: Mapped[str] = mapped_column(index=True)
    repo_full_name: Mapped[str]
    base_sha: Mapped[str]
    branch: Mapped[str] = mapped_column(unique=True)
    pr_number: Mapped[int | None] = mapped_column(default=None)
    pr_url: Mapped[str | None] = mapped_column(default=None)
    head_sha: Mapped[str | None] = mapped_column(default=None)
    status: Mapped[str] = mapped_column(server_default="open", default="open")
    version: Mapped[int] = mapped_column(server_default="1", default=1)
    latest_revision: Mapped[int] = mapped_column(server_default="1", default=1)
    # Only new trusted publication creation captures routing authority. Historical
    # NULL rows are deliberately never backfilled from a currently reused name.
    binding_id: Mapped[uuid.UUID | None] = mapped_column(
        ForeignKey(f"{SCHEMA}.agent_channels.id", ondelete="SET NULL"),
        default=None,
    )
    binding_generation: Mapped[int | None] = mapped_column(default=None)
    reply_conversation_id: Mapped[str | None] = mapped_column(default=None)
    # The verified code host identity of the pull request (ADR 0197): the
    # repository's (kind, host, immutable project id), the GitHub installation
    # that verified it, and the pull request's own immutable id (a GitHub node
    # id). All NULL on a lineage created before identity was captured.
    code_host_kind: Mapped[str | None] = mapped_column(Text, default=None)
    code_host_host: Mapped[str | None] = mapped_column(Text, default=None)
    repository_project_id: Mapped[str | None] = mapped_column(Text, default=None)
    code_host_installation_id: Mapped[int | None] = mapped_column(BigInteger, default=None)
    code_host_pr_id: Mapped[str | None] = mapped_column(default=None)
    base_ref: Mapped[str | None] = mapped_column(default=None)
    # SHA-256 of the title and body the code host last confirmed for this
    # lineage's pull request (#6529). NULL on rows created before this existed.
    published_title_sha256: Mapped[str | None] = mapped_column(default=None)
    published_body_sha256: Mapped[str | None] = mapped_column(default=None)
    # Revisions started by GitHub review feedback that does not mention the
    # factory, and when the first one past the cap was refused (#5794).
    plain_feedback_revisions: Mapped[int] = mapped_column(server_default="0", default=0)
    plain_feedback_capped_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), default=None
    )
    created_at: Mapped[datetime] = mapped_column(server_default=func.now())
    updated_at: Mapped[datetime] = mapped_column(server_default=func.now(), onupdate=func.now())

    publications: Mapped[list[Publication]] = relationship(back_populates="lineage")

    @property
    def repository(self) -> RepositoryRef | None:
        """The verified repository, or None before identity was captured."""

        if (
            self.code_host_kind is None
            or self.code_host_host is None
            or self.repository_project_id is None
        ):
            return None
        return RepositoryRef(
            self.code_host_kind,
            self.code_host_host,
            self.repository_project_id,
            self.repo_full_name,
        )


# The execution owner tuple shared by work_items and execution_requests (#5376,
# ADR 0268). Migration 0159 carries a frozen copy. A service row names no owner
# or generation; a personal row names its tenant, owner and a positive
# generation. ``IS TRUE`` keeps an UNKNOWN from passing.
MODEL_AUTH_MODE_CHECK = "model_auth_mode IN ('service', 'personal')"
OWNER_TUPLE_CHECK = (
    "((model_auth_mode = 'service' AND owner_principal_id IS NULL "
    "AND enrollment_generation IS NULL) "
    "OR (model_auth_mode = 'personal' AND tenant_id IS NOT NULL "
    "AND owner_principal_id IS NOT NULL AND enrollment_generation IS NOT NULL "
    "AND enrollment_generation >= 1)) IS TRUE"
)


class WorkItem(Base):
    """Durable execution identity for one tracker issue (ADR 0162, ADR 0197).

    Keyed by (tracker kind, tracker host, scope id, issue id). The repository
    is chosen at admission and frozen here as (code host kind, host, project
    id) with its path for display. ``code_host_installation_id`` is the GitHub
    installation that admitted the work, an authority fence other forges leave
    NULL.
    """

    __tablename__ = "work_items"
    __table_args__ = (
        CheckConstraint(
            "((coding_instructions_state = 'absent' "
            "AND coding_instructions_absence_reason IN "
            "('no_profile', 'no_verified_requester', 'tenant_disabled', "
            "'application_unavailable', 'historical') "
            "AND coding_instructions_revision IS NULL AND coding_instructions_sha256 IS NULL "
            "AND coding_instructions_format_version IS NULL) "
            "OR (coding_instructions_state = 'selected' AND requester_principal_id IS NOT NULL "
            "AND coding_instructions_absence_reason IS NULL AND coding_instructions_revision >= 1 "
            "AND coding_instructions_sha256 ~ '^[0-9a-f]{64}$' "
            "AND coding_instructions_format_version = 1)) IS TRUE",
            name="work_items_coding_selection_ck",
        ),
        CheckConstraint(
            "((memory_rules_state = 'absent' AND memory_rules_count = 0 "
            "AND memory_rules_sha256 IS NULL AND memory_rules_format_version IS NULL) "
            "OR (memory_rules_state = 'selected' AND memory_rules_count BETWEEN 1 AND 16 "
            "AND memory_rules_sha256 ~ '^[0-9a-f]{64}$' "
            "AND memory_rules_format_version = 1)) IS TRUE",
            name="work_items_memory_rules_ck",
        ),
        CheckConstraint(
            "length(btrim(tracker_kind)) > 0 AND length(btrim(tracker_host)) > 0 "
            "AND length(btrim(tracker_scope_id)) > 0 AND length(btrim(tracker_issue_id)) > 0 "
            "AND (tracker_display_key IS NULL OR length(btrim(tracker_display_key)) > 0) "
            "AND length(btrim(code_host_kind)) > 0 AND length(btrim(code_host_host)) > 0 "
            "AND length(btrim(repository_project_id)) > 0 "
            "AND length(btrim(repository_path)) > 0",
            name="work_items_identity_text_ck",
        ),
        # GitHub ids are positive decimals, which the identity derivations
        # require, and GitHub work carries the installation that admitted it.
        CheckConstraint(
            "(tracker_kind <> 'github' OR (tracker_scope_id ~ '^[1-9][0-9]*$' "
            "AND tracker_issue_id ~ '^[1-9][0-9]*$')) "
            "AND (code_host_kind <> 'github' OR (repository_project_id ~ '^[1-9][0-9]*$' "
            "AND code_host_installation_id IS NOT NULL))",
            name="work_items_github_identity_ck",
        ),
        CheckConstraint(
            "code_host_installation_id IS NULL OR code_host_installation_id > 0",
            name="work_items_code_host_installation_id_ck",
        ),
        CheckConstraint("version >= 1", name="work_items_version_ck"),
        CheckConstraint("next_sequence >= 1", name="work_items_next_sequence_ck"),
        # Migration 0172 (#5424): the lifetime automatic retry slots spent. A
        # trigger refuses any update that lowers it.
        CheckConstraint(
            "automatic_retries_used >= 0", name="work_items_automatic_retries_used_ck"
        ),
        UniqueConstraint(
            "tracker_kind",
            "tracker_host",
            "tracker_scope_id",
            "tracker_issue_id",
            name="work_items_tracker_issue_key",
        ),
        UniqueConstraint(
            "publication_lineage_id",
            name="work_items_publication_lineage_key",
        ),
        CheckConstraint(
            "(readmit_request_id IS NULL AND readmit_requester IS NULL "
            "AND readmit_objective IS NULL) OR "
            "(readmit_request_id IS NOT NULL AND readmit_requester IS NOT NULL "
            "AND readmit_objective IS NOT NULL)",
            name="work_items_readmit_ck",
        ),
        CheckConstraint(
            "(base_branch IS NULL AND base_source IS NULL AND base_commit IS NULL) OR "
            "(base_branch IS NOT NULL AND base_source IS NOT NULL "
            "AND base_commit IS NOT NULL)",
            name="work_items_base_ck",
        ),
        CheckConstraint(
            "base_source IS NULL OR base_source IN ('label', 'default')",
            name="work_items_base_source_ck",
        ),
        # The execution owner tuple (#5376, migration 0159).
        CheckConstraint(MODEL_AUTH_MODE_CHECK, name="work_items_model_auth_mode_ck"),
        CheckConstraint(OWNER_TUPLE_CHECK, name="work_items_owner_tuple_ck"),
        ForeignKeyConstraint(
            ["tenant_id", "agent_id"],
            [f"{SCHEMA}.agents.tenant_id", f"{SCHEMA}.agents.id"],
            name="work_items_tenant_agent_fkey",
            ondelete="CASCADE",
        ),
        ForeignKeyConstraint(
            ["tenant_id", "owner_principal_id"],
            [f"{SCHEMA}.principals.tenant_id", f"{SCHEMA}.principals.id"],
            name="work_items_tenant_owner_fkey",
        ),
        # Targets of the request snapshot's composite foreign keys.
        UniqueConstraint("id", "model_auth_mode", name="work_items_id_model_auth_mode_key"),
        UniqueConstraint("id", "tenant_id", name="work_items_id_tenant_id_key"),
        UniqueConstraint(
            "id", "tenant_id", "owner_principal_id", name="work_items_id_tenant_owner_key"
        ),
        CheckConstraint(
            "work_type_source IS NULL OR work_type_source IN ('admitted', 'derived_backfill')",
            name="work_items_work_type_source_ck",
        ),
        CheckConstraint(
            "autonomy_level_at_intake IS NULL OR autonomy_level_at_intake BETWEEN 0 AND 4",
            name="work_items_autonomy_level_at_intake_ck",
        ),
        CheckConstraint(
            "((work_type_id IS NULL AND work_type_source IS NULL) "
            "OR (work_type_id IS NOT NULL AND work_type_source IS NOT NULL "
            "AND team_id IS NOT NULL)) IS TRUE",
            name="work_items_work_type_pair_ck",
        ),
        ForeignKeyConstraint(
            ["team_id"],
            [f"{SCHEMA}.coworker_teams.id"],
            name="work_items_team_id_fkey",
            ondelete="RESTRICT",
        ),
        ForeignKeyConstraint(
            ["tenant_id", "team_id"],
            [f"{SCHEMA}.coworker_teams.tenant_id", f"{SCHEMA}.coworker_teams.id"],
            name="work_items_tenant_team_fkey",
            ondelete="RESTRICT",
            match="SIMPLE",
        ),
        ForeignKeyConstraint(
            ["team_id", "work_type_id"],
            [f"{SCHEMA}.coworker_work_types.team_id", f"{SCHEMA}.coworker_work_types.id"],
            name="work_items_team_work_type_fkey",
            ondelete="RESTRICT",
            match="SIMPLE",
        ),
        Index("ix_work_items_team_work_type", "team_id", "work_type_id"),
    )

    id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), primary_key=True, default=uuid.uuid4
    )
    # The owner tuple, fixed when the WorkItem is created from validated
    # admission facts (#5376, ADR 0268). Only the versioned revalidation moves
    # ``enrollment_generation``; the owner never changes. ``tenant_id`` is the
    # agent's tenant; it stays nullable until a contract revision.
    tenant_id: Mapped[uuid.UUID | None] = mapped_column(UUID(as_uuid=True), default=None)
    model_auth_mode: Mapped[str] = mapped_column(Text, default="service", server_default="service")
    owner_principal_id: Mapped[uuid.UUID | None] = mapped_column(UUID(as_uuid=True), default=None)
    enrollment_generation: Mapped[int | None] = mapped_column(BigInteger, default=None)
    tracker_kind: Mapped[str] = mapped_column(Text)
    tracker_host: Mapped[str] = mapped_column(Text)
    tracker_scope_id: Mapped[str] = mapped_column(Text)
    tracker_issue_id: Mapped[str] = mapped_column(Text)
    tracker_display_key: Mapped[str | None] = mapped_column(Text, default=None)
    code_host_kind: Mapped[str] = mapped_column(Text)
    code_host_host: Mapped[str] = mapped_column(Text)
    repository_project_id: Mapped[str] = mapped_column(Text)
    repository_path: Mapped[str]
    code_host_installation_id: Mapped[int | None] = mapped_column(BigInteger, default=None)
    agent_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey(f"{SCHEMA}.agents.id", ondelete="CASCADE")
    )
    requester_principal_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True), default=None
    )
    coding_instructions_state: Mapped[str] = mapped_column(
        Text, default="absent", server_default="absent"
    )
    coding_instructions_absence_reason: Mapped[str | None] = mapped_column(
        Text, default="historical", server_default="historical"
    )
    coding_instructions_revision: Mapped[int | None] = mapped_column(BigInteger, default=None)
    coding_instructions_sha256: Mapped[str | None] = mapped_column(String(64), default=None)
    coding_instructions_format_version: Mapped[int | None] = mapped_column(Integer, default=None)
    # The learned rules pinned at admission (#5795). ``absent`` carries no
    # digest; ``selected`` names one to 16 rules and the digest of their text.
    memory_rules_state: Mapped[str] = mapped_column(Text, default="absent", server_default="absent")
    memory_rules_count: Mapped[int] = mapped_column(Integer, default=0, server_default="0")
    memory_rules_sha256: Mapped[str | None] = mapped_column(CHAR(64), default=None)
    memory_rules_format_version: Mapped[int | None] = mapped_column(Integer, default=None)
    conversation_id: Mapped[str]
    publication_lineage_id: Mapped[uuid.UUID | None] = mapped_column(
        ForeignKey(
            f"{SCHEMA}.thread_publication_lineages.id",
            ondelete="RESTRICT",
        ),
        default=None,
    )
    cancelled_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), default=None
    )
    # The trigger label that admitted (or last readmitted) this WorkItem (#4361
    # decision 10, migration 0105). Removing exactly this label cancels it; a
    # replay leaves it alone. NULL on a row admitted before 0105 or by a
    # non-label admission.
    trigger_label: Mapped[str | None] = mapped_column(
        String(MAX_TRIGGER_LABEL_LENGTH), default=None
    )
    # A relabel that arrived while a request was still running. The
    # reconciler admits it once that request reaches a terminus.
    readmit_request_id: Mapped[uuid.UUID | None] = mapped_column(UUID(as_uuid=True), default=None)
    readmit_requester: Mapped[str | None] = mapped_column(Text, default=None)
    readmit_objective: Mapped[str | None] = mapped_column(Text, default=None)
    # Intent for a deferred label event. The successor resolves its remote
    # base at acquisition while its predecessor keeps its own pin.
    readmit_base_branch: Mapped[str | None] = mapped_column(Text, default=None)
    readmit_base_source: Mapped[str | None] = mapped_column(Text, default=None)
    readmit_base_commit: Mapped[str | None] = mapped_column(Text, default=None)
    # The exact base selected by the request recorded in base_resolved_request_id.
    # The ignored-label column remains solely as historical expand data.
    base_branch: Mapped[str | None] = mapped_column(Text, default=None)
    base_source: Mapped[str | None] = mapped_column(Text, default=None)
    base_commit: Mapped[str | None] = mapped_column(Text, default=None)
    base_label_ignored: Mapped[str | None] = mapped_column(Text, default=None)
    base_resolved_request_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True), default=None
    )
    readmit_base_settle_until: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), default=None
    )
    base_selection_fingerprint: Mapped[str | None] = mapped_column(Text, default=None)
    base_requested_branch: Mapped[str | None] = mapped_column(Text, default=None)
    base_requested_source: Mapped[str | None] = mapped_column(Text, default=None)
    workspace_recovery_outcome: Mapped[str | None] = mapped_column(String(128), default=None)
    workspace_recovery_outcome_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), default=None
    )
    team_id: Mapped[uuid.UUID | None] = mapped_column(UUID(as_uuid=True), default=None)
    work_type_id: Mapped[uuid.UUID | None] = mapped_column(UUID(as_uuid=True), default=None)
    work_type_source: Mapped[str | None] = mapped_column(Text, default=None)
    autonomy_level_at_intake: Mapped[int | None] = mapped_column(SmallInteger, default=None)
    version: Mapped[int] = mapped_column(default=1, server_default="1")
    next_sequence: Mapped[int] = mapped_column(default=1, server_default="1")
    automatic_retries_used: Mapped[int] = mapped_column(default=0, server_default="0")
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), onupdate=func.now()
    )

    publication_lineage: Mapped[ThreadPublicationLineage | None] = relationship()
    # Named explicitly: the snapshot's composite keys also reference work_items.
    execution_requests: Mapped[list[ExecutionRequest]] = relationship(
        back_populates="work_item",
        cascade="all, delete-orphan",
        passive_deletes=True,
        foreign_keys="ExecutionRequest.work_item_id",
    )

    @property
    def tracker_issue(self) -> TrackerIssueRef:
        return TrackerIssueRef(
            self.tracker_kind,
            self.tracker_host,
            self.tracker_scope_id,
            self.tracker_issue_id,
            self.tracker_display_key,
        )

    @property
    def repository(self) -> RepositoryRef:
        """The repository frozen at admission."""

        return RepositoryRef(
            self.code_host_kind,
            self.code_host_host,
            self.repository_project_id,
            self.repository_path,
        )


# #4930: a stored start failure detail is nonblank (a POSIX class, so a value of
# only tabs or newlines is refused too, which btrim alone would let through)
# and within the API's clip bound.
LAST_START_FAILURE_DETAIL_CHECK = (
    "last_start_failure_detail IS NULL OR "
    "(last_start_failure_detail ~ '[^[:space:]]' "
    "AND length(last_start_failure_detail) <= 2000)"
)

# The typed reply target's shape. Migration 0078 carries a frozen copy.
REPLY_TARGET_CHECK = (
    "((reply_target_kind = 'issue' AND reply_target_pr_number IS NULL "
    "AND reply_target_comment_id IS NULL AND reply_target_url IS NULL) "
    "OR (reply_target_kind = 'pull_request' "
    "AND length(btrim(reply_target_pr_number)) > 0 "
    "AND reply_target_comment_id IS NULL "
    "AND (reply_target_url IS NULL OR length(btrim(reply_target_url)) > 0)) "
    "OR (reply_target_kind = 'review_thread' "
    "AND length(btrim(reply_target_pr_number)) > 0 "
    "AND length(btrim(reply_target_comment_id)) > 0 "
    "AND (reply_target_url IS NULL OR length(btrim(reply_target_url)) > 0))) IS TRUE"
)


class WorkItemCodingSnapshot(Base):
    """Private text pinned at admission and deleted with its WorkItem."""

    __tablename__ = "work_item_coding_snapshots"
    __table_args__ = (
        CheckConstraint(
            "octet_length(text) BETWEEN 1 AND 16384 AND position(chr(13) in text) = 0",
            name="work_item_coding_snapshots_text_ck",
        ),
        {"schema": SCHEMA},
    )

    work_item_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey(f"{SCHEMA}.work_items.id", ondelete="CASCADE"), primary_key=True
    )
    text: Mapped[str] = mapped_column(Text)


class WorkItemMemoryRuleSnapshot(Base):
    """The accepted learned rules pinned at admission, deleted with the WorkItem (#5795)."""

    __tablename__ = "work_item_memory_rule_snapshots"
    __table_args__ = (
        CheckConstraint(
            "cardinality(rule_numbers) BETWEEN 1 AND 16",
            name="work_item_memory_rule_snapshots_numbers_ck",
        ),
        CheckConstraint(
            "octet_length(text) <= 4096", name="work_item_memory_rule_snapshots_text_ck"
        ),
        CheckConstraint(
            "sha256 = encode(sha256(convert_to(text, 'UTF8')), 'hex')",
            name="work_item_memory_rule_snapshots_sha256_ck",
        ),
        {"schema": SCHEMA},
    )

    work_item_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey(f"{SCHEMA}.work_items.id", ondelete="CASCADE"), primary_key=True
    )
    rule_numbers: Mapped[list[int]] = mapped_column(ARRAY(BigInteger))
    text: Mapped[str] = mapped_column(Text)
    sha256: Mapped[str] = mapped_column(CHAR(64))


MEMORY_RULE_STATES = (
    "candidate",
    "proposed",
    "accepted",
    "rejected",
    "removed",
    "superseded",
    "discarded",
)
_MEMORY_RULE_STATE_LIST = ", ".join(f"'{state}'" for state in MEMORY_RULE_STATES)
_NUMBERLESS_STATES = "('candidate', 'superseded', 'discarded')"


class MemoryRule(Base):
    """One learned rule owned by an agent and scoped to the agent, a binding or a repository.

    ``number`` is allocated when the rule becomes ``proposed``, so a hidden
    candidate never burns a visible number. Every accept, reject and remove
    names a person. The lifecycle lives in ``curie_internal.memory_rules``.
    """

    __tablename__ = "memory_rules"
    __table_args__ = (
        ForeignKeyConstraint(
            ["tenant_id", "agent_id"],
            [f"{SCHEMA}.agents.tenant_id", f"{SCHEMA}.agents.id"],
            name="memory_rules_tenant_agent_fkey",
            ondelete="CASCADE",
        ),
        ForeignKeyConstraint(
            ["tenant_id", "accepted_by"],
            [f"{SCHEMA}.principals.tenant_id", f"{SCHEMA}.principals.id"],
            name="memory_rules_accepted_by_fkey",
        ),
        ForeignKeyConstraint(
            ["tenant_id", "rejected_by"],
            [f"{SCHEMA}.principals.tenant_id", f"{SCHEMA}.principals.id"],
            name="memory_rules_rejected_by_fkey",
        ),
        ForeignKeyConstraint(
            ["tenant_id", "removed_by"],
            [f"{SCHEMA}.principals.tenant_id", f"{SCHEMA}.principals.id"],
            name="memory_rules_removed_by_fkey",
        ),
        UniqueConstraint("id", "tenant_id", "agent_id", name="memory_rules_id_owner_key"),
        UniqueConstraint("source_request_id", name="memory_rules_source_request_key"),
        UniqueConstraint("agent_id", "source_turn", name="memory_rules_source_turn_key"),
        CheckConstraint(
            "scope_kind IN ('agent', 'binding', 'repository') AND "
            "((scope_kind = 'agent' AND scope_key = '') "
            "OR (scope_kind <> 'agent' AND length(scope_key) > 0))",
            name="memory_rules_scope_ck",
        ),
        CheckConstraint(f"state IN ({_MEMORY_RULE_STATE_LIST})", name="memory_rules_state_ck"),
        CheckConstraint(
            f"(number IS NULL) = (state IN {_NUMBERLESS_STATES}) "
            "AND (number IS NULL OR number >= 1)",
            name="memory_rules_number_ck",
        ),
        CheckConstraint(
            "octet_length(text) BETWEEN 1 AND 240 "
            "AND position(chr(13) in text) = 0 AND position(chr(10) in text) = 0",
            name="memory_rules_text_ck",
        ),
        CheckConstraint(
            "sha256 = encode(sha256(convert_to(text, 'UTF8')), 'hex')",
            name="memory_rules_sha256_ck",
        ),
        CheckConstraint("format_version = 1", name="memory_rules_format_version_ck"),
        CheckConstraint(
            "octet_length(reason) BETWEEN 1 AND 240 "
            "AND position(chr(13) in reason) = 0 AND position(chr(10) in reason) = 0",
            name="memory_rules_reason_ck",
        ),
        CheckConstraint(
            "(state <> 'candidate' OR source_request_id IS NOT NULL) "
            "AND (source_request_id IS NULL OR source_turn IS NULL)",
            name="memory_rules_source_ck",
        ),
        CheckConstraint(
            "((accepted_by IS NOT NULL) = (state IN ('accepted', 'removed'))) "
            "AND ((accepted_at IS NOT NULL) = (state IN ('accepted', 'removed'))) "
            "AND ((rejected_by IS NOT NULL) = (state = 'rejected')) "
            "AND ((rejected_at IS NOT NULL) = (state = 'rejected')) "
            "AND ((removed_by IS NOT NULL) = (state = 'removed')) "
            "AND ((removed_at IS NOT NULL) = (state = 'removed'))",
            name="memory_rules_acceptance_ck",
        ),
        CheckConstraint("version >= 1", name="memory_rules_version_ck"),
        Index(
            "memory_rules_scope_number_key",
            "agent_id",
            "scope_kind",
            "scope_key",
            "number",
            unique=True,
            postgresql_where=text("number IS NOT NULL"),
        ),
        Index(
            "memory_rules_source_lineage_key",
            "source_lineage_id",
            unique=True,
            postgresql_where=text(
                "source_lineage_id IS NOT NULL "
                "AND state IN ('proposed', 'accepted', 'rejected', 'removed')"
            ),
        ),
        Index("ix_memory_rules_scope_state", "agent_id", "scope_kind", "scope_key", "state"),
        {"schema": SCHEMA},
    )

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    tenant_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True))
    agent_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True))
    scope_kind: Mapped[str] = mapped_column(Text)
    scope_key: Mapped[str] = mapped_column(Text)
    scope_label: Mapped[str] = mapped_column(Text)
    number: Mapped[int | None] = mapped_column(BigInteger, default=None)
    state: Mapped[str] = mapped_column(Text)
    text: Mapped[str] = mapped_column(Text)
    sha256: Mapped[str] = mapped_column(CHAR(64))
    format_version: Mapped[int] = mapped_column(Integer, default=1)
    reason: Mapped[str] = mapped_column(Text)
    proposed_by: Mapped[str] = mapped_column(Text)
    proposed_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    source_request_id: Mapped[uuid.UUID | None] = mapped_column(
        ForeignKey(
            f"{SCHEMA}.execution_requests.id",
            name="memory_rules_source_request_fkey",
            ondelete="SET NULL",
        ),
        default=None,
    )
    source_turn: Mapped[str | None] = mapped_column(Text, default=None)
    source_lineage_id: Mapped[uuid.UUID | None] = mapped_column(
        ForeignKey(
            f"{SCHEMA}.thread_publication_lineages.id",
            name="memory_rules_source_lineage_fkey",
            ondelete="SET NULL",
        ),
        default=None,
    )
    source_url: Mapped[str | None] = mapped_column(Text, default=None)
    accepted_by: Mapped[uuid.UUID | None] = mapped_column(UUID(as_uuid=True), default=None)
    accepted_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), default=None)
    rejected_by: Mapped[uuid.UUID | None] = mapped_column(UUID(as_uuid=True), default=None)
    rejected_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), default=None)
    removed_by: Mapped[uuid.UUID | None] = mapped_column(UUID(as_uuid=True), default=None)
    removed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), default=None)
    version: Mapped[int] = mapped_column(Integer, default=1, server_default="1")
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())


class MemoryRuleEvent(Base):
    """One append-only audit row per learned rule state change (#5795)."""

    __tablename__ = "memory_rule_events"
    __table_args__ = (
        ForeignKeyConstraint(
            ["rule_id", "tenant_id", "agent_id"],
            [
                f"{SCHEMA}.memory_rules.id",
                f"{SCHEMA}.memory_rules.tenant_id",
                f"{SCHEMA}.memory_rules.agent_id",
            ],
            name="memory_rule_events_rule_fkey",
            ondelete="CASCADE",
        ),
        ForeignKeyConstraint(
            ["tenant_id", "principal_id"],
            [f"{SCHEMA}.principals.tenant_id", f"{SCHEMA}.principals.id"],
            name="memory_rule_events_principal_fkey",
        ),
        CheckConstraint(
            "event IN ('propose', 'promote', 'accept', 'reject', 'remove', 'supersede', 'discard')",
            name="memory_rule_events_event_ck",
        ),
        CheckConstraint(
            f"(from_state IS NULL OR from_state IN ({_MEMORY_RULE_STATE_LIST})) "
            f"AND to_state IN ({_MEMORY_RULE_STATE_LIST}) "
            "AND ((event = 'propose') = (from_state IS NULL))",
            name="memory_rule_events_state_ck",
        ),
        CheckConstraint(
            "actor_kind IN ('agent', 'platform', 'principal') "
            "AND ((actor_kind = 'principal') = (principal_id IS NOT NULL))",
            name="memory_rule_events_actor_ck",
        ),
        Index("ix_memory_rule_events_rule", "rule_id", "id"),
        {"schema": SCHEMA},
    )

    id: Mapped[int] = mapped_column(BigInteger, Identity(), primary_key=True)
    rule_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True))
    tenant_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True))
    agent_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True))
    event: Mapped[str] = mapped_column(Text)
    from_state: Mapped[str | None] = mapped_column(Text, default=None)
    to_state: Mapped[str] = mapped_column(Text)
    actor_kind: Mapped[str] = mapped_column(Text)
    actor: Mapped[str] = mapped_column(Text)
    principal_id: Mapped[uuid.UUID | None] = mapped_column(UUID(as_uuid=True), default=None)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())


class ExecutionRequest(Base):
    """One bounded execution attempt owned by a WorkItem."""

    __tablename__ = "execution_requests"
    __table_args__ = (
        CheckConstraint(
            "(coding_instructions_selection_id IS NULL "
            "OR coding_instructions_selection_id = work_item_id) "
            "AND coding_instructions_evidence IN ('none', 'pending', 'applied', 'failed') "
            "AND (coding_instructions_evidence = 'none' "
            "OR coding_instructions_selection_id IS NOT NULL)",
            name="execution_requests_coding_selection_ck",
        ),
        CheckConstraint(
            "memory_rules_evidence IN ('none', 'pending', 'applied', 'failed')",
            name="execution_requests_memory_rules_evidence_ck",
        ),
        CheckConstraint("sequence > 0", name="execution_requests_sequence_ck"),
        CheckConstraint("version >= 1", name="execution_requests_version_ck"),
        CheckConstraint(
            "status IN ('queued', 'cancelled') OR wait_deadline IS NOT NULL",
            name="execution_requests_wait_deadline_ck",
        ),
        CheckConstraint(
            "status IS NOT NULL AND status IN "
            "('queued', 'waiting', 'running', 'cancellation_requested', 'completed', "
            "'failed', 'expired', 'cancelled')",
            name="execution_requests_status_ck",
        ),
        CheckConstraint(
            "terminal_cause IS NULL OR length(btrim(terminal_cause)) > 0",
            name="execution_requests_terminal_cause_ck",
        ),
        CheckConstraint(
            "termination_observation IS NULL "
            "OR length(btrim(termination_observation)) > 0",
            name="execution_requests_termination_observation_ck",
        ),
        CheckConstraint(
            "(started_at IS NULL AND execution_deadline IS NULL) OR "
            "(started_at IS NOT NULL AND execution_deadline IS NOT NULL AND "
            "execution_deadline > started_at AND "
            "execution_deadline <= started_at + "
            f"interval '{MAX_EXECUTION_DEADLINE_SECONDS} seconds')",
            name="execution_requests_deadline_ck",
        ),
        # Frozen with migration 0172 (#5424): the 0160 shape (#5377: an
        # enrollment fence stops a running request, ``enrollment_fenced``,
        # which like ``owner_lost`` ends failed with an observation, and a
        # started completed or failed request may carry a confirmed teardown
        # observation) with one branch changed: an unstarted expired request
        # may also end ``retry_condition_expired`` when it was blocked. Then
        # migration 0184 (#5785): a started completed request may also end
        # ``questions_asked``, a request that posted questions and opened no
        # pull request. Migration 0197 allows an unstarted maintenance refusal.
        CheckConstraint(
            "((status = 'failed' AND started_at IS NULL AND execution_deadline IS NULL "
            "AND terminal_at IS NOT NULL "
            "AND terminal_cause IN ('start_failed', 'maintenance_refused') "
            "AND termination_observation IS NULL) "
            "OR (status = 'queued' AND wait_deadline IS NULL AND started_at IS NULL "
            "AND execution_deadline IS NULL AND terminal_at IS NULL "
            "AND terminal_cause IS NULL AND termination_observation IS NULL) "
            "OR (status = 'cancelled' AND wait_deadline IS NULL AND started_at IS NULL "
            "AND execution_deadline IS NULL AND terminal_at IS NOT NULL "
            "AND terminal_cause IN ('issue_cancelled', 'issue_deleted', 'lineage_closed') "
            "AND termination_observation IS NULL) "
            "OR (status = 'waiting' AND started_at IS NULL AND execution_deadline IS NULL "
            "AND terminal_at IS NULL AND terminal_cause IS NULL "
            "AND termination_observation IS NULL) "
            "OR (status = 'running' AND started_at IS NOT NULL "
            "AND execution_deadline IS NOT NULL AND terminal_at IS NULL "
            "AND terminal_cause IS NULL AND termination_observation IS NULL) "
            "OR (status = 'cancellation_requested' AND started_at IS NOT NULL "
            "AND execution_deadline IS NOT NULL AND terminal_at IS NULL "
            "AND terminal_cause IS NOT NULL "
            "AND terminal_cause IN ('issue_cancelled', 'issue_deleted', "
            "'execution_deadline', 'owner_lost', 'enrollment_fenced') "
            "AND termination_observation IS NULL) "
            "OR (status = 'completed' AND started_at IS NOT NULL "
            "AND execution_deadline IS NOT NULL AND terminal_at IS NOT NULL "
            "AND terminal_cause IS NOT NULL "
            "AND terminal_cause IN ('completed', 'questions_asked')) "
            "OR (status = 'failed' AND started_at IS NOT NULL "
            "AND execution_deadline IS NOT NULL AND terminal_at IS NOT NULL "
            "AND terminal_cause IS NOT NULL "
            "AND (terminal_cause NOT IN ('owner_lost', 'enrollment_fenced') "
            "OR termination_observation IS NOT NULL)) "
            "OR (status = 'expired' AND terminal_at IS NOT NULL AND "
            "((started_at IS NULL AND execution_deadline IS NULL "
            "AND terminal_cause IS NOT NULL "
            "AND (terminal_cause = 'capacity_wait_expired' "
            "OR (terminal_cause = 'retry_condition_expired' AND blocked_on IS NOT NULL)) "
            "AND termination_observation IS NULL) OR "
            "(started_at IS NOT NULL AND execution_deadline IS NOT NULL "
            "AND terminal_cause IS NOT NULL AND terminal_cause = 'execution_deadline' "
            "AND termination_observation IS NOT NULL))) "
            "OR (status = 'cancelled' AND terminal_at IS NOT NULL "
            "AND terminal_cause IS NOT NULL "
            "AND terminal_cause IN ('issue_cancelled', 'issue_deleted') AND "
            "((started_at IS NULL AND execution_deadline IS NULL "
            "AND termination_observation IS NULL) OR "
            "(started_at IS NOT NULL AND execution_deadline IS NOT NULL "
            "AND termination_observation IS NOT NULL)))) IS TRUE",
            name="execution_requests_state_shape_ck",
        ),
        CheckConstraint(
            "teardown_unconfirmed_at IS NULL OR status = 'cancelled' "
            "OR (status IN ('completed', 'failed', 'expired') AND started_at IS NOT NULL)",
            name="execution_requests_teardown_unconfirmed_ck",
        ),
        CheckConstraint(
            "dispatch_generation >= 1",
            name="execution_requests_dispatch_generation_ck",
        ),
        CheckConstraint(
            "published_generation IS NULL OR "
            "published_generation BETWEEN 1 AND dispatch_generation",
            name="execution_requests_published_generation_ck",
        ),
        CheckConstraint(
            "acquired_generation IS NULL OR "
            "acquired_generation BETWEEN 1 AND dispatch_generation",
            name="execution_requests_acquired_generation_ck",
        ),
        CheckConstraint(
            "capacity_deferrals >= 0",
            name="execution_requests_capacity_deferrals_ck",
        ),
        CheckConstraint(
            "start_deferrals >= 0",
            name="execution_requests_start_deferrals_ck",
        ),
        CheckConstraint(
            "dispatch_epoch >= 0",
            name="execution_requests_dispatch_epoch_ck",
        ),
        CheckConstraint(
            "runtime_epoch >= 0",
            name="execution_requests_runtime_epoch_ck",
        ),
        CheckConstraint(
            "execution_attempts IN (0, 1) AND "
            "(execution_attempts = 1) = (started_at IS NOT NULL)",
            name="execution_requests_execution_attempts_ck",
        ),
        CheckConstraint(
            "(objective IS NULL AND requester IS NULL AND reply_kind IS NULL "
            "AND reply_address IS NULL AND reply_conversation_id IS NULL) OR "
            "(objective IS NOT NULL AND requester IS NOT NULL AND "
            "reply_kind IS NOT NULL AND reply_address IS NOT NULL AND "
            "reply_conversation_id IS NOT NULL AND length(btrim(objective)) > 0 "
            "AND length(objective) <= 65536 AND length(btrim(requester)) > 0 "
            "AND length(btrim(reply_kind)) > 0 AND length(btrim(reply_address)) > 0 "
            "AND length(btrim(reply_conversation_id)) > 0)",
            name="execution_requests_snapshot_ck",
        ),
        CheckConstraint(REPLY_TARGET_CHECK, name="execution_requests_reply_target_ck"),
        CheckConstraint(
            LAST_START_FAILURE_DETAIL_CHECK,
            name="execution_requests_last_start_failure_detail_ck",
        ),
        # The owner snapshot (#5376, migration 0159). MATCH SIMPLE skips a
        # composite key with a NULL member, so three keys bind it to its
        # WorkItem: the mode (never NULL), the tenant, and the owner.
        CheckConstraint(MODEL_AUTH_MODE_CHECK, name="execution_requests_model_auth_mode_ck"),
        CheckConstraint(OWNER_TUPLE_CHECK, name="execution_requests_owner_tuple_ck"),
        ForeignKeyConstraint(
            ["work_item_id", "model_auth_mode"],
            [f"{SCHEMA}.work_items.id", f"{SCHEMA}.work_items.model_auth_mode"],
            name="execution_requests_work_item_mode_fkey",
            ondelete="CASCADE",
        ),
        ForeignKeyConstraint(
            ["work_item_id", "tenant_id"],
            [f"{SCHEMA}.work_items.id", f"{SCHEMA}.work_items.tenant_id"],
            name="execution_requests_work_item_tenant_fkey",
            ondelete="CASCADE",
        ),
        ForeignKeyConstraint(
            ["work_item_id", "tenant_id", "owner_principal_id"],
            [
                f"{SCHEMA}.work_items.id",
                f"{SCHEMA}.work_items.tenant_id",
                f"{SCHEMA}.work_items.owner_principal_id",
            ],
            name="execution_requests_work_item_owner_fkey",
            ondelete="CASCADE",
        ),
        # Migration 0172 (#5424): the automatic retry lineage, the typed block,
        # and the safety fact and provider condition a finish reported.
        CheckConstraint(
            "(retry_of_request_id IS NULL) = (retry_origin_request_id IS NULL) "
            "AND (retry_of_request_id IS NULL OR retry_of_request_id <> id)",
            name="execution_requests_retry_lineage_ck",
        ),
        CheckConstraint(
            "blocked_on IS NULL OR (blocked_on <> '' AND started_at IS NULL)",
            name="execution_requests_blocked_unstarted_ck",
        ),
        CheckConstraint(
            "retry_safety IS NULL "
            "OR (retry_safety IN ('no_effects', 'flagged', 'uncertain') "
            "AND terminal_at IS NOT NULL)",
            name="execution_requests_retry_safety_ck",
        ),
        CheckConstraint(
            "retry_condition_reason IS NOT NULL "
            "OR (retry_condition_retry_at IS NULL AND retry_condition_scope_key IS NULL)",
            name="execution_requests_retry_condition_ck",
        ),
        # Migration 0182: a guarded request's dispatch_not_before holds its
        # waiting deadline, so no older dispatcher's claim matches it.
        CheckConstraint(
            "guarded_dispatch_not_before IS NULL "
            "OR (wait_deadline IS NOT NULL AND dispatch_not_before >= wait_deadline)",
            name="execution_requests_guarded_dispatch_ck",
        ),
        # Migration 0175 (#5429): a publication recovery request names one
        # retained candidate by id and digest; a trigger keeps them immutable.
        CheckConstraint(
            "execution_kind IN ('implementation', 'publication_recovery')",
            name="execution_requests_execution_kind_ck",
        ),
        CheckConstraint(
            "(recovery_candidate_id IS NULL) = (recovery_candidate_sha256 IS NULL)",
            name="execution_requests_recovery_candidate_pair_ck",
        ),
        CheckConstraint(
            "(execution_kind = 'publication_recovery') = (recovery_candidate_id IS NOT NULL)",
            name="execution_requests_recovery_candidate_kind_ck",
        ),
        CheckConstraint(
            "execution_kind <> 'publication_recovery' OR retry_of_request_id IS NOT NULL",
            name="execution_requests_recovery_shape_ck",
        ),
        CheckConstraint(
            "recovery_candidate_sha256 IS NULL OR recovery_candidate_sha256 ~ '^[0-9a-f]{64}$'",
            name="execution_requests_recovery_candidate_sha_ck",
        ),
        # Migration 0174 (#5427): a delivered limits record and a resource gate
        # are JSON objects when present, never a JSON null or scalar.
        CheckConstraint(
            "delivered_limits IS NULL OR jsonb_typeof(delivered_limits) = 'object'",
            name="execution_requests_delivered_limits_ck",
        ),
        CheckConstraint(
            "resource_gate IS NULL OR jsonb_typeof(resource_gate) = 'object'",
            name="execution_requests_resource_gate_ck",
        ),
        UniqueConstraint(
            "work_item_id",
            "sequence",
            name="execution_requests_work_item_sequence_key",
        ),
        Index(
            "uq_execution_requests_retry_of",
            "retry_of_request_id",
            unique=True,
            postgresql_where=text("retry_of_request_id IS NOT NULL"),
        ),
        Index(
            "uq_execution_requests_active_work_item",
            "work_item_id",
            unique=True,
            postgresql_where=text(
                "status IN ('waiting', 'running', 'cancellation_requested')"
            ),
        ),
        Index(
            "ix_execution_requests_dispatch_due",
            "dispatch_not_before",
            postgresql_where=text("status = 'waiting'"),
        ),
        Index(
            "ix_execution_requests_guarded_dispatch_due",
            "guarded_dispatch_not_before",
            postgresql_where=text(
                "status = 'waiting' AND guarded_dispatch_not_before IS NOT NULL"
            ),
        ),
        Index(
            "ix_execution_requests_queued",
            "work_item_id",
            "sequence",
            postgresql_where=text("status = 'queued'"),
        ),
        Index(
            "ix_execution_requests_runtime_liveness",
            "runtime_heartbeat_expires_at",
            postgresql_where=text(
                "status IN ('running','cancellation_requested')"
            ),
        ),
    )

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True)
    work_item_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey(f"{SCHEMA}.work_items.id", ondelete="CASCADE")
    )
    # The WorkItem's owner tuple, copied at insertion from the locked WorkItem
    # (``personal_execution.snapshot_columns``), never from admission facts or
    # the newest author. Only revalidation rebinds a queued or waiting
    # request's generation.
    tenant_id: Mapped[uuid.UUID | None] = mapped_column(UUID(as_uuid=True), default=None)
    model_auth_mode: Mapped[str] = mapped_column(Text, default="service", server_default="service")
    owner_principal_id: Mapped[uuid.UUID | None] = mapped_column(UUID(as_uuid=True), default=None)
    enrollment_generation: Mapped[int | None] = mapped_column(BigInteger, default=None)
    coding_instructions_selection_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True), default=None
    )
    coding_instructions_evidence: Mapped[str] = mapped_column(
        Text, default="none", server_default="none"
    )
    memory_rules_evidence: Mapped[str] = mapped_column(Text, default="none", server_default="none")
    sequence: Mapped[int]
    status: Mapped[str] = mapped_column(default="waiting", server_default="waiting")
    wait_deadline: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    started_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), default=None)
    base_settle_until: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), default=None
    )
    execution_deadline: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), default=None
    )
    terminal_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), default=None
    )
    terminal_cause: Mapped[str | None] = mapped_column(default=None)
    termination_observation: Mapped[str | None] = mapped_column(
        Text, default=None
    )
    version: Mapped[int] = mapped_column(default=1, server_default="1")
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now()
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), onupdate=func.now()
    )
    steering_sealed_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), default=None
    )
    dispatch_generation: Mapped[int] = mapped_column(default=1, server_default="1")
    published_generation: Mapped[int | None] = mapped_column(default=None)
    dispatch_not_before: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now()
    )
    # The dispatch time only this release's dispatcher reads (migration 0182).
    # Set for a resource gated retry and a publication recovery successor,
    # which an older dispatcher would start as an ordinary implementation
    # attempt; dispatch_not_before then holds the waiting deadline, kept there
    # by a trigger. Read the effective time through ``dispatch_due``.
    guarded_dispatch_not_before: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), default=None
    )
    dispatch_owner: Mapped[str | None] = mapped_column(Text, default=None)
    dispatch_epoch: Mapped[int] = mapped_column(
        BigInteger, default=0, server_default="0"
    )
    dispatch_lease_expires_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), default=None
    )
    acquired_generation: Mapped[int | None] = mapped_column(default=None)
    acquire_owner: Mapped[str | None] = mapped_column(Text, default=None)
    acquire_expires_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), default=None
    )
    capacity_deferrals: Mapped[int] = mapped_column(default=0, server_default="0")
    start_deferrals: Mapped[int] = mapped_column(default=0, server_default="0")
    last_deferral_reason: Mapped[str | None] = mapped_column(Text, default=None)
    last_start_failure_detail: Mapped[str | None] = mapped_column(Text, default=None)
    execution_attempts: Mapped[int] = mapped_column(default=0, server_default="0")
    runtime_owner: Mapped[str | None] = mapped_column(Text, default=None)
    runtime_epoch: Mapped[int] = mapped_column(
        BigInteger, default=0, server_default="0"
    )
    runtime_heartbeat_expires_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), default=None
    )
    terminate_published_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), default=None
    )
    # Settle anchor: updated_at moves on heartbeats and terminate publishes.
    cancellation_requested_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), default=None
    )
    # A runtime teardown no worker has confirmed: a forced settle with no
    # receipt, a started personal request's own completed or failed write
    # (#5840), or a started terminal request an enrollment fence (#5377)
    # marked because it ended without that mark. Terminate wakes keep going
    # out until a worker records the teardown and clears this.
    teardown_unconfirmed_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), default=None
    )
    runtime_claim_name: Mapped[str | None] = mapped_column(Text, default=None)
    runtime_sandbox_name: Mapped[str | None] = mapped_column(Text, default=None)
    objective: Mapped[str | None] = mapped_column(Text, default=None)
    requester: Mapped[str | None] = mapped_column(Text, default=None)
    reply_kind: Mapped[str | None] = mapped_column(Text, default=None)
    reply_address: Mapped[str | None] = mapped_column(Text, default=None)
    reply_conversation_id: Mapped[str | None] = mapped_column(Text, default=None)
    # Admitted because its predecessor ended failed/owner_lost (ADR 0206).
    owner_lost_retry: Mapped[bool] = mapped_column(default=False, server_default="false")
    # Automatic retry lineage and state (migration 0172, ADR 0269). No foreign
    # key: requests are deleted only with their WorkItem. Historical owner loss
    # successors keep null lineage.
    retry_of_request_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True), default=None
    )
    retry_origin_request_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True), default=None
    )
    # The typed condition a waiting successor is held on, or NULL when scheduled.
    blocked_on: Mapped[str | None] = mapped_column(Text, default=None)
    # What a finish reported: the safety fact, and the optional provider
    # condition with its reset time and scope.
    retry_safety: Mapped[str | None] = mapped_column(Text, default=None)
    retry_condition_reason: Mapped[str | None] = mapped_column(Text, default=None)
    retry_condition_retry_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), default=None
    )
    retry_condition_scope_key: Mapped[str | None] = mapped_column(Text, default=None)
    # What the request runs (migration 0175, #5429): an ``implementation`` runs
    # the model; a ``publication_recovery`` successor verifies and publishes the
    # retained candidate it names, with no model run. Fixed at admission.
    execution_kind: Mapped[str] = mapped_column(
        Text, default="implementation", server_default="implementation"
    )
    recovery_candidate_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True), default=None
    )
    recovery_candidate_sha256: Mapped[str | None] = mapped_column(String(64), default=None)
    publication_scope_verdict: Mapped[dict[str, Any] | None] = mapped_column(
        JSONB(none_as_null=True), default=None
    )
    # The limits actually delivered to this request's attempt, recorded by its
    # start, and the gate an automatic successor of a limit failure waits on
    # (migration 0174, #5427). ``none_as_null`` keeps a Python None SQL NULL,
    # which the object-shape checks require.
    delivered_limits: Mapped[dict[str, Any] | None] = mapped_column(
        JSONB(none_as_null=True), default=None
    )
    resource_gate: Mapped[dict[str, Any] | None] = mapped_column(
        JSONB(none_as_null=True), default=None
    )
    # Where the factory status reply lands (ADR 0197 decision fact 4): the
    # tracker issue, a pull request conversation, or one review thread. A
    # revision answers on its pull request; every other request on the issue.
    # Identifiers are text because a forge's PR or comment id need not be an int.
    reply_target_kind: Mapped[str] = mapped_column(Text, default="issue", server_default="issue")
    reply_target_pr_number: Mapped[str | None] = mapped_column(Text, default=None)
    reply_target_comment_id: Mapped[str | None] = mapped_column(Text, default=None)
    reply_target_url: Mapped[str | None] = mapped_column(Text, default=None)

    work_item: Mapped[WorkItem] = relationship(
        back_populates="execution_requests", foreign_keys=[work_item_id]
    )

    @hybrid_property
    def dispatch_due(self) -> datetime:
        """When this release's dispatcher may claim the request."""

        guarded = self.guarded_dispatch_not_before
        return guarded if guarded is not None else self.dispatch_not_before

    @dispatch_due.inplace.expression
    @classmethod
    def _dispatch_due_expression(cls) -> ColumnElement[datetime]:
        return func.coalesce(cls.guarded_dispatch_not_before, cls.dispatch_not_before)


def new_card_token() -> str:
    """A fresh unguessable card capability: 32 random bytes as lowercase hex."""

    return secrets.token_hex(32)


class FactoryMaintenanceLineage(Base):
    """The fixed maintenance window and shared allowance of a factory PR."""

    __tablename__ = "factory_maintenance_lineages"
    __table_args__ = (
        CheckConstraint("repairs_used IN (0, 1)", name="factory_maintenance_allowance_ck"),
        CheckConstraint(
            "expires_at = origin_completed_at + interval '86400 seconds'",
            name="factory_maintenance_expiry_ck",
        ),
        CheckConstraint(
            "(latest_green_head_sha IS NULL) = (latest_green_at IS NULL)",
            name="factory_maintenance_green_ck",
        ),
    )

    lineage_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey(f"{SCHEMA}.thread_publication_lineages.id", ondelete="CASCADE"), primary_key=True
    )
    work_item_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey(f"{SCHEMA}.work_items.id", ondelete="CASCADE")
    )
    origin_request_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey(f"{SCHEMA}.execution_requests.id", ondelete="CASCADE")
    )
    origin_head_sha: Mapped[str] = mapped_column(Text)
    origin_completed_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    expires_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    repairs_used: Mapped[int] = mapped_column(default=0, server_default="0")
    final_poll_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    latest_settled_request_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey(f"{SCHEMA}.execution_requests.id", ondelete="CASCADE")
    )
    latest_settled_head_sha: Mapped[str] = mapped_column(Text)
    latest_green_head_sha: Mapped[str | None] = mapped_column(Text)
    latest_green_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))


class FactoryMaintenanceAdmission(Base):
    """Immutable authority for the single maintenance successor on this PR."""

    __tablename__ = "factory_maintenance_admissions"
    __table_args__ = (
        UniqueConstraint("lineage_id", name="factory_maintenance_once_per_lineage"),
        UniqueConstraint("repair_request_id", name="factory_maintenance_repair_request_key"),
        UniqueConstraint(
            "code_host_kind",
            "code_host_host",
            "repository_project_id",
            "code_host_pr_id",
            "lineage_id",
            "head_sha",
            "base_sha",
            "reason",
            name="factory_maintenance_observation_key",
        ),
        CheckConstraint("mode = 'successor'", name="factory_maintenance_mode_ck"),
        CheckConstraint(
            "reason IN ('late_ci_red', 'base_conflict')", name="factory_maintenance_reason_ck"
        ),
        CheckConstraint(OWNER_TUPLE_CHECK, name="factory_maintenance_owner_ck"),
    )

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    code_host_kind: Mapped[str] = mapped_column(Text)
    code_host_host: Mapped[str] = mapped_column(Text)
    repository_project_id: Mapped[str] = mapped_column(Text)
    code_host_pr_id: Mapped[str] = mapped_column(Text)
    pr_number: Mapped[int] = mapped_column(Integer)
    lineage_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey(f"{SCHEMA}.factory_maintenance_lineages.lineage_id", ondelete="CASCADE")
    )
    work_item_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey(f"{SCHEMA}.work_items.id", ondelete="CASCADE")
    )
    source_request_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey(f"{SCHEMA}.execution_requests.id", ondelete="CASCADE")
    )
    repair_request_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey(f"{SCHEMA}.execution_requests.id", ondelete="CASCADE")
    )
    head_sha: Mapped[str] = mapped_column(Text)
    base_ref: Mapped[str] = mapped_column(Text)
    base_sha: Mapped[str] = mapped_column(Text)
    reason: Mapped[str] = mapped_column(Text)
    mode: Mapped[str] = mapped_column(Text)
    conflict_paths: Mapped[list[str] | None] = mapped_column(ARRAY(Text))
    model_auth_mode: Mapped[str] = mapped_column(Text)
    tenant_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True))
    owner_principal_id: Mapped[uuid.UUID | None] = mapped_column(UUID(as_uuid=True))
    enrollment_generation: Mapped[int | None] = mapped_column(BigInteger)
    admitted_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))


class FactoryMaintenanceEvent(Base):
    """Ordered maintenance decisions and CI settlement evidence on a WorkItem."""

    __tablename__ = "factory_maintenance_events"
    __table_args__ = (
        Index("factory_maintenance_events_item_idx", "work_item_id", "id"),
        Index(
            "factory_maintenance_events_reason_idx", "work_item_id", "lineage_id", "reason", "id"
        ),
    )

    id: Mapped[int] = mapped_column(BigInteger, Identity(), primary_key=True)
    work_item_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey(f"{SCHEMA}.work_items.id", ondelete="CASCADE")
    )
    lineage_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey(f"{SCHEMA}.thread_publication_lineages.id", ondelete="CASCADE")
    )
    source_request_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey(f"{SCHEMA}.execution_requests.id", ondelete="CASCADE")
    )
    repair_request_id: Mapped[uuid.UUID | None] = mapped_column(
        ForeignKey(f"{SCHEMA}.execution_requests.id", ondelete="CASCADE")
    )
    head_sha: Mapped[str] = mapped_column(Text)
    base_ref: Mapped[str | None] = mapped_column(Text)
    base_sha: Mapped[str | None] = mapped_column(Text)
    reason: Mapped[str] = mapped_column(Text)
    outcome: Mapped[str] = mapped_column(Text)
    notify_slack: Mapped[bool] = mapped_column(default=True, server_default="true")
    recorded_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.clock_timestamp()
    )


class FactoryCiObservation(Base):
    """Bounded item-level CI proof after an immutable failed execution."""

    __tablename__ = "factory_ci_observations"
    __table_args__ = (
        CheckConstraint(
            "status IN ('observing', 'completed', 'expired', 'invalidated')",
            name="factory_ci_observations_status_ck",
        ),
        CheckConstraint(
            "expires_at = created_at + interval '86400 seconds'",
            name="factory_ci_observations_window_ck",
        ),
        CheckConstraint("version >= 1", name="factory_ci_observations_version_ck"),
        CheckConstraint("length(head_sha) > 0", name="factory_ci_observations_head_ck"),
        CheckConstraint(
            "(status = 'completed') = (observed_at IS NOT NULL)",
            name="factory_ci_observations_proof_ck",
        ),
        Index(
            "factory_ci_observations_due_idx",
            "next_due_at",
            postgresql_where=text("status = 'observing'"),
        ),
    )

    request_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey(f"{SCHEMA}.execution_requests.id", ondelete="CASCADE"), primary_key=True
    )
    work_item_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey(f"{SCHEMA}.work_items.id", ondelete="CASCADE"), index=True
    )
    lineage_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey(f"{SCHEMA}.thread_publication_lineages.id", ondelete="CASCADE")
    )
    head_sha: Mapped[str] = mapped_column(Text)
    status: Mapped[str] = mapped_column(Text, default="observing", server_default="observing")
    reason: Mapped[str | None] = mapped_column(Text, default=None)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    expires_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    next_due_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    observed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), default=None)
    version: Mapped[int] = mapped_column(default=1, server_default="1")


# What a settled scheduled wrapper run came to (ADR 0299 decision 2, #6065):
# admitted, refused by intake (``reason`` says why), or the resolver's
# exclusion reason. Migration 0205 pins the list.
SCHEDULED_OBSERVATION_OUTCOMES = (
    "admitted",
    "refused",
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
)
_SCHEDULED_OUTCOME_LIST = ", ".join(repr(outcome) for outcome in SCHEDULED_OBSERVATION_OUTCOMES)


class FactoryScheduledObservation(Base):
    """One scheduled wrapper run the factory has seen (#6065).

    ``outcome`` is NULL while the run is unsettled (its resolution was pending
    or unreadable); a pass resolves it again while ``first_seen_at`` is inside
    the lookback and records ``unresolved`` once it is not. A settled row is
    never resolved again.
    """

    __tablename__ = "factory_scheduled_observations"
    __table_args__ = (
        UniqueConstraint(
            "code_host_kind",
            "code_host_host",
            "repository_project_id",
            "wrapper_run_id",
            name="factory_scheduled_observations_run_key",
        ),
        CheckConstraint(
            f"outcome IS NULL OR outcome IN ({_SCHEDULED_OUTCOME_LIST})",
            name="factory_scheduled_observations_outcome_ck",
        ),
        CheckConstraint(
            "(outcome IS NULL) = (settled_at IS NULL)",
            name="factory_scheduled_observations_settled_ck",
        ),
        CheckConstraint(
            "(outcome = 'refused') = (reason IS NOT NULL)",
            name="factory_scheduled_observations_reason_ck",
        ),
        CheckConstraint(
            "wrapper_run_id > 0 AND wrapper_workflow_id > 0",
            name="factory_scheduled_observations_ids_ck",
        ),
    )

    id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), primary_key=True, default=uuid.uuid4
    )
    code_host_kind: Mapped[str] = mapped_column(Text)
    code_host_host: Mapped[str] = mapped_column(Text)
    repository_project_id: Mapped[str] = mapped_column(Text)
    wrapper_workflow_id: Mapped[int] = mapped_column(BigInteger)
    wrapper_run_id: Mapped[int] = mapped_column(BigInteger)
    cron: Mapped[str] = mapped_column(Text)
    outcome: Mapped[str | None] = mapped_column(Text, default=None)
    reason: Mapped[str | None] = mapped_column(Text, default=None)
    first_seen_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now()
    )
    settled_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), default=None)


class FactoryScheduledItem(Base):
    """One generation of a logical scheduled repair: a repository, its
    ``work_item_key`` and a ``generation`` (#6065).

    Committed with its pre-minted ``request_id``, the agent and binding that
    serve it, its policy and its first origin before any tracking issue is
    posted. ``issue_post_started_at`` is committed before each issue POST and
    ``issue_post_ambiguous_at`` records the last POST whose result is unknown;
    ``issue_number`` is the one linked issue and ``work_item_id`` the WorkItem
    admitted with ``request_id``. ``terminal_reason`` ends the item:
    ``binding_changed`` before dispatch, ``tracker_cancelled`` when the issue
    it adopted or linked is closed before dispatch, ``issue_refused`` when
    GitHub definitively refuses the issue POST, ``base_not_allowed`` when the
    target ref is not an allowed base for the repository's binding,
    ``personal_owner_required`` when model auth is personal before dispatch, or
    ``already_fixed`` (before or after dispatch). The
    origin columns keep the FIRST signal; later signals add receipts.

    ``settled_at`` is when the item stopped being able to repair: its
    ``terminal_at``, its WorkItem's cancellation, or its pull request's merge.
    At most one item per key is unsettled. A wrapper run created
    after the latest generation settled starts the next generation; one
    created before only adds a receipt to it.
    """

    __tablename__ = "factory_scheduled_items"
    __table_args__ = (
        UniqueConstraint(
            "code_host_kind",
            "code_host_host",
            "repository_project_id",
            "work_item_key",
            "generation",
            name="factory_scheduled_items_key",
        ),
        # At most one unsettled generation per logical key.
        Index(
            "factory_scheduled_items_unsettled_key",
            "code_host_kind",
            "code_host_host",
            "repository_project_id",
            "work_item_key",
            unique=True,
            postgresql_where=text("settled_at IS NULL"),
        ),
        CheckConstraint("generation >= 1", name="factory_scheduled_items_generation_ck"),
        CheckConstraint(
            "terminal_reason IS NULL OR settled_at IS NOT NULL",
            name="factory_scheduled_items_settled_ck",
        ),
        UniqueConstraint("request_id", name="factory_scheduled_items_request_key"),
        UniqueConstraint("work_item_id", name="factory_scheduled_items_work_item_key"),
        CheckConstraint(
            "policy_source IN ('default', 'override') AND policy_level BETWEEN 0 AND 4 "
            "AND policy_version >= 0",
            name="factory_scheduled_items_policy_ck",
        ),
        CheckConstraint(
            "issue_number IS NULL OR issue_number > 0",
            name="factory_scheduled_items_issue_ck",
        ),
        CheckConstraint(
            "work_item_id IS NULL OR issue_number IS NOT NULL",
            name="factory_scheduled_items_order_ck",
        ),
        CheckConstraint(
            "(terminal_reason IS NULL OR terminal_reason IN ('binding_changed', 'already_fixed',"
            " 'tracker_cancelled', 'issue_refused', 'base_not_allowed',"
            " 'personal_owner_required', 'policy_off', 'admission_denied'))"
            " AND (terminal_reason IS NULL) = (terminal_at IS NULL)",
            name="factory_scheduled_items_terminal_ck",
        ),
        CheckConstraint(
            "length(work_item_key) > 0 AND length(assertion) > 0 AND length(head_sha) > 0"
            " AND length(failed_head_sha) > 0",
            name="factory_scheduled_items_text_ck",
        ),
        Index(
            "factory_scheduled_items_incomplete_idx",
            "code_host_kind",
            "code_host_host",
            "repository_project_id",
            postgresql_where=text("terminal_reason IS NULL"),
        ),
    )

    id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), primary_key=True, default=uuid.uuid4
    )
    code_host_kind: Mapped[str] = mapped_column(Text)
    code_host_host: Mapped[str] = mapped_column(Text)
    repository_project_id: Mapped[str] = mapped_column(Text)
    repository_path: Mapped[str] = mapped_column(Text)
    work_item_key: Mapped[str] = mapped_column(Text)
    generation: Mapped[int] = mapped_column(Integer)
    agent_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey(f"{SCHEMA}.agents.id", ondelete="CASCADE")
    )
    binding_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True))
    request_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True))
    policy_level: Mapped[int] = mapped_column(Integer)
    policy_version: Mapped[int] = mapped_column(BigInteger)
    policy_source: Mapped[str] = mapped_column(Text)
    wrapper_workflow_id: Mapped[int] = mapped_column(BigInteger)
    wrapper_run_id: Mapped[int] = mapped_column(BigInteger)
    wrapper_attempt: Mapped[int] = mapped_column(Integer)
    cron: Mapped[str] = mapped_column(Text)
    target_ref: Mapped[str] = mapped_column(Text)
    child_workflow_id: Mapped[int] = mapped_column(BigInteger)
    child_run_id: Mapped[int] = mapped_column(BigInteger)
    child_attempt: Mapped[int] = mapped_column(Integer)
    job: Mapped[str] = mapped_column(Text)
    assertion: Mapped[str] = mapped_column(Text)
    head_sha: Mapped[str] = mapped_column(Text)
    # GitHub's created time of the newest wrapper run whose failure this item
    # holds a receipt for, and that failure's child head SHA: together the
    # freshness evidence (a green run must be newer and at a head ahead of
    # it). ``head_sha`` keeps the first failure, where the repair starts.
    failed_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    failed_head_sha: Mapped[str] = mapped_column(Text)
    # When the freshness check found the target green. The WorkItem is
    # cancelled in the same transaction; the issue is closed after it and
    # only then is ``terminal_reason`` ``already_fixed`` recorded.
    fixed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), default=None)
    issue_post_started_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), default=None
    )
    issue_post_ambiguous_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), default=None
    )
    issue_number: Mapped[int | None] = mapped_column(BigInteger, default=None)
    work_item_id: Mapped[uuid.UUID | None] = mapped_column(
        ForeignKey(f"{SCHEMA}.work_items.id", ondelete="SET NULL"), default=None
    )
    # The learned rule pin the WorkItem recorded at admission (#5798).
    memory_rules_state: Mapped[str | None] = mapped_column(Text, default=None)
    memory_rules_sha256: Mapped[str | None] = mapped_column(String(64), default=None)
    terminal_reason: Mapped[str | None] = mapped_column(Text, default=None)
    terminal_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), default=None)
    settled_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), default=None)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now()
    )


class FactoryScheduledSignal(Base):
    """One receipt: a scheduled wrapper run that reported its item's failure (#6065).

    Keyed by (item, wrapper run), so a repeated poll or a restart adds nothing.
    """

    __tablename__ = "factory_scheduled_signals"

    item_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey(f"{SCHEMA}.factory_scheduled_items.id", ondelete="CASCADE"),
        primary_key=True,
    )
    wrapper_run_id: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    wrapper_workflow_id: Mapped[int] = mapped_column(BigInteger)
    wrapper_attempt: Mapped[int] = mapped_column(Integer)
    cron: Mapped[str] = mapped_column(Text)
    child_workflow_id: Mapped[int] = mapped_column(BigInteger)
    child_run_id: Mapped[int] = mapped_column(BigInteger)
    child_attempt: Mapped[int] = mapped_column(Integer)
    job: Mapped[str] = mapped_column(Text)
    assertion: Mapped[str] = mapped_column(Text)
    head_sha: Mapped[str] = mapped_column(Text)
    observed_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now()
    )


class SignalOccurrence(Base):
    """One minimal durable normalized signal occurrence (ADR 0312, #6380).

    The event key is ``(source_system_kind, source_host, resource_native_id,
    subject_native_id, signal_key, provider_event_id, sub_result_key)``.
    ``sub_result_key`` is always non-null, using the empty-string sentinel for
    signals that have no sub-result. Team binding, credential/installation
    identity, schema version, co-worker, WorkItem, issue title/body,
    ``updated_at`` and content hashes are provenance or presentation, never
    part of the key. The row stores the normalized envelope, source references
    and evidence links, not tracker issue content.
    """

    __tablename__ = "signal_occurrences"
    __table_args__ = (
        UniqueConstraint(
            "source_system_kind",
            "source_host",
            "resource_native_id",
            "subject_native_id",
            "signal_key",
            "provider_event_id",
            "sub_result_key",
            name="signal_occurrences_event_key",
        ),
        CheckConstraint(
            "length(btrim(source_system_kind)) > 0 AND length(btrim(source_host)) > 0 "
            "AND length(btrim(resource_native_id)) > 0 "
            "AND length(btrim(subject_native_id)) > 0 "
            "AND length(btrim(signal_family)) > 0 AND length(btrim(signal_key)) > 0 "
            "AND length(btrim(schema_version)) > 0 AND length(btrim(state)) > 0 "
            "AND length(btrim(logical_work_key)) > 0 "
            "AND length(btrim(provider_event_id)) > 0 AND sub_result_key IS NOT NULL",
            name="signal_occurrences_shape_ck",
        ),
        Index("ix_signal_occurrences_logical_work_key", "logical_work_key"),
        {"schema": SCHEMA},
    )

    id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), primary_key=True, default=uuid.uuid4
    )
    signal_family: Mapped[str] = mapped_column(Text)
    signal_key: Mapped[str] = mapped_column(Text)
    schema_version: Mapped[str] = mapped_column(Text)
    source_system_kind: Mapped[str] = mapped_column(Text)
    source_host: Mapped[str] = mapped_column(Text)
    resource_native_id: Mapped[str] = mapped_column(Text)
    subject_native_id: Mapped[str] = mapped_column(Text)
    provider_event_id: Mapped[str] = mapped_column(Text)
    # Non-null sentinel (empty string) for signals with no sub-result.
    sub_result_key: Mapped[str] = mapped_column(Text, default="")
    state: Mapped[str] = mapped_column(Text)
    occurred_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), default=None)
    logical_work_key: Mapped[str] = mapped_column(Text)
    envelope: Mapped[dict[str, Any]] = mapped_column(
        JSONB, default=dict, server_default=text("'{}'::jsonb")
    )
    source_references: Mapped[list[dict[str, Any]]] = mapped_column(
        JSONB, default=list, server_default=text("'[]'::jsonb")
    )
    evidence_links: Mapped[list[str]] = mapped_column(
        JSONB, default=list, server_default=text("'[]'::jsonb")
    )
    connection_provenance: Mapped[dict[str, Any]] = mapped_column(
        JSONB, default=dict, server_default=text("'{}'::jsonb")
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now()
    )


# A posted status comment has exactly one id: an integer ``comment_id``, or a
# ``comment_ref`` for a tracker whose ids are text. Migration 0216 freezes it.
FACTORY_STATUS_COMMENT_CHECK = (
    "((comment_id IS NULL AND comment_ref IS NULL) = (posted_at IS NULL)) "
    "AND (comment_id IS NULL OR comment_ref IS NULL)"
)


class FactoryStatusComment(Base):
    """One bot-authored GitHub status comment per factory execution request.

    Inserted at admission and edited in place by the reconciler as the request
    progresses (#3077). The terminus fills ``terminal_cause`` and ``detail``. A
    refusal is recorded here and does not rewrite the request. ``posted_at``
    means the comment was created; ``finalized_at`` means it will not be edited
    again.
    """

    # Keeps its pre-#3077 table name so 0055 stays an expand revision.
    __tablename__ = "factory_terminal_notices"
    __table_args__ = (
        CheckConstraint(
            "terminal_cause IS NULL OR length(btrim(terminal_cause)) > 0",
            name="factory_terminal_notices_cause_ck",
        ),
        CheckConstraint("attempts >= 0", name="factory_terminal_notices_attempts_ck"),
        CheckConstraint("scan_page >= 1", name="factory_terminal_notices_scan_page_ck"),
        CheckConstraint(
            "posted_at IS NULL OR refused_at IS NULL",
            name="factory_terminal_notices_one_outcome_ck",
        ),
        CheckConstraint(FACTORY_STATUS_COMMENT_CHECK, name="factory_terminal_notices_comment_ck"),
        CheckConstraint(
            "(refusal IS NULL) = (refused_at IS NULL)",
            name="factory_terminal_notices_refusal_ck",
        ),
        CheckConstraint(
            "comment_list IS NULL OR comment_list IN ('issue', 'review')",
            name="factory_terminal_notices_comment_list_ck",
        ),
        CheckConstraint(
            "comment_list IS NULL OR comment_id IS NOT NULL",
            name="factory_terminal_notices_comment_list_pair_ck",
        ),
        CheckConstraint(
            "finalized_at IS NULL OR posted_at IS NOT NULL",
            name="factory_terminal_notices_finalized_ck",
        ),
        CheckConstraint(
            "subject_title IS NULL OR length(subject_title) <= 256",
            name="factory_terminal_notices_subject_title_ck",
        ),
        # The four curie:* values are legacy, accepted so application N-1 can
        # still write them, and are not the labels the reconciler applies.
        CheckConstraint(
            "applied_label IS NULL OR applied_label IN "
            "('', 'curie:queued', 'curie:running', 'curie:pr-open', 'curie:needs-human', "
            "'curie-factory:queued', 'curie-factory:running', 'curie-factory:pr-open', "
            "'curie-factory:needs-human', 'curie-factory:questions')",
            name="factory_terminal_notices_applied_label_ck",
        ),
        # Application N-1's delivery scan still reads this one.
        Index(
            "ix_factory_terminal_notices_pending",
            "created_at",
            postgresql_where=text("posted_at IS NULL AND refused_at IS NULL"),
        ),
        Index(
            "ix_factory_terminal_notices_unfinalized",
            "created_at",
            postgresql_where=text("finalized_at IS NULL AND refused_at IS NULL"),
        ),
    )

    execution_request_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey(f"{SCHEMA}.execution_requests.id", ondelete="CASCADE"),
        primary_key=True,
    )
    work_item_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey(f"{SCHEMA}.work_items.id", ondelete="CASCADE")
    )
    # The capability in the card URL camo fetches: 64 lowercase hex characters.
    card_token: Mapped[str] = mapped_column(
        Text,
        unique=True,
        default=new_card_token,
        server_default=text(
            "replace(gen_random_uuid()::text, '-', '') "
            "|| replace(gen_random_uuid()::text, '-', '')"
        ),
    )
    terminal_cause: Mapped[str | None] = mapped_column(Text, default=None)
    # The provider's own failure message, redacted before it is stored (#3073).
    detail: Mapped[str | None] = mapped_column(Text, default=None)
    attempts: Mapped[int] = mapped_column(default=0, server_default="0")
    scan_page: Mapped[int] = mapped_column(default=1, server_default="1")
    sync_owner: Mapped[str | None] = mapped_column(Text, default=None)
    sync_lease_expires_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), default=None
    )
    # Set when the comment is invalidated while a sync holds the lease.
    sync_invalidated: Mapped[bool] = mapped_column(default=False, server_default="false")
    posted_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), default=None
    )
    comment_id: Mapped[int | None] = mapped_column(BigInteger, default=None)
    # The posted comment's id when the tracker's ids are not integers (Linear's
    # are UUIDs). At most one of ``comment_id`` and ``comment_ref`` is set.
    comment_ref: Mapped[str | None] = mapped_column(Text, default=None)
    # Which GitHub comment list ``comment_id`` lives in: issue or PR review.
    comment_list: Mapped[str | None] = mapped_column(Text, default=None)
    rendered_digest: Mapped[str | None] = mapped_column(Text, default=None)
    finalized_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), default=None
    )
    subject_title: Mapped[str | None] = mapped_column(Text, default=None)
    # NULL: never applied. '': backfilled by 0055, never touch.
    applied_label: Mapped[str | None] = mapped_column(Text, default=None)
    declaration: Mapped[dict[str, Any] | None] = mapped_column(JSONB, default=None)
    activity: Mapped[dict[str, Any] | None] = mapped_column(JSONB, default=None)
    run_handoff: Mapped[dict[str, Any] | None] = mapped_column(JSONB, default=None)
    refused_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), default=None
    )
    refusal: Mapped[str | None] = mapped_column(Text, default=None)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now()
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), onupdate=func.now()
    )


class WorkItemOperatorRetry(Base):
    """One operator retry admission and its durable idempotency record (#5431).

    The operator's request UUID is the key. ``facts_sha256`` binds it to the
    WorkItem, expected version, stripped reason and server derived actor, so
    a replay with equal facts answers ``result`` and different facts conflict.
    Only an admission writes a row; refusals and dry runs write nothing.
    Migration 0176 freezes the CHECKs copied here.
    """

    __tablename__ = "work_item_operator_retries"
    __table_args__ = (
        CheckConstraint(
            "actor_kind IN ('platform_key', 'console_session')",
            name="work_item_operator_retries_actor_kind_ck",
        ),
        CheckConstraint(
            "char_length(reason) BETWEEN 1 AND 500",
            name="work_item_operator_retries_reason_ck",
        ),
        CheckConstraint(
            "disposition IN ('implementation', 'publication_recovery')",
            name="work_item_operator_retries_disposition_ck",
        ),
        CheckConstraint(
            "expected_version >= 1", name="work_item_operator_retries_expected_version_ck"
        ),
        CheckConstraint(
            "facts_sha256 ~ '^[0-9a-f]{64}$'", name="work_item_operator_retries_facts_sha_ck"
        ),
        CheckConstraint(
            "jsonb_typeof(result) = 'object'", name="work_item_operator_retries_result_ck"
        ),
        UniqueConstraint("successor_request_id", name="work_item_operator_retries_successor_key"),
        Index("ix_work_item_operator_retries_work_item_id", "work_item_id"),
    )

    request_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True)
    work_item_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey(f"{SCHEMA}.work_items.id", ondelete="CASCADE")
    )
    actor_kind: Mapped[str] = mapped_column(Text)
    # ``principal:<id>`` or ``session:<id>`` for a console session; NULL for the key.
    actor_subject: Mapped[str | None] = mapped_column(Text, default=None)
    reason: Mapped[str] = mapped_column(Text)
    expected_version: Mapped[int] = mapped_column(Integer)
    facts_sha256: Mapped[str] = mapped_column(Text)
    disposition: Mapped[str] = mapped_column(Text)
    predecessor_request_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey(f"{SCHEMA}.execution_requests.id", ondelete="CASCADE")
    )
    successor_request_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey(f"{SCHEMA}.execution_requests.id", ondelete="CASCADE")
    )
    result: Mapped[dict[str, Any]] = mapped_column(JSONB)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())


_HEX64 = "'^[0-9a-f]{64}$'"


def _sql_values(values: tuple[str, ...]) -> str:
    return ", ".join(f"'{value}'" for value in values)


FACTORY_QUESTION_ROUND_STATES = ("posting", "outstanding", "answered", "cleared", "exhausted")
FACTORY_QUESTION_ROUND_LIMIT = 3
FACTORY_ANSWER_RECEIPT_OUTCOMES = (
    "admitted",
    "coalesced",
    "queued_follow_up",
    "not_outstanding",
    "not_after_question",
    "work_item_cancelled",
)


class FactoryQuestionRound(Base):
    """A WorkItem's factory question rounds (#5785, one-ticket ADR decision 4).

    One row per WorkItem holds the round count across attempts and names the
    request whose question is current. No question or answer text is stored:
    only the tracker's comment id and a digest of the comment the platform
    wrote. ``rounds_used`` counts rounds whose comment was posted, so it is
    zero while the first round is ``posting`` or after a first post that never
    landed and settled ``cleared``. Cancelling the WorkItem deletes the row;
    the lifetime count lives on in ``FactoryQuestionRoundCount``, and a row
    created after a relabel starts from it.
    """

    __tablename__ = "factory_question_rounds"
    __table_args__ = (
        CheckConstraint(
            f"rounds_used BETWEEN 0 AND {FACTORY_QUESTION_ROUND_LIMIT}",
            name="factory_question_rounds_rounds_used_ck",
        ),
        CheckConstraint(
            f"state IN ({_sql_values(FACTORY_QUESTION_ROUND_STATES)})",
            name="factory_question_rounds_state_ck",
        ),
        CheckConstraint(
            "rounds_used >= 1 OR state IN ('posting', 'cleared')",
            name="factory_question_rounds_posted_ck",
        ),
        CheckConstraint(
            f"body_sha256 ~ {_HEX64}",
            name="factory_question_rounds_body_sha256_ck",
        ),
    )

    work_item_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey(f"{SCHEMA}.work_items.id", ondelete="CASCADE"),
        primary_key=True,
    )
    rounds_used: Mapped[int] = mapped_column(Integer, default=0)
    state: Mapped[str] = mapped_column(Text)
    asking_request_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True))
    comment_id: Mapped[str | None] = mapped_column(Text, default=None)
    body_sha256: Mapped[str] = mapped_column(Text)
    addressed_login: Mapped[str | None] = mapped_column(Text, default=None)
    addressed_surface: Mapped[str | None] = mapped_column(Text, default=None)
    # Set when a round's comment is posted; #5786 reads it as the answer fence.
    answer_after: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), default=None)
    # The newest request an answer created (#5786); the question route never
    # reads or writes it.
    pending_request_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True), default=None
    )
    version: Mapped[int] = mapped_column(Integer, default=1)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now()
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now()
    )


class FactoryQuestionRoundCount(Base):
    """The question rounds a WorkItem posted in its lifetime (#5785, ADR 0286 decision 8).

    Cancelling the WorkItem deletes its ``FactoryQuestionRound``; this count
    survives, so a relabel, which reuses the WorkItem, does not reset the cap.
    ``last_asking_request_id`` names the request that posted the latest round,
    so its status comment keeps its round number after the question row is
    gone. Incremented in the transaction that records a posted round.
    """

    __tablename__ = "factory_question_round_counts"
    __table_args__ = (
        CheckConstraint(
            f"rounds_used BETWEEN 0 AND {FACTORY_QUESTION_ROUND_LIMIT}",
            name="factory_question_round_counts_rounds_used_ck",
        ),
    )

    work_item_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey(f"{SCHEMA}.work_items.id", ondelete="CASCADE"),
        primary_key=True,
    )
    rounds_used: Mapped[int] = mapped_column(Integer, default=0)
    last_asking_request_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True), default=None
    )
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())


class FactoryAnswerReceipt(Base):
    """One durable receipt per answer comment (#5786; created by #5785's migration).

    A redelivered comment returns its first outcome, including one folded into
    an existing attempt, which created no request. An answer given in the run's
    Slack thread has two: its comment's, and one keyed ``slack:<message id>``
    (`factory_question_slack`), so the message itself is never taken twice.
    """

    __tablename__ = "factory_answer_receipts"
    __table_args__ = (
        CheckConstraint(
            f"outcome IN ({_sql_values(FACTORY_ANSWER_RECEIPT_OUTCOMES)})",
            name="factory_answer_receipts_outcome_ck",
        ),
    )

    work_item_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey(f"{SCHEMA}.work_items.id", ondelete="CASCADE"),
        primary_key=True,
    )
    comment_key: Mapped[str] = mapped_column(Text, primary_key=True)
    outcome: Mapped[str] = mapped_column(Text)
    request_id: Mapped[uuid.UUID | None] = mapped_column(UUID(as_uuid=True), default=None)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now()
    )


FACTORY_DECISION_STATES = ("outstanding", "allowed_once", "always_allowed", "binding_removed")
FACTORY_DECISION_CHOICES = ("once", "always")
FACTORY_DECISION_SURFACES = ("github", "slack", "console")
FACTORY_DECISION_GITHUB_STATES = ("pending", "posted")
FACTORY_DECISION_RECEIPT_OUTCOMES = (
    "allowed_once",
    "always_allowed",
    "superseded",
    "stale",
    "choice_not_offered",
)


class FactoryWorkItemDecision(Base):
    """One decision a factory work item asks a person for (ADR 0299, migration 0206).

    The policy stop writes it when a proposed repair scope is above the
    workflow's effective autonomy level or unknown. It records what was
    offered: the category and its evidence, the required level (null for
    unknown), whether "always allow" was offered, the effective policy and the
    policy version the offer showed, and the approved scope (the admitted base
    commit, the sorted changed paths and the digest of the proposed patch;
    ``paths_known`` is false and the paths empty when the patch could not be
    parsed). ``question_version`` moves when the offer is refreshed. The
    outcome columns are set together, once, by the one apply operation. The
    evidence is never rendered on a public or restricted surface.
    ``github_attempted_at`` is when its GitHub comment delivery last deferred.
    """

    __tablename__ = "factory_work_item_decisions"
    __table_args__ = (
        CheckConstraint(
            f"state IN ({_sql_values(FACTORY_DECISION_STATES)})",
            name="factory_work_item_decisions_state_ck",
        ),
        CheckConstraint(
            "question_version >= 1", name="factory_work_item_decisions_question_version_ck"
        ),
        CheckConstraint(
            "(required_level IS NULL OR required_level BETWEEN 0 AND 4) "
            "AND effective_level BETWEEN 0 AND 4 "
            "AND effective_source IN ('default', 'override') "
            "AND offered_policy_version >= 0 "
            "AND (NOT offered_always OR required_level IS NOT NULL)",
            name="factory_work_item_decisions_offer_ck",
        ),
        CheckConstraint(
            "length(btrim(category)) > 0 AND length(btrim(base_sha)) > 0 "
            "AND length(btrim(repo_kind)) > 0 AND length(btrim(repo_host)) > 0 "
            "AND length(btrim(repo_project_id)) > 0 AND workflow_id > 0 "
            "AND jsonb_typeof(evidence) = 'array' "
            "AND jsonb_typeof(approved_paths) = 'array' "
            "AND (paths_known OR approved_paths = '[]'::jsonb) "
            f"AND patch_sha256 ~ {_HEX64}",
            name="factory_work_item_decisions_scope_ck",
        ),
        CheckConstraint(
            "(state IN ('outstanding', 'binding_removed') AND choice IS NULL AND actor_id IS NULL "
            "AND actor_login IS NULL AND surface IS NULL AND source_id IS NULL "
            "AND policy_version IS NULL AND continuation_request_id IS NULL "
            "AND (resolved_at IS NULL) = (state = 'outstanding')) "
            "OR (state = 'allowed_once' AND choice = 'once' AND policy_version IS NULL "
            "AND actor_id IS NOT NULL AND actor_login IS NOT NULL AND surface IS NOT NULL "
            "AND source_id IS NOT NULL AND continuation_request_id IS NOT NULL "
            "AND resolved_at IS NOT NULL) "
            "OR (state = 'always_allowed' AND choice = 'always' AND offered_always "
            "AND policy_version IS NOT NULL "
            "AND actor_id IS NOT NULL AND actor_login IS NOT NULL AND surface IS NOT NULL "
            "AND source_id IS NOT NULL AND continuation_request_id IS NOT NULL "
            "AND resolved_at IS NOT NULL)",
            name="factory_work_item_decisions_outcome_ck",
        ),
        CheckConstraint(
            f"surface IS NULL OR surface IN ({_sql_values(FACTORY_DECISION_SURFACES)})",
            name="factory_work_item_decisions_surface_ck",
        ),
        CheckConstraint(
            f"github_comment_state IN ({_sql_values(FACTORY_DECISION_GITHUB_STATES)}) "
            "AND (github_comment_state = 'posted') = (github_body_sha256 IS NOT NULL) "
            "AND (github_comment_state = 'pending' OR github_comment_id IS NOT NULL) "
            f"AND (github_body_sha256 IS NULL OR github_body_sha256 ~ {_HEX64})",
            name="factory_work_item_decisions_github_ck",
        ),
        UniqueConstraint(
            "work_item_id",
            "asking_request_id",
            name="factory_work_item_decisions_asking_request_key",
        ),
        Index(
            "factory_work_item_decisions_one_outstanding",
            "work_item_id",
            unique=True,
            postgresql_where=text("state = 'outstanding'"),
        ),
        Index(
            "factory_work_item_decisions_repository_idx",
            "repo_kind",
            "repo_host",
            "repo_project_id",
            "created_at",
        ),
    )

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True)
    work_item_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), ForeignKey(f"{SCHEMA}.work_items.id", ondelete="CASCADE")
    )
    agent_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), ForeignKey(f"{SCHEMA}.agents.id", ondelete="CASCADE")
    )
    asking_request_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True))
    repo_kind: Mapped[str] = mapped_column(Text)
    repo_host: Mapped[str] = mapped_column(Text)
    repo_project_id: Mapped[str] = mapped_column(Text)
    repo_path: Mapped[str] = mapped_column(Text)
    workflow_id: Mapped[int] = mapped_column(BigInteger)
    base_sha: Mapped[str] = mapped_column(Text)
    approved_paths: Mapped[list[str]] = mapped_column(JSONB)
    paths_known: Mapped[bool] = mapped_column()
    patch_sha256: Mapped[str] = mapped_column(Text)
    category: Mapped[str] = mapped_column(Text)
    evidence: Mapped[list[str]] = mapped_column(JSONB)
    required_level: Mapped[int | None] = mapped_column(SmallInteger, default=None)
    offered_always: Mapped[bool] = mapped_column()
    effective_level: Mapped[int] = mapped_column(SmallInteger)
    effective_source: Mapped[str] = mapped_column(Text)
    offered_policy_version: Mapped[int] = mapped_column(Integer)
    question_version: Mapped[int] = mapped_column(Integer, default=1)
    state: Mapped[str] = mapped_column(Text, default="outstanding")
    choice: Mapped[str | None] = mapped_column(Text, default=None)
    actor_id: Mapped[str | None] = mapped_column(Text, default=None)
    actor_login: Mapped[str | None] = mapped_column(Text, default=None)
    surface: Mapped[str | None] = mapped_column(Text, default=None)
    source_id: Mapped[str | None] = mapped_column(Text, default=None)
    policy_version: Mapped[int | None] = mapped_column(Integer, default=None)
    continuation_request_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True), default=None
    )
    resolved_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), default=None)
    github_comment_id: Mapped[str | None] = mapped_column(Text, default=None)
    github_comment_state: Mapped[str] = mapped_column(Text, default="pending")
    github_body_sha256: Mapped[str | None] = mapped_column(Text, default=None)
    github_attempted_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), default=None
    )
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())


class FactoryWorkItemDecisionReceipt(Base):
    """One receipt per (decision, surface, source) answer that reached a final result.

    A redelivered reply returns the recorded result and writes nothing.
    ``question_version`` and ``required_level`` are the decision's current
    ones when the receipt was written, so a stale answer replays exactly.
    """

    __tablename__ = "factory_work_item_decision_receipts"
    __table_args__ = (
        CheckConstraint(
            f"outcome IN ({_sql_values(FACTORY_DECISION_RECEIPT_OUTCOMES)})",
            name="factory_work_item_decision_receipts_outcome_ck",
        ),
        CheckConstraint(
            f"surface IN ({_sql_values(FACTORY_DECISION_SURFACES)}) "
            "AND length(btrim(source_id)) > 0 AND question_version >= 1 "
            "AND (required_level IS NULL OR required_level BETWEEN 0 AND 4)",
            name="factory_work_item_decision_receipts_source_ck",
        ),
    )

    decision_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey(f"{SCHEMA}.factory_work_item_decisions.id", ondelete="CASCADE"),
        primary_key=True,
    )
    surface: Mapped[str] = mapped_column(Text, primary_key=True)
    source_id: Mapped[str] = mapped_column(Text, primary_key=True)
    outcome: Mapped[str] = mapped_column(Text)
    question_version: Mapped[int] = mapped_column(Integer)
    required_level: Mapped[int | None] = mapped_column(SmallInteger, default=None)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())


class ExecutionRequestPhaseReport(Base):
    """One ``report_progress`` call from the sandbox, on its active request (#3077)."""

    __tablename__ = "execution_request_phase_reports"
    __table_args__ = (
        CheckConstraint(
            "phase ~ '^[a-z][a-z0-9_]{0,63}$'",
            name="execution_request_phase_reports_phase_ck",
        ),
        CheckConstraint(
            "note IS NULL OR length(note) BETWEEN 1 AND 280",
            name="execution_request_phase_reports_note_ck",
        ),
        CheckConstraint(
            "loop_round IS NULL OR loop_round BETWEEN 1 AND 5",
            name="execution_request_phase_reports_round_ck",
        ),
        Index(
            "ix_execution_request_phase_reports_request",
            "execution_request_id",
            "id",
        ),
    )

    id: Mapped[int] = mapped_column(BigInteger, Identity(), primary_key=True)
    execution_request_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey(f"{SCHEMA}.execution_requests.id", ondelete="CASCADE"),
    )
    phase: Mapped[str] = mapped_column(Text)
    note: Mapped[str | None] = mapped_column(Text, default=None)
    loop_round: Mapped[int | None] = mapped_column(default=None)
    reported_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.clock_timestamp()
    )


FACTORY_SLACK_THREAD_ORIGINS = ("configured", "kickoff")


class FactorySlackThread(Base):
    """The one Slack root a WorkItem's factory progress posts into (#5414).

    Bound for the WorkItem's whole life, across revisions. ``root_ts`` is NULL
    until the root post is delivered. ``first_sequence`` is the first request
    posted, set once at discovery and never advanced. ``origin`` is
    ``configured`` for a root the agent's factory destination created and
    ``kickoff`` for a root a person started by mentioning the agent with an
    issue link (#5380); a kickoff thread owes progress into its own thread
    whether or not the agent has a destination.
    """

    __tablename__ = "factory_slack_threads"
    __table_args__ = (
        UniqueConstraint(
            "channel_identity", "channel", "root_ts", name="factory_slack_threads_root_key"
        ),
        CheckConstraint(
            f"origin IN ({', '.join(repr(origin) for origin in FACTORY_SLACK_THREAD_ORIGINS)})",
            name="factory_slack_threads_origin_ck",
        ),
    )

    work_item_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey(f"{SCHEMA}.work_items.id", ondelete="CASCADE"),
        primary_key=True,
    )
    agent_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True))
    channel_identity: Mapped[str] = mapped_column(Text)
    channel: Mapped[str] = mapped_column(Text)
    root_ts: Mapped[str | None] = mapped_column(Text, default=None)
    first_sequence: Mapped[int] = mapped_column()
    origin: Mapped[str] = mapped_column(Text, default="configured", server_default="configured")
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now()
    )
    card_upgrade_cutoff: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=text("'now'::timestamptz")
    )
    # The progress card (#5715). A kickoff stores the dispatcher's placeholder
    # ts as ``card_ts`` at admission; any other thread stores its card post's.
    card_ts: Mapped[str | None] = mapped_column(Text, default=None)
    # The digest of the last render Slack acknowledged, and when it was sent.
    card_digest: Mapped[str | None] = mapped_column(Text, default=None)
    card_edited_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), default=None
    )
    # One worker edits a card at a time: replace edits land last write wins.
    card_lease_owner: Mapped[str | None] = mapped_column(Text, default=None)
    card_lease_expires_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), default=None
    )
    # The Slack user id that sent a kickoff mention; the notify replies mention it.
    requester_slack_user: Mapped[str | None] = mapped_column(Text, default=None)


# ``phase``, ``terminal`` and ``pull_request`` are rows written before #5715; the
# progress lane no longer materializes or delivers them.
FACTORY_SLACK_POST_KINDS = (
    "root",
    "phase",
    "pull_request",
    "terminal",
    "card",
    "needs_person",
    "needs_answer",
    "ready",
    "maintenance",
    "steering_applied",
    "steering_refused",
    # A factory work-item decision offered and resolved (ADR 0299, migration 0206).
    "decision",
    "decision_resolved",
)


class FactorySlackPost(Base):
    """One message owed to a factory Slack root, delivered at least once (#5414)."""

    __tablename__ = "factory_slack_posts"
    __table_args__ = (
        CheckConstraint(
            f"kind IN ({', '.join(repr(kind) for kind in FACTORY_SLACK_POST_KINDS)})",
            name="factory_slack_posts_kind_ck",
        ),
        UniqueConstraint("work_item_id", "post_key", name="factory_slack_posts_post_key_key"),
        Index(
            "ix_factory_slack_posts_owed",
            "work_item_id",
            "sequence",
            "rank",
            "ordinal",
            postgresql_where=text("posted_at IS NULL AND failed_at IS NULL"),
        ),
    )

    id: Mapped[int] = mapped_column(BigInteger, Identity(), primary_key=True)
    work_item_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey(f"{SCHEMA}.factory_slack_threads.work_item_id", ondelete="CASCADE"),
    )
    post_key: Mapped[str] = mapped_column(Text)
    kind: Mapped[str] = mapped_column(Text)
    sequence: Mapped[int] = mapped_column()
    rank: Mapped[int] = mapped_column()
    ordinal: Mapped[int] = mapped_column(BigInteger)
    payload: Mapped[dict[str, Any]] = mapped_column(JSONB)
    attempts: Mapped[int] = mapped_column(default=0, server_default="0")
    not_before: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), default=None)
    lease_owner: Mapped[str | None] = mapped_column(Text, default=None)
    lease_expires_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), default=None
    )
    posted_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), default=None)
    posted_ref: Mapped[str | None] = mapped_column(Text, default=None)
    failed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), default=None)
    last_error: Mapped[str | None] = mapped_column(Text, default=None)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now()
    )


class FactorySlackPublicThread(Base):
    """The bound public destination and its card lease."""

    __tablename__ = "factory_slack_public_threads"
    __table_args__ = (
        UniqueConstraint(
            "channel_identity", "channel", "root_ts", name="factory_slack_public_threads_root_key"
        ),
        CheckConstraint(
            f"origin IN ({', '.join(repr(origin) for origin in FACTORY_SLACK_THREAD_ORIGINS)})",
            name="factory_slack_public_threads_origin_ck",
        ),
    )

    work_item_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey(f"{SCHEMA}.work_items.id", ondelete="CASCADE"),
        primary_key=True,
    )
    agent_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True))
    channel_identity: Mapped[str] = mapped_column(Text)
    channel: Mapped[str] = mapped_column(Text)
    root_ts: Mapped[str | None] = mapped_column(Text, default=None)
    first_sequence: Mapped[int] = mapped_column()
    origin: Mapped[str] = mapped_column(Text, default="configured", server_default="configured")
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    card_upgrade_cutoff: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=text("'now'::timestamptz")
    )
    # The progress card (#5715). A kickoff stores the dispatcher's placeholder
    # ts as ``card_ts`` at admission; any other thread stores its card post's.
    card_ts: Mapped[str | None] = mapped_column(Text, default=None)
    # The digest of the last render Slack acknowledged, and when it was sent.
    card_digest: Mapped[str | None] = mapped_column(Text, default=None)
    card_edited_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), default=None)
    # One worker edits a card at a time: replace edits land last write wins.
    card_lease_owner: Mapped[str | None] = mapped_column(Text, default=None)
    card_lease_expires_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), default=None
    )
    # The Slack user id that sent a kickoff mention; the notify replies mention it.
    requester_slack_user: Mapped[str | None] = mapped_column(Text, default=None)


FACTORY_SLACK_PUBLIC_POST_KINDS = (*FACTORY_SLACK_POST_KINDS, "steering_queued")


class FactorySlackPublicPost(Base):
    """One message owed to a factory Slack root, delivered at least once (#5414)."""

    __tablename__ = "factory_slack_public_posts"
    __table_args__ = (
        CheckConstraint(
            f"kind IN ({', '.join(repr(kind) for kind in FACTORY_SLACK_PUBLIC_POST_KINDS)})",
            name="factory_slack_public_posts_kind_ck",
        ),
        CheckConstraint("payload = '{}'::jsonb", name="factory_slack_public_posts_payload_ck"),
        UniqueConstraint(
            "work_item_id", "post_key", name="factory_slack_public_posts_post_key_key"
        ),
        Index(
            "ix_factory_slack_public_posts_owed",
            "work_item_id",
            "sequence",
            "rank",
            "ordinal",
            postgresql_where=text("posted_at IS NULL AND failed_at IS NULL"),
        ),
    )

    id: Mapped[int] = mapped_column(BigInteger, Identity(), primary_key=True)
    work_item_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey(f"{SCHEMA}.factory_slack_public_threads.work_item_id", ondelete="CASCADE"),
    )
    post_key: Mapped[str] = mapped_column(Text)
    kind: Mapped[str] = mapped_column(Text)
    sequence: Mapped[int] = mapped_column()
    rank: Mapped[int] = mapped_column()
    ordinal: Mapped[int] = mapped_column(BigInteger)
    payload: Mapped[dict[str, Any]] = mapped_column(JSONB)
    attempts: Mapped[int] = mapped_column(default=0, server_default="0")
    not_before: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), default=None)
    lease_owner: Mapped[str | None] = mapped_column(Text, default=None)
    lease_expires_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), default=None)
    posted_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), default=None)
    posted_ref: Mapped[str | None] = mapped_column(Text, default=None)
    failed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), default=None)
    last_error: Mapped[str | None] = mapped_column(Text, default=None)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())


FACTORY_INTAKE_NOTICE_REASONS = (
    "actor_unverifiable",
    "actor_bot",
    "actor_own_app",
    "actor_no_permission",
    "personal_owner_required",
    "enrollment_inactive",
    "binding_ambiguous",
    "publication_completed",
    "installation_changed",
)


class FactoryIntakeNotice(Base):
    """One answer owed for one refused trigger-label addition (#5576)."""

    __tablename__ = "factory_intake_notices"
    __table_args__ = (
        UniqueConstraint(
            "tracker_host",
            "tracker_scope_id",
            "tracker_issue_id",
            "label_event_id",
            name="factory_intake_notices_event_key",
        ),
        CheckConstraint(
            f"reason IN ({', '.join(repr(reason) for reason in FACTORY_INTAKE_NOTICE_REASONS)})",
            name="factory_intake_notices_reason_ck",
        ),
        Index(
            "ix_factory_intake_notices_owed",
            "observed_at",
            postgresql_where=text("posted_at IS NULL"),
        ),
    )

    id: Mapped[int] = mapped_column(BigInteger, Identity(), primary_key=True)
    tracker_kind: Mapped[str] = mapped_column(Text)
    tracker_host: Mapped[str] = mapped_column(Text)
    tracker_scope_id: Mapped[str] = mapped_column(Text)
    tracker_issue_id: Mapped[str] = mapped_column(Text)
    label_event_id: Mapped[int] = mapped_column(BigInteger)
    repository_path: Mapped[str] = mapped_column(Text)
    issue_url: Mapped[str] = mapped_column(Text)
    label: Mapped[str] = mapped_column(Text)
    reason: Mapped[str] = mapped_column(Text)
    agent_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey(f"{SCHEMA}.agents.id", ondelete="SET NULL"),
        default=None,
    )
    actor_login: Mapped[str | None] = mapped_column(Text, default=None)
    publication_url: Mapped[str | None] = mapped_column(Text, default=None)
    label_event_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), default=None)
    observed_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now()
    )
    comment_id: Mapped[int | None] = mapped_column(BigInteger, default=None)
    posted_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), default=None)
    attempts: Mapped[int] = mapped_column(default=0, server_default="0")
    not_before: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), default=None)
    lease_owner: Mapped[str | None] = mapped_column(Text, default=None)
    lease_expires_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), default=None)
    last_error: Mapped[str | None] = mapped_column(Text, default=None)


class FactorySlackRefusalPost(Base):
    """One Slack channel post owed for one refused trigger label (#5589).

    Keyed on the intake notice, because a refusal has no WorkItem. The lease,
    attempt and acknowledgment columns match ``factory_slack_posts``.
    """

    __tablename__ = "factory_slack_refusal_posts"
    __table_args__ = (
        UniqueConstraint("notice_id", name="factory_slack_refusal_posts_notice_key"),
        Index(
            "ix_factory_slack_refusal_posts_owed",
            "created_at",
            "id",
            postgresql_where=text("posted_at IS NULL AND failed_at IS NULL"),
        ),
    )

    id: Mapped[int] = mapped_column(BigInteger, Identity(), primary_key=True)
    notice_id: Mapped[int] = mapped_column(
        BigInteger,
        ForeignKey(f"{SCHEMA}.factory_intake_notices.id", ondelete="CASCADE"),
    )
    channel_identity: Mapped[str] = mapped_column(Text)
    channel: Mapped[str] = mapped_column(Text)
    payload: Mapped[dict[str, Any]] = mapped_column(JSONB)
    attempts: Mapped[int] = mapped_column(default=0, server_default="0")
    not_before: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), default=None)
    lease_owner: Mapped[str | None] = mapped_column(Text, default=None)
    lease_expires_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), default=None)
    posted_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), default=None)
    posted_ref: Mapped[str | None] = mapped_column(Text, default=None)
    failed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), default=None)
    last_error: Mapped[str | None] = mapped_column(Text, default=None)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())


class FactorySlackPublicRefusalPost(Base):
    """A public refusal carries no issue identity or intake text."""

    __tablename__ = "factory_slack_public_refusal_posts"
    __table_args__ = (
        CheckConstraint("payload = '{}'::jsonb", name="factory_slack_public_refusals_payload_ck"),
        UniqueConstraint("notice_id", name="factory_slack_public_refusal_posts_notice_key"),
        Index(
            "ix_factory_slack_public_refusal_posts_owed",
            "created_at",
            "id",
            postgresql_where=text("posted_at IS NULL AND failed_at IS NULL"),
        ),
    )

    id: Mapped[int] = mapped_column(BigInteger, Identity(), primary_key=True)
    notice_id: Mapped[int] = mapped_column(
        BigInteger,
        ForeignKey(f"{SCHEMA}.factory_intake_notices.id", ondelete="CASCADE"),
    )
    channel_identity: Mapped[str] = mapped_column(Text)
    channel: Mapped[str] = mapped_column(Text)
    payload: Mapped[dict[str, Any]] = mapped_column(JSONB)
    attempts: Mapped[int] = mapped_column(default=0, server_default="0")
    not_before: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), default=None)
    lease_owner: Mapped[str | None] = mapped_column(Text, default=None)
    lease_expires_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), default=None)
    posted_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), default=None)
    posted_ref: Mapped[str | None] = mapped_column(Text, default=None)
    failed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), default=None)
    last_error: Mapped[str | None] = mapped_column(Text, default=None)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())


class FactoryGrantNotice(Base):
    """One Slack DM owed when a personal Claude plan is rejected (#5720).

    One row per tenant principal and enrollment generation, inserted while that
    enrollment is still active at the WorkItem's generation. ``recipient`` is
    the owner's Slack user id at insert, null when no single link or binding
    could be resolved then. Delivery reads the active link again and does not
    post to this snapshot. The lease, attempt and acknowledgment columns match
    ``factory_slack_posts``. The payload holds the issue key, title, issue URL
    and reconnect URL, and never a token, generation or Secret name.
    """

    __tablename__ = "factory_grant_notices"
    __table_args__ = (
        CheckConstraint("generation >= 1", name="factory_grant_notices_generation_ck"),
        CheckConstraint(
            "recipient IS NULL OR channel_identity IS NOT NULL",
            name="factory_grant_notices_recipient_ck",
        ),
        ForeignKeyConstraint(
            ["tenant_id", "principal_id"],
            [f"{SCHEMA}.principals.tenant_id", f"{SCHEMA}.principals.id"],
            name="factory_grant_notices_principal_fkey",
        ),
        UniqueConstraint(
            "tenant_id",
            "principal_id",
            "generation",
            name="factory_grant_notices_principal_generation_key",
        ),
        Index(
            "ix_factory_grant_notices_owed",
            "created_at",
            "id",
            postgresql_where=text("posted_at IS NULL AND failed_at IS NULL"),
        ),
    )

    id: Mapped[int] = mapped_column(BigInteger, Identity(), primary_key=True)
    tenant_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True))
    principal_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True))
    generation: Mapped[int] = mapped_column(BigInteger)
    channel_identity: Mapped[str | None] = mapped_column(Text, default=None)
    recipient: Mapped[str | None] = mapped_column(Text, default=None)
    payload: Mapped[dict[str, Any]] = mapped_column(JSONB)
    attempts: Mapped[int] = mapped_column(default=0, server_default="0")
    not_before: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), default=None)
    lease_owner: Mapped[str | None] = mapped_column(Text, default=None)
    lease_expires_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), default=None)
    posted_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), default=None)
    posted_ref: Mapped[str | None] = mapped_column(Text, default=None)
    failed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), default=None)
    last_error: Mapped[str | None] = mapped_column(Text, default=None)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())


class ExecutionRequestModelUsage(Base):
    """Token usage of one model in one turn of a request, with its estimate (#3223).

    Cost, price source, and price time are all NULL or all set: an unpriced
    model keeps its tokens with no estimate.
    """

    __tablename__ = "execution_request_model_usage"
    __table_args__ = (
        CheckConstraint(
            "role IN ('implementer', 'reviewer')",
            name="execution_request_model_usage_role_ck",
        ),
        CheckConstraint(
            "input_tokens >= 0 AND cached_input_tokens >= 0 "
            "AND cache_write_tokens >= 0 AND output_tokens >= 0",
            name="execution_request_model_usage_tokens_ck",
        ),
        CheckConstraint(
            "(estimated_cost_usd IS NULL AND price_source IS NULL AND price_as_of IS NULL) "
            "OR (estimated_cost_usd IS NOT NULL AND estimated_cost_usd >= 0 "
            "AND price_source IS NOT NULL AND price_as_of IS NOT NULL)",
            name="execution_request_model_usage_price_ck",
        ),
        UniqueConstraint(
            "execution_request_id",
            "turn_id",
            "model",
            "role",
            name="execution_request_model_usage_turn_model_role_key",
        ),
    )

    id: Mapped[int] = mapped_column(BigInteger, Identity(), primary_key=True)
    execution_request_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey(f"{SCHEMA}.execution_requests.id", ondelete="CASCADE"),
    )
    turn_id: Mapped[str] = mapped_column(Text)
    model: Mapped[str] = mapped_column(Text)
    role: Mapped[str] = mapped_column(Text)
    input_tokens: Mapped[int] = mapped_column(BigInteger)
    cached_input_tokens: Mapped[int] = mapped_column(BigInteger)
    cache_write_tokens: Mapped[int] = mapped_column(BigInteger)
    output_tokens: Mapped[int] = mapped_column(BigInteger)
    estimated_cost_usd: Mapped[Decimal | None] = mapped_column(Numeric(14, 6), default=None)
    price_source: Mapped[str | None] = mapped_column(Text, default=None)
    price_as_of: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), default=None)
    recorded_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.clock_timestamp()
    )


class PublicationReviewReservation(Base):
    """One review origin's claim on the existing publication revision writer."""

    __tablename__ = "publication_review_reservations"
    __table_args__ = (
        CheckConstraint(
            "status IN ('reserved', 'consumed', 'cancelled')",
            name="publication_review_reservations_status_ck",
        ),
        CheckConstraint(
            "version >= 1 AND revision_number >= 1 AND lineage_version >= 1",
            name="publication_review_reservations_versions_ck",
        ),
        Index(
            "uq_reserved_review_per_lineage",
            "lineage_id",
            unique=True,
            postgresql_where=text("status = 'reserved'"),
        ),
    )

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    origin_key: Mapped[str] = mapped_column(unique=True)
    lineage_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey(f"{SCHEMA}.thread_publication_lineages.id", ondelete="CASCADE"),
        index=True,
    )
    lineage_version: Mapped[int]
    expected_head_sha: Mapped[str]
    revision_number: Mapped[int]
    binding_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True))
    binding_generation: Mapped[int]
    status: Mapped[str] = mapped_column(default="reserved", server_default="reserved")
    version: Mapped[int] = mapped_column(default=1, server_default="1")
    created_at: Mapped[datetime] = mapped_column(server_default=func.now())
    updated_at: Mapped[datetime] = mapped_column(server_default=func.now(), onupdate=func.now())


class GitHubReviewDelivery(Base):
    """One authenticated webhook receipt, including ignored actions and aliases."""

    __tablename__ = "github_review_deliveries"
    __table_args__ = (
        CheckConstraint(
            "status IN ('pending','accepted','ignored','rejected','retryable')",
            name="github_review_deliveries_status_ck",
        ),
        CheckConstraint(
            "version >= 1 AND replay_conflicts >= 0",
            name="github_review_deliveries_version_ck",
        ),
        CheckConstraint(
            "length(body_sha256) = 64",
            name="github_review_deliveries_digest_ck",
        ),
        CheckConstraint(
            "status IN ('pending','accepted') OR reason IS NOT NULL",
            name="github_review_deliveries_reason_ck",
        ),
    )

    delivery_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True)
    event_kind: Mapped[str]
    action: Mapped[str]
    body_sha256: Mapped[str]
    repository_id: Mapped[int | None] = mapped_column(BigInteger, default=None)
    installation_id: Mapped[int | None] = mapped_column(BigInteger, default=None)
    pr_number: Mapped[int | None] = mapped_column(default=None)
    source_object_id: Mapped[int | None] = mapped_column(BigInteger, default=None)
    sender_id: Mapped[int | None] = mapped_column(BigInteger, default=None)
    sender_type: Mapped[str]
    sender_login: Mapped[str | None] = mapped_column(default=None)
    author_association: Mapped[str]
    event_id: Mapped[str | None] = mapped_column(
        ForeignKey(f"{SCHEMA}.github_review_feedback.event_id", ondelete="SET NULL"),
        default=None,
    )
    status: Mapped[str] = mapped_column(default="pending", server_default="pending")
    reason: Mapped[str | None] = mapped_column(default=None)
    version: Mapped[int] = mapped_column(default=1, server_default="1")
    replay_conflicts: Mapped[int] = mapped_column(default=0, server_default="0")
    created_at: Mapped[datetime] = mapped_column(server_default=func.now())
    updated_at: Mapped[datetime] = mapped_column(
        server_default=func.now(), onupdate=func.now()
    )


class GitHubReviewFeedback(Base):
    """One immutable human feedback identity and its durable enqueue receipt."""

    __tablename__ = "github_review_feedback"
    __table_args__ = (
        CheckConstraint(
            "status IN ('waiting', 'queued', 'reserved', 'settled', 'refused', 'dead_lettered')",
            name="github_review_feedback_status_ck",
        ),
        CheckConstraint("version >= 1", name="github_review_feedback_version_ck"),
        CheckConstraint(
            "enqueue_attempts >= 0", name="github_review_feedback_attempts_ck"
        ),
        CheckConstraint(
            "notice_scan_page >= 1", name="github_review_feedback_notice_scan_page_ck"
        ),
        Index("ix_github_review_feedback_pending", "status", "created_at"),
    )

    event_id: Mapped[str] = mapped_column(primary_key=True)
    delivery_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), unique=True)
    # Keep the semantic tombstone if an operator deletes the old binding or
    # lineage. Recreating one cannot make an old comment executable again.
    lineage_id: Mapped[uuid.UUID | None] = mapped_column(
        ForeignKey(f"{SCHEMA}.thread_publication_lineages.id", ondelete="SET NULL")
    )
    binding_id: Mapped[uuid.UUID | None] = mapped_column(
        ForeignKey(f"{SCHEMA}.agent_channels.id", ondelete="SET NULL")
    )
    binding_generation: Mapped[int]
    agent_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True))
    lineage_version: Mapped[int]
    reservation_id: Mapped[uuid.UUID | None] = mapped_column(
        ForeignKey(
            f"{SCHEMA}.publication_review_reservations.id", ondelete="SET NULL"
        ),
        default=None,
    )
    # Only normalized, bounded feedback and a credential-free QueuedTurn; never
    # the unfiltered webhook body, headers, or a GitHub credential.
    feedback: Mapped[dict[str, Any]] = mapped_column(JSONB)
    turn: Mapped[dict[str, Any]] = mapped_column(JSONB)
    traceparent: Mapped[str | None] = mapped_column(default=None)
    status: Mapped[str] = mapped_column(default="waiting", server_default="waiting")
    version: Mapped[int] = mapped_column(default=1, server_default="1")
    enqueue_attempts: Mapped[int] = mapped_column(default=0, server_default="0")
    quota_taken: Mapped[bool] = mapped_column(default=False, server_default="false")
    next_attempt_at: Mapped[datetime | None] = mapped_column(default=None)
    error_code: Mapped[str | None] = mapped_column(default=None)
    stream_id: Mapped[str | None] = mapped_column(default=None)
    created_at: Mapped[datetime] = mapped_column(server_default=func.now())
    queued_at: Mapped[datetime | None] = mapped_column(default=None)
    terminal_scan_cursor: Mapped[str | None] = mapped_column(default=None)
    notice_marker: Mapped[uuid.UUID | None] = mapped_column(UUID(as_uuid=True), default=None)
    notice_scan_page: Mapped[int] = mapped_column(default=1, server_default="1")


class Publication(Base):
    """Private patch state settled by the platform publication reconciler."""

    __tablename__ = "publications"
    __table_args__ = (
        CheckConstraint(
            "status NOT IN ('pending', 'approved', 'launching', 'running') "
            "OR lineage_id IS NOT NULL",
            name="publications_active_lineage_ck",
        ),
        Index("ix_publications_status_lease", "status", "lease_expires_at"),
        Index("ix_publications_deployment_id", "deployment_id"),
        Index(
            "uq_publications_lineage_revision",
            "lineage_id",
            "revision_number",
            unique=True,
        ),
        Index(
            "uq_active_publication_per_lineage",
            "lineage_id",
            unique=True,
            postgresql_where=text("status IN ('pending', 'approved', 'launching', 'running')"),
        ),
        Index(
            "ix_publications_approval_card_delivery",
            "approval_card_reported_at",
            "approval_card_delivery_dead_lettered_at",
            "approval_card_lease_expires_at",
        ),
        Index(
            "ix_publications_resource_cleanup",
            "resource_cleanup_completed_at",
            "resource_cleanup_lease_expires_at",
        ),
        Index(
            "ix_publications_result_delivery",
            "result_reported_at",
            "result_delivery_dead_lettered_at",
            "lease_expires_at",
        ),
        CheckConstraint(
            "branch_prefix IS NULL OR ("
            "char_length(branch_prefix) BETWEEN 2 AND 64 "
            "AND branch_prefix ~ '^[A-Za-z0-9][A-Za-z0-9._-]{0,62}/$' "
            "AND branch_prefix NOT LIKE '%..%' "
            "AND branch_prefix NOT LIKE '%.lock/' "
            "AND branch_prefix NOT LIKE '%./')",
            name="publications_branch_prefix_ck",
        ),
        CheckConstraint(
            "array_position(adoptable_revision_ids, NULL) IS NULL "
            "AND NOT (id = ANY(adoptable_revision_ids))",
            name="publications_adoptable_revision_ids_ck",
        ),
        CheckConstraint(
            "publication_mode IS NULL OR (publication_mode = 'base_conflict_merge' "
            "AND expected_prior_head IS NOT NULL AND base_sha <> expected_prior_head "
            "AND revision_number IS NOT NULL AND revision_number > 1 "
            "AND CASE WHEN patch_bytes IS NULL THEN status IN "
            "('succeeded', 'failed', 'denied', 'expired') ELSE octet_length(patch_bytes) > 0 END)",
            name="publications_conflict_mode_ck",
        ),
        CheckConstraint(
            "expected_merge_sha IS NULL OR (publication_mode IS NOT DISTINCT FROM "
            "'base_conflict_merge' AND expected_merge_sha ~ '^[0-9a-f]{40,64}$' "
            "AND expected_merge_sha <> expected_prior_head AND expected_merge_sha <> base_sha)",
            name="publications_expected_merge_sha_ck",
        ),
    )

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    approval_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey(f"{SCHEMA}.approvals.id", ondelete="CASCADE"),
        unique=True,
    )
    deployment_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey(f"{SCHEMA}.deployments.id", ondelete="CASCADE")
    )
    # Private authorization/history snapshot. New writers derive this from the
    # reply tuple; NULL denotes a successful pre-scoping row whose Approval
    # conversation remains the only honest historical identity.
    workspace_conversation_id: Mapped[str | None] = mapped_column(default=None)
    lineage_id: Mapped[uuid.UUID | None] = mapped_column(
        ForeignKey(f"{SCHEMA}.thread_publication_lineages.id", ondelete="SET NULL"),
        default=None,
    )
    execution_request_id: Mapped[uuid.UUID | None] = mapped_column(
        ForeignKey(f"{SCHEMA}.execution_requests.id", ondelete="SET NULL"),
        default=None,
    )
    revision_number: Mapped[int | None] = mapped_column(default=None)
    expected_prior_head: Mapped[str | None] = mapped_column(default=None)
    publication_mode: Mapped[str | None] = mapped_column(Text, default=None)
    expected_merge_sha: Mapped[str | None] = mapped_column(Text, default=None)
    # The earlier failed revisions of this lineage whose pushed commit this
    # publication may adopt instead of pushing its own (migration 0175, #5429).
    # Computed once at creation; non-empty only for a publication recovery
    # request's publication. A trigger refuses any update.
    adoptable_revision_ids: Mapped[list[uuid.UUID]] = mapped_column(
        ARRAY(UUID(as_uuid=True)), default=list, server_default=text("'{}'::uuid[]")
    )
    repo_full_name: Mapped[str]
    status: Mapped[str] = mapped_column(server_default="pending")
    # Snapshotted from the agent policy at creation. Human policy stores false
    # and NULL. The worker enforces these bounds and does not reread the agent.
    open_as_draft: Mapped[bool] = mapped_column(default=False, server_default="false")
    branch_prefix: Mapped[str | None] = mapped_column(default=None)
    version: Mapped[int] = mapped_column(server_default="1", default=1)
    base_sha: Mapped[str]
    # Deliberately excluded from every public DTO. Terminal retention clears
    # these bytes while preserving the audit/result metadata.
    patch_bytes: Mapped[bytes | None] = mapped_column(LargeBinary, default=None)
    changed_paths: Mapped[list[str]] = mapped_column(JSONB)
    observed_title_sha256: Mapped[str | None] = mapped_column(default=None)
    observed_body_sha256: Mapped[str | None] = mapped_column(default=None)
    metadata_updated_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), default=None
    )
    title: Mapped[str]
    body: Mapped[str] = mapped_column(Text)
    reply_kind: Mapped[str]
    reply_channel: Mapped[str]
    reply_placeholder: Mapped[str | None] = mapped_column(default=None)
    reply_endpoint: Mapped[str | None] = mapped_column(default=None)
    reply_adapter: Mapped[str | None] = mapped_column(default=None)
    reply_identity: Mapped[str | None] = mapped_column(default=None)
    # Durable initial approval-card outbox. Its lease/version are separate from
    # publication mutation, while claim_next gates Job creation on delivery so
    # even an immediate CLI approval cannot race ahead of the required card.
    approval_card_reported_at: Mapped[datetime | None] = mapped_column(default=None)
    approval_card_delivery_started_at: Mapped[datetime | None] = mapped_column(default=None)
    approval_card_delivery_attempts: Mapped[int] = mapped_column(server_default="0", default=0)
    approval_card_version: Mapped[int] = mapped_column(server_default="1", default=1)
    approval_card_delivery_error: Mapped[str | None] = mapped_column(Text, default=None)
    approval_card_delivery_dead_lettered_at: Mapped[datetime | None] = mapped_column(default=None)
    approval_card_lease_owner: Mapped[str | None] = mapped_column(default=None)
    approval_card_lease_expires_at: Mapped[datetime | None] = mapped_column(default=None)
    # Resource cleanup is an unbounded durable obligation, separate from the
    # bounded human-facing result outbox. A Slack outage can dead-letter its
    # report; credentials and publication resources can never be abandoned.
    resource_cleanup_completed_at: Mapped[datetime | None] = mapped_column(default=None)
    resource_cleanup_error: Mapped[str | None] = mapped_column(Text, default=None)
    resource_cleanup_version: Mapped[int] = mapped_column(server_default="1", default=1)
    resource_cleanup_lease_owner: Mapped[str | None] = mapped_column(default=None)
    resource_cleanup_lease_expires_at: Mapped[datetime | None] = mapped_column(default=None)
    lease_owner: Mapped[str | None] = mapped_column(default=None)
    lease_expires_at: Mapped[datetime | None] = mapped_column(default=None)
    result_url: Mapped[str | None] = mapped_column(default=None)
    error: Mapped[str | None] = mapped_column(Text, default=None)
    # Terminalization and credential/resource cleanup happen before reply
    # delivery. These fields form the durable result outbox so a transient
    # adapter failure cannot resurrect publication work or retain patch bytes.
    result_reported_at: Mapped[datetime | None] = mapped_column(default=None)
    # A terminal publication does not release its thread fence until the
    # platform-authored outcome is durable in the transcript the next sandbox
    # rehydrates. Result delivery to Slack is a separate, independently retrying
    # obligation and must not stand in for this acknowledgment.
    outcome_history_ready_at: Mapped[datetime | None] = mapped_column(default=None)
    result_delivery_attempts: Mapped[int] = mapped_column(server_default="0", default=0)
    result_delivery_error: Mapped[str | None] = mapped_column(Text, default=None)
    result_delivery_dead_lettered_at: Mapped[datetime | None] = mapped_column(default=None)
    reconcile_attempts: Mapped[int] = mapped_column(server_default="0", default=0)
    reconcile_dead_lettered_at: Mapped[datetime | None] = mapped_column(default=None)
    created_at: Mapped[datetime] = mapped_column(server_default=func.now())
    updated_at: Mapped[datetime] = mapped_column(server_default=func.now(), onupdate=func.now())
    terminal_at: Mapped[datetime | None] = mapped_column(default=None)

    approval: Mapped[Approval] = relationship(back_populates="publication")
    lineage: Mapped[ThreadPublicationLineage | None] = relationship(back_populates="publications")

    @property
    def lineage_base_sha(self) -> str | None:
        return self.lineage.base_sha if self.lineage is not None else None

    @property
    def lineage_head_sha(self) -> str | None:
        return self.lineage.head_sha if self.lineage is not None else None

    @property
    def lineage_state(self) -> str | None:
        return self.lineage.status if self.lineage is not None else None

    @property
    def lineage_version(self) -> int | None:
        return self.lineage.version if self.lineage is not None else None

    @property
    def branch(self) -> str | None:
        return self.lineage.branch if self.lineage is not None else None

    @property
    def pr_number(self) -> int | None:
        return self.lineage.pr_number if self.lineage is not None else None

    @property
    def pr_url(self) -> str | None:
        return self.lineage.pr_url if self.lineage is not None else None


UI_EVIDENCE_STATUSES = (
    "receiving",
    "ready",
    "publishing",
    "published",
    "unsupported",
    "failed",
    "superseded",
    "abandoned",
)
UI_EVIDENCE_TERMINAL = frozenset({"published", "unsupported", "failed", "superseded", "abandoned"})


def _sql_column_in(column: str, values: tuple[str, ...]) -> str:
    return f"{column} IN ({', '.join(repr(value) for value in values)})"


class PublicationUiEvidence(Base):
    """Optional UI evidence one publication's worker uploaded (migration 0146).

    It is bonus evidence: nothing here is read by the code publication path.
    The image bytes in `PublicationUiEvidenceImage.content` are cleared once
    the row is terminal, as ``publications.patch_bytes`` is.
    """

    __tablename__ = "publication_ui_evidence"
    __table_args__ = (
        CheckConstraint(
            _sql_column_in("status", UI_EVIDENCE_STATUSES), name="publication_ui_evidence_status_ck"
        ),
        CheckConstraint(
            _sql_column_in("manifest_state", ("valid", "invalid")),
            name="publication_ui_evidence_manifest_state_ck",
        ),
        CheckConstraint(
            "manifest_status IS NULL OR "
            + _sql_column_in("manifest_status", ("complete", "partial", "skipped", "failed")),
            name="publication_ui_evidence_manifest_status_ck",
        ),
        CheckConstraint(
            "total_bytes >= 0 AND total_bytes <= 104857600",
            name="publication_ui_evidence_total_bytes_ck",
        ),
        CheckConstraint(
            "version >= 1 AND attempts >= 0", name="publication_ui_evidence_version_ck"
        ),
        Index("ix_publication_ui_evidence_status_lease", "status", "lease_expires_at"),
        Index("ix_publication_ui_evidence_lineage_id", "lineage_id"),
    )

    publication_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey(f"{SCHEMA}.publications.id", ondelete="CASCADE"), primary_key=True
    )
    lineage_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey(f"{SCHEMA}.thread_publication_lineages.id", ondelete="CASCADE")
    )
    status: Mapped[str] = mapped_column(Text)
    index_sha256: Mapped[str] = mapped_column(Text)
    manifest_state: Mapped[str] = mapped_column(Text)
    manifest_refusal: Mapped[str | None] = mapped_column(Text, default=None)
    manifest_status: Mapped[str | None] = mapped_column(Text, default=None)
    reason: Mapped[str | None] = mapped_column(Text, default=None)
    base_sha: Mapped[str] = mapped_column(Text)
    manifest_base_sha: Mapped[str | None] = mapped_column(Text, default=None)
    manifest_head_sha: Mapped[str | None] = mapped_column(Text, default=None)
    manifest_candidate_tree: Mapped[str | None] = mapped_column(Text, default=None)
    candidate_tree: Mapped[str | None] = mapped_column(Text, default=None)
    head_tree: Mapped[str | None] = mapped_column(Text, default=None)
    candidate_dirty: Mapped[bool | None] = mapped_column(default=None)
    warnings: Mapped[list[str]] = mapped_column(JSONB, default=list, server_default="[]")
    total_bytes: Mapped[int] = mapped_column(BigInteger, default=0, server_default="0")
    upload_deadline_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    publish_deadline_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), default=None
    )
    lease_owner: Mapped[str | None] = mapped_column(Text, default=None)
    lease_expires_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), default=None)
    attempts: Mapped[int] = mapped_column(default=0, server_default="0")
    outcome: Mapped[str | None] = mapped_column(Text, default=None)
    error: Mapped[str | None] = mapped_column(Text, default=None)
    evidence_commit_sha: Mapped[str | None] = mapped_column(Text, default=None)
    comment_written_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), default=None
    )
    version: Mapped[int] = mapped_column(default=1, server_default="1")
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), onupdate=func.now()
    )
    terminal_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), default=None)


class PublicationUiEvidenceImage(Base):
    """One manifest entry of a publication's UI evidence, with its stored bytes."""

    __tablename__ = "publication_ui_evidence_images"
    __table_args__ = (
        CheckConstraint("ordinal >= 0", name="publication_ui_evidence_images_ordinal_ck"),
        CheckConstraint("char_length(path) <= 512", name="publication_ui_evidence_images_path_ck"),
        CheckConstraint(
            "char_length(label) <= 200", name="publication_ui_evidence_images_label_ck"
        ),
        CheckConstraint(
            _sql_column_in("state", ("before", "after")),
            name="publication_ui_evidence_images_state_ck"
        ),
        CheckConstraint(
            "size_bytes IS NULL OR (size_bytes >= 0 AND size_bytes <= 10485760)",
            name="publication_ui_evidence_images_size_ck",
        ),
    )

    publication_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey(f"{SCHEMA}.publication_ui_evidence.publication_id", ondelete="CASCADE"),
        primary_key=True,
    )
    ordinal: Mapped[int] = mapped_column(primary_key=True)
    # A refused entry whose manifest path or label was ill-typed stores "".
    path: Mapped[str] = mapped_column(Text)
    label: Mapped[str] = mapped_column(Text)
    # Null only on a refused entry whose manifest state was ill-typed.
    state: Mapped[str | None] = mapped_column(Text, default=None)
    size_bytes: Mapped[int | None] = mapped_column(BigInteger, default=None)
    sha256: Mapped[str | None] = mapped_column(Text, default=None)
    refusal: Mapped[str | None] = mapped_column(Text, default=None)
    bound: Mapped[bool]
    # Deliberately excluded from every DTO; cleared on every terminal transition.
    content: Mapped[bytes | None] = mapped_column(LargeBinary, default=None)
    stored_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), default=None)
    url: Mapped[str | None] = mapped_column(Text, default=None)


class PublicationLineageUiEvidence(Base):
    """The evidence comment and ref one lineage's pull request carries."""

    __tablename__ = "publication_lineage_ui_evidence"
    __table_args__ = (
        CheckConstraint(
            "comment_kind IS NULL OR "
            + _sql_column_in("comment_kind", ("evidence", "unsupported", "stale", "failed")),
            name="publication_lineage_ui_evidence_comment_kind_ck",
        ),
        CheckConstraint("version >= 1", name="publication_lineage_ui_evidence_version_ck"),
    )

    lineage_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey(f"{SCHEMA}.thread_publication_lineages.id", ondelete="CASCADE"),
        primary_key=True,
    )
    ref_commit_sha: Mapped[str | None] = mapped_column(Text, default=None)
    # True from just before a ref store until its commit is recorded or the ref
    # is deleted: a ref the code host may hold that cleanup must still delete.
    ref_pending: Mapped[bool] = mapped_column(default=False, server_default="false")
    comment_revision: Mapped[int | None] = mapped_column(default=None)
    # True from just before a comment post until it is recorded: a comment the
    # pull request may carry that a later revision's stale notice must replace.
    comment_pending: Mapped[bool] = mapped_column(default=False, server_default="false")
    comment_kind: Mapped[str | None] = mapped_column(Text, default=None)
    lease_owner: Mapped[str | None] = mapped_column(Text, default=None)
    lease_expires_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), default=None)
    version: Mapped[int] = mapped_column(default=1, server_default="1")
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), onupdate=func.now()
    )


class CredentialRedemptionAuditEntry(Base):
    """Credential-boundary audit containing names and outcomes, never material."""

    __tablename__ = "credential_redemption_audit_entries"

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    purpose: Mapped[str]
    outcome: Mapped[str]
    deployment_id: Mapped[uuid.UUID | None] = mapped_column(
        ForeignKey(f"{SCHEMA}.deployments.id", ondelete="SET NULL"),
        default=None,
    )
    publication_id: Mapped[uuid.UUID | None] = mapped_column(
        ForeignKey(f"{SCHEMA}.publications.id", ondelete="SET NULL"),
        default=None,
    )
    repo_full_name: Mapped[str | None] = mapped_column(default=None)
    detail: Mapped[str | None] = mapped_column(default=None)
    created_at: Mapped[datetime] = mapped_column(server_default=func.now())


class ApprovalAuditEntry(Base):
    """The platform audit log for approvals (#247, ADR-0010).

    One row per authorization-relevant event on an approval: a resolution that
    won, a denied attempt, an expiry. Each row snapshots WHO acted, from where,
    and the authorizer verdict that counted (or refused) them -- the answer to
    "who resolved, and why they counted" that a black-box approval cannot give.
    Append-only: rows are written by the resolve endpoint and never updated.
    """

    __tablename__ = "approval_audit_entries"
    __table_args__ = (
        CheckConstraint(
            "principal_kind IS NULL OR principal_kind IN "
            "('chat', 'console', 'operator', 'adapter', 'platform', 'test_driver')",
            name="approval_audit_principal_kind_ck",
        ),
    )

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    approval_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey(f"{SCHEMA}.approvals.id", ondelete="CASCADE"), index=True
    )
    # What happened: resolved / denied / race_lost / expired / reraise_refused
    # (a re-raise of this rejected approval refused, #2885).
    action: Mapped[str]
    actor: Mapped[str]
    actor_channel: Mapped[str | None] = mapped_column(default=None)
    # The proof attached to this actor (ADR-0106). Historical and system rows
    # honestly retain NULL/false rather than being retro-labeled.
    principal_kind: Mapped[str | None] = mapped_column(default=None)
    authenticated: Mapped[bool] = mapped_column(server_default="false", default=False)
    # The adapter that transported an `adapter` principal's decision (ADR-0154);
    # `actor` is then the sender it authenticated. NULL for every other kind.
    principal_subject: Mapped[str | None] = mapped_column(default=None)
    # The decision the actor attempted (approved/rejected).
    decision: Mapped[str]
    # The authorizer snapshot: which implementation decided, its verdict, and
    # its stated reason at the time of the attempt.
    # Null when no legacy approver set was evaluated (IdP team-only decision).
    authorizer: Mapped[str | None] = mapped_column(default=None)
    authorized: Mapped[bool]
    reason: Mapped[str | None] = mapped_column(default=None)
    # The membership facts the authorizer decided on (#420): the group ID and
    # the actor's verdict, the allowlist that counted, or the channels compared.
    # Nullable because writers that make no membership decision (the expiry
    # sweeper) must leave it NULL rather than fabricate one, and because rows
    # written before this column existed have none.
    evidence: Mapped[dict[str, Any] | None] = mapped_column(JSONB, default=None)
    team_id: Mapped[uuid.UUID | None] = mapped_column(UUID(as_uuid=True), default=None)
    team_epoch: Mapped[int | None] = mapped_column(Integer, default=None)
    team_digest: Mapped[str | None] = mapped_column(default=None)
    created_at: Mapped[datetime] = mapped_column(server_default=func.now())


# @spec AUTOMATED-REMEDIATION-14 (executor amendment E1): the closed sets the
# ledger checks enforce. ``authority_kind`` names what permitted a
# platform-executed call; ``actor_kind`` who acted; the outcome is written by
# verification. Revision 0089 carries the same literals.
AUTHORITY_KINDS: tuple[str, ...] = (
    "undo_ruling",
    "capability_probe",
    "policy",
    "approval",
    "qualification",
)
ACTOR_KINDS: tuple[str, ...] = ("model_turn", "policy", "approval", "undo_ruling")
VERIFICATION_OUTCOMES: tuple[str, ...] = (
    "verified",
    "not-recovered",
    "verifier-unavailable",
    "superseded",
)


class AgentAction(Base):
    """One thing an agent did to the world, and what it takes to put it back.

    Curie already classified every tool absent from a harness-declared read-only
    allowlist as side-effecting and reduced the whole stream to one boolean, for
    one purpose: refusing to auto-retry. This is that same classification
    recorded rather than reduced (ADR-0117).

    Shaped after ``Approval`` because the needs are the same ones that table
    already answers: routing by conversation, a lifecycle resolved once, and an
    audit trail beside it. ``dedupe_key`` (the triggering event id and the call
    id) makes record creation idempotent under at-least-once redelivery, exactly
    as it does there.

    One CALL is one row. The ACI emits an opening frame when the call is made and
    a closing frame when its result arrives, joined on ``call_id``; the second
    completes this row rather than minting another.
    """

    __tablename__ = "agent_actions"
    __table_args__ = (
        # @spec ACTION-EXECUTOR-2: the target of the composite key that binds an
        # execution to its subject action's agent. ``id`` alone is already
        # unique, so this adds no restriction on the ledger itself.
        UniqueConstraint("id", "agent_id", name="uq_agent_actions_id_agent_id"),
        # @spec AUTOMATED-REMEDIATION-14: closed domains, as database checks.
        CheckConstraint(
            f"authority_kind IS NULL OR authority_kind IN ({_sql_values(AUTHORITY_KINDS)})",
            name="agent_actions_authority_kind_ck",
        ),
        CheckConstraint(
            f"actor_kind IS NULL OR actor_kind IN ({_sql_values(ACTOR_KINDS)})",
            name="agent_actions_actor_kind_ck",
        ),
        CheckConstraint(
            "verification_outcome IS NULL OR verification_outcome IN "
            f"({_sql_values(VERIFICATION_OUTCOMES)})",
            name="agent_actions_verification_outcome_ck",
        ),
    )

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    # Nullable for the same reason ``Approval.agent_id`` is: a run without a
    # deployment binding still acts on the world and still owes a record.
    agent_id: Mapped[uuid.UUID | None] = mapped_column(
        ForeignKey(f"{SCHEMA}.agents.id", ondelete="CASCADE"),
        index=True,
        default=None,
    )
    conversation_id: Mapped[str] = mapped_column(index=True)
    # The harness's own id for the call, carried on both ACI frames. The join
    # key, not a display value.
    call_id: Mapped[str]
    tool: Mapped[str]
    # What the call was made with, and what the tool answered. ``result`` is
    # present only for a structured reply: a connector that answers in prose has
    # none, because guessing structure out of a sentence is how a restore ends up
    # acting on a guess.
    arguments: Mapped[dict[str, Any] | None] = mapped_column(JSONB, default=None)
    result: Mapped[dict[str, Any] | None] = mapped_column(JSONB, default=None)
    # The state the connector read immediately before it wrote, and the resource
    # it wrote to. These two are what a restore replays; without either, there is
    # nothing to put back or nowhere to put it.
    prior_state: Mapped[dict[str, Any] | None] = mapped_column(JSONB, default=None)
    target: Mapped[dict[str, Any] | None] = mapped_column(JSONB, default=None)
    # What the call LEFT, reported by the same reply that reported what it read.
    # The world-moved check compares the live resource against this, never
    # against ``prior_state`` -- that is where the resource came from, not where
    # the action put it. It cannot be derived from ``arguments``: a PATCH's
    # result is not its request body, and deriving it is the mapping-DSL
    # approach ADR-0117 rejects.
    post_state: Mapped[dict[str, Any] | None] = mapped_column(JSONB, default=None)
    # The frame's human-readable note. On a record that is not undoable this is
    # the stated reason the receipt shows instead of a control.
    detail: Mapped[str | None] = mapped_column(default=None)
    # The approval that gated the call, when one did (ADR-0117 decision 3). NULL
    # means the tool was not gated, and an undo is then not gated either.
    #
    # Deliberately NOT a foreign key. This is the record of what authorization
    # the forward action required, and a sweeper deleting the approval row must
    # not silently downgrade a gated action to an ungated one. An id whose
    # approval can no longer be read fails closed at the undo instead.
    gate_approval_id: Mapped[uuid.UUID | None] = mapped_column(UUID(as_uuid=True), default=None)
    status: Mapped[str] = mapped_column(server_default=ActionStatus.pending, index=True)
    dedupe_key: Mapped[str] = mapped_column(unique=True)
    created_at: Mapped[datetime] = mapped_column(server_default=func.now())
    # When the closing frame arrived, and when a restore was performed. Both are
    # written by later slices; they live here because they are lifecycle of this
    # row, and a two-column migration later buys nothing.
    completed_at: Mapped[datetime | None] = mapped_column(default=None)
    # Written only when a restore execution is CONFIRMED (ACTION-EXECUTOR-11);
    # rows from before the executor may carry the ruling-time claim instead.
    undone_at: Mapped[datetime | None] = mapped_column(default=None)
    undone_by: Mapped[str | None] = mapped_column(default=None)
    # @spec ACTION-EXECUTOR-11: what a pinned, sealed restore needs beyond the
    # envelope in ``prior_state``. ``post_version`` is the opaque version the
    # call left, compared with ``observe_version`` before any restore;
    # ``connector`` and ``connector_digest`` pin the image the restore must run
    # under; ``authority_kind`` and ``authority_ref`` name what permitted a
    # platform-executed forward call (shared with #4068). All NULL on rows
    # written before the executor, which are therefore never undoable.
    post_version: Mapped[str | None] = mapped_column(Text, default=None)
    connector: Mapped[str | None] = mapped_column(Text, default=None)
    connector_digest: Mapped[str | None] = mapped_column(Text, default=None)
    authority_kind: Mapped[str | None] = mapped_column(Text, default=None)
    authority_ref: Mapped[str | None] = mapped_column(Text, default=None)
    # @spec AUTOMATED-REMEDIATION-14: a remediation's provenance and outcome.
    # ``delivery_event_id`` is the protected delivery the action was nominated
    # from and ``nomination_id`` the nomination (not a foreign key, like
    # ``gate_approval_id``: the record outlives the nomination row).
    # ``actor_kind`` says who acted: ``model_turn`` for a call a turn recorded,
    # ``policy`` or ``approval`` for a platform-executed remediation. All NULL
    # on rows written before revision 0089.
    delivery_event_id: Mapped[str | None] = mapped_column(String(256), default=None)
    nomination_id: Mapped[uuid.UUID | None] = mapped_column(UUID(as_uuid=True), default=None)
    verification_outcome: Mapped[str | None] = mapped_column(Text, default=None)
    verified_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), default=None)
    actor_kind: Mapped[str | None] = mapped_column(Text, default=None)

    def restore_record_refusal(self) -> str | None:
        """The ruling code for the first record ingredient missing, or None.

        @spec ACTION-EXECUTOR-11. The record-level half of ``undoable``,
        derived and never stored: not yet undone, succeeded, a valid sealed
        envelope in ``prior_state`` (ACTION-EXECUTOR-9), attributed to an agent,
        a ``post_version``, a ``target``, and a ``connector`` with its
        ``connector_digest``. A cleartext ``prior_state`` is history, not a
        snapshot, so a legacy row is ``refused_unsealed``. ``post_state`` is no
        longer read for a sealed record.

        The other half (no live restore, capability and key custody) needs the
        database and the in-force bundle. ``curie_api.action_undoable`` combines
        both and is the only place ``undoable`` and its refusal are answered.
        """

        if self.undone_at is not None:
            return "refused_already_undone"
        if self.status != ActionStatus.succeeded:
            return "refused_unsuccessful"
        # A record without a sealed snapshot holds nothing to restore under any
        # agent, so that is the most specific reason and comes first.
        if not is_sealed_envelope(self.prior_state):
            return "refused_unsealed"
        if self.agent_id is None:
            return "refused_no_agent"
        if not self.post_version:
            return "refused_unversioned"
        if self.target is None:
            return "refused_irreversible"
        if not self.connector or not self.connector_digest:
            return "refused_no_digest"
        return None

    @property
    def holds_restore_record(self) -> bool:
        """Whether every record-level ingredient is present (ACTION-EXECUTOR-11)."""

        return self.restore_record_refusal() is None


class ActionAuditEntry(Base):
    """The platform audit log for actions (ADR-0117), append-only.

    One row per authorization-relevant event on a recorded action: an undo that
    ran, an undo refused because the world had moved, an undo refused because the
    actor could not have permitted the forward change. A refusal is as much of a
    record as a restore -- more, since a refused undo leaves no trace anywhere
    else.
    """

    __tablename__ = "action_audit_entries"
    __table_args__ = (
        CheckConstraint(
            f"actor_kind IS NULL OR actor_kind IN ({_sql_values(ACTOR_KINDS)})",
            name="action_audit_entries_actor_kind_ck",
        ),
    )

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    action_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey(f"{SCHEMA}.agent_actions.id", ondelete="CASCADE"), index=True
    )
    # What happened: undone / refused_conflict / refused_unauthorized.
    action: Mapped[str]
    actor: Mapped[str]
    actor_channel: Mapped[str | None] = mapped_column(default=None)
    # The authorizer snapshot, as on an approval: which implementation decided,
    # its verdict, and its stated reason at the time of the attempt.
    authorizer: Mapped[str | None] = mapped_column(default=None)
    team_id: Mapped[uuid.UUID | None] = mapped_column(UUID(as_uuid=True), default=None)
    team_epoch: Mapped[int | None] = mapped_column(Integer, default=None)
    team_digest: Mapped[str | None] = mapped_column(default=None)
    authorized: Mapped[bool]
    reason: Mapped[str | None] = mapped_column(default=None)
    # For a conflict refusal, the two states that disagreed. Naming both is the
    # point: an operator has to see that their manual fix is what stopped it.
    evidence: Mapped[dict[str, Any] | None] = mapped_column(JSONB, default=None)
    created_at: Mapped[datetime] = mapped_column(server_default=func.now())
    # @spec AUTOMATED-REMEDIATION-14: who acted, from ``ACTOR_KINDS``. A policy
    # actor is ``policy`` with the policy reference as ``actor``, never an
    # empty human field. NULL on rows written before revision 0089.
    actor_kind: Mapped[str | None] = mapped_column(Text, default=None)


class ExecutionKind(enum.StrEnum):
    """What an action execution runs (ACTION-EXECUTOR-2)."""

    restore = "restore"
    forward = "forward"
    probe = "probe"
    # @spec AUTOMATED-REMEDIATION-12 (executor amendment E2): one remediation
    # sample, which never enters ``dispatched``.
    read = "read"


class ExecutionState(enum.StrEnum):
    """Lifecycle of one action execution (ACTION-EXECUTOR-17).

    ``refused`` is a provable non-write and releases the action; ``confirmed``,
    ``failed`` and ``indeterminate`` are terminal and may have written, so a
    restore in any state but ``refused`` holds its action.
    """

    requested = "requested"
    claimed = "claimed"
    dispatched = "dispatched"
    confirmed = "confirmed"
    failed = "failed"
    indeterminate = "indeterminate"
    refused = "refused"


def _sql_in(values: type[enum.StrEnum]) -> str:
    return ", ".join(f"'{member.value}'" for member in values)


class ActionExecution(Base):
    """One call the platform runs without a model (ACTION-EXECUTOR-2).

    @spec ACTION-EXECUTOR-2. A restore of a recorded action, a forward action
    whose authority its owner verified, or a read-only capability probe, each
    run under the target connector's own binding. Created only by the undo
    ruling, the forward creation function and the probe route
    (ACTION-EXECUTOR-1). ``idempotency_key`` is unique within one agent, so a
    replayed creation adopts that agent's existing row and no other's, and a
    composite key ties ``agent_id`` to the subject action's agent. At most one
    restore that is not ``refused`` may name one action, enforced by a partial
    unique index rather than a writer.
    ``outcome`` carries version strings, a key identifier and codes only, never
    an envelope, a state or a result.
    """

    __tablename__ = "action_executions"
    __table_args__ = (
        CheckConstraint(f"kind IN ({_sql_in(ExecutionKind)})", name="action_executions_kind_ck"),
        CheckConstraint(
            f"state IN ({_sql_in(ExecutionState)})", name="action_executions_state_ck"
        ),
        # @spec AUTOMATED-REMEDIATION-14 (executor amendment E1).
        CheckConstraint(
            f"authority_kind IN ({_sql_values(AUTHORITY_KINDS)})",
            name="action_executions_authority_kind_ck",
        ),
        # A replayed creation adopts the existing row on (agent_id, key), so one
        # agent's key can never adopt another agent's execution.
        UniqueConstraint(
            "agent_id", "idempotency_key", name="uq_action_executions_agent_idempotency_key"
        ),
        # An execution always runs under the agent whose action it concerns. An
        # action with no agent matches no pair, so it can never be a subject.
        ForeignKeyConstraint(
            ["subject_action_id", "agent_id"],
            [f"{SCHEMA}.agent_actions.id", f"{SCHEMA}.agent_actions.agent_id"],
            ondelete="CASCADE",
            name="fk_action_executions_subject_agent",
        ),
        Index(
            "uq_action_executions_live_restore",
            "subject_action_id",
            unique=True,
            postgresql_where=text("kind = 'restore' AND state <> 'refused'"),
        ),
    )

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    kind: Mapped[str] = mapped_column(Text)
    agent_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey(f"{SCHEMA}.agents.id", ondelete="CASCADE"), index=True
    )
    connector: Mapped[str] = mapped_column(Text)
    # The upstream tool name; ``restore`` for a restore, NULL for a probe.
    tool: Mapped[str | None] = mapped_column(Text, default=None)
    # Restore: the action put back. Forward: the record created at dispatch.
    subject_action_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True), default=None
    )
    arguments_sha256: Mapped[str | None] = mapped_column(Text, default=None)
    forward_arguments: Mapped[dict[str, Any] | None] = mapped_column(JSONB, default=None)
    connector_digest: Mapped[str] = mapped_column(Text)
    authority_kind: Mapped[str] = mapped_column(Text)
    authority_ref: Mapped[str] = mapped_column(Text)
    requested_by: Mapped[str | None] = mapped_column(Text, default=None)
    idempotency_key: Mapped[str] = mapped_column(Text)
    state: Mapped[str] = mapped_column(
        Text, server_default=ExecutionState.requested, index=True
    )
    refusal_code: Mapped[str | None] = mapped_column(Text, default=None)
    failure_code: Mapped[str | None] = mapped_column(Text, default=None)
    attempt: Mapped[int] = mapped_column(Integer, server_default="0", default=0)
    lease_owner: Mapped[str | None] = mapped_column(Text, default=None)
    lease_expires_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), default=None
    )
    dispatched_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), default=None)
    finished_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), default=None)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now()
    )
    outcome: Mapped[dict[str, Any] | None] = mapped_column(JSONB, default=None)
    # @spec AUTOMATED-REMEDIATION-12 (executor amendment E9): handed out only
    # once due; NULL is due.
    not_before: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), default=None)
    # A read's RFC 6901 pointer, bound by its producer with tool and arguments.
    pointer: Mapped[str | None] = mapped_column(Text, default=None)
    # A read's ``{"sample", "value"}`` as reported, or the API's ``skipped``.
    sample: Mapped[dict[str, Any] | None] = mapped_column(JSONB, default=None)


class ConnectorCapability(Base):
    """Whether one connector image can restore, as its probe observed it.

    @spec ACTION-EXECUTOR-13. Keyed on the agent, connector and image digest:
    a digest's tool list is a property of the image, so one probe answers for
    every action recorded under it, including actions recorded before the probe
    completed. Key custody depends on the version's declarations, not the image,
    and is deliberately not stored here (ACTION-EXECUTOR-16).
    """

    __tablename__ = "connector_capabilities"

    agent_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey(f"{SCHEMA}.agents.id", ondelete="CASCADE"), primary_key=True
    )
    connector: Mapped[str] = mapped_column(Text, primary_key=True)
    digest: Mapped[str] = mapped_column(Text, primary_key=True)
    restore_capable: Mapped[bool]
    observed_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now()
    )


class ChannelCanvasEdit(Base):
    """One agent edit of one canvas cell (ADR 0200), append and settle.

    The row is committed ``attempted`` before Slack is called, then settled
    ``applied`` or ``failed`` only when Slack's answer is definite. A row left
    ``attempted`` means the edit may have applied. ``before_text`` and
    ``after_text`` are never logged or rendered.
    """

    __tablename__ = "channel_canvas_edits"
    __table_args__ = (
        CheckConstraint(
            "status IN ('attempted', 'applied', 'failed')",
            name="channel_canvas_edits_status_ck",
        ),
        Index("ix_channel_canvas_edits_canvas_created", "canvas_id", "created_at"),
    )

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    agent_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey(f"{SCHEMA}.agents.id", ondelete="CASCADE"), index=True
    )
    deployment_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True))
    turn: Mapped[str] = mapped_column(Text)
    kind: Mapped[str] = mapped_column(Text)
    channel_address: Mapped[str] = mapped_column(Text)
    canvas_id: Mapped[str] = mapped_column(Text)
    section_id: Mapped[str] = mapped_column(Text)
    before_text: Mapped[str] = mapped_column(Text)
    after_text: Mapped[str] = mapped_column(Text)
    status: Mapped[str] = mapped_column(Text)
    error_code: Mapped[str | None] = mapped_column(Text, default=None)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now()
    )
    completed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), default=None)


class WorkflowStateEntry(Base):
    """Durable, agent-scoped key/value state (#23, first slice).

    Cross-turn business state (a pending-approvals map, a dedupe seen-set) has
    nowhere durable to live today: sandboxes do not survive suspend, so agents
    keep it in-process and lose it on restart. This is a small scoped store --
    namespace + key per agent, an arbitrary-JSON value, and a monotonic
    ``version`` for compare-and-set. Backed by Postgres JSONB (no new datastore).
    Exposing it to bundle code via an auto-mounted MCP server is a later slice;
    this lands the store and its HTTP API.
    """

    __tablename__ = "workflow_state_entries"
    __table_args__ = (
        UniqueConstraint(
            "agent_id",
            "binding_scope",
            "namespace",
            "key",
            name="uq_state_agent_scope_ns_key",
            postgresql_nulls_not_distinct=True,
        ),
    )

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    agent_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey(f"{SCHEMA}.agents.id", ondelete="CASCADE")
    )
    # NULL is one agent-wide shared identity: for general state when the owning
    # agent has `memory=True`, and for the reserved `memory` namespace's
    # agent-wide rows. The `transcript` namespace is not stored in this table at
    # all: it lives in `thread_transcripts` (ADR-0170), keyed by its own
    # `binding_scope`. The binding's own `"{kind}:{address}"` is the isolated identity
    # for general state when `memory=False` (#1525 follow-up). Minted into the
    # worker's `state.app`/`state` token per turn from the agent's CURRENT
    # `memory` value, never read back off this column -- the column only picks
    # which row a request lands on. The NULLS-NOT-DISTINCT unique key makes the
    # shared identity singular while distinct non-NULL scopes remain isolated.
    binding_scope: Mapped[str | None] = mapped_column(default=None)
    namespace: Mapped[str]
    key: Mapped[str]
    # Any JSON value: an object (a pending-approvals map), an array (a log
    # grown by append, #248), or a scalar. JSONB stores all of them.
    value: Mapped[Any] = mapped_column(JSONB)
    # Monotonic per-entry counter for compare-and-set: a put may pass the version
    # it last read, and the write is rejected if the stored version moved on.
    version: Mapped[int] = mapped_column(default=1)
    created_at: Mapped[datetime] = mapped_column(server_default=func.now())
    updated_at: Mapped[datetime] = mapped_column(server_default=func.now(), onupdate=func.now())



class ThreadTranscript(Base):
    """One thread's conversation transcript (ADR-0170, #3070).

    Moved out of ``workflow_state_entries``: that store caps a whole (agent,
    namespace), so every thread an agent ever ran shared one transcript budget
    and a busy factory agent stopped for good once it filled. A transcript is
    capped per thread here (``transcript_max_thread_bytes``) with no agent-wide
    cap, and it is deleted when its WorkItem reaches a terminal state or, for a
    thread with no WorkItem, once ``expires_at`` passes. The state API keeps
    serving it under ``/state/transcript/<thread_key>``.
    """

    __tablename__ = "thread_transcripts"
    __table_args__ = (
        UniqueConstraint(
            "agent_id",
            "binding_scope",
            "thread_key",
            name="uq_thread_transcripts_agent_scope_thread",
            postgresql_nulls_not_distinct=True,
        ),
        Index("ix_thread_transcripts_expires_at", "expires_at"),
    )

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    agent_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey(f"{SCHEMA}.agents.id", ondelete="CASCADE")
    )
    # Same partition key as ``WorkflowStateEntry.binding_scope``; NULL is the
    # agent-wide identity every runner transcript uses today.
    binding_scope: Mapped[str | None] = mapped_column(default=None)
    # The worker's scoped thread key, which is also ``WorkItem.conversation_id``.
    thread_key: Mapped[str]
    value: Mapped[Any] = mapped_column(JSONB)
    version: Mapped[int] = mapped_column(default=1)
    expires_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), default=None
    )
    created_at: Mapped[datetime] = mapped_column(server_default=func.now())
    updated_at: Mapped[datetime] = mapped_column(server_default=func.now(), onupdate=func.now())


class ThreadAttachmentRef(Base):
    """One file a thread's agent was given (ADR 0205, #4079).

    Keyed exactly like ``ThreadTranscript`` and removed with it
    (``curie_api.thread_attachments``). Only the worker writes it, through the
    internal routes. It records the channel's file id and the route it came
    from, never an endpoint, a URL or bytes. ``seq`` is the arrival order;
    ``disk_name`` is fixed when recorded and unique in the thread, so a path a
    notice named is the path on every later boot.
    """

    __tablename__ = "thread_attachment_refs"
    __table_args__ = (
        UniqueConstraint(
            "agent_id",
            "binding_scope",
            "thread_key",
            "event_id",
            "file_id",
            name="uq_thread_attachment_refs_event_file",
            postgresql_nulls_not_distinct=True,
        ),
        UniqueConstraint(
            "agent_id",
            "binding_scope",
            "thread_key",
            "disk_name",
            name="uq_thread_attachment_refs_disk_name",
            postgresql_nulls_not_distinct=True,
        ),
        Index(
            "ix_thread_attachment_refs_thread_seq",
            "agent_id",
            "binding_scope",
            "thread_key",
            "seq",
        ),
        Index("ix_thread_attachment_refs_expires_at", "expires_at"),
        # The orphan sweep runs on every transcript write, scoped to one agent.
        Index("ix_thread_attachment_refs_agent_expires_at", "agent_id", "expires_at"),
    )

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    seq: Mapped[int] = mapped_column(BigInteger, Identity(always=True))
    agent_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey(f"{SCHEMA}.agents.id", ondelete="CASCADE")
    )
    binding_scope: Mapped[str | None] = mapped_column(Text, default=None)
    thread_key: Mapped[str] = mapped_column(Text)
    event_id: Mapped[str] = mapped_column(Text)
    file_id: Mapped[str] = mapped_column(Text)
    ordinal: Mapped[int] = mapped_column(Integer)
    name: Mapped[str] = mapped_column(Text)
    disk_name: Mapped[str] = mapped_column(Text)
    mime_type: Mapped[str | None] = mapped_column(Text, default=None)
    size_bytes: Mapped[int | None] = mapped_column(BigInteger, default=None)
    sha256: Mapped[str] = mapped_column(Text)
    route_kind: Mapped[str] = mapped_column(Text)
    route_adapter: Mapped[str | None] = mapped_column(Text, default=None)
    route_identity: Mapped[str] = mapped_column(Text)
    expires_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now()
    )


class AttachmentCatalog(Base):
    """A transcript-lifetime incarnation, including catalogs with no files."""

    __tablename__ = "attachment_catalogs"
    __table_args__ = (
        UniqueConstraint("agent_id", "thread_key", name="uq_attachment_catalog_thread"),
        Index("ix_attachment_catalog_expiry", "agent_id", "expires_at"),
    )
    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    agent_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey(f"{SCHEMA}.agents.id", ondelete="CASCADE")
    )
    thread_key: Mapped[str] = mapped_column(Text)
    expires_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))


class AttachmentReference(Base):
    """An unfetched or verified reference in a thread catalog (ADR 0244).

    Keyed exactly like ``ThreadTranscript`` and removed with it
    (``curie_api.thread_attachments``). Only the worker writes it, through the
    internal routes. It records the channel's file id and the route it came
    from, never an endpoint, a URL or bytes. ``seq`` is the arrival order;
    ``disk_name`` is the stable public display basename, unique in the thread.
    The runner chooses its own local cache path after verified completion.
    """

    __tablename__ = "attachment_references"
    __table_args__ = (
        UniqueConstraint(
            "agent_id",
            "binding_scope",
            "thread_key",
            "event_id",
            "file_id",
            name="uq_attachment_references_event_file",
            postgresql_nulls_not_distinct=True,
        ),
        UniqueConstraint(
            "agent_id",
            "binding_scope",
            "thread_key",
            "disk_name",
            name="uq_attachment_references_disk_name",
            postgresql_nulls_not_distinct=True,
        ),
        Index(
            "ix_attachment_references_thread_seq",
            "agent_id",
            "binding_scope",
            "thread_key",
            "seq",
        ),
        Index("ix_attachment_references_expires_at", "expires_at"),
        # The orphan sweep runs on every transcript write, scoped to one agent.
        Index("ix_attachment_references_agent_expires_at", "agent_id", "expires_at"),
    )

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    seq: Mapped[int] = mapped_column(BigInteger, Identity(always=True))
    agent_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey(f"{SCHEMA}.agents.id", ondelete="CASCADE")
    )
    binding_scope: Mapped[str | None] = mapped_column(Text, default=None)
    thread_key: Mapped[str] = mapped_column(Text)
    event_id: Mapped[str] = mapped_column(Text)
    file_id: Mapped[str] = mapped_column(Text)
    ordinal: Mapped[int] = mapped_column(Integer)
    name: Mapped[str] = mapped_column(Text)
    disk_name: Mapped[str] = mapped_column(Text)
    mime_type: Mapped[str | None] = mapped_column(Text, default=None)
    size_bytes: Mapped[int | None] = mapped_column(BigInteger, default=None)
    sha256: Mapped[str | None] = mapped_column(Text, default=None)
    version: Mapped[int] = mapped_column(Integer, default=1, server_default="1")
    route_kind: Mapped[str] = mapped_column(Text)
    route_adapter: Mapped[str | None] = mapped_column(Text, default=None)
    route_identity: Mapped[str] = mapped_column(Text)
    expires_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now()
    )


class ConsoleSession(Base):
    """One console login: the code that establishes it and the session it becomes.

    ADR-0083. The console authenticates with a server-managed, revocable session
    instead of holding the platform key in browser code. A row is created when the
    CLI mints a login code and completed when the browser exchanges that code for a
    session token.

    Only HASHES of the code and the token are stored, so reading this table cannot
    replay a session -- the same reason `Approval` does not store credentials. And
    revocation is `revoked_at`, a column write: a durable row a human can kill,
    rather than a self-contained signed token that stays valid until it expires.
    That distinction is why ADR-0083 rejected a stateless JWT-shaped token.
    """

    __tablename__ = "console_sessions"
    __table_args__ = (Index("ix_console_sessions_principal_id", "principal_id"),)

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    # Administrator-selected at login-code mint and immutable thereafter. NULL
    # preserves pre-ADR-0106 sessions, which cannot resolve approvals.
    subject: Mapped[str | None] = mapped_column(default=None)
    # The principal an OIDC login established (#2908, ADR 0155 step 3). NULL on
    # every login-code session. Deliberately a separate column from `subject`
    # rather than the IdP `sub` written into it: approver sets match `subject`
    # against provider ids (Slack user ids and the like), so an IdP-controlled
    # `sub` stored there could equal a listed approver and inherit authority.
    # CASCADE because a principal that is deleted outright must not leave a
    # session behind that still names it.
    principal_id: Mapped[uuid.UUID | None] = mapped_column(
        ForeignKey(f"{SCHEMA}.principals.id", ondelete="CASCADE"), default=None
    )
    # SHA-256 hex of the single-use login code. Unique so a hash collision or a
    # duplicate mint cannot produce two rows one code could satisfy.
    login_code_hash: Mapped[str] = mapped_column(unique=True, index=True)
    login_code_expires_at: Mapped[datetime]
    # Set at exchange, so NULL means "minted, never redeemed".
    session_token_hash: Mapped[str | None] = mapped_column(default=None, unique=True, index=True)
    session_expires_at: Mapped[datetime | None] = mapped_column(default=None)
    # Stamped at exchange; its presence is what makes the code single-use.
    consumed_at: Mapped[datetime | None] = mapped_column(default=None)
    revoked_at: Mapped[datetime | None] = mapped_column(default=None)
    created_at: Mapped[datetime] = mapped_column(server_default=func.now())


class ScheduleControl(Base):
    """Operator pause state for one agent and named cron hook."""

    __tablename__ = "schedule_controls"

    agent_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey(f"{SCHEMA}.agents.id", ondelete="CASCADE"), primary_key=True
    )
    name: Mapped[str] = mapped_column(String, primary_key=True)
    paused_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), default=None)
    resume_from: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), default=None)
    generation: Mapped[int] = mapped_column(BigInteger, nullable=False, server_default="0")


class HookSourcePolicy(Base):
    """@spec PROTECTED-HOOK-SOURCE-1."""

    __tablename__ = "hook_source_policies"
    __table_args__ = (
        CheckConstraint("generation > 0", name="hook_source_policies_generation_ck"),
        CheckConstraint(
            "mode IN ('protected', 'ordinary')", name="hook_source_policies_mode_ck"
        ),
        CheckConstraint(
            "(mode = 'protected' AND tool_access IS NOT NULL "
            "AND tool_access = 'read-only' AND runtime_id IS NOT NULL "
            "AND qualification_id IS NOT NULL AND bundle_digest IS NOT NULL) "
            "OR (mode = 'ordinary' AND tool_access IS NULL AND runtime_id IS NULL "
            "AND qualification_id IS NULL AND bundle_digest IS NULL)",
            name="hook_source_policies_policy_ck",
        ),
    )

    agent_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), ForeignKey(f"{SCHEMA}.agents.id", ondelete="CASCADE"),
        primary_key=True,
    )
    hook: Mapped[str] = mapped_column(String(63), primary_key=True)
    generation: Mapped[int] = mapped_column(BigInteger, nullable=False)
    operation_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), nullable=False)
    mode: Mapped[str] = mapped_column(String, nullable=False)
    tool_access: Mapped[str | None] = mapped_column(String, nullable=True)
    runtime_id: Mapped[str | None] = mapped_column(String, nullable=True)
    qualification_id: Mapped[str | None] = mapped_column(String, nullable=True)
    bundle_digest: Mapped[str | None] = mapped_column(String, nullable=True)
    legacy_generation: Mapped[int] = mapped_column(BigInteger, nullable=False)
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )


class HookSourceOperation(Base):
    """@spec PROTECTED-HOOK-SOURCE-10."""

    __tablename__ = "hook_source_operations"
    __table_args__ = (
        CheckConstraint("generation > 0", name="hook_source_operations_generation_ck"),
        CheckConstraint(
            "status IN ('pending', 'committed')", name="hook_source_operations_status_ck"
        ),
        CheckConstraint(
            "intent_sha256 ~ '^[0-9a-f]{64}$'", name="hook_source_operations_intent_ck"
        ),
        UniqueConstraint(
            "agent_id", "hook", "generation", name="uq_hook_source_operation_generation"
        ),
    )

    agent_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), ForeignKey(f"{SCHEMA}.agents.id", ondelete="CASCADE"),
        primary_key=True,
    )
    hook: Mapped[str] = mapped_column(String(63), primary_key=True)
    operation_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True)
    intent_sha256: Mapped[str] = mapped_column(CHAR(64), nullable=False)
    status: Mapped[str] = mapped_column(String, nullable=False)
    generation: Mapped[int] = mapped_column(BigInteger, nullable=False)
    attempted_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )


class RemediationPolicy(Base):
    """The current remediation policy generation of one bound hook.

    @spec AUTOMATED-REMEDIATION-2.
    """

    __tablename__ = "remediation_policies"
    __table_args__ = (
        CheckConstraint("generation > 0", name="remediation_policies_generation_ck"),
        CheckConstraint("active OR NOT armed", name="remediation_policies_armed_ck"),
    )

    agent_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), ForeignKey(f"{SCHEMA}.agents.id", ondelete="CASCADE"),
        primary_key=True,
    )
    hook: Mapped[str] = mapped_column(String(63), primary_key=True)
    generation: Mapped[int] = mapped_column(BigInteger, nullable=False)
    operation_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), nullable=False)
    armed: Mapped[bool] = mapped_column(nullable=False)
    active: Mapped[bool] = mapped_column(nullable=False)
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )


class RemediationPolicyGeneration(Base):
    """One immutable remediation policy generation, kept while the agent exists.

    @spec AUTOMATED-REMEDIATION-2 @spec AUTOMATED-REMEDIATION-3.
    """

    __tablename__ = "remediation_policy_generations"
    __table_args__ = (
        CheckConstraint("generation > 0", name="remediation_policy_generations_generation_ck"),
        CheckConstraint(
            "intent_sha256 ~ '^[0-9a-f]{64}$'", name="remediation_policy_generations_intent_ck"
        ),
        CheckConstraint("active OR NOT armed", name="remediation_policy_generations_armed_ck"),
        CheckConstraint(
            "length(btrim(bound_by)) > 0", name="remediation_policy_generations_bound_by_ck"
        ),
        UniqueConstraint(
            "agent_id", "hook", "operation_id", name="uq_remediation_policy_generation_operation"
        ),
    )

    agent_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), ForeignKey(f"{SCHEMA}.agents.id", ondelete="CASCADE"),
        primary_key=True,
    )
    hook: Mapped[str] = mapped_column(String(63), primary_key=True)
    generation: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    operation_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), nullable=False)
    intent_sha256: Mapped[str] = mapped_column(CHAR(64), nullable=False)
    document: Mapped[dict[str, Any]] = mapped_column(JSONB, nullable=False)
    armed: Mapped[bool] = mapped_column(nullable=False)
    active: Mapped[bool] = mapped_column(nullable=False)
    bound_by: Mapped[str] = mapped_column(Text, nullable=False)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )


class RemediationNominationSubmission(Base):
    """The one accepted nomination submission of a protected event.

    Keyed on the event so the first accepted submission wins; ``block_sha256``
    decides a byte-identical replay from a ``nomination_conflict``.
    @spec AUTOMATED-REMEDIATION-6.
    """

    __tablename__ = "remediation_nomination_submissions"
    __table_args__ = (
        CheckConstraint(
            "block_sha256 ~ '^[0-9a-f]{64}$'", name="remediation_nomination_submissions_digest_ck"
        ),
    )

    event_id: Mapped[str] = mapped_column(String(256), primary_key=True)
    agent_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), ForeignKey(f"{SCHEMA}.agents.id", ondelete="CASCADE"), nullable=False
    )
    hook: Mapped[str] = mapped_column(String(63), nullable=False)
    block_sha256: Mapped[str] = mapped_column(CHAR(64), nullable=False)
    # The protected delivery's conversation (its envelope's
    # ``logical_conversation_key``), which an approval raised later names
    # (AUTOMATED-REMEDIATION-15). NULL for a submission recorded before 0093.
    conversation_id: Mapped[str | None] = mapped_column(Text, nullable=True)
    # The reply surface the delivery's turn named, copied from its
    # ``remediation_delivery_surfaces`` row at nomination time; an approval is
    # raised on it (AUTOMATED-REMEDIATION-15). NULL when none was recorded.
    reply_kind: Mapped[str | None] = mapped_column(Text, nullable=True)
    reply_channel: Mapped[str | None] = mapped_column(Text, nullable=True)
    reply_endpoint: Mapped[str | None] = mapped_column(Text, nullable=True)
    reply_adapter: Mapped[str | None] = mapped_column(Text, nullable=True)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )


class RemediationNomination(Base):
    """One nominated action of a protected turn, or one malformed block.

    @spec AUTOMATED-REMEDIATION-7 @spec AUTOMATED-REMEDIATION-8.
    """

    __tablename__ = "remediation_nominations"
    __table_args__ = (
        CheckConstraint(
            "state IN ('received', 'refused', 'precondition_pending', 'admitted', "
            "'approval_requested', 'approved', 'rejected', 'expired', 'executing', "
            "'verifying', 'finished')",
            name="remediation_nominations_state_ck",
        ),
        CheckConstraint(
            "refusal_code IS NULL OR refusal_code IN ('nomination_malformed', 'unknown_action', "
            "'nomination_duplicate', 'arguments_schema_mismatch', 'agent_stopped', "
            "'reply_surface_unavailable', 'tune_execution_not_automated', "
            "'http_identity_selected')",
            name="remediation_nominations_refusal_ck",
        ),
        CheckConstraint(
            "(state = 'refused') = (refusal_code IS NOT NULL)",
            name="remediation_nominations_refused_ck",
        ),
        CheckConstraint(
            "refusal_code = 'nomination_malformed' OR "
            "(action IS NOT NULL AND arguments IS NOT NULL AND arguments_sha256 IS NOT NULL)",
            name="remediation_nominations_action_ck",
        ),
        CheckConstraint(
            "kind IS NULL OR kind IN ('remediate', 'prevent', 'tune')",
            name="remediation_nominations_kind_ck",
        ),
        CheckConstraint(
            "verification_outcome IS NULL OR verification_outcome IN "
            "('verified', 'not-recovered', 'verifier-unavailable', 'superseded')",
            name="remediation_nominations_outcome_ck",
        ),
        CheckConstraint(
            "arguments_sha256 IS NULL OR arguments_sha256 ~ '^[0-9a-f]{64}$'",
            name="remediation_nominations_digest_ck",
        ),
        CheckConstraint(
            "admitted_generation IS NULL OR admitted_generation > 0",
            name="remediation_nominations_admitted_ck",
        ),
        CheckConstraint(
            "current_generation IS NULL OR current_generation > 0",
            name="remediation_nominations_current_ck",
        ),
        CheckConstraint(
            "approval_reason IS NULL OR approval_reason IN ('generation_not_current', "
            "'policy_disarmed', 'not_automatic', 'qualification_missing', "
            "'qualification_stale', 'verifier_not_independent', 'out_of_bounds', "
            "'not_reversible_now', 'breaker_open', 'policy_rate_limit', "
            "'action_rate_limit', 'incident_limit', 'turn_limit', 'target_live', "
            "'precondition_not_met', 'precondition_unavailable', 'admission_unreadable', "
            "'policy_changed')",
            name="remediation_nominations_approval_reason_ck",
        ),
        Index("ix_remediation_nominations_event", "event_id"),
    )

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True)
    agent_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), ForeignKey(f"{SCHEMA}.agents.id", ondelete="CASCADE"), nullable=False
    )
    hook: Mapped[str] = mapped_column(String(63), nullable=False)
    event_id: Mapped[str] = mapped_column(
        String(256),
        ForeignKey(f"{SCHEMA}.remediation_nomination_submissions.event_id", ondelete="CASCADE"),
        nullable=False,
    )
    admitted_generation: Mapped[int | None] = mapped_column(BigInteger, nullable=True)
    current_generation: Mapped[int | None] = mapped_column(BigInteger, nullable=True)
    action: Mapped[str | None] = mapped_column(Text, nullable=True)
    kind: Mapped[str | None] = mapped_column(Text, nullable=True)
    arguments: Mapped[str | None] = mapped_column(Text, nullable=True)
    arguments_sha256: Mapped[str | None] = mapped_column(CHAR(64), nullable=True)
    target: Mapped[str | None] = mapped_column(Text, nullable=True)
    reason: Mapped[str | None] = mapped_column(Text, nullable=True)
    state: Mapped[str] = mapped_column(Text, nullable=False)
    refusal_code: Mapped[str | None] = mapped_column(Text, nullable=True)
    approval_id: Mapped[uuid.UUID | None] = mapped_column(UUID(as_uuid=True), nullable=True)
    execution_id: Mapped[uuid.UUID | None] = mapped_column(UUID(as_uuid=True), nullable=True)
    verification_outcome: Mapped[str | None] = mapped_column(Text, nullable=True)
    # The admission check that sent the nomination to approval (AUTOMATED-REMEDIATION-8).
    approval_reason: Mapped[str | None] = mapped_column(Text, nullable=True)
    # The code of a forward execution that ended failed, indeterminate or refused after
    # admission (AUTOMATED-REMEDIATION-18); the nomination then finishes not-recovered.
    execution_code: Mapped[str | None] = mapped_column(Text, nullable=True)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.clock_timestamp()
    )
    decided_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)


class RemediationApprovalRequest(Base):
    """One remediation approval: who raised it, what attached, and its card outbox.

    @spec AUTOMATED-REMEDIATION-15. Keyed by the approval; the deduplication
    fields are the raising nomination's agent, hook, action and argument digest.
    """

    __tablename__ = "remediation_approval_requests"
    __table_args__ = (
        UniqueConstraint("nomination_id", name="remediation_approval_requests_nomination_key"),
        CheckConstraint(
            "arguments_sha256 ~ '^[0-9a-f]{64}$'",
            name="remediation_approval_requests_digest_ck",
        ),
        CheckConstraint(
            "attached_count >= 0 AND card_attempts >= 0",
            name="remediation_approval_requests_counts_ck",
        ),
        Index(
            "ix_remediation_approval_requests_identity",
            "agent_id",
            "hook",
            "action",
            "arguments_sha256",
        ),
    )

    approval_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey(f"{SCHEMA}.approvals.id", ondelete="CASCADE"),
        primary_key=True,
    )
    nomination_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey(f"{SCHEMA}.remediation_nominations.id", ondelete="CASCADE"),
        nullable=False,
    )
    agent_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), ForeignKey(f"{SCHEMA}.agents.id", ondelete="CASCADE"), nullable=False
    )
    hook: Mapped[str] = mapped_column(String(63), nullable=False)
    action: Mapped[str] = mapped_column(Text, nullable=False)
    arguments_sha256: Mapped[str] = mapped_column(CHAR(64), nullable=False)
    failed_check: Mapped[str] = mapped_column(Text, nullable=False)
    observed: Mapped[Any | None] = mapped_column(JSONB(none_as_null=True), nullable=True)
    attached_count: Mapped[int] = mapped_column(Integer, nullable=False, server_default=text("0"))
    newest_event_id: Mapped[str | None] = mapped_column(String(256), nullable=True)
    card_attempts: Mapped[int] = mapped_column(Integer, nullable=False, server_default=text("0"))
    card_version: Mapped[int] = mapped_column(Integer, nullable=False, server_default=text("0"))
    card_lease_owner: Mapped[str | None] = mapped_column(Text, nullable=True)
    card_lease_expires_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    card_posted_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    card_dead_lettered_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    card_error: Mapped[str | None] = mapped_column(Text, nullable=True)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )


class HookRun(Base):
    """One claimed trigger slot for an agent version."""

    __tablename__ = "hook_runs"
    __table_args__ = (
        UniqueConstraint(
            "agent_id",
            "name",
            "slot_utc",
            name="hook_runs_agent_name_slot_key",
        ),
        CheckConstraint(
            "outcome IS NULL OR outcome IN "
            "('ran', 'deferred', 'skipped', 'blocked', 'reclaimed', 'failed')",
            name="hook_runs_outcome_ck",
        ),
        CheckConstraint(
            "source IN ('schedule', 'manual', 'webhook')",
            name="hook_runs_source_ck",
        ),
    )

    id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), primary_key=True, default=uuid.uuid4
    )
    agent_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey(f"{SCHEMA}.agents.id", ondelete="CASCADE")
    )
    name: Mapped[str] = mapped_column(String)
    slot_utc: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    version_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey(f"{SCHEMA}.agent_versions.id", ondelete="CASCADE")
    )
    source: Mapped[str] = mapped_column(
        Text, nullable=False, server_default=text("'schedule'")
    )
    outcome: Mapped[str | None] = mapped_column(String, default=None)
    reason: Mapped[str | None] = mapped_column(Text, default=None)
    started_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    ended_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), default=None
    )
    # When an open claim becomes reclaimable by the hook's next fire (#2931).
    lease_expires_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))


class HookWakeKey(Base):
    """The generation of one hook's wake key. Key material is not stored."""

    __tablename__ = "hook_wake_keys"
    __table_args__ = (
        CheckConstraint("generation >= 1", name="hook_wake_keys_generation_ck"),
    )

    agent_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey(f"{SCHEMA}.agents.id", ondelete="CASCADE"),
        primary_key=True,
    )
    hook: Mapped[str] = mapped_column(String(63), primary_key=True)
    generation: Mapped[int] = mapped_column(
        BigInteger, nullable=False, server_default=text("1")
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )


class Tenant(Base):
    """A self-host appliance's tenant record (#2906).

    First, no-behavior-change slice: a single row is auto-provisioned by
    migration 0048 at a fixed, well-known id so later migrations can
    reference it without a runtime lookup. ``deployment_id`` is an opaque
    identifier for the physical appliance -- NOT a foreign key to
    ``Deployment``/``deployments``, which is the unrelated dev/prod binding
    of an AgentVersion.
    """

    __tablename__ = "tenants"

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    deployment_id: Mapped[str] = mapped_column(String)
    idp_config_ref: Mapped[str | None] = mapped_column(default=None)
    retention_policy_ref: Mapped[str | None] = mapped_column(default=None)
    default_provider_policy_ref: Mapped[str | None] = mapped_column(default=None)
    status: Mapped[str] = mapped_column(String, default="active")
    created_at: Mapped[datetime] = mapped_column(server_default=func.now())


class Principal(Base):
    """A tenant scoped human or service identity (#2907, ADR 0155 step 2).

    Keyed on the IdP issuer and subject within a tenant (#2908: an OIDC ``sub``
    is only unique per issuer, so switching IdPs must not let the new one
    inherit an old principal); ``email`` and ``display_name`` are attributes
    and never the identity key. A rebuildable projection of the customer IdP,
    created lazily by the generic OIDC login.
    """

    __tablename__ = "principals"
    __table_args__ = (
        CheckConstraint("type IN ('human', 'service')", name="principals_type_ck"),
        CheckConstraint(
            "status IN ('active', 'disabled', 'revoked')",
            name="principals_status_ck",
        ),
        CheckConstraint(
            "authorization_version >= 1",
            name="principals_authorization_version_ck",
        ),
        UniqueConstraint(
            "tenant_id",
            "idp_issuer",
            "idp_subject",
            name="principals_tenant_issuer_subject_key",
        ),
        # Target of principal_teams' tenant-scoped foreign key.
        UniqueConstraint("tenant_id", "id", name="principals_tenant_id_id_key"),
    )

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    tenant_id: Mapped[uuid.UUID] = mapped_column(ForeignKey(f"{SCHEMA}.tenants.id"))
    # The OIDC `iss` that vouched for `idp_subject`. '' for rows that predate
    # 0100, which no login can match because every login carries its issuer.
    idp_issuer: Mapped[str] = mapped_column(String, default="", server_default="")
    idp_subject: Mapped[str] = mapped_column(String)
    type: Mapped[str] = mapped_column(String)
    status: Mapped[str] = mapped_column(String, default="active", server_default="active")
    display_name: Mapped[str | None] = mapped_column(default=None)
    email: Mapped[str | None] = mapped_column(default=None)
    last_seen_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), default=None
    )
    authorization_version: Mapped[int] = mapped_column(
        Integer, default=1, server_default="1"
    )


class RequesterCodingProfile(Base):
    """One revision-bearing owner document, independent of personal enrollment."""

    __tablename__ = "requester_coding_profiles"
    __table_args__ = (
        ForeignKeyConstraint(
            ["tenant_id", "principal_id"],
            [f"{SCHEMA}.principals.tenant_id", f"{SCHEMA}.principals.id"],
            name="requester_coding_profiles_principal_fkey", ondelete="CASCADE",
        ),
        CheckConstraint(
            "revision >= 1 AND revision <= 9223372036854775807",
            name="requester_coding_profiles_revision_ck",
        ),
        CheckConstraint("format_version = 1", name="requester_coding_profiles_format_ck"),
        CheckConstraint(
            "((text IS NULL AND sha256 IS NULL) OR (text IS NOT NULL AND sha256 IS NOT NULL "
            "AND octet_length(text) BETWEEN 1 AND 16384 AND position(chr(13) in text) = 0 "
            "AND sha256 ~ '^[0-9a-f]{64}$' "
            "AND sha256 = encode(sha256(convert_to(text, 'UTF8')), 'hex'))) IS TRUE",
            name="requester_coding_profiles_text_ck",
        ),
    )

    tenant_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True)
    principal_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True)
    text: Mapped[str | None] = mapped_column(Text)
    revision: Mapped[int] = mapped_column(BigInteger)
    sha256: Mapped[str | None] = mapped_column(String(64))
    format_version: Mapped[int] = mapped_column(Integer, default=1, server_default="1")
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())


class RequesterCodingPolicy(Base):
    """Default-enabled tenant switch; administrators never receive owner text."""

    __tablename__ = "requester_coding_policies"

    tenant_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey(f"{SCHEMA}.tenants.id", ondelete="CASCADE"), primary_key=True
    )
    enabled: Mapped[bool] = mapped_column(default=True, server_default=text("true"))


class PersonalClaudeEnrollment(Base):
    """The token-free header of one principal's personal enrollment (#5376, ADR 0268).

    One row per tenant principal. ``generation`` names the enrolled subscription
    a personal WorkItem binds; ``version`` is the CAS counter its writers
    compare. No Secret reference or token lives here; #5377 owns the
    enrollment mutations and their custody.
    """

    __tablename__ = "personal_claude_enrollments"
    __table_args__ = (
        CheckConstraint("generation >= 1", name="personal_claude_enrollments_generation_ck"),
        CheckConstraint("version >= 1", name="personal_claude_enrollments_version_ck"),
        UniqueConstraint(
            "tenant_id", "principal_id", name="personal_claude_enrollments_tenant_principal_key"
        ),
        ForeignKeyConstraint(
            ["tenant_id", "principal_id"],
            [f"{SCHEMA}.principals.tenant_id", f"{SCHEMA}.principals.id"],
            name="personal_claude_enrollments_principal_fkey",
        ),
    )

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    tenant_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True))
    principal_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True))
    generation: Mapped[int] = mapped_column(BigInteger)
    active: Mapped[bool] = mapped_column(default=True, server_default=text("true"))
    version: Mapped[int] = mapped_column(BigInteger, default=1, server_default="1")
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), onupdate=func.now()
    )


class PersonalClaudeCustody(Base):
    """A token-free reference to one enrollment generation's grant Secret (#5377).

    ADR 0268 section 4. The row names the immutable Kubernetes Secret holding
    the grant: its namespace, its computed name, its sole key and the UID
    Kubernetes assigned. It never holds token bytes, and owner responses never
    show it. ``staged`` rows exist before their Secret; ``published`` is the
    generation the enrollment header names; ``retiring`` owes a Secret delete;
    ``retired`` and a verified ``abandoned`` row record ``secret_absent_at``.
    Migration 0160 freezes the CHECKs and partial indexes copied here.
    """

    __tablename__ = "personal_claude_custody"
    __table_args__ = (
        CheckConstraint("generation >= 1", name="personal_claude_custody_generation_ck"),
        CheckConstraint("version >= 1", name="personal_claude_custody_version_ck"),
        CheckConstraint(
            "secret_namespace ~ '^[a-z0-9]([-a-z0-9]{0,61}[a-z0-9])?$'",
            name="personal_claude_custody_namespace_ck",
        ),
        CheckConstraint(
            "secret_name = 'curie-pe-' || replace(enrollment_id::text, '-', '') "
            "|| '-g' || generation::text",
            name="personal_claude_custody_name_ck",
        ),
        CheckConstraint(
            "secret_key = 'CLAUDE_CODE_OAUTH_TOKEN'", name="personal_claude_custody_key_ck"
        ),
        CheckConstraint(
            "state IN ('staged', 'published', 'retiring', 'retired', 'abandoned')",
            name="personal_claude_custody_state_ck",
        ),
        CheckConstraint(
            "(((state IN ('staged', 'abandoned') AND published_at IS NULL) "
            "OR (state IN ('published', 'retiring', 'retired') "
            "AND published_at IS NOT NULL AND secret_uid IS NOT NULL)) "
            "AND (state = 'retired') = (retired_at IS NOT NULL) "
            "AND (secret_uid IS NULL OR length(btrim(secret_uid)) > 0)) IS TRUE",
            name="personal_claude_custody_shape_ck",
        ),
        CheckConstraint(
            "((secret_absent_at IS NULL OR state IN ('abandoned', 'retired')) "
            "AND (state <> 'retired' OR secret_absent_at IS NOT NULL)) IS TRUE",
            name="personal_claude_custody_absence_ck",
        ),
        ForeignKeyConstraint(
            ["tenant_id", "principal_id"],
            [f"{SCHEMA}.principals.tenant_id", f"{SCHEMA}.principals.id"],
            name="personal_claude_custody_principal_fkey",
        ),
        Index(
            "uq_personal_claude_custody_generation",
            "enrollment_id",
            "generation",
            unique=True,
            postgresql_where=text("state <> 'abandoned'"),
        ),
        Index(
            "uq_personal_claude_custody_published",
            "enrollment_id",
            unique=True,
            postgresql_where=text("state = 'published'"),
        ),
        Index(
            "uq_personal_claude_custody_staging",
            "tenant_id",
            "principal_id",
            unique=True,
            postgresql_where=text("state = 'staged'"),
        ),
        Index(
            "ix_personal_claude_custody_pending",
            "state",
            "lease_expires_at",
            postgresql_where=text(
                "state IN ('staged', 'retiring', 'abandoned') AND secret_absent_at IS NULL"
            ),
        ),
    )

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    tenant_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True))
    principal_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True))
    # The header's id; no foreign key, since a first enrollment stages first.
    enrollment_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True))
    generation: Mapped[int] = mapped_column(BigInteger)
    secret_namespace: Mapped[str] = mapped_column(Text)
    secret_name: Mapped[str] = mapped_column(Text)
    secret_key: Mapped[str] = mapped_column(Text)
    secret_uid: Mapped[str | None] = mapped_column(Text, default=None)
    state: Mapped[str] = mapped_column(Text)
    staged_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    lease_expires_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    published_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), default=None)
    retired_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), default=None)
    secret_absent_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), default=None
    )
    version: Mapped[int] = mapped_column(BigInteger, default=1, server_default="1")


class Team(Base):
    """A tenant scoped team: an IdP group projection or a Curie-managed team (#2907).

    An ``idp_group`` team carries the IdP's group id in ``external_id``; the
    IdP stays the system of record for its membership.

    The sync columns (migration 0120, ADR 0220 sections 5 and 6) say which
    complete snapshot the team holds and how the last attempt went. Epoch 0
    means no snapshot was ever applied, so the team admits nobody once
    enforcement lands; an applied snapshot always carries its digest and time.
    A failed attempt sets ``last_attempt_at`` and ``last_error`` only, so the
    last snapshot stays authoritative. This state is reported, never enforced.
    """

    __tablename__ = "teams"
    __table_args__ = (
        CheckConstraint(
            "source IN ('idp_group', 'curie_managed')", name="teams_source_ck"
        ),
        CheckConstraint(
            "source <> 'idp_group' OR external_id IS NOT NULL",
            name="teams_idp_group_external_id_ck",
        ),
        CheckConstraint("epoch >= 0", name="teams_epoch_ck"),
        CheckConstraint("member_count >= 0", name="teams_member_count_ck"),
        CheckConstraint(
            "(epoch = 0 AND member_count = 0 AND digest IS NULL AND last_synced_at IS NULL)"
            " OR (epoch > 0 AND digest IS NOT NULL AND last_synced_at IS NOT NULL)",
            name="teams_sync_state_ck",
        ),
        CheckConstraint(
            "managed_by IS NULL OR (source = 'idp_group' AND length(managed_by) > 0)",
            name="teams_managed_by_ck",
        ),
        CheckConstraint(
            "last_error IS NULL OR length(last_error) BETWEEN 1 AND 200",
            name="teams_last_error_ck",
        ),
        UniqueConstraint(
            "tenant_id",
            "source",
            "external_id",
            name="teams_tenant_source_external_id_key",
        ),
        # Target of principal_teams' tenant-scoped foreign key.
        UniqueConstraint("tenant_id", "id", name="teams_tenant_id_id_key"),
    )

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    tenant_id: Mapped[uuid.UUID] = mapped_column(ForeignKey(f"{SCHEMA}.tenants.id"))
    source: Mapped[str] = mapped_column(String)
    external_id: Mapped[str | None] = mapped_column(default=None)
    name: Mapped[str] = mapped_column(String)
    epoch: Mapped[int] = mapped_column(Integer, default=0, server_default="0")
    member_count: Mapped[int] = mapped_column(Integer, default=0, server_default="0")
    digest: Mapped[str | None] = mapped_column(default=None)
    last_synced_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), default=None
    )
    last_attempt_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), default=None
    )
    last_error: Mapped[str | None] = mapped_column(default=None)
    managed_by: Mapped[str | None] = mapped_column(default=None)


class PrincipalTeam(Base):
    """One principal's membership of one team, as last synced (#2907).

    A projection of the IdP's group membership, not a system of record;
    ``version`` and ``synced_at`` record which sync produced the row. Both
    foreign keys include ``tenant_id``, so a principal and a team from
    different tenants cannot be linked.
    """

    __tablename__ = "principal_teams"
    __table_args__ = (
        CheckConstraint(
            "source IN ('idp_group', 'curie_managed')",
            name="principal_teams_source_ck",
        ),
        CheckConstraint("version >= 1", name="principal_teams_version_ck"),
        ForeignKeyConstraint(
            ["tenant_id", "principal_id"],
            [f"{SCHEMA}.principals.tenant_id", f"{SCHEMA}.principals.id"],
            ondelete="CASCADE",
            name="principal_teams_principal_fkey",
        ),
        ForeignKeyConstraint(
            ["tenant_id", "team_id"],
            [f"{SCHEMA}.teams.tenant_id", f"{SCHEMA}.teams.id"],
            ondelete="CASCADE",
            name="principal_teams_team_fkey",
        ),
        Index("ix_principal_teams_team_id", "team_id"),
    )

    principal_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True)
    team_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True)
    tenant_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True))
    source: Mapped[str] = mapped_column(String)
    version: Mapped[int] = mapped_column(Integer, default=1, server_default="1")
    synced_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now()
    )


class AgentAccessPolicy(Base):
    """Which teams may invoke an agent and approve for it (#4585, ADR 0220 s.8).

    @spec AGENT-ROLE-PERSISTENCE-V1-2.

    One row per agent, absent until an operator sets one; a missing row and a
    NULL role both mean today's behavior for that role. Each team reference
    carries ``tenant_id``, so a policy cannot name another tenant's team, and a
    team a policy names cannot be deleted from under it. Deleting the agent
    deletes its policy. ``version`` is the optimistic concurrency token a write
    must name.
    """

    __tablename__ = "agent_access_policies"
    __table_args__ = (
        CheckConstraint("version >= 1", name="agent_access_policies_version_ck"),
        # @spec AGENT-ROLE-PERSISTENCE-V1-2.
        CheckConstraint(
            "role_configuration IS NULL OR jsonb_typeof(role_configuration) = 'object'",
            name="agent_access_policies_role_object_ck",
        ),
        ForeignKeyConstraint(
            ["tenant_id", "agent_id"],
            [f"{SCHEMA}.agents.tenant_id", f"{SCHEMA}.agents.id"],
            ondelete="CASCADE",
            name="agent_access_policies_agent_fkey",
        ),
        ForeignKeyConstraint(
            ["tenant_id", "invocation_team_id"],
            [f"{SCHEMA}.teams.tenant_id", f"{SCHEMA}.teams.id"],
            name="agent_access_policies_invocation_team_fkey",
        ),
        ForeignKeyConstraint(
            ["tenant_id", "approver_team_id"],
            [f"{SCHEMA}.teams.tenant_id", f"{SCHEMA}.teams.id"],
            name="agent_access_policies_approver_team_fkey",
        ),
    )

    agent_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True)
    tenant_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True))
    invocation_team_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True), default=None
    )
    approver_team_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True), default=None
    )
    # @spec AGENT-ROLE-PERSISTENCE-V1-2: absence is SQL NULL, never JSON null.
    role_configuration: Mapped[dict[str, Any] | None] = mapped_column(
        JSONB(none_as_null=True), nullable=True, default=None
    )
    version: Mapped[int] = mapped_column(Integer, default=1, server_default="1")
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now()
    )


class FactoryPollCursor(Base):
    """One tracker scope's factory poll cursors and conditional-request tags (#3745).

    Keyed by the scope a tracker issue id is unique within (ADR 0197): the
    repository id on GitHub, the site's cloudId on Jira. ``scope_path`` is for
    display. ``etags`` holds conditional-request tags and, under
    ``marked:<label>``, the opaque `Tracker.poll_marked` cursors (#4358 plan D2).
    """

    __tablename__ = "factory_poll_cursors"
    __table_args__ = (
        CheckConstraint(
            "jsonb_typeof(etags) = 'object'",
            name="factory_poll_cursors_etags_object_ck",
        ),
    )

    tracker_kind: Mapped[str] = mapped_column(Text, primary_key=True)
    tracker_host: Mapped[str] = mapped_column(Text, primary_key=True)
    tracker_scope_id: Mapped[str] = mapped_column(Text, primary_key=True)
    scope_path: Mapped[str] = mapped_column(Text)
    comments_since: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), default=None
    )
    review_comments_since: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), default=None
    )
    reviews_since: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), default=None
    )
    etags: Mapped[dict[str, Any]] = mapped_column(JSONB,
        nullable=False, server_default=text("'{}'::jsonb"), default=dict)
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )


# A secret-store reference, never a value (#2909): ``env:NAME`` or
# ``k8s-secret:name/key``. The DB CHECK and the API's 422 both use it.
PROVIDER_REFERENCE_PATTERN = (
    r"^(env:[A-Z_][A-Z0-9_]*"
    r"|k8s-secret:[a-z0-9]([-a-z0-9.]{0,251}[a-z0-9])?/[-._a-zA-Z0-9]{1,253})$"
)
PROVIDER_REFERENCE_MAX_LENGTH = 512
# Refuses the shapes of well-known credentials the grammar above would admit
# (a Secret key may hold hyphens, so ``k8s-secret:x/xoxb-...`` would pass):
# a segment opening with a known token prefix, an env name that is an AWS
# access key id, or a 32+ character hex run (signing secrets, hex tokens).
# Best effort against a pasted value; no syntax can prove a string is not one.
PROVIDER_REFERENCE_DENY_PATTERN = (
    r"[:/](xox[a-z]-|xoxe\.|xapp-|gh[pousr]_|github_pat_|sk-|sk_live_|rk_live_|lin_api_|AIza|eyJ)"
    r"|^env:(AKIA|ASIA)[A-Z0-9]{16}$"
    r"|[0-9a-fA-F]{32}"
)


def _provider_reference_check(table: str, column: str) -> CheckConstraint:
    return CheckConstraint(
        f"{column} IS NULL OR (length({column}) <= {PROVIDER_REFERENCE_MAX_LENGTH} "
        f"AND {column} ~ '{PROVIDER_REFERENCE_PATTERN}' "
        f"AND {column} !~ '{PROVIDER_REFERENCE_DENY_PATTERN}')",
        name=f"{table}_{column}_ck",
    )


_PROVIDER_CK = (
    "provider IN ('slack', 'm365', 'github', 'jira', 'linear', "
    "'confluence', 'quickbooks', 'other')"
)


class ProviderInstallation(Base):
    """A connected external account the tenant authorized (#2909, ADR 0166 step 4).

    ADR 0193 decision 3 restores this to ADR 0166's original meaning after ADR
    0168 decision 1 had made it one row per channel identity; that meaning now
    belongs to :class:`ChannelIdentity`. ``authority`` is the provider endpoint
    ``external_account_id`` belongs to: empty for a provider with one global
    service (Slack, Google, Atlassian Cloud), the canonical hostname for a
    self-hosted or per-host one (a GHES instance, an Atlassian Data Center base
    URL) -- so a self-hosted installation's id cannot collide with the same id
    on another host. It is NOT NULL with an empty default, never nullable, so
    two global installations' empty authorities still compare equal for
    uniqueness (Postgres never treats two NULLs as equal). ``disconnected_at``
    is set exactly while the row is disconnected. The installer FK carries
    ``tenant_id``, so the installer must be a principal of the same tenant.
    """

    __tablename__ = "provider_installations"
    __table_args__ = (
        CheckConstraint(_PROVIDER_CK, name="provider_installations_provider_ck"),
        CheckConstraint(
            "status IN ('connected', 'disconnected')",
            name="provider_installations_status_ck",
        ),
        CheckConstraint(
            "(status = 'disconnected') = (disconnected_at IS NOT NULL)",
            name="provider_installations_disconnected_at_ck",
        ),
        ForeignKeyConstraint(
            ["tenant_id", "installed_by_principal_id"],
            [f"{SCHEMA}.principals.tenant_id", f"{SCHEMA}.principals.id"],
            name="provider_installations_installer_fkey",
        ),
        UniqueConstraint(
            "tenant_id",
            "provider",
            "authority",
            "external_account_id",
            name="provider_installations_tenant_provider_authority_account_key",
        ),
        # Lets channel_identities.provider_installation_id's composite FK
        # require an identity to attach only to an installation of its own
        # tenant and provider; `id` alone is already the primary key.
        UniqueConstraint(
            "tenant_id",
            "provider",
            "id",
            name="provider_installations_tenant_provider_id_key",
        ),
    )

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    tenant_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey(f"{SCHEMA}.tenants.id", name="provider_installations_tenant_id_fkey")
    )
    provider: Mapped[str] = mapped_column(String)
    authority: Mapped[str] = mapped_column(String, default="", server_default="")
    external_account_id: Mapped[str] = mapped_column(String)
    display_name: Mapped[str | None] = mapped_column(default=None)
    status: Mapped[str] = mapped_column(String, default="connected", server_default="connected")
    installed_by_principal_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True), default=None
    )
    installed_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now()
    )
    disconnected_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), default=None
    )


class ChannelIdentity(Base):
    """Who Curie speaks as: one row per bot (#2909, ADR 0168 decision 1, as
    scoped by ADR 0193 decision 4).

    ``name`` is unique within the provider and tenant and is what a binding's
    ``adapter`` names (ADR 0168 decision 3): one Slack workspace with two bots
    is two installations' worth of identities sharing nothing but the tenant
    and provider, never a ``name``. ``attributes`` holds whatever that
    provider's identity needs beyond the fixed columns -- for Slack, the
    app-token reference alongside ``credential_ref``'s bot-token reference.

    ``credential_ref`` and ``webhook_verification_ref`` point into the
    deployment's secret store; the CHECKs hold them to the reference grammar
    and refuse well-known credential shapes, whoever writes them.

    ``provider_installation_id`` is nullable: a declared identity is created at
    boot unattached, since only the identity's own credential can later report
    which installation it belongs to (#3039); until then, an operator attaches
    it through the admin routes. ``installation_mismatch`` is set when a later
    report names a different installation than the identity is attached to; it
    does not detach the identity on its own.
    """

    __tablename__ = "channel_identities"
    __table_args__ = (
        CheckConstraint(_PROVIDER_CK, name="channel_identities_provider_ck"),
        CheckConstraint(
            "status IN ('active', 'disabled', 'revoked')",
            name="channel_identities_status_ck",
        ),
        _provider_reference_check("channel_identities", "credential_ref"),
        _provider_reference_check("channel_identities", "webhook_verification_ref"),
        ForeignKeyConstraint(
            ["tenant_id", "provider", "provider_installation_id"],
            [
                f"{SCHEMA}.provider_installations.tenant_id",
                f"{SCHEMA}.provider_installations.provider",
                f"{SCHEMA}.provider_installations.id",
            ],
            name="channel_identities_installation_fkey",
        ),
        UniqueConstraint(
            "tenant_id",
            "provider",
            "name",
            name="channel_identities_tenant_provider_name_key",
        ),
    )

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    tenant_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey(f"{SCHEMA}.tenants.id", name="channel_identities_tenant_id_fkey")
    )
    provider: Mapped[str] = mapped_column(String)
    # Unique with (tenant_id, provider); what a binding's `adapter` names
    # (ADR 0168 decision 3). "default" is the one identity an install need not
    # name explicitly.
    name: Mapped[str] = mapped_column(String, default="default", server_default="default")
    credential_ref: Mapped[str | None] = mapped_column(default=None)
    scopes: Mapped[list[str]] = mapped_column(JSONB, default=list, server_default="[]")
    webhook_verification_ref: Mapped[str | None] = mapped_column(default=None)
    # Provider-specific identity details that don't fit a fixed column: for
    # Slack, today just the app-token reference; later, once something
    # resolves them, the team/app/bot user ids.
    attributes: Mapped[dict[str, Any]] = mapped_column(JSONB, default=dict, server_default="{}")
    status: Mapped[str] = mapped_column(String, default="active", server_default="active")
    installation_mismatch: Mapped[bool] = mapped_column(default=False, server_default="false")
    provider_installation_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True), default=None
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now()
    )


class OidcLoginAttempt(Base):
    """One in-flight OIDC authorization-code login (#2908, ADR 0155).

    Server-side, short-lived and single-use: the row exists from the redirect to
    the IdP until the callback consumes it. It holds what the callback needs and
    the browser must not be trusted with -- the nonce the ID token has to echo
    and the PKCE verifier that makes a stolen authorization code useless -- the
    same preference for durable server state over client-held state ADR-0083
    took for console sessions. Only a HASH of ``state`` is stored, so reading
    this table does not yield a value that completes someone's login.
    """

    __tablename__ = "oidc_login_attempts"
    __table_args__ = (
        UniqueConstraint("state_hash", name="oidc_login_attempts_state_hash_key"),
        # The unauthenticated login start prunes and counts by expiry; without
        # this both scan every live attempt, so a flood makes each request dearer.
        Index("ix_oidc_login_attempts_expires_at", "expires_at"),
    )

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    # SHA-256 hex of the `state` the browser carries in the query and cookie.
    state_hash: Mapped[str] = mapped_column(String)
    nonce: Mapped[str] = mapped_column(String)
    code_verifier: Mapped[str] = mapped_column(String)
    expires_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    # Stamped by the one callback allowed to use this attempt.
    consumed_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), default=None
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now()
    )


class RemediationDeliverySurface(Base):
    """The reply surface the hook route chose for one protected delivery.

    @spec AUTOMATED-REMEDIATION-15. Written by the protected ingress (remediation
    on) for an admitted delivery, keyed by its event id, so an approval for its
    nominations is raised on the surface its ``QueuedTurn`` names. The broker's
    admission records keep their released key sets.
    """

    __tablename__ = "remediation_delivery_surfaces"

    event_id: Mapped[str] = mapped_column(String(256), primary_key=True)
    agent_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), ForeignKey(f"{SCHEMA}.agents.id", ondelete="CASCADE"), nullable=False
    )
    hook: Mapped[str] = mapped_column(String(63), nullable=False)
    reply_kind: Mapped[str] = mapped_column(Text, nullable=False)
    reply_channel: Mapped[str] = mapped_column(Text, nullable=False)
    reply_endpoint: Mapped[str | None] = mapped_column(Text, nullable=True)
    reply_adapter: Mapped[str | None] = mapped_column(Text, nullable=True)
    # The thread the receipts post into (AUTOMATED-REMEDIATION-20), recorded by
    # the ingress with the surface; NULL for a surface recorded before 0097.
    reply_conversation: Mapped[str | None] = mapped_column(Text, nullable=True)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )


class RemediationBreaker(Base):
    """One breaker on an agent's connector, tool and target key.

    @spec AUTOMATED-REMEDIATION-11. Opened on any verification outcome other
    than ``verified``; closed only through the policy's administrative route,
    which records the operator principal and a reason. At most one breaker per
    key is open.
    """

    __tablename__ = "remediation_breakers"
    __table_args__ = (
        CheckConstraint(
            "(closed_at IS NULL) = (closed_by IS NULL) "
            "AND (closed_at IS NULL) = (close_reason IS NULL)",
            name="remediation_breakers_closed_ck",
        ),
        Index(
            "uq_remediation_breakers_open",
            "agent_id",
            "connector",
            "tool",
            "target",
            unique=True,
            postgresql_where=text("closed_at IS NULL"),
        ),
    )

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    agent_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), ForeignKey(f"{SCHEMA}.agents.id", ondelete="CASCADE"), nullable=False
    )
    connector: Mapped[str] = mapped_column(Text, nullable=False)
    tool: Mapped[str] = mapped_column(Text, nullable=False)
    target: Mapped[str] = mapped_column(Text, nullable=False)
    opened_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    closed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    closed_by: Mapped[str | None] = mapped_column(Text, nullable=True)
    close_reason: Mapped[str | None] = mapped_column(Text, nullable=True)


class RemediationReservation(Base):
    """The check 11 reservation of one nomination admitted to its precondition read.

    @spec AUTOMATED-REMEDIATION-10. Taken under the per-agent admission lock in
    the transaction that admits the nomination; ``released_at`` is set when the
    nomination does not execute, after which it counts toward nothing.
    """

    __tablename__ = "remediation_reservations"
    __table_args__ = (Index("ix_remediation_reservations_agent", "agent_id", "reserved_at"),)

    nomination_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey(f"{SCHEMA}.remediation_nominations.id", ondelete="CASCADE"),
        primary_key=True,
    )
    agent_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), ForeignKey(f"{SCHEMA}.agents.id", ondelete="CASCADE"), nullable=False
    )
    hook: Mapped[str] = mapped_column(String(63), nullable=False)
    action: Mapped[str] = mapped_column(Text, nullable=False)
    target: Mapped[str] = mapped_column(Text, nullable=False)
    event_id: Mapped[str] = mapped_column(String(256), nullable=False)
    reserved_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    released_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)


class RemediationQualification(Base):
    """One qualification record of an agent's action (AUTOMATED-REMEDIATION-22).

    @spec AUTOMATED-REMEDIATION-22. For one ``(agent_id, connector, tool,
    connector_digest, verifier_sha256)``: the evidence references the API checked
    by state and digest when the record was written, the worst case statement and
    the operator principal that recorded it. Never updated; valid only while the
    acting connector's in-force digest is ``connector_digest``.
    """

    __tablename__ = "remediation_qualifications"
    __table_args__ = (
        CheckConstraint(
            "char_length(worst_case) BETWEEN 1 AND 2000",
            name="remediation_qualifications_worst_case_ck",
        ),
        CheckConstraint(
            "verifier_sha256 ~ '^[0-9a-f]{64}$'",
            name="remediation_qualifications_verifier_ck",
        ),
        CheckConstraint(
            "reversibility IN ('reversible', 'idempotent')",
            name="remediation_qualifications_reversibility_ck",
        ),
        Index("ix_remediation_qualifications_agent", "agent_id"),
    )

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True)
    agent_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), ForeignKey(f"{SCHEMA}.agents.id", ondelete="CASCADE"), nullable=False
    )
    connector: Mapped[str] = mapped_column(Text, nullable=False)
    tool: Mapped[str] = mapped_column(Text, nullable=False)
    connector_digest: Mapped[str] = mapped_column(Text, nullable=False)
    verifier_sha256: Mapped[str] = mapped_column(String(64), nullable=False)
    reversibility: Mapped[str] = mapped_column(Text, nullable=False)
    recorded_by: Mapped[str] = mapped_column(Text, nullable=False)
    worst_case: Mapped[str] = mapped_column(Text, nullable=False)
    evidence: Mapped[dict[str, Any]] = mapped_column(JSONB, nullable=False)
    # The hook, action and generation whose bounds the record was evaluated against.
    hook: Mapped[str | None] = mapped_column(String(63), nullable=True)
    action: Mapped[str | None] = mapped_column(Text, nullable=True)
    generation: Mapped[int | None] = mapped_column(BigInteger, nullable=True)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )


class RemediationQualificationVerifierRun(Base):
    """One verifier evaluation an operator started for a qualification.

    @spec AUTOMATED-REMEDIATION-22. Its samples are ``read`` executions of the
    declared verifier with ``authority_kind`` ``qualification`` and this run's
    id as ``authority_ref``, anchored on ``started_at``; the outcome is written
    once.
    """

    __tablename__ = "remediation_qualification_verifier_runs"
    __table_args__ = (
        CheckConstraint(
            "outcome IS NULL OR outcome IN ('verified', 'not-recovered', 'verifier-unavailable')",
            name="remediation_qualification_verifier_runs_outcome_ck",
        ),
        CheckConstraint(
            "(outcome IS NULL) = (decided_at IS NULL)",
            name="remediation_qualification_verifier_runs_decided_ck",
        ),
        Index(
            "ix_remediation_qualification_verifier_runs_qualification",
            "agent_id",
            "qualification_id",
        ),
    )

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    agent_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), ForeignKey(f"{SCHEMA}.agents.id", ondelete="CASCADE"), nullable=False
    )
    qualification_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), nullable=False)
    hook: Mapped[str] = mapped_column(String(63), nullable=False)
    action: Mapped[str] = mapped_column(Text, nullable=False)
    generation: Mapped[int] = mapped_column(BigInteger, nullable=False)
    verifier_sha256: Mapped[str] = mapped_column(String(64), nullable=False)
    target: Mapped[Any] = mapped_column(JSONB, nullable=False)
    started_by: Mapped[str] = mapped_column(Text, nullable=False)
    started_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    outcome: Mapped[str | None] = mapped_column(Text, nullable=True)
    decided_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)


class RemediationEscalation(Base):
    """The failure report of one remediation whose outcome is not ``verified``.

    @spec AUTOMATED-REMEDIATION-19. Written in the transaction that writes the
    outcome (``remediation_escalation.escalate``), once per nomination. It is
    what the worker remediation loop delivers to the policy's route and the
    delivery's thread. ``undo_approval_id`` is the undo approval (purpose
    ``remediation``, dedupe key ``remediation-undo:<nomination id>``) offered
    for a ``reversible`` action whose record was undoable, else null.
    """

    __tablename__ = "remediation_escalations"
    __table_args__ = (
        UniqueConstraint("nomination_id", name="uq_remediation_escalations_nomination"),
        UniqueConstraint("undo_approval_id", name="uq_remediation_escalations_undo_approval"),
        CheckConstraint(
            "outcome IN ('not-recovered', 'verifier-unavailable', 'superseded')",
            name="remediation_escalations_outcome_ck",
        ),
        CheckConstraint(
            "undo_approval_id IS NULL OR action_id IS NOT NULL",
            name="remediation_escalations_undo_ck",
        ),
        Index("ix_remediation_escalations_agent", "agent_id"),
    )

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    agent_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), ForeignKey(f"{SCHEMA}.agents.id", ondelete="CASCADE"), nullable=False
    )
    nomination_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), nullable=False)
    action_id: Mapped[uuid.UUID | None] = mapped_column(UUID(as_uuid=True), nullable=True)
    outcome: Mapped[str] = mapped_column(Text, nullable=False)
    undo_approval_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey(f"{SCHEMA}.approvals.id", ondelete="SET NULL"),
        nullable=True,
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )


class RemediationReceiptPost(Base):
    """One remediation receipt the worker loop has claimed: its lease and whether it posted.

    @spec AUTOMATED-REMEDIATION-20. Keyed by nomination and stage, so a stage
    posts once across passes, leases and worker replicas. It holds no message
    text, argument or reason; the message is rendered from the nomination row
    when it is posted.
    """

    __tablename__ = "remediation_receipt_posts"
    __table_args__ = (
        CheckConstraint(
            "stage IN ('nominated', 'refused', 'approval_requested', 'executed', 'verified', "
            "'not-recovered', 'verifier-unavailable', 'superseded', 'undo_requested', "
            "'undone', 'escalated')",
            name="remediation_receipt_posts_stage_ck",
        ),
        CheckConstraint("attempts >= 0", name="remediation_receipt_posts_attempts_ck"),
    )

    nomination_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey(f"{SCHEMA}.remediation_nominations.id", ondelete="CASCADE"),
        primary_key=True,
    )
    stage: Mapped[str] = mapped_column(Text, primary_key=True)
    attempts: Mapped[int] = mapped_column(Integer, nullable=False, server_default="0")
    error: Mapped[str | None] = mapped_column(Text, nullable=True)
    lease_owner: Mapped[str | None] = mapped_column(Text, nullable=True)
    lease_expires_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    posted_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    dead_lettered_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )


class ApprovalStatusOutbox(Base):
    """One approval status transition owed to a reply wire 1.6 binding (ADR 0309).

    Written by ``approval_status_outbox.enqueue_approval_status`` in the same
    transaction that commits the transition, and delivered by the worker's
    approval status loop to the approval's stored reply route. ``delivery_id``
    is minted once per transition and ``sequence`` grows by one per transition
    of the approval, starting at 2 (the pause notice is sequence 1 and is sent
    by the worker itself). A redelivery reuses both. ``payload`` is the
    ``ApprovalStatusUpdate`` body, display only. The row is terminal once it is
    ``delivered``, ``failed`` (retries exhausted or refused) or ``dropped`` (the
    binding left reply wire 1.6, or its adapter does not model it).
    """

    __tablename__ = "approval_status_outbox"
    __table_args__ = (
        UniqueConstraint("approval_id", "sequence", name="approval_status_outbox_sequence_key"),
        CheckConstraint("sequence >= 2", name="approval_status_outbox_sequence_ck"),
        CheckConstraint(
            "status IN ('pending', 'delivered', 'failed', 'dropped')",
            name="approval_status_outbox_status_ck",
        ),
        CheckConstraint(
            "attempts >= 0 AND attempts <= 5", name="approval_status_outbox_attempts_ck"
        ),
        CheckConstraint(
            "(status = 'pending') = (terminal_at IS NULL)",
            name="approval_status_outbox_terminal_ck",
        ),
        Index(
            "ix_approval_status_outbox_due",
            "next_attempt_at",
            postgresql_where=text("status = 'pending'"),
        ),
    )

    delivery_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True)
    approval_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey(f"{SCHEMA}.approvals.id", ondelete="CASCADE"),
        nullable=False,
    )
    sequence: Mapped[int] = mapped_column(Integer, nullable=False)
    payload: Mapped[dict[str, Any]] = mapped_column(JSONB, nullable=False)
    status: Mapped[str] = mapped_column(Text, nullable=False, server_default="pending")
    attempts: Mapped[int] = mapped_column(SmallInteger, nullable=False, server_default="0")
    next_attempt_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    lease_owner: Mapped[str | None] = mapped_column(Text, nullable=True)
    lease_expires_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    last_error: Mapped[str | None] = mapped_column(Text, nullable=True)
    terminal_reason: Mapped[str | None] = mapped_column(Text, nullable=True)
    terminal_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )


class IdentityNamespace(Base):
    """Where a provider's user ids are unique, per tenant (#2910, ADR 0198 decision 1).

    For Slack, one ``slack_workspace`` per team id, and one ``slack_enterprise``
    per Grid organization id for HTTP receivers (ADR 0252, @spec
    HTTP-INVOCATION-EXECUTION-21). ``authority`` is always the
    receiving installation's, never the event's (ADR 0198 decision 6, property
    3). Disabling a namespace keeps its links; resolution into it answers
    ``namespace_disabled`` (decision 9).
    """

    __tablename__ = "identity_namespaces"
    __table_args__ = (
        CheckConstraint(_PROVIDER_CK[:-1] + ", 'email')", name="identity_namespaces_provider_ck"),
        CheckConstraint(
            "kind IN ('slack_workspace', 'email_domain', 'slack_enterprise', 'github_host')",
            name="identity_namespaces_kind_ck",
        ),
        CheckConstraint(
            "kind <> 'email_domain' OR (provider = 'email' AND key = lower(key) AND "
            "position('@' in key) = 0)",
            name="identity_namespaces_email_domain_ck",
        ),
        CheckConstraint("status IN ('active', 'disabled')", name="identity_namespaces_status_ck"),
        CheckConstraint(
            "kind <> 'slack_workspace' OR (provider = 'slack' AND key ~ '^T[A-Z0-9]{2,}$')",
            name="identity_namespaces_slack_workspace_key_ck",
        ),
        CheckConstraint(
            "kind <> 'slack_enterprise' OR (provider = 'slack' AND key ~ '^E[A-Z0-9]{2,}$')",
            name="identity_namespaces_slack_enterprise_key_ck",
        ),
        # Operator mapped GitHub accounts, one namespace per host (#5414).
        CheckConstraint(
            "kind <> 'github_host' OR (provider = 'github' AND authority <> '' "
            "AND key = authority)",
            name="identity_namespaces_github_host_key_ck",
        ),
        CheckConstraint("length(key) > 0", name="identity_namespaces_key_ck"),
        UniqueConstraint(
            "tenant_id",
            "provider",
            "authority",
            "kind",
            "key",
            name="identity_namespaces_tenant_provider_authority_kind_key_key",
        ),
        # Target of identity_links' tenant-scoped namespace foreign key.
        UniqueConstraint("tenant_id", "id", name="identity_namespaces_tenant_id_id_key"),
    )

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    tenant_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey(f"{SCHEMA}.tenants.id", name="identity_namespaces_tenant_id_fkey")
    )
    provider: Mapped[str] = mapped_column(String)
    authority: Mapped[str] = mapped_column(String, default="", server_default="")
    kind: Mapped[str] = mapped_column(String)
    key: Mapped[str] = mapped_column(String)
    status: Mapped[str] = mapped_column(String, default="active", server_default="active")
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())


class IdentityLink(Base):
    """One native id in one namespace, bound to one principal or one bot (#2910).

    Immutable apart from ``revoked_at`` (ADR 0198 decision 5): changing a
    mapping revokes the link and creates a new one. Only active links count toward uniqueness, so a
    revoked row keeps its evidence. Every foreign key is NO ACTION, and the
    namespace, principal and bot keys carry ``tenant_id``, so no link crosses a
    tenant.
    """

    __tablename__ = "identity_links"
    __table_args__ = (
        CheckConstraint(
            "(principal_id IS NULL) <> (bot_id IS NULL)", name="identity_links_target_xor_ck"
        ),
        CheckConstraint(
            "verification_source IN ('provider_event_verified', 'admin_mapped', 'idp_directory')",
            name="identity_links_verification_source_ck",
        ),
        CheckConstraint(
            "(verification_source = 'idp_directory' AND created_by_principal_id IS NULL "
            "AND created_by_directory IS NOT NULL AND length(created_by_directory) > 0) OR "
            "(verification_source <> 'idp_directory' AND created_by_principal_id IS NOT NULL "
            "AND created_by_directory IS NULL)",
            name="identity_links_creator_ck",
        ),
        CheckConstraint("length(provider_native_id) > 0", name="identity_links_native_id_ck"),
        ForeignKeyConstraint(
            ["tenant_id", "identity_namespace_id"],
            [f"{SCHEMA}.identity_namespaces.tenant_id", f"{SCHEMA}.identity_namespaces.id"],
            name="identity_links_namespace_fkey",
        ),
        ForeignKeyConstraint(
            ["tenant_id", "principal_id"],
            [f"{SCHEMA}.principals.tenant_id", f"{SCHEMA}.principals.id"],
            name="identity_links_principal_fkey",
        ),
        ForeignKeyConstraint(
            ["tenant_id", "created_by_principal_id"],
            [f"{SCHEMA}.principals.tenant_id", f"{SCHEMA}.principals.id"],
            name="identity_links_created_by_fkey",
        ),
        ForeignKeyConstraint(
            ["tenant_id", "bot_id"],
            [f"{SCHEMA}.agents.tenant_id", f"{SCHEMA}.agents.id"],
            name="identity_links_bot_fkey",
        ),
        Index(
            "identity_links_active_native_key",
            "identity_namespace_id",
            "provider_native_id",
            unique=True,
            postgresql_where=text("revoked_at IS NULL"),
        ),
    )

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    tenant_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True))
    identity_namespace_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True))
    provider_native_id: Mapped[str] = mapped_column(String)
    principal_id: Mapped[uuid.UUID | None] = mapped_column(UUID(as_uuid=True), default=None)
    bot_id: Mapped[uuid.UUID | None] = mapped_column(UUID(as_uuid=True), default=None)
    verification_source: Mapped[str] = mapped_column(String)
    created_by_principal_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True), default=None
    )
    created_by_directory: Mapped[str | None] = mapped_column(default=None)
    display_label: Mapped[str | None] = mapped_column(String, default=None)
    verified_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now()
    )
    revoked_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), default=None)


class TenantIdentityProvider(Base):
    """Versioned authority configuration, separate from its directory projection."""

    __tablename__ = "tenant_identity_providers"
    __table_args__ = (
        CheckConstraint("version >= 1", name="tenant_identity_providers_version_ck"),
        CheckConstraint("identity_epoch >= 0", name="tenant_identity_providers_identity_epoch_ck"),
        CheckConstraint("lifecycle_generation >= 0", name="tenant_identity_providers_lifecycle_ck"),
        CheckConstraint(
            "http_selection IS NULL OR jsonb_typeof(http_selection) = 'object'",
            name="tenant_identity_providers_http_object_ck",
        ),
        CheckConstraint(
            "(http_selection IS NULL AND governed_domains IS NOT NULL AND managed_by IS NOT NULL) "
            "OR (http_selection IS NOT NULL AND lifecycle_generation >= 1)",
            name="tenant_identity_providers_owner_ck",
        ),
    )
    tenant_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey(f"{SCHEMA}.tenants.id"), primary_key=True
    )
    issuer: Mapped[str] = mapped_column(String)
    governed_domains: Mapped[list[str] | None] = mapped_column(JSONB(none_as_null=True))
    managed_by: Mapped[str | None] = mapped_column(String)
    # @spec HTTP-PRINCIPAL-ADOPTION-V1-2.
    http_selection: Mapped[dict[str, Any] | None] = mapped_column(JSONB(none_as_null=True))
    lifecycle_generation: Mapped[int] = mapped_column(BigInteger, default=0, server_default="0")
    version: Mapped[int] = mapped_column(Integer, default=1, server_default="1")

    # Shared channel-account ownership spans teams, so team epochs cannot fence it.
    identity_epoch: Mapped[int] = mapped_column(BigInteger, default=0, server_default="0")


class IdentityAuditEvent(Base):
    """Immutable identity evidence; the writer shares its caller's transaction."""

    __tablename__ = "identity_audit_events"
    __table_args__ = (
        ForeignKeyConstraint(
            ["tenant_id", "principal_id"],
            [f"{SCHEMA}.principals.tenant_id", f"{SCHEMA}.principals.id"],
            name="identity_audit_principal_fkey",
        ),
        ForeignKeyConstraint(
            ["tenant_id", "team_id"],
            [f"{SCHEMA}.teams.tenant_id", f"{SCHEMA}.teams.id"],
            name="identity_audit_team_fkey",
        ),
    )
    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    tenant_id: Mapped[uuid.UUID] = mapped_column(ForeignKey(f"{SCHEMA}.tenants.id"))
    event_type: Mapped[str] = mapped_column(String)
    actor: Mapped[str] = mapped_column(String)
    principal_id: Mapped[uuid.UUID | None] = mapped_column(UUID(as_uuid=True), default=None)
    team_id: Mapped[uuid.UUID | None] = mapped_column(UUID(as_uuid=True), default=None)
    details: Mapped[dict[str, Any]] = mapped_column(JSONB, default=dict, server_default="{}")
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())


class GithubLinkState(Base):
    __tablename__ = "github_link_states"
    __table_args__ = (
        ForeignKeyConstraint(
            ["tenant_id", "principal_id"],
            [f"{SCHEMA}.principals.tenant_id", f"{SCHEMA}.principals.id"],
            name="github_link_states_principal_fkey",
        ),
    )

    state_hash: Mapped[str] = mapped_column(String(64), primary_key=True)
    tenant_id: Mapped[uuid.UUID] = mapped_column(ForeignKey(f"{SCHEMA}.tenants.id"))
    principal_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True))
    expires_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    consumed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), default=None)


class IdentityConnectToken(Base):
    """Hashed single-use proof binding one channel account to an OIDC sign-in."""

    __tablename__ = "identity_connect_tokens"
    __table_args__ = (
        ForeignKeyConstraint(
            ["tenant_id", "identity_namespace_id"],
            [f"{SCHEMA}.identity_namespaces.tenant_id", f"{SCHEMA}.identity_namespaces.id"],
            name="identity_connect_namespace_fkey",
        ),
        ForeignKeyConstraint(
            ["tenant_id", "verified_principal_id"],
            [f"{SCHEMA}.principals.tenant_id", f"{SCHEMA}.principals.id"],
            name="identity_connect_principal_fkey",
        ),
    )
    token_hash: Mapped[str] = mapped_column(String, primary_key=True)
    tenant_id: Mapped[uuid.UUID] = mapped_column(ForeignKey(f"{SCHEMA}.tenants.id"))
    identity_namespace_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True))
    provider_native_id: Mapped[str] = mapped_column(String)
    idp_issuer: Mapped[str] = mapped_column(String)
    slack_display_name: Mapped[str | None] = mapped_column(Text, default=None)
    slack_handle: Mapped[str | None] = mapped_column(Text, default=None)
    slack_workspace_name: Mapped[str | None] = mapped_column(Text, default=None)
    expires_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    consumed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), default=None)
    browser_proof_hash: Mapped[str | None] = mapped_column(String(64), default=None)
    verified_email: Mapped[str | None] = mapped_column(String(320), default=None)
    verified_principal_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True), default=None
    )
    verified_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), default=None)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())


class FactoryBaseTransition(Base):
    """One durable, leased rewrite and retarget of a factory lineage."""

    __tablename__ = "factory_base_transitions"
    __table_args__ = (
        CheckConstraint(
            "phase IN ('pending','prepared','pushed','retargeted','ci_prepared',"
            "'ci_pushed','applied','conflict','refused')",
            name="factory_base_transitions_phase_ck",
        ),
        CheckConstraint(
            "version >= 1 AND attempts >= 0", name="factory_base_transitions_version_ck"
        ),
        CheckConstraint(
            "base_source IN ('label','default')", name="factory_base_transitions_source_ck"
        ),
        Index(
            "uq_factory_base_transitions_active_item",
            "work_item_id",
            unique=True,
            postgresql_where=text("phase NOT IN ('applied','conflict','refused')"),
        ),
        Index(
            "uq_factory_base_transitions_active_lineage",
            "lineage_id",
            unique=True,
            postgresql_where=text("phase NOT IN ('applied','conflict','refused')"),
        ),
    )

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    work_item_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey(f"{SCHEMA}.work_items.id", ondelete="CASCADE")
    )
    request_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey(f"{SCHEMA}.execution_requests.id", ondelete="CASCADE")
    )
    ci_request_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey(f"{SCHEMA}.execution_requests.id", ondelete="CASCADE")
    )
    lineage_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey(f"{SCHEMA}.thread_publication_lineages.id", ondelete="CASCADE")
    )
    phase: Mapped[str] = mapped_column(Text, default="pending", server_default="pending")
    version: Mapped[int] = mapped_column(default=1, server_default="1")
    owner: Mapped[str | None] = mapped_column(Text, default=None)
    lease_expires_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), default=None)
    repository_snapshot: Mapped[dict[str, Any] | None] = mapped_column(JSONB, default=None)
    old_base_ref: Mapped[str] = mapped_column(Text)
    old_base_sha: Mapped[str] = mapped_column(Text)
    old_head_sha: Mapped[str] = mapped_column(Text)
    target_base_ref: Mapped[str] = mapped_column(Text)
    target_base_sha: Mapped[str] = mapped_column(Text)
    base_source: Mapped[str] = mapped_column(Text)
    branch: Mapped[str] = mapped_column(Text)
    pull_request_number: Mapped[str] = mapped_column(Text)
    committer_name: Mapped[str] = mapped_column(Text)
    committer_email: Mapped[str] = mapped_column(Text)
    committer_time: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    rebased_head_sha: Mapped[str | None] = mapped_column(Text, default=None)
    verification_head_sha: Mapped[str | None] = mapped_column(Text, default=None)
    changed_paths: Mapped[list[str]] = mapped_column(JSONB, default=list, server_default="[]")
    prepared_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), default=None)
    pushed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), default=None)
    retargeted_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), default=None)
    ci_pushed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), default=None)
    applied_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), default=None)
    outcome_ready_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), default=None)
    ci_ready_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), default=None)
    ci_settled_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), default=None)
    refusal_noticed_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), default=None
    )
    error_code: Mapped[str | None] = mapped_column(Text, default=None)
    attempts: Mapped[int] = mapped_column(default=0, server_default="0")
    next_attempt_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now()
    )


class WorkspaceRecoveryInstallation(Base):
    __tablename__ = "workspace_recovery_installation"
    __table_args__ = (CheckConstraint("id = 1", name="recovery_installation_singleton_ck"),)

    id: Mapped[int] = mapped_column(Integer, primary_key=True, server_default="1")


class WorkspaceRecoveryGroup(Base):
    __tablename__ = "workspace_recovery_groups"
    __table_args__ = (
        ForeignKeyConstraint(
            ["work_item_id", "last_good_checkpoint_id"],
            [f"{SCHEMA}.workspace_recovery_checkpoints.work_item_id",
             f"{SCHEMA}.workspace_recovery_checkpoints.id"],
            name="recovery_group_last_good_fkey", use_alter=True,
        ),
    )

    work_item_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey(f"{SCHEMA}.work_items.id", ondelete="RESTRICT"), primary_key=True
    )
    repository_provider: Mapped[str] = mapped_column(Text)
    repository_host: Mapped[str] = mapped_column(Text)
    repository_project_id: Mapped[str] = mapped_column(Text)
    repository_path: Mapped[str] = mapped_column(Text)
    base_commit: Mapped[str] = mapped_column(String(64))
    target_branch: Mapped[str] = mapped_column(Text)
    last_good_checkpoint_id: Mapped[uuid.UUID | None] = mapped_column(UUID(as_uuid=True))


class WorkspaceRecoveryCheckpoint(Base):
    __tablename__ = "workspace_recovery_checkpoints"
    __table_args__ = (
        UniqueConstraint("work_item_id", "id", name="recovery_checkpoint_group_id_key"),
        UniqueConstraint("source_request_id", "idempotency_key",
                         name="recovery_checkpoint_idempotency_key"),
        CheckConstraint("status IN ('staging', 'complete', 'tombstoned')",
                        name="recovery_checkpoint_status_ck"),
        CheckConstraint("runtime_epoch >= 1 AND dispatch_generation >= 1 AND version >= 1",
                        name="recovery_checkpoint_authority_ck"),
        CheckConstraint("char_length(idempotency_key) BETWEEN 1 AND 256",
                        name="recovery_checkpoint_idempotency_length_ck"),
        CheckConstraint("content_sha256 ~ '^[0-9a-f]{64}$'",
                        name="recovery_checkpoint_digest_ck"),
        CheckConstraint("(completed_at IS NULL) = (expires_at IS NULL) AND "
                        "(status <> 'complete' OR completed_at IS NOT NULL)",
                        name="recovery_checkpoint_completion_ck"),
        Index("recovery_checkpoint_one_staging", "work_item_id", unique=True,
              postgresql_where=text("status = 'staging'")),
    )

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    work_item_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey(f"{SCHEMA}.workspace_recovery_groups.work_item_id", ondelete="RESTRICT")
    )
    source_request_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey(f"{SCHEMA}.execution_requests.id", ondelete="RESTRICT")
    )
    runtime_epoch: Mapped[int] = mapped_column(BigInteger)
    dispatch_generation: Mapped[int] = mapped_column(BigInteger)
    idempotency_key: Mapped[str] = mapped_column(String(256))
    content_sha256: Mapped[str] = mapped_column(String(64))
    version: Mapped[int] = mapped_column(BigInteger, default=1, server_default="1")
    includes_base: Mapped[bool] = mapped_column(default=False, server_default="false")
    status: Mapped[str] = mapped_column(String(16), default="staging", server_default="staging")
    capture_deadline: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    staging_expires_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    completed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    expires_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))


class WorkspaceRecoveryObject(Base):
    __tablename__ = "workspace_recovery_objects"
    __table_args__ = (
        ForeignKeyConstraint(
            ["work_item_id", "checkpoint_id"],
            [f"{SCHEMA}.workspace_recovery_checkpoints.work_item_id",
             f"{SCHEMA}.workspace_recovery_checkpoints.id"],
            name="recovery_object_checkpoint_fkey", ondelete="RESTRICT",
        ),
        CheckConstraint("kind IN ('base', 'patch', 'manifest') AND "
                        "((kind = 'base') = (checkpoint_id IS NULL))",
                        name="recovery_object_kind_ck"),
        CheckConstraint("size_bytes >= 0 AND sha256 ~ '^[0-9a-f]{64}$'",
                        name="recovery_object_descriptor_ck"),
        CheckConstraint("status IN ('staging', 'complete', 'tombstoned', 'claimed')",
                        name="recovery_object_status_ck"),
        CheckConstraint("version >= 0 AND ((status = 'claimed' AND claim_id IS NOT NULL "
                        "AND collector_id IS NOT NULL AND claimed_until IS NOT NULL) OR "
                        "(status <> 'claimed' AND claim_id IS NULL AND collector_id IS NULL "
                        "AND claimed_until IS NULL))",
                        name="recovery_object_claim_ck"),
        UniqueConstraint("checkpoint_id", "kind", name="recovery_object_checkpoint_kind_key"),
        Index("recovery_object_one_base", "work_item_id", unique=True,
              postgresql_where=text("kind = 'base'")),
        Index("recovery_object_group", "work_item_id"),
    )

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    work_item_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey(f"{SCHEMA}.workspace_recovery_groups.work_item_id", ondelete="RESTRICT")
    )
    checkpoint_id: Mapped[uuid.UUID | None] = mapped_column(UUID(as_uuid=True))
    kind: Mapped[str] = mapped_column(String(16))
    key: Mapped[str] = mapped_column(String(512), unique=True)
    size_bytes: Mapped[int] = mapped_column(BigInteger)
    sha256: Mapped[str] = mapped_column(String(64))
    status: Mapped[str] = mapped_column(String(16), default="staging", server_default="staging")
    staging_expires_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    claim_id: Mapped[uuid.UUID | None] = mapped_column(UUID(as_uuid=True))
    collector_id: Mapped[str | None] = mapped_column(String(256))
    claimed_until: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    version: Mapped[int] = mapped_column(BigInteger, default=0, server_default="0")


class WorkspaceRecoveryReader(Base):
    __tablename__ = "workspace_recovery_readers"
    __table_args__ = (
        ForeignKeyConstraint(
            ["work_item_id", "checkpoint_id"],
            [f"{SCHEMA}.workspace_recovery_checkpoints.work_item_id",
             f"{SCHEMA}.workspace_recovery_checkpoints.id"],
            name="recovery_reader_checkpoint_fkey", ondelete="RESTRICT",
        ),
        UniqueConstraint("work_item_id", "checkpoint_id", "holder_id",
                         name="recovery_reader_holder_key"),
    )

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    work_item_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey(f"{SCHEMA}.workspace_recovery_groups.work_item_id", ondelete="RESTRICT")
    )
    checkpoint_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True))
    holder_id: Mapped[str] = mapped_column(String(256))
    expires_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))


class PublicationCandidateInstallation(Base):
    __tablename__ = "publication_candidate_installation"
    __table_args__ = (
        CheckConstraint("id = 1", name="publication_candidate_installation_singleton_ck"),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, server_default="1")


class PublicationCandidateOutcome(Base):
    __tablename__ = "publication_candidate_outcomes"
    __table_args__ = (
        CheckConstraint(
            "char_length(code) BETWEEN 1 AND 128", name="publication_candidate_outcome_code_ck"
        ),
    )

    work_item_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey(f"{SCHEMA}.work_items.id", ondelete="CASCADE"), primary_key=True
    )
    code: Mapped[str] = mapped_column(String(128))
    recorded_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))


class PublicationCandidateGroup(Base):
    __tablename__ = "publication_candidate_groups"
    __table_args__ = (
        CheckConstraint(
            "char_length(repository_provider) BETWEEN 1 AND 256 AND "
            "char_length(repository_host) BETWEEN 1 AND 256 AND "
            "char_length(repository_project_id) BETWEEN 1 AND 256 AND "
            "char_length(repository_path) BETWEEN 1 AND 2048 AND "
            "char_length(target_branch) BETWEEN 1 AND 1024",
            name="publication_candidate_group_identity_ck",
        ),
        CheckConstraint(
            "base_commit ~ '^([0-9a-f]{40}|[0-9a-f]{64})$' AND base_sha256 ~ '^[0-9a-f]{64}$'",
            name="publication_candidate_group_base_ck",
        ),
    )

    work_item_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey(f"{SCHEMA}.work_items.id", ondelete="RESTRICT"), primary_key=True
    )
    repository_provider: Mapped[str] = mapped_column(Text)
    repository_host: Mapped[str] = mapped_column(Text)
    repository_project_id: Mapped[str] = mapped_column(Text)
    repository_path: Mapped[str] = mapped_column(Text)
    base_commit: Mapped[str] = mapped_column(String(64))
    target_branch: Mapped[str] = mapped_column(Text)
    base_sha256: Mapped[str] = mapped_column(String(64))


class PublicationCandidate(Base):
    __tablename__ = "publication_candidates"
    __table_args__ = (
        UniqueConstraint("work_item_id", "id", name="publication_candidate_group_id_key"),
        # A withdrawn capture frees its dedupe key, so a redelivery retains afresh.
        Index(
            "publication_candidate_idempotency_key",
            "origin_request_id",
            "idempotency_key",
            unique=True,
            postgresql_where=text("status <> 'tombstoned'"),
        ),
        CheckConstraint(
            "status IN ('staging', 'complete', 'tombstoned')",
            name="publication_candidate_status_ck",
        ),
        CheckConstraint(
            "runtime_epoch >= 1 AND dispatch_generation >= 1 AND version >= 1",
            name="publication_candidate_authority_ck",
        ),
        CheckConstraint(
            "char_length(idempotency_key) BETWEEN 1 AND 256",
            name="publication_candidate_idempotency_length_ck",
        ),
        CheckConstraint(
            "content_sha256 ~ '^[0-9a-f]{64}$'", name="publication_candidate_digest_ck"
        ),
        CheckConstraint(
            "char_length(title) <= 256 AND char_length(body) <= 65536 AND "
            "CASE WHEN jsonb_typeof(changed_paths) = 'array' "
            "THEN jsonb_array_length(changed_paths) <= 4096 ELSE false END AND "
            "octet_length(changed_paths::text) <= 1048576",
            name="publication_candidate_metadata_ck",
        ),
        CheckConstraint(
            "(status <> 'complete' OR completed_at IS NOT NULL) AND "
            "(expires_at IS NULL OR completed_at IS NOT NULL)",
            name="publication_candidate_completion_ck",
        ),
        CheckConstraint(
            "(previous_owner_request_id IS NULL) = (owner_transferred_at IS NULL)",
            name="publication_candidate_transfer_ck",
        ),
        Index(
            "publication_candidate_one_staging",
            "work_item_id",
            unique=True,
            postgresql_where=text("status = 'staging'"),
        ),
    )

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    work_item_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey(f"{SCHEMA}.publication_candidate_groups.work_item_id", ondelete="RESTRICT")
    )
    origin_request_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey(f"{SCHEMA}.execution_requests.id", ondelete="RESTRICT")
    )
    owner_request_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey(f"{SCHEMA}.execution_requests.id", ondelete="RESTRICT")
    )
    previous_owner_request_id: Mapped[uuid.UUID | None] = mapped_column(
        ForeignKey(f"{SCHEMA}.execution_requests.id", ondelete="RESTRICT")
    )
    owner_transferred_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    runtime_epoch: Mapped[int] = mapped_column(BigInteger)
    dispatch_generation: Mapped[int] = mapped_column(BigInteger)
    idempotency_key: Mapped[str] = mapped_column(String(256))
    content_sha256: Mapped[str] = mapped_column(String(64))
    changed_paths: Mapped[list[str]] = mapped_column(JSONB)
    contains_workflow_files: Mapped[bool] = mapped_column()
    title: Mapped[str] = mapped_column(String(256))
    body: Mapped[str] = mapped_column(Text)
    includes_base: Mapped[bool] = mapped_column(default=False, server_default="false")
    version: Mapped[int] = mapped_column(BigInteger, default=1, server_default="1")
    status: Mapped[str] = mapped_column(String(16), default="staging", server_default="staging")
    capture_deadline: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    staging_expires_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    completed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    expires_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))


class PublicationCandidateObject(Base):
    __tablename__ = "publication_candidate_objects"
    __table_args__ = (
        ForeignKeyConstraint(
            ["work_item_id", "candidate_id"],
            [
                f"{SCHEMA}.publication_candidates.work_item_id",
                f"{SCHEMA}.publication_candidates.id",
            ],
            name="publication_candidate_object_candidate_fkey",
            ondelete="RESTRICT",
        ),
        CheckConstraint(
            "kind IN ('base', 'patch') AND ((kind = 'base') = (candidate_id IS NULL))",
            name="publication_candidate_object_kind_ck",
        ),
        CheckConstraint(
            "size_bytes >= 0 AND sha256 ~ '^[0-9a-f]{64}$'",
            name="publication_candidate_object_descriptor_ck",
        ),
        CheckConstraint(
            "key LIKE 'publication-candidates/%'", name="publication_candidate_object_key_ck"
        ),
        CheckConstraint(
            "status IN ('staging', 'complete', 'tombstoned', 'claimed')",
            name="publication_candidate_object_status_ck",
        ),
        CheckConstraint(
            "version >= 0 AND ((status = 'claimed' AND claim_id IS NOT NULL "
            "AND collector_id IS NOT NULL AND claimed_until IS NOT NULL) OR "
            "(status <> 'claimed' AND claim_id IS NULL AND collector_id IS NULL "
            "AND claimed_until IS NULL))",
            name="publication_candidate_object_claim_ck",
        ),
        UniqueConstraint(
            "candidate_id", "kind", name="publication_candidate_object_candidate_kind_key"
        ),
        Index(
            "publication_candidate_object_one_base",
            "work_item_id",
            unique=True,
            # One live base; a withdrawn base awaits collection beside its successor.
            postgresql_where=text("kind = 'base' AND status IN ('staging', 'complete')"),
        ),
        Index("publication_candidate_object_group", "work_item_id"),
    )

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    work_item_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey(f"{SCHEMA}.publication_candidate_groups.work_item_id", ondelete="RESTRICT")
    )
    candidate_id: Mapped[uuid.UUID | None] = mapped_column(UUID(as_uuid=True))
    kind: Mapped[str] = mapped_column(String(16))
    key: Mapped[str] = mapped_column(String(512), unique=True)
    size_bytes: Mapped[int] = mapped_column(BigInteger)
    sha256: Mapped[str] = mapped_column(String(64))
    status: Mapped[str] = mapped_column(String(16), default="staging", server_default="staging")
    staging_expires_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    claim_id: Mapped[uuid.UUID | None] = mapped_column(UUID(as_uuid=True))
    collector_id: Mapped[str | None] = mapped_column(String(256))
    claimed_until: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    version: Mapped[int] = mapped_column(BigInteger, default=0, server_default="0")


class PublicationCandidateReader(Base):
    __tablename__ = "publication_candidate_readers"
    __table_args__ = (
        ForeignKeyConstraint(
            ["work_item_id", "candidate_id"],
            [
                f"{SCHEMA}.publication_candidates.work_item_id",
                f"{SCHEMA}.publication_candidates.id",
            ],
            name="publication_candidate_reader_candidate_fkey",
            ondelete="RESTRICT",
        ),
        UniqueConstraint(
            "work_item_id",
            "candidate_id",
            "holder_id",
            name="publication_candidate_reader_holder_key",
        ),
    )

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    work_item_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey(f"{SCHEMA}.publication_candidate_groups.work_item_id", ondelete="RESTRICT")
    )
    candidate_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True))
    holder_id: Mapped[str] = mapped_column(String(256))
    expires_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))


class FactoryFactObservation(Base):
    __tablename__ = "factory_fact_observations"
    __table_args__ = (
        CheckConstraint(
            "kind IN ('tool', 'model_credit')", name="factory_fact_observation_kind_ck"
        ),
        CheckConstraint(
            "subject_digest ~ '^sha256:[0-9a-f]{64}$'", name="factory_fact_observation_digest_ck"
        ),
        {"schema": SCHEMA},
    )

    kind: Mapped[str] = mapped_column(Text, primary_key=True)
    agent_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey(f"{SCHEMA}.agents.id", ondelete="CASCADE"), primary_key=True
    )
    scope: Mapped[str] = mapped_column(Text, primary_key=True)
    item: Mapped[str] = mapped_column(Text, primary_key=True)
    subject_digest: Mapped[str] = mapped_column(Text)
    state: Mapped[str] = mapped_column(Text)
    reason: Mapped[str | None] = mapped_column(Text)
    observed_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    expires_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))


class FactoryFactsRequest(Base):
    __tablename__ = "factory_facts_requests"
    __table_args__ = (
        CheckConstraint("state IN ('owed', 'answered')", name="factory_facts_request_state_ck"),
        Index(
            "ix_factory_facts_actor_window",
            "tracker_host",
            "repository_id",
            "actor_id",
            "answered_at",
        ),
        {"schema": SCHEMA},
    )

    tracker_host: Mapped[str] = mapped_column(Text, primary_key=True)
    repository_id: Mapped[str] = mapped_column(Text, primary_key=True)
    issue_number: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    trigger_label: Mapped[str] = mapped_column(Text, primary_key=True)
    request_comment_id: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    digest: Mapped[str] = mapped_column(Text)
    actor_id: Mapped[str] = mapped_column(Text)
    state: Mapped[str] = mapped_column(Text, default="owed")
    answer_comment_id: Mapped[str | None] = mapped_column(Text, default=None)
    answered_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), default=None)


class FactoryVoiceDraft(Base):
    """One recognition and confirmation receipt per original provider message."""

    __tablename__ = "factory_voice_drafts"
    __table_args__ = (
        CheckConstraint(
            "(admission_id IS NOT NULL) = (status = 'confirmed') "
            "AND (disposition IS NOT NULL) = (admission_id IS NOT NULL) "
            "AND disposition IN ('queued', 'applied')",
            name="factory_voice_receipt_ck",
        ),
        CheckConstraint(
            "status IN ('recognizing', 'delivering', 'ready') "
            "OR (source IS NULL AND transcript IS NULL AND media_sha256 IS NULL)",
            name="factory_voice_terminal_ck",
        ),
        Index("ix_factory_voice_expiry", "expires_at", postgresql_where=text("source IS NOT NULL")),
        Index(
            "ix_factory_voice_claim",
            "surface",
            "retry_at",
            "created_at",
            postgresql_where=text("status IN ('recognizing', 'delivering')"),
        ),
        {"schema": SCHEMA},
    )

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True)
    source_key: Mapped[str] = mapped_column(String(64), unique=True)
    code_prefix: Mapped[str] = mapped_column(String(12), unique=True)
    tenant_hash: Mapped[str] = mapped_column(String(64))
    actor_hash: Mapped[str] = mapped_column(String(64))
    audience_hash: Mapped[str] = mapped_column(String(64))
    surface: Mapped[str] = mapped_column(Text)
    source: Mapped[dict[str, Any] | None] = mapped_column(JSONB(none_as_null=True))
    media_sha256: Mapped[str | None] = mapped_column(String(64))
    transcript: Mapped[str | None] = mapped_column(Text)
    version: Mapped[int] = mapped_column(Integer)
    status: Mapped[str] = mapped_column(Text)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    expires_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    lease_id: Mapped[uuid.UUID | None] = mapped_column(UUID(as_uuid=True))
    lease_until: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    retry_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    admission_id: Mapped[uuid.UUID | None] = mapped_column(UUID(as_uuid=True))
    disposition: Mapped[str | None] = mapped_column(Text)
    refusal: Mapped[str | None] = mapped_column(Text)


class HostedConnectorRegistration(Base):
    """Immutable UUID identity and operator proof configuration for one hosted connector.

    ADR 0297: every hosted connector registration allocates one persistent UUID
    whose audience URN is ``urn:curie:connector:<tenant_id>:<id>``. The proxy
    private key is never stored here; only the derived or externally registered
    Ed25519 public key (unpadded base64url raw 32 bytes) is persisted.
    """

    __tablename__ = "hosted_connector_registrations"
    __table_args__ = (
        ForeignKeyConstraint(
            ["tenant_id", "agent_id"],
            [f"{SCHEMA}.agents.tenant_id", f"{SCHEMA}.agents.id"],
            name="hosted_connector_registrations_tenant_agent_fkey",
            ondelete="CASCADE",
        ),
        UniqueConstraint(
            "agent_id",
            "connector",
            name="hosted_connector_registrations_agent_connector_key",
        ),
        CheckConstraint(
            "char_length(connector) BETWEEN 1 AND 63",
            name="hosted_connector_registrations_connector_ck",
        ),
        CheckConstraint(
            "proxy_key_generation >= 1",
            name="hosted_connector_registrations_proxy_key_generation_ck",
        ),
        CheckConstraint(
            "state_token_generation >= 1",
            name="hosted_connector_registrations_state_token_generation_ck",
        ),
        CheckConstraint(
            "admitted_agents IS NULL OR jsonb_typeof(admitted_agents) = 'array'",
            name="hosted_connector_registrations_admitted_agents_ck",
        ),
        CheckConstraint(
            "peer_callers IS NULL OR jsonb_typeof(peer_callers) = 'array'",
            name="hosted_connector_registrations_peer_callers_ck",
        ),
        CheckConstraint(
            "peer_credential_sha256 IS NULL OR peer_credential_sha256 ~ '^[0-9a-f]{64}$'",
            name="hosted_connector_registrations_peer_credential_sha256_ck",
        ),
        Index("ix_hosted_connector_registrations_tenant_id", "tenant_id"),
        Index(
            "ux_hosted_connector_registrations_peer_credential_sha256",
            "peer_credential_sha256",
            unique=True,
            postgresql_where=text("peer_credential_sha256 IS NOT NULL"),
        ),
        {"schema": SCHEMA},
    )

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    tenant_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True))
    agent_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True))
    connector: Mapped[str] = mapped_column(Text)
    proof_required: Mapped[bool] = mapped_column(default=False, server_default="false")
    proxy_key_generation: Mapped[int] = mapped_column(Integer, default=1, server_default="1")
    state_token_generation: Mapped[int] = mapped_column(Integer, default=1, server_default="1")
    proxy_public_key: Mapped[str | None] = mapped_column(Text, default=None)
    admitted_agents: Mapped[list[str] | None] = mapped_column(JSONB, default=None)
    # ADR 0297 hosted peer calls: the registration IDs admitted to call this
    # connector as a peer, this connector's rendered caller-proxy MCP URL and
    # its operator-configured upload URL. A calling connector's peer-exchange
    # credential is stored only as the SHA-256 of its bytes.
    peer_callers: Mapped[list[str] | None] = mapped_column(JSONB, default=None)
    peer_mcp_url: Mapped[str | None] = mapped_column(Text, default=None)
    peer_upload_url: Mapped[str | None] = mapped_column(Text, default=None)
    peer_credential_sha256: Mapped[str | None] = mapped_column(Text, default=None)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now()
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), onupdate=func.now()
    )


class ConnectorApprovalRedemption(Base):
    """The one execution grant and redeemed approval assertion of a proof approval.

    ADR 0297: the worker registers the single execution grant of an approved,
    proof-required resume against its approval row. The caller proxy redeems it
    once; the redeeming transaction spends the grant and stores the signed
    assertion bytes, nonce and expiry together, so an identical retry by the
    same destination before expiry gets the original bytes.
    """

    __tablename__ = "connector_approval_redemptions"
    __table_args__ = (
        UniqueConstraint("grant_jti", name="connector_approval_redemptions_grant_jti_key"),
        UniqueConstraint("nonce", name="connector_approval_redemptions_nonce_key"),
        CheckConstraint(
            "(redeemed_at IS NULL AND assertion IS NULL AND nonce IS NULL "
            "AND expires_at IS NULL AND destination_audience IS NULL) OR "
            "(redeemed_at IS NOT NULL AND assertion IS NOT NULL AND nonce IS NOT NULL "
            "AND expires_at IS NOT NULL AND destination_audience IS NOT NULL)",
            name="connector_approval_redemptions_redeemed_ck",
        ),
        {"schema": SCHEMA},
    )

    approval_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey(
            f"{SCHEMA}.approvals.id",
            ondelete="CASCADE",
            name="connector_approval_redemptions_approval_id_fkey",
        ),
        primary_key=True,
    )
    grant_jti: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True))
    grant_exp: Mapped[int] = mapped_column(BigInteger)
    registered_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now()
    )
    destination_audience: Mapped[str | None] = mapped_column(Text, default=None)
    redeemed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), default=None)
    assertion: Mapped[str | None] = mapped_column(Text, default=None)
    nonce: Mapped[uuid.UUID | None] = mapped_column(UUID(as_uuid=True), default=None)
    expires_at: Mapped[int | None] = mapped_column(BigInteger, default=None)


class FactoryAutonomyPolicy(Base):
    """One factory's autonomy default and its policy version (ADR 0299).

    ``version`` counts every change to the default, to any workflow override
    and every enrollment. The who and when describe the default's last change
    and stay null until a person sets the default itself.
    """

    __tablename__ = "factory_autonomy_policies"
    __table_args__ = (
        CheckConstraint(
            "default_level BETWEEN 0 AND 4", name="factory_autonomy_policies_default_level_ck"
        ),
        CheckConstraint("version >= 1", name="factory_autonomy_policies_version_ck"),
        CheckConstraint(
            "(updated_by_id IS NULL) = (updated_by_login IS NULL) "
            "AND (updated_by_id IS NULL) = (updated_at IS NULL) "
            "AND (updated_by_id IS NULL OR length(btrim(updated_by_id)) > 0) "
            "AND (updated_by_login IS NULL OR length(btrim(updated_by_login)) > 0)",
            name="factory_autonomy_policies_updated_ck",
        ),
        {"schema": SCHEMA},
    )

    agent_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey(
            f"{SCHEMA}.agents.id",
            ondelete="CASCADE",
            name="factory_autonomy_policies_agent_id_fkey",
        ),
        primary_key=True,
    )
    default_level: Mapped[int] = mapped_column(SmallInteger)
    version: Mapped[int] = mapped_column(Integer)
    updated_by_id: Mapped[str | None] = mapped_column(Text, default=None)
    updated_by_login: Mapped[str | None] = mapped_column(Text, default=None)
    updated_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), default=None)


class FactoryAutonomyWorkflow(Base):
    """One CI workflow enrolled in a factory's autonomy policy (ADR 0299).

    Identity is the repository's (kind, host, project id) and the workflow id;
    ``repo_path`` is display only. A null ``override_level`` inherits the
    factory default.
    """

    __tablename__ = "factory_autonomy_workflows"
    __table_args__ = (
        CheckConstraint("workflow_id > 0", name="factory_autonomy_workflows_workflow_id_ck"),
        CheckConstraint(
            "override_level IS NULL OR override_level BETWEEN 0 AND 4",
            name="factory_autonomy_workflows_override_level_ck",
        ),
        CheckConstraint(
            "length(btrim(repo_kind)) > 0 AND length(btrim(repo_host)) > 0 "
            "AND length(btrim(repo_project_id)) > 0 AND length(btrim(repo_path)) > 0 "
            "AND length(btrim(updated_by_id)) > 0 AND length(btrim(updated_by_login)) > 0",
            name="factory_autonomy_workflows_identity_ck",
        ),
        {"schema": SCHEMA},
    )

    agent_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey(
            f"{SCHEMA}.factory_autonomy_policies.agent_id",
            ondelete="CASCADE",
            name="factory_autonomy_workflows_agent_id_fkey",
        ),
        primary_key=True,
    )
    repo_kind: Mapped[str] = mapped_column(Text, primary_key=True)
    repo_host: Mapped[str] = mapped_column(Text, primary_key=True)
    repo_project_id: Mapped[str] = mapped_column(Text, primary_key=True)
    workflow_id: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    repo_path: Mapped[str] = mapped_column(Text)
    override_level: Mapped[int | None] = mapped_column(SmallInteger, default=None)
    enrolled_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now()
    )
    updated_by_id: Mapped[str] = mapped_column(Text)
    updated_by_login: Mapped[str] = mapped_column(Text)
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())


class ChannelTurn(Base):
    """One ordinary Slack or mail turn, keyed by the id connectors receive.

    Token columns are counts. Prices stay with the consumer. ``segments`` is
    the per-segment detail a resume sums into those columns. ``event_id`` is
    the originating queue event, so an approval resume finds this row from
    the approval's ``dedupe_key``.
    """

    __tablename__ = "channel_turns"
    __table_args__ = (
        CheckConstraint("surface IN ('slack', 'email')", name="channel_turns_surface_ck"),
        CheckConstraint(
            "outcome IS NULL OR char_length(outcome) BETWEEN 1 AND 64",
            name="channel_turns_outcome_ck",
        ),
        CheckConstraint(
            "model_id IS NULL OR char_length(model_id) BETWEEN 1 AND 256",
            name="channel_turns_model_ck",
        ),
        CheckConstraint("char_length(event_id) BETWEEN 1 AND 512", name="channel_turns_event_ck"),
        CheckConstraint("input_tokens >= 0", name="channel_turns_input_tokens_ck"),
        CheckConstraint("output_tokens >= 0", name="channel_turns_output_tokens_ck"),
        CheckConstraint("cached_input_tokens >= 0", name="channel_turns_cached_input_tokens_ck"),
        CheckConstraint("cache_write_tokens >= 0", name="channel_turns_cache_write_tokens_ck"),
        UniqueConstraint("agent_id", "event_id", name="uq_channel_turns_agent_event"),
        {"schema": SCHEMA},
    )

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    agent_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey(f"{SCHEMA}.agents.id", ondelete="CASCADE"),
    )
    surface: Mapped[str] = mapped_column(Text)
    event_id: Mapped[str] = mapped_column(Text)
    started_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now()
    )
    replied_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), default=None)
    ended_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), default=None)
    outcome: Mapped[str | None] = mapped_column(Text, default=None)
    model_id: Mapped[str | None] = mapped_column(Text, default=None)
    input_tokens: Mapped[int] = mapped_column(BigInteger, server_default="0", default=0)
    output_tokens: Mapped[int] = mapped_column(BigInteger, server_default="0", default=0)
    cached_input_tokens: Mapped[int] = mapped_column(BigInteger, server_default="0", default=0)
    cache_write_tokens: Mapped[int] = mapped_column(BigInteger, server_default="0", default=0)
    segments: Mapped[list[dict[str, Any]]] = mapped_column(
        JSONB, server_default=text("'[]'::jsonb"), default=list
    )


COWORKER_SLUG_REGEX = r"^[a-z0-9](?:[a-z0-9-]{0,62}[a-z0-9])?$"


class CoworkerTeam(Base):
    """Tenant-scoped operational container for co-workers, scopes, and work types (ADR 0307)."""

    __tablename__ = "coworker_teams"
    __table_args__ = (
        UniqueConstraint("tenant_id", "id", name="coworker_teams_tenant_id_id_key"),
        UniqueConstraint("tenant_id", "slug", name="uq_coworker_teams_tenant_slug"),
        UniqueConstraint("memory_scope_key", name="uq_coworker_teams_memory_scope_key"),
        CheckConstraint(f"slug ~ '{COWORKER_SLUG_REGEX}'", name="coworker_teams_slug_ck"),
        CheckConstraint("length(btrim(name)) BETWEEN 1 AND 120", name="coworker_teams_name_ck"),
        CheckConstraint("length(description) <= 1000", name="coworker_teams_description_ck"),
        CheckConstraint(
            "length(btrim(memory_scope_key)) > 0",
            name="coworker_teams_memory_scope_key_ck",
        ),
        CheckConstraint(
            "default_autonomy_level BETWEEN 0 AND 4",
            name="coworker_teams_default_autonomy_level_ck",
        ),
        CheckConstraint(
            "length(default_question_policy) <= 1000",
            name="coworker_teams_default_question_policy_ck",
        ),
        CheckConstraint(
            "legacy_policy_version IS NULL OR legacy_policy_version >= 0",
            name="coworker_teams_legacy_policy_version_ck",
        ),
        CheckConstraint("version >= 1", name="coworker_teams_version_ck"),
        CheckConstraint("policy_version >= 1", name="coworker_teams_policy_version_ck"),
        CheckConstraint(
            "(updated_by_id IS NULL) = (updated_by_login IS NULL) "
            "AND (updated_by_id IS NULL) = (updated_at IS NULL) "
            "AND (updated_by_id IS NULL OR length(btrim(updated_by_id)) > 0) "
            "AND (updated_by_login IS NULL OR length(btrim(updated_by_login)) > 0)",
            name="coworker_teams_updated_ck",
        ),
        {"schema": SCHEMA},
    )

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    tenant_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey(f"{SCHEMA}.tenants.id", name="coworker_teams_tenant_id_fkey"),
    )
    slug: Mapped[str] = mapped_column(Text)
    name: Mapped[str] = mapped_column(Text)
    description: Mapped[str] = mapped_column(Text, default="", server_default="")
    memory_scope_key: Mapped[str] = mapped_column(Text)
    default_autonomy_level: Mapped[int] = mapped_column(
        SmallInteger, default=2, server_default="2"
    )
    default_question_policy: Mapped[str] = mapped_column(Text, default="", server_default="")
    seeded_selected_work_type_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey(
            f"{SCHEMA}.coworker_work_types.id",
            ondelete="SET NULL",
            use_alter=True,
            name="coworker_teams_seeded_selected_work_type_fkey",
        ),
        default=None,
    )
    seeded_ci_work_type_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey(
            f"{SCHEMA}.coworker_work_types.id",
            ondelete="SET NULL",
            use_alter=True,
            name="coworker_teams_seeded_ci_work_type_fkey",
        ),
        default=None,
    )
    legacy_policy_version: Mapped[int | None] = mapped_column(Integer, default=None)
    version: Mapped[int] = mapped_column(Integer, default=1, server_default="1")
    policy_version: Mapped[int] = mapped_column(Integer, default=1, server_default="1")
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now()
    )
    updated_by_id: Mapped[str | None] = mapped_column(Text, default=None)
    updated_by_login: Mapped[str | None] = mapped_column(Text, default=None)
    updated_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), default=None)


class CoworkerTeamOwner(Base):
    """Principal owning a co-worker team operationally (ADR 0307)."""

    __tablename__ = "coworker_team_owners"
    __table_args__ = (
        ForeignKeyConstraint(
            ["tenant_id", "team_id"],
            [f"{SCHEMA}.coworker_teams.tenant_id", f"{SCHEMA}.coworker_teams.id"],
            name="coworker_team_owners_tenant_team_fkey",
            ondelete="CASCADE",
        ),
        ForeignKeyConstraint(
            ["tenant_id", "principal_id"],
            [f"{SCHEMA}.principals.tenant_id", f"{SCHEMA}.principals.id"],
            name="coworker_team_owners_tenant_principal_fkey",
            ondelete="CASCADE",
        ),
        {"schema": SCHEMA},
    )

    team_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True)
    tenant_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True))
    principal_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True)
    added_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())


class CoworkerTeamMember(Base):
    """Agent assigned to at most one co-worker team (ADR 0307)."""

    __tablename__ = "coworker_team_members"
    __table_args__ = (
        UniqueConstraint("agent_id", name="uq_coworker_team_members_agent_id"),
        ForeignKeyConstraint(
            ["tenant_id", "team_id"],
            [f"{SCHEMA}.coworker_teams.tenant_id", f"{SCHEMA}.coworker_teams.id"],
            name="coworker_team_members_tenant_team_fkey",
            ondelete="CASCADE",
        ),
        ForeignKeyConstraint(
            ["tenant_id", "agent_id"],
            [f"{SCHEMA}.agents.tenant_id", f"{SCHEMA}.agents.id"],
            name="coworker_team_members_tenant_agent_fkey",
            ondelete="CASCADE",
        ),
        {"schema": SCHEMA},
    )

    team_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True)
    tenant_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True))
    agent_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True)
    assigned_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now()
    )


class CoworkerTeamScope(Base):
    """Normalized repository, tracker, or connection scope owned by a co-worker team (ADR 0307)."""

    __tablename__ = "coworker_team_scopes"
    __table_args__ = (
        ForeignKeyConstraint(
            ["tenant_id", "team_id"],
            [f"{SCHEMA}.coworker_teams.tenant_id", f"{SCHEMA}.coworker_teams.id"],
            name="coworker_team_scopes_tenant_team_fkey",
            ondelete="CASCADE",
        ),
        UniqueConstraint(
            "team_id",
            "resource_kind",
            "provider_kind",
            "host",
            "external_id",
            name="uq_coworker_team_scopes_identity",
        ),
        CheckConstraint(
            "resource_kind IN ('repository', 'tracker', 'connection')",
            name="coworker_team_scopes_resource_kind_ck",
        ),
        CheckConstraint(
            "length(btrim(provider_kind)) > 0",
            name="coworker_team_scopes_provider_kind_ck",
        ),
        CheckConstraint(
            "length(btrim(external_id)) > 0",
            name="coworker_team_scopes_external_id_ck",
        ),
        CheckConstraint(
            "length(btrim(display_name)) > 0",
            name="coworker_team_scopes_display_name_ck",
        ),
        {"schema": SCHEMA},
    )

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    tenant_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True))
    team_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True))
    resource_kind: Mapped[str] = mapped_column(Text)
    provider_kind: Mapped[str] = mapped_column(Text)
    host: Mapped[str] = mapped_column(Text, default="", server_default="")
    external_id: Mapped[str] = mapped_column(Text)
    display_name: Mapped[str] = mapped_column(Text)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now()
    )


class CoworkerWorkType(Base):
    """One work type governed by a co-worker team (ADR 0307)."""

    __tablename__ = "coworker_work_types"
    __table_args__ = (
        UniqueConstraint("team_id", "slug", name="uq_coworker_work_types_team_slug"),
        UniqueConstraint("team_id", "id", name="coworker_work_types_team_id_id_key"),
        UniqueConstraint(
            "tenant_id",
            "team_id",
            "id",
            name="coworker_work_types_tenant_team_id_key",
        ),
        ForeignKeyConstraint(
            ["tenant_id", "team_id"],
            [f"{SCHEMA}.coworker_teams.tenant_id", f"{SCHEMA}.coworker_teams.id"],
            name="coworker_work_types_tenant_team_fkey",
            ondelete="CASCADE",
        ),
        CheckConstraint(f"slug ~ '{COWORKER_SLUG_REGEX}'", name="coworker_work_types_slug_ck"),
        CheckConstraint(
            "length(btrim(name)) BETWEEN 1 AND 120",
            name="coworker_work_types_name_ck",
        ),
        CheckConstraint(
            "length(btrim(objective)) BETWEEN 1 AND 1000",
            name="coworker_work_types_objective_ck",
        ),
        CheckConstraint(
            "length(btrim(acceptable_result)) BETWEEN 1 AND 1000",
            name="coworker_work_types_acceptable_result_ck",
        ),
        CheckConstraint(
            "admission_mode IN ('allow', 'deny')",
            name="coworker_work_types_admission_mode_ck",
        ),
        CheckConstraint(
            "length(btrim(admission_rule)) BETWEEN 1 AND 1000",
            name="coworker_work_types_admission_rule_ck",
        ),
        CheckConstraint(
            "autonomy_override IS NULL OR autonomy_override BETWEEN 0 AND 4",
            name="coworker_work_types_autonomy_override_ck",
        ),
        CheckConstraint(
            "question_policy IS NULL OR length(question_policy) <= 1000",
            name="coworker_work_types_question_policy_ck",
        ),
        {"schema": SCHEMA},
    )

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    team_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True))
    tenant_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True))
    slug: Mapped[str] = mapped_column(Text)
    name: Mapped[str] = mapped_column(Text)
    objective: Mapped[str] = mapped_column(Text)
    acceptable_result: Mapped[str] = mapped_column(Text)
    admission_mode: Mapped[str] = mapped_column(Text, default="allow", server_default="allow")
    admission_rule: Mapped[str] = mapped_column(Text)
    autonomy_override: Mapped[int | None] = mapped_column(SmallInteger, default=None)
    question_policy: Mapped[str | None] = mapped_column(Text, default=None)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now()
    )
    updated_by_id: Mapped[str | None] = mapped_column(Text, default=None)
    updated_by_login: Mapped[str | None] = mapped_column(Text, default=None)
    updated_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), default=None)


class CoworkerWorkTypeTrigger(Base):
    """Trigger matching incoming signals onto a co-worker work type (ADR 0307)."""

    __tablename__ = "coworker_work_type_triggers"
    __table_args__ = (
        ForeignKeyConstraint(
            ["tenant_id", "team_id", "work_type_id"],
            [
                f"{SCHEMA}.coworker_work_types.tenant_id",
                f"{SCHEMA}.coworker_work_types.team_id",
                f"{SCHEMA}.coworker_work_types.id",
            ],
            name="coworker_work_type_triggers_work_type_fkey",
            ondelete="CASCADE",
        ),
        CheckConstraint(
            "trigger_kind IN ('label', 'ci_workflow', 'slack_kickoff', 'manual_api')",
            name="coworker_work_type_triggers_kind_ck",
        ),
        CheckConstraint(
            "((trigger_kind = 'ci_workflow' "
            "AND repo_kind IS NOT NULL AND length(btrim(repo_kind)) > 0 "
            "AND repo_host IS NOT NULL AND length(btrim(repo_host)) > 0 "
            "AND repo_project_id IS NOT NULL AND length(btrim(repo_project_id)) > 0 "
            "AND repo_path IS NOT NULL AND length(btrim(repo_path)) > 0 "
            "AND workflow_id IS NOT NULL AND workflow_id > 0) "
            "OR (trigger_kind <> 'ci_workflow' "
            "AND repo_kind IS NULL AND repo_host IS NULL "
            "AND repo_project_id IS NULL AND repo_path IS NULL "
            "AND workflow_id IS NULL)) IS TRUE",
            name="coworker_work_type_triggers_shape_ck",
        ),
        Index(
            "uq_coworker_triggers_one_ci_per_work_type",
            "work_type_id",
            unique=True,
            postgresql_where=text("trigger_kind = 'ci_workflow' AND enabled"),
        ),
        Index(
            "uq_coworker_triggers_ci_team_identity",
            "team_id",
            "repo_kind",
            "repo_host",
            "repo_project_id",
            "workflow_id",
            unique=True,
            postgresql_where=text("trigger_kind = 'ci_workflow' AND enabled"),
        ),
        Index(
            "uq_coworker_triggers_unfiltered_team_kind",
            "team_id",
            "trigger_kind",
            unique=True,
            postgresql_where=text(
                "trigger_kind IN ('label', 'slack_kickoff', 'manual_api') AND enabled"
            ),
        ),
        {"schema": SCHEMA},
    )

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    tenant_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True))
    team_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True))
    work_type_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True))
    trigger_kind: Mapped[str] = mapped_column(Text)
    repo_kind: Mapped[str | None] = mapped_column(Text, default=None)
    repo_host: Mapped[str | None] = mapped_column(Text, default=None)
    repo_project_id: Mapped[str | None] = mapped_column(Text, default=None)
    repo_path: Mapped[str | None] = mapped_column(Text, default=None)
    workflow_id: Mapped[int | None] = mapped_column(BigInteger, default=None)
    enabled: Mapped[bool] = mapped_column(Boolean, default=True, server_default=text("true"))
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now()
    )


class CoworkerIntakeRule(Base):
    """One persisted team intake rule over a code-defined signal (ADR 0312, #6381).

    The rule names the authorised connection/resource, the work type and the
    assigned team co-worker. Pickup labels are an any-of group for a tracker
    selection; classification conditions are an independent conjunction. Legacy
    trigger rows are kept for compatibility and a migrated compatibility rule
    points back through ``legacy_trigger_id``; their presence supersedes the
    legacy trigger for the same work type and signal.
    """

    __tablename__ = "coworker_intake_rules"
    __table_args__ = (
        ForeignKeyConstraint(
            ["tenant_id", "team_id"],
            [f"{SCHEMA}.coworker_teams.tenant_id", f"{SCHEMA}.coworker_teams.id"],
            name="coworker_intake_rules_tenant_team_fkey",
            ondelete="CASCADE",
        ),
        ForeignKeyConstraint(
            ["tenant_id", "team_id", "work_type_id"],
            [
                f"{SCHEMA}.coworker_work_types.tenant_id",
                f"{SCHEMA}.coworker_work_types.team_id",
                f"{SCHEMA}.coworker_work_types.id",
            ],
            name="coworker_intake_rules_work_type_fkey",
            ondelete="CASCADE",
        ),
        CheckConstraint(
            "length(btrim(signal_key)) > 0 AND length(btrim(provider_kind)) > 0 "
            "AND length(btrim(resource_native_id)) > 0",
            name="coworker_intake_rules_identity_ck",
        ),
        CheckConstraint(
            "jsonb_typeof(pickup_labels) = 'array' AND jsonb_typeof(conditions) = 'array'",
            name="coworker_intake_rules_shape_ck",
        ),
        Index(
            "ix_coworker_intake_rules_signal_resource",
            "signal_key",
            "provider_kind",
            "source_host",
            "resource_native_id",
        ),
        {"schema": SCHEMA},
    )

    id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), primary_key=True, default=uuid.uuid4
    )
    tenant_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True))
    team_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True))
    work_type_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True))
    agent_id: Mapped[uuid.UUID | None] = mapped_column(UUID(as_uuid=True), default=None)
    signal_key: Mapped[str] = mapped_column(Text)
    provider_kind: Mapped[str] = mapped_column(Text)
    source_host: Mapped[str] = mapped_column(Text, default="", server_default="")
    connection_name: Mapped[str] = mapped_column(Text, default="")
    binding_name: Mapped[str] = mapped_column(Text, default="")
    resource_kind: Mapped[str] = mapped_column(Text)
    resource_native_id: Mapped[str] = mapped_column(Text)
    resource_display_name: Mapped[str] = mapped_column(Text, default="")
    pickup_labels: Mapped[list[str]] = mapped_column(JSONB, default=list)
    conditions: Mapped[list[dict[str, Any]]] = mapped_column(JSONB, default=list)
    notes: Mapped[str] = mapped_column(Text, default="", server_default="")
    enabled: Mapped[bool] = mapped_column(Boolean, default=True, server_default=text("true"))
    legacy_trigger_id: Mapped[uuid.UUID | None] = mapped_column(UUID(as_uuid=True), default=None)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now()
    )
    updated_by_id: Mapped[str | None] = mapped_column(Text, default=None)
    updated_by_login: Mapped[str | None] = mapped_column(Text, default=None)
    updated_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), default=None)


class CoworkerTeamBackfillState(Base):
    """Singleton rollout watermark for one-shot Phase 1 and legacy reconciliation (ADR 0307)."""

    __tablename__ = "coworker_team_backfill_state"
    __table_args__ = (
        CheckConstraint("id = 1", name="coworker_team_backfill_state_singleton_ck"),
        {"schema": SCHEMA},
    )

    id: Mapped[int] = mapped_column(SmallInteger, primary_key=True, default=1)
    phase1_completed_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), default=None
    )
    legacy_reconciled_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), default=None
    )
