"""Manifest gated low cardinality operational metrics."""

from __future__ import annotations

import math
import re
from collections.abc import Callable, Mapping
from copy import deepcopy
from dataclasses import dataclass
from typing import Any, Final

from opentelemetry.sdk.metrics import MeterProvider

from .context import _normalize_trace_context

_SERVICE_NAMES: Final = [
    "curie-api",
    "curie-dispatcher",
    "curie-worker",
    "curie-runner",
]
_TURN_SOURCES: Final = ["api", "dispatcher", "worker", "runner", "local", "eval"]
_TURN_OUTCOMES: Final = [
    "done",
    "awaiting_approval",
    "budget_halted",
    "classified_failure",
    "side_effect_halted",
    "idle",
    "interrupted",
    # "deadline_halted" (#2278): the worker lifecycle's wall-clock delivery
    # deadline (ADR-0131), distinct from model-spend ``budget_halted``.
    # ``record_metric`` raises on an out-of-domain outcome, so omitting this
    # value crashes terminal completion after the turn has already settled
    # and leaves the stream entry pending.
    "deadline_halted",
    "capacity_wait_expired",
    # "stale_owner" (#4331): an abandoned WorkItem run whose turn reached an
    # approval gate drops the delivery; the API termination owns its outcome.
    "stale_owner",
]


# Agent-labeled metrics share one process-local admission ceiling. Invalid
# names and overflow share ``other``; missing agents use ``unbound``. Neither
# reserved label consumes a ceiling slot.
_AGENT_LABEL_CEILING: Final = 32
_AGENT_LABEL_RE: Final = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,62}$")
_BOUNDED_SEEN: dict[tuple[str, str], dict[str, None]] = {}
_AGENT_METRIC_LABELS: set[str] = set()


def reset_bounded_labels() -> None:
    """Drop process-local bounded-label admissions. Tests only."""

    _BOUNDED_SEEN.clear()
    _AGENT_METRIC_LABELS.clear()


def _bounded_agent_label() -> dict[str, Any]:
    return {
        "kind": "bounded",
        "ceiling": _AGENT_LABEL_CEILING,
        "reserved": ["other", "unbound"],
        "overflow": "other",
        # Names that are not this slug, including spaces and names longer than
        # 63 characters, share overflow. They never open their own series.
        "pattern": r"^[A-Za-z0-9][A-Za-z0-9._-]{0,62}$",
    }


def _domain_width(values: Any) -> int:
    if isinstance(values, Mapping) and values.get("kind") == "bounded":
        return int(values["ceiling"]) + len(values["reserved"])
    return len(values)


def _definition(
    instrument_type: str,
    unit: str,
    description: str,
    monotonic: bool,
    attributes: Mapping[str, Any],
) -> dict[str, Any]:
    domains: dict[str, Any] = {}
    for key, values in attributes.items():
        if isinstance(values, Mapping) and values.get("kind") == "bounded":
            domains[key] = dict(values)
        else:
            domains[key] = list(values)
    bound = math.prod(_domain_width(values) for values in domains.values())
    return {
        "type": instrument_type,
        "unit": unit,
        "description": description,
        "monotonic": monotonic,
        "attributes": domains,
        "cardinality_bound": bound,
    }


_TURN_ATTRIBUTES = {
    "service.name": _SERVICE_NAMES,
    "source": _TURN_SOURCES,
    "outcome": ["accepted"],
}
_TURN_COMPLETED_ATTRIBUTES = {
    "service.name": _SERVICE_NAMES,
    "source": _TURN_SOURCES,
    "outcome": _TURN_OUTCOMES,
}
_TURN_DURATION_ATTRIBUTES = {
    **_TURN_COMPLETED_ATTRIBUTES,
    "agent": _bounded_agent_label(),
}
# The fleet-wide turn counter stays unlabeled (#2952).
_AGENT_TURN_ATTRIBUTES: dict[str, Any] = {
    "service.name": ["curie-worker"],
    "source": ["worker"],
    "outcome": _TURN_OUTCOMES,
    "agent": _bounded_agent_label(),
}
_SCHEDULE_FIRE_ATTRIBUTES = {
    "service.name": ["curie-worker"],
    "trigger": ["cron", "bind", "webhook", "test"],
    "outcome": ["ran", "deferred", "skipped", "blocked", "reclaimed", "failed"],
}
# A caller refused before any turn starts (ADR 0175 decision 3). Labeled only by
# service and reason: never by binding, caller or channel, so the series count
# stays fixed however many bindings carry a list, and nothing about who was
# refused leaves the log line.
_TURN_REFUSED_ATTRIBUTES = {
    "service.name": ["curie-api", "curie-dispatcher"],
    "reason": ["caller_not_allowed", "admission_unavailable"],
}
_HISTORY_CACHE_ATTRIBUTES = {
    "service.name": ["curie-runner"],
    "source": ["runner"],
    "cache_hit": ["true", "false"],
}
_HISTORY_PERSISTENCE_FAILURE_ATTRIBUTES = {
    "service.name": ["curie-api"],
    "source": ["state-api"],
    "outcome": ["capacity"],
    "limit": ["value", "namespace"],
}
_DEPLOY_NOTICE_SUPPRESSED_ATTRIBUTES = {
    "service.name": ["curie-api"],
    "reason": ["no_nonprod_recipient", "rate_limited"],
}
_QUEUE_ATTRIBUTES = {
    "service.name": ["curie-api", "curie-dispatcher", "curie-worker"],
    "source": ["api", "dispatcher", "worker", "local", "eval"],
    "outcome": ["success", "failure", "pending", "ack", "retry", "dead-letter", "queued"],
}
_CAPACITY_WAIT_COUNT_ATTRIBUTES = {
    "service.name": ["curie-worker"],
    "source": ["worker"],
    "state": ["waiting", "active", "expired"],
}
_QUEUE_RETRY_ATTRIBUTES = {
    "service.name": ["curie-worker"],
    "source": ["worker", "eval"],
    # "runner-timeout" (#2011): the runner streaming budget expiring is its own
    # retry cause, distinct from the generic "runner-error". It MUST be declared
    # here -- ``record_metric`` raises on an out-of-domain attribute value, so a
    # retryable classification missing from this allowlist crashes the worker on
    # the retry emission rather than silently dropping a point.
    # "workspace-error" (#2004): a managed-workspace preparation failure before
    # the turn was ever accepted, named apart from "runner-error" for the same
    # reason -- and, being retryable, subject to the same crash-on-omission.
    # "sandbox-terminated": a retryable sandbox termination is a distinct
    # cause; omitting it makes the retry metric reject the classification.
    # "sandbox-capacity" (#3693): an approval resume refused by the sandbox
    # ResourceQuota, retried under its own name.
    # "model-unreachable" (#4333): a transport failure reaching the model
    # endpoint, retried under its own name.
    "retry_class": [
        "redelivery",
        "rate-limit",
        "runner-error",
        "runner-timeout",
        "workspace-error",
        "sandbox-terminated",
        "sandbox-capacity",
        "model-unreachable",
    ],
}
# ADR 0205 (#4141): the worker's append of a turn's installed files to the
# thread attachment ledger. Closed on purpose: no thread, agent or event label.
_ATTACHMENT_LEDGER_ATTRIBUTES = {
    "service.name": ["curie-worker"],
    "outcome": ["success", "failure"],
}

_THREAD_ATTRIBUTES = {
    "service.name": ["curie-worker"],
    "source": ["worker"],
    "outcome": [
        "acquired",
        "contended",
        "timeout",
        "start",
        "steer",
        "finish-race",
        "observed",
        # #5429: a publication recovery route boots its runtime and opens no turn.
        "publication-recovery",
    ],
}
_SANDBOX_ATTRIBUTES = {
    "service.name": ["curie-worker"],
    "operation": [
        "claim",
        "resume",
        "release",
        "suspend",
        "cleanup",
        # Admission ledger reconciliation against the capacity inventory,
        # reported apart from the orphan sweep's cleanup outcome (#5976).
        "reconcile",
        "reclaim",
        "terminate",
        "thread-reset",
    ],
    "outcome": [
        "claimed",
        "reused",
        "resumed",
        "released",
        "suspended",
        "failed",
        "orphan-cleaned",
        "observed",
        # A WorkItem release whose thread route names another claim (#4331).
        "fenced",
        "terminated",
        "expiry-unsupported",
        "race-lost",
        "reclaimed",
        "reclaimed-retry-refused",
        "refused-invalid-quota",
        "refused-no-budget",
        "refused-no-safe-route",
        "scan-incomplete",
        "no-route",
        "timeout",
        "reconciled",
        "inventory-unavailable",
    ],
}
_SANDBOX_INVENTORY_ATTRIBUTES = {
    "service.name": ["curie-worker"],
    "operation": ["observe"],
    "outcome": ["observed"],
}
_RUNNER_RPC_ATTRIBUTES = {
    "service.name": ["curie-worker"],
    "operation": [
        "event",
        "steer",
        "interrupt",
        "reset",
        "status",
        "timeout",
        "turn-admit",
        "execute",
    ],
    "role": ["client"],
    "outcome": ["success", "failure", "conflict", "timeout"],
}
_APPROVAL_ATTRIBUTES = {
    "service.name": ["curie-api", "curie-worker"],
    "agent": _bounded_agent_label(),
    # ``dm_delivery``: an approver DM card that was not posted or not registered
    # (ADR 0272); it records only ``failure``.
    "operation": ["request", "resolve", "expire", "suspend", "resume", "observe", "dm_delivery"],
    "outcome": [
        "requested",
        "resolved",
        "expired",
        "suspended",
        "resumed",
        "pending",
        "observed",
        "failure",
    ],
}
_APPROVAL_PENDING_ATTRIBUTES = {
    "service.name": ["curie-api"],
    "agent": _bounded_agent_label(),
    "operation": ["observe"],
    "outcome": ["pending"],
}
_COMPLETION_OUTBOX_ATTRIBUTES = {
    "service.name": ["curie-worker"],
    "operation": ["observe"],
    "outcome": ["inflight", "retry", "terminal"],
}
_COMPLETION_OUTBOX_AGE_ATTRIBUTES = {
    "service.name": ["curie-worker"],
    "operation": ["observe"],
    "outcome": ["retry"],
}
_SLACK_SOCKET_IDENTITY_ATTRIBUTES = {
    "service.name": ["curie-dispatcher"],
    "state": ["configured", "connected"],
}
# A Slack identity name is an install-declared slug (ADR-0168 decision 1), and
# an install declares a handful; past 16 they share ``other`` (#4960).
_SLACK_IDENTITY_LABEL: Final = {
    "kind": "bounded",
    "ceiling": 16,
    "reserved": ["other"],
    "overflow": "other",
    "pattern": r"^[a-z0-9]+(-[a-z0-9]+)*$",
}
_SLACK_SOCKET_ENVELOPE_ATTRIBUTES = {
    "service.name": ["curie-dispatcher"],
    "slack_identity": _SLACK_IDENTITY_LABEL,
    "type": ["hello", "disconnect", "events_api", "interactive", "slash_commands", "other"],
}
_SLACK_DELIVERY_CANARY_ATTRIBUTES = {
    "service.name": ["curie-dispatcher"],
    "slack_identity": _SLACK_IDENTITY_LABEL,
}
_REPLY_ATTRIBUTES = {
    "service.name": ["curie-worker"],
    "operation": ["update", "post"],
    "role": ["client"],
    "outcome": ["success", "failure", "best-effort", "retry", "rate-limited"],
}
_REPLY_RETRY_ATTRIBUTES = {
    "service.name": ["curie-worker"],
    "operation": ["update", "post"],
    "role": ["client"],
    "retry_class": ["block-fallback", "rate-limit", "transport-fallback"],
}
_HTTP_OPERATIONS = [
    "/.well-known/curie/approval/jwks.json",
    "/.well-known/curie/workload/jwks.json",
    "/action-executions/claim",
    "/action-executions/{execution_id}",
    "/action-executions/{execution_id}/arguments",
    "/action-executions/{execution_id}/dispatch",
    "/action-executions/{execution_id}/observation",
    "/action-executions/{execution_id}/outcome",
    "/action-executions/{execution_id}/samples",
    "/actions",
    "/actions/{action_id}",
    "/actions/{action_id}/audit",
    "/actions/{action_id}/complete",
    "/actions/{action_id}/undo",
    "/agents",
    "/agents/{agent_id}",
    "/agents/{agent_id}/behavior-packs",
    "/agents/{agent_id}/budget",
    "/agents/{agent_id}/channels",
    "/agents/{agent_id}/channels/approvers",
    "/agents/{agent_id}/channels/callers",
    "/agents/{agent_id}/connectors",
    "/agents/{agent_id}/connectors/{connector}",
    "/agents/{agent_id}/connectors/{connector}/proxy-key",
    "/agents/{agent_id}/connectors/{connector}/peer-credential",
    "/agents/{agent_id}/connectors/{connector}/state-token",
    "/agents/{agent_id}/connectors/{connector}/state-token/revoke",
    "/agents/{agent_id}/cost",
    "/agents/{agent_id}/factory-autonomy",
    "/agents/{agent_id}/factory-autonomy/default",
    "/agents/{agent_id}/factory-autonomy/workflow",
    "/agents/{agent_id}/factory-autonomy/workflows",
    "/agents/{agent_id}/hook-secret",
    "/agents/{agent_id}/kill",
    "/agents/{agent_id}/memory",
    "/agents/{agent_id}/memory/guidance",
    "/agents/{agent_id}/memory/rules",
    "/agents/{agent_id}/memory/rules/{rule_id}/accept",
    "/agents/{agent_id}/memory/rules/{rule_id}/reject",
    "/agents/{agent_id}/memory/rules/{rule_id}/remove",
    "/agents/{agent_id}/memory/{index}",
    "/agents/{agent_id}/memory/{index}/provenance",
    "/agents/{agent_id}/resume",
    "/agents/{agent_id}/state",
    "/agents/{agent_id}/state/_rules",
    "/agents/{agent_id}/state/bindings/{kind}/{address}",
    "/agents/{agent_id}/state/bindings/{kind}/{address}/{namespace}",
    "/agents/{agent_id}/state/bindings/{kind}/{address}/{namespace}/{key}",
    "/agents/{agent_id}/state/bindings/{kind}/{address}/{namespace}/{key}/append",
    "/agents/{agent_id}/state/{namespace}",
    "/agents/{agent_id}/state/{namespace}/{key}",
    "/agents/{agent_id}/state/{namespace}/{key}/append",
    "/agents/{agent_id}/threads/{thread_key}/reset",
    "/agents/{agent_id}/hooks/{hook}/source-policy",
    "/agents/{agent_id}/hooks/{hook}/source-policy/rotate",
    "/agents/{agent_id}/hooks/{hook}/source-policy/secret",
    "/agents/{agent_id}/hooks/{hook}/remediation-policy",
    "/agents/{agent_id}/hooks/{hook}/remediation-policy/arm",
    "/agents/{agent_id}/hooks/{hook}/remediation-policy/disarm",
    "/agents/{agent_id}/hooks/{hook}/remediation-policy/breakers",
    "/agents/{agent_id}/hooks/{hook}/remediation-policy/breakers/{breaker_id}/close",
    "/agents/{agent_id}/hooks/{hook}/wake-secret",
    "/agents/{agent_id}/hooks/{hook}/wake-secret/rotate",
    "/agents/{agent_id}/remediation-qualifications/{qualification_id}",
    "/agents/{agent_id}/remediation-qualifications/{qualification_id}/verifier-runs",
    "/agents/{agent_id}/remediation-qualifications/{qualification_id}/verifier-runs/{run_id}",
    "/agents/{agent_id}/hooks/{name}/fire",
    "/agents/{agent_id}/hooks/{name}/runs/{run_id}",
    "/agents/{agent_id}/versions",
    "/agents/{agent_id}/versions/{version_id}/bundle",
    "/agents/{agent_id}/versions/{version_id}/connectors",
    "/agents/{agent_id}/versions/{version_id}/files",
    "/agents/{agent_id}/work-items/{work_item_id}/decision",
    "/approvals",
    "/approvals/principals/adapter",
    "/approvals/principals/adapter/rotate",
    "/approvals/principals/operator",
    "/approvals/principals/remediation-operator",
    "/approvals/{approval_id}",
    "/approvals/{approval_id}/audit",
    "/approvals/{approval_id}/resolve",
    # Break-glass recovery (#2753).
    "/approvals/identity-report",
    "/approvals/{approval_id}/recover",
    "/channel-canvas",
    "/attachment-access/list",
    "/attachment-access/authorize",
    "/attachment-access/fetch",
    "/attachment-access/completion",
    "/v1/internal/attachment-access/register",
    "/v1/internal/attachment-access/context",
    "/v1/internal/attachment-access/renew",
    "/v1/internal/attachment-access/revoke",
    "/v1/internal/attachment-access/redeem",
    "/v1/internal/attachment-access/complete",
    # @spec HTTP-INVOCATION-EXECUTION-16
    "/v1/internal/identity/turn-authority/check",
    # @spec HTTP-APPROVAL-CONTINUITY-3
    "/v1/internal/identity/approvals",
    # @spec APPROVER-DM-2
    "/v1/internal/identity/approvals/{approval_id}/card",
    # @spec HTTP-APPROVAL-CONTINUITY-12
    "/v1/internal/identity/approval-grant/check",
    # @spec HTTP-INVOCATION-EXECUTION-22
    "/v1/internal/identity/binding-classification/check",
    "/channel-read",
    "/channel-turns",
    "/channel-turns/{turn_id}",
    "/channels/admission",
    "/channels/factory-slack/mapped-root",
    "/channels/token",
    "/channels/turns",
    "/channels/turns/admission",
    "/cluster-message-replies/{reply_ref}",
    "/config",
    "/connector-capabilities/probes",
    "/console/login-codes",
    "/console/logout",
    # Generic OIDC console login (#2908).
    "/console/oidc/callback",
    "/console/oidc/login",
    "/console/principal",
    "/console/session",
    "/console/sign-in-methods",
    # Owner personal Claude enrollment (#5377).
    "/personal-claude/enrollment",
    "/coding-instructions",
    "/coworker-teams",
    "/coworker-teams/backfill",
    "/coworker-teams/{team_id}",
    "/coworker-teams/{team_id}/intake-rules",
    "/coworker-teams/{team_id}/intake-rules/preview",
    "/coworker-teams/{team_id}/intake-rules/{rule_id}",
    "/coworker-teams/{team_id}/provider-options",
    "/coworker-teams/{team_id}/provider-options/labels",
    "/coworker-teams/{team_id}/provider-options/workflows",
    "/coworker-teams/{team_id}/work-types",
    "/coworker-teams/{team_id}/work-types/{work_type_id}",
    "/deploy-targets/list",
    "/deploy-targets/resolve",
    "/deployments",
    "/deployments/{deployment_id}",
    "/evals/matrix",
    "/evals/report",
    "/evals/trigger",
    "/git-flow/routing-check",
    "/github/webhook",
    "/health",
    "/ready",
    "/hooks/{agent_id}/{hook}",
    "/hooks/{agent_id}/{hook}/support",
    "/hooks/{agent_id}/{hook}/wake",
    "/langfuse/traces",
    "/langfuse/traces/{trace_id}",
    "/langfuse/traces/{trace_id}/eval-case",
    "/openapi.json",
    "/docs",
    "/docs/oauth2-redirect",
    "/redoc",
    "/observability/metrics/series",
    "/observability/metrics/summary",
    "/observability/runners",
    "/observability/runners/{namespace}/{pod}/logs",
    # Provider installation and channel identity admin CRUD (#2909, ADR 0193).
    "/channel-identities",
    "/channel-identities/{identity_id}",
    "/provider-installations",
    "/provider-installations/{installation_id}",
    # Principal resolution and Slack identity reports (#2910, #3039, ADR 0198).
    "/identity/resolve",
    "/identity/slack-reports",
    "/identity/admin/{tenant_id}/{resource}",
    "/identity/admin/{tenant_id}/coding-instructions-policy",
    # Operator code host links and link revocation (#5414).
    "/identity/admin/{tenant_id}/code-host-links",
    "/identity/admin/{tenant_id}/links/{link_id}/revoke",
    "/identity/authorities",
    "/identity/authorities/{tenant_id}",
    "/identity/authorities/{tenant_id}/replace",
    "/identity/authorities/{tenant_id}/retire",
    "/identity/roles/{tenant_id}/{agent_id}",
    "/identity/roles/{tenant_id}/{agent_id}/{role}",
    "/directory/binding",
    "/directory/config/{tenant_id}",
    "/directory/credentials",
    "/directory/teams",
    "/directory/teams/{team_id}",
    "/directory/teams/{team_id}/snapshot",
    "/directory/teams/{team_id}/attempt",
    "/directory/people",
    "/directory/people/status",
    "/directory/namespaces",
    "/identity/me/links",
    "/identity/me/links/{link_id}",
    "/identity/me/github-link",
    "/identity/me/github-link/callback",
    "/identity/connect/{token}",
    "/identity/connect/{token}/confirm",
    "/identity/connect/{token}/github",
    "/identity/connect/github/callback",
    # Team directory sync status (#4584, ADR 0220).
    "/teams",
    "/teams/metrics",
    # An agent's invocation and approver teams (#4585, ADR 0220).
    "/agents/{agent_id}/access-policy",
    "/publications",
    "/publications/precheck",
    "/publications/{publication_id}",
    "/v1/internal/cluster-message-replies/{reply_ref}",
    "/v1/internal/github/reviews/{event_id}/reserve",
    "/v1/internal/github/reviews/{event_id}/verify",
    "/v1/internal/memory/closed-turns",
    "/v1/internal/state/released-credentials",
    "/v1/internal/publications",
    "/v1/internal/publications/precheck/context",
    "/v1/internal/publications/lineage",
    "/v1/internal/publications/review-reservations",
    "/v1/internal/publications/review-reservations/{reservation_id}/cancel",
    "/v1/internal/publications/{publication_id}/lineage",
    "/v1/internal/publications/{publication_id}/credential",
    "/v1/internal/publications/{publication_id}/pull-request",
    "/v1/internal/publications/{publication_id}/pull-request/metadata",
    "/v1/internal/publications/{publication_id}/pull-request/text",
    "/v1/internal/publications/{publication_id}/branch-head",
    "/v1/internal/publications/{publication_id}/revision-commit",
    "/v1/internal/publications/{publication_id}/ui-evidence",
    "/v1/internal/publications/{publication_id}/ui-evidence/images/{ordinal}",
    "/v1/internal/publications/{publication_id}/ui-evidence/seal",
    "/v1/internal/workspace-recovery/context",
    "/v1/internal/workspace-recovery/outcome",
    "/v1/internal/workspace-recovery/reserve",
    "/v1/internal/workspace-recovery/complete",
    "/v1/internal/workspace-recovery/fail",
    "/v1/internal/workspace-recovery/acquire-reader",
    "/v1/internal/workspace-recovery/release-reader",
    "/v1/internal/workspace-recovery/claim-collection",
    "/v1/internal/workspace-recovery/finalize-collection",
    # Publication candidate retention (#5428).
    "/v1/internal/publication-candidates/context",
    "/v1/internal/publication-candidates/outcome",
    "/v1/internal/publication-candidates/reserve",
    "/v1/internal/publication-candidates/complete",
    "/v1/internal/publication-candidates/fail",
    "/v1/internal/publication-candidates/acquire-reader",
    "/v1/internal/publication-candidates/release-reader",
    "/v1/internal/publication-candidates/claim-collection",
    "/v1/internal/publication-candidates/finalize-collection",
    "/v1/internal/publication-candidates/recovery",
    "/v1/internal/workspaces/{deployment_id}/credential",
    "/v1/internal/workspaces/{deployment_id}/selection",
    "/v1/internal/work-items/admissions",
    "/v1/internal/work-items/requests/{request_id}",
    "/v1/internal/work-items/{work_item_id}/cancel",
    # Personal execution owner context and revalidation (#5376).
    "/v1/internal/work-items/{work_item_id}/personal-context",
    "/v1/internal/work-items/{work_item_id}/personal-context/revalidate",
    "/v1/internal/work-items/requests/{request_id}/acquire",
    "/v1/internal/work-items/requests/{request_id}/defer",
    "/v1/internal/work-items/requests/{request_id}/start",
    "/v1/internal/work-items/requests/{request_id}/heartbeat",
    "/v1/internal/work-items/requests/{request_id}/hold-approval",
    "/v1/internal/work-items/requests/{request_id}/owner-lost",
    "/v1/internal/work-items/running",
    "/v1/internal/work-items/runtime-owners",
    "/v1/internal/work-items/requests/{request_id}/finish",
    "/v1/internal/work-items/requests/{request_id}/termination/claim",
    "/v1/internal/work-items/requests/{request_id}/termination",
    "/v1/internal/work-items/issue-read/context",
    # Requester coding instructions delivery and acknowledgment (#5592).
    "/v1/internal/work-items/requests/{request_id}/requester-context",
    "/v1/internal/work-items/requests/{request_id}/requester-context/acknowledgment",
    # Learned rules delivery and acknowledgment (#5798).
    "/v1/internal/work-items/requests/{request_id}/memory-rules-context",
    "/v1/internal/work-items/requests/{request_id}/memory-rules-context/acknowledgment",
    # Factory Slack run steering (#5414) and kickoff (#5380).
    "/v1/internal/factory-slack/steer",
    "/v1/internal/factory-slack/voice",
    "/v1/internal/factory-slack/kickoff",
    "/v1/internal/factory-slack/publication/{work_item_id}",
    "/v1/internal/factory-slack/issue/{work_item_id}",
    "/v1/internal/factory-slack/issue/{work_item_id}/title",
    "/v1/internal/factory-slack/issue/{work_item_id}/questions/{request_id}",
    "/v1/internal/channel-read/context",
    # The thread attachment ledger (ADR 0205).
    "/v1/internal/thread-attachments/query",
    "/v1/internal/thread-attachments/append",
    # Automated remediation nominations (AUTOMATED-REMEDIATION-6).
    "/v1/internal/remediation/nominations",
    "/v1/work-item-progress/{request_id}",
    "/v1/work-item-progress/{request_id}/handoff",
    "/v1/work-item-progress/{request_id}/usage",
    "/v1/work-item-progress/{request_id}/verification",
    # Deliberate progress from a running turn (ADR 0130).
    "/channel-turns/{turn_id}/usage",
    "/v1/turn-progress/{progress_id}",
    "/v1/factory/cards/{token}.svg",
    "/v1/connector-proofs/exchange",
    "/v1/connector-proofs/approval-redemption",
    "/v1/connector-proofs/approval-withdrawal",
    "/v1/connector-proofs/approval-grant-status",
    "/v1/connector-proofs/peer-exchange",
    "/v1/connector-proofs/state-token",
    "/v1/internal/connector-proofs/approval-grants",
    # Forge credential health (#4630).
    "/forges/credentials/health",
    "/factory/facts",
    "/signals/catalog",
    "/remediation-nominations",
    "/remediation-nominations/{nomination_id}",
    "/schedules",
    "/schedules/{agent}/{name}/pause",
    "/schedules/{agent}/{name}/resume",
    "/work-items",
    "/work-items/completion-contract",
    "/work-items/cost-summary",
    "/work-items/issue-read",
    "/work-items/questions",
    "/work-items/rule-proposal",
    "/work-items/scope",
    "/work-items/{work_item_id}",
    "/work-items/{work_item_id}/usage",
    "/work-items/{work_item_id}/retry",
    "/work-items/{work_item_id}/publication-candidates",
    "/work-items/{work_item_id}/recovery",
    "/work-items/{work_item_id}/recovery/{checkpoint_id}",
    "/work-items/{work_item_id}/recovery/{checkpoint_id}/objects/{kind}",
    "unmatched",
]
_HTTP_ATTRIBUTES = {
    "service.name": ["curie-api"],
    "operation": _HTTP_OPERATIONS,
    "role": ["server"],
    "source": ["GET", "POST", "PUT", "PATCH", "DELETE", "OPTIONS", "HEAD", "OTHER"],
    "outcome": ["1xx", "2xx", "3xx", "4xx", "5xx"],
}
_HTTP_ACTIVE_ATTRIBUTES = {
    key: values for key, values in _HTTP_ATTRIBUTES.items() if key != "outcome"
}
_BACKGROUND_ATTRIBUTES = {
    "service.name": ["curie-api", "curie-worker"],
    "operation": [
        "resume-reconciler",
        "approval-sweeper",
        "graveyard-watcher",
        "commit-poller",
        "connector-reconciler",
    ],
    "role": ["background"],
    "outcome": ["success", "failure", "observed"],
}
_BACKGROUND_AGE_ATTRIBUTES = {
    key: values for key, values in _BACKGROUND_ATTRIBUTES.items() if key != "outcome"
}
# The API's main database pool watch (#5995). One series per metric: the
# holders' code paths are in its exhaustion log line, never in a label.
_DB_POOL_ATTRIBUTES = {"service.name": ["curie-api"], "pool": ["main"]}
# One aggregate series: the count of agents the connector reconciler is
# skipping right now (#1215). Which agents, and why, is in the log line each
# skip transition emits; an agent label here would be a deployment identifier.
_CONNECTOR_RECONCILE_SKIPPED_ATTRIBUTES = {"service.name": ["curie-worker"]}
# @spec ACTION-EXECUTOR-22. One point per claimed connector action execution:
# kind, state, stage, code and connector only, never an argument, envelope,
# target or version. ``unreported`` is a run whose outcome the API never
# acknowledged (the lease sweep ends it); ``none`` is a code-free outcome. The
# codes are the closed ACTION-EXECUTOR-20 pre-dispatch and post-dispatch sets.
_ACTION_EXECUTION_CODES = [
    "agent_stopped",
    "authority_unavailable",
    "reserved_verb_via_forward",
    "arguments_mismatch",
    "tool_not_grant_bound",
    "connector_not_hosted",
    "connector_digest_unavailable",
    "restore_not_advertised",
    "restore_schema_mismatch",
    "tool_not_advertised",
    "version_conflict",
    "sandbox_unavailable",
    "runner_unavailable",
    "connector_unreachable",
    "tool_not_read_only",
    "version_conflict_at_write",
    "sealing_key_unavailable",
    "snapshot_unopenable",
    "connector_error",
    "unstructured_reply",
    "response_lost",
    "deadline_exceeded",
    "none",
]
_ACTION_EXECUTION_ATTRIBUTES = {
    "service.name": ["curie-worker"],
    "kind": ["restore", "probe", "other"],
    "state": ["confirmed", "failed", "indeterminate", "refused", "unreported"],
    "stage": ["pre_dispatch", "connector_refusal", "post_dispatch", "none"],
    "code": _ACTION_EXECUTION_CODES,
    # Connector names are RFC 1123 labels chosen by bundle authors; past the
    # ceiling they share ``other``.
    "connector": {
        "kind": "bounded",
        "ceiling": 16,
        "reserved": ["other"],
        "overflow": "other",
        "pattern": r"^[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?$",
    },
}
# The end to end namespace reaper's health (#3245, ADR 0176 decision 4): when
# it last finished a clean sweep, and how many scoped namespaces were past
# their TTL at the last pass. Namespace and run names are in the WARNING line
# each reap emits, never on the metric.
_E2E_REAPER_ATTRIBUTES = {"service.name": ["curie-worker"]}
# Removals and rewrites of an agent's stored state (#3673). Namespaces are
# caller-chosen, so every one the platform does not own shares ``other``; the
# agent, scope and key are in the log line, never on the metric.
_STATE_MUTATION_ATTRIBUTES = {
    "service.name": ["curie-api"],
    "op": ["delete", "edit"],
    "namespace": ["memory", "transcript", "other"],
}
# Requests the state API allowed for a pre-ADR-0188 sandbox token (#3767): its
# transcript reach stays unscoped until the token expires. The agent and path
# are in the warning line, never on the metric.
_STATE_LEGACY_TOKEN_ATTRIBUTES = {
    "service.name": ["curie-api"],
    "namespace": ["transcript"],
}
_WORK_ITEM_RECONCILER_STEP_ATTRIBUTES = {
    "service.name": ["curie-api"],
    "step": [
        "release_lost_ci_turns",
        "settle_publications",
        "expire_waiting",
        "release_provider_gates",
        "request_deadline_cancellations",
        "request_owner_lost_cancellations",
        "publish_terminate_wakes",
        "settle_overdue_cancellations",
        "redrive_question_rounds",
        "readmit_pending",
        "redrive_steering",
        "drain_answer_retries",
        "deliver_decision_comments",
        "reconcile_missed_labels",
        "poll_trackers",
        "sync_status_comments",
        "redispatch_lapsed_acquisitions",
        "reconcile_base_transitions",
        "publish_execute_wakes",
    ],
}
_EVAL_ATTRIBUTES = {
    "service.name": ["curie-worker"],
    "source": ["eval"],
    "outcome": ["success", "failure", "plumbing"],
}
_SUPERVISED_RESTART_ATTRIBUTES = {
    "service.name": ["curie-worker"],
    "operation": [
        "runs",
        "killswitch",
        "evals",
        "heartbeat",
        "connectors",
        "publications",
        "e2e-reaper",
        "other",
    ],
    "outcome": ["restart", "give_up"],
}
# One point per tool result the runner sees close a call (#3486). Neither the
# connector nor the tool is an attribute: both are identifiers, so the runner's
# WARNING line names them instead.
_TOOL_RESULT_ATTRIBUTES = {
    "service.name": ["curie-runner"],
    "source": ["runner"],
    "origin": ["connector", "platform", "builtin"],
    "outcome": ["success", "error", "awaiting_approval", "cancelled", "refused", "unavailable"],
}

# AUTOMATED-REMEDIATION-21: closed lists from tests/vectors/remediation-codes.json.
_REMEDIATION_STAGES = [
    "nominated",
    "refused",
    "approval_requested",
    "executed",
    "verified",
    "not-recovered",
    "verifier-unavailable",
    "superseded",
    "undo_requested",
    "undone",
    "escalated",
]
_REMEDIATION_KINDS = [
    "remediate",
    "prevent",
    "tune",
]
_REMEDIATION_AUTHORITIES = [
    "policy",
    "approval",
    "none",
]
_REMEDIATION_CODES = [
    "nomination_malformed",
    "unknown_action",
    "nomination_duplicate",
    "arguments_schema_mismatch",
    "agent_stopped",
    "reply_surface_unavailable",
    "http_identity_selected",
    "tune_execution_not_automated",
    "generation_not_current",
    "policy_disarmed",
    "not_automatic",
    "qualification_missing",
    "qualification_stale",
    "verifier_not_independent",
    "out_of_bounds",
    "not_reversible_now",
    "breaker_open",
    "policy_rate_limit",
    "action_rate_limit",
    "incident_limit",
    "turn_limit",
    "target_live",
    "precondition_not_met",
    "precondition_unavailable",
    "admission_unreadable",
    "policy_changed",
    "arguments_mismatch",
    "verified",
    "not-recovered",
    "verifier-unavailable",
    "superseded",
    "none",
]
_REMEDIATION_LIFECYCLE_ATTRIBUTES = {
    "service.name": ["curie-worker"],
    "stage": _REMEDIATION_STAGES,
    "kind": _REMEDIATION_KINDS,
    "authority": _REMEDIATION_AUTHORITIES,
    "code": _REMEDIATION_CODES,
}


_METRICS: dict[str, dict[str, Any]] = {
    "curie.factory.intake.label_pass.age_seconds": _definition(
        "gauge",
        "s",
        "Age of the last clean repository label pass.",
        False,
        {
            "repository": {
                "kind": "bounded",
                "ceiling": 20,
                "reserved": ["other"],
                "overflow": "other",
                "pattern": r"^[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+$",
            }
        },
    ),
    "curie.factory.intake.notice.oldest_owed_age_seconds": _definition(
        "gauge", "s", "Age of the oldest refused trigger-label notice awaiting delivery.", False, {}
    ),
    "curie.factory.scheduled.observations": _definition(
        "counter",
        "{run}",
        "Scheduled CI wrapper runs settled by factory intake, by outcome and reason.",
        True,
        {
            "outcome": ["admitted", "excluded", "refused"],
            "reason": [
                "admitted",
                "personal_owner_required",
                "lookback_expired",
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
            ],
        },
    ),
    "curie.turn.accepted": _definition(
        "counter", "{turn}", "Turns accepted for processing.", True, _TURN_ATTRIBUTES
    ),
    "curie.turn.completed": _definition(
        "counter", "{turn}", "Turns reaching a terminal result.", True, _TURN_COMPLETED_ATTRIBUTES
    ),
    "curie.turn.refused": _definition(
        "counter",
        "{turn}",
        "Callers refused before a turn by a binding's caller list.",
        True,
        _TURN_REFUSED_ATTRIBUTES,
    ),
    "curie.turn.duration": _definition(
        "histogram", "s", "End to end turn duration.", False, _TURN_DURATION_ATTRIBUTES
    ),
    "curie.agent.turn.completed": _definition(
        "counter",
        "{turn}",
        "Terminal turns for one agent. Agent-labeled metrics in each process share "
        "at most 32 distinct slugs; further slugs, non-slugs, and the reserved "
        "names other and unbound "
        "share other. A turn with no resolved agent is unbound. The cap is per "
        "process, so a fleet query can still fold a slug into other on one worker.",
        True,
        _AGENT_TURN_ATTRIBUTES,
    ),
    "curie.schedule.fire": _definition(
        "counter", "{fire}", "Durably settled hook fires.", True, _SCHEDULE_FIRE_ATTRIBUTES
    ),
    "curie.history.resume.cache_read": _definition(
        "histogram",
        "{token}",
        "Provider cache read input tokens on the first turn after structured replay.",
        False,
        _HISTORY_CACHE_ATTRIBUTES,
    ),
    "curie.history.persistence.failure": _definition(
        "counter",
        "{failure}",
        "Transcript persistence failures caused by state capacity limits.",
        True,
        _HISTORY_PERSISTENCE_FAILURE_ATTRIBUTES,
    ),
    "curie.deploy_notice.suppressed": _definition(
        "counter",
        "{outcome}",
        "Git-flow push outcomes whose Slack deploy notices were withheld.",
        True,
        _DEPLOY_NOTICE_SUPPRESSED_ATTRIBUTES,
    ),
    "curie.queue.enqueue": _definition(
        "counter", "{message}", "Messages enqueued.", True, _QUEUE_ATTRIBUTES
    ),
    "curie.queue.process": _definition(
        "counter", "{message}", "Messages processed.", True, _QUEUE_ATTRIBUTES
    ),
    "curie.queue.settle": _definition(
        "counter", "{message}", "Message settlement outcomes.", True, _QUEUE_ATTRIBUTES
    ),
    "curie.queue.retry": _definition(
        "counter",
        "{retry}",
        "Bounded queue redelivery and in-process turn retries.",
        True,
        _QUEUE_RETRY_ATTRIBUTES,
    ),
    "curie.queue.dead_letter": _definition(
        "counter", "{message}", "Messages dead lettered.", True, _QUEUE_ATTRIBUTES
    ),
    "curie.queue.wait.duration": _definition(
        "histogram", "s", "Queue wait duration.", False, _QUEUE_ATTRIBUTES
    ),
    "curie.queue.process.duration": _definition(
        "histogram", "s", "Queue processing duration.", False, _QUEUE_ATTRIBUTES
    ),
    "curie.queue.message.age": _definition(
        "histogram", "s", "Message age at processing.", False, _QUEUE_ATTRIBUTES
    ),
    "curie.queue.pending": _definition(
        "gauge", "{message}", "Pending consumer group messages.", False, _QUEUE_ATTRIBUTES
    ),
    "curie.queue.lag": _definition(
        "gauge", "{message}", "Consumer group lag.", False, _QUEUE_ATTRIBUTES
    ),
    "curie.queue.depth": _definition(
        "gauge", "{message}", "Stream depth.", False, _QUEUE_ATTRIBUTES
    ),
    "curie.thread.lock.wait.duration": _definition(
        "histogram", "s", "Thread lock acquisition duration.", False, _THREAD_ATTRIBUTES
    ),
    "curie.attachments.ledger.append": _definition(
        "counter",
        "{append}",
        "Thread attachment ledger appends after install.",
        True,
        _ATTACHMENT_LEDGER_ATTRIBUTES,
    ),
    "curie.thread.route": _definition(
        "counter", "{decision}", "Thread routing decisions.", True, _THREAD_ATTRIBUTES
    ),
    "curie.thread.route.active": _definition(
        "gauge", "{route}", "Active thread routes.", False, _THREAD_ATTRIBUTES
    ),
    "curie.sandbox.lifecycle": _definition(
        "counter", "{operation}", "Sandbox lifecycle outcomes.", True, _SANDBOX_ATTRIBUTES
    ),
    "curie.sandbox.claim.duration": _definition(
        "histogram", "s", "Sandbox claim duration.", False, _SANDBOX_ATTRIBUTES
    ),
    "curie.sandbox.resume.duration": _definition(
        "histogram", "s", "Sandbox resume duration.", False, _SANDBOX_ATTRIBUTES
    ),
    "curie.sandbox.release.duration": _definition(
        "histogram", "s", "Sandbox release duration.", False, _SANDBOX_ATTRIBUTES
    ),
    "curie.sandbox.active": _definition(
        "gauge", "{sandbox}", "Active sandboxes.", False, _SANDBOX_INVENTORY_ATTRIBUTES
    ),
    "curie.sandbox.suspended": _definition(
        "gauge", "{sandbox}", "Suspended sandboxes.", False, _SANDBOX_INVENTORY_ATTRIBUTES
    ),
    "curie.sandbox.cleanup": _definition(
        "counter", "{sandbox}", "Failed and orphan sandbox cleanup.", True, _SANDBOX_ATTRIBUTES
    ),
    "curie.runner.rpc.request.duration": _definition(
        "histogram", "s", "Runner RPC request duration.", False, _RUNNER_RPC_ATTRIBUTES
    ),
    "curie.runner.rpc.result": _definition(
        "counter", "{request}", "Runner RPC outcomes.", True, _RUNNER_RPC_ATTRIBUTES
    ),
    "curie.approval.lifecycle": _definition(
        "counter", "{approval}", "Approval lifecycle outcomes.", True, _APPROVAL_ATTRIBUTES
    ),
    "curie.approval.pending": _definition(
        "gauge", "{approval}", "Pending approvals.", False, _APPROVAL_PENDING_ATTRIBUTES
    ),
    "curie.approval.pending.age": _definition(
        "gauge", "s", "Age of the oldest pending approval.", False, _APPROVAL_PENDING_ATTRIBUTES
    ),
    "curie.completion.outbox": _definition(
        "gauge",
        "{completion}",
        "Completion-outbox records by inflight, retry, or terminal-delivery state.",
        False,
        _COMPLETION_OUTBOX_ATTRIBUTES,
    ),
    "curie.completion.outbox.age": _definition(
        "gauge",
        "s",
        "Age of the oldest owed completion still retrying delivery.",
        False,
        _COMPLETION_OUTBOX_AGE_ATTRIBUTES,
    ),
    "curie.capacity.wait": _definition(
        "gauge",
        "{turn}",
        "Interactive turns by persisted capacity wait state.",
        False,
        _CAPACITY_WAIT_COUNT_ATTRIBUTES,
    ),
    "curie.slack.socket.identities": _definition(
        "gauge",
        "{identity}",
        "Slack identities the dispatcher serves, and those holding a live Socket Mode socket.",
        False,
        _SLACK_SOCKET_IDENTITY_ATTRIBUTES,
    ),
    "curie.slack.socket.envelopes": _definition(
        "counter",
        "{envelope}",
        "Socket Mode frames Slack delivered, by Slack identity and frame type.",
        True,
        _SLACK_SOCKET_ENVELOPE_ATTRIBUTES,
    ),
    "curie.slack.delivery_canary": _definition(
        "counter",
        "{mention}",
        "Delivery-canary mentions the dispatcher handled, by Slack identity.",
        True,
        _SLACK_DELIVERY_CANARY_ATTRIBUTES,
    ),
    "curie.reply.delivery": _definition(
        "counter", "{reply}", "Reply delivery outcomes.", True, _REPLY_ATTRIBUTES
    ),
    "curie.reply.update.duration": _definition(
        "histogram", "s", "Reply update duration.", False, _REPLY_ATTRIBUTES
    ),
    "curie.reply.post.duration": _definition(
        "histogram", "s", "Reply post duration.", False, _REPLY_ATTRIBUTES
    ),
    "curie.reply.retry": _definition(
        "counter", "{retry}", "Reply delivery retries.", True, _REPLY_RETRY_ATTRIBUTES
    ),
    "curie.http.server.request": _definition(
        "counter", "{request}", "HTTP server requests.", True, _HTTP_ATTRIBUTES
    ),
    "curie.http.server.request.duration": _definition(
        "histogram", "s", "HTTP server request duration.", False, _HTTP_ATTRIBUTES
    ),
    "curie.http.server.active": _definition(
        "up_down_counter",
        "{request}",
        "Active HTTP server requests.",
        False,
        _HTTP_ACTIVE_ATTRIBUTES,
    ),
    "curie.background.loop": _definition(
        "counter", "{run}", "Background loop pass outcomes.", True, _BACKGROUND_ATTRIBUTES
    ),
    "curie.background.last_success.age": _definition(
        "gauge",
        "s",
        "Age of the last successful background pass.",
        False,
        _BACKGROUND_AGE_ATTRIBUTES,
    ),
    "curie.db.pool.checked_out": _definition(
        "gauge",
        "{connection}",
        "Database pool connections checked out.",
        False,
        _DB_POOL_ATTRIBUTES,
    ),
    "curie.db.pool.oldest_checkout.age": _definition(
        "gauge",
        "s",
        "Age of the oldest checked out database pool connection.",
        False,
        _DB_POOL_ATTRIBUTES,
    ),
    "curie.db.pool.starved.age": _definition(
        "gauge",
        "s",
        "Seconds the database pool has been starved, including samples below capacity,"
        " until a connection is handed out; 0 when not starved.",
        False,
        _DB_POOL_ATTRIBUTES,
    ),
    "curie.action_executor.execution": _definition(
        "counter",
        "{execution}",
        "Connector action executions by kind, terminal state, stage, code and connector.",
        True,
        _ACTION_EXECUTION_ATTRIBUTES,
    ),
    "curie.connector.reconcile.skipped_agents": _definition(
        "gauge",
        "{agent}",
        "Agents whose connector applies the reconciler is skipping.",
        False,
        _CONNECTOR_RECONCILE_SKIPPED_ATTRIBUTES,
    ),
    "curie.e2e.reaper.last_success": _definition(
        "gauge",
        "s",
        "Unix time of the end to end namespace reaper's last successful sweep, 0 if none.",
        False,
        _E2E_REAPER_ATTRIBUTES,
    ),
    "curie.e2e.namespaces.expired": _definition(
        "gauge",
        "{namespace}",
        "End to end namespaces past their TTL at the reaper's last pass.",
        False,
        _E2E_REAPER_ATTRIBUTES,
    ),
    "curie.e2e.namespaces.overdue": _definition(
        "gauge",
        "{namespace}",
        "End to end namespaces at least ten minutes past their TTL, or without one, "
        "at the reaper's last pass.",
        False,
        _E2E_REAPER_ATTRIBUTES,
    ),
    "curie.state.mutation": _definition(
        "counter",
        "{mutation}",
        "Agent state and memory entries removed or rewritten.",
        True,
        _STATE_MUTATION_ATTRIBUTES,
    ),
    "curie.state.legacy_token": _definition(
        "counter",
        "{request}",
        "State requests allowed for a sandbox token minted before ADR-0188.",
        True,
        _STATE_LEGACY_TOKEN_ATTRIBUTES,
    ),
    "curie.work_item.reconciler.step.failure": _definition(
        "counter",
        "{failure}",
        "Failed WorkItem reconciler steps.",
        True,
        _WORK_ITEM_RECONCILER_STEP_ATTRIBUTES,
    ),
    "curie.work_item.reconciler.step.consecutive_failures": _definition(
        "gauge",
        "{pass}",
        "Consecutive failed passes for each WorkItem reconciler step.",
        False,
        _WORK_ITEM_RECONCILER_STEP_ATTRIBUTES,
    ),
    "curie.eval.process": _definition(
        "counter", "{job}", "Eval processing outcomes.", True, _EVAL_ATTRIBUTES
    ),
    "curie.worker.supervised.restart": _definition(
        "counter",
        "{restart}",
        "In-process supervised worker task restarts.",
        True,
        _SUPERVISED_RESTART_ATTRIBUTES,
    ),
    "curie.remediation.lifecycle": _definition(
        "counter",
        "{receipt}",
        "Remediation lifecycle receipts posted, by stage, kind, authority and code.",
        True,
        _REMEDIATION_LIFECYCLE_ATTRIBUTES,
    ),
    "curie.tool.result": _definition(
        "counter",
        "{call}",
        "Tool call results by origin and outcome.",
        True,
        _TOOL_RESULT_ATTRIBUTES,
    ),
}

@dataclass(frozen=True)
class _CompiledBoundedDomain:
    admission_key: tuple[str, str]
    ceiling: int
    reserved: frozenset[str]
    overflow: str
    pattern: re.Pattern[str]
    is_agent: bool


@dataclass(frozen=True)
class _CompiledMetric:
    instrument_type: str
    attribute_keys: frozenset[str]
    domains: Mapping[str, frozenset[str] | _CompiledBoundedDomain]
    has_bounded: bool


def _compile_bounded(metric: str, key: str, spec: Mapping[str, Any]) -> _CompiledBoundedDomain:
    pattern_source = str(spec.get("pattern") or _AGENT_LABEL_RE.pattern)
    pattern = _AGENT_LABEL_RE if pattern_source == _AGENT_LABEL_RE.pattern else re.compile(
        pattern_source
    )
    return _CompiledBoundedDomain(
        admission_key=("agent", key) if key == "agent" else (metric, key),
        ceiling=int(spec["ceiling"]),
        reserved=frozenset(spec["reserved"]),
        overflow=str(spec["overflow"]),
        pattern=pattern,
        is_agent=key == "agent",
    )


def _compile_metrics(metrics: Mapping[str, Mapping[str, Any]]) -> dict[str, _CompiledMetric]:
    compiled: dict[str, _CompiledMetric] = {}
    for name, definition in metrics.items():
        raw_attributes: Mapping[str, Any] = definition["attributes"]
        domains: dict[str, frozenset[str] | _CompiledBoundedDomain] = {}
        has_bounded = False
        for key, domain in raw_attributes.items():
            if isinstance(domain, Mapping):
                has_bounded = True
                domains[key] = _compile_bounded(name, key, domain)
            else:
                domains[key] = frozenset(domain)
        compiled[name] = _CompiledMetric(
            instrument_type=str(definition["type"]),
            attribute_keys=frozenset(raw_attributes),
            domains=domains,
            has_bounded=has_bounded,
        )
    return compiled


_COMPILED_METRICS: Final[dict[str, _CompiledMetric]] = _compile_metrics(_METRICS)
_AGENT_BOUNDED_DOMAIN: Final[_CompiledBoundedDomain] = _compile_bounded(
    "curie.agent.turn.completed", "agent", _AGENT_TURN_ATTRIBUTES["agent"]
)
_EMPTY_ATTRIBUTES: Final[dict[str, str]] = {}

_provider: MeterProvider | None = None
_instruments: dict[str, Any] = {}


def declared_metric_manifest() -> dict[str, Any]:
    return {
        "schema_version": "v1",
        "metrics": deepcopy(_METRICS),
    }


def configure_meter_provider(provider: MeterProvider) -> MeterProvider:
    """Create the declared instruments once for the supplied provider."""

    global _provider, _instruments
    if provider is _provider:
        return provider
    meter = provider.get_meter("curie-telemetry")
    factories: dict[str, Callable[[str, str, str], object]] = {
        "counter": meter.create_counter,
        "up_down_counter": meter.create_up_down_counter,
        "histogram": meter.create_histogram,
        "gauge": meter.create_gauge,
    }
    instruments: dict[str, Any] = {}
    for name, definition in _METRICS.items():
        factory = factories[definition["type"]]
        instruments[name] = factory(
            name,
            definition["unit"],
            definition["description"],
        )
    _provider = provider
    _instruments = instruments
    return provider


def _admit_bounded_compiled(spec: _CompiledBoundedDomain, value: str) -> str:
    """Map one label onto the declared ceiling without raising."""

    seen = _BOUNDED_SEEN.setdefault(spec.admission_key, {})
    if value in spec.reserved or value in seen:
        normalized = value
    elif spec.pattern.fullmatch(value) is None or len(seen) >= spec.ceiling:
        normalized = spec.overflow
    else:
        seen[value] = None
        normalized = value
    if spec.is_agent:
        _AGENT_METRIC_LABELS.add(normalized)
    return normalized


def _admit_bounded(metric: str, key: str, spec: Mapping[str, Any], value: str) -> str:
    """Map one label onto the declared ceiling without raising."""

    return _admit_bounded_compiled(_compile_bounded(metric, key, spec), value)


def agent_metric_label(agent_name: str | None) -> str:
    """Normalize an agent name into the shared process-local metric domain."""

    if not agent_name:
        label = "unbound"
    elif agent_name in {"other", "unbound"}:
        label = "other"
    else:
        label = agent_name
    return _admit_bounded_compiled(_AGENT_BOUNDED_DOMAIN, label)


def observed_agent_metric_labels() -> frozenset[str]:
    """Labels used in this process, including reserved and overflow labels."""

    return frozenset(_AGENT_METRIC_LABELS)


def record_metric(
    name: str,
    value: float = 1,
    *,
    attributes: Mapping[str, str] | None = None,
) -> None:
    """Validate and record one declared point."""

    compiled = _COMPILED_METRICS.get(name)
    if compiled is None:
        raise ValueError(f"undeclared metric {name!r}")
    supplied = attributes if attributes is not None else _EMPTY_ATTRIBUTES
    expected_keys = compiled.attribute_keys
    if supplied.keys() != expected_keys:
        unknown = supplied.keys() - expected_keys
        if unknown:
            raise ValueError(f"undeclared attribute for {name}: {sorted(unknown)!r}")
        missing = expected_keys - supplied.keys()
        if missing:
            raise ValueError(f"missing declared attribute for {name}: {sorted(missing)!r}")
    domains = compiled.domains
    normalized: Mapping[str, str]
    if compiled.has_bounded:
        bounded_attrs: dict[str, str] = {}
        for key, item in supplied.items():
            domain = domains[key]
            if isinstance(domain, _CompiledBoundedDomain):
                if not isinstance(item, str):
                    raise ValueError(f"attribute {key!r} value must be a string")
                bounded_attrs[key] = _admit_bounded_compiled(domain, item)
            elif not isinstance(item, str) or item not in domain:
                raise ValueError(f"attribute {key!r} value {item!r} is outside its declared domain")
            else:
                bounded_attrs[key] = item
        normalized = bounded_attrs
    else:
        for key, item in supplied.items():
            domain = domains[key]
            assert isinstance(domain, frozenset)
            if not isinstance(item, str) or item not in domain:
                raise ValueError(f"attribute {key!r} value {item!r} is outside its declared domain")
        normalized = supplied
    if not math.isfinite(float(value)):
        raise ValueError("metric value must be finite")
    instrument = _instruments.get(name)
    if instrument is None:
        return
    context = _normalize_trace_context()
    instrument_type = compiled.instrument_type
    if instrument_type in {"counter", "up_down_counter"}:
        instrument.add(value, normalized, context=context)
    elif instrument_type == "histogram":
        instrument.record(value, normalized, context=context)
    else:
        instrument.set(value, normalized, context=context)
