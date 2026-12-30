//! Typed request bodies for every platform JSON send in [`crate::api`] (#3834).
//!
//! Each struct mirrors one OpenAPI request schema in the committed
//! `apps/api/openapi.json` and is declared in `cli/api-mirrors.json`
//! (`request_mirrors` for the struct, `requests` for the client fn, method and
//! path that send it). The field-parity gate binds every
//! `.json::<T>(..)` send to its operation and field-compares these structs,
//! including optionality (`cli/tests/support/field_parity.rs` documents the
//! exact rules).
//!
//! Conventions:
//!
//! * Request mirrors derive `Serialize` only. Response decoding lives in
//!   `crate::api`; a struct here is never read back from the API.
//! * A key the request may omit is `Option<T>` with
//!   `skip_serializing_if = "Option::is_none"`: `None` sends nothing. A nullable
//!   field whose explicit `null` means something different from omission (the
//!   PATCH clears in `update_agent`, which reads `model_fields_set`) is
//!   `Option<Option<T>>` with the same skip: `None` omits the key (unchanged),
//!   `Some(None)` sends `null` (clear), `Some(Some(v))` sends the value (set).
//! * A nullable field without that skip always sends its key, `null` when
//!   `None`, which is the wire shape those sends have always had.
//! * Fields are declared in wire-name order. The bodies these structs replaced
//!   were `serde_json::Value` objects, which serialize their keys sorted, so the
//!   same order keeps every request byte-identical on the wire.

use std::collections::BTreeMap;

use serde::Serialize;

use crate::api::{ApprovalRouteBindingWrite, HookPartitionInput, SourceBindingInput};

#[derive(Clone, serde::Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct AuthoritySelectionMutation {
    pub expected_lifecycle_generation: u64,
    pub expected_version: u64,
    pub request_id: uuid::Uuid,
    pub selection: HttpSelectionV1,
}

#[derive(Clone, serde::Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct HttpSelectionV1 {
    pub credential_ref: CredentialReferenceV1,
    pub issuer: String,
    pub lookup_url: String,
    pub max_clock_skew_ms: u64,
    pub max_identity_age_ms: u64,
    pub max_membership_age_ms: u64,
    pub mode: String,
}

#[derive(Clone, serde::Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct CredentialReferenceV1 {
    pub generation: u64,
    pub id: String,
}

#[derive(Clone, serde::Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct GroupV1 {
    pub id: String,
    pub issuer: String,
}

#[derive(Clone, serde::Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct AuthorityMutation {
    pub expected_lifecycle_generation: u64,
    pub expected_version: u64,
    pub request_id: uuid::Uuid,
}

#[derive(Clone, serde::Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct OperatorMutation {
    pub expected_version: u64,
    pub request_id: uuid::Uuid,
}

#[derive(Clone, serde::Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct GroupFilterMutation {
    pub expected_version: u64,
    pub groups: Vec<GroupV1>,
    pub request_id: uuid::Uuid,
}

/// `PUT /directory/config/{tenant_id}` (`DirectoryConfigIn`).
#[derive(Clone, serde::Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct DirectoryConfigIn {
    pub expected_version: u64,
    pub governed_domains: Vec<String>,
    pub issuer: String,
    pub managed_by: String,
}

/// `POST /directory/namespaces` (`DirectoryNamespaceIn`).
#[derive(Clone, serde::Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct DirectoryNamespaceIn {
    #[serde(
        default,
        deserialize_with = "directory_authority",
        skip_serializing_if = "Option::is_none"
    )]
    pub authority: Option<String>,
    pub key: String,
    pub kind: String,
    pub provider: String,
    pub tenant_id: String,
}

fn directory_authority<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<String>, D::Error> {
    // Omission asks the server to derive authority; explicit null is invalid.
    <String as serde::Deserialize>::deserialize(deserializer).map(Some)
}

/// `POST /directory/teams` (`DirectoryTeamIn`).
#[derive(Clone, serde::Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct DirectoryTeamIn {
    pub external_id: String,
    pub name: String,
    pub tenant_id: String,
}

/// `POST /agents` (`AgentCreate`). Deploy creates an agent with its one
/// channel and, when asked, its repository binding; every other setting is
/// written afterwards by its own verb.
#[derive(Debug, Clone, Serialize)]
pub struct AgentCreate {
    pub channel: ChannelBindingWrite,
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub repo_full_name: Option<String>,
}

/// One channel binding as written (`ChannelBindingWrite`): the
/// `AgentCreate.channel` value and the `POST /agents/{id}/channels` body.
/// `trigger_label` (#4361) is sent only when the operator names one, so an
/// unlabelled tracker surface keeps serving the configured tracker label.
#[derive(Debug, Clone, Serialize)]
pub struct ChannelBindingWrite {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub adapter: Option<String>,
    pub address: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub endpoint: Option<String>,
    pub kind: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trigger_label: Option<String>,
}

/// `PATCH /agents/{id}` (`AgentUpdate`). Every field is optional: an omitted
/// key leaves the stored value unchanged. `model`, `thinking`,
/// `execution_deadline_seconds`, `runner_resources`,
/// `publication_branch_prefix` and `factory_slack_channel` are three-state because the router reads
/// `model_fields_set` for them, so an explicit `null` clears the value.
///
/// Deliberately not `Debug`: `secrets` carries connector secret values.
#[derive(Clone, Default, Serialize)]
pub struct AgentUpdate {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub approval_required_tools: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub approval_routes: Option<BTreeMap<String, ApprovalRouteBindingWrite>>,
    /// ADR 0271: the agent's `connector_requester_identity_version` the route
    /// write was composed against. Sent only beside `approval_routes`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub approval_routes_expected_version: Option<u64>,
    /// ADR 0270 decision 1. Sent only with the expected version below and
    /// nothing else: the API refuses a flag write sharing its PATCH.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub connector_requester_identity: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub connector_requester_identity_expected_version: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub execution_deadline_seconds: Option<Option<u32>>,
    /// Where a factory run's progress posts. Three-state like `model`: omitted
    /// leaves it, explicit `null` clears it, a value sets it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub factory_slack_channel: Option<Option<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub factory_public_slack_channel: Option<Option<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hook_partitions: Option<BTreeMap<String, HookPartitionInput>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub memory_rule_proposals: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub memory_writes: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<Option<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reviewer_model: Option<Option<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub publication_branch_prefix: Option<Option<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub publication_draft: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub publication_policy: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub repo_full_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub runner_resources: Option<Option<serde_json::Map<String, serde_json::Value>>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub secrets: Option<BTreeMap<String, String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_bindings: Option<BTreeMap<String, SourceBindingInput>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub thinking: Option<Option<String>>,
}

/// `PUT /agents/{id}/channels/callers` (`ChannelCallersWrite`). The key is
/// required; `null` clears the list so everyone may talk to the bot again.
#[derive(Debug, Clone, Serialize)]
pub struct ChannelCallersWrite {
    pub allowed_callers: Option<Vec<String>>,
}

/// `PUT /agents/{id}/access-policy` (`AgentAccessPolicyWrite`, ADR 0220).
/// Both team keys are required; `null` clears that role. `expected_version`
/// is the version last read, 0 when the agent has no policy yet.
#[derive(Debug, Clone, Serialize)]
pub struct AgentAccessPolicyWrite {
    pub invocation_team_id: Option<String>,
    pub approver_team_id: Option<String>,
    pub expected_version: u64,
}

/// `POST /channels/token` (`ChannelTokenRequest`).
#[derive(Debug, Clone, Serialize)]
pub struct ChannelTokenRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub adapter: Option<String>,
    pub address: String,
    pub kind: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ttl_s: Option<i64>,
}

/// `POST /agents/{id}/versions` (`VersionCreate`). `commit_sha` is always sent,
/// `null` when the deploy has no commit.
#[derive(Debug, Clone, Serialize)]
pub struct VersionCreate {
    pub commit_sha: Option<String>,
    pub created_by: String,
    pub version_label: String,
}

/// `POST /deployments` (`DeploymentCreate`). `workspace_enabled` is omitted to
/// preserve the agent's current workspace capability.
#[derive(Debug, Clone, Serialize)]
pub struct DeploymentCreate {
    pub agent_id: String,
    pub commit_sha: Option<String>,
    pub environment: String,
    pub version_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workspace_enabled: Option<bool>,
}

/// `POST /deploy-targets/resolve` and `POST /deploy-targets/list`
/// (`ResolveTargetRequest`): the `deploy.yaml` text, never parsed by the CLI.
#[derive(Debug, Clone, Serialize)]
pub struct ResolveTargetRequest {
    pub content: String,
    pub target: String,
}

/// `POST /git-flow/routing-check` (`RoutingCheckRequest`).
#[derive(Debug, Clone, Serialize)]
pub struct RoutingCheckRequest {
    pub content: Option<String>,
    pub repo_full_name: String,
}

/// `POST /agents/{id}/memory` (`MemoryEntryCreate`).
#[derive(Debug, Clone, Serialize)]
pub struct MemoryEntryCreate {
    pub content: String,
}

/// `PUT /agents/{id}/memory/guidance` (`MemoryGuidanceIn`).
#[derive(Debug, Clone, Serialize)]
pub struct MemoryGuidanceIn {
    pub text: String,
}

/// `POST /approvals/{id}/resolve` (`ApprovalResolve`).
#[derive(Debug, Clone, Serialize)]
pub struct ApprovalResolve {
    pub decision: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
    /// ADR 0297: the acknowledged source revision of a flagged approval.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_revision: Option<String>,
}

/// `POST /approvals/{id}/recover` (`ApprovalRecover`).
#[derive(Debug, Clone, Serialize)]
pub struct ApprovalRecover {
    pub disposition: String,
    pub reason: String,
    pub recovery_key: String,
}

/// `POST /approvals/principals/operator` (`ApprovalPrincipalMint`).
#[derive(Debug, Clone, Serialize)]
pub struct ApprovalPrincipalMint {
    pub subject: String,
}

/// `POST /console/login-codes` (`ConsoleLoginCodeMint`).
#[derive(Debug, Clone, Serialize)]
pub struct ConsoleLoginCodeMint {
    pub subject: String,
}

/// `POST /evals/trigger` (`EvalTriggerRequest`).
#[derive(Debug, Clone, Serialize)]
pub struct EvalTriggerRequest {
    pub agent_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub suite: Option<String>,
}

// @spec ACTION-EXECUTOR-23 @spec ACTION-EXECUTOR-3
/// `POST /actions/{action_id}/undo` (`ActionUndo`). Always sent empty: the
/// actor is the authenticated principal, never a claim in the body, and the
/// platform observes the live state itself. Braced, not a unit struct, so it
/// serializes as `{}` rather than `null`.
#[derive(Debug, Clone, Default, Serialize)]
pub struct ActionUndo {}

// @spec AUTOMATED-REMEDIATION-2 @spec AUTOMATED-REMEDIATION-3
/// `POST .../remediation-policy/arm` and `.../disarm`
/// (`RemediationPolicyMutation`): compare and swap on the generation, plus the
/// idempotency key. `DELETE` carries the same pair in its query.
#[derive(Debug, Clone, Serialize)]
pub struct RemediationPolicyMutation {
    pub expected_generation: String,
    pub operation_id: String,
}

// @spec AUTOMATED-REMEDIATION-2 @spec AUTOMATED-REMEDIATION-3
/// `PUT .../remediation-policy` (`RemediationPolicyWrite`): the CAS pair and
/// the policy document exactly as the operator's file holds it (always a
/// JSON object: the validator refuses anything else before a send).
#[derive(Debug, Clone, Serialize)]
pub struct RemediationPolicyWrite {
    pub expected_generation: String,
    pub operation_id: String,
    pub policy: serde_json::Map<String, serde_json::Value>,
}

// @spec AUTOMATED-REMEDIATION-11
/// `POST .../remediation-policy/breakers/{breaker_id}/close`
/// (`RemediationBreakerClose`): why the operator closes the breaker. Never
/// blank: the CLI refuses a blank reason before any request.
#[derive(Debug, Clone, Serialize)]
pub struct RemediationBreakerClose {
    pub reason: String,
}

// @spec AUTOMATED-REMEDIATION-22
/// `PUT /agents/{agent_id}/remediation-qualifications/{id}`
/// (`RemediationQualificationWrite`): the declaration it qualifies, the
/// operator's evidence references exactly as the file holds them, and the
/// worst case statement. `generation` is a canonical decimal string.
#[derive(Debug, Clone, Serialize)]
pub struct RemediationQualificationWrite {
    pub action: String,
    pub evidence: serde_json::Map<String, serde_json::Value>,
    pub generation: String,
    pub hook: String,
    pub worst_case: String,
}

// @spec AUTOMATED-REMEDIATION-22
/// `POST .../remediation-qualifications/{id}/verifier-runs`
/// (`RemediationVerifierRunStart`): exactly the hook, the action and one
/// literal member of its allowed targets. No tool, argument or connector.
#[derive(Debug, Clone, Serialize)]
pub struct RemediationVerifierRunStart {
    pub action: String,
    pub hook: String,
    pub target: TargetLiteral,
}

// @spec AUTOMATED-REMEDIATION-22
/// A literal member of an action's `target.allowed`: a JSON scalar, sent as
/// that type (never `null`, which a bare `serde_json::Value` could send).
#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(untagged)]
pub enum TargetLiteral {
    Integer(i64),
    Number(f64),
    Bool(bool),
    Text(String),
}

/// Request body of `POST /work-items/{id}/retry` (`WorkItemRetryIn`, #5431).
#[derive(Debug, Clone, Serialize)]
pub struct WorkItemRetryRequest {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub dry_run: Option<bool>,
    pub expected_version: u64,
    pub reason: String,
    pub request_id: uuid::Uuid,
}

/// Request body of `POST /agents/{id}/memory/rules/{rule_id}/accept`, `/reject`
/// and `/remove` (`MemoryRuleDecision`, #5797): the version the person read.
#[derive(Debug, Clone, Serialize)]
pub struct MemoryRuleDecision {
    pub expected_version: i64,
}

/// Request body of `POST /coworker-teams/backfill` (`CoworkerTeamBackfillIn`, ADR 0307).
#[derive(Debug, Clone, Serialize)]
pub struct CoworkerTeamBackfillIn {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub batch_size: Option<u32>,
}
