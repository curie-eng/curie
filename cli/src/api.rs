//! Client for the platform API (apps/api, committed openapi.json contract).
//!
//! `curie cluster deploy` pushes a local bundle to the platform: find-or-create the
//! agent, create a version, upload the tar.gz bundle (validated server-side by
//! the frozen plugin-format package), and create a deployment. Auth is the
//! X-API-Key header.

use anyhow::{bail, Context, Result};
use serde::{Deserialize, Serialize};

use crate::api_requests::{
    ActionUndo, AgentAccessPolicyWrite, AgentCreate, AgentUpdate, ApprovalPrincipalMint,
    ApprovalRecover, ApprovalResolve, AuthorityMutation, AuthoritySelectionMutation,
    ChannelBindingWrite, ChannelCallersWrite, ChannelTokenRequest, ConsoleLoginCodeMint,
    CoworkerTeamBackfillIn, DeploymentCreate, DirectoryConfigIn, DirectoryNamespaceIn,
    DirectoryTeamIn, EvalTriggerRequest, GroupFilterMutation, MemoryEntryCreate, MemoryGuidanceIn,
    OperatorMutation, RemediationBreakerClose, RemediationPolicyMutation, RemediationPolicyWrite,
    RemediationQualificationWrite, RemediationVerifierRunStart, ResolveTargetRequest,
    RoutingCheckRequest, VersionCreate, WorkItemRetryRequest,
};

pub struct ApiClient {
    base_url: String,
    api_key: String,
    http: reqwest::Client,
}

/// One-time delivery returned by the administrative operator-principal mint.
///
/// Deliberately does not derive `Debug`: the token may be printed only by the
/// explicit mint result, never by an incidental diagnostic.
pub struct OperatorPrincipalDelivery {
    pub token: String,
    pub subject: String,
    pub expires_at: String,
}

/// One-time delivery returned by the administrative console login-code mint.
///
/// Like [`OperatorPrincipalDelivery`], this is intentionally not `Debug` so a
/// future error path cannot accidentally include the credential.
pub struct ConsoleLoginCodeDelivery {
    pub code: String,
    pub subject: String,
    pub expires_at: String,
}

fn required_response_string(
    body: &serde_json::Value,
    field: &str,
    response_name: &str,
) -> Result<String> {
    body.get(field)
        .and_then(serde_json::Value::as_str)
        .map(str::to_owned)
        .with_context(|| format!("decoding {response_name}: missing string field {field:?}"))
}

/// One batch response from `POST /coworker-teams/backfill` (`CoworkerTeamBackfillOut`, ADR 0307).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CoworkerTeamBackfillOut {
    pub teams_created: u64,
    pub work_types_created: u64,
    pub legacy_policies_reconciled: u64,
    pub work_items_updated: u64,
    pub work_items_untyped: u64,
    pub skipped_no_team: u64,
    pub skipped_deleted_work_type: u64,
    pub remaining: u64,
}

/// One cursor page from the rollout-free disconnected cluster-message reply
/// relay. The API stores channel-protocol events verbatim; the CLI projects
/// only the fields needed to render progress and recognize semantic completion.
#[derive(Debug, Clone, Deserialize)]
pub(crate) struct ClusterMessageReplyPage {
    pub(crate) events: Vec<ClusterMessageReplyEvent>,
    pub(crate) next_cursor: usize,
    pub(crate) terminal: bool,
}

/// The tolerant CLI projection of one channel-protocol reply event.
///
/// Unknown fields remain server-owned, while the discriminant and the two
/// values that drive terminal behavior are retained. This is intentionally not
/// another copy of the channel protocol: the API validates and stores that
/// protocol, and the CLI is only its read-side observer.
#[derive(Debug, Clone, Deserialize)]
pub(crate) struct ClusterMessageReplyEvent {
    #[serde(rename = "event")]
    pub(crate) kind: String,
    #[serde(default)]
    pub(crate) text: Option<String>,
    #[serde(default)]
    pub(crate) status: Option<String>,
    #[serde(default)]
    pub(crate) outcome: Option<String>,
    /// Reply wire 1.1's progress payload (ADR-0130), a card or a milestone.
    /// Present, the event is never the turn's reply.
    #[serde(default)]
    pub(crate) progress: Option<ClusterMessageProgress>,
}

/// The fields of a relayed progress card or milestone the CLI shows as a
/// status line. Tolerant like the event: a field it does not read is ignored.
#[derive(Debug, Clone, Deserialize)]
pub(crate) struct ClusterMessageProgress {
    pub(crate) kind: String,
    #[serde(default)]
    pub(crate) state: Option<String>,
    #[serde(default)]
    pub(crate) milestone: Option<String>,
    #[serde(default)]
    pub(crate) summary: String,
}

/// The channel used when an agent is first created if `--slack-channel` is
/// omitted; on an existing agent an omitted channel is left untouched. Must
/// satisfy the platform API's channel-ID validation (`^[CDG][A-Z0-9]{7,}$`),
/// so this is a valid Slack channel-ID shape, not a `#name`.
pub const DEFAULT_SLACK_CHANNEL: &str = "C0LOCALDEV";

/// What an absent target `env` means: `ResolvedTarget.env` and
/// `NamedTarget.env` default to `"dev"` in the committed OpenAPI schema.
fn default_target_env() -> String {
    "dev".to_string()
}

/// @spec ADR-0168 d8. What an absent `identity` means on a target the API
/// resolved: the API predates this decision, and every target it knows is on
/// the default.
fn default_identity() -> String {
    DEFAULT_SLACK_IDENTITY.to_string()
}

/// Kubernetes objects the API derived from a version's `connectors.yaml`.
///
/// The API renders these; the CLI applies them. Rendering is a pure function so
/// the API needs no cluster access for it, and cluster-write authority stays
/// with the operator running this command (ADR-0086, #1063).
/// What a named `deploy.yaml` target resolves to (ADR-0089).
#[derive(Debug, Clone, Deserialize)]
pub struct ResolvedTarget {
    pub agent: Option<String>,
    /// Optional on the wire; an omitted env is the API's own default.
    #[serde(default = "default_target_env")]
    pub env: String,
    pub slack_channel: Option<String>,
    /// @spec ADR-0168 d8. The identity the binding speaks through.
    #[serde(default = "default_identity")]
    pub identity: String,
    /// @spec ADR-0168 d8. The connectors the bound agent runs; `None` is
    /// every declared one.
    #[serde(default)]
    pub connectors: Option<Vec<String>>,
}

/// One environment whose pushes a repository can no longer route (#1221).
///
/// `message` is the platform resolver's OWN text. The CLI prints it verbatim
/// and never paraphrases it: the routing rule lives in `gitflow.py`, and a
/// restatement here would be free to drift from the rule a push enforces.
#[derive(Debug, Clone, Deserialize)]
pub struct RoutingCheckProblem {
    #[serde(default)]
    pub environment: String,
    #[serde(default)]
    pub code: String,
    #[serde(default)]
    pub message: String,
}

/// Whether git-flow pushes to a repository still resolve to an agent (#1221).
///
/// Every field carries `serde(default)`: this decode is advisory, and a
/// platform that answers with a narrower shape must degrade to "nothing to
/// warn about" rather than panic a deploy that otherwise succeeded.
#[derive(Debug, Clone, Deserialize)]
pub struct RoutingCheck {
    #[serde(default)]
    pub repo_full_name: String,
    #[serde(default)]
    pub agent_count: u32,
    #[serde(default)]
    pub agents: Vec<String>,
    #[serde(default = "yes")]
    pub resolvable: bool,
    #[serde(default)]
    pub unresolvable: Vec<RoutingCheckProblem>,
}

/// `resolvable` defaults to TRUE when absent: silence must mean "no problem
/// reported", never a warning invented from a field the platform never sent.
fn yes() -> bool {
    true
}

/// One target plus the name it is declared under (ADR-0089).
#[derive(Debug, Clone, Deserialize)]
pub struct NamedTarget {
    pub name: String,
    pub agent: Option<String>,
    /// Optional on the wire; an omitted env is the API's own default.
    #[serde(default = "default_target_env")]
    pub env: String,
    pub slack_channel: Option<String>,
    /// @spec ADR-0168 d8. The identity the binding speaks through.
    #[serde(default = "default_identity")]
    pub identity: String,
    /// @spec ADR-0168 d8. The connectors the bound agent runs; `None` is
    /// every declared one.
    #[serde(default)]
    pub connectors: Option<Vec<String>>,
}

#[derive(Debug, Clone, Deserialize, Default)]
pub struct ListedTargets {
    #[serde(default)]
    pub targets: Vec<NamedTarget>,
}

#[derive(Debug, Clone, Deserialize, Default)]
pub struct ConnectorProxyIdentitySpec {
    pub connector: String,
    pub registration_id: String,
    pub tenant_id: String,
    pub audience: String,
    pub issuer: String,
    pub exchange_audience: String,
    pub secret_name: String,
    #[serde(default)]
    pub labels: std::collections::BTreeMap<String, String>,
    pub key_generation: u64,
    #[serde(default)]
    pub registered_public_key: Option<String>,
    /// ADR 0297 hosted peer calls: the Secret holding this connector's
    /// peer-exchange credential, which the in-cluster reconciler writes.
    #[serde(default)]
    pub peer_credential_secret_name: Option<String>,
    /// The SHA-256 the API holds for that credential, once registered.
    #[serde(default)]
    pub registered_peer_credential_sha256: Option<String>,
}

#[derive(Debug, Clone, Deserialize, Default)]
pub struct ConnectorManifests {
    #[serde(default)]
    pub manifests: Vec<serde_json::Value>,
    /// The Secret Curie owns, and the keys whose VALUES this caller must
    /// resolve. Declared by the API rather than inferred from the manifests:
    /// since #1163 a connector may reference a Secret provisioned out of band,
    /// and resolving those keys locally would both fail and defeat the point.
    #[serde(default)]
    pub owned_secret_name: String,
    #[serde(default)]
    pub owned_secret_keys: Vec<String>,
    #[serde(default)]
    pub mcp_entries: std::collections::BTreeMap<String, serde_json::Value>,
    /// The version whose bundle was read. Required on the wire.
    pub version_id: String,
    /// plugin.json triggers as stored. Optional on the wire, where an omitted
    /// list means no triggers (the schema's empty default).
    #[serde(default)]
    pub triggers: Vec<serde_json::Value>,
    /// Public metadata for proof-required connectors whose proxy keypair is
    /// generated locally where its Secret is created (ADR 0297).
    #[serde(default)]
    pub proxy_identities: Vec<ConnectorProxyIdentitySpec>,
}

/// One of an agent's channel bindings (ADR-0118, #1525): `kind` names the
/// ingress (`"slack"` today) and `address` is the kind-specific identifier the
/// worker resolver matches turns against. An agent holds one or more, so the
/// pair -- never the address alone -- identifies a binding.
///
/// Mirrors the API's `ChannelBindingOut`, which is the READ shape and carries no
/// address-shape rule (#1914): an upgraded install can hold an address the write
/// path would now refuse, and the CLI has to be able to PRINT that value rather
/// than fail to parse the agent it belongs to.
///
/// `adapter` is the identity this binding speaks through (ADR-0168 decision 3):
/// a Slack binding stored with none reads back `"default"`, a non-Slack binding
/// reads its adapter slug or `null` when no route is configured. `#[serde(default)]`
/// keeps a platform that predates the field parsing to `None`.
///
/// `allowed_callers` is who may talk to the bot through this binding (ADR 0175):
/// `None` means everyone, which is also what a platform that predates the field
/// reads as. Skipped when serializing a `None`, so no request built from this
/// struct can send a key the binding write models refuse.
#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq)]
pub struct ChannelBinding {
    pub kind: String,
    pub address: String,
    #[serde(default)]
    pub adapter: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub allowed_callers: Option<Vec<String>>,
    /// Additional binding restriction on version 2 HTTP answers (ADR 0306).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub allowed_approvers: Option<Vec<String>>,
    /// The label that starts factory work through a tracker surface (#4361).
    /// `None` serves the configured tracker label, and is what a platform that
    /// predates the field reads as.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trigger_label: Option<String>,
}

/// The identity every Slack binding had before ADR-0168: the installation's one
/// Slack app (ADR-0168 decision 1), and what an omitted Slack adapter means.
pub const DEFAULT_SLACK_IDENTITY: &str = "default";

impl ChannelBinding {
    /// `adapter`, unless it is the default Slack identity.
    ///
    /// That one value is what an omitted Slack adapter already means
    /// (`aci_protocol.turn.route_identity`), so display stays silent about it
    /// and a request leaves it out: an API that predates ADR-0168 decision 3
    /// refuses an `adapter` it has no field for. Only Slack has a default
    /// identity, so a non-Slack slug that happens to read "default" is kept.
    pub fn named_adapter(&self) -> Option<&str> {
        self.adapter
            .as_deref()
            .filter(|adapter| !(self.kind == "slack" && *adapter == DEFAULT_SLACK_IDENTITY))
    }
}

/// An agent's invocation and approver teams (`AgentAccessPolicyOut`, ADR 0220).
/// Version 0 with no `updated_at` means no policy was ever set.
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct AgentAccessPolicy {
    pub agent_id: String,
    pub tenant_id: String,
    pub invocation_team_id: Option<String>,
    pub approver_team_id: Option<String>,
    pub version: u64,
    pub updated_at: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct Agent {
    pub id: String,
    pub name: String,
    /// Hook name to conversation partition pointer. The operator CLI reads
    /// these maps and sends replacements through the existing agent PATCH.
    #[serde(default)]
    pub hook_partitions: Option<std::collections::BTreeMap<String, serde_json::Value>>,
    /// Hook name to allowlisted workload mapping.
    #[serde(default)]
    pub source_bindings: Option<std::collections::BTreeMap<String, serde_json::Value>>,
    /// Every channel this agent answers on, ordered by `(kind, address)`
    /// server-side. One or more (ADR-0118): the API refuses to remove the last
    /// one, because an agent bound to nothing is deployed and answers nowhere.
    pub channels: Vec<ChannelBinding>,
    /// The repository whose pushes deploy this agent (ADR-0014). Set at
    /// creation via `--repo`, or bound later by PATCH since `AgentUpdate`
    /// carries the field (#1194). ADR-0091 dropped the unique index, so
    /// several agents may share one repository.
    #[serde(default)]
    pub repo_full_name: Option<String>,
    /// Tool names gated behind human approval (#245). Present on `AgentOut`;
    /// `#[serde(default)]` keeps older/leaner responses parsing to None.
    #[serde(default)]
    pub approval_required_tools: Option<Vec<String>>,
    /// Manifest route name -> workspace binding (#247, #420, #1460). Read back
    /// by `approvals --list-routes`; writes use a separate strict DTO so this
    /// display-only, transport-redacted response can never become PATCH input.
    /// `#[serde(default)]` keeps a pre-#247 response parsing to None, which is
    /// the same fact as "no routes bound".
    #[serde(default)]
    pub approval_routes: Option<std::collections::BTreeMap<String, ApprovalRouteBindingResponse>>,
    /// Per-agent model override, forwarded as `CURIE_MODEL` at sandbox boot
    /// (#254). `None` means no override: the platform default applies. Modeled
    /// since #1311 gave the CLI a verb that reads and writes it -- until then
    /// the only way to set it was a raw authenticated PATCH, which is exactly
    /// the one-entry-point rule this field now satisfies.
    #[serde(default)]
    pub model: Option<String>,
    /// Per-agent reviewer model override, forwarded as CURIE_REVIEWER_MODEL
    /// at sandbox boot. None delegates to the credential's reviewer default.
    #[serde(default)]
    pub reviewer_model: Option<String>,
    /// Per-agent thinking-depth override, forwarded as `CURIE_THINKING` at
    /// sandbox boot (#1182, ADR-0098). `None` means the platform default
    /// applies. Same three-way PATCH semantics as `model`: omitted leaves it,
    /// explicit null clears it.
    #[serde(default)]
    pub thinking: Option<String>,
    /// Per-agent execution deadline in seconds for factory work items (#3071),
    /// 60 to 43200. `None` means the 1800 s default. Same three-way PATCH
    /// semantics as `model`.
    #[serde(default)]
    pub execution_deadline_seconds: Option<u32>,
    /// Per-agent runner cpu, memory, and ephemeral-storage (#3209). `None`
    /// means the chart block. Same three-way PATCH semantics as `model`.
    #[serde(default)]
    pub runner_resources: Option<serde_json::Value>,
    /// Whether this agent's bindings share one workflow-state namespace
    /// (`true`) or each get their own (`false`, the default) (#1525 follow-up,
    /// ADR-0118). Cardinality alone opts an agent into multiple surfaces; this
    /// is the separate, explicit toggle for whether those surfaces share
    /// cross-turn state.
    pub memory: bool,
    /// Whether the runner mounts its remember/update/forget memory tools for
    /// this agent (#1461). Defaulted so a platform older than the field reads
    /// as off, which is what it does.
    #[serde(default)]
    pub memory_writes: bool,
    /// Whether the agent may propose memory rules for a person to accept
    /// (#5796). Defaulted so a platform older than the field reads as off.
    #[serde(default)]
    pub memory_rule_proposals: bool,
    /// Who resolves publication approval. Missing responses stay on human approval.
    #[serde(default = "default_publication_policy")]
    pub publication_policy: String,
    #[serde(default = "default_publication_policy_version")]
    pub publication_policy_version: i64,
    #[serde(default)]
    pub publication_draft: bool,
    #[serde(default)]
    pub publication_branch_prefix: Option<String>,
    /// The original factory Slack progress destination.
    #[serde(default)]
    pub factory_slack_channel: Option<String>,
    #[serde(default)]
    pub factory_public_slack_channel: Option<String>,
    /// Whether this agent's connector calls carry the verified requester (ADR
    /// 0270 decision 1). `None` means a platform older than the flag, which
    /// `approvals --requester-identity` reports instead of reading it as off.
    #[serde(default)]
    pub connector_requester_identity: Option<bool>,
    /// The version the flag's next compare-and-set write must name.
    #[serde(default)]
    pub connector_requester_identity_version: Option<u64>,
}

/// An operator authored hook configuration file. Absent maps are omitted from
/// PATCH so changing one map leaves the other untouched. An empty map clears
/// that map. The API remains the authority for pointer and name validation.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HookConfigInput {
    #[serde(default)]
    hook_partitions: Option<std::collections::BTreeMap<String, HookPartitionInput>>,
    #[serde(default)]
    source_bindings: Option<std::collections::BTreeMap<String, SourceBindingInput>>,
}

impl HookConfigInput {
    pub fn is_empty(&self) -> bool {
        self.hook_partitions.is_none() && self.source_bindings.is_none()
    }

    /// The `PATCH /agents/{id}` body carrying exactly the maps the file names.
    pub fn into_update(self) -> AgentUpdate {
        AgentUpdate {
            hook_partitions: self.hook_partitions,
            source_bindings: self.source_bindings,
            ..AgentUpdate::default()
        }
    }
}

/// One hook's conversation partition pointer, as an operator file writes it
/// and as `AgentUpdate.hook_partitions` sends it (`HookPartitionConfig`).
#[derive(Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct HookPartitionInput {
    pointer: String,
}

/// One hook's allowlisted workload mapping (`SourceBindingConfig`).
#[derive(Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct SourceBindingInput {
    workload_pointer: String,
    map: std::collections::BTreeMap<String, SourceBindingEntryInput>,
}

/// One allowlisted repository and revision (`SourceBindingEntry`).
#[derive(Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct SourceBindingEntryInput {
    repository: String,
    revision: String,
}

fn default_publication_policy() -> String {
    "approve".to_string()
}

fn default_publication_policy_version() -> i64 {
    1
}

/// One route's display-only binding, mirroring `ApprovalRouteBindingOut`.
///
/// `resolution` is the one interactive Slack card, `notification` is an
/// optional text-only ping, and `approvers` is WHO may act. The response model
/// intentionally has no transport fields and no conversion into the strict
/// PATCH graph below.
#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq)]
pub struct ApprovalRouteBindingResponse {
    pub resolution: ApprovalResolutionResponse,
    #[serde(default)]
    pub notification: Option<ApprovalNotificationTargetResponse>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub approvers: Option<ApprovalApprovers>,
    #[serde(
        default,
        deserialize_with = "deserialize_route_deadline",
        skip_serializing_if = "Option::is_none"
    )]
    pub expires_in_seconds: Option<Option<u64>>,
    #[serde(
        default,
        deserialize_with = "deserialize_reminder_interval",
        skip_serializing_if = "Option::is_none"
    )]
    pub remind_every_s: Option<Option<u64>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub proof_required_tools: Option<Vec<String>>,
    /// ADR 0271: the approver-ticket selector registered on this route, with
    /// the server-owned pinned `ceiling.approver_role`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub approver_ticket: Option<ApproverTicketResponse>,
    /// ADR 0297: the source-ticket signer registered on this route.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_ticket_signer: Option<SourceTicketSignerResponse>,
    /// ADR 0271: the stored effective separation policy for the selector.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub separation: Option<ApprovalSeparationResponse>,
}

/// A route's approver-ticket registration as the API returns it. Tolerant of
/// fields a newer server adds.
#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq)]
pub struct ApproverTicketResponse {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub connector: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tool: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub key_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub public_key: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ceiling: Option<ApproverCeilingResponse>,
}

/// A route's source-ticket signer registration as the API returns it (ADR
/// 0297). Tolerant of fields a newer server adds.
#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq)]
pub struct SourceTicketSignerResponse {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub connector: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tool: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub key_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub public_key: Option<String>,
}

/// The operator-approved ceiling of a registration. `approver_role` is the
/// server-owned pinned copy of the agent's approver role configuration, kept
/// opaque: the CLI shows and echoes it, and never interprets it.
#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq)]
pub struct ApproverCeilingResponse {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub approver_role_version: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub users: Option<Vec<ApproverUserResponse>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub approver_role: Option<serde_json::Value>,
}

/// One identity-provider user named in a ceiling.
#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq)]
pub struct ApproverUserResponse {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub issuer: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub subject: Option<String>,
}

/// The stored separation policy of a route, with or without a selector.
#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq)]
pub struct ApprovalSeparationResponse {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub exclude_requester: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub exempt_group: Option<ExemptGroupResponse>,
}

/// The identity-provider group exempt from the requester exclusion, as the
/// API returns it. Tolerant of fields a newer server adds.
#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq)]
pub struct ExemptGroupResponse {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub issuer: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub id: Option<String>,
}

fn deserialize_route_deadline<'de, D>(deserializer: D) -> Result<Option<Option<u64>>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let value = Option::<u64>::deserialize(deserializer)?;
    if value.is_some_and(|duration| !(1..=315_360_000).contains(&duration)) {
        return Err(serde::de::Error::custom(
            "expires_in_seconds must be between 1 and 315360000, or null",
        ));
    }
    Ok(Some(value))
}

fn deserialize_reminder_interval<'de, D>(deserializer: D) -> Result<Option<Option<u64>>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let value = Option::<u64>::deserialize(deserializer)?;
    if value.is_some_and(|interval| !(1..=i32::MAX as u64).contains(&interval)) {
        return Err(serde::de::Error::custom(
            "remind_every_s must be between 1 and 2147483647, or null",
        ));
    }
    Ok(Some(value))
}

/// Where a route's card goes, as the API returns it: a fixed channel, or the
/// conversation that asked (ADR-0177). Untagged, so each form decodes from its
/// own keys; the fixed form is tried first.
#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq)]
#[serde(untagged)]
pub enum ApprovalResolutionResponse {
    Fixed(ApprovalResolutionTargetResponse),
    ApproverDm(ApproverDmTargetResponse),
    RequestingSurface(RequestingSurfaceTargetResponse),
}

impl ApprovalResolutionResponse {
    /// One human-readable phrase naming where the card goes.
    pub fn describe(&self) -> String {
        match self {
            Self::Fixed(target) => format!("{}:{}", target.kind, target.address),
            Self::RequestingSurface(target) => target.mode.clone(),
            Self::ApproverDm(target) => format!("{} (identity {})", target.mode, target.identity),
        }
    }
}

/// Fixed interactive target returned by the API. The current resolver supports
/// Slack only, but response decoding stays tolerant of a future server extension.
#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq)]
pub struct ApprovalResolutionTargetResponse {
    pub kind: String,
    pub address: String,
}

/// The `{"mode": "requesting_surface"}` resolution as the API returns it.
#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct RequestingSurfaceTargetResponse {
    pub mode: String,
}

/// The `{"mode": "approver_dm", "identity": "<slug>"}` resolution as the API
/// returns it (ADR 0272).
#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct ApproverDmTargetResponse {
    pub mode: String,
    pub identity: String,
}

/// Text-only notification target returned by the API. Endpoint and adapter are
/// deliberately absent: transport belongs to the write/stored model only.
#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq)]
pub struct ApprovalNotificationTargetResponse {
    pub kind: String,
    pub address: String,
}

/// Who may resolve a route's approvals, mirroring the committed
/// `ApprovalApprovers`. The API settles the precedence (`users` wins over
/// `group`); the CLI never reorders or merges them, it forwards what was asked
/// for and lets the one authoritative validator answer. `emails` is read only
/// for a card shown in an email thread (ADR-0177 amendment), never for a Slack card.
#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq)]
pub struct ApprovalApprovers {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub group: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub users: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub emails: Option<Vec<String>>,
}

// --- The input side of the same contract (#1072) -------------------------------
//
// The structs above decode API RESPONSES and must stay tolerant: a field a newer
// server adds should not break an older CLI. The graph below decodes an
// OPERATOR-AUTHORED `--routes-from` file and must do the opposite.
//
// The asymmetry is the whole fix, so the pair lives here next to its lenient
// twin rather than off in the command module. A typo'd key in a route file is
// not a harmless unknown: dropping `approver` (for `approvers`) leaves a route
// whose authority falls back to resolution-card membership, so the operator who
// meant to narrow authority to one group has widened it instead.
//
// The API already guards this with `extra="forbid"` on `ApprovalRouteBinding`,
// on the stated premise that it is the binding's only writer. #1057 made the
// CLI a second writer and re-serialized a parsed struct, so the operator's own
// bytes never reached that guard. This restores it on the writer that bypassed
// it, and follows the convention `cli/src/spec.rs` already states for
// operator-authored files: an authoring typo fails loud rather than silently
// dropping the intended field.

/// The only route shape accepted by `ApiClient::set_approval_routes`.
#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct ApprovalRouteBindingWrite {
    pub resolution: ApprovalResolutionWrite,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub notification: Option<NotificationTargetWrite>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub approvers: Option<ApprovalApprovers>,
    #[serde(
        default,
        deserialize_with = "deserialize_route_deadline",
        skip_serializing_if = "Option::is_none"
    )]
    pub expires_in_seconds: Option<Option<u64>>,
    #[serde(
        default,
        deserialize_with = "deserialize_reminder_interval",
        skip_serializing_if = "Option::is_none"
    )]
    pub remind_every_s: Option<Option<u64>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub proof_required_tools: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub approver_ticket: Option<ApproverTicketWrite>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_ticket_signer: Option<SourceTicketSignerWrite>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub separation: Option<ApprovalSeparationWrite>,
}

/// An approver-ticket registration as an operator writes it (ADR 0271).
/// Strict: an unknown key is refused locally, never dropped.
#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct ApproverTicketWrite {
    pub connector: String,
    pub tool: String,
    pub key_id: String,
    pub public_key: String,
    pub ceiling: ApproverCeilingWrite,
}

/// A source-ticket signer registration as an operator writes it (ADR 0297).
/// Strict: an unknown key is refused locally, never dropped.
#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct SourceTicketSignerWrite {
    pub connector: String,
    pub tool: String,
    pub key_id: String,
    pub public_key: String,
}

/// The ceiling of a registration. `approver_role` is server-owned: it may be
/// echoed back from a readback, and is otherwise omitted.
#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct ApproverCeilingWrite {
    pub approver_role_version: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub users: Option<Vec<ApproverUserWrite>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub approver_role: Option<serde_json::Value>,
}

/// One identity-provider user named in a ceiling.
#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct ApproverUserWrite {
    pub issuer: String,
    pub subject: String,
}

/// The separation policy of a route (ADR 0271). `exempt_group` is accepted by
/// the API only with `exclude_requester: true`; the API is that gate.
#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct ApprovalSeparationWrite {
    pub exclude_requester: bool,
    #[serde(
        default,
        deserialize_with = "deserialize_exempt_group",
        skip_serializing_if = "Option::is_none"
    )]
    pub exempt_group: Option<ExemptGroupWrite>,
}

/// Decode `exempt_group`, naming the field in a shape error: serde's own
/// message for a wrong type names only the struct.
fn deserialize_exempt_group<'de, D>(deserializer: D) -> Result<Option<ExemptGroupWrite>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    Option::<ExemptGroupWrite>::deserialize(deserializer)
        .map_err(|e| serde::de::Error::custom(format!("exempt_group: {e}")))
}

/// The identity-provider group exempt from the requester exclusion.
#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct ExemptGroupWrite {
    pub issuer: String,
    pub id: String,
}

/// Where a route's card goes, as an operator writes it: a fixed Slack channel,
/// or `{"mode": "requesting_surface"}` for the conversation that asked
/// (ADR-0177). Both variants refuse unknown keys, so a mix of the two forms
/// matches neither and is refused rather than read as one of them.
#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq)]
#[serde(untagged)]
pub enum ApprovalResolutionWrite {
    Fixed(ApprovalResolutionTargetWrite),
    RequestingSurface(RequestingSurfaceTargetWrite),
    ApproverDm(ApproverDmTargetWrite),
}

impl ApprovalResolutionWrite {
    /// A fixed Slack channel target, the form `--route-resolution` writes.
    pub fn slack(channel: &str) -> Self {
        Self::Fixed(ApprovalResolutionTargetWrite {
            kind: "slack".to_string(),
            address: channel.to_string(),
        })
    }
}

impl From<ApprovalResolutionResponse> for ApprovalResolutionWrite {
    fn from(response: ApprovalResolutionResponse) -> Self {
        match response {
            ApprovalResolutionResponse::Fixed(target) => {
                Self::Fixed(ApprovalResolutionTargetWrite {
                    kind: target.kind,
                    address: target.address,
                })
            }
            ApprovalResolutionResponse::RequestingSurface(target) => {
                Self::RequestingSurface(RequestingSurfaceTargetWrite { mode: target.mode })
            }
            ApprovalResolutionResponse::ApproverDm(target) => {
                Self::ApproverDm(ApproverDmTargetWrite {
                    mode: target.mode,
                    identity: target.identity,
                })
            }
        }
    }
}

/// Slack-only fixed resolution target. `kind` is kept explicit as the future
/// extension point, while command validation currently refuses anything
/// except `slack`.
#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct ApprovalResolutionTargetWrite {
    pub kind: String,
    pub address: String,
}

/// `{"mode": "requesting_surface"}`: show the card in the conversation that
/// asked. Command validation refuses any other mode value.
#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct RequestingSurfaceTargetWrite {
    pub mode: String,
}

/// `{"mode": "approver_dm", "identity": "<slug>"}`: DM the one approver the
/// route's approver_ticket selector picks, through the named Slack identity
/// (ADR 0272). Command validation refuses any other mode value.
#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct ApproverDmTargetWrite {
    pub mode: String,
    pub identity: String,
}

/// Optional notification target with write-only transport routing.
#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct NotificationTargetWrite {
    pub kind: String,
    pub address: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub endpoint: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub adapter: Option<String>,
}

/// One route binding as written in a `--routes-from` file. Strict by design and
/// intentionally separate from both the tolerant response and the PATCH DTO.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RouteBindingInput {
    pub resolution: ApprovalResolutionWrite,
    #[serde(default)]
    pub notification: Option<NotificationTargetWrite>,
    #[serde(default)]
    pub approvers: Option<ApproversInput>,
    #[serde(default, deserialize_with = "deserialize_route_deadline")]
    pub expires_in_seconds: Option<Option<u64>>,
    #[serde(default)]
    pub proof_required_tools: Option<Vec<String>>,
    #[serde(default)]
    pub approver_ticket: Option<ApproverTicketWrite>,
    #[serde(default)]
    pub source_ticket_signer: Option<SourceTicketSignerWrite>,
    #[serde(default)]
    pub separation: Option<ApprovalSeparationWrite>,
    #[serde(
        default,
        deserialize_with = "deserialize_reminder_interval",
        skip_serializing_if = "Option::is_none"
    )]
    pub remind_every_s: Option<Option<u64>>,
}

/// An `approvers` block as written in a `--routes-from` file. Strict by design.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ApproversInput {
    #[serde(default)]
    pub group: Option<String>,
    #[serde(default)]
    pub users: Option<Vec<String>>,
    #[serde(default)]
    pub emails: Option<Vec<String>>,
}

impl From<ApproversInput> for ApprovalApprovers {
    fn from(input: ApproversInput) -> Self {
        ApprovalApprovers {
            group: input.group,
            users: input.users,
            emails: input.emails,
        }
    }
}

impl From<RouteBindingInput> for ApprovalRouteBindingWrite {
    fn from(input: RouteBindingInput) -> Self {
        ApprovalRouteBindingWrite {
            resolution: input.resolution,
            notification: input.notification,
            approvers: input.approvers.map(Into::into),
            expires_in_seconds: input.expires_in_seconds,
            proof_required_tools: input.proof_required_tools,
            approver_ticket: input.approver_ticket,
            source_ticket_signer: input.source_ticket_signer,
            separation: input.separation,
            remind_every_s: input.remind_every_s,
        }
    }
}

/// One approval record, hand-mirroring the committed `ApprovalOut` (#506). Only
/// the fields the CLI renders are modeled; serde ignores the rest of the payload.
#[derive(Debug, Clone, Deserialize)]
pub struct ApprovalRecord {
    pub id: String,
    pub author: String,
    #[serde(default)]
    pub route: Option<String>,
    #[serde(default)]
    pub gate_kind: Option<String>,
    #[serde(default)]
    pub granted_tool: Option<String>,
    pub status: String,
    pub conversation_id: String,
    pub summary: String,
    #[serde(default)]
    pub display_summary: Option<String>,
    #[serde(default)]
    pub expires_at: Option<String>,
    #[serde(default)]
    pub resolved_by: Option<String>,
    /// The channel the approval card was posted to (#1078). Load-bearing, not
    /// a delivery detail: with no `approvers` block on the route this channel's
    /// MEMBERS are the approver set. The terminal principal carries no channel,
    /// so the CLI reports this value as the authenticated card location instead
    /// of asserting it during resolution. `#[serde(default)]` keeps a record
    /// that predates route bindings parsing to None, which means the requesting
    /// channel applies.
    #[serde(default)]
    pub card_channel: Option<String>,
    /// ADR 0297: the signed source revision an approver must verify and pass as
    /// `--source-revision` to approve. None when the preparation is unflagged.
    #[serde(default)]
    pub source_revision: Option<String>,
}

/// The RECORDED outcome of one administrative recovery: the body of `POST
/// /approvals/{id}/recover` (`ApprovalRecoveryOut`, #2753).
///
/// Deliberately NOT [`ApprovalRecord`]. The recovery route answers with the
/// administrative outcome read back off the row -- `approval_id` (not `id`),
/// the recovery key, the operator's reason and the actor -- and carries none of
/// the conversation fields an ordinary approval record requires. Decoding the
/// wrong model here failed AFTER the mutation had already committed, telling
/// the operator a landed recovery had failed.
#[derive(Debug, Clone, Deserialize)]
pub struct ApprovalRecoveryOutcome {
    pub approval_id: String,
    pub status: String,
    pub recovery_key: Option<String>,
    pub reason: Option<String>,
    pub actor: Option<String>,
    pub recovered_at: Option<String>,
}

/// What a deploy did with the agent's Slack channel, for the summary printout.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ChannelOutcome {
    /// A new agent was created bound to this channel.
    Created(String),
    /// An existing agent gained a binding it did not hold. Never a move: a
    /// deploy only ever ADDS (ADR-0118), so the agent's other channels stay
    /// routed.
    Added { address: String },
    /// An existing agent's binding set was left as-is, and carries every
    /// address in it. `passed` records whether a `--slack-channel` was supplied
    /// (and merely matched) so the caller can hint how to bind another when
    /// none was given.
    Unchanged { channels: Vec<String>, passed: bool },
}

#[derive(Debug, Clone, Deserialize)]
pub struct Version {
    pub id: String,
    pub version_label: String,
    // Extra VersionOut fields for the `versions` listing verb; `#[serde(default)]`
    // keeps the deploy path (which only reads id/version_label) tolerant of a
    // leaner response.
    #[serde(default)]
    pub commit_sha: Option<String>,
    /// The bundle's content hash (`VersionOut.bundle_sha256`): the field that
    /// proves parity — "the artifact running here is the one I tested" (#548).
    /// `#[serde(default)]` keeps the deploy path (which reads only id/label)
    /// tolerant of a leaner response.
    #[serde(default)]
    pub bundle_sha256: Option<String>,
    #[serde(default)]
    pub created_by: Option<String>,
    #[serde(default)]
    pub created_at: Option<String>,
    /// `VersionOut.agent_id` (#691). `VersionOut` marks it required, but the
    /// deploy path tolerates lean responses, so `#[serde(default)]` is kept
    /// consistent with the other extra fields above.
    #[serde(default)]
    pub agent_id: Option<String>,
    /// `VersionOut.bundle_ref` (#691). Same lean-response tolerance as above.
    #[serde(default)]
    pub bundle_ref: Option<String>,
}

/// One cron hook on an in-force deployment (`ScheduleHookOut`, #2933).
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct ScheduleHook {
    pub name: String,
    pub trigger: String,
    pub schedule: String,
    pub zone: String,
    pub last_fire_at: Option<String>,
    pub last_outcome: Option<String>,
    #[serde(default)]
    pub last_reason: Option<String>,
    pub last_manual_fire_at: Option<String>,
    pub last_manual_outcome: Option<String>,
    pub last_manual_reason: Option<String>,
    pub paused: bool,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct ScheduleControl {
    pub agent: String,
    pub name: String,
    pub paused: bool,
}

/// Scheduled hooks for one agent (`AgentSchedulesOut`).
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct AgentSchedules {
    pub agent: String,
    pub agent_id: String,
    pub bundle_error: Option<String>,
    pub hooks: Vec<ScheduleHook>,
}

/// One forge credential's authentication probe (`ForgeCredentialHealth`, #4630).
/// No field carries credential bytes.
#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq)]
pub struct ForgeCredentialHealth {
    /// `code_host` or `tracker`.
    pub section: String,
    pub name: String,
    pub kind: String,
    pub credential_type: String,
    /// `accepted`, `rejected` or `unknown`.
    pub authentication: String,
    pub reason: Option<String>,
    pub observed_at: String,
}

/// `GET /forges/credentials/health` (`ForgeCredentialHealthReport`, #4630).
#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq)]
pub struct ForgeCredentialHealthReport {
    pub observed_at: String,
    pub entries: Vec<ForgeCredentialHealth>,
}

/// `GET /schedules` (`ScheduleListOut`).
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct ScheduleList {
    pub schedules: Vec<AgentSchedules>,
}

/// One durable hook run record (`HookFireOut`, #2932).
#[derive(Debug, Clone, Deserialize, Serialize, PartialEq)]
pub struct HookFireRecord {
    pub id: String,
    pub agent_id: String,
    pub agent: String,
    pub name: String,
    pub trigger: String,
    pub slot_utc: String,
    pub source: String,
    pub outcome: Option<String>,
    #[serde(default)]
    pub reason: Option<String>,
    pub started_at: String,
    pub ended_at: Option<String>,
}

/// `GET /agents/{agent_id}/hooks/{hook}/wake-secret` (`HookWakeSecretOut`).
///
/// No `Debug`: the secret is printed only by the read command's success path.
#[derive(Clone, Deserialize, Serialize, PartialEq, Eq)]
pub struct HookWakeSecret {
    pub agent_id: String,
    pub hook: String,
    pub generation: u64,
    pub secret: String,
}

/// `POST /agents/{agent_id}/hooks/{hook}/wake-secret/rotate` (`HookWakeRotationOut`).
///
/// Unknown response fields, including a secret, are ignored and never displayed.
#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq)]
pub struct HookWakeRotation {
    pub agent_id: String,
    pub hook: String,
    pub generation: u64,
}

/// Provenance nested on ``MemoryEntryOut`` (`MemoryProvenanceOut`).
#[derive(Debug, Clone, Deserialize, Default)]
pub struct MemoryProvenance {
    #[serde(default)]
    pub learned_from_session_id: Option<String>,
    #[serde(default)]
    pub source_trace_ids: Vec<String>,
    #[serde(default)]
    pub recorded_at: String,
    #[serde(default)]
    pub source: Option<String>,
}

/// One learned memory entry (`MemoryEntryOut`) for the `memory` listing verb.
#[derive(Debug, Clone, Deserialize)]
pub struct MemoryEntry {
    pub index: u64,
    pub content: String,
    pub version: u64,
    #[serde(default)]
    pub provenance: MemoryProvenance,
}

/// Who accepted, rejected or removed a learned rule (`MemoryRuleDecider`, #5797).
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
pub struct MemoryRuleDecider {
    pub principal_id: uuid::Uuid,
    #[serde(deserialize_with = "present_or_null")]
    pub display_name: Option<String>,
}

/// Where a learned rule applies (`MemoryRuleOut.scope_kind`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum MemoryRuleScopeKind {
    Agent,
    Binding,
    Repository,
}

/// A listed learned rule's state (`MemoryRuleOut.state`); the list never
/// returns candidate, superseded or discarded rules.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum MemoryRuleState {
    Proposed,
    Accepted,
    Rejected,
    Removed,
}

/// One learned rule (`MemoryRuleOut`). Clocks stay the strings the API sent.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
pub struct MemoryRule {
    pub id: uuid::Uuid,
    pub number: i64,
    pub label: String,
    pub scope_kind: MemoryRuleScopeKind,
    pub scope_key: String,
    pub scope_label: String,
    pub state: MemoryRuleState,
    pub text: String,
    pub reason: String,
    #[serde(deserialize_with = "present_or_null")]
    pub source_url: Option<String>,
    pub proposed_by: String,
    pub proposed_at: String,
    #[serde(deserialize_with = "present_or_null")]
    pub accepted_by: Option<MemoryRuleDecider>,
    #[serde(deserialize_with = "present_or_null")]
    pub accepted_at: Option<String>,
    #[serde(deserialize_with = "present_or_null")]
    pub rejected_by: Option<MemoryRuleDecider>,
    #[serde(deserialize_with = "present_or_null")]
    pub rejected_at: Option<String>,
    #[serde(deserialize_with = "present_or_null")]
    pub removed_by: Option<MemoryRuleDecider>,
    #[serde(deserialize_with = "present_or_null")]
    pub removed_at: Option<String>,
    pub version: i64,
}

/// One scope the rule list covers (`MemoryRuleScopeOut`).
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
pub struct MemoryRuleScope {
    pub scope_kind: MemoryRuleScopeKind,
    pub scope_key: String,
    pub scope_label: String,
    pub in_force_count: i64,
    /// Whether the requesting person could decide a rule of this scope now:
    /// `None` when the API could not tell.
    pub can_decide: Option<bool>,
}

/// `GET /agents/{id}/memory/rules` (`MemoryRulesOut`).
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
pub struct MemoryRules {
    pub rules: Vec<MemoryRule>,
    pub scopes: Vec<MemoryRuleScope>,
    pub in_force_limit: i64,
}

/// When a decision takes effect (`MemoryRuleDecisionOut.applies_from`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
pub enum MemoryRuleAppliesFrom {
    #[serde(rename = "next_ticket")]
    NextTicket,
    #[serde(rename = "next_session")]
    NextSession,
}

/// An accept, reject or remove answer (`MemoryRuleDecisionOut`).
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
pub struct MemoryRuleChange {
    pub rule: MemoryRule,
    pub applies_from: MemoryRuleAppliesFrom,
}

/// Validate a learned rule list against its API shape; a body that does not
/// match names the first field that differs.
pub fn parse_memory_rules(body: serde_json::Value) -> Result<MemoryRules> {
    parse_memory_rules_body(body, "GET /agents/{id}/memory/rules", "a learned rule list")
}

/// Validate an accept, reject or remove answer against its API shape.
pub fn parse_memory_rule_change(body: serde_json::Value) -> Result<MemoryRuleChange> {
    parse_memory_rules_body(
        body,
        "POST /agents/{id}/memory/rules/{rule_id}/<action>",
        "a learned rule change",
    )
}

/// A field the API always sends, `null` when it has no value: `null` decodes
/// to `None`, and a missing key is refused (serde would otherwise read it as
/// `None`, since a custom deserializer turns off the implicit default).
fn present_or_null<'de, D, T>(deserializer: D) -> std::result::Result<Option<T>, D::Error>
where
    D: serde::Deserializer<'de>,
    T: Deserialize<'de>,
{
    Option::<T>::deserialize(deserializer)
}

fn parse_memory_rules_body<T: serde::de::DeserializeOwned>(
    body: serde_json::Value,
    operation: &str,
    resource: &str,
) -> Result<T> {
    serde_path_to_error::deserialize(body).map_err(|err| {
        let path = err.path().to_string();
        let inner = err.into_inner();
        anyhow::Error::from(
            crate::exit::CliError::failure(format!(
                "{operation} answered with a body that is not {resource} \
                 (at `{path}`: {inner}); the platform release may not match this CLI"
            ))
            .with_fix("use a CLI matching the release"),
        )
    })
}

/// A row from the existing state routes (`StateEntryOut`). The memory command
/// validates the open value only after selecting a canonical fact key.
#[derive(Debug, Clone, Deserialize)]
pub struct StateEntry {
    pub namespace: String,
    pub key: String,
    pub value: serde_json::Value,
    pub version: u64,
    pub updated_at: String,
}

/// An agent's effective memory guidance (`MemoryGuidanceOut`, #1461): the
/// text the runner shows beside its memory tools, and whether it is the
/// platform `default` or `operator`-set.
#[derive(Debug, Clone, Deserialize)]
pub struct MemoryGuidance {
    pub text: String,
    pub source: String,
}

/// One row returned by `GET /langfuse/traces`.
///
/// That API route deliberately exposes Langfuse's open-ended trace object
/// (`list[dict[str, object]]`) rather than a named OpenAPI DTO. Keep the row as
/// a typed map wrapper so the CLI can bound the collection without projecting
/// away trace/session/outcome fields a newer platform adds.
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct TraceListRow {
    pub id: String,
    pub name: Option<String>,
    pub timestamp: String,
    #[serde(flatten)]
    pub extra: serde_json::Map<String, serde_json::Value>,
}

/// One node in the existing API's reconstructed observation tree.
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct ObservationNode {
    pub id: String,
    #[serde(rename = "type")]
    pub kind: String,
    #[serde(default)]
    pub name: Option<String>,
    #[serde(rename = "startTime", default)]
    pub start_time: Option<String>,
    #[serde(default)]
    pub model: Option<String>,
    /// Langfuse renames a tool observation to the tool itself, so the API hoists
    /// `gen_ai.tool.name` here; dropping it would strip the only tool identity.
    // Skipped when absent so the CLI reproduces the API payload exactly rather
    // than inventing a null key: a released CLI talks to whatever API version is
    // deployed, and an older one omits this field entirely.
    #[serde(rename = "toolName", default, skip_serializing_if = "Option::is_none")]
    pub tool_name: Option<String>,
    #[serde(rename = "usageDetails", default)]
    pub usage_details: Option<serde_json::Map<String, serde_json::Value>>,
    #[serde(default)]
    pub children: Vec<ObservationNode>,
}

/// The complete existing `TraceTree` response from `GET
/// /langfuse/traces/{trace_id}`.
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct TraceTree {
    pub trace: serde_json::Map<String, serde_json::Value>,
    pub tree: Vec<ObservationNode>,
    #[serde(default)]
    pub sandbox_id: Option<String>,
    #[serde(default)]
    pub approval_decision: Option<String>,
}

fn default_true() -> bool {
    true
}

/// Scalar totals returned by the existing observability summary route.
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct MetricsSummary {
    pub start: String,
    pub end: String,
    pub runs: u64,
    pub latency_p95_ms: f64,
    pub tokens: u64,
    pub cost_usd: f64,
    #[serde(default = "default_true")]
    pub cost_known: bool,
    pub error_rate: f64,
}

/// One point in an existing observability metric series.
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct MetricPoint {
    pub ts: String,
    pub value: f64,
}

/// The existing observability metric-series DTO.
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct MetricSeries {
    pub metric: String,
    pub granularity: String,
    pub start: String,
    pub end: String,
    pub points: Vec<MetricPoint>,
}

/// Maximum number of metric points a CLI result may carry. This defensive
/// response check keeps a skewed backend from violating the public result bound.
pub const MAX_OBSERVABILITY_METRIC_POINTS: usize = 1000;

/// Match one agent by exact name or id. Free-standing so the deploy flow's
/// [`ApiClient::find_agent`] and the observability lookup can never
/// grow different identity rules; the no-match case is the typed
/// [`AgentLookupNotFound`] marker.
fn match_agent(
    agents: Vec<Agent>,
    identifier: &str,
) -> std::result::Result<Agent, AgentLookupNotFound> {
    agents
        .into_iter()
        .find(|a| a.name == identifier || a.id == identifier)
        .ok_or_else(|| AgentLookupNotFound(identifier.to_string()))
}

/// The Langfuse timeDimension bucket each shipped granularity maps to, and the
/// number of buckets a window touches. Buckets are wall-clock aligned: hour and
/// day boundaries are epoch-aligned in UTC, so the touched count is the
/// difference of the epoch bucket floors over the half-open `[start, end)`
/// window, which charges the window for BOTH partial end buckets (#1948
/// review). Langfuse's week boundary anchoring is not the epoch, so week adds
/// one safety bucket against the alignment skew. An unknown granularity has no
/// client-side estimate; the server answers it with a 422, which the CLI
/// preserves.
fn series_bucket_estimate(
    granularity: &str,
    start: time::OffsetDateTime,
    end: time::OffsetDateTime,
) -> Option<i64> {
    let bucket_seconds: i64 = match granularity {
        "hour" => 3600,
        "day" => 86_400,
        "week" => 604_800,
        _ => return None,
    };
    // Bucket floors are computed at nanosecond precision: whole_seconds()
    // truncates toward zero, which on a negative (pre-epoch) fractional
    // duration rounds UP and under-counts the window's first partial bucket
    // (#1948 review, round 5). div_euclid on the nanosecond remainder is a
    // true floor for every sign.
    let epoch = time::OffsetDateTime::UNIX_EPOCH;
    let bucket_nanos = bucket_seconds as i128 * 1_000_000_000;
    let bucket_floor =
        |dt: time::OffsetDateTime| ((dt - epoch).whole_nanoseconds()).div_euclid(bucket_nanos);
    // The half-open window's last instant is end minus an arbitrarily small
    // epsilon, so an exactly bucket-aligned end contributes its previous
    // bucket, while an end even a fraction of a second past a boundary (RFC
    // 3339 accepts fractional seconds) still touches the bucket that boundary
    // opens (#1948 review, round 3).
    let end_nanos = (end - epoch).whole_nanoseconds();
    let end_aligned = end_nanos.rem_euclid(bucket_nanos) == 0;
    let end_floor = if end_aligned {
        end_nanos.div_euclid(bucket_nanos) - 1
    } else {
        end_nanos.div_euclid(bucket_nanos)
    };
    let touched = (end_floor - bucket_floor(start) + 1) as i64;
    Some(if granularity == "week" {
        touched + 1
    } else {
        touched
    })
}

/// #1948: enforce the CLI's series point cap on the requested span before the
/// upstream query is dispatched, so an over-cap window never reaches Langfuse
/// and ClickHouse. Absent `--start` is bounded server-side by the metrics
/// default window (168 hours, `apps/api` config), under the cap at every
/// shipped granularity, so no estimate is attempted there; the post-dispatch
/// bound still catches an operator-raised default. Absent `--end` defaults to
/// now on the server (`apps/api/src/curie_api/metrics.py::resolve_window`), so
/// `now` is the effective bound here too. Values the CLI cannot parse stay the
/// server's 422 business rather than a stricter client-side format contract.
/// Parse a `--start`/`--end` value with the same leniency the platform API's
/// `datetime.fromisoformat` accepts for its documented common forms (#1948
/// scope review): strict RFC 3339, a date-only value (midnight UTC), a space
/// separator between date and time, a time without seconds, and a naive
/// timestamp (assumed UTC for the estimate). A value none of these cover is
/// `None`: the guard skips it and the API's own 422 or the post-dispatch bound
/// answers, because the CLI must not become stricter than the API on formats
/// neither documents.
fn parse_api_timestamp(raw: &str) -> Option<time::OffsetDateTime> {
    use time::format_description::well_known::Rfc3339;
    use time::OffsetDateTime;

    let trimmed = raw.trim();
    if let Ok(parsed) = OffsetDateTime::parse(trimmed, &Rfc3339) {
        return Some(parsed);
    }
    let mut normalized = String::from(trimmed);
    let bytes = normalized.as_bytes();
    if bytes.len() == 10 && bytes[4] == b'-' && bytes[7] == b'-' {
        // Date-only: the API resolves it to midnight.
        normalized.push_str("T00:00:00Z");
    } else {
        normalized = normalized.replacen(' ', "T", 1);
        let bytes = normalized.as_bytes();
        if bytes.len() >= 16 && bytes[10] == b'T' {
            // Where does the time end? The time-of-day segment runs from
            // index 11 to the first offset marker (Z, +, -) if any.
            let offset_start = bytes[11..]
                .iter()
                .position(|byte| *byte == b'Z' || *byte == b'+' || *byte == b'-')
                .map(|index| 11 + index)
                .unwrap_or(bytes.len());
            let time_len = offset_start - 11;
            if time_len == 5 {
                // A time truncated at the minute (HH:MM), with or without an
                // offset: fromisoformat accepts it, RFC 3339 does not, so the
                // seconds segment is inserted before any offset marker.
                normalized.insert_str(offset_start, ":00");
            }
        }
        // Python 3.11+ datetime.fromisoformat accepts a compact ±HHMM offset
        // (no colon). RFC 3339 does not, so an over-cap span in that form
        // would skip the pre-dispatch cap and still execute upstream (#1948
        // code review). Insert the colon so the estimate sees the same window.
        let bytes = normalized.as_bytes();
        if let Some(sign_at) = bytes[11.min(bytes.len())..]
            .iter()
            .position(|byte| *byte == b'+' || *byte == b'-')
            .map(|index| 11 + index)
        {
            let offset = &normalized[sign_at + 1..];
            if offset.len() == 4 && offset.as_bytes().iter().all(|byte| byte.is_ascii_digit()) {
                normalized.insert(sign_at + 3, ':');
            }
        }
        let bytes = normalized.as_bytes();
        // Nothing after byte 10 can carry an offset when the value is this
        // short, and slicing past the end would panic on an arbitrary
        // --start/--end value; the parse below answers instead (scope review
        // round 3).
        let has_offset = normalized.ends_with('Z')
            || (bytes.len() > 11
                && bytes[11..]
                    .iter()
                    .any(|byte| *byte == b'+' || *byte == b'-'));
        if !has_offset {
            // A naive timestamp has no offset in fromisoformat; the estimate
            // assumes UTC and the post-dispatch bound stays the backstop.
            normalized.push('Z');
        }
    }
    OffsetDateTime::parse(&normalized, &Rfc3339).ok()
}

fn prevalidate_series_span(
    granularity: &str,
    start: Option<&str>,
    end: Option<&str>,
) -> Result<()> {
    let Some(start) = start else {
        return Ok(());
    };
    let start_dt = match parse_api_timestamp(start) {
        Some(parsed) => parsed,
        None => return Ok(()),
    };
    let end_dt = match end {
        Some(end) => match parse_api_timestamp(end) {
            Some(parsed) => parsed,
            None => return Ok(()),
        },
        None => time::OffsetDateTime::now_utc(),
    };
    if end_dt <= start_dt {
        // An inverted or empty window is the server's business.
        return Ok(());
    }
    let Some(buckets) = series_bucket_estimate(granularity, start_dt, end_dt) else {
        return Ok(());
    };
    if buckets > MAX_OBSERVABILITY_METRIC_POINTS as i64 {
        return Err(anyhow::Error::from(
            crate::exit::CliError::failure(format!(
                "--start/--end span {start} to {} is about {buckets} {granularity} buckets, above the CLI maximum of {MAX_OBSERVABILITY_METRIC_POINTS}",
                end.unwrap_or("now")
            ))
            .with_fix("narrow --start/--end or choose a coarser --granularity"),
        ));
    }
    Ok(())
}

#[derive(Debug)]
struct ObservabilityApiUnavailable(String);

impl std::fmt::Display for ObservabilityApiUnavailable {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(&self.0)
    }
}

impl std::error::Error for ObservabilityApiUnavailable {}

pub fn is_observability_api_unavailable(error: &anyhow::Error) -> bool {
    error.chain().any(|cause| {
        cause
            .downcast_ref::<ObservabilityApiUnavailable>()
            .is_some()
    })
}

/// The agent lookup found no record matching the identifier. A typed marker
/// rather than a bare message so the observability query path can tell a
/// genuine no-match (operator input, a usage refusal) from a transport or
/// availability failure, which must keep its transient or failure class
/// (#1948 review). The display text is unchanged from the message the deploy
/// flow's callers already render.
#[derive(Debug)]
struct AgentLookupNotFound(String);

impl std::fmt::Display for AgentLookupNotFound {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            formatter,
            "no agent found matching {:?} (by name or id); deploy it first with `curie cluster deploy`",
            self.0
        )
    }
}

impl std::error::Error for AgentLookupNotFound {}

pub fn is_agent_lookup_not_found(error: &anyhow::Error) -> bool {
    error
        .chain()
        .any(|cause| cause.downcast_ref::<AgentLookupNotFound>().is_some())
}

/// `GET /work-items` answer (`WorkItemOutcomeList`, #2577).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkItemList {
    pub items: Vec<WorkItemOutcome>,
    pub limit: u64,
    pub truncated: bool,
}

// @spec ACTION-EXECUTOR-23
/// One ledger action as `GET /actions` and `GET /actions/{id}` serialize it
/// (`ActionOut`), hand-mirrored the way [`WorkItemOutcome`] is. The sealed
/// `prior_state` and `post_state` envelopes are deliberately NOT mirrored:
/// serde drops them on decode, so no operator surface can print snapshot
/// material. `undoable` is the API's derived answer, never recomputed here.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ActionRecord {
    pub id: String,
    pub agent_id: Option<String>,
    pub conversation_id: String,
    pub call_id: String,
    pub tool: String,
    pub arguments: Option<serde_json::Value>,
    pub result: Option<serde_json::Value>,
    pub target: Option<serde_json::Value>,
    pub detail: Option<String>,
    pub gate_approval_id: Option<String>,
    pub status: String,
    pub created_at: String,
    pub completed_at: Option<String>,
    pub undone_at: Option<String>,
    pub undone_by: Option<String>,
    pub undoable: bool,
}

// @spec ACTION-EXECUTOR-23 @spec ACTION-EXECUTOR-3
/// The undo ruling's `202` answer (`ActionUndoOut`): the execution it created
/// and that execution's state. Only these two fields are mirrored, so any
/// other field a response carries (a `target`, a `prior_state`) is dropped on
/// decode and never reaches the terminal.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ActionUndoReceipt {
    pub execution_id: String,
    pub state: String,
}

// @spec ACTION-EXECUTOR-23 @spec ACTION-EXECUTOR-18
/// One execution as `GET /action-executions/{id}` serializes it
/// (`ExecutionOut`): what ran and how it ended, never a version, an argument
/// or a state.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ActionExecution {
    pub id: String,
    pub kind: String,
    pub state: String,
    pub agent_id: String,
    pub connector: String,
    pub tool: Option<String>,
    pub subject_action_id: Option<String>,
    pub requested_by: Option<String>,
    pub attempt: i64,
    pub refusal_code: Option<String>,
    pub failure_code: Option<String>,
    pub dispatched_at: Option<String>,
    pub finished_at: Option<String>,
    pub created_at: String,
}

// @spec AUTOMATED-REMEDIATION-11
/// One circuit breaker as the close route answers it (`RemediationBreakerOut`):
/// the action and target it holds open, and, once closed, when, by whom (the
/// operator principal's subject, never its token) and why.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RemediationBreaker {
    pub id: String,
    pub agent_id: String,
    pub connector: String,
    pub tool: String,
    pub target: String,
    pub opened_at: String,
    pub closed_at: Option<String>,
    pub closed_by: Option<String>,
    pub close_reason: Option<String>,
}

// @spec AUTOMATED-REMEDIATION-3
/// The header binding (`PUT`) and arming a remediation policy carry the
/// remediation authority in (ADR 0231). Disarm, delete and breaker close never
/// send it.
pub const REMEDIATION_AUTHORITY_HEADER: &str = "X-Curie-Remediation-Authority";

// @spec AUTOMATED-REMEDIATION-3
/// Where the operator finds the remediation authority (ADR 0231): the value the
/// API holds as `CURIE_REMEDIATION_AUTHORITY_KEY`.
pub const REMEDIATION_AUTHORITY_FIX: &str =
    "export the API's remediation authority as CURIE_REMEDIATION_AUTHORITY_KEY: in a cluster \
     it is the remediationAuthorityKey entry of the release's <release>-secrets Secret \
     (chart value api.remediationAuthorityKey); for the local stack it is \
     CURIE_REMEDIATION_AUTHORITY_KEY in its .env (default curie-dev-remediation-authority)";

// @spec AUTOMATED-REMEDIATION-3 @spec AUTOMATED-REMEDIATION-20 @spec AUTOMATED-REMEDIATION-22
/// What a `404` from a remediation route tells the operator to check.
const POLICY_NOT_FOUND_FIX: &str =
    "check the agent and hook names; the hook must be a protected hook";
const NOMINATION_FIX: &str = "check the nomination id with `remediation list`";
const QUALIFICATION_FIX: &str =
    "check the agent, qualification id and run id; the agent must exist";

// @spec AUTOMATED-REMEDIATION-20
/// One nomination as the operator receipt (`RemediationNominationOut`): the
/// fields `GET /remediation-nominations` and `.../{id}` answer with, never the
/// arguments or the model's reason.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RemediationNomination {
    pub id: String,
    pub agent_id: String,
    pub hook: String,
    pub kind: Option<String>,
    pub action: Option<String>,
    pub target: Option<String>,
    pub state: String,
    pub stage: String,
    pub authority: String,
    pub code: Option<String>,
    pub verification_outcome: Option<String>,
    pub approval_id: Option<String>,
    pub execution_id: Option<String>,
    pub created_at: String,
    pub decided_at: Option<String>,
}

// @spec AUTOMATED-REMEDIATION-22
/// One qualification record (`RemediationQualificationOut`). The operator
/// principal that recorded it is its subject, never a token.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RemediationQualificationOut {
    pub id: String,
    pub agent_id: String,
    pub hook: Option<String>,
    pub action: Option<String>,
    pub generation: Option<String>,
    pub connector: String,
    pub tool: String,
    pub connector_digest: String,
    pub verifier_sha256: String,
    pub reversibility: String,
    pub recorded_by: String,
    pub worst_case: String,
    pub evidence: serde_json::Value,
    pub created_at: String,
}

// @spec AUTOMATED-REMEDIATION-22
/// One qualification verifier run (`RemediationVerifierRunOut`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RemediationVerifierRunOut {
    pub id: String,
    pub qualification_id: String,
    pub hook: String,
    pub action: String,
    pub target: serde_json::Value,
    pub generation: String,
    pub started_by: String,
    pub started_at: String,
    pub outcome: Option<String>,
    pub decided_at: Option<String>,
}

// @spec AUTOMATED-REMEDIATION-2 @spec AUTOMATED-REMEDIATION-3
/// One committed remediation policy generation as the policy routes serialize
/// it (`RemediationPolicyOut`). The generation is a canonical decimal string;
/// `bound_by` is the operator principal's subject, never its token.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RemediationPolicyGeneration {
    pub agent_id: String,
    pub hook: String,
    pub generation: String,
    pub armed: bool,
    pub active: bool,
    pub bound_by: String,
    pub policy: serde_json::Value,
    pub updated_at: String,
}

/// One factory work item outcome (`WorkItemOutcomeOut`, #2577). `state` and
/// `actionable_cause` are API-derived strings the CLI renders verbatim.
/// Unknown API fields are dropped on decode, so the `--json` envelope cannot
/// grow a field the committed schema does not name.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkItemOutcome {
    pub id: String,
    pub agent_id: String,
    pub origin: Option<String>,
    pub origin_workflow_id: Option<i64>,
    #[serde(default)]
    pub tenant_id: Option<String>,
    #[serde(default)]
    pub model_auth_mode: Option<String>,
    #[serde(default)]
    pub owner_principal_id: Option<String>,
    #[serde(default)]
    pub enrollment_generation: Option<i64>,
    pub tracker: WorkItemTracker,
    pub repository: WorkItemRepository,
    pub cancelled_at: Option<String>,
    pub created_at: String,
    pub updated_at: String,
    pub state: String,
    pub actionable_cause: String,
    pub objective: Option<String>,
    pub objective_truncated: bool,
    pub requester: Option<String>,
    pub pr: Option<WorkItemPr>,
    pub publication: Option<WorkItemPublication>,
    pub correctness: WorkItemCorrectness,
    pub ci: Option<WorkItemCi>,
    pub ci_observation: Option<WorkItemCiObservation>,
    #[serde(default)]
    pub maintenance_history: Vec<WorkItemMaintenanceEvent>,
    pub requests: Vec<WorkItemRequest>,
    pub memory_rules: WorkItemMemoryRules,
}

/// `MemoryRulesMetadata`: the learned rules pinned at the work item's
/// admission (#5798). Numbers and digest only; the API never sends the text.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkItemMemoryRules {
    pub state: String,
    #[serde(default)]
    pub count: u64,
    #[serde(default)]
    pub rule_numbers: Vec<u64>,
    pub sha256: Option<String>,
    pub format_version: Option<u64>,
}

/// `WorkItemRetryOut`: the answer to `POST /work-items/{id}/retry` (#5431),
/// for a real admission, an idempotent replay and a dry run alike. Carried
/// through verbatim so `--json` is exactly the API's contract.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkItemRetry {
    pub work_item_id: String,
    pub request_id: String,
    pub dry_run: bool,
    pub replayed: bool,
    pub disposition: String,
    pub predecessor_request_id: String,
    pub predecessor_cause: String,
    pub successor_request_id: Option<String>,
    pub successor_dispatch_not_before: String,
    pub successor_blocked_on: Option<String>,
    pub work_item_version: i64,
    pub retries_used: i64,
    pub retry_limit: i64,
    pub actor_kind: String,
    pub recorded_at: Option<String>,
}

/// `WorkItemTrackerOut`: the tracker issue that keys the work item (ADR 0197).
/// `scope_id` and `issue_id` are the tracker's immutable ids as text;
/// `display_key` (a Jira or Linear key) is display only; `url` is the
/// tracker's own link.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkItemTracker {
    pub kind: String,
    pub host: String,
    pub scope_id: String,
    pub issue_id: String,
    pub display_key: Option<String>,
    pub url: String,
}

/// `WorkItemRepositoryOut`: the repository frozen on the work item at
/// admission. `path` is display; `project_id` is the identity.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkItemRepository {
    pub code_host_kind: String,
    pub host: String,
    pub project_id: String,
    pub path: String,
}

/// `WorkItemPrOut`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkItemPr {
    pub number: u64,
    pub url: String,
    pub status: String,
}

/// `WorkItemPublicationOut`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkItemPublication {
    pub status: String,
    pub revision_number: Option<u64>,
    pub approval_status: Option<String>,
}

/// `WorkItemCorrectnessOut`: the platform never asserts correctness.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkItemCorrectness {
    /// Optional on the wire with the schema's constant default `false`.
    #[serde(default)]
    pub asserted: bool,
    /// Optional on the wire with the schema's constant default `"bundle"`.
    #[serde(default = "default_correctness_owner")]
    pub owner: String,
}

/// `WorkItemCorrectnessOut.owner`'s schema default and only value.
fn default_correctness_owner() -> String {
    "bundle".to_string()
}

/// `WorkItemCiOut`: live CI for the published head (detail only).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkItemCi {
    pub state: String,
    pub reason: Option<String>,
    pub head_sha: Option<String>,
    pub observed_at: Option<String>,
}

/// `WorkItemCiObservationOut`: persisted CI observation for a work item.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkItemCiObservation {
    pub status: String,
    pub head_sha: String,
    pub reason: Option<String>,
    pub created_at: String,
    pub expires_at: String,
    pub observed_at: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkItemMaintenanceEvent {
    pub id: u64,
    pub recorded_at: String,
    pub lineage_id: String,
    pub source_request_id: String,
    pub repair_request_id: Option<String>,
    pub reason: String,
    pub outcome: String,
    pub head_sha: String,
    pub base_ref: Option<String>,
    pub base_sha: Option<String>,
}

/// `WorkItemRequestOut`: one execution request of a work item.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkItemRequest {
    #[serde(default)]
    pub tenant_id: Option<String>,
    #[serde(default)]
    pub model_auth_mode: Option<String>,
    #[serde(default)]
    pub owner_principal_id: Option<String>,
    #[serde(default)]
    pub enrollment_generation: Option<i64>,
    pub sequence: u64,
    pub status: String,
    pub created_at: String,
    pub wait_deadline: Option<String>,
    pub started_at: Option<String>,
    pub execution_deadline: Option<String>,
    pub terminal_at: Option<String>,
    pub terminal_cause: Option<String>,
    pub termination_observation: Option<String>,
    pub capacity_deferrals: u64,
    pub last_deferral_reason: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct Bundle {
    pub bundle_ref: String,
    pub bundle_sha256: String,
    pub size_bytes: u64,
}

#[derive(Debug, Clone, Deserialize)]
pub struct Deployment {
    pub id: String,
    pub environment: String,
    pub status: String,
    // Extra DeploymentOut fields used to resolve the in-force version for the
    // `approvals` gate read (#546); `#[serde(default)]` keeps the deploy path
    // (which reads only id/environment/status) tolerant of a leaner response.
    #[serde(default)]
    pub version_id: Option<String>,
    #[serde(default)]
    pub deployed_at: Option<String>,
    /// Deployment-level runtime workspace capability; absent defaults to disabled.
    #[serde(default)]
    pub workspace_enabled: bool,
}

/// Tri-state deployment intent. Preserve omits the request key, Disable sends
/// `false`, and Enable sends `true`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WorkspaceIntent {
    Preserve,
    Enable,
    Disable,
}

impl WorkspaceIntent {
    pub fn from_flags(workspace: bool, no_workspace: bool) -> Self {
        match (workspace, no_workspace) {
            (true, false) => Self::Enable,
            (false, true) => Self::Disable,
            _ => Self::Preserve,
        }
    }
}

/// One readable text file from a version's stored bundle (`BundleFile` in
/// openapi.json), from `GET /agents/{id}/versions/{version_id}/files`.
#[derive(Debug, Clone, Deserialize)]
pub struct BundleFile {
    pub path: String,
    pub content: String,
}

/// The agent kill-switch state (`KillState` in openapi.json): the response of
/// `POST /agents/{id}/kill` and `POST /agents/{id}/resume`.
#[derive(Debug, Clone, Deserialize)]
pub struct KillState {
    pub killed: bool,
}

/// Whether a thread has a pending forced-sandbox-release request
/// (`ThreadResetState` in openapi.json): the response of
/// `POST /agents/{id}/threads/{thread_key}/reset` (#737).
#[derive(Debug, Clone, Deserialize)]
pub struct ThreadResetState {
    pub requested: bool,
    /// What the worker found when it drained the reset (#3699): `Some(false)`
    /// when the key matched no route, so nothing was released; `Some(true)` when
    /// a route existed and was released; `None` while the reset is pending, when
    /// the outcome expired, or against an API that predates the field.
    #[serde(default)]
    pub route_existed: Option<bool>,
}

/// The enqueued eval job's identity (`EvalTriggerResult` in openapi.json): the
/// response of `POST /evals/trigger`. `sha` keys the run's matrix column and
/// `model` echoes the requested model (#526) so a sweep can pair each job to the
/// row it will produce.
#[derive(Debug, Clone, Deserialize)]
pub struct EvalTriggerResult {
    pub stream_id: String,
    pub sha: String,
    pub suite: String,
    #[serde(default)]
    pub model: Option<String>,
}

/// One per-`(version, model)` slice of the eval matrix rollup
/// (`EvalModelVersionSummary` in openapi.json): the graded aggregates scoped to a
/// single version column rather than blended across the shown window. `model` is
/// `None` for the matrix's unlabelled column (a run with no resolved model).
///
/// The sweep reads this rather than the window-blended `model_summaries` because
/// `completed` there sums over EVERY in-window sha for a model, so a model that
/// completed on an older in-window sha keeps `completed > 0` even when its turns
/// never complete on the triggered sha -- masking the "never completed" outcome
/// the sweep must fail on (issue #814). Scoping the row to the triggered sha (the
/// one the sweep just enqueued) is what makes `never_completed` honest.
///
/// `completed` is a subset of `total`: the graded rows whose turn actually
/// reached a verdict, as opposed to a graded fail that never completed at all
/// (a classified failure, the wrong terminal status, or a transport/runner
/// exception). `total > 0 && completed == 0` on the triggered sha is a model that
/// never produced one completed turn for this run -- distinct from a real 0%,
/// which the sweep reports and fails on (#622, #526 AC4, ADR-0068). `plumbing`
/// counts the rows that ran but were never graded (ADR-0055, #612/#606 -- the
/// fake-model tier is plumbing-only): excluded from `passed`/`total` rather than
/// fabricated into a pass or fail, so a plumbing-only model's row still lands with
/// `total == 0` (#700). `#[serde(default)]` keeps the counts tolerant of an API
/// that predates them.
#[derive(Debug, Clone, Deserialize)]
pub struct EvalModelVersionSummary {
    pub version: String,
    #[serde(default)]
    pub model: Option<String>,
    pub passed: u64,
    pub total: u64,
    #[serde(default)]
    pub completed: u64,
    #[serde(default)]
    pub plumbing: u64,
}

/// One case and version verdict in the platform eval matrix.
#[derive(Debug, Clone, Deserialize)]
pub struct EvalCell {
    pub version: String,
    pub status: String,
    #[serde(default)]
    pub model: Option<String>,
    #[serde(default)]
    pub detail: Option<String>,
    #[serde(default)]
    pub stream_id: Option<String>,
    #[serde(default)]
    pub scorer: Option<String>,
    #[serde(default)]
    pub case_count: Option<u64>,
}

/// One case row across the versions returned by the eval matrix.
#[derive(Debug, Clone, Deserialize)]
pub struct EvalMatrixRow {
    pub case_id: String,
    pub cells: Vec<EvalCell>,
}

/// The eval matrix grid (`EvalMatrix` in openapi.json): `GET /evals/matrix`. The
/// sweep reads `model_version_summaries` (the per-`(version, model)` dimension)
/// plus `versions` (the shown version columns, newest first): a `--model` sweep
/// uses `versions` to scope readiness to the run it just triggered, so a prior
/// run's rows cannot satisfy the exit condition on the first poll (issue #608),
/// and reads the per-version rollup scoped to the triggered sha so a prior sha's
/// completions cannot mask the triggered sha's zero-completed outcome (#814). The
/// window-blended `model_summaries` and the `cases`/`models` labels are carried
/// by the endpoint but unused here. The sidecar selected eval path reads `rows`
/// so it can report the worker scorer's exact verdict and detail.
#[derive(Debug, Clone, Deserialize)]
pub struct EvalMatrix {
    pub suite: String,
    /// The shown version columns (commit shas), most recent first. A triggered
    /// run's sha appears here only once at least one of its traces has landed.
    #[serde(default)]
    pub versions: Vec<String>,
    #[serde(default)]
    pub model_version_summaries: Vec<EvalModelVersionSummary>,
    #[serde(default)]
    pub rows: Vec<EvalMatrixRow>,
}

/// The per-agent budget (`BudgetConfig` in openapi.json): the request and
/// response body of `GET /agents/{id}/budget` and `PUT /agents/{id}/budget`.
/// A null field means "platform default", and a PUT replaces both limits.
///
/// `max_usd_per_run` is the new name of `max_usd_per_day`. It is read, never
/// sent: an API from before it ignores the name and would clear both limits, and
/// during a rolling upgrade the GET and the PUT can reach different versions.
/// Every API takes the old name.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct BudgetConfig {
    pub max_output_tokens_per_run: Option<u64>,
    #[serde(default, skip_serializing)]
    pub max_usd_per_run: Option<f64>,
    pub max_usd_per_day: Option<f64>,
}

impl BudgetConfig {
    /// The USD limit, under the new name or the old one.
    pub fn usd_per_run(&self) -> Option<f64> {
        self.max_usd_per_run.or(self.max_usd_per_day)
    }
}

/// The platform's default budget, from the open `GET /config`. A field is `None`
/// when the API does not know which default its worker uses.
#[derive(Debug, Clone, Default, Deserialize)]
pub struct DefaultBudget {
    #[serde(default)]
    pub default_max_usd_per_run: Option<f64>,
    #[serde(default)]
    pub default_max_output_tokens_per_run: Option<u64>,
}

/// The limits one `PATCH /agents/{id}/budget` changes. An unset field is left
/// out of the body, and the API leaves that limit alone.
#[derive(Debug, Clone, Default, Serialize)]
pub struct BudgetChange {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_output_tokens_per_run: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_usd_per_day: Option<f64>,
}

/// Artifacts prepared before deployment activation.
pub struct PreparedDeployOutcome {
    pub(crate) agent: Agent,
    pub(crate) version: Version,
    pub(crate) bundle: Bundle,
    pub(crate) channel: ChannelOutcome,
    pub(crate) repo_note: Option<String>,
    pub(crate) commit_sha: Option<String>,
    pub(crate) workspace_enabled: Option<bool>,
}

/// The artifacts a deploy produces, for the summary printout.
pub struct DeployOutcome {
    pub agent: Agent,
    pub version: Version,
    pub bundle: Bundle,
    pub deployment: Deployment,
    pub channel: ChannelOutcome,
    /// The warning about what `--repo` did, if any: either the binding was
    /// declined because the agent is already bound to a different repository,
    /// or a bind was requested and the platform's response did not carry it
    /// back. `None` on a successful bind or when `--repo` was not passed.
    /// Surfaced so the operator never believes a binding that is not there
    /// (#1064, #1212).
    pub repo_note: Option<String>,
}

/// Whether this endpoint would send the `X-API-Key` over cleartext HTTP to a
/// non-loopback host (a forgotten `https://` that leaks the key on the wire).
/// Local dev over `http://localhost` is expected and returns false.
///
/// Pure and public so `cluster deploy` can REFUSE (not merely warn) egressing an
/// auto-discovered strong release key to a cleartext non-loopback endpoint
/// (#705): the same classifier that drives [`warn_if_insecure`] gates the refusal,
/// so warn and refuse can never disagree.
pub fn is_insecure_endpoint(base_url: &str) -> bool {
    let Ok(endpoint) = reqwest::Url::parse(base_url.trim()) else {
        return true;
    };
    match endpoint.scheme() {
        "https" => !endpoint.has_host(),
        "http" => !has_local_host(&endpoint),
        _ => true,
    }
}

fn has_local_host(endpoint: &reqwest::Url) -> bool {
    let Some(host) = endpoint.host_str() else {
        return false;
    };
    let host = host
        .strip_prefix('[')
        .and_then(|host| host.strip_suffix(']'))
        .unwrap_or(host);
    match host.parse::<std::net::IpAddr>() {
        Ok(address) => address.is_loopback() || address.is_unspecified(),
        Err(_) => host.eq_ignore_ascii_case("localhost") || host.ends_with(".localhost"),
    }
}

/// The key a client for `base_url` actually sends (#3557).
///
/// `curie local up` stores a per-install API key, and a verb whose `--api-key`
/// fell back to the dev sentinel should send that key instead. This is the one
/// seam where the destination is known, so the substitution happens here and
/// only for a loopback destination: the stored key belongs to a stack on this
/// machine and must never reach a remote host, even when `CURIE_API_URL` points
/// somewhere else. An explicit key is always sent as given. `stored` runs only
/// for a loopback destination with the sentinel key; `None` keeps the sentinel.
fn api_key_for_destination(
    base_url: &str,
    api_key: &str,
    stored: impl FnOnce() -> Option<String>,
) -> String {
    if api_key == crate::message::DEFAULT_API_KEY && is_loopback_destination(base_url) {
        if let Some(key) = stored().filter(|key| !key.is_empty()) {
            return key;
        }
    }
    api_key.to_string()
}

/// Whether `base_url` names this machine's loopback: `localhost`, any address
/// in 127.0.0.0/8, or `::1`. Deliberately narrower than [`has_local_host`]: no
/// unspecified address and no `*.localhost` names, since this gates sending a
/// private key.
pub(crate) fn is_loopback_destination(base_url: &str) -> bool {
    let Ok(endpoint) = reqwest::Url::parse(base_url.trim()) else {
        return false;
    };
    endpoint
        .host_str()
        .is_some_and(crate::oci_registry::is_loopback_host)
}

/// The stored per-install key for the local project this process targets, or
/// `None` on any failure (no project, no store, unreadable store).
fn stored_local_api_key() -> Option<String> {
    let resources = crate::local::current_resources().ok()?;
    crate::local_stack_keys::stored_api_key(&resources.project)
}

/// Resolve a local API credential through the existing stored project key rule.
pub fn resolve_local_api_key(base_url: &str, api_key: &str) -> String {
    api_key_for_destination(base_url, api_key, stored_local_api_key)
}

/// Build the one kind of HTTP client this CLI makes requests with.
///
/// The loopback `no_proxy` rule is a SECURITY property, not a convenience: a
/// system HTTP proxy must never see traffic on a tunnel that exists precisely to
/// keep that traffic on the loopback. Both the authenticated [`ApiClient`] and
/// the unauthenticated `/health` probe need it, so it has exactly one
/// implementation here rather than two copies that have to be kept in step.
///
/// Redirects are NOT followed, and that is a SECURITY property too. reqwest
/// strips `Authorization`, cookies, and `Proxy-Authorization` when a redirect
/// crosses to another host (`reqwest/src/redirect.rs`), but it does NOT strip
/// custom headers -- and this CLI authenticates with the custom `X-API-Key`
/// header. Under reqwest's default policy (follow up to 10 hops) an endpoint
/// that answers `307`/`308 Location: http://attacker.example/...` would be
/// handed the release's auto-discovered strong key, with method and body
/// preserved. It would also defeat #705's cleartext refusal, which classifies
/// only the INITIAL `--api-url`: an `https://` URL that redirects to `http://`
/// would sail past it. And it would weaken the `/health` verification below,
/// which exists to certify THIS listener -- a redirect would let a wrong
/// listener point the probe at something that does answer `{"status": "ok"}`.
///
/// Nothing should depend on a silent redirect here: the platform API is a
/// direct JSON API reached over a loopback tunnel or an operator-supplied URL.
/// Do not "helpfully" restore following; a 3xx is surfaced to the operator as
/// its own diagnosis instead (see `verify_is_curie_api` and `ApiClient::expect_ok`).
///
/// `connect_timeout` is optional because a caller that bounds the WHOLE request
/// (`RequestBuilder::timeout`) has already bounded the connect inside it; a
/// second, equal bound would only be a second number to keep in step.
///
/// Returns reqwest's own error so each caller keeps its own `.context`.
pub(crate) fn http_client(
    base_url: &str,
    connect_timeout: Option<std::time::Duration>,
) -> std::result::Result<reqwest::Client, reqwest::Error> {
    let mut builder = reqwest::Client::builder().redirect(reqwest::redirect::Policy::none());
    if let Some(connect_timeout) = connect_timeout {
        builder = builder.connect_timeout(connect_timeout);
    }
    if reqwest::Url::parse(base_url.trim()).is_ok_and(|endpoint| {
        matches!(endpoint.scheme(), "http" | "https") && has_local_host(&endpoint)
    }) {
        builder = builder.no_proxy();
    }
    builder.build()
}

/// Render a 3xx response's `Location` for an operator-facing message.
///
/// A redirect is never followed by this CLI (see [`http_client`]), so where it
/// pointed is the whole diagnosis: it names what the endpoint wanted to hand the
/// request -- and, under a following client, the `X-API-Key` header -- to.
/// A 3xx with no `Location` is legal, hence the fallback rather than an unwrap.
fn redirect_target(headers: &reqwest::header::HeaderMap) -> String {
    headers
        .get(reqwest::header::LOCATION)
        .and_then(|value| value.to_str().ok())
        .filter(|value| !value.trim().is_empty())
        .map(|value| format!("`{}`", value.trim()))
        .unwrap_or_else(|| "an unstated location (no `Location` header)".to_string())
}

/// The operator-facing diagnosis for a 3xx on a KEY-CARRYING request, or `None`
/// when the status is not a redirect.
///
/// Every authenticated path shares it, because redirects are never followed (see
/// [`http_client`]) and so a 3xx reaches all of them as an ordinary response
/// rather than as a transport error.
fn redirect_refusal(
    status: reqwest::StatusCode,
    headers: &reqwest::header::HeaderMap,
) -> Option<String> {
    status.is_redirection().then(|| {
        format!(
            "the endpoint answered {status} redirecting to {}. This CLI never follows \
             redirects, because a redirect would carry the API key's `X-API-Key` header to \
             the host it names, including a downgrade from https to cleartext http (#705). \
             Point --api-url at the platform API's own address.",
            redirect_target(headers)
        )
    })
}

/// How long the `/health` probe waits. Deliberately short: `start_port_forward`
/// has already waited for kubectl's readiness line and TCP-proved the local
/// port, so by the time this runs a slow answer is a real signal about what is
/// listening, not a cold start.
const HEALTH_PROBE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(3);

/// Prove that whatever answers on `base_url` really is the Curie platform API,
/// by reading its `GET /health` (`apps/api/src/curie_api/main.py`: HTTP 200 with
/// a JSON body whose `status` is `"ok"`; the route is unauthenticated, per
/// `apps/api/tests/test_channels.py`).
///
/// **Unauthenticated by construction, and that is the whole point (#705).** The
/// caller (`cluster deploy`) is already holding the release's auto-discovered
/// strong key when it calls this, and the endpoint is not yet known to be Curie.
/// Sending the key to an unproven listener is exactly the egress the cleartext
/// refusal exists to prevent. So this is a FREE function, not an [`ApiClient`]
/// method: no key needs to exist for it to run, and a 401/403 is a refusal, never
/// a prompt to retry with the key. A committed test asserts the request carries no
/// `x-api-key`.
///
/// Why it is needed at all: a squatted local port and a port-forward pointed at
/// the wrong workload are both TCP-alive and readable, so the bind and readiness
/// checks in `start_port_forward` cannot see either. This is the only check that
/// can, and it is the compensating control for release-name resolution falling
/// back to the chart rule.
///
/// The error's `Display` is the class-specific OBSERVATION ("what answered, and
/// how it differed"), with no recovery text: only the caller knows which Service
/// it forwarded and on which local port, so the caller composes the recovery
/// around this sentence.
pub async fn verify_is_curie_api(base_url: &str) -> Result<()> {
    let url = format!("{}/health", base_url.trim().trim_end_matches('/'));
    // No connect timeout: the per-request `.timeout` below bounds the whole
    // request, the connect included, at the same `HEALTH_PROBE_TIMEOUT`.
    let http = http_client(base_url, None).context("building the health-probe HTTP client")?;

    // No `X-API-Key` header. See the #705 note above.
    let response = match http.get(&url).timeout(HEALTH_PROBE_TIMEOUT).send().await {
        Ok(response) => response,
        Err(err) if err.is_timeout() => bail!(
            "GET {url} did not answer within {}s, and the local port had already been \
             TCP-proved, so something is holding it without serving the API",
            HEALTH_PROBE_TIMEOUT.as_secs()
        ),
        Err(err) if err.is_connect() => bail!(
            "GET {url} could not connect, even though the port-forward reported the port \
             ready, so the tunnel died between readiness and this check"
        ),
        Err(err) => bail!("GET {url} failed before any response arrived: {err}"),
    };

    let status = response.status();
    // Redirects are not followed (see `http_client`), so a 3xx reaches here as an
    // ordinary response. It is one of the answers this probe exists to catch: the
    // thing on the port is not the Curie API, it is something pointing elsewhere,
    // and following it would have certified the redirect target instead of the
    // tunnel endpoint.
    if status.is_redirection() {
        bail!(
            "GET {url} answered {status} redirecting to {}, and redirects are never followed, \
             so the port is held by something that forwards elsewhere rather than by the \
             Curie API, whose /health answers 200 in place",
            redirect_target(response.headers())
        );
    }
    if matches!(
        status,
        reqwest::StatusCode::UNAUTHORIZED | reqwest::StatusCode::FORBIDDEN
    ) {
        bail!(
            "GET {url} answered {status}, but the Curie API serves /health unauthenticated, \
             so an auth challenge means a different service holds the port (the release key \
             was not sent, and is not retried)"
        );
    }
    if status == reqwest::StatusCode::NOT_FOUND {
        bail!(
            "GET {url} answered 404, so something is listening there but it does not route \
             the Curie API's /health"
        );
    }
    if status != reqwest::StatusCode::OK {
        bail!("GET {url} answered {status}, not the 200 the Curie API's /health returns");
    }

    let content_type = response
        .headers()
        .get(reqwest::header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .unwrap_or_default()
        .to_string();
    let is_json = content_type
        .split(';')
        .next()
        .unwrap_or_default()
        .trim()
        .eq_ignore_ascii_case("application/json");
    let body = response.text().await.unwrap_or_default();

    // Deliberately NOT parsed as JSON first: a dev server answering 200 with
    // HTML is the squatted-port case the issue reported, and surfacing a serde
    // decode error for it would read as a Curie bug rather than as the
    // wrong-listener fact it is.
    if !is_json {
        bail!(
            "GET {url} answered 200 with {} content rather than JSON, so a different service \
             is holding the port",
            if content_type.trim().is_empty() {
                "untyped".to_string()
            } else {
                content_type
            }
        );
    }
    let Ok(payload) = serde_json::from_str::<serde_json::Value>(&body) else {
        bail!(
            "GET {url} answered 200 and claimed JSON, but the body does not parse as JSON, \
             so it is not the Curie API's /health"
        );
    };
    match payload.get("status").and_then(|status| status.as_str()) {
        Some("ok") => Ok(()),
        Some(other) => bail!(
            "GET {url} answered 200 with JSON status {other:?} rather than \"ok\", so either \
             this is not the Curie API or the release is unhealthy"
        ),
        None => bail!(
            "GET {url} answered 200 with JSON carrying no `status` field, while the Curie \
             API's /health answers {{\"status\": \"ok\"}}"
        ),
    }
}

/// Warn (to stderr) when the endpoint would leak the API key over cleartext
/// HTTP. See [`is_insecure_endpoint`].
fn warn_if_insecure(base_url: &str) {
    if is_insecure_endpoint(base_url) {
        eprintln!(
            "warning: API endpoint '{base_url}' uses cleartext HTTP; the API key \
             will be sent unencrypted. Use an https:// URL for non-local endpoints."
        );
    }
}

fn valid_github_owner(owner: &str) -> bool {
    (1..=39).contains(&owner.len())
        && owner
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-')
        && !owner.starts_with('-')
        && !owner.ends_with('-')
        && !owner.contains("--")
}

fn validate_repo_full_name(repo_full_name: &str) -> Result<()> {
    let Some((owner, repository)) = repo_full_name.split_once('/') else {
        bail!(
            "invalid repo_full_name: expected one owner/name pair; the owner must use 1 to 39 \
             ASCII letters or digits with single nonterminal hyphens, and the name must use 1 \
             to 100 ASCII letters, digits, dots, underscores, or hyphens other than `.` or `..`"
        );
    };

    let repository_valid = (1..=100).contains(&repository.len())
        && repository != "."
        && repository != ".."
        && repository
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-'));

    if !valid_github_owner(owner) || !repository_valid {
        bail!(
            "invalid repo_full_name: expected one owner/name pair; the owner must use 1 to 39 \
             ASCII letters or digits with single nonterminal hyphens, and the name must use 1 \
             to 100 ASCII letters, digits, dots, underscores, or hyphens other than `.` or `..`"
        );
    }

    Ok(())
}

/// Accept exact `owner/repository` or owner-wide `owner/*` chart allowlist entries.
pub(crate) fn validate_allowlist_entry(entry: &str) -> Result<()> {
    if let Some((owner, rest)) = entry.split_once('/') {
        if rest == "*" && valid_github_owner(owner) {
            return Ok(());
        }
    }
    validate_repo_full_name(entry).map_err(|_| {
        anyhow::anyhow!(
            "invalid --workspace-repo {entry}: expected `owner/repo` or `owner/*` in the \
             api.githubRepoAllowlist shape"
        )
    })
}

/// The `POST /agents` body. Pure so the shape is testable without a live API.
///
/// `repo_full_name` is sent only when asked, because a value the caller did not
/// pass is not a binding the caller intended. Since ADR-0091 and migration 0018
/// the column is no longer unique, so an unsolicited value would silently bind
/// the new agent to that repository rather than 409, which is worse.
fn agent_create_body(
    name: &str,
    channel: ChannelBindingWrite,
    repo_full_name: Option<&str>,
) -> AgentCreate {
    AgentCreate {
        channel,
        name: name.to_string(),
        repo_full_name: repo_full_name.map(str::to_string),
    }
}

/// `adapter` as a request names it, with the default Slack identity dropped,
/// the same reading [`ChannelBinding::named_adapter`] gives a stored binding.
/// @spec ADR-0168 d8
fn named_identity<'a>(kind: &str, adapter: Option<&'a str>) -> Option<&'a str> {
    adapter.filter(|adapter| !(kind == "slack" && *adapter == DEFAULT_SLACK_IDENTITY))
}

// @spec ACTION-EXECUTOR-23
/// The undo ruling's `503` reason when the executor is switched off
/// (`_EXECUTOR_DISABLED_REASON` in `apps/api/src/curie_api/routers/actions.py`).
const ACTION_EXECUTOR_DISABLED_REASON: &str =
    "the action executor is not enabled on this installation";

/// The reason a FastAPI error body states: its `detail` string, or the joined
/// `msg`s of a validation error's `detail` list. `None` for any other body.
fn api_detail_reason(body: &str) -> Option<String> {
    serde_json::from_str::<serde_json::Value>(body)
        .ok()
        .and_then(|value| match &value["detail"] {
            serde_json::Value::String(text) => Some(text.clone()),
            serde_json::Value::Array(items) => Some(
                items
                    .iter()
                    .filter_map(|item| item["msg"].as_str())
                    .collect::<Vec<_>>()
                    .join("; "),
            ),
            _ => None,
        })
}

/// A binding write the platform refused over the identity it names.
///
/// @spec ADR-0168 d8. The refusal's own text is the answer (an undeclared
/// identity, for instance), so it is carried verbatim rather than restated.
fn identity_refusal(kind: &str, address: &str, identity: &str, body: &str) -> anyhow::Error {
    let detail = api_detail_reason(body).unwrap_or_else(|| body.trim().to_string());
    crate::exit::CliError::usage(format!(
        "the platform refused the {kind} binding on {address} under identity `{identity}`: {detail}"
    ))
    .with_fix(
        "deploy under the installation's default identity (drop --identity, or `identity:` from \
         the deploy.yaml target), or declare the identity in the chart if the platform says it \
         is not declared",
    )
    .into()
}

/// The `PATCH /agents/{id}` body for the fields deploy reconciles. Pure so the
/// shape is testable without a live API.
///
/// Each key appears only when its argument is `Some`: omission is the wire
/// spelling for "leave this field unchanged". Neither key is ever emitted as an
/// explicit JSON `null`, because the router guards both behind `is not None`
/// and Pydantic decodes a `null` and an absent key to the same `None`, so a
/// `null` would read as "omitted" while looking on the wire like an intent to
/// clear (#1071, the same trap documented on [`ApiClient::set_approval_routes`]).
fn agent_update_body(repo_full_name: Option<&str>) -> AgentUpdate {
    AgentUpdate {
        repo_full_name: repo_full_name.map(str::to_string),
        ..AgentUpdate::default()
    }
}

/// The `POST /agents/{id}/channels` body: the binding PAIR, plus the identity
/// it speaks through. Pure so the shape is testable without a live API. The
/// kind is never inferred -- a channel-neutral binding carries it explicitly.
///
/// `adapter` alone names a Slack identity (ADR-0168 decision 3); a non-Slack
/// route sends `endpoint` and `adapter` together. `ChannelChange::resolve`
/// refuses a Slack `endpoint`, and a non-Slack `adapter` with no `endpoint`,
/// before this function ever sees the arguments, and clap's `--endpoint`
/// `requires` `--adapter` covers the other direction.
///
/// `trigger_label` travels only when named (#4361); `ChannelChange::resolve`
/// has already refused it on any kind but a tracker surface.
pub(crate) fn add_channel_body(
    kind: &str,
    address: &str,
    endpoint: Option<&str>,
    adapter: Option<&str>,
    trigger_label: Option<&str>,
) -> ChannelBindingWrite {
    ChannelBindingWrite {
        adapter: adapter.map(str::to_string),
        address: address.to_string(),
        endpoint: endpoint.map(str::to_string),
        kind: kind.to_string(),
        trigger_label: trigger_label.map(str::to_string),
    }
}

/// The `POST /channels/token` body. Pure so the shape is testable without a
/// live API. `adapter` travels only when the caller knows it (ADR-0168
/// decision 3); an absent key resolves the same way the platform did before
/// the identity existed.
fn mint_channel_token_body(
    kind: &str,
    address: &str,
    adapter: Option<&str>,
    ttl_s: i64,
) -> ChannelTokenRequest {
    ChannelTokenRequest {
        adapter: adapter.map(str::to_string),
        address: address.to_string(),
        kind: kind.to_string(),
        ttl_s: Some(ttl_s),
    }
}

/// How many of an agent's bindings are Slack bindings for `channel`.
///
/// The API's check is "exactly one Slack binding with an adapter identity for
/// the channel", so zero and two-or-more both draw the same 409; the count is
/// what tells the operator which repair applies.
fn slack_bindings_for(channels: &[ChannelBinding], channel: &str) -> usize {
    channels
        .iter()
        .filter(|binding| binding.kind == "slack" && binding.address == channel)
        .count()
}

/// The refusal for a 409 `factory_slack_channel_unbound`, or `None` when the
/// body carries any other detail (the caller then reports the raw 409).
///
/// The wire shape is `{"detail": {"code": "factory_slack_channel_unbound"}}`,
/// so the code is read from the parsed detail object, never matched as a loose
/// substring of the body.
///
/// `matching` is how many of the agent's bindings are Slack bindings for
/// `channel`, as the caller saw them when it resolved the agent. Zero says to
/// add one, two or more says to remove the extras, and exactly one (a stale
/// read, or a binding without an identity) says to look at the list.
///
/// Handlers hold only the resolved API url, not the flags that found it, so the
/// fix ends with an instruction to reuse the same target instead of printing
/// flags that might be wrong.
fn factory_slack_unbound_refusal(
    body: &str,
    tier: &str,
    agent: &str,
    agent_id: &str,
    channel: &str,
    matching: usize,
) -> Option<anyhow::Error> {
    let value = serde_json::from_str::<serde_json::Value>(body).ok()?;
    let code = value.get("detail")?.get("code")?.as_str()?;
    if code != "factory_slack_channel_unbound" {
        return None;
    }
    // The printed commands name the agent by id: a valid stored name can begin
    // with `-`, which the verb would read as a flag, while an id never does.
    let quoted = crate::ops::shell_quote(agent_id);
    let surfaces = format!("curie {tier} surfaces {quoted}");
    let target = if tier == "local" {
        "against the same --api-url as this command"
    } else {
        "against the same cluster target (the same --context, --namespace and --release, or --api-url) as this command"
    };
    let (message, action) = match matching {
        0 => (
            format!("agent {agent} has no Slack binding for channel {channel}"),
            format!(
                "bind the channel with `{surfaces} --add slack={channel}`, or, when another agent already holds the default Slack identity on that channel, under a free declared identity with `{surfaces} --add slack={channel} --adapter <identity>`"
            ),
        ),
        1 => (
            format!(
                "the API found agent {agent} without exactly one Slack binding with an identity for channel {channel}"
            ),
            format!("list the agent's bindings with `{surfaces}` and repair the one for {channel}"),
        ),
        n => (
            format!(
                "agent {agent} has {n} Slack bindings for channel {channel} (one per identity); exactly one is required"
            ),
            format!(
                "list them with `{surfaces}` and remove the extra with `{surfaces} --remove slack={channel} --adapter <identity>`"
            ),
        ),
    };
    let fix = format!("{action}, then rerun this command. Run each curie command {target}");
    // The typed error keeps the exit class and the `--json` fix; the operator
    // context is what the human path prints as `Fix:`.
    let typed =
        anyhow::Error::from(crate::exit::CliError::failure(message.clone()).with_fix(fix.clone()));
    Some(crate::exit::operator_context(typed, message, Some(fix)))
}

/// Is this 404 a MISSING ENDPOINT rather than a missing resource?
///
/// FastAPI answers an unrouted path with exactly `{"detail":"Not Found"}`,
/// while a handler that ran and found nothing sets its own detail ("version
/// not found"). That difference is the only signal available for "this CLI is
/// newer than the platform it is talking to" -- and without it the operator
/// sees a bare 404 and has no way to tell a stale release from a typo.
///
/// Both of the failures this guards against happened for real: a CLI with
/// `--target` against an API that predated the resolver, and a CLI that
/// applied connectors against an API that could not render them.
/// The 409 and 404 answers of `POST /work-items/{id}/retry`: a failure (exit
/// 1) naming the API `code` and `message` with one fix sentence per code.
fn work_item_retry_refusal(status: reqwest::StatusCode, body: &str) -> crate::exit::CliError {
    let detail = serde_json::from_str::<serde_json::Value>(body)
        .ok()
        .and_then(|v| v.get("detail").cloned());
    let field = |name: &str| {
        detail
            .as_ref()
            .and_then(|d| d.get(name))
            .and_then(|v| v.as_str())
            .map(str::to_string)
    };
    let code = field("code").unwrap_or_else(|| {
        if status == reqwest::StatusCode::NOT_FOUND {
            "not_found".to_string()
        } else {
            "unknown".to_string()
        }
    });
    let message = field("message");
    let text = match message {
        Some(message) => format!("work item retry refused ({code}): {message}"),
        None => format!("work item retry refused ({code})"),
    };
    let fix = match code.as_str() {
        "stale_version" => {
            "reread with `curie cluster work-items ID` and pass the current version as --expected-version"
        }
        "idempotency_conflict" => {
            "this --request-id was already used with different facts; use a new --request-id"
        }
        "active_execution" => "wait for the active request to finish, then rerun",
        "allowance_exhausted" => {
            "no retry authority remains; readmit through the tracker if policy allows"
        }
        "not_found" => "run `curie cluster work-items` without an id to list the known work items",
        "work_item_cancelled" => "a canceled work item cannot be rerun; readmit it through the tracker",
        "readmit_pending" => "a readmission is already pending; wait for it to be admitted",
        "no_failed_request" => {
            "only a work item whose newest request failed can be rerun; reread it with `curie cluster work-items ID`"
        }
        "teardown_unconfirmed" => "wait for the failed request's teardown to be confirmed, then rerun",
        "not_retryable" => "this failure is not retryable by policy; fix the cause and readmit through the tracker",
        "side_effects_unproven" => {
            "the failed request may have had side effects; inspect it before readmitting through the tracker"
        }
        "admission_refused" => {
            "a lifecycle fence refused the admission now; reread the work item and rerun when it clears"
        }
        _ => "reread the work item with `curie cluster work-items ID` and check the API message",
    };
    crate::exit::CliError::failure(text).with_fix(fix)
}

fn is_unrouted(status: reqwest::StatusCode, body: &str) -> bool {
    status == reqwest::StatusCode::NOT_FOUND
        && serde_json::from_str::<serde_json::Value>(body)
            .ok()
            .and_then(|v| v.get("detail").and_then(|d| d.as_str()).map(str::to_string))
            .is_some_and(|d| d == "Not Found")
}

/// The wake-key `detail` token when it is one of the contract's reasons.
/// Any other body, including a secret field, is dropped.
fn allowlisted_wake_reason(body: &str) -> Option<&'static str> {
    let detail = api_detail_reason(body)?;
    Some(match detail.as_str() {
        "wake_query_forbidden" => "wake_query_forbidden",
        "wake_body_invalid" => "wake_body_invalid",
        "wake_not_declared" => "wake_not_declared",
        "wake_declaration_unavailable" => "wake_declaration_unavailable",
        "wake_source_not_ordinary" => "wake_source_not_ordinary",
        "authority_unavailable" => "authority_unavailable",
        "wake_generation_exhausted" => "wake_generation_exhausted",
        _ => return None,
    })
}

const WAKE_KEY_API_KEY_FIX: &str =
    "verify --api-key or CURIE_API_KEY matches the selected platform API";

/// Map one wake-key refusal onto the CLI exit class. `reason` is an allowlisted
/// token or absent. The message names that token and the fix. It never includes
/// the response body.
fn wake_key_refusal(
    what: &str,
    status: reqwest::StatusCode,
    reason: Option<&str>,
) -> anyhow::Error {
    use crate::exit::CliError;
    use reqwest::StatusCode;

    let error = match (status, reason) {
        (StatusCode::UNAUTHORIZED, _) => {
            CliError::failure(format!("{what} failed with 401: {WAKE_KEY_API_KEY_FIX}"))
                .with_fix(WAKE_KEY_API_KEY_FIX)
        }
        (StatusCode::NOT_FOUND, Some("wake_not_declared")) => CliError::failure(format!(
            "{what} failed: wake_not_declared. The hook needs wake: true in the in-force bundle."
        ))
        .with_fix("set wake: true on the webhook in the in-force bundle and deploy it"),
        (StatusCode::CONFLICT, Some("wake_source_not_ordinary")) => CliError::failure(format!(
            "{what} failed: wake_source_not_ordinary. The cause is a source policy, unresolved \
             source history, a remediation policy, a partition, or a source binding."
        ))
        .with_fix(
            "remove the source policy, unresolved source history, remediation policy, partition, \
             or source binding, then retry",
        ),
        (StatusCode::SERVICE_UNAVAILABLE, Some("authority_unavailable")) => CliError::transient(
            format!("{what} failed: authority_unavailable. The metadata authority is unavailable."),
        )
        .with_fix("retry once the metadata authority is available"),
        (StatusCode::SERVICE_UNAVAILABLE, Some("wake_generation_exhausted")) => {
            CliError::failure(format!(
                "{what} failed: wake_generation_exhausted. The wake key generation cannot \
                 increase further, and the key was not rotated."
            ))
            .with_fix("keep the current key; another rotation cannot mint a generation")
        }
        (StatusCode::SERVICE_UNAVAILABLE, Some("wake_declaration_unavailable")) => {
            CliError::failure(format!(
                "{what} failed: wake_declaration_unavailable. The stored bundle could not be read."
            ))
            .with_fix("redeploy the bundle so the in-force wake declaration can be read")
        }
        (StatusCode::BAD_REQUEST | StatusCode::UNPROCESSABLE_ENTITY, reason) => {
            let detail = reason.unwrap_or("rejected");
            CliError::usage(format!("{what} failed with {status}: {detail}"))
                .with_fix("send the wake-key request with no query string and no body")
        }
        _ => {
            let message = match reason {
                Some(reason) => format!("{what} failed with {status}: {reason}"),
                None => format!("{what} failed with {status}"),
            };
            CliError::failure(message)
        }
    };
    anyhow::Error::from(error)
}

/// Validate one trace id as the single safe path segment accepted by the API.
///
/// Keeping this byte-for-byte shape at the CLI boundary means a malformed id
/// is a usage error before HTTP, while a well-formed id that the API does not
/// know remains a distinct runtime failure.
pub fn parse_trace_id(raw: &str) -> std::result::Result<String, String> {
    if (1..=128).contains(&raw.len())
        && raw
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-'))
    {
        Ok(raw.to_string())
    } else {
        Err("trace id must be 1-128 ASCII letters, digits, underscores, or hyphens".to_string())
    }
}

/// The percent-encoded request path for firing a hook:
/// `/agents/{agent}/hooks/{name}/fire`.
///
/// Segments are pushed through [`reqwest::Url::path_segments_mut`], the same
/// encoding `control_schedule` uses, so an agent name holding `#` or `?`
/// cannot truncate the path or leak into the query string (#3731). A name
/// without reserved characters encodes to itself. `commands::hook_fire_path`
/// renders the same string for `--dry-run`, so the plan shows the path the
/// request really uses.
pub(crate) fn hook_fire_path(agent: &str, name: &str) -> String {
    hook_agent_path(agent, name, &["fire"])
}

/// The percent-encoded request path for reading one hook run:
/// `/agents/{agent}/hooks/{name}/runs/{run_id}`.
pub(crate) fn hook_run_path(agent: &str, name: &str, run_id: &str) -> String {
    hook_agent_path(agent, name, &["runs", run_id])
}

/// The percent-encoded request path for reading a targetless wake key:
/// `/agents/{agent_id}/hooks/{hook}/wake-secret`.
pub(crate) fn hook_wake_secret_path(agent_id: &str, hook: &str) -> String {
    hook_agent_path(agent_id, hook, &["wake-secret"])
}

/// The percent-encoded request path for rotating a targetless wake key:
/// `/agents/{agent_id}/hooks/{hook}/wake-secret/rotate`.
pub(crate) fn hook_wake_secret_rotate_path(agent_id: &str, hook: &str) -> String {
    hook_agent_path(agent_id, hook, &["wake-secret", "rotate"])
}

/// The deploy receipt route for one targetless wake: `/hooks/{agent_id}/{hook}/wake`.
///
/// This is the platform route, not the manifest webhook path and not an absolute URL.
pub(crate) fn hook_wake_route(agent_id: &str, hook: &str) -> String {
    let mut url = reqwest::Url::parse("http://hook.invalid").expect("static URL base parses");
    {
        let mut segments = url
            .path_segments_mut()
            .expect("static URL base accepts path segments");
        segments
            .push("hooks")
            .push(agent_id)
            .push(hook)
            .push("wake");
    }
    url.path().to_string()
}

/// Percent-encode an agent hook path by pushing each segment through a
/// throwaway URL, mirroring how `control_schedule` builds its request URL.
fn hook_agent_path(agent: &str, name: &str, tail: &[&str]) -> String {
    let mut url = reqwest::Url::parse("http://hook.invalid").expect("static URL base parses");
    {
        let mut segments = url
            .path_segments_mut()
            .expect("static URL base accepts path segments");
        segments.push("agents").push(agent).push("hooks").push(name);
        for segment in tail {
            segments.push(segment);
        }
    }
    url.path().to_string()
}

/// The `{address}` segment of a `/state/bindings/{kind}/{address}` route
/// before it is pushed as a path segment: only `%` and `/` escaped, `%` first.
/// The API decodes the request path once before routing and the address
/// segment once more (`_binding_address` in `routers/state.py`), so a GitHub
/// `owner/name` reaches its route as one segment instead of splitting at the
/// slash. An address holding neither character goes out byte for byte as it
/// did before, so an API that decodes the segment only once still reads it.
fn binding_address_segment(address: &str) -> String {
    address.replace('%', "%25").replace('/', "%2F")
}

/// Build the existing agent or binding memory state route. Every identity is
/// pushed as a path segment, including addresses containing literal escapes.
pub(crate) fn memory_state_url(
    base_url: &str,
    agent_id: &str,
    channel: Option<(&str, &str)>,
    key: Option<&str>,
) -> Result<reqwest::Url> {
    let mut url = reqwest::Url::parse(base_url)?;
    {
        let mut path = url
            .path_segments_mut()
            .map_err(|_| anyhow::anyhow!("api URL cannot hold path segments"))?;
        path.pop_if_empty()
            .push("agents")
            .push(agent_id)
            .push("state");
        if let Some((kind, address)) = channel {
            path.push("bindings")
                .push(kind)
                .push(&binding_address_segment(address));
        }
        path.push("memory");
        if let Some(key) = key {
            path.push(key);
        }
    }
    Ok(url)
}

impl ApiClient {
    pub async fn identity_operator_request(
        &self,
        method: reqwest::Method,
        path: &str,
        body: Option<&serde_json::Value>,
    ) -> Result<serde_json::Value> {
        if method == reqwest::Method::GET {
            return self.directory_admin_read(path).await;
        }
        let (path, query) = path.split_once('?').unwrap_or((path, ""));
        let dry_run = match query {
            "" => false,
            "dry_run=true" => true,
            _ => bail!("invalid identity operator query"),
        };
        let body = body.context("identity operator mutation requires a body")?;
        fn decode<T: serde::de::DeserializeOwned>(body: &serde_json::Value) -> Result<T> {
            serde_json::from_value(body.clone())
                .map_err(|_| anyhow::anyhow!("invalid identity operator request"))
        }
        let segments: Vec<&str> = path.trim_matches('/').split('/').collect();
        match segments.as_slice() {
            ["identity", "authorities", tenant_id] if method == reqwest::Method::PUT => {
                self.adopt_http_authority(tenant_id, &decode(body)?, dry_run)
                    .await
            }
            ["identity", "authorities", tenant_id, "replace"]
                if method == reqwest::Method::POST =>
            {
                self.replace_http_authority(tenant_id, &decode(body)?, dry_run)
                    .await
            }
            ["identity", "authorities", tenant_id, "retire"]
                if method == reqwest::Method::POST && !dry_run =>
            {
                self.retire_http_authority(tenant_id, &decode(body)?).await
            }
            ["identity", "roles", tenant_id, agent_id, role]
                if method == reqwest::Method::PUT && !dry_run =>
            {
                self.set_http_role_filter(tenant_id, agent_id, role, &decode(body)?)
                    .await
            }
            ["identity", "roles", tenant_id, agent_id, role]
                if method == reqwest::Method::DELETE && !dry_run =>
            {
                self.remove_http_role_filter(tenant_id, agent_id, role, &decode(body)?)
                    .await
            }
            _ => bail!("invalid identity operator mutation"),
        }
    }

    async fn adopt_http_authority(
        &self,
        tenant_id: &str,
        body: &AuthoritySelectionMutation,
        dry_run: bool,
    ) -> Result<serde_json::Value> {
        let response = self
            .http
            .put(format!(
                "{}/identity/authorities/{tenant_id}",
                self.base_url
            ))
            .header("X-API-Key", &self.api_key)
            .query(
                &dry_run
                    .then_some(("dry_run", true))
                    .into_iter()
                    .collect::<Vec<_>>(),
            )
            .json::<AuthoritySelectionMutation>(body)
            .send()
            .await
            .context("identity operator request")?;
        Self::expect_ok(response, "identity operator request")
            .await?
            .json()
            .await
            .context("decoding identity operator response")
    }

    async fn replace_http_authority(
        &self,
        tenant_id: &str,
        body: &AuthoritySelectionMutation,
        dry_run: bool,
    ) -> Result<serde_json::Value> {
        let response = self
            .http
            .post(format!(
                "{}/identity/authorities/{tenant_id}/replace",
                self.base_url
            ))
            .header("X-API-Key", &self.api_key)
            .query(
                &dry_run
                    .then_some(("dry_run", true))
                    .into_iter()
                    .collect::<Vec<_>>(),
            )
            .json::<AuthoritySelectionMutation>(body)
            .send()
            .await
            .context("identity operator request")?;
        Self::expect_ok(response, "identity operator request")
            .await?
            .json()
            .await
            .context("decoding identity operator response")
    }

    async fn retire_http_authority(
        &self,
        tenant_id: &str,
        body: &AuthorityMutation,
    ) -> Result<serde_json::Value> {
        let response = self
            .http
            .post(format!(
                "{}/identity/authorities/{tenant_id}/retire",
                self.base_url
            ))
            .header("X-API-Key", &self.api_key)
            .json::<AuthorityMutation>(body)
            .send()
            .await
            .context("identity operator request")?;
        Self::expect_ok(response, "identity operator request")
            .await?
            .json()
            .await
            .context("decoding identity operator response")
    }

    async fn set_http_role_filter(
        &self,
        tenant_id: &str,
        agent_id: &str,
        role: &str,
        body: &GroupFilterMutation,
    ) -> Result<serde_json::Value> {
        let response = self
            .http
            .put(format!(
                "{}/identity/roles/{tenant_id}/{agent_id}/{role}",
                self.base_url
            ))
            .header("X-API-Key", &self.api_key)
            .json::<GroupFilterMutation>(body)
            .send()
            .await
            .context("identity operator request")?;
        Self::expect_ok(response, "identity operator request")
            .await?
            .json()
            .await
            .context("decoding identity operator response")
    }

    async fn remove_http_role_filter(
        &self,
        tenant_id: &str,
        agent_id: &str,
        role: &str,
        body: &OperatorMutation,
    ) -> Result<serde_json::Value> {
        let response = self
            .http
            .delete(format!(
                "{}/identity/roles/{tenant_id}/{agent_id}/{role}",
                self.base_url
            ))
            .header("X-API-Key", &self.api_key)
            .json::<OperatorMutation>(body)
            .send()
            .await
            .context("identity operator request")?;
        Self::expect_ok(response, "identity operator request")
            .await?
            .json()
            .await
            .context("decoding identity operator response")
    }

    /// Read a route selected by the directory verb's bounded resource inventory.
    pub async fn directory_admin_read(&self, path: &str) -> Result<serde_json::Value> {
        let response = self
            .http
            .get(format!("{}{path}", self.base_url))
            .header("X-API-Key", &self.api_key)
            .send()
            .await
            .context("directory administration request")?;
        Self::expect_ok(response, "directory administration")
            .await?
            .json()
            .await
            .context("decoding directory administration response")
    }

    /// End one identity link (`POST /identity/admin/{tenant}/links/{id}/revoke`).
    pub async fn revoke_identity_link(
        &self,
        tenant_id: uuid::Uuid,
        link_id: uuid::Uuid,
    ) -> Result<serde_json::Value> {
        let response = self
            .http
            .post(format!(
                "{}/identity/admin/{tenant_id}/links/{link_id}/revoke",
                self.base_url
            ))
            .header("X-API-Key", &self.api_key)
            .send()
            .await
            .context("account link removal request")?;
        Self::expect_ok(response, "account link removal")
            .await?
            .json()
            .await
            .context("decoding account link removal response")
    }

    pub async fn put_directory_config(
        &self,
        tenant_id: &str,
        body: &DirectoryConfigIn,
    ) -> Result<serde_json::Value> {
        let response = self
            .http
            .put(format!("{}/directory/config/{tenant_id}", self.base_url))
            .header("X-API-Key", &self.api_key)
            .json::<DirectoryConfigIn>(body)
            .send()
            .await
            .context("directory configuration request")?;
        Self::expect_ok(response, "directory configuration")
            .await?
            .json()
            .await
            .context("decoding directory configuration response")
    }

    pub async fn create_directory_namespace(
        &self,
        body: &DirectoryNamespaceIn,
    ) -> Result<serde_json::Value> {
        let response = self
            .http
            .post(format!("{}/directory/namespaces", self.base_url))
            .header("X-API-Key", &self.api_key)
            .json::<DirectoryNamespaceIn>(body)
            .send()
            .await
            .context("directory namespace request")?;
        Self::expect_ok(response, "directory namespace")
            .await?
            .json()
            .await
            .context("decoding directory namespace response")
    }

    pub async fn create_directory_team(&self, body: &DirectoryTeamIn) -> Result<serde_json::Value> {
        let response = self
            .http
            .post(format!("{}/directory/teams", self.base_url))
            .header("X-API-Key", &self.api_key)
            .json::<DirectoryTeamIn>(body)
            .send()
            .await
            .context("directory team request")?;
        Self::expect_ok(response, "directory team")
            .await?
            .json()
            .await
            .context("decoding directory team response")
    }

    /// Run one batch of co-worker team backfill (`POST /coworker-teams/backfill`, ADR 0307).
    pub async fn backfill_coworker_teams(
        &self,
        body: &CoworkerTeamBackfillIn,
    ) -> Result<CoworkerTeamBackfillOut> {
        let response = self
            .send_request(
                self.http
                    .post(format!("{}/coworker-teams/backfill", self.base_url))
                    .header("X-API-Key", &self.api_key)
                    .json::<CoworkerTeamBackfillIn>(body),
                "POST /coworker-teams/backfill",
            )
            .await?;
        Self::expect_ok(response, "backfilling co-worker teams")
            .await?
            .json()
            .await
            .context("decoding co-worker teams backfill response")
    }

    /// The server caps `/approvals` results at this many rows
    /// (`apps/api/.../routers/approvals.py`: `min(max(limit, 1), 200)`); the CLI
    /// requests exactly the cap so hitting it is how the caller detects possible
    /// truncation of the pending list (#670).
    pub const APPROVALS_LIST_LIMIT: usize = 200;

    pub fn new(base_url: &str, api_key: &str) -> Result<Self> {
        let api_key = resolve_local_api_key(base_url, api_key);
        Self::with_resolved_key(base_url, &api_key)
    }

    /// Construct with the exact credential resolved for the selected installation.
    /// A cluster tunnel is loopback too, so it must not trigger local key discovery.
    pub fn with_resolved_key(base_url: &str, api_key: &str) -> Result<Self> {
        warn_if_insecure(base_url);
        let http = http_client(base_url, Some(std::time::Duration::from_secs(5)))
            .context("building HTTP client")?;
        Ok(Self {
            base_url: base_url.trim_end_matches('/').to_string(),
            api_key: api_key.to_string(),
            http,
        })
    }

    async fn expect_ok(resp: reqwest::Response, what: &str) -> Result<reqwest::Response> {
        if resp.status().is_success() {
            return Ok(resp);
        }
        let status = resp.status();
        // Redirects are never followed, because a followed one would carry the
        // `X-API-Key` header to whatever host it named (see [`http_client`]), so a
        // 3xx lands here as an ordinary response. Say what it is: the configured
        // endpoint is not the platform API itself but something in front of it,
        // which is an operator configuration fact, not an API failure.
        if let Some(refusal) = redirect_refusal(status, resp.headers()) {
            bail!("{what} failed: {refusal}");
        }
        let body = resp.text().await.unwrap_or_default();
        // An unrouted path means the platform is older than this CLI, which is
        // a different problem from a missing resource and has a different fix.
        // Saying so here covers every caller at once rather than one call site.
        if is_unrouted(status, &body) {
            bail!(
                "{what} failed: this platform release does not have that endpoint, so it is \
                 older than this CLI. Upgrade the release, or use a CLI matching it."
            );
        }
        bail!("{what} failed with {status}: {}", body.trim());
    }

    async fn send_request(
        &self,
        request: reqwest::RequestBuilder,
        operation: &'static str,
    ) -> Result<reqwest::Response> {
        match request.send().await {
            Ok(response) => Ok(response),
            Err(err) => {
                let transient = err.is_connect() || err.is_timeout();
                let source = anyhow::Error::new(err).context(operation);
                let message = if transient {
                    format!("the platform API at {} is unreachable", self.base_url)
                } else {
                    format!(
                        "the platform API at {} could not send the requested operation",
                        self.base_url
                    )
                };
                let remedy = if transient {
                    format!(
                        "Run `curl -fsS {}/health` to check it, then retry.",
                        self.base_url
                    )
                } else {
                    "Set --api-url to an absolute http(s) URL, then retry.".to_string()
                };
                Err(crate::exit::operator_context(source, message, Some(remedy)))
            }
        }
    }

    async fn expect_observability_ok(
        resp: reqwest::Response,
        what: &str,
    ) -> Result<reqwest::Response> {
        let status = resp.status();
        if matches!(
            status,
            reqwest::StatusCode::INTERNAL_SERVER_ERROR
                | reqwest::StatusCode::BAD_GATEWAY
                | reqwest::StatusCode::SERVICE_UNAVAILABLE
                | reqwest::StatusCode::GATEWAY_TIMEOUT
        ) {
            let body = resp.text().await.unwrap_or_default();
            return Err(ObservabilityApiUnavailable(format!(
                "{what} failed with {status}: {}",
                body.trim()
            ))
            .into());
        }
        if matches!(
            status,
            reqwest::StatusCode::UNAUTHORIZED | reqwest::StatusCode::FORBIDDEN
        ) {
            let body = resp.text().await.unwrap_or_default();
            return Err(anyhow::Error::from(
                crate::exit::CliError::failure(format!(
                    "{what} failed with {status}: {}",
                    body.trim()
                ))
                .with_fix("verify --api-key or CURIE_API_KEY matches the selected platform API"),
            ));
        }
        if matches!(
            status,
            reqwest::StatusCode::BAD_REQUEST | reqwest::StatusCode::UNPROCESSABLE_ENTITY
        ) {
            let body = resp.text().await.unwrap_or_default();
            return Err(anyhow::Error::from(
                crate::exit::CliError::usage(format!(
                    "{what} failed with {status}: {}",
                    body.trim()
                ))
                .with_fix("review the observability query filters and retry with valid values"),
            ));
        }
        Self::expect_ok(resp, what).await
    }

    async fn get_observability_json<T: serde::de::DeserializeOwned>(
        &self,
        path: &str,
        query: &[(&str, String)],
        what: &str,
    ) -> Result<T> {
        let resp = self
            .send_request(
                self.http
                    .get(format!("{}{path}", self.base_url))
                    .header("X-API-Key", &self.api_key)
                    .query(query)
                    .timeout(std::time::Duration::from_secs(30)),
                "GET observability",
            )
            .await?;
        Self::expect_observability_ok(resp, what)
            .await?
            .json()
            .await
            .with_context(|| format!("decoding {what}"))
    }

    pub async fn list_agents(&self) -> Result<Vec<Agent>> {
        let resp = self
            .send_request(
                self.http
                    .get(format!("{}/agents", self.base_url))
                    .header("X-API-Key", &self.api_key),
                "GET /agents",
            )
            .await?;
        Self::expect_ok(resp, "listing agents")
            .await?
            .json()
            .await
            .context("decoding agent list")
    }

    /// Deliberate operator read of the derived hook signing secret. Keep the
    /// response body out of errors and debug output.
    pub async fn hook_secret(&self, agent_id: &str) -> Result<String> {
        let resp = self
            .send_request(
                self.http
                    .get(format!("{}/agents/{agent_id}/hook-secret", self.base_url))
                    .header("X-API-Key", &self.api_key),
                "GET /agents/{id}/hook-secret",
            )
            .await?;
        let body: serde_json::Value = Self::expect_ok(resp, "reading hook secret")
            .await?
            .json()
            .await
            .context("decoding hook secret response")?;
        required_response_string(&body, "secret", "hook secret response")
    }

    /// Read the current targetless wake key.
    ///
    /// `GET /agents/{agent_id}/hooks/{hook}/wake-secret` with no query and no body.
    /// The secret stays inside the returned value; this method does not log it.
    pub async fn read_hook_wake_key(&self, agent_id: &str, hook: &str) -> Result<HookWakeSecret> {
        let url = reqwest::Url::parse(&format!(
            "{}{}",
            self.base_url,
            hook_wake_secret_path(agent_id, hook)
        ))?;
        let resp = self
            .send_request(
                self.http.get(url).header("X-API-Key", &self.api_key),
                "GET /agents/{id}/hooks/{hook}/wake-secret",
            )
            .await?;
        Self::expect_wake_ok(resp, "reading wake key")
            .await?
            .json()
            .await
            .context("decoding wake key")
    }

    /// Rotate the targetless wake key.
    ///
    /// `POST /agents/{agent_id}/hooks/{hook}/wake-secret/rotate` with no query and
    /// zero body bytes. The decoded value has no secret field, so a secret on
    /// the response is dropped and not logged.
    pub async fn rotate_hook_wake_key(
        &self,
        agent_id: &str,
        hook: &str,
    ) -> Result<HookWakeRotation> {
        let url = reqwest::Url::parse(&format!(
            "{}{}",
            self.base_url,
            hook_wake_secret_rotate_path(agent_id, hook)
        ))?;
        let resp = self
            .send_request(
                self.http
                    .post(url)
                    .header("X-API-Key", &self.api_key)
                    .body(Vec::<u8>::new()),
                "POST /agents/{id}/hooks/{hook}/wake-secret/rotate",
            )
            .await?;
        Self::expect_wake_ok(resp, "rotating wake key")
            .await?
            .json()
            .await
            .context("decoding wake key rotation")
    }

    /// A non-success wake-key response is classified from its status and an
    /// allowlisted `detail` token. The raw body is not copied into the error,
    /// so a secret field on the refusal cannot reach the terminal.
    async fn expect_wake_ok(resp: reqwest::Response, what: &str) -> Result<reqwest::Response> {
        if resp.status().is_success() {
            return Ok(resp);
        }
        let status = resp.status();
        if let Some(refusal) = redirect_refusal(status, resp.headers()) {
            bail!("{what} failed: {refusal}");
        }
        let body = resp.text().await.unwrap_or_default();
        if is_unrouted(status, &body) {
            bail!(
                "{what} failed: this platform release does not have that endpoint, so it is \
                 older than this CLI. Upgrade the release, or use a CLI matching it."
            );
        }
        Err(wake_key_refusal(
            what,
            status,
            allowlisted_wake_reason(&body),
        ))
    }

    /// Poll one opaque disconnected cluster-message reply bucket.
    ///
    /// `reply_ref` is a UUID rather than an arbitrary string so caller input can
    /// never become a path segment. A valid but not-yet-written bucket is a
    /// normal race between enqueue and the worker's first reply event. A missing
    /// bucket or transient read returns `None` so polling resumes at the same cursor.
    pub(crate) async fn cluster_message_replies(
        &self,
        reply_ref: &uuid::Uuid,
        after: usize,
    ) -> Result<Option<ClusterMessageReplyPage>> {
        use std::error::Error as _;

        let resp = match self
            .http
            .get(format!(
                "{}/cluster-message-replies/{}",
                self.base_url,
                reply_ref.hyphenated()
            ))
            .header("X-API-Key", &self.api_key)
            .query(&[("after", after)])
            .send()
            .await
        {
            Ok(resp) => resp,
            Err(err) if err.is_connect() || err.is_timeout() => return Ok(None),
            Err(err) => {
                // Reqwest wraps Hyper's pre-header EOF without a typed EOF accessor.
                if err.is_request()
                    && std::iter::successors(err.source(), |&cause| cause.source()).any(|cause| {
                        cause.to_string() == "connection closed before message completed"
                    })
                {
                    return Ok(None);
                }
                return Err(err).context("GET /cluster-message-replies/{reply_ref}");
            }
        };
        if resp.status().is_server_error() {
            return Ok(None);
        }
        if resp.status() == reqwest::StatusCode::NOT_FOUND {
            let body = resp.text().await.unwrap_or_default();
            if is_unrouted(reqwest::StatusCode::NOT_FOUND, &body) {
                bail!(
                    "reading cluster-message replies failed: this platform release does not have \
                     the cluster-message-replies endpoint, so it is older than this CLI. Upgrade \
                     the release, or use a CLI matching it."
                );
            }
            return Ok(None);
        }
        let body = Self::expect_ok(resp, "reading cluster-message replies")
            .await?
            .bytes()
            .await
            .context("reading cluster-message reply body")?;
        Ok(Some(
            serde_json::from_slice(&body).context("decoding cluster-message reply page")?,
        ))
    }

    /// Read the newest trace rows through the platform API proxy. The caller
    /// supplies the public bound and also truncates defensively after decoding;
    /// the latter keeps a skewed or older server from violating the CLI result
    /// contract even if it ignores `limit`.
    pub async fn list_observability_runs(
        &self,
        limit: usize,
        agent_id: Option<&str>,
    ) -> Result<Vec<TraceListRow>> {
        let mut query = vec![("limit", limit.to_string())];
        if let Some(agent_id) = agent_id {
            query.push(("agent_id", agent_id.to_string()));
        }
        self.get_observability_json("/langfuse/traces", &query, "listing observability runs")
            .await
    }

    /// Read one complete trace tree through the platform API proxy. A handler
    /// 404 is `Ok(None)` so the command can classify an unknown trace as exit
    /// 1; FastAPI's generic unrouted 404 remains the existing stale-platform
    /// error with its upgrade guidance.
    pub async fn observability_run(&self, trace_id: &str) -> Result<Option<TraceTree>> {
        parse_trace_id(trace_id).map_err(anyhow::Error::msg)?;
        let resp = self
            .http
            .get(format!("{}/langfuse/traces/{trace_id}", self.base_url))
            .header("X-API-Key", &self.api_key)
            .timeout(std::time::Duration::from_secs(30))
            .send()
            .await
            .context("GET /langfuse/traces/{trace_id}")?;
        if resp.status() == reqwest::StatusCode::NOT_FOUND {
            let body = resp.text().await.unwrap_or_default();
            if is_unrouted(reqwest::StatusCode::NOT_FOUND, &body) {
                bail!(
                    "reading observability run failed: this platform release does not have that \
                     endpoint, so it is older than this CLI. Upgrade the release, or use a CLI \
                     matching it."
                );
            }
            return Ok(None);
        }
        let run = Self::expect_observability_ok(resp, "reading observability run")
            .await?
            .json()
            .await
            .context("decoding observability run")?;
        Ok(Some(run))
    }

    /// Read the complete existing metrics-summary DTO through the platform API.
    pub async fn observability_metrics_summary(
        &self,
        start: Option<&str>,
        end: Option<&str>,
        environment: Option<&str>,
        agent: Option<&str>,
    ) -> Result<MetricsSummary> {
        let mut query = Vec::new();
        for (key, value) in [
            ("start", start),
            ("end", end),
            ("environment", environment),
            ("agent", agent),
        ] {
            if let Some(value) = value {
                query.push((key, value.to_string()));
            }
        }
        self.get_observability_json(
            "/observability/metrics/summary",
            &query,
            "reading observability metrics summary",
        )
        .await
    }

    /// Read the complete existing metric-series DTO through the platform API.
    #[allow(clippy::too_many_arguments)]
    pub async fn observability_metric_series(
        &self,
        metric: &str,
        granularity: &str,
        start: Option<&str>,
        end: Option<&str>,
        environment: Option<&str>,
        agent: Option<&str>,
    ) -> Result<MetricSeries> {
        // #1948: refuse an over-cap span before the request, because the
        // backend has already executed the query by the time a response can be
        // buffered and rejected. The post-dispatch bound below stays as the
        // defense against a server that returns more points than the
        // requested span implies.
        prevalidate_series_span(granularity, start, end)?;
        let mut query = vec![
            ("metric", metric.to_string()),
            ("granularity", granularity.to_string()),
        ];
        for (key, value) in [
            ("start", start),
            ("end", end),
            ("environment", environment),
            ("agent", agent),
        ] {
            if let Some(value) = value {
                query.push((key, value.to_string()));
            }
        }
        let series: MetricSeries = self
            .get_observability_json(
                "/observability/metrics/series",
                &query,
                "reading observability metric series",
            )
            .await?;
        if series.points.len() > MAX_OBSERVABILITY_METRIC_POINTS {
            return Err(anyhow::Error::from(
                crate::exit::CliError::failure(format!(
                    "the API returned {} metric points, above the CLI maximum of {}",
                    series.points.len(),
                    MAX_OBSERVABILITY_METRIC_POINTS
                ))
                .with_fix("narrow --start/--end or choose a coarser --granularity"),
            ));
        }
        Ok(series)
    }

    pub async fn create_agent(
        &self,
        name: &str,
        channel: ChannelBindingWrite,
        repo_full_name: Option<&str>,
    ) -> Result<Agent> {
        let body = agent_create_body(name, channel, repo_full_name);
        let resp = self
            .send_request(
                self.http
                    .post(format!("{}/agents", self.base_url))
                    .header("X-API-Key", &self.api_key)
                    .json::<AgentCreate>(&body),
                "POST /agents",
            )
            .await?;
        if resp.status() == reqwest::StatusCode::UNPROCESSABLE_ENTITY
            && body.channel.kind == "slack"
        {
            if let Some(identity) = named_identity("slack", body.channel.adapter.as_deref()) {
                let response = resp.text().await.unwrap_or_default();
                return Err(identity_refusal(
                    "slack",
                    &body.channel.address,
                    identity,
                    &response,
                ));
            }
        }
        Self::expect_ok(resp, "creating the agent")
            .await?
            .json()
            .await
            .context("decoding created agent")
    }

    pub async fn find_or_create_agent(
        &self,
        name: &str,
        channel: ChannelBindingWrite,
        repo_full_name: Option<&str>,
    ) -> Result<Agent> {
        if let Some(existing) = self
            .list_agents()
            .await?
            .into_iter()
            .find(|a| a.name == name)
        {
            return Ok(existing);
        }
        self.create_agent(name, channel, repo_full_name).await
    }

    /// `PATCH /agents/{id}` with a typed body the caller already built (see
    /// [`AgentUpdate`]: an omitted key is unchanged, an explicit clear sends
    /// `null`). The returned `Agent` is the row as the API stored it, so
    /// callers report what took rather than what they intended.
    pub async fn update_agent(&self, agent_id: &str, body: &AgentUpdate) -> Result<Agent> {
        let resp = self
            .send_request(
                self.http
                    .patch(format!("{}/agents/{agent_id}", self.base_url))
                    .header("X-API-Key", &self.api_key)
                    .json::<AgentUpdate>(body),
                "PATCH /agents/{id}",
            )
            .await?;
        Self::expect_ok(resp, "updating the agent")
            .await?
            .json()
            .await
            .context("decoding updated agent")
    }

    /// Update the selected factory progress destination and explain binding refusals.
    pub async fn update_agent_factory_slack_channel(
        &self,
        agent: &Agent,
        body: &AgentUpdate,
        tier: &str,
    ) -> Result<Agent> {
        let channel = body
            .factory_public_slack_channel
            .as_ref()
            .or(body.factory_slack_channel.as_ref())
            .and_then(Option::as_deref);
        let resp = self
            .send_request(
                self.http
                    .patch(format!("{}/agents/{}", self.base_url, agent.id))
                    .header("X-API-Key", &self.api_key)
                    .json::<AgentUpdate>(body),
                "PATCH /agents/{id}",
            )
            .await?;
        let status = resp.status();
        if status == reqwest::StatusCode::CONFLICT {
            let text = resp.text().await.unwrap_or_default();
            if let Some(channel) = channel {
                if let Some(refusal) = factory_slack_unbound_refusal(
                    &text,
                    tier,
                    &agent.name,
                    &agent.id,
                    channel,
                    slack_bindings_for(&agent.channels, channel),
                ) {
                    return Err(refusal);
                }
            }
            bail!("updating the agent failed with {status}: {}", text.trim());
        }
        if status == reqwest::StatusCode::UNPROCESSABLE_ENTITY {
            let text = resp.text().await.unwrap_or_default();
            return Err(anyhow::Error::from(crate::exit::CliError::usage(format!(
                "the API rejected the factory Slack channel: {}",
                text.trim()
            ))));
        }
        Self::expect_ok(resp, "updating the agent")
            .await?
            .json()
            .await
            .context("decoding updated agent")
    }

    /// `GET /agents/{id}`: the agent row as the API holds it right now. Used by
    /// the ensure-bound recheck, which must read a FRESH row rather than the
    /// one resolution already had.
    pub async fn get_agent(&self, agent_id: &str) -> Result<Agent> {
        let resp = self
            .http
            .get(format!("{}/agents/{agent_id}", self.base_url))
            .header("X-API-Key", &self.api_key)
            .send()
            .await
            .context("GET /agents/{id}")?;
        Self::expect_ok(resp, "reading the agent")
            .await?
            .json()
            .await
            .context("decoding the agent")
    }

    /// Add one channel binding: `POST /agents/{id}/channels` (201 with the
    /// agent as stored).
    ///
    /// A 409 is AMBIGUOUS: the route's uniqueness is platform-wide, so the
    /// conflict may be another agent holding it (a real error) or this very
    /// agent, when a concurrent deploy won the race to add the same route. This
    /// is ensure-bound, a statement about the END STATE, so the conflict is
    /// rechecked against a fresh read and answered as success only when this
    /// agent now owns the route, under the same trigger label.
    pub async fn add_agent_channel(
        &self,
        agent_id: &str,
        kind: &str,
        address: &str,
        endpoint: Option<&str>,
        adapter: Option<&str>,
        trigger_label: Option<&str>,
    ) -> Result<Agent> {
        let wanted = named_identity(kind, adapter);
        let resp = self
            .http
            .post(format!("{}/agents/{agent_id}/channels", self.base_url))
            .header("X-API-Key", &self.api_key)
            .json::<ChannelBindingWrite>(&add_channel_body(
                kind,
                address,
                endpoint,
                adapter,
                trigger_label,
            ))
            .send()
            .await
            .context("POST /agents/{id}/channels")?;
        if resp.status() == reqwest::StatusCode::UNPROCESSABLE_ENTITY && endpoint.is_none() {
            if let Some(identity) = wanted.filter(|_| kind == "slack") {
                let body = resp.text().await.unwrap_or_default();
                return Err(identity_refusal(kind, address, identity, &body));
            }
        }
        if resp.status() == reqwest::StatusCode::CONFLICT {
            let conflict = Self::expect_ok(resp, "adding the channel binding")
                .await
                .expect_err("a 409 is never a success");
            let agent = self.get_agent(agent_id).await?;
            if agent.channels.iter().any(|b| {
                b.kind == kind
                    && b.address == address
                    && b.named_adapter() == wanted
                    && b.trigger_label.as_deref() == trigger_label
            }) {
                return Ok(agent);
            }
            return Err(conflict);
        }
        Self::expect_ok(resp, "adding the channel binding")
            .await?
            .json()
            .await
            .context("decoding the agent after the channel add")
    }

    /// Remove one channel binding: `DELETE /agents/{id}/channels?kind=&address=`
    /// (204, no body). The PAIR travels, never the address alone: on a
    /// multi-binding agent an address-only removal would drop the wrong row.
    ///
    /// `adapter`, when given, selects which identity's binding to drop
    /// (ADR-0168 decision 3); omitted keeps today's selection, the default
    /// Slack identity or the pair's single non-Slack row.
    ///
    /// The API refuses to remove an agent's LAST binding with a 409, which
    /// [`Self::expect_ok`] surfaces with the reason intact.
    pub async fn remove_agent_channel(
        &self,
        agent_id: &str,
        kind: &str,
        address: &str,
        adapter: Option<&str>,
    ) -> Result<()> {
        let mut query = vec![("kind", kind), ("address", address)];
        if let Some(adapter) = adapter {
            query.push(("adapter", adapter));
        }
        let resp = self
            .http
            .delete(format!("{}/agents/{agent_id}/channels", self.base_url))
            .query(&query)
            .header("X-API-Key", &self.api_key)
            .send()
            .await
            .context("DELETE /agents/{id}/channels")?;
        Self::expect_ok(resp, "removing the channel binding").await?;
        Ok(())
    }

    /// Set or clear one binding's caller list:
    /// `PUT /agents/{id}/channels/callers?kind=&address=[&adapter=]` (ADR 0175).
    ///
    /// `callers` of `None` sends an explicit JSON `null`, which clears the list
    /// so everyone may talk to the bot again; a list replaces the stored one
    /// whole. The API checks the entries against the binding's kind and answers
    /// the agent as stored, so the caller reports what took rather than what it
    /// sent. This write does not bump the binding generation, so it never
    /// revokes an adapter's channel token.
    pub async fn set_channel_callers(
        &self,
        agent_id: &str,
        kind: &str,
        address: &str,
        adapter: Option<&str>,
        callers: Option<&[String]>,
    ) -> Result<Agent> {
        let mut query = vec![("kind", kind), ("address", address)];
        if let Some(adapter) = adapter {
            query.push(("adapter", adapter));
        }
        let resp = self
            .http
            .put(format!(
                "{}/agents/{agent_id}/channels/callers",
                self.base_url
            ))
            .query(&query)
            .header("X-API-Key", &self.api_key)
            .json::<ChannelCallersWrite>(&ChannelCallersWrite {
                allowed_callers: callers.map(<[String]>::to_vec),
            })
            .send()
            .await
            .context("PUT /agents/{id}/channels/callers")?;
        Self::expect_ok(resp, "setting the surface's caller list")
            .await?
            .json()
            .await
            .context("decoding the agent after the caller list write")
    }

    /// Read an agent's access policy: `GET /agents/{id}/access-policy`
    /// (ADR 0220). An agent with no policy answers version 0.
    pub async fn get_agent_access_policy(&self, agent_id: &str) -> Result<AgentAccessPolicy> {
        let resp = self
            .http
            .get(format!("{}/agents/{agent_id}/access-policy", self.base_url))
            .header("X-API-Key", &self.api_key)
            .send()
            .await
            .context("GET /agents/{id}/access-policy")?;
        Self::expect_ok(resp, "reading the agent's access policy")
            .await?
            .json()
            .await
            .context("decoding the agent's access policy")
    }

    /// Replace an agent's access policy: `PUT /agents/{id}/access-policy`
    /// (ADR 0220). The API refuses with 409 when `expected_version` is not the
    /// stored version, and with 422 when a team is not an IdP group team of
    /// the agent's tenant; it answers the policy as stored.
    pub async fn put_agent_access_policy(
        &self,
        agent_id: &str,
        body: &AgentAccessPolicyWrite,
    ) -> Result<AgentAccessPolicy> {
        let resp = self
            .http
            .put(format!("{}/agents/{agent_id}/access-policy", self.base_url))
            .header("X-API-Key", &self.api_key)
            .json::<AgentAccessPolicyWrite>(body)
            .send()
            .await
            .context("PUT /agents/{id}/access-policy")?;
        Self::expect_ok(resp, "setting the agent's access policy")
            .await?
            .json()
            .await
            .context("decoding the agent's access policy")
    }

    /// Mint a scoped `chn` token for one binding (`POST /channels/token`).
    ///
    /// `adapter`, when known, is the identity the resolved binding speaks
    /// through (ADR-0168 decision 3); omitted resolves as the platform did
    /// before the identity existed.
    ///
    /// Returns the token string. Callers must not print it; decode `exp` from
    /// the `chn.` payload instead. An empty token is refused so a success
    /// cannot carry nothing.
    pub async fn mint_channel_token(
        &self,
        kind: &str,
        address: &str,
        adapter: Option<&str>,
        ttl_s: i64,
    ) -> Result<String> {
        let resp = self
            .http
            .post(format!("{}/channels/token", self.base_url))
            .header("X-API-Key", &self.api_key)
            .json::<ChannelTokenRequest>(&mint_channel_token_body(kind, address, adapter, ttl_s))
            .send()
            .await
            .context("POST /channels/token")?;
        let resp = Self::expect_ok(resp, "minting the channel token").await?;
        let body: serde_json::Value = resp.json().await.context("decoding the channel token")?;
        let token = body
            .get("token")
            .and_then(serde_json::Value::as_str)
            .filter(|value| !value.is_empty())
            .ok_or_else(|| {
                crate::exit::CliError::failure("platform returned an empty channel token")
                    .with_fix("retry; if it persists, the binding may be missing or unroutable")
            })?;
        Ok(token.to_string())
    }

    /// Bind the per-agent connector secrets (ADR-0009, #429). The values travel
    /// in the JSON request body (over the API's X-API-Key channel), never in
    /// argv; the API stores them and returns the agent with names only.
    pub async fn update_agent_secrets(
        &self,
        agent_id: &str,
        secrets: &std::collections::BTreeMap<String, String>,
    ) -> Result<Agent> {
        let resp = self
            .send_request(
                self.http
                    .patch(format!("{}/agents/{agent_id}", self.base_url))
                    .header("X-API-Key", &self.api_key)
                    .json::<AgentUpdate>(&AgentUpdate {
                        secrets: Some(secrets.clone()),
                        ..AgentUpdate::default()
                    }),
                "PATCH /agents/{id}",
            )
            .await?;
        Self::expect_ok(resp, "binding agent connector secrets")
            .await?
            .json()
            .await
            .context("decoding updated agent")
    }

    /// [`Self::resolve_agent_as`] under the default identity.
    pub async fn resolve_agent(
        &self,
        name: &str,
        slack_channel: Option<&str>,
        repo_full_name: Option<&str>,
    ) -> Result<(Agent, ChannelOutcome, Option<String>)> {
        self.resolve_agent_as(name, slack_channel, repo_full_name, None)
            .await
    }

    /// Find the agent by name (or create it), reconciling its Slack channel and
    /// its repo binding with an explicitly-passed `--slack-channel`/`--repo`.
    ///
    /// A new agent binds to the passed channel (or the default); an existing
    /// agent's channel is moved via PATCH only when a channel was passed and
    /// differs -- an omitted channel never silently overwrites what is already
    /// set. An existing agent with no repo binding is bound to `--repo` in that
    /// same PATCH; one already bound elsewhere is left alone. The third return
    /// value is the operator note, set when the repo binding did not end up
    /// where `--repo` asked and left `None` when it did.
    ///
    /// Public so the command layer can judge the resolved agent (approval-route
    /// pre-check, #2448) before any version is created.
    ///
    /// `identity` names the binding's identity (ADR-0168 decision 8); the
    /// default is written exactly as before.
    pub async fn resolve_agent_as(
        &self,
        name: &str,
        slack_channel: Option<&str>,
        repo_full_name: Option<&str>,
        identity: Option<&str>,
    ) -> Result<(Agent, ChannelOutcome, Option<String>)> {
        if let Some(repo_full_name) = repo_full_name {
            validate_repo_full_name(repo_full_name)?;
        }
        let identity = named_identity("slack", identity);

        let existing = self
            .list_agents()
            .await?
            .into_iter()
            .find(|a| a.name == name);
        match existing {
            Some(agent) => {
                // `AgentUpdate` has carried `repo_full_name` since ADR-0091 and
                // #1194, so an agent with no binding is bound right here rather
                // than sent away to be built again from scratch (#1212). An
                // agent already bound elsewhere is NOT moved: a deploy must not
                // silently reroute which repository's pushes reach it.
                // ENSURE-BOUND (ADR-0118): `--slack-channel` states a binding
                // the agent must HOLD, not the one binding it may have. An
                // address it already answers on is nothing to do; anything else
                // is added beside what is there, never on top of it.
                let channel_add = slack_channel.filter(|c| {
                    !agent.channels.iter().any(|b| {
                        b.kind == "slack" && b.address == **c && b.named_adapter() == identity
                    })
                });
                let current_repo = agent.repo_full_name.as_deref();
                let (repo_bind, mut repo_note) = match (repo_full_name, current_repo) {
                    (Some(want), None) => (Some(want), None),
                    (Some(want), Some(have)) if want != have => (
                        None,
                        Some(format!(
                            "agent is already bound to {have}; --repo {want} was NOT \
                             applied. A deploy does not move an existing repo binding, \
                             because that reroutes which repository's pushes deploy this \
                             agent. To rebind deliberately, PATCH repo_full_name on \
                             /agents/{id} against the platform API.",
                            id = agent.id
                        )),
                    ),
                    _ => (None, None),
                };
                // TWO requests, not one: the binding lives on its own
                // subresource now that `AgentUpdate.channel` is retired
                // (ADR-0118), so the repo bind stays a separate PATCH. A
                // failure between them therefore leaves the channel added and
                // the repo unbound -- which is why the channel goes FIRST. A
                // bound channel with no repo still answers a turn; a bound repo
                // with no channel does not.
                let agent = match channel_add {
                    Some(address) => {
                        self.add_agent_channel(&agent.id, "slack", address, None, identity, None)
                            .await?
                    }
                    None => agent,
                };
                let agent = if repo_bind.is_some() {
                    let body = agent_update_body(repo_bind);
                    self.update_agent(&agent.id, &body).await?
                } else {
                    agent
                };
                // `AgentUpdate` ignores unknown keys, so a platform older than
                // #1194 answers the bind with 200 and stores nothing. The
                // response is the only place that shows up: without this check
                // the deploy reports a binding the platform never made, which
                // is the exact failure #1064 put an operator warning here for.
                let bound = agent.repo_full_name.as_deref();
                if let Some(want) = repo_bind.filter(|&w| bound != Some(w)) {
                    repo_note = Some(format!(
                        "--repo {want} was sent but the platform did not apply it (the agent \
                         reports {stored}). That usually means the platform release predates \
                         the AgentUpdate.repo_full_name field (#1194) and ignored the key. \
                         git-flow will not route pushes to this agent until the platform is \
                         upgraded or the binding is set another way.",
                        stored = bound.unwrap_or("no binding")
                    ));
                }
                let outcome = match channel_add {
                    Some(address) => ChannelOutcome::Added {
                        address: address.to_string(),
                    },
                    None => ChannelOutcome::Unchanged {
                        channels: agent.channels.iter().map(|b| b.address.clone()).collect(),
                        passed: slack_channel.is_some(),
                    },
                };
                Ok((agent, outcome, repo_note))
            }
            None => {
                let channel = slack_channel.unwrap_or(DEFAULT_SLACK_CHANNEL);
                let binding = add_channel_body("slack", channel, None, identity, None);
                let agent = self.create_agent(name, binding, repo_full_name).await?;
                // `AgentCreate` still carries the singular channel, so a created
                // agent holds exactly the one binding it was created with.
                let outcome = ChannelOutcome::Created(
                    agent
                        .channels
                        .first()
                        .map_or_else(|| channel.to_string(), |b| b.address.clone()),
                );
                Ok((agent, outcome, None))
            }
        }
    }

    pub async fn create_version(
        &self,
        agent_id: &str,
        version_label: &str,
        created_by: &str,
        commit_sha: Option<&str>,
    ) -> Result<Version> {
        let resp = self
            .send_request(
                self.http
                    .post(format!("{}/agents/{agent_id}/versions", self.base_url))
                    .header("X-API-Key", &self.api_key)
                    .json::<VersionCreate>(&VersionCreate {
                        commit_sha: commit_sha.map(str::to_string),
                        created_by: created_by.to_string(),
                        version_label: version_label.to_string(),
                    }),
                "POST /agents/{id}/versions",
            )
            .await?;
        Self::expect_ok(resp, "creating the version")
            .await?
            .json()
            .await
            .context("decoding created version")
    }

    pub async fn upload_bundle(
        &self,
        agent_id: &str,
        version_id: &str,
        archive: Vec<u8>,
    ) -> Result<Bundle> {
        let part = reqwest::multipart::Part::bytes(archive)
            .file_name("bundle.tar.gz")
            .mime_str("application/gzip")
            .context("building multipart body")?;
        let form = reqwest::multipart::Form::new().part("file", part);
        let resp = self
            .send_request(
                self.http
                    .put(format!(
                        "{}/agents/{agent_id}/versions/{version_id}/bundle",
                        self.base_url
                    ))
                    .header("X-API-Key", &self.api_key)
                    .multipart(form),
                "PUT bundle",
            )
            .await?;
        Self::expect_ok(resp, "uploading the bundle")
            .await?
            .json()
            .await
            .context("decoding bundle result")
    }

    pub async fn create_deployment(
        &self,
        agent_id: &str,
        version_id: &str,
        environment: &str,
        commit_sha: Option<&str>,
        workspace_enabled: Option<bool>,
    ) -> Result<Deployment> {
        let body = DeploymentCreate {
            agent_id: agent_id.to_string(),
            commit_sha: commit_sha.map(str::to_string),
            environment: environment.to_string(),
            version_id: version_id.to_string(),
            workspace_enabled,
        };
        let resp = self
            .send_request(
                self.http
                    .post(format!("{}/deployments", self.base_url))
                    .header("X-API-Key", &self.api_key)
                    .json::<DeploymentCreate>(&body),
                "POST /deployments",
            )
            .await?;
        Self::expect_ok(resp, "creating the deployment")
            .await?
            .json()
            .await
            .context("decoding created deployment")
    }

    /// Prepare a deploy for an already-resolved agent through bundle upload,
    /// without creating its deployment. The caller resolves the agent first
    /// ([`Self::resolve_agent`]) so it can refuse before any version exists.
    #[allow(clippy::too_many_arguments)] // one cohesive deploy call; a struct would not clarify it
    pub async fn prepare_deploy(
        &self,
        agent: Agent,
        channel: ChannelOutcome,
        repo_note: Option<String>,
        version_label: &str,
        created_by: &str,
        archive: Vec<u8>,
        secrets: &std::collections::BTreeMap<String, String>,
        commit_sha: Option<&str>,
        workspace: WorkspaceIntent,
    ) -> Result<PreparedDeployOutcome> {
        // Bind per-agent connector secrets (ADR-0009, #429). A PATCH covers a
        // freshly created agent, a redeploy that rotates a value, and a
        // redeploy whose bundle declares none. The API clears on `{}`. Skipping
        // that write left the previous names on the agent while the cluster
        // bind removed the Helm secret, so the worker still required a
        // per-agent warm pool the chart no longer rendered (#3853).
        // The returned row is not kept: resolve_agent already reconciled the
        // channel and repo, and this response is only the secret write.
        self.update_agent_secrets(&agent.id, secrets).await?;
        let version = self
            .create_version(&agent.id, version_label, created_by, commit_sha)
            .await?;
        let bundle = self.upload_bundle(&agent.id, &version.id, archive).await?;
        Ok(PreparedDeployOutcome {
            agent,
            version,
            bundle,
            channel,
            repo_note,
            commit_sha: commit_sha.map(str::to_string),
            workspace_enabled: match workspace {
                WorkspaceIntent::Preserve => None,
                WorkspaceIntent::Disable => Some(false),
                WorkspaceIntent::Enable => Some(true),
            },
        })
    }

    pub async fn activate_deploy(
        &self,
        prepared: PreparedDeployOutcome,
        environment: &str,
    ) -> Result<DeployOutcome> {
        let commit_sha = prepared.commit_sha.clone();
        let workspace_enabled = prepared.workspace_enabled;
        let deployment = self
            .create_deployment(
                &prepared.agent.id,
                &prepared.version.id,
                environment,
                commit_sha.as_deref(),
                workspace_enabled,
            )
            .await?;
        Ok(DeployOutcome {
            agent: prepared.agent,
            version: prepared.version,
            bundle: prepared.bundle,
            deployment,
            channel: prepared.channel,
            repo_note: prepared.repo_note,
        })
    }

    /// The full deploy flow: resolve agent (create or channel-reconcile),
    /// version, bundle, deployment.
    ///
    /// Carries no approval-route pre-check: that is a `curie` verb concern
    /// (`commands::prepare_deploy_with_commit_sha`); the platform API refuses an
    /// unbound declared route regardless.
    #[allow(clippy::too_many_arguments)] // one cohesive deploy call; a struct would not clarify it
    pub async fn deploy(
        &self,
        agent_name: &str,
        slack_channel: Option<&str>,
        version_label: &str,
        created_by: &str,
        environment: &str,
        archive: Vec<u8>,
        secrets: &std::collections::BTreeMap<String, String>,
        repo_full_name: Option<&str>,
        commit_sha: Option<&str>,
        workspace: WorkspaceIntent,
    ) -> Result<DeployOutcome> {
        let (agent, channel, repo_note) = self
            .resolve_agent(agent_name, slack_channel, repo_full_name)
            .await?;
        let prepared = self
            .prepare_deploy(
                agent,
                channel,
                repo_note,
                version_label,
                created_by,
                archive,
                secrets,
                commit_sha,
                workspace,
            )
            .await?;
        self.activate_deploy(prepared, environment).await
    }

    /// Resolve an agent identifier (its `name`, or its `id`) to the full record
    /// by listing agents and matching -- the same name-based resolution the
    /// deploy flow uses (`resolve_agent`), so the lifecycle verbs never grow a
    /// second resolution path. Errors when nothing matches; never creates.
    pub async fn find_agent(&self, identifier: &str) -> Result<Agent> {
        match_agent(self.list_agents().await?, identifier).map_err(anyhow::Error::new)
    }

    /// The observability query path's agent lookup (#1948): the same exact
    /// name-or-id match as [`Self::find_agent`], but the `/agents` GET is
    /// classified with the observability status semantics, so a 5xx stays
    /// transient, an auth failure keeps its credential fix, and only a genuine
    /// no-match reaches the caller's usage refusal.
    pub(crate) async fn find_agent_observability(&self, identifier: &str) -> Result<Agent> {
        let resp = self
            .send_request(
                self.http
                    .get(format!("{}/agents", self.base_url))
                    .header("X-API-Key", &self.api_key)
                    // The same request budget the observability reads carry:
                    // the client default is a connect timeout only, so a
                    // stalled-but-accepted connection must not hang the query
                    // indefinitely (#1948 review, round 4).
                    .timeout(std::time::Duration::from_secs(30)),
                "GET /agents",
            )
            .await?;
        let agents: Vec<Agent> = Self::expect_observability_ok(resp, "listing agents")
            .await?
            .json()
            .await
            .context("decoding agent list")?;
        match_agent(agents, identifier).map_err(anyhow::Error::new)
    }

    /// Flip the agent kill switch on: `POST /agents/{id}/kill` (no request body).
    pub async fn kill_agent(&self, agent_id: &str) -> Result<KillState> {
        let resp = self
            .send_request(
                self.http
                    .post(format!("{}/agents/{agent_id}/kill", self.base_url))
                    .header("X-API-Key", &self.api_key),
                "POST /agents/{id}/kill",
            )
            .await?;
        Self::expect_ok(resp, "killing the agent")
            .await?
            .json()
            .await
            .context("decoding kill state")
    }

    /// Flip the agent kill switch off: `POST /agents/{id}/resume` (no request body).
    pub async fn resume_agent(&self, agent_id: &str) -> Result<KillState> {
        let resp = self
            .send_request(
                self.http
                    .post(format!("{}/agents/{agent_id}/resume", self.base_url))
                    .header("X-API-Key", &self.api_key),
                "POST /agents/{id}/resume",
            )
            .await?;
        Self::expect_ok(resp, "resuming the agent")
            .await?
            .json()
            .await
            .context("decoding kill state")
    }

    /// Force a thread's sandbox to be released: `POST
    /// /agents/{id}/threads/{thread_key}/reset` (no request body, #737). The
    /// worker's next maintenance tick deletes the thread's claim and route, so
    /// its next message cold-creates a fresh sandbox. The thread key travels
    /// as one percent-encoded path segment (#3727): see `thread_reset_url`.
    pub async fn reset_thread(&self, agent_id: &str, thread_key: &str) -> Result<ThreadResetState> {
        let url = Self::thread_reset_url(&self.base_url, agent_id, thread_key)?;
        let resp = self
            .send_request(
                self.http.post(url).header("X-API-Key", &self.api_key),
                "POST /agents/{id}/threads/{thread_key}/reset",
            )
            .await?;
        Self::expect_ok(resp, "resetting the thread")
            .await?
            .json()
            .await
            .context("decoding thread reset state")
    }

    /// Poll whether a thread's forced reset is still outstanding: `GET
    /// /agents/{id}/threads/{thread_key}/reset` (#735). `requested` stays true
    /// from the POST until the worker's maintenance tick releases the sandbox,
    /// then flips to false -- so a caller can wait for the release to actually
    /// land (and the next message to be safe from adopting the pre-reset
    /// sandbox) before it acts. Mirrors the POST above, including its
    /// percent-encoded thread key segment (#3727).
    pub async fn thread_reset_state(
        &self,
        agent_id: &str,
        thread_key: &str,
    ) -> Result<ThreadResetState> {
        let url = Self::thread_reset_url(&self.base_url, agent_id, thread_key)?;
        let resp = self
            .send_request(
                self.http.get(url).header("X-API-Key", &self.api_key),
                "GET /agents/{id}/threads/{thread_key}/reset",
            )
            .await?;
        Self::expect_ok(resp, "polling the thread reset state")
            .await?
            .json()
            .await
            .context("decoding thread reset state")
    }

    /// Build `/agents/{agent_id}/threads/{thread_key}/reset` with the thread
    /// key as a single percent-encoded path segment (#3727). Stored thread
    /// keys already carry `%XX` escapes (`scoped_conversation_id` applies
    /// `quote(component, safe="")` to every component), and the platform API
    /// decodes escapes when it reads `thread_key` -- so the key must go
    /// through `path_segments_mut().push`, which encodes `%` as `%25` and `/`
    /// as `%2F` (the same pattern `control_schedule` uses below), never
    /// through string formatting. Sent raw, `github:curie-eng%2Fcurie:3698`
    /// would arrive as `github:curie-eng/curie:3698` and match no route,
    /// while `email:ops%40example.com:abc` would name a different thread than
    /// the operator asked for. Characters the URL parser passes through
    /// untouched (`:`, `.`, `@`, alphanumerics) keep today's wire form, so a
    /// plain `slack:...` key is sent exactly as before.
    fn thread_reset_url(base_url: &str, agent_id: &str, thread_key: &str) -> Result<reqwest::Url> {
        let mut url = reqwest::Url::parse(base_url)?;
        url.path_segments_mut()
            .map_err(|_| anyhow::anyhow!("api URL cannot hold path segments"))?
            .push("agents")
            .push(agent_id)
            .push("threads")
            .push(thread_key)
            .push("reset");
        Ok(url)
    }

    /// Read the agent budget: `GET /agents/{id}/budget`.
    pub async fn get_budget(&self, agent_id: &str) -> Result<BudgetConfig> {
        let resp = self
            .send_request(
                self.http
                    .get(format!("{}/agents/{agent_id}/budget", self.base_url))
                    .header("X-API-Key", &self.api_key),
                "GET /agents/{id}/budget",
            )
            .await?;
        Self::expect_ok(resp, "reading the budget")
            .await?
            .json()
            .await
            .context("decoding budget")
    }

    /// The platform's default budget, to show what a null limit means. It is only
    /// for display, so an API that cannot answer reads as "not known".
    pub async fn default_budget(&self) -> DefaultBudget {
        let answer = async {
            let request = self.http.get(format!("{}/config", self.base_url));
            let resp = self.send_request(request, "GET /config").await?;
            let resp = Self::expect_ok(resp, "reading the platform defaults").await?;
            resp.json().await.context("decoding the platform defaults")
        };
        answer.await.unwrap_or_default()
    }

    /// Change only the given limits: `PATCH /agents/{id}/budget`. `None` when the
    /// API is from before this route, which answers 405 and changes nothing.
    pub async fn change_budget(
        &self,
        agent_id: &str,
        change: &BudgetChange,
    ) -> Result<Option<BudgetConfig>> {
        let resp = self
            .send_request(
                self.http
                    .patch(format!("{}/agents/{agent_id}/budget", self.base_url))
                    .header("X-API-Key", &self.api_key)
                    .json::<BudgetChange>(change),
                "PATCH /agents/{id}/budget",
            )
            .await?;
        if resp.status() == reqwest::StatusCode::METHOD_NOT_ALLOWED {
            return Ok(None);
        }
        Self::expect_ok(resp, "updating the budget")
            .await?
            .json()
            .await
            .map(Some)
            .context("decoding budget")
    }

    /// Set the agent budget: `PUT /agents/{id}/budget` with a `BudgetConfig` body.
    pub async fn set_budget(&self, agent_id: &str, budget: &BudgetConfig) -> Result<BudgetConfig> {
        let resp = self
            .send_request(
                self.http
                    .put(format!("{}/agents/{agent_id}/budget", self.base_url))
                    .header("X-API-Key", &self.api_key)
                    .json::<BudgetConfig>(budget),
                "PUT /agents/{id}/budget",
            )
            .await?;
        Self::expect_ok(resp, "updating the budget")
            .await?
            .json()
            .await
            .context("decoding budget")
    }

    /// List an agent's immutable versions, ascending by `created_at` (oldest
    /// first): `GET /agents/{id}/versions`. `commands::versions` reverses
    /// this to newest-first before display/JSON output.
    /// Ask the API to render a version's declared connectors.
    ///
    /// `release`/`namespace`/`app_name` are install-time facts the API does not
    /// know -- they live with whoever ran `cluster up` -- so the caller supplies
    /// them and the API stays a pure function.
    /// Resolve a named target by POSTing the `deploy.yaml` TEXT.
    ///
    /// The CLI deliberately does not parse this file. One parser means the CLI
    /// and the validator cannot disagree about where a deploy lands, and it
    /// keeps a YAML crate out of this binary -- serde_yaml is deprecated and
    /// its half-dozen forks have no clear successor to depend on (ADR-0089).
    pub async fn resolve_deploy_target(
        &self,
        content: &str,
        target: &str,
    ) -> Result<ResolvedTarget> {
        let resp = self
            .send_request(
                self.http
                    .post(format!("{}/deploy-targets/resolve", self.base_url))
                    .header("X-API-Key", &self.api_key)
                    .json::<ResolveTargetRequest>(&ResolveTargetRequest {
                        content: content.to_string(),
                        target: target.to_string(),
                    }),
                "resolving the deploy target",
            )
            .await?;
        let status = resp.status();
        if let Some(refusal) = redirect_refusal(status, resp.headers()) {
            anyhow::bail!("resolving target `{target}` failed: {refusal}");
        }
        let body = resp.text().await.unwrap_or_default();
        if is_unrouted(status, &body) {
            anyhow::bail!(
                "this platform release has no deploy-target resolver, so `--target` cannot \
                 work against it. The API predates ADR-0089. Upgrade the release, or drop \
                 `--target` and pass `--agent`/`--env`/`--slack-channel` directly."
            );
        }
        if status == reqwest::StatusCode::BAD_REQUEST {
            let detail = serde_json::from_str::<serde_json::Value>(&body)
                .ok()
                .and_then(|value| value["detail"].as_str().map(str::to_string));
            if let Some(detail) = detail.filter(|detail| {
                detail
                    .split_once(':')
                    .is_some_and(|(code, _)| code == "deploy.placeholder_channel")
            }) {
                return Err(crate::exit::CliError::usage(format!(
                    "resolving target `{target}` failed: {detail}"
                ))
                .with_fix(
                    "replace the target's slack_channel with a real Slack channel ID, or remove \
                     slack_channel from deploy.yaml",
                )
                .into());
            }
        }
        if !status.is_success() {
            anyhow::bail!("resolving target `{target}` failed with {status}: {body}");
        }
        serde_json::from_str(&body).context("decoding the resolved deploy target")
    }

    /// Every target a `deploy.yaml` declares, dev before prod.
    ///
    /// The file CONTENT goes to the API rather than being parsed here, for the
    /// same reason `resolve_deploy_target` does: ADR-0089 keeps exactly one
    /// parser for this format, and a second in Rust could disagree with it
    /// about where a deploy lands.
    pub async fn list_deploy_targets(&self, content: &str) -> Result<ListedTargets> {
        let resp = self
            .send_request(
                self.http
                    .post(format!("{}/deploy-targets/list", self.base_url))
                    .header("X-API-Key", &self.api_key)
                    .json::<ResolveTargetRequest>(&ResolveTargetRequest {
                        content: content.to_string(),
                        target: String::new(),
                    }),
                "listing the deploy targets",
            )
            .await?;
        let status = resp.status();
        if let Some(refusal) = redirect_refusal(status, resp.headers()) {
            anyhow::bail!("listing the deploy targets failed: {refusal}");
        }
        let body = resp.text().await.unwrap_or_default();
        // Same skew guard as `resolve_deploy_target`: a platform predating this
        // endpoint answers with FastAPI's bare 404 body, which is otherwise
        // indistinguishable from a real error and sends an operator hunting.
        if is_unrouted(status, &body) {
            anyhow::bail!(
                "this platform release cannot list deploy targets, so onboarding every \
                 target at once will not work against it. Upgrade the release, or deploy \
                 each target with `cluster deploy --target <name>`."
            );
        }
        if !status.is_success() {
            anyhow::bail!("listing the deploy targets failed ({status}): {body}");
        }
        serde_json::from_str(&body).context("decoding the deploy target list")
    }

    /// Ask the API whether this repository's pushes still route (#1221).
    ///
    /// ADVISORY, and deliberately incapable of failing a deploy: binding an
    /// agent to a repository already succeeded by the time this is called, so
    /// an error here would report failure for work that landed. Every
    /// non-success -- an older platform with no such route, a 500, a body that
    /// does not decode -- returns `Ok(None)`, meaning "no answer", which the
    /// caller renders as no output at all.
    ///
    /// The `deploy.yaml` text goes over the wire unparsed for the same reason
    /// `resolve_deploy_target` sends it: ADR-0089 keeps exactly one parser for
    /// this format, and the resolver rule the answer depends on is the
    /// platform's, not a copy of it living here.
    ///
    /// This is the ONE call with a per-request deadline, and it is set here
    /// rather than on the shared client on purpose. `ApiClient::new` bounds
    /// only `connect_timeout`, so a peer that accepts the TCP connection and
    /// then stalls before sending headers leaves the caller waiting forever --
    /// and because this runs AFTER the deploy has already landed, that
    /// unbounded wait turns a successful deploy into an apparent hang, which is
    /// exactly the failure this check promises never to cause. A GLOBAL timeout
    /// is the wrong fix: bundle upload, deploy activation, and the streaming
    /// reads legitimately run longer than any bound this call wants, and
    /// capping them would break work that must not be interrupted. 10s is far
    /// past a healthy answer and far short of an operator's patience; expiry
    /// lands in the non-success path below as `Ok(None)` -- a timeout is "no
    /// answer", indistinguishable from a 500, and prints nothing.
    pub async fn check_git_flow_routing(
        &self,
        repo_full_name: &str,
        content: Option<&str>,
    ) -> Result<Option<RoutingCheck>> {
        let sent = self
            .send_request(
                self.http
                    .post(format!("{}/git-flow/routing-check", self.base_url))
                    .header("X-API-Key", &self.api_key)
                    .json::<RoutingCheckRequest>(&RoutingCheckRequest {
                        content: content.map(str::to_string),
                        repo_full_name: repo_full_name.to_string(),
                    })
                    .timeout(std::time::Duration::from_secs(10)),
                "checking git-flow routing",
            )
            .await;
        // A send that never completed -- the 10s deadline above, or an
        // unreachable API -- is "no answer" like any other, so it is absorbed
        // here rather than bubbled with `?`. Propagating would make the
        // function's advisory contract depend on every caller remembering to
        // discard the error.
        let Ok(resp) = sent else {
            return Ok(None);
        };
        let status = resp.status();
        let body = resp.text().await.unwrap_or_default();
        // A platform predating this endpoint answers FastAPI's bare 404. That is
        // skew, not a fault: an operator on an older release is not doing
        // anything wrong and must not be told to upgrade by an advisory check.
        if is_unrouted(status, &body) || !status.is_success() {
            return Ok(None);
        }
        Ok(serde_json::from_str(&body).ok())
    }

    pub async fn version_connectors(
        &self,
        agent_id: &str,
        version_id: &str,
        release: &str,
        namespace: &str,
        app_name: &str,
    ) -> Result<ConnectorManifests> {
        let resp = self
            .send_request(
                self.http
                    .get(format!(
                        "{}/agents/{agent_id}/versions/{version_id}/connectors",
                        self.base_url
                    ))
                    .query(&[
                        ("release", release),
                        ("namespace", namespace),
                        ("app_name", app_name),
                    ])
                    .header("X-API-Key", &self.api_key),
                "GET /agents/{id}/versions/{vid}/connectors",
            )
            .await?;
        Self::expect_ok(resp, "rendering declared connectors")
            .await?
            .json()
            .await
            .context("decoding connector manifests")
    }

    /// Read-only authentication probe of every recorded forge credential
    /// (`GET /forges/credentials/health`, #4630). The request is bounded by
    /// `timeout`; the response carries no credential bytes.
    pub async fn forge_credential_health(
        &self,
        timeout: std::time::Duration,
    ) -> Result<ForgeCredentialHealthReport> {
        let resp = self
            .send_request(
                self.http
                    .get(format!("{}/forges/credentials/health", self.base_url))
                    .header("X-API-Key", &self.api_key)
                    .timeout(timeout),
                "GET /forges/credentials/health",
            )
            .await?;
        Self::expect_ok(resp, "reading forge credential health")
            .await?
            .json()
            .await
            .context("decoding forge credential health")
    }

    pub async fn list_versions(&self, agent_id: &str) -> Result<Vec<Version>> {
        let resp = self
            .send_request(
                self.http
                    .get(format!("{}/agents/{agent_id}/versions", self.base_url))
                    .header("X-API-Key", &self.api_key),
                "GET /agents/{id}/versions",
            )
            .await?;
        Self::expect_ok(resp, "listing versions")
            .await?
            .json()
            .await
            .context("decoding version list")
    }

    /// Cron hooks on in-force deployments: `GET /schedules`.
    pub async fn list_schedules(&self, agent: Option<&str>) -> Result<ScheduleList> {
        let mut request = self
            .http
            .get(format!("{}/schedules", self.base_url))
            .header("X-API-Key", &self.api_key);
        if let Some(agent) = agent {
            request = request.query(&[("agent", agent)]);
        }
        let resp = self.send_request(request, "GET /schedules").await?;
        Self::expect_ok(resp, "listing schedules")
            .await?
            .json()
            .await
            .context("decoding schedule list")
    }

    pub async fn control_schedule(
        &self,
        agent: &str,
        name: &str,
        pause: bool,
    ) -> Result<ScheduleControl> {
        let action = if pause { "pause" } else { "resume" };
        let mut url = reqwest::Url::parse(&format!("{}/schedules", self.base_url))?;
        url.path_segments_mut()
            .map_err(|_| anyhow::anyhow!("schedule URL cannot hold path segments"))?
            .push(agent)
            .push(name)
            .push(action);
        let request = self.http.post(url).header("X-API-Key", &self.api_key);
        let response = self
            .send_request(request, "POST /schedules control")
            .await?;
        Self::expect_ok(response, "changing schedule control")
            .await?
            .json()
            .await
            .context("decoding schedule control")
    }

    /// Start a hook now: `POST /agents/{agent}/hooks/{name}/fire`.
    pub async fn fire_hook(&self, agent: &str, name: &str) -> Result<HookFireRecord> {
        let url =
            reqwest::Url::parse(&format!("{}{}", self.base_url, hook_fire_path(agent, name)))?;
        let resp = self
            .send_request(
                self.http.post(url).header("X-API-Key", &self.api_key),
                "POST /agents/{agent}/hooks/{name}/fire",
            )
            .await?;
        Self::expect_ok(resp, "firing hook")
            .await?
            .json()
            .await
            .context("decoding hook fire")
    }

    /// Read one hook run: `GET /agents/{agent}/hooks/{name}/runs/{id}`.
    pub async fn get_hook_run(
        &self,
        agent: &str,
        name: &str,
        run_id: &str,
    ) -> Result<HookFireRecord> {
        let url = reqwest::Url::parse(&format!(
            "{}{}",
            self.base_url,
            hook_run_path(agent, name, run_id)
        ))?;
        let resp = self
            .send_request(
                self.http.get(url).header("X-API-Key", &self.api_key),
                "GET /agents/{agent}/hooks/{name}/runs/{id}",
            )
            .await?;
        Self::expect_ok(resp, "reading hook run")
            .await?
            .json()
            .await
            .context("decoding hook run")
    }

    /// Read canonical fact candidates from agent or channel memory state.
    pub async fn list_memory_facts(
        &self,
        agent_id: &str,
        channel: Option<(&str, &str)>,
    ) -> Result<Vec<StateEntry>> {
        let url = memory_state_url(&self.base_url, agent_id, channel, None)?;
        let response = self
            .send_request(
                self.http.get(url).header("X-API-Key", &self.api_key),
                "GET memory state namespace",
            )
            .await?;
        Self::expect_ok(response, "listing memory facts")
            .await?
            .json()
            .await
            .context("decoding memory fact state rows")
    }

    /// Read the current selected row before a versioned fact deletion.
    pub async fn get_memory_fact(
        &self,
        agent_id: &str,
        channel: Option<(&str, &str)>,
        id: &str,
    ) -> Result<StateEntry> {
        let url = memory_state_url(&self.base_url, agent_id, channel, Some(id))?;
        let response = self
            .send_request(
                self.http.get(url).header("X-API-Key", &self.api_key),
                "GET memory state fact",
            )
            .await?;
        Self::expect_ok(response, "reading memory fact")
            .await?
            .json()
            .await
            .context("decoding memory fact state row")
    }

    /// Delete exactly the selected row version. A conflict is returned without
    /// retrying or falling back to an unversioned deletion.
    pub async fn delete_memory_fact(
        &self,
        agent_id: &str,
        channel: Option<(&str, &str)>,
        id: &str,
        version: u64,
    ) -> Result<()> {
        let url = memory_state_url(&self.base_url, agent_id, channel, Some(id))?;
        let response = self
            .send_request(
                self.http
                    .delete(url)
                    .query(&[("expected_version", version)])
                    .header("X-API-Key", &self.api_key),
                "DELETE memory state fact",
            )
            .await?;
        Self::expect_ok(response, "deleting memory fact").await?;
        Ok(())
    }

    /// List an agent's learned memory, oldest first: `GET /agents/{id}/memory`.
    pub async fn list_memory(&self, agent_id: &str) -> Result<Vec<MemoryEntry>> {
        let resp = self
            .send_request(
                self.http
                    .get(format!("{}/agents/{agent_id}/memory", self.base_url))
                    .header("X-API-Key", &self.api_key),
                "GET /agents/{id}/memory",
            )
            .await?;
        Self::expect_ok(resp, "listing memory")
            .await?
            .json()
            .await
            .context("decoding memory list")
    }

    /// List an agent's learned rules: `GET /agents/{id}/memory/rules`,
    /// validated against its API shape.
    pub async fn list_memory_rules(
        &self,
        agent_id: &str,
        state: Option<&str>,
        scope_kind: Option<&str>,
        scope_key: Option<&str>,
    ) -> Result<MemoryRules> {
        let mut query: Vec<(&str, &str)> = Vec::new();
        if let Some(state) = state {
            query.push(("state", state));
        }
        if let Some(scope_kind) = scope_kind {
            query.push(("scope_kind", scope_kind));
        }
        if let Some(scope_key) = scope_key {
            query.push(("scope_key", scope_key));
        }
        let response = self
            .send_request(
                self.http
                    .get(format!("{}/agents/{agent_id}/memory/rules", self.base_url))
                    .query(&query)
                    .header("X-API-Key", &self.api_key),
                "GET /agents/{id}/memory/rules",
            )
            .await?;
        let status = response.status();
        if !status.is_success() {
            let body = if status.is_redirection() {
                String::new()
            } else {
                response.text().await.unwrap_or_default()
            };
            return Err(memory_rules_refusal(
                "GET /agents/{id}/memory/rules",
                status,
                &body,
            ));
        }
        let body = response
            .json::<serde_json::Value>()
            .await
            .context("decoding the learned rule list")?;
        parse_memory_rules(body)
    }

    /// Append an operator-authored memory record: `POST /agents/{id}/memory`.
    pub async fn create_memory(&self, agent_id: &str, content: &str) -> Result<MemoryEntry> {
        let resp = self
            .send_request(
                self.http
                    .post(format!("{}/agents/{agent_id}/memory", self.base_url))
                    .header("X-API-Key", &self.api_key)
                    .json::<MemoryEntryCreate>(&MemoryEntryCreate {
                        content: content.to_string(),
                    }),
                "POST /agents/{id}/memory",
            )
            .await?;
        Self::expect_ok(resp, "creating memory")
            .await?
            .json()
            .await
            .context("decoding created memory entry")
    }

    /// The agent's effective memory guidance: `GET /agents/{id}/memory/guidance`.
    pub async fn get_memory_guidance(&self, agent_id: &str) -> Result<MemoryGuidance> {
        let resp = self
            .send_request(
                self.http
                    .get(format!(
                        "{}/agents/{agent_id}/memory/guidance",
                        self.base_url
                    ))
                    .header("X-API-Key", &self.api_key),
                "GET /agents/{id}/memory/guidance",
            )
            .await?;
        Self::expect_ok(resp, "reading memory guidance")
            .await?
            .json()
            .await
            .context("decoding memory guidance")
    }

    /// Store operator memory guidance: `PUT /agents/{id}/memory/guidance`.
    /// Returns the effective guidance as the API stored it.
    pub async fn put_memory_guidance(&self, agent_id: &str, text: &str) -> Result<MemoryGuidance> {
        let resp = self
            .send_request(
                self.http
                    .put(format!(
                        "{}/agents/{agent_id}/memory/guidance",
                        self.base_url
                    ))
                    .header("X-API-Key", &self.api_key)
                    .json::<MemoryGuidanceIn>(&MemoryGuidanceIn {
                        text: text.to_string(),
                    }),
                "PUT /agents/{id}/memory/guidance",
            )
            .await?;
        Self::expect_ok(resp, "storing memory guidance")
            .await?
            .json()
            .await
            .context("decoding stored memory guidance")
    }

    /// Remove operator memory guidance: `DELETE /agents/{id}/memory/guidance`.
    pub async fn delete_memory_guidance(&self, agent_id: &str) -> Result<()> {
        let resp = self
            .send_request(
                self.http
                    .delete(format!(
                        "{}/agents/{agent_id}/memory/guidance",
                        self.base_url
                    ))
                    .header("X-API-Key", &self.api_key),
                "DELETE /agents/{id}/memory/guidance",
            )
            .await?;
        Self::expect_ok(resp, "removing memory guidance").await?;
        Ok(())
    }

    /// The server's max page for `GET /work-items` (`limit` maximum 200 in
    /// `apps/api/openapi.json`), requested explicitly so a truncated answer is
    /// the API's `truncated` flag, never a silent default page.
    pub const WORK_ITEMS_LIST_LIMIT: u32 = 200;

    /// Factory work item outcomes: `GET /work-items` (#2577). The API derives
    /// `state` and `actionable_cause`; this client only carries them.
    pub async fn list_work_items(
        &self,
        agent_id: Option<&str>,
        limit: u32,
    ) -> Result<WorkItemList> {
        let mut query: Vec<(&str, String)> = vec![("limit", limit.to_string())];
        if let Some(agent_id) = agent_id {
            query.push(("agent_id", agent_id.to_string()));
        }
        let resp = self
            .send_request(
                self.http
                    .get(format!("{}/work-items", self.base_url))
                    .header("X-API-Key", &self.api_key)
                    .query(&query)
                    .timeout(std::time::Duration::from_secs(30)),
                "GET /work-items",
            )
            .await?;
        Self::expect_work_items_ok(resp, "listing work items", "agent not found")
            .await?
            .json()
            .await
            .context("decoding work items")
    }

    /// One factory work item outcome: `GET /work-items/{id}` (#2577), with
    /// live CI for the published head. `agent_id` scopes the lookup, so an id
    /// from another agent answers 404.
    pub async fn get_work_item(
        &self,
        work_item_id: &str,
        agent_id: Option<&str>,
    ) -> Result<WorkItemOutcome> {
        let query: Vec<(&str, &str)> = agent_id.map(|id| ("agent_id", id)).into_iter().collect();
        let resp = self
            .send_request(
                self.http
                    .get(format!("{}/work-items/{work_item_id}", self.base_url))
                    .header("X-API-Key", &self.api_key)
                    .query(&query)
                    .timeout(std::time::Duration::from_secs(30)),
                "GET /work-items/{id}",
            )
            .await?;
        Self::expect_work_items_ok(resp, "reading the work item", "work item not found")
            .await?
            .json()
            .await
            .context("decoding the work item")
    }

    /// Operator retry of a failed work item: `POST /work-items/{id}/retry`
    /// (#5431). The API owns every refusal; this client names the API `code`
    /// and `message` and adds a fix per code.
    pub async fn retry_work_item(
        &self,
        work_item_id: &str,
        body: &WorkItemRetryRequest,
    ) -> Result<WorkItemRetry> {
        let resp = self
            .send_request(
                self.http
                    .post(format!("{}/work-items/{work_item_id}/retry", self.base_url))
                    .header("X-API-Key", &self.api_key)
                    .json::<WorkItemRetryRequest>(body)
                    .timeout(std::time::Duration::from_secs(60)),
                "POST /work-items/{id}/retry",
            )
            .await?;
        use reqwest::StatusCode;
        let status = resp.status();
        let error = match status {
            StatusCode::OK => {
                return resp
                    .json()
                    .await
                    .context("decoding the work item retry answer")
            }
            StatusCode::CONFLICT | StatusCode::NOT_FOUND => {
                let text = resp.text().await.unwrap_or_default();
                work_item_retry_refusal(status, &text)
            }
            StatusCode::INTERNAL_SERVER_ERROR
            | StatusCode::BAD_GATEWAY
            | StatusCode::SERVICE_UNAVAILABLE
            | StatusCode::GATEWAY_TIMEOUT => {
                crate::exit::CliError::transient(format!("work item retry failed with {status}"))
                    .with_fix("retry the same command with the same --request-id; a replay is safe")
            }
            StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN => {
                crate::exit::CliError::failure(format!("work item retry failed with {status}"))
                    .with_fix("verify --api-key or CURIE_API_KEY matches the selected platform API")
            }
            StatusCode::BAD_REQUEST | StatusCode::UNPROCESSABLE_ENTITY => {
                let text = resp.text().await.unwrap_or_default();
                crate::exit::CliError::usage(format!(
                    "work item retry rejected with {status}: {}",
                    text.trim()
                ))
                .with_fix(
                    "pass --request-id as a UUID, --expected-version as a positive integer and \
                     --reason as 1 to 500 characters",
                )
            }
            _ => return Err(Self::expect_ok(resp, "work item retry").await.unwrap_err()),
        };
        Err(anyhow::Error::from(error))
    }

    /// Status classes for the work item reads (ADR 0021/0041): 404 is a
    /// failure (exit 1), 5xx transient (exit 3), 401/403 a failure carrying the
    /// API key fix, 400/422 usage (exit 2). Bodies are not echoed on auth
    /// failures so nothing credential-shaped reaches the terminal.
    async fn expect_work_items_ok(
        resp: reqwest::Response,
        what: &str,
        not_found: &str,
    ) -> Result<reqwest::Response> {
        use reqwest::StatusCode;
        let status = resp.status();
        let error = match status {
            StatusCode::NOT_FOUND => crate::exit::CliError::failure(format!("{what}: {not_found}"))
                .with_fix("run `work-items` without an id to list the known work items"),
            StatusCode::INTERNAL_SERVER_ERROR
            | StatusCode::BAD_GATEWAY
            | StatusCode::SERVICE_UNAVAILABLE
            | StatusCode::GATEWAY_TIMEOUT => {
                crate::exit::CliError::transient(format!("{what} failed with {status}"))
            }
            StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN => {
                crate::exit::CliError::failure(format!("{what} failed with {status}"))
                    .with_fix("verify --api-key or CURIE_API_KEY matches the selected platform API")
            }
            StatusCode::BAD_REQUEST | StatusCode::UNPROCESSABLE_ENTITY => {
                let body = resp.text().await.unwrap_or_default();
                crate::exit::CliError::usage(format!(
                    "{what} failed with {status}: {}",
                    body.trim()
                ))
                .with_fix("pass a work item id and --agent as UUIDs or a known agent name")
            }
            _ => return Self::expect_ok(resp, what).await,
        };
        Err(anyhow::Error::from(error))
    }

    /// The server's max page for `GET /actions` (`limit` is clamped to 200 by
    /// the route), requested explicitly so a full page reads as truncated.
    pub const ACTIONS_LIST_LIMIT: usize = 200;

    // @spec ACTION-EXECUTOR-23
    /// Ledger actions: `GET /actions[?agent_id=..][&conversation_id=..]&limit=..`,
    /// on the platform key.
    /// The API answers oldest first, so a full page is the oldest actions.
    pub async fn list_actions(
        &self,
        agent_id: Option<&str>,
        conversation_id: Option<&str>,
    ) -> Result<Vec<ActionRecord>> {
        let limit = Self::ACTIONS_LIST_LIMIT.to_string();
        let mut query: Vec<(&str, &str)> = Vec::new();
        if let Some(agent_id) = agent_id {
            query.push(("agent_id", agent_id));
        }
        if let Some(conversation_id) = conversation_id {
            query.push(("conversation_id", conversation_id));
        }
        query.push(("limit", limit.as_str()));
        let resp = self
            .send_request(
                self.http
                    .get(format!("{}/actions", self.base_url))
                    .header("X-API-Key", &self.api_key)
                    .query(&query),
                "GET /actions",
            )
            .await?;
        Self::expect_actions_ok(resp, "listing actions")
            .await?
            .json()
            .await
            .context("decoding actions")
    }

    // @spec ACTION-EXECUTOR-23
    /// One ledger action: `GET /actions/{id}`, on the platform key.
    pub async fn get_action(&self, action_id: &str) -> Result<ActionRecord> {
        let resp = self
            .send_request(
                self.http
                    .get(format!("{}/actions/{action_id}", self.base_url))
                    .header("X-API-Key", &self.api_key),
                "GET /actions/{id}",
            )
            .await?;
        Self::expect_actions_ok(resp, "reading the action")
            .await?
            .json()
            .await
            .context("decoding the action")
    }

    // @spec ACTION-EXECUTOR-23 @spec ACTION-EXECUTOR-3
    /// Ask for an undo: `POST /actions/{id}/undo`. The ruling is authenticated
    /// by the ADR-0106 principal alone (the route is deliberately not on the
    /// platform key), and the body is `{}`: the actor is the principal, never
    /// a claim in the body, and the platform observes the live state itself.
    pub async fn undo_action(
        &self,
        action_id: &str,
        principal_token: &str,
    ) -> Result<ActionUndoReceipt> {
        let resp = self
            .send_request(
                self.http
                    .post(format!("{}/actions/{action_id}/undo", self.base_url))
                    .header("X-Curie-Approval-Principal", principal_token)
                    .json::<ActionUndo>(&ActionUndo {}),
                "POST /actions/{id}/undo",
            )
            .await?;
        Self::expect_actions_ok(resp, "undo refused")
            .await?
            .json()
            .await
            .context("decoding the undo ruling")
    }

    // @spec ACTION-EXECUTOR-23 @spec ACTION-EXECUTOR-18
    /// The receipt: `GET /action-executions/{id}`, on the platform key.
    pub async fn get_action_execution(&self, execution_id: &str) -> Result<ActionExecution> {
        let resp = self
            .send_request(
                self.http
                    .get(format!(
                        "{}/action-executions/{execution_id}",
                        self.base_url
                    ))
                    .header("X-API-Key", &self.api_key),
                "GET /action-executions/{id}",
            )
            .await?;
        Self::expect_actions_ok(resp, "reading the execution")
            .await?
            .json()
            .await
            .context("decoding the execution")
    }

    // @spec ACTION-EXECUTOR-23
    /// ADR-0021 status classes for the action routes. A refusal's `detail` is
    /// the API's stated reason and is carried verbatim, because the reason
    /// (a restore in flight, an unauthorized principal, a missing record) is
    /// the whole answer to the operator: 401/403/404/409 are failures (exit
    /// 1), 400/422 usage (exit 2), 5xx transient (exit 3). An unrouted 404
    /// still reads as a platform older than this CLI.
    async fn expect_actions_ok(resp: reqwest::Response, what: &str) -> Result<reqwest::Response> {
        use crate::exit::CliError;
        use reqwest::StatusCode;
        let status = resp.status();
        if status.is_success() || status.is_redirection() {
            return Self::expect_ok(resp, what).await;
        }
        let body = resp.text().await.unwrap_or_default();
        if is_unrouted(status, &body) {
            bail!(
                "{what} failed: this platform release does not have that endpoint, so it is \
                 older than this CLI. Upgrade the release, or use a CLI matching it."
            );
        }
        let reason = api_detail_reason(&body).unwrap_or_else(|| status.to_string());
        let message = format!("{what}: {reason}");
        let error = match status {
            StatusCode::NOT_FOUND => CliError::failure(message)
                .with_fix("check the id with `actions list`; an undo's execution id is printed by `actions undo`"),
            StatusCode::UNAUTHORIZED => CliError::failure(message).with_fix(
                "verify --api-key or CURIE_API_KEY, and for undo CURIE_APPROVAL_PRINCIPAL_TOKEN, \
                 match the selected platform API",
            ),
            StatusCode::FORBIDDEN | StatusCode::CONFLICT => CliError::failure(message),
            StatusCode::BAD_REQUEST | StatusCode::UNPROCESSABLE_ENTITY => {
                CliError::usage(message).with_fix("pass the action or execution id as a UUID")
            }
            // A disabled executor is a configuration refusal, not an outage:
            // retrying cannot change the answer, only the operator can.
            StatusCode::SERVICE_UNAVAILABLE if reason == ACTION_EXECUTOR_DISABLED_REASON => {
                CliError::failure(message).with_fix(
                    "enable the action executor: set the chart value actionExecutor.enabled=true \
                     on the release (cluster), or CURIE_ACTION_EXECUTOR_ENABLED=true for the API \
                     and worker (local), then ask for the undo again",
                )
            }
            s if s.is_server_error() => CliError::transient(message),
            _ => CliError::failure(message),
        };
        Err(anyhow::Error::from(error))
    }

    // @spec AUTOMATED-REMEDIATION-3
    /// The current policy generation of a hook:
    /// `GET /agents/{agent_id}/hooks/{hook}/remediation-policy`, on the
    /// platform key. Reads need no principal.
    pub async fn get_remediation_policy(
        &self,
        agent_id: &str,
        hook: &str,
    ) -> Result<RemediationPolicyGeneration> {
        let resp = self
            .send_request(
                self.http
                    .get(format!(
                        "{}/agents/{agent_id}/hooks/{hook}/remediation-policy",
                        self.base_url
                    ))
                    .header("X-API-Key", &self.api_key),
                "GET /agents/{id}/hooks/{hook}/remediation-policy",
            )
            .await?;
        Self::expect_remediation_policy_ok(resp, "reading the remediation policy")
            .await?
            .json()
            .await
            .context("decoding the remediation policy")
    }

    // @spec AUTOMATED-REMEDIATION-2 @spec AUTOMATED-REMEDIATION-3
    /// Bind or replace a hook's policy: `PUT .../remediation-policy` with the
    /// CAS pair and the document, on the platform key, the operator principal
    /// and the ADR 0231 remediation authority.
    pub async fn put_remediation_policy(
        &self,
        agent_id: &str,
        hook: &str,
        body: &RemediationPolicyWrite,
        principal_token: &str,
        authority: &str,
    ) -> Result<RemediationPolicyGeneration> {
        let resp = self
            .send_request(
                self.http
                    .put(format!(
                        "{}/agents/{agent_id}/hooks/{hook}/remediation-policy",
                        self.base_url
                    ))
                    .header("X-API-Key", &self.api_key)
                    .header("X-Curie-Approval-Principal", principal_token)
                    .header(REMEDIATION_AUTHORITY_HEADER, authority)
                    .json::<RemediationPolicyWrite>(body),
                "PUT /agents/{id}/hooks/{hook}/remediation-policy",
            )
            .await?;
        Self::expect_remediation_policy_ok(resp, "the remediation policy write was refused")
            .await?
            .json()
            .await
            .context("decoding the remediation policy")
    }

    // @spec AUTOMATED-REMEDIATION-2 @spec AUTOMATED-REMEDIATION-3
    /// Arm the current policy: `POST .../remediation-policy/arm`, which also
    /// needs the ADR 0231 remediation authority.
    pub async fn arm_remediation_policy(
        &self,
        agent_id: &str,
        hook: &str,
        body: &RemediationPolicyMutation,
        principal_token: &str,
        authority: &str,
    ) -> Result<RemediationPolicyGeneration> {
        let resp = self
            .send_request(
                self.http
                    .post(format!(
                        "{}/agents/{agent_id}/hooks/{hook}/remediation-policy/arm",
                        self.base_url
                    ))
                    .header("X-API-Key", &self.api_key)
                    .header("X-Curie-Approval-Principal", principal_token)
                    .header(REMEDIATION_AUTHORITY_HEADER, authority)
                    .json::<RemediationPolicyMutation>(body),
                "POST /agents/{id}/hooks/{hook}/remediation-policy/arm",
            )
            .await?;
        Self::expect_remediation_policy_ok(resp, "arming the remediation policy was refused")
            .await?
            .json()
            .await
            .context("decoding the remediation policy")
    }

    // @spec AUTOMATED-REMEDIATION-2 @spec AUTOMATED-REMEDIATION-3
    /// Disarm the current policy: `POST .../remediation-policy/disarm`.
    pub async fn disarm_remediation_policy(
        &self,
        agent_id: &str,
        hook: &str,
        body: &RemediationPolicyMutation,
        principal_token: &str,
    ) -> Result<RemediationPolicyGeneration> {
        let resp = self
            .send_request(
                self.http
                    .post(format!(
                        "{}/agents/{agent_id}/hooks/{hook}/remediation-policy/disarm",
                        self.base_url
                    ))
                    .header("X-API-Key", &self.api_key)
                    .header("X-Curie-Approval-Principal", principal_token)
                    .json::<RemediationPolicyMutation>(body),
                "POST /agents/{id}/hooks/{hook}/remediation-policy/disarm",
            )
            .await?;
        Self::expect_remediation_policy_ok(resp, "disarming the remediation policy was refused")
            .await?
            .json()
            .await
            .context("decoding the remediation policy")
    }

    // @spec AUTOMATED-REMEDIATION-2 @spec AUTOMATED-REMEDIATION-3
    /// Remove the policy: `DELETE .../remediation-policy` with the CAS pair in
    /// the query, as the route reads it. The answer is the new, inactive
    /// generation.
    pub async fn remove_remediation_policy(
        &self,
        agent_id: &str,
        hook: &str,
        cas: &RemediationPolicyMutation,
        principal_token: &str,
    ) -> Result<RemediationPolicyGeneration> {
        let resp = self
            .send_request(
                self.http
                    .delete(format!(
                        "{}/agents/{agent_id}/hooks/{hook}/remediation-policy",
                        self.base_url
                    ))
                    .header("X-API-Key", &self.api_key)
                    .header("X-Curie-Approval-Principal", principal_token)
                    .query(&[
                        ("expected_generation", cas.expected_generation.as_str()),
                        ("operation_id", cas.operation_id.as_str()),
                    ]),
                "DELETE /agents/{id}/hooks/{hook}/remediation-policy",
            )
            .await?;
        Self::expect_remediation_policy_ok(resp, "removing the remediation policy was refused")
            .await?
            .json()
            .await
            .context("decoding the remediation policy")
    }

    // @spec AUTOMATED-REMEDIATION-11
    /// Close an open circuit breaker:
    /// `POST .../remediation-policy/breakers/{breaker_id}/close` with the
    /// operator's reason, on the platform key and the operator principal.
    pub async fn close_remediation_breaker(
        &self,
        agent_id: &str,
        hook: &str,
        breaker_id: &str,
        body: &RemediationBreakerClose,
        principal_token: &str,
    ) -> Result<RemediationBreaker> {
        let resp = self
            .send_request(
                self.http
                    .post(format!(
                        "{}/agents/{agent_id}/hooks/{hook}/remediation-policy/breakers/{breaker_id}/close",
                        self.base_url
                    ))
                    .header("X-API-Key", &self.api_key)
                    .header("X-Curie-Approval-Principal", principal_token)
                    .json::<RemediationBreakerClose>(body),
                "POST /agents/{id}/hooks/{hook}/remediation-policy/breakers/{breaker_id}/close",
            )
            .await?;
        Self::expect_remediation_policy_ok(resp, "closing the circuit breaker was refused")
            .await?
            .json()
            .await
            .context("decoding the circuit breaker")
    }

    // @spec AUTOMATED-REMEDIATION-11
    /// A hook's breakers, newest opened first:
    /// `GET .../remediation-policy/breakers[?state=..]`, on the platform key.
    /// Reads need no principal.
    pub async fn list_remediation_breakers(
        &self,
        agent_id: &str,
        hook: &str,
        state: Option<&str>,
    ) -> Result<Vec<RemediationBreaker>> {
        let mut request = self
            .http
            .get(format!(
                "{}/agents/{agent_id}/hooks/{hook}/remediation-policy/breakers",
                self.base_url
            ))
            .header("X-API-Key", &self.api_key);
        if let Some(state) = state {
            request = request.query(&[("state", state)]);
        }
        let resp = self
            .send_request(
                request,
                "GET /agents/{id}/hooks/{hook}/remediation-policy/breakers",
            )
            .await?;
        Self::expect_remediation_policy_ok(resp, "listing the circuit breakers")
            .await?
            .json()
            .await
            .context("decoding the circuit breakers")
    }

    // @spec AUTOMATED-REMEDIATION-20
    /// Nominations, newest first: `GET /remediation-nominations`, on the
    /// platform key, with the optional agent, state and limit filters.
    pub async fn list_remediation_nominations(
        &self,
        agent_id: Option<&str>,
        state: Option<&str>,
        limit: Option<u32>,
    ) -> Result<Vec<RemediationNomination>> {
        let mut query: Vec<(&str, String)> = Vec::new();
        if let Some(agent_id) = agent_id {
            query.push(("agent_id", agent_id.to_string()));
        }
        if let Some(state) = state {
            query.push(("state", state.to_string()));
        }
        if let Some(limit) = limit {
            query.push(("limit", limit.to_string()));
        }
        let resp = self
            .send_request(
                self.http
                    .get(format!("{}/remediation-nominations", self.base_url))
                    .header("X-API-Key", &self.api_key)
                    .query(&query),
                "GET /remediation-nominations",
            )
            .await?;
        Self::expect_remediation_ok(resp, "listing remediation nominations", NOMINATION_FIX)
            .await?
            .json()
            .await
            .context("decoding the remediation nominations")
    }

    // @spec AUTOMATED-REMEDIATION-20
    /// One nomination's receipt: `GET /remediation-nominations/{id}`.
    pub async fn get_remediation_nomination(&self, id: &str) -> Result<RemediationNomination> {
        let resp = self
            .send_request(
                self.http
                    .get(format!("{}/remediation-nominations/{id}", self.base_url))
                    .header("X-API-Key", &self.api_key),
                "GET /remediation-nominations/{id}",
            )
            .await?;
        Self::expect_remediation_ok(resp, "reading the remediation nomination", NOMINATION_FIX)
            .await?
            .json()
            .await
            .context("decoding the remediation nomination")
    }

    // @spec AUTOMATED-REMEDIATION-22
    /// Record a qualification: `PUT /agents/{agent_id}/remediation-qualifications/{id}`
    /// on the platform key and the operator principal.
    pub async fn put_remediation_qualification(
        &self,
        agent_id: &str,
        qualification_id: &str,
        body: &RemediationQualificationWrite,
        principal_token: &str,
    ) -> Result<RemediationQualificationOut> {
        let resp = self
            .send_request(
                self.http
                    .put(format!(
                        "{}/agents/{agent_id}/remediation-qualifications/{qualification_id}",
                        self.base_url
                    ))
                    .header("X-API-Key", &self.api_key)
                    .header("X-Curie-Approval-Principal", principal_token)
                    .json::<RemediationQualificationWrite>(body),
                "PUT /agents/{id}/remediation-qualifications/{qualification_id}",
            )
            .await?;
        Self::expect_remediation_ok(resp, "recording the qualification", QUALIFICATION_FIX)
            .await?
            .json()
            .await
            .context("decoding the qualification record")
    }

    // @spec AUTOMATED-REMEDIATION-22
    /// Start a verifier run: `POST .../remediation-qualifications/{id}/verifier-runs`
    /// on the platform key and the operator principal.
    pub async fn start_remediation_verifier_run(
        &self,
        agent_id: &str,
        qualification_id: &str,
        body: &RemediationVerifierRunStart,
        principal_token: &str,
    ) -> Result<RemediationVerifierRunOut> {
        let resp = self
            .send_request(
                self.http
                    .post(format!(
                        "{}/agents/{agent_id}/remediation-qualifications/{qualification_id}/verifier-runs",
                        self.base_url
                    ))
                    .header("X-API-Key", &self.api_key)
                    .header("X-Curie-Approval-Principal", principal_token)
                    .json::<RemediationVerifierRunStart>(body),
                "POST /agents/{id}/remediation-qualifications/{qualification_id}/verifier-runs",
            )
            .await?;
        Self::expect_remediation_ok(resp, "starting the verifier run", QUALIFICATION_FIX)
            .await?
            .json()
            .await
            .context("decoding the verifier run")
    }

    // @spec AUTOMATED-REMEDIATION-22
    /// Read a verifier run: `GET .../verifier-runs/{run_id}`; no principal.
    pub async fn get_remediation_verifier_run(
        &self,
        agent_id: &str,
        qualification_id: &str,
        run_id: &str,
    ) -> Result<RemediationVerifierRunOut> {
        let resp = self
            .send_request(
                self.http
                    .get(format!(
                        "{}/agents/{agent_id}/remediation-qualifications/{qualification_id}/verifier-runs/{run_id}",
                        self.base_url
                    ))
                    .header("X-API-Key", &self.api_key),
                "GET /agents/{id}/remediation-qualifications/{qualification_id}/verifier-runs/{run_id}",
            )
            .await?;
        Self::expect_remediation_ok(resp, "reading the verifier run", QUALIFICATION_FIX)
            .await?
            .json()
            .await
            .context("decoding the verifier run")
    }

    // @spec AUTOMATED-REMEDIATION-3
    /// ADR-0021 status classes for the remediation policy routes, whose every
    /// refusal is `{"detail": {"code", "path"?, "message"?}}`. The code (and
    /// path) is carried into the error so a script can match it: 401/403/404/409
    /// are failures (exit 1), 400/422 usage (exit 2), 5xx transient (exit 3).
    async fn expect_remediation_policy_ok(
        resp: reqwest::Response,
        what: &str,
    ) -> Result<reqwest::Response> {
        Self::expect_remediation_ok(resp, what, POLICY_NOT_FOUND_FIX).await
    }

    // @spec AUTOMATED-REMEDIATION-3 @spec AUTOMATED-REMEDIATION-20 @spec AUTOMATED-REMEDIATION-22
    /// The same classes for any remediation route; `not_found_fix` is what a
    /// `404` without a policy code tells the operator to check.
    async fn expect_remediation_ok(
        resp: reqwest::Response,
        what: &str,
        not_found_fix: &str,
    ) -> Result<reqwest::Response> {
        use crate::exit::CliError;
        use reqwest::StatusCode;
        let status = resp.status();
        if status.is_success() || status.is_redirection() {
            return Self::expect_ok(resp, what).await;
        }
        let body = resp.text().await.unwrap_or_default();
        if is_unrouted(status, &body) {
            bail!(
                "{what}: this platform release does not have the remediation policy routes, so \
                 it is older than this CLI. Upgrade the release, or use a CLI matching it."
            );
        }
        let detail = serde_json::from_str::<serde_json::Value>(&body)
            .ok()
            .map(|value| value["detail"].clone());
        let code = detail
            .as_ref()
            .and_then(|detail| detail["code"].as_str())
            .map(str::to_string);
        let reason = match (&code, &detail) {
            (Some(code), Some(detail)) => {
                let mut reason = code.clone();
                if let Some(path) = detail["path"].as_str() {
                    reason.push_str(&format!(" at {path}"));
                }
                if let Some(message) = detail["message"].as_str() {
                    reason.push_str(&format!(": {message}"));
                }
                reason
            }
            _ => api_detail_reason(&body).unwrap_or_else(|| status.to_string()),
        };
        let message = format!("{what}: {reason}");
        let error = match (status, code.as_deref()) {
            (StatusCode::CONFLICT, Some("stale_policy_generation")) => CliError::failure(message)
                .with_fix(
                    "read the current generation with `remediation-policy show <AGENT> <HOOK>` \
                     and retry with it as --expected-generation",
                ),
            (StatusCode::NOT_FOUND, Some("remediation_policy_absent")) => {
                CliError::failure(message).with_fix(
                    "bind a policy with `remediation-policy apply <AGENT> <HOOK> --file <PATH> \
                     --expected-generation 0`",
                )
            }
            (StatusCode::NOT_FOUND, _) => CliError::failure(message).with_fix(not_found_fix),
            (StatusCode::FORBIDDEN, Some("remediation_authority_required")) => {
                CliError::failure(message).with_fix(REMEDIATION_AUTHORITY_FIX)
            }
            (StatusCode::FORBIDDEN, _) => CliError::failure(message).with_fix(
                "export an operator principal as CURIE_APPROVAL_PRINCIPAL_TOKEN (mint one with \
                 `curie <local|cluster> approvals <AGENT> --mint-operator-principal <SUBJECT>`)",
            ),
            (StatusCode::UNAUTHORIZED, _) => CliError::failure(message)
                .with_fix("verify --api-key or CURIE_API_KEY matches the selected platform API"),
            (StatusCode::BAD_REQUEST | StatusCode::UNPROCESSABLE_ENTITY, _) => {
                CliError::usage(message)
                    .with_fix("correct the policy document or arguments the refusal names")
            }
            (s, _) if s.is_server_error() => CliError::transient(message),
            _ => CliError::failure(message),
        };
        Err(anyhow::Error::from(error))
    }

    /// The pending approval records for an agent: `GET /approvals?status_filter=
    /// pending&agent_id=<id>&limit=<APPROVALS_LIST_LIMIT>`. Hand-mirrors the
    /// committed `ApprovalOut` shape (only the fields the CLI renders; serde
    /// ignores the rest), the same way `Agent`/`KillState` mirror
    /// `openapi.json` (#506). The `limit` query param requests the server's max
    /// page size explicitly rather than relying on its default (#670).
    pub async fn list_pending_approvals(&self, agent_id: &str) -> Result<Vec<ApprovalRecord>> {
        let limit = Self::APPROVALS_LIST_LIMIT.to_string();
        let resp = self
            .send_request(
                self.http
                    .get(format!("{}/approvals", self.base_url))
                    .header("X-API-Key", &self.api_key)
                    .query(&[
                        ("status_filter", "pending"),
                        ("agent_id", agent_id),
                        ("limit", limit.as_str()),
                    ]),
                "GET /approvals",
            )
            .await?;
        Self::expect_ok(resp, "listing pending approvals")
            .await?
            .json()
            .await
            .context("decoding approvals")
    }

    /// One approval by id: `GET /approvals/{approval_id}`, mirroring the
    /// endpoint at `apps/api/src/curie_api/routers/approvals.py:92-98`. Answers
    /// 404 when the id names no approval, which a resolve or an expiry by
    /// another operator makes a real answer rather than a theoretical one.
    ///
    /// The CLI reads this for `card_channel` (#1531 finding 3): a route binding
    /// can put the card in a channel other than the one the turn spoke in, and
    /// the printed resolve hint has to name the authenticated card's real
    /// location. The single-record read is what the hint needs rather than
    /// [`Self::list_pending_approvals`], whose page is capped at the server max
    /// and can simply not contain the approval being waited on (#670).
    ///
    /// Deliberately UNBOUNDED here, unlike [`Self::check_git_flow_routing`]:
    /// this stays a plain mirror of the endpoint like every other method, so a
    /// future non-advisory caller is not silently capped. The deadline belongs
    /// to the advisory caller, which is where the reasoning for a specific
    /// budget lives (`message::hint_channel`).
    pub async fn get_approval(&self, approval_id: &str) -> Result<ApprovalRecord> {
        let resp = self
            .send_request(
                self.http
                    .get(format!("{}/approvals/{approval_id}", self.base_url))
                    .header("X-API-Key", &self.api_key),
                "GET /approvals/{id}",
            )
            .await?;
        Self::expect_ok(resp, "reading an approval")
            .await?
            .json()
            .await
            .context("decoding the approval")
    }

    /// Resolve one approval as the authenticated principal carried by
    /// `principal_token`: `POST /approvals/{id}/resolve`.
    ///
    /// The body carries policy input only. The API derives `resolved_by` and any
    /// channel evidence from the credential, then owns the membership check,
    /// resolve-once CAS, audit entry and resume-turn enqueue (ADR-0106, #1531).
    pub async fn resolve_approval(
        &self,
        approval_id: &str,
        decision: &str,
        principal_token: &str,
        note: Option<&str>,
        source_revision: Option<&str>,
    ) -> Result<ApprovalRecord> {
        let body = ApprovalResolve {
            decision: decision.to_string(),
            note: note.map(str::to_string),
            source_revision: source_revision.map(str::to_string),
        };
        let resp = self
            .send_request(
                self.http
                    .post(format!("{}/approvals/{approval_id}/resolve", self.base_url))
                    .header("X-API-Key", &self.api_key)
                    .header("X-Curie-Approval-Principal", principal_token)
                    .json::<ApprovalResolve>(&body),
                "POST /approvals/{id}/resolve",
            )
            .await?;
        Self::expect_ok(resp, "resolving approval")
            .await?
            .json()
            .await
            .context("decoding resolved approval")
    }

    /// The installation-wide approval identity report: `GET
    /// /approvals/identity-report` (#2753).
    ///
    /// A pure read of FACTS about approval rows whose card or reply identity
    /// cannot be reconstructed, plus the declaration skeleton an operator fills
    /// in. Deliberately decoded as an untyped `Value` and forwarded verbatim:
    /// the report is diagnostic evidence an operator acts on, so a field this
    /// CLI does not know about must still reach the terminal rather than be
    /// dropped by a hand-mirrored struct.
    pub async fn approval_identity_report(&self) -> Result<serde_json::Value> {
        let resp = self
            .send_request(
                self.http
                    .get(format!("{}/approvals/identity-report", self.base_url))
                    .header("X-API-Key", &self.api_key),
                "GET /approvals/identity-report",
            )
            .await?;
        Self::expect_ok(resp, "reading the approval identity report")
            .await?
            .json()
            .await
            .context("decoding the approval identity report")
    }

    /// Administratively reject one approval under the installation-wide
    /// recovery grant: `POST /approvals/{id}/recover` (#2753).
    ///
    /// Authorization is the platform key; the operator principal carries
    /// ATTRIBUTION for the audit row only, exactly as it does for
    /// [`Self::resolve_approval`]. `recovery_key` is the CALLER's idempotency
    /// key and is sent unmodified, so a retry of the identical argv is absorbed
    /// by the server rather than becoming a second administrative act.
    pub async fn recover_approval(
        &self,
        approval_id: &str,
        reason: &str,
        recovery_key: &str,
        principal_token: &str,
    ) -> Result<ApprovalRecoveryOutcome> {
        let resp = self
            .send_request(
                self.http
                    .post(format!("{}/approvals/{approval_id}/recover", self.base_url))
                    .header("X-API-Key", &self.api_key)
                    .header("X-Curie-Approval-Principal", principal_token)
                    .json::<ApprovalRecover>(&ApprovalRecover {
                        disposition: "rejected".to_string(),
                        reason: reason.to_string(),
                        recovery_key: recovery_key.to_string(),
                    }),
                "POST /approvals/{id}/recover",
            )
            .await?;
        Self::expect_ok(resp, "recovering approval")
            .await?
            .json()
            .await
            .context("decoding the recorded recovery outcome")
    }

    /// Mint a reusable operator approval principal under the platform key.
    /// The returned token is a one-time delivery and is never cached by the CLI.
    pub async fn mint_operator_principal(
        &self,
        subject: &str,
    ) -> Result<OperatorPrincipalDelivery> {
        let resp = self
            .send_request(
                self.http
                    .post(format!("{}/approvals/principals/operator", self.base_url))
                    .header("X-API-Key", &self.api_key)
                    .json::<ApprovalPrincipalMint>(&ApprovalPrincipalMint {
                        subject: subject.to_string(),
                    }),
                "POST /approvals/principals/operator",
            )
            .await?;
        let body: serde_json::Value = Self::expect_ok(resp, "minting operator principal")
            .await?
            .json()
            .await
            .context("decoding operator principal delivery")?;
        Ok(OperatorPrincipalDelivery {
            token: required_response_string(&body, "token", "operator principal delivery")?,
            subject: required_response_string(&body, "subject", "operator principal delivery")?,
            expires_at: required_response_string(
                &body,
                "expires_at",
                "operator principal delivery",
            )?,
        })
    }

    /// Mint a reusable remediation-operator principal (scope
    /// `remediation.administer`) under the platform key. One-time delivery,
    /// never cached by the CLI.
    pub async fn mint_remediation_principal(
        &self,
        subject: &str,
    ) -> Result<OperatorPrincipalDelivery> {
        let resp = self
            .send_request(
                self.http
                    .post(format!(
                        "{}/approvals/principals/remediation-operator",
                        self.base_url
                    ))
                    .header("X-API-Key", &self.api_key)
                    .json::<ApprovalPrincipalMint>(&ApprovalPrincipalMint {
                        subject: subject.to_string(),
                    }),
                "POST /approvals/principals/remediation-operator",
            )
            .await?;
        let body: serde_json::Value = Self::expect_ok(resp, "minting remediation principal")
            .await?
            .json()
            .await
            .context("decoding remediation principal delivery")?;
        Ok(OperatorPrincipalDelivery {
            token: required_response_string(&body, "token", "remediation principal delivery")?,
            subject: required_response_string(&body, "subject", "remediation principal delivery")?,
            expires_at: required_response_string(
                &body,
                "expires_at",
                "remediation principal delivery",
            )?,
        })
    }

    /// Mint a subject-bound, single-use console login code under the platform
    /// key. The plaintext code is returned once and is never cached by the CLI.
    pub async fn mint_console_login_code(&self, subject: &str) -> Result<ConsoleLoginCodeDelivery> {
        let resp = self
            .send_request(
                self.http
                    .post(format!("{}/console/login-codes", self.base_url))
                    .header("X-API-Key", &self.api_key)
                    .json::<ConsoleLoginCodeMint>(&ConsoleLoginCodeMint {
                        subject: subject.to_string(),
                    }),
                "POST /console/login-codes",
            )
            .await?;
        let body: serde_json::Value = Self::expect_ok(resp, "minting console login code")
            .await?
            .json()
            .await
            .context("decoding console login-code delivery")?;
        Ok(ConsoleLoginCodeDelivery {
            code: required_response_string(&body, "code", "console login-code delivery")?,
            subject: required_response_string(&body, "subject", "console login-code delivery")?,
            expires_at: required_response_string(
                &body,
                "expires_at",
                "console login-code delivery",
            )?,
        })
    }

    /// Set the agent's approval-required tool gates: `PATCH /agents/{id}` with
    /// `approval_required_tools` (an empty list clears them). Returns the updated
    /// agent so the caller can echo the effective gates.
    pub async fn set_approval_tools(&self, agent_id: &str, tools: &[String]) -> Result<Agent> {
        let resp = self
            .send_request(
                self.http
                    .patch(format!("{}/agents/{agent_id}", self.base_url))
                    .header("X-API-Key", &self.api_key)
                    .json::<AgentUpdate>(&AgentUpdate {
                        approval_required_tools: Some(tools.to_vec()),
                        ..AgentUpdate::default()
                    }),
                "PATCH /agents/{id} (approval gates)",
            )
            .await?;
        Self::expect_ok(resp, "updating approval gates")
            .await?
            .json()
            .await
            .context("decoding updated agent")
    }

    /// Set the agent's approval route bindings: `PATCH /agents/{id}` with
    /// `approval_routes`. Like `set_approval_tools` this is a FULL REPLACEMENT of
    /// the map, not a merge, matching the field's semantics on `AgentUpdate`.
    ///
    /// An empty map is sent as `{}`, not JSON `null` (#1071). The router clears the
    /// bindings only behind `if data.approval_routes is not None` (#247), and
    /// Pydantic decodes an explicit `null` and an omitted key to the same `None`, so
    /// `null` reads as "field omitted" and the bindings survive. Only `{}` passes
    /// that guard. `crud.update_agent_approval_routes` storing `routes or None` is
    /// the STORAGE normalization applied after the guard, not the wire spelling.
    pub async fn set_approval_routes(
        &self,
        agent_id: &str,
        routes: &std::collections::BTreeMap<String, ApprovalRouteBindingWrite>,
        expected_version: Option<u64>,
    ) -> Result<Agent> {
        use crate::exit::CliError;
        use reqwest::StatusCode;
        let what = "updating approval routes";
        let resp = self
            .send_request(
                self.http
                    .patch(format!("{}/agents/{agent_id}", self.base_url))
                    .header("X-API-Key", &self.api_key)
                    .json::<AgentUpdate>(&AgentUpdate {
                        approval_routes: Some(routes.clone()),
                        approval_routes_expected_version: expected_version,
                        ..AgentUpdate::default()
                    }),
                "PATCH /agents/{id} (approval routes)",
            )
            .await?;
        if resp.status() == StatusCode::CONFLICT {
            let body = resp.text().await.unwrap_or_default();
            let detail = serde_json::from_str::<serde_json::Value>(&body)
                .ok()
                .map(|value| value["detail"].clone());
            let code = detail
                .as_ref()
                .and_then(|detail| detail["code"].as_str())
                .filter(|code| {
                    matches!(
                        *code,
                        "approval_routes.version_conflict"
                            | "approval_routes.expected_version_required"
                    )
                });
            if let Some(code) = code {
                let reason = detail
                    .as_ref()
                    .and_then(|detail| detail["message"].as_str())
                    .map_or_else(|| code.to_string(), |message| format!("{code}: {message}"));
                return Err(anyhow::Error::from(
                    CliError::failure(format!("{what} failed with 409 Conflict: {reason}"))
                        .with_fix(
                            "another write moved the agent's selector configuration version \
                             since it was read, or the write named none. Re-read the routes \
                             with `curie <local|cluster> approvals <AGENT> --list-routes`, \
                             confirm the current state, then retry (pass \
                             --routes-expected-version with the version it was read at to \
                             pin it)",
                        ),
                ));
            }
            bail!(
                "{what} failed with {}: {}",
                StatusCode::CONFLICT,
                body.trim()
            );
        }
        Self::expect_ok(resp, what)
            .await?
            .json()
            .await
            .context("decoding updated agent")
    }

    /// Compare-and-set the agent's connector requester identity flag (ADR 0270
    /// decision 1): `PATCH /agents/{id}` carrying ONLY the flag and the version
    /// it expects, which the API requires. Sent once; a 409 is a recovery for
    /// the operator, never retried here with a freshly read version.
    pub async fn set_connector_requester_identity(
        &self,
        agent_id: &str,
        enabled: bool,
        expected_version: u64,
    ) -> Result<Agent> {
        use crate::exit::CliError;
        use reqwest::StatusCode;
        let what = "setting connector requester identity";
        let resp = self
            .send_request(
                self.http
                    .patch(format!("{}/agents/{agent_id}", self.base_url))
                    .header("X-API-Key", &self.api_key)
                    .json::<AgentUpdate>(&AgentUpdate {
                        connector_requester_identity: Some(enabled),
                        connector_requester_identity_expected_version: Some(expected_version),
                        ..AgentUpdate::default()
                    }),
                "PATCH /agents/{id} (connector requester identity)",
            )
            .await?;
        let status = resp.status();
        if status.is_success() || status.is_redirection() {
            return Self::expect_ok(resp, what)
                .await?
                .json()
                .await
                .context("decoding updated agent");
        }
        let body = resp.text().await.unwrap_or_default();
        let detail = serde_json::from_str::<serde_json::Value>(&body)
            .ok()
            .map(|value| value["detail"].clone());
        let code = detail
            .as_ref()
            .and_then(|detail| detail["code"].as_str())
            .map(str::to_string);
        let reason = match (&code, &detail) {
            (Some(code), Some(detail)) => match detail["message"].as_str() {
                Some(message) => format!("{code}: {message}"),
                None => code.clone(),
            },
            _ => api_detail_reason(&body).unwrap_or_else(|| status.to_string()),
        };
        let message = format!("{what} failed with {status}: {reason}");
        let error = match (status, code.as_deref()) {
            (StatusCode::CONFLICT, _) => CliError::failure(message).with_fix(
                "another write moved the agent's connector requester identity version since \
                 it was read. Run `curie <local|cluster> approvals <AGENT> --requester-identity \
                 show`, confirm the current state, then retry with --expected-version set to \
                 the version it reports",
            ),
            (
                StatusCode::UNPROCESSABLE_ENTITY,
                Some("requester_identity_requires_http_identity"),
            ) => CliError::usage(message).with_fix(
                "enabling needs the tenant's HTTP identity selection and an operator \
                 receiver registration (Slack or email) that lists one of this agent's \
                 bindings. Configure both, complete the rollout of the api, worker and the \
                 agent's connector proxies, then retry",
            ),
            (StatusCode::UNPROCESSABLE_ENTITY | StatusCode::BAD_REQUEST, _) => {
                CliError::usage(message)
            }
            (StatusCode::NOT_FOUND, _) if is_unrouted(status, &body) => CliError::failure(format!(
                "{what} failed: this platform release does not have that endpoint, so it is \
                 older than this CLI"
            ))
            .with_fix("upgrade the release, or use a CLI matching it"),
            (StatusCode::UNAUTHORIZED, _) => CliError::failure(message)
                .with_fix("verify --api-key or CURIE_API_KEY matches the selected platform API"),
            (s, _) if s.is_server_error() => CliError::transient(message),
            _ => CliError::failure(message),
        };
        Err(anyhow::Error::from(error))
    }

    /// Enqueue an on-demand platform eval run: `POST /evals/trigger`. With no
    /// `version_id` the agent's active dev deployment is evaluated. `model` (#526)
    /// pins the run's model dimension so a sweep posts one trigger per model and
    /// reads the comparison back off the matrix. Returns the enqueued job identity.
    pub async fn trigger_eval(
        &self,
        agent_id: &str,
        suite: Option<&str>,
        model: Option<&str>,
    ) -> Result<EvalTriggerResult> {
        let body = EvalTriggerRequest {
            agent_id: agent_id.to_string(),
            model: model.map(str::to_string),
            suite: suite.map(str::to_string),
        };
        let resp = self
            .send_request(
                self.http
                    .post(format!("{}/evals/trigger", self.base_url))
                    .header("X-API-Key", &self.api_key)
                    .json::<EvalTriggerRequest>(&body),
                "POST /evals/trigger",
            )
            .await?;
        Self::expect_ok(resp, "triggering the eval")
            .await?
            .json()
            .await
            .context("decoding eval trigger result")
    }

    /// Read the eval matrix for a suite, optionally scoped to one triggered run.
    pub async fn eval_matrix(
        &self,
        suite: &str,
        versions: u32,
        stream_id: Option<&str>,
    ) -> Result<EvalMatrix> {
        let mut query = vec![
            ("suite", suite.to_string()),
            ("versions", versions.to_string()),
        ];
        if let Some(stream_id) = stream_id {
            query.push(("stream_id", stream_id.to_string()));
        }
        let resp = self
            .send_request(
                self.http
                    .get(format!("{}/evals/matrix", self.base_url))
                    .query(&query)
                    .header("X-API-Key", &self.api_key),
                "GET /evals/matrix",
            )
            .await?;
        Self::expect_ok(resp, "reading the eval matrix")
            .await?
            .json()
            .await
            .context("decoding eval matrix")
    }

    /// List an agent's deployments, oldest first: `GET /deployments?agent_id={id}`.
    /// Used to resolve the in-force version whose bundle manifest gates the
    /// `approvals` read must union in (#546).
    pub async fn list_deployments(&self, agent_id: &str) -> Result<Vec<Deployment>> {
        let resp = self
            .send_request(
                self.http
                    .get(format!("{}/deployments", self.base_url))
                    .query(&[("agent_id", agent_id)])
                    .header("X-API-Key", &self.api_key),
                "GET /deployments",
            )
            .await?;
        Self::expect_ok(resp, "listing deployments")
            .await?
            .json()
            .await
            .context("decoding deployment list")
    }

    /// End the deployment: `DELETE /deployments/{id}` (204 No Content on success).
    pub async fn end_deployment(&self, deployment_id: &str) -> Result<()> {
        let resp = self
            .http
            .delete(format!("{}/deployments/{deployment_id}", self.base_url))
            .header("X-API-Key", &self.api_key)
            .send()
            .await
            .context("DELETE /deployments/{id}")?;
        Self::expect_ok(resp, "ending the deployment").await?;
        Ok(())
    }

    /// Read a version's authored text files (skills, manifest, eval cases):
    /// `GET /agents/{id}/versions/{version_id}/files`. The `approvals` read pulls
    /// the deployed bundle's manifest from here to recover its `approvalPolicy`
    /// gates (#546).
    pub async fn bundle_files(&self, agent_id: &str, version_id: &str) -> Result<Vec<BundleFile>> {
        #[derive(serde::Deserialize)]
        struct BundleFiles {
            files: Vec<BundleFile>,
        }
        let resp = self
            .send_request(
                self.http
                    .get(format!(
                        "{}/agents/{agent_id}/versions/{version_id}/files",
                        self.base_url
                    ))
                    .header("X-API-Key", &self.api_key),
                "GET /agents/{id}/versions/{version_id}/files",
            )
            .await?;
        let files: BundleFiles = Self::expect_ok(resp, "reading bundle files")
            .await?
            .json()
            .await
            .context("decoding bundle files")?;
        Ok(files.files)
    }

    /// Delete the agent: `DELETE /agents/{id}` (204 No Content on success).
    pub async fn delete_agent(&self, agent_id: &str) -> Result<()> {
        let resp = self
            .send_request(
                self.http
                    .delete(format!("{}/agents/{agent_id}", self.base_url))
                    .header("X-API-Key", &self.api_key),
                "DELETE /agents/{id}",
            )
            .await?;
        Self::expect_ok(resp, "deleting the agent").await?;
        Ok(())
    }
}

// --- Owner-scoped personal Claude enrollment (#5377) ------------------------
//
// These routes authenticate a PERSON by their Console session cookie
// (`auth.require_principal_session`). The platform key is a different
// identity and never travels on them, so they have their own client rather
// than an `ApiClient` method: `OwnerApiClient` has no key field to send.

/// The cookie the owner API reads (`auth.CONSOLE_SESSION_COOKIE`).
pub const CONSOLE_SESSION_COOKIE: &str = "__Host-curie_console_session";

/// The longest grant token the owner API accepts
/// (`tests/vectors/personal-enrollment-token.json`).
pub const PERSONAL_TOKEN_MAX_LEN: usize = 4096;

/// The longest Console session cookie value this CLI sends.
pub const SESSION_COOKIE_MAX_LEN: usize = 4096;

/// How long one owner API request may take, connect included.
const OWNER_REQUEST_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);

/// Why a session cookie or grant token value was refused. It never carries the
/// value, so it is safe to render anywhere.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CredentialShapeError {
    Empty,
    TooLong,
    InvalidByte,
    NamedCookie,
}

impl std::fmt::Display for CredentialShapeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Empty => "it is empty",
            Self::TooLong => "it is longer than 4096 bytes",
            Self::InvalidByte => {
                "it contains a space, control, non-ASCII or otherwise disallowed character"
            }
            Self::NamedCookie => {
                "it starts with the cookie name; the file must hold only the cookie value"
            }
        })
    }
}

/// RFC 6265 `cookie-octet`: printable ASCII except space, `"`, `,`, `;` and `\`.
fn is_cookie_octet(byte: u8) -> bool {
    matches!(byte, 0x21 | 0x23..=0x2B | 0x2D..=0x3A | 0x3C..=0x5B | 0x5D..=0x7E)
}

/// A Console session cookie value. `Debug` is redacted and there is no
/// `Display`, so no diagnostic can print it by accident.
pub struct SessionCookie(String);

impl std::fmt::Debug for SessionCookie {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("SessionCookie(<redacted>)")
    }
}

impl SessionCookie {
    /// Accept 1 to 4096 cookie-octets, and refuse a value that still carries
    /// the `__Host-curie_console_session=` name.
    pub fn parse(value: &[u8]) -> std::result::Result<Self, CredentialShapeError> {
        if value.is_empty() {
            return Err(CredentialShapeError::Empty);
        }
        if value.len() > SESSION_COOKIE_MAX_LEN {
            return Err(CredentialShapeError::TooLong);
        }
        if !value.iter().copied().all(is_cookie_octet) {
            return Err(CredentialShapeError::InvalidByte);
        }
        if value.starts_with(format!("{CONSOLE_SESSION_COOKIE}=").as_bytes()) {
            return Err(CredentialShapeError::NamedCookie);
        }
        String::from_utf8(value.to_vec())
            .map(Self)
            .map_err(|_| CredentialShapeError::InvalidByte)
    }

    /// The `Cookie` header, marked sensitive so the HTTP stack never logs it.
    fn header_value(&self) -> Result<reqwest::header::HeaderValue> {
        let mut value =
            reqwest::header::HeaderValue::from_str(&format!("{CONSOLE_SESSION_COOKIE}={}", self.0))
                .map_err(|_| anyhow::anyhow!("the session cookie is not a valid header value"))?;
        value.set_sensitive(true);
        Ok(value)
    }
}

/// A personal Claude grant token. `Debug` is redacted, there is no `Display`,
/// and the only way out is the request body it serializes into.
pub struct GrantToken(String);

impl std::fmt::Debug for GrantToken {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("GrantToken(<redacted>)")
    }
}

impl GrantToken {
    /// The shared token rule: 1 to 4096 characters, each printable ASCII
    /// `0x21..=0x7E`. Shape only; it never implies validity or expiry.
    pub fn parse(value: &[u8]) -> std::result::Result<Self, CredentialShapeError> {
        if value.is_empty() {
            return Err(CredentialShapeError::Empty);
        }
        if value.len() > PERSONAL_TOKEN_MAX_LEN {
            return Err(CredentialShapeError::TooLong);
        }
        if !value.iter().all(|byte| (0x21..=0x7E).contains(byte)) {
            return Err(CredentialShapeError::InvalidByte);
        }
        String::from_utf8(value.to_vec())
            .map(Self)
            .map_err(|_| CredentialShapeError::InvalidByte)
    }
}

impl Serialize for GrantToken {
    fn serialize<S: serde::Serializer>(
        &self,
        serializer: S,
    ) -> std::result::Result<S::Ok, S::Error> {
        serializer.serialize_str(&self.0)
    }
}

/// What a `PUT /personal-claude/enrollment` asks for.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum EnrollmentIntent {
    Enroll,
    Replace,
    Reconnect,
}

/// `PUT /personal-claude/enrollment` (`PersonalEnrollmentWrite`).
/// `expected_version` is always sent: null for an enroll, the CAS version
/// otherwise.
#[derive(Debug, Serialize)]
pub struct PersonalEnrollmentWrite {
    pub intent: EnrollmentIntent,
    pub expected_version: Option<i64>,
    pub token: GrantToken,
}

/// The owner's enrollment state as the API reports it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum EnrollmentState {
    Absent,
    Active,
    Inactive,
}

/// The owner's teardown still outstanding after a replace or disconnect.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
pub struct PersonalEnrollmentTeardown {
    pub pending_runtimes: i64,
    pub pending_custody_cleanup: i64,
}

/// Every owner enrollment route's answer (`PersonalEnrollmentOut`). It never
/// carries the grant or where it is kept.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
pub struct PersonalEnrollmentStatus {
    pub state: EnrollmentState,
    pub generation: Option<i64>,
    pub version: Option<i64>,
    pub teardown: PersonalEnrollmentTeardown,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum CodingInstructionsApplication {
    Available,
    Unavailable,
}

/// Every owner coding instructions route's answer (`CodingInstructionsOut`).
#[derive(Clone, PartialEq, Eq, Deserialize, Serialize)]
pub struct CodingInstructionsStatus {
    pub revision: i64,
    pub sha256: Option<String>,
    pub format_version: i64,
    pub byte_length: i64,
    pub text: Option<String>,
    pub updated_at: Option<String>,
    pub tenant_enabled: bool,
    pub application: CodingInstructionsApplication,
}

impl std::fmt::Debug for CodingInstructionsStatus {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CodingInstructionsStatus")
            .field("revision", &self.revision)
            .field("text", &"<redacted>")
            .field("application", &self.application)
            .finish_non_exhaustive()
    }
}

#[derive(Serialize)]
pub struct CodingInstructionsWrite {
    pub text: String,
    pub expected_revision: i64,
}

impl std::fmt::Debug for CodingInstructionsWrite {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CodingInstructionsWrite")
            .field("text", &"<redacted>")
            .field("expected_revision", &self.expected_revision)
            .finish()
    }
}

fn coding_instructions_refusal(
    operation: &str,
    status: reqwest::StatusCode,
    body: &str,
) -> anyhow::Error {
    use crate::exit::ExitClass::{Failure, Transient, Usage};

    let value = serde_json::from_str::<serde_json::Value>(body).ok();
    let detail = value.as_ref().and_then(|value| value.get("detail"));
    let code = detail
        .and_then(|detail| detail.get("code"))
        .and_then(serde_json::Value::as_str);
    let current_revision = detail
        .and_then(|detail| detail.get("current_revision"))
        .and_then(serde_json::Value::as_i64)
        .filter(|revision| *revision >= 0);
    let (class, problem, fix) = match (status.as_u16(), code) {
        (401, _) => (
            Failure,
            "the platform refused the Console principal session (HTTP 401)".to_string(),
            ENROLLMENT_SESSION_FIX.to_string(),
        ),
        (403, _) => (
            Failure,
            "the platform refused the session or request origin (HTTP 403)".to_string(),
            ENROLLMENT_ORIGIN_FIX.to_string(),
        ),
        (409, Some("stale_revision")) => (
            Failure,
            current_revision.map_or_else(
                || "the document changed (stale_revision)".to_string(),
                |revision| {
                    format!("the document changed (stale_revision, current revision {revision})")
                },
            ),
            "run `curie cluster coding-instructions get`, review the document, then retry with \
             --expected-revision set to its revision"
                .to_string(),
        ),
        (409, Some("revision_exhausted")) => (
            Failure,
            "the document reached its maximum revision (revision_exhausted)".to_string(),
            "the document cannot be changed further; contact the platform administrator"
                .to_string(),
        ),
        (413, _) => (
            Usage,
            "the coding instructions request exceeds the maximum size (HTTP 413)".to_string(),
            "reduce the instruction file, then retry".to_string(),
        ),
        (422, Some("too_large")) => (
            Usage,
            "the instruction document exceeds 16384 normalized UTF-8 bytes (too_large)".to_string(),
            "reduce the file to at most 16384 bytes after line-ending normalization, then retry"
                .to_string(),
        ),
        (422, _) => (
            Usage,
            "the platform refused the coding instructions request (invalid_text)".to_string(),
            "use UTF-8 text without NUL and a nonnegative --expected-revision".to_string(),
        ),
        (502..=504, _) => (
            Transient,
            format!("the platform API is temporarily unavailable (HTTP {status})"),
            "retry once the platform API is available".to_string(),
        ),
        _ if status.is_redirection() => (
            Failure,
            format!("the endpoint answered {status} with a redirect, which this CLI never follows"),
            "point --api-url at the platform API's own address".to_string(),
        ),
        (404, _) if is_unrouted(status, body) => (
            Failure,
            "this platform release does not serve /coding-instructions".to_string(),
            "upgrade the release, or use a CLI matching it".to_string(),
        ),
        _ => (
            Failure,
            format!("the platform answered HTTP {status}"),
            "check the platform API and Console session, then retry".to_string(),
        ),
    };
    crate::exit::CliError {
        message: format!("{operation} failed: {problem}; {fix}"),
        fix: Some(fix),
        class,
    }
    .into()
}

/// A learned rule refusal. The API's `detail` carries `code`, `message` and
/// `fix`; the error says `<code>: <message>` and its fix is the API's.
fn memory_rules_refusal(operation: &str, status: reqwest::StatusCode, body: &str) -> anyhow::Error {
    use crate::exit::ExitClass::{Failure, Transient};

    let value = serde_json::from_str::<serde_json::Value>(body).ok();
    let detail = value.as_ref().and_then(|value| value.get("detail"));
    let text = |key: &str| {
        detail
            .and_then(|detail| detail.get(key))
            .and_then(serde_json::Value::as_str)
            .map(str::to_string)
    };
    if let Some(code) = text("code") {
        let message = text("message").unwrap_or_else(|| format!("HTTP {status}"));
        let fix = text("fix").unwrap_or_else(|| "check the request, then retry".to_string());
        return crate::exit::CliError {
            message: format!("{code}: {message}"),
            fix: Some(fix),
            class: if matches!(status.as_u16(), 502..=504) {
                Transient
            } else {
                Failure
            },
        }
        .into();
    }
    let (class, problem, fix) = match status.as_u16() {
        401 => (
            Failure,
            "the platform refused the credential (HTTP 401)".to_string(),
            ENROLLMENT_SESSION_FIX.to_string(),
        ),
        403 => (
            Failure,
            "the platform refused the session or request origin (HTTP 403)".to_string(),
            ENROLLMENT_ORIGIN_FIX.to_string(),
        ),
        502..=504 => (
            Transient,
            format!("the platform API is temporarily unavailable (HTTP {status})"),
            "retry once the platform API is available".to_string(),
        ),
        _ if status.is_redirection() => (
            Failure,
            format!("the endpoint answered {status} with a redirect, which this CLI never follows"),
            "point --api-url at the platform API's own address".to_string(),
        ),
        404 if is_unrouted(status, body) => (
            Failure,
            "this platform release does not serve learned rules".to_string(),
            "upgrade the release, or use a CLI matching it".to_string(),
        ),
        _ => (
            Failure,
            format!("the platform answered HTTP {status}"),
            "check the agent, the rule id and the arguments, then retry".to_string(),
        ),
    };
    crate::exit::CliError {
        message: format!("{operation} failed: {problem}"),
        fix: Some(fix),
        class,
    }
    .into()
}

/// The `detail.code` of an owner enrollment refusal, when it is one the
/// contract defines. Any other body is dropped, never echoed.
fn allowlisted_enrollment_code(body: &str) -> Option<&'static str> {
    let value = serde_json::from_str::<serde_json::Value>(body).ok()?;
    let code = value.get("detail")?.get("code")?.as_str()?;
    Some(match code {
        "enrollment_absent" => "enrollment_absent",
        "stale_version" => "stale_version",
        "enrollment_exists" => "enrollment_exists",
        "enrollment_active" => "enrollment_active",
        "enrollment_inactive" => "enrollment_inactive",
        "staging_conflict" => "staging_conflict",
        "invalid_enrollment_request" => "invalid_enrollment_request",
        "custody_unconfigured" => "custody_unconfigured",
        "custody_unavailable" => "custody_unavailable",
        "enrollment_busy" => "enrollment_busy",
        "personal_rollout_in_progress" => "personal_rollout_in_progress",
        _ => return None,
    })
}

const ENROLLMENT_SESSION_FIX: &str = "sign in to the Curie Console again, then write the new \
     __Host-curie_console_session cookie value to the --session-file with mode 0600";
const ENROLLMENT_ORIGIN_FIX: &str =
    "pass --api-url with the same host and port as the Console that issued the session";
const ENROLLMENT_ABSENT_FIX: &str = "run `curie cluster subscription enroll` first";
const ENROLLMENT_CONFLICT_FIX: &str = "run `curie cluster subscription status`, then retry with \
     --expected-version set to its version, or with the verb its state calls for: enroll when \
     absent, replace when active, reconnect when inactive";
const ENROLLMENT_INVALID_FIX: &str = "check that the token file holds only the token printed by \
     `claude setup-token`, and that --expected-version is the version `status` reports";
const ENROLLMENT_UNCONFIGURED_FIX: &str = "ask an operator to set the chart value \
     personalClaude.grantNamespace and upgrade the release";
const ENROLLMENT_RETRY_FIX: &str = "retry; the previous enrollment is unchanged";
const ENROLLMENT_ROLLOUT_FIX: &str =
    "retry after the API rollout completes; the previous enrollment is unchanged";

/// Map one owner enrollment refusal onto the CLI exit class. The message names
/// the status, an allowlisted code and the fix; it never includes the body.
fn enrollment_refusal(operation: &str, status: reqwest::StatusCode, body: &str) -> anyhow::Error {
    use crate::exit::ExitClass::{Failure, Transient, Usage};

    let code = allowlisted_enrollment_code(body);
    let (class, problem, fix): (_, String, Option<&str>) = match (status.as_u16(), code) {
        (401, _) => (
            Failure,
            "the platform refused the Console session (HTTP 401): it is missing, expired, \
             revoked, or not a person's session"
                .to_string(),
            Some(ENROLLMENT_SESSION_FIX),
        ),
        (403, _) => (
            Failure,
            "the platform rejected the request origin (HTTP 403)".to_string(),
            Some(ENROLLMENT_ORIGIN_FIX),
        ),
        (404, Some("enrollment_absent")) => (
            Failure,
            "no personal Claude enrollment exists for this person (enrollment_absent)".to_string(),
            Some(ENROLLMENT_ABSENT_FIX),
        ),
        (404, _) if is_unrouted(status, body) => (
            Failure,
            "this platform release does not serve /personal-claude/enrollment, so it is older \
             than this CLI"
                .to_string(),
            Some("upgrade the release, or use a CLI matching it"),
        ),
        (409, code) => (
            Failure,
            format!(
                "the enrollment is not at that version or in that state ({})",
                code.unwrap_or("conflict")
            ),
            Some(ENROLLMENT_CONFLICT_FIX),
        ),
        (422, _) => (
            Usage,
            "the platform refused the request as invalid (invalid_enrollment_request)".to_string(),
            Some(ENROLLMENT_INVALID_FIX),
        ),
        (503, Some("custody_unconfigured")) => (
            Failure,
            "personal Claude custody is not configured on this release (custody_unconfigured)"
                .to_string(),
            Some(ENROLLMENT_UNCONFIGURED_FIX),
        ),
        (503, Some("custody_unavailable")) => (
            Transient,
            "the platform could not reach its grant custody store (custody_unavailable)"
                .to_string(),
            Some(ENROLLMENT_RETRY_FIX),
        ),
        (503, Some("enrollment_busy")) => (
            Transient,
            "another change to this enrollment is in progress (enrollment_busy)".to_string(),
            Some(ENROLLMENT_RETRY_FIX),
        ),
        (503, Some("personal_rollout_in_progress")) => (
            Transient,
            "the platform API is mid-rollout, so it holds enrollment changes \
             (personal_rollout_in_progress)"
                .to_string(),
            Some(ENROLLMENT_ROLLOUT_FIX),
        ),
        (502..=504, _) => (
            Transient,
            format!("the platform API is temporarily unavailable (HTTP {status})"),
            None,
        ),
        _ if status.is_redirection() => (
            Failure,
            format!(
                "the endpoint answered {status} with a redirect, which this CLI never follows \
                 because the session cookie would go with it"
            ),
            Some("point --api-url at the platform API's own address"),
        ),
        _ => (
            Failure,
            format!("the platform answered HTTP {status}"),
            None,
        ),
    };
    let message = match fix {
        Some(fix) => format!("{operation} failed: {problem}; {fix}"),
        None => format!("{operation} failed: {problem}"),
    };
    anyhow::Error::from(crate::exit::CliError {
        message,
        fix: fix.map(str::to_string),
        class,
    })
}

/// The owner API client. It holds the caller's Console session cookie
/// and no platform key, sends the cookie on every request and `Origin` on every
/// unsafe one, and never follows a redirect.
pub struct OwnerApiClient {
    base_url: String,
    origin: reqwest::header::HeaderValue,
    cookie: SessionCookie,
    http: reqwest::Client,
}

impl OwnerApiClient {
    pub fn new(base_url: &str, cookie: SessionCookie) -> Result<Self> {
        let base_url = base_url.trim().trim_end_matches('/').to_string();
        let endpoint = reqwest::Url::parse(&base_url)
            .ok()
            .filter(|endpoint| matches!(endpoint.scheme(), "http" | "https"))
            .ok_or_else(|| {
                crate::exit::usage(format!(
                    "--api-url {base_url:?} is not an absolute http(s) URL"
                ))
            })?;
        let origin =
            reqwest::header::HeaderValue::from_str(&endpoint.origin().ascii_serialization())
                .context("building the Origin header")?;
        let http = http_client(&base_url, Some(std::time::Duration::from_secs(5)))
            .context("building HTTP client")?;
        Ok(Self {
            base_url,
            origin,
            cookie,
            http,
        })
    }

    /// `GET /personal-claude/enrollment`. An absent enrollment is a 200 with
    /// `state: "absent"`.
    pub async fn get_personal_enrollment(&self) -> Result<PersonalEnrollmentStatus> {
        let request = self
            .http
            .get(format!("{}/personal-claude/enrollment", self.base_url))
            .header(reqwest::header::COOKIE, self.cookie.header_value()?);
        self.exchange(
            request,
            "GET /personal-claude/enrollment",
            "a personal enrollment",
            enrollment_refusal,
        )
        .await
    }

    /// `PUT /personal-claude/enrollment`: enroll, replace or reconnect.
    pub async fn put_personal_enrollment(
        &self,
        body: &PersonalEnrollmentWrite,
    ) -> Result<PersonalEnrollmentStatus> {
        let request = self
            .http
            .put(format!("{}/personal-claude/enrollment", self.base_url))
            .header(reqwest::header::COOKIE, self.cookie.header_value()?)
            .header(reqwest::header::ORIGIN, self.origin.clone())
            .json::<PersonalEnrollmentWrite>(body);
        self.exchange(
            request,
            "PUT /personal-claude/enrollment",
            "a personal enrollment",
            enrollment_refusal,
        )
        .await
    }

    /// `DELETE /personal-claude/enrollment?expected_version=N`: disconnect.
    pub async fn delete_personal_enrollment(
        &self,
        expected_version: i64,
    ) -> Result<PersonalEnrollmentStatus> {
        let request = self
            .http
            .delete(format!("{}/personal-claude/enrollment", self.base_url))
            .query(&[("expected_version", expected_version)])
            .header(reqwest::header::COOKIE, self.cookie.header_value()?)
            .header(reqwest::header::ORIGIN, self.origin.clone());
        self.exchange(
            request,
            "DELETE /personal-claude/enrollment",
            "a personal enrollment",
            enrollment_refusal,
        )
        .await
    }

    pub async fn get_coding_instructions(&self) -> Result<CodingInstructionsStatus> {
        let request = self
            .http
            .get(format!("{}/coding-instructions", self.base_url))
            .header(reqwest::header::COOKIE, self.cookie.header_value()?);
        self.exchange(
            request,
            "GET /coding-instructions",
            "a coding instructions document",
            coding_instructions_refusal,
        )
        .await
    }

    pub async fn put_coding_instructions(
        &self,
        body: &CodingInstructionsWrite,
    ) -> Result<CodingInstructionsStatus> {
        let request = self
            .http
            .put(format!("{}/coding-instructions", self.base_url))
            .header(reqwest::header::COOKIE, self.cookie.header_value()?)
            .header(reqwest::header::ORIGIN, self.origin.clone())
            .json::<CodingInstructionsWrite>(body);
        self.exchange(
            request,
            "PUT /coding-instructions",
            "a coding instructions document",
            coding_instructions_refusal,
        )
        .await
    }

    pub async fn delete_coding_instructions(
        &self,
        expected_revision: i64,
    ) -> Result<CodingInstructionsStatus> {
        let request = self
            .http
            .delete(format!("{}/coding-instructions", self.base_url))
            .query(&[("expected_revision", expected_revision)])
            .header(reqwest::header::COOKIE, self.cookie.header_value()?)
            .header(reqwest::header::ORIGIN, self.origin.clone());
        self.exchange(
            request,
            "DELETE /coding-instructions",
            "a coding instructions document",
            coding_instructions_refusal,
        )
        .await
    }

    /// The agent `identifier` names (name or id), found with the session cookie.
    pub async fn find_agent(&self, identifier: &str) -> Result<Agent> {
        let request = self
            .http
            .get(format!("{}/agents", self.base_url))
            .header(reqwest::header::COOKIE, self.cookie.header_value()?);
        let agents: Vec<Agent> = self
            .exchange(
                request,
                "GET /agents",
                "an agent list",
                memory_rules_refusal,
            )
            .await?;
        match_agent(agents, identifier).map_err(anyhow::Error::new)
    }

    /// `GET /agents/{id}/memory/rules` with the session cookie.
    pub async fn list_memory_rules(
        &self,
        agent_id: &str,
        state: Option<&str>,
        scope_kind: Option<&str>,
        scope_key: Option<&str>,
    ) -> Result<MemoryRules> {
        let mut query: Vec<(&str, &str)> = Vec::new();
        if let Some(state) = state {
            query.push(("state", state));
        }
        if let Some(scope_kind) = scope_kind {
            query.push(("scope_kind", scope_kind));
        }
        if let Some(scope_key) = scope_key {
            query.push(("scope_key", scope_key));
        }
        let request = self
            .http
            .get(format!("{}/agents/{agent_id}/memory/rules", self.base_url))
            .query(&query)
            .header(reqwest::header::COOKIE, self.cookie.header_value()?);
        let body = self
            .exchange::<serde_json::Value>(
                request,
                "GET /agents/{id}/memory/rules",
                "the learned rule list",
                memory_rules_refusal,
            )
            .await?;
        parse_memory_rules(body)
    }

    /// `POST /agents/{id}/memory/rules/{rule_id}/accept` with the version the
    /// caller read, the answer validated against its API shape.
    pub async fn accept_memory_rule(
        &self,
        agent_id: &str,
        rule_id: &str,
        body: &crate::api_requests::MemoryRuleDecision,
    ) -> Result<MemoryRuleChange> {
        let request = self
            .http
            .post(format!(
                "{}/agents/{agent_id}/memory/rules/{rule_id}/accept",
                self.base_url
            ))
            .header(reqwest::header::COOKIE, self.cookie.header_value()?)
            .header(reqwest::header::ORIGIN, self.origin.clone())
            .json::<crate::api_requests::MemoryRuleDecision>(body);
        let answer = self
            .exchange::<serde_json::Value>(
                request,
                "POST /agents/{id}/memory/rules/{rule_id}/accept",
                "a learned rule change",
                memory_rules_refusal,
            )
            .await?;
        parse_memory_rule_change(answer)
    }

    /// `POST /agents/{id}/memory/rules/{rule_id}/reject` with the version the
    /// caller read, the answer validated against its API shape.
    pub async fn reject_memory_rule(
        &self,
        agent_id: &str,
        rule_id: &str,
        body: &crate::api_requests::MemoryRuleDecision,
    ) -> Result<MemoryRuleChange> {
        let request = self
            .http
            .post(format!(
                "{}/agents/{agent_id}/memory/rules/{rule_id}/reject",
                self.base_url
            ))
            .header(reqwest::header::COOKIE, self.cookie.header_value()?)
            .header(reqwest::header::ORIGIN, self.origin.clone())
            .json::<crate::api_requests::MemoryRuleDecision>(body);
        let answer = self
            .exchange::<serde_json::Value>(
                request,
                "POST /agents/{id}/memory/rules/{rule_id}/reject",
                "a learned rule change",
                memory_rules_refusal,
            )
            .await?;
        parse_memory_rule_change(answer)
    }

    /// `POST /agents/{id}/memory/rules/{rule_id}/remove` with the version the
    /// caller read, the answer validated against its API shape.
    pub async fn remove_memory_rule(
        &self,
        agent_id: &str,
        rule_id: &str,
        body: &crate::api_requests::MemoryRuleDecision,
    ) -> Result<MemoryRuleChange> {
        let request = self
            .http
            .post(format!(
                "{}/agents/{agent_id}/memory/rules/{rule_id}/remove",
                self.base_url
            ))
            .header(reqwest::header::COOKIE, self.cookie.header_value()?)
            .header(reqwest::header::ORIGIN, self.origin.clone())
            .json::<crate::api_requests::MemoryRuleDecision>(body);
        let answer = self
            .exchange::<serde_json::Value>(
                request,
                "POST /agents/{id}/memory/rules/{rule_id}/remove",
                "a learned rule change",
                memory_rules_refusal,
            )
            .await?;
        parse_memory_rule_change(answer)
    }

    async fn exchange<T: serde::de::DeserializeOwned>(
        &self,
        request: reqwest::RequestBuilder,
        operation: &'static str,
        resource: &'static str,
        refusal: fn(&str, reqwest::StatusCode, &str) -> anyhow::Error,
    ) -> Result<T> {
        let response = match request.timeout(OWNER_REQUEST_TIMEOUT).send().await {
            Ok(response) => response,
            Err(err) => {
                let transient = err.is_connect() || err.is_timeout();
                let source = anyhow::Error::new(err.without_url()).context(operation);
                let (message, remedy) = if transient {
                    (
                        format!("the platform API at {} is unreachable", self.base_url),
                        format!(
                            "Run `curl -fsS {}/health` to check it, then retry.",
                            self.base_url
                        ),
                    )
                } else {
                    (
                        format!(
                            "the platform API at {} could not be sent the request",
                            self.base_url
                        ),
                        "Set --api-url to an absolute http(s) URL, then retry.".to_string(),
                    )
                };
                return Err(crate::exit::operator_context(source, message, Some(remedy)));
            }
        };
        let status = response.status();
        if status.is_success() {
            let body = response
                .bytes()
                .await
                .with_context(|| format!("{operation}: reading the response"))?;
            return serde_json::from_slice::<T>(&body).map_err(|_| {
                anyhow::Error::from(
                    crate::exit::CliError::failure(format!(
                        "{operation} answered {status} with a body that is not {resource}; \
                         the platform release may not match this CLI"
                    ))
                    .with_fix("use a CLI matching the release"),
                )
            });
        }
        let body = if status.is_redirection() {
            String::new()
        } else {
            response.text().await.unwrap_or_default()
        };
        Err(refusal(operation, status, &body))
    }
}

#[cfg(test)]
mod owner_enrollment_tests {
    use super::*;

    #[test]
    fn credential_debug_is_redacted() {
        let cookie = SessionCookie::parse(b"cookie-sentinel-1234").expect("valid cookie");
        let token = GrantToken::parse(b"token-sentinel-5678").expect("valid token");
        let write = PersonalEnrollmentWrite {
            intent: EnrollmentIntent::Replace,
            expected_version: Some(3),
            token,
        };
        let rendered = format!("{cookie:?} {write:?} {write:#?}");
        assert!(!rendered.contains("cookie-sentinel"), "{rendered}");
        assert!(!rendered.contains("token-sentinel"), "{rendered}");
        assert!(rendered.contains("<redacted>"), "{rendered}");
        let header = cookie.header_value().expect("header");
        assert!(header.is_sensitive());
        assert!(!format!("{header:?}").contains("cookie-sentinel"));
    }

    #[test]
    fn write_body_carries_the_token_and_an_explicit_null_version() {
        let write = PersonalEnrollmentWrite {
            intent: EnrollmentIntent::Enroll,
            expected_version: None,
            token: GrantToken::parse(b"abc").expect("valid token"),
        };
        assert_eq!(
            serde_json::to_value(&write).expect("serializes"),
            serde_json::json!({"intent": "enroll", "expected_version": null, "token": "abc"})
        );
    }

    #[test]
    fn cookie_octets_follow_rfc_6265() {
        for refused in [
            &b" "[..],
            b"a b",
            b"a\"b",
            b"a,b",
            b"a;b",
            b"a\\b",
            b"a\x7f",
            b"\xc3\xa9",
        ] {
            assert_eq!(
                SessionCookie::parse(refused).map(|_| ()),
                Err(CredentialShapeError::InvalidByte),
                "{refused:?}"
            );
        }
        assert!(SessionCookie::parse(b"A-z0.9_~!#$%&'()*+-./:<=>?@[]^`{|}").is_ok());
        assert_eq!(
            SessionCookie::parse(b"__Host-curie_console_session=abc").map(|_| ()),
            Err(CredentialShapeError::NamedCookie)
        );
    }

    #[test]
    fn refusal_never_echoes_the_body() {
        let error = enrollment_refusal(
            "PUT /personal-claude/enrollment",
            reqwest::StatusCode::UNPROCESSABLE_ENTITY,
            r#"{"detail":{"code":"invalid_enrollment_request","input":"body-sentinel"}}"#,
        );
        let (class, fix) = crate::exit::classify(&error);
        assert_eq!(class, crate::exit::ExitClass::Usage);
        assert!(fix.is_some());
        assert!(!format!("{error:#}").contains("body-sentinel"));
    }
}

#[cfg(test)]
mod tests {
    use super::{
        add_channel_body, agent_create_body, agent_update_body, api_key_for_destination,
        is_insecure_endpoint, mint_channel_token_body, prevalidate_series_span,
        validate_allowlist_entry, ChannelBinding, ChannelBindingWrite, ListedTargets,
        ResolvedTarget, DEFAULT_SLACK_IDENTITY,
    };

    /// A typed request body as it goes on the wire.
    fn wire<T: serde::Serialize>(body: &T) -> serde_json::Value {
        serde_json::to_value(body).expect("request bodies serialize")
    }

    const UNBOUND: &str = r#"{"detail":{"code":"factory_slack_channel_unbound"}}"#;
    const CLUSTER_TARGET: &str = "Run each curie command against the same cluster target (the same --context, --namespace and --release, or --api-url) as this command";
    const AGENT_ID: &str = "7d1c2a3e-0000-4000-8000-00000000a001";
    const LOCAL_TARGET: &str = "Run each curie command against the same --api-url as this command";

    fn unbound(tier: &str, agent: &str, matching: usize) -> (String, String) {
        let error = super::factory_slack_unbound_refusal(
            UNBOUND,
            tier,
            agent,
            AGENT_ID,
            "C0EXAMPLE1",
            matching,
        )
        .expect("the unbound code is recognised");
        let (class, fix) = crate::exit::classify(&error);
        assert_eq!(class, crate::exit::ExitClass::Failure);
        (format!("{error:#}"), fix.expect("a fix"))
    }

    #[test]
    fn zero_matching_bindings_says_to_add_one() {
        for tier in ["local", "cluster"] {
            let (message, fix) = unbound(tier, "acme-bot", 0);
            assert!(
                message.contains("agent acme-bot has no Slack binding for channel C0EXAMPLE1"),
                "{message}"
            );
            assert!(
                fix.starts_with(&format!(
                    "bind the channel with `curie {tier} surfaces {AGENT_ID} --add slack=C0EXAMPLE1`, or, when another agent already holds the default Slack identity on that channel, under a free declared identity with `curie {tier} surfaces {AGENT_ID} --add slack=C0EXAMPLE1 --adapter <identity>`, then rerun this command."
                )),
                "{fix}"
            );
        }
    }

    #[test]
    fn two_matching_bindings_says_to_remove_the_extra_one() {
        for (n, tier) in [(2, "local"), (3, "cluster")] {
            let (message, fix) = unbound(tier, "acme-bot", n);
            assert!(
                message.contains(&format!(
                    "agent acme-bot has {n} Slack bindings for channel C0EXAMPLE1 (one per identity); exactly one is required"
                )),
                "{message}"
            );
            assert!(
                fix.contains(&format!(
                    "list them with `curie {tier} surfaces {AGENT_ID}`"
                )),
                "{fix}"
            );
            assert!(
                fix.contains(&format!(
                    "`curie {tier} surfaces {AGENT_ID} --remove slack=C0EXAMPLE1 --adapter <identity>`"
                )),
                "{fix}"
            );
            assert!(fix.contains("then rerun this command."), "{fix}");
            assert!(!fix.contains("--add"), "{fix}");
        }
    }

    #[test]
    fn one_matching_binding_still_refused_gets_the_generic_message() {
        let (message, fix) = unbound("cluster", "acme-bot", 1);
        assert!(
            message.contains(
                "without exactly one Slack binding with an identity for channel C0EXAMPLE1"
            ),
            "{message}"
        );
        assert!(!message.contains("no Slack binding"), "{message}");
        assert!(
            fix.contains(&format!(
                "list the agent's bindings with `curie cluster surfaces {AGENT_ID}`"
            )),
            "{fix}"
        );
        assert!(!fix.contains("--add") && !fix.contains("--remove"), "{fix}");
    }

    #[test]
    fn the_fix_ends_by_naming_the_operators_target() {
        for matching in [0, 1, 2] {
            let (_, cluster) = unbound("cluster", "acme-bot", matching);
            assert!(cluster.ends_with(CLUSTER_TARGET), "{cluster}");
            let (_, local) = unbound("local", "acme-bot", matching);
            assert!(local.ends_with(LOCAL_TARGET), "{local}");
        }
    }

    #[test]
    fn printed_commands_name_the_agent_by_id_never_by_name() {
        // A valid stored name can start with `-` (read as a flag), hold a
        // space or an apostrophe; the id never does.
        for agent in ["--review-bot", "-x", "acme bot", "acme's bot"] {
            for matching in [0, 1, 2] {
                let (message, fix) = unbound("cluster", agent, matching);
                assert!(
                    fix.contains(&format!("curie cluster surfaces {AGENT_ID}")),
                    "{agent:?} x{matching}: {fix}"
                );
                assert!(
                    !fix.contains(agent),
                    "{agent:?} x{matching}: no command names the agent: {fix}"
                );
                assert!(
                    message.contains(agent),
                    "{agent:?} x{matching}: the message still names it: {message}"
                );
            }
        }
    }

    #[test]
    fn slack_bindings_for_counts_only_slack_bindings_on_that_address() {
        let binding = |kind: &str, address: &str, adapter: &str| ChannelBinding {
            kind: kind.to_string(),
            address: address.to_string(),
            adapter: Some(adapter.to_string()),
            allowed_callers: None,
            allowed_approvers: None,
            trigger_label: None,
        };
        let channels = [
            binding("slack", "C0EXAMPLE1", "default"),
            binding("slack", "C0EXAMPLE1", "other"),
            binding("slack", "C0EXAMPLE2", "default"),
            binding("github", "C0EXAMPLE1", "default"),
        ];
        assert_eq!(super::slack_bindings_for(&channels, "C0EXAMPLE1"), 2);
        assert_eq!(super::slack_bindings_for(&channels, "C0EXAMPLE2"), 1);
        assert_eq!(super::slack_bindings_for(&channels, "C0EXAMPLE3"), 0);
    }

    #[test]
    fn any_other_409_body_is_not_the_unbound_refusal() {
        for body in [
            r#"{"detail":{"code":"something_else"}}"#,
            r#"{"detail":"factory_slack_channel_unbound"}"#,
            r#"{"code":"factory_slack_channel_unbound"}"#,
            "not json factory_slack_channel_unbound",
        ] {
            assert!(
                super::factory_slack_unbound_refusal(
                    body,
                    "local",
                    "acme-bot",
                    AGENT_ID,
                    "C0EXAMPLE1",
                    0,
                )
                .is_none(),
                "{body}"
            );
        }
    }

    /// One percent-decoding pass, as the API applies to the request path and
    /// then to the address segment.
    fn percent_decode(text: &str) -> String {
        let bytes = text.as_bytes();
        let mut out = Vec::with_capacity(bytes.len());
        let mut i = 0;
        while i < bytes.len() {
            if bytes[i] == b'%'
                && i + 2 < bytes.len()
                && bytes[i + 1].is_ascii_hexdigit()
                && bytes[i + 2].is_ascii_hexdigit()
            {
                let hex = std::str::from_utf8(&bytes[i + 1..i + 3]).expect("hex digits");
                out.push(u8::from_str_radix(hex, 16).expect("hex digits"));
                i += 3;
                continue;
            }
            out.push(bytes[i]);
            i += 1;
        }
        String::from_utf8(out).expect("decoded test addresses are UTF-8")
    }

    /// The address segment of a binding memory URL as it goes on the wire.
    fn wire_address(kind: &str, address: &str) -> String {
        let url = super::memory_state_url("http://api.invalid", "a", Some((kind, address)), None)
            .expect("memory URL builds");
        let path = url.path().to_string();
        let segments: Vec<&str> = path.split('/').collect();
        assert_eq!(segments.len(), 8, "{path}");
        segments[6].to_string()
    }

    /// An address with no `%` or `/` (a mail address, a Slack channel) goes out
    /// byte for byte as the single segment push the CLI sent before, so an API
    /// that decodes the segment only once still reads it; an `owner/name` and a
    /// literal `%` survive the API's two decodes as one segment.
    #[test]
    fn binding_address_segment_keeps_the_old_wire_and_round_trips() {
        for (kind, address) in [("mail", "ops@example.com"), ("slack", "C0123ABCD")] {
            let mut old = reqwest::Url::parse("http://api.invalid").expect("parses");
            old.path_segments_mut().expect("segments").push(address);
            assert_eq!(
                wire_address(kind, address),
                old.path().trim_start_matches('/')
            );
        }
        for address in [
            "acme-corp/widgets",
            "50%off",
            "a%2Fb/c",
            "inbox@x.example?v=1#r%25",
        ] {
            let wire = wire_address("github", address);
            let routed = percent_decode(&wire);
            assert!(!routed.contains('/'), "{wire} splits at routing");
            assert_eq!(percent_decode(&routed), address, "{wire}");
        }
    }

    /// The pre-dispatch span guard allows exactly the cap (#1948): 1,000 hour
    /// buckets from 1970-01-01T00:00:00Z is legal, one more is not.
    #[test]
    fn series_span_guard_enforces_the_point_cap_boundary() {
        prevalidate_series_span(
            "hour",
            Some("1970-01-01T00:00:00Z"),
            Some("1970-02-11T16:00:00Z"),
        )
        .expect("exactly the cap dispatches");
        let error = prevalidate_series_span(
            "hour",
            Some("1970-01-01T00:00:00Z"),
            Some("1970-02-11T17:00:00Z"),
        )
        .expect_err("one bucket over the cap is refused");
        assert!(error.to_string().contains("buckets"));
    }

    /// Wall-clock buckets charge an unaligned window for its partial leading
    /// and trailing buckets (#1948 review): a span of exactly 1,000 hours that
    /// starts mid-hour touches 1,001 hour buckets and must be refused before
    /// dispatch, while the aligned same-length span stays at the cap.
    #[test]
    fn series_span_guard_charges_partial_boundary_buckets() {
        prevalidate_series_span(
            "hour",
            Some("1970-01-01T00:00:00Z"),
            Some("1970-02-11T16:00:00Z"),
        )
        .expect("the aligned cap-length window dispatches");
        let error = prevalidate_series_span(
            "hour",
            Some("1970-01-01T00:30:00Z"),
            Some("1970-02-11T16:30:00Z"),
        )
        .expect_err("the unaligned same-length window touches one more bucket");
        assert!(error.to_string().contains("1001"));

        // A fractional-second end past the cap boundary still opens the
        // boundary's bucket (RFC 3339 accepts fractional seconds, round 3).
        let error = prevalidate_series_span(
            "hour",
            Some("1970-01-01T00:00:00Z"),
            Some("1970-02-11T16:00:00.500Z"),
        )
        .expect_err("a half-second-past-cap end touches one more bucket");
        assert!(error.to_string().contains("1001"));
        prevalidate_series_span(
            "hour",
            Some("1970-01-01T00:00:00Z"),
            Some("1970-02-11T15:00:00.500Z"),
        )
        .expect("a fractional end still under the cap dispatches");

        // A fractional pre-epoch start floors DOWN at nanosecond precision:
        // epoch minus half a second sits in bucket -1, so the same cap-length
        // window touches 1,001 buckets (round 5).
        let error = prevalidate_series_span(
            "hour",
            Some("1969-12-31T23:59:59.500Z"),
            Some("1970-02-11T16:00:00Z"),
        )
        .expect_err("a pre-epoch fractional start opens its partial bucket");
        assert!(error.to_string().contains("1001"));

        // Langfuse's week anchoring is not the epoch, so week carries one
        // safety bucket: an aligned 999-week window is the last allowed.
        prevalidate_series_span(
            "week",
            Some("1970-01-01T00:00:00Z"),
            Some("1989-02-23T00:00:00Z"),
        )
        .expect("999 aligned weeks stay at the cap");
        prevalidate_series_span(
            "week",
            Some("1970-01-01T00:00:00Z"),
            Some("1989-03-02T00:00:00Z"),
        )
        .expect_err("1,000 aligned weeks exceed the cap with the safety bucket");
    }

    /// An absent --start is bounded by the server's default window and an
    /// unparseable bound stays the server's 422 business: neither may invent a
    /// client-side refusal.
    #[test]
    fn series_span_guard_skips_what_the_server_owns() {
        prevalidate_series_span("hour", None, None).expect("absent start stays server-owned");
        prevalidate_series_span(
            "hour",
            Some("not-a-timestamp"),
            Some("2026-01-01T00:00:00Z"),
        )
        .expect("unparseable start stays server-owned");
        prevalidate_series_span("hour", Some("x"), Some("2026-01-01T00:00:00Z"))
            .expect("a too-short value must never panic the guard");
        prevalidate_series_span("hour", Some("19700101"), Some("2026-01-01T00:00:00Z"))
            .expect("a basic-format date this parser does not model stays server-owned");
        prevalidate_series_span(
            "fortnight",
            Some("1970-01-01T00:00:00Z"),
            Some("2026-01-01T00:00:00Z"),
        )
        .expect("unknown granularity stays server-owned");
    }

    /// The API's datetime.fromisoformat accepts lenient timestamp forms the
    /// strict RFC 3339 parser rejects (#1948 scope review). The guard must
    /// parse those forms too, or an over-cap span in an accepted format
    /// reaches the backend unprevalidated. Naive values are assumed UTC for
    /// the estimate; the post-dispatch bound is the backstop for anything
    /// else fromisoformat accepts that this parser does not.
    #[test]
    fn series_span_guard_parses_the_api_lenient_timestamp_forms() {
        for (start, end) in [
            ("1970-01-01", "2026-01-01"),
            ("1970-01-01 00:00:00", "2026-01-01 00:00:00"),
            ("1970-01-01T00:00", "2026-01-01T00:00"),
            ("1970-01-01 00:00", "2026-01-01 00:00"),
            ("1970-01-01T00:00:00", "2026-01-01T00:00:00"),
            ("1970-01-01T00:00Z", "2026-01-01T00:00Z"),
            ("1970-01-01T00:00+00:00", "2026-01-01T00:00+00:00"),
            ("1970-01-01T00:00:00+0000", "2026-01-01T00:00:00+0000"),
        ] {
            let error = prevalidate_series_span("hour", Some(start), Some(end))
                .expect_err("a 56 year hourly window must be refused in every API-accepted form");
            assert!(error.to_string().contains("buckets"), "{start} to {end}");
        }
    }

    /// A --start with no --end is unbounded server-side (the API defaults end
    /// to now), so the guard validates it against the current clock.
    #[test]
    fn series_span_guard_bounds_a_one_sided_start_window() {
        let error = prevalidate_series_span("hour", Some("1970-01-01T00:00:00Z"), None)
            .expect_err("a start of 1970 with no end exceeds the cap against now");
        assert!(error.to_string().contains("now"));
    }

    #[test]
    fn allowlist_entries_accept_owner_repo_and_owner_wildcard() {
        validate_allowlist_entry("acme-corp/acme-bot").expect("exact repo");
        validate_allowlist_entry("acme-labs/*").expect("owner wildcard");
        assert!(validate_allowlist_entry("not a repo").is_err());
        assert!(validate_allowlist_entry("acme-corp/").is_err());
        assert!(validate_allowlist_entry("*/acme-bot").is_err());
    }

    #[test]
    fn create_agent_body_omits_repo_unless_asked() {
        // A value the caller did not pass is not a binding the caller intended.
        // The column is no longer unique (ADR-0091, migration 0018), so an
        // unsolicited value would silently bind rather than 409.
        let body = wire(&agent_create_body(
            "bot",
            ChannelBindingWrite {
                kind: "slack".into(),
                address: "C0EXAMPLE1".into(),
                adapter: None,
                endpoint: None,
                trigger_label: None,
            },
            None,
        ));
        assert_eq!(body["name"], "bot");
        assert_eq!(body["channel"]["kind"], "slack");
        assert_eq!(body["channel"]["address"], "C0EXAMPLE1");
        assert!(body.get("repo_full_name").is_none());
    }

    #[test]
    fn create_agent_body_binds_the_repo_when_asked() {
        // Creation is the first chance to bind, and the only one that needs no
        // second request: AgentUpdate carries repo_full_name too (#1194).
        let body = wire(&agent_create_body(
            "bot",
            ChannelBindingWrite {
                kind: "slack".into(),
                address: "C0EXAMPLE1".into(),
                adapter: None,
                endpoint: None,
                trigger_label: None,
            },
            Some("acme/bundle"),
        ));
        assert_eq!(body["repo_full_name"], "acme/bundle");
    }

    #[test]
    fn agent_update_body_omits_both_when_neither_is_asked() {
        // Omission is how the wire says "leave this alone", so a PATCH with
        // nothing to change carries nothing at all.
        let body = wire(&agent_update_body(None));
        assert!(
            body.as_object().expect("an object").is_empty(),
            "was {body}"
        );
    }

    #[test]
    fn agent_update_body_carries_only_what_was_asked() {
        // Each absent key must be ABSENT, never an explicit null: the router
        // guards both fields behind `is not None`, and Pydantic decodes a null
        // and an omitted key identically, so a null would read as "omitted"
        // while looking on the wire like an intent to clear (#1071).
        let repo = wire(&agent_update_body(Some("acme/bundle")));
        assert_eq!(repo["repo_full_name"], "acme/bundle");
    }

    #[test]
    fn agent_update_body_never_emits_channel() {
        // `AgentUpdate.channel` is retired: bindings move through
        // `POST /agents/{id}/channels`. A body that still carries the key does
        // not merely send something unnecessary, it 422s the whole PATCH --
        // taking the repo bind travelling beside it down with it.
        for body in [
            wire(&agent_update_body(None)),
            wire(&agent_update_body(Some("acme/bundle"))),
        ] {
            assert!(
                body.get("channel").is_none() && body.get("channels").is_none(),
                "no binding key belongs in an AgentUpdate body: {body}"
            );
        }
        assert_eq!(
            wire(&agent_update_body(Some("acme/bundle"))),
            serde_json::json!({"repo_full_name": "acme/bundle"}),
            "the repo bind is the only thing left in this body"
        );
    }

    #[test]
    fn add_channel_body_shape() {
        // The subresource takes the PAIR and nothing else. Exact equality is
        // the assertion, so a stray `agent_id` echoed back into the body, or a
        // bare address string standing in for the pair, both fail.
        assert_eq!(
            wire(&add_channel_body("slack", "C0EXAMPLE1", None, None, None)),
            serde_json::json!({"kind": "slack", "address": "C0EXAMPLE1"})
        );
        // The kind is never inferred: a non-Slack ingress passes through
        // verbatim, which is the whole point of a channel-neutral binding.
        assert_eq!(
            wire(&add_channel_body(
                "email",
                "ops@example.com",
                None,
                None,
                None
            )),
            serde_json::json!({"kind": "email", "address": "ops@example.com"})
        );
    }

    #[test]
    fn add_channel_body_carries_a_bare_slack_identity() {
        // ADR-0168 decision 3: a Slack identity travels alone, with no
        // endpoint -- Slack is an in-process ingress, so it has nothing to
        // configure a transport for.
        assert_eq!(
            wire(&add_channel_body(
                "slack",
                "C0EXAMPLE1",
                None,
                Some("default"),
                None,
            )),
            serde_json::json!({"kind": "slack", "address": "C0EXAMPLE1", "adapter": "default"})
        );
    }

    #[test]
    fn add_channel_body_sends_a_non_slack_route_whole() {
        // A non-Slack route's endpoint and adapter travel together.
        assert_eq!(
            wire(&add_channel_body(
                "discord",
                "111111111111111111",
                Some("https://discord-adapter.example.com/replies"),
                Some("discord-main"),
                None,
            )),
            serde_json::json!({
                "kind": "discord",
                "address": "111111111111111111",
                "endpoint": "https://discord-adapter.example.com/replies",
                "adapter": "discord-main",
            })
        );
    }

    #[test]
    fn channel_binding_without_adapter_deserializes_to_none() {
        // A platform release that predates ADR-0168 decision 3 never sent the
        // key at all; `#[serde(default)]` must still parse that row.
        let binding: ChannelBinding =
            serde_json::from_str(r#"{"kind":"slack","address":"C0EXAMPLE1"}"#)
                .expect("an old-shape binding must still deserialize");
        assert_eq!(binding.adapter, None);
    }

    #[test]
    fn mint_token_body_carries_the_adapter_when_known() {
        assert_eq!(
            wire(&mint_channel_token_body(
                "slack",
                "C0EXAMPLE1",
                Some("second"),
                3600
            )),
            serde_json::json!({
                "kind": "slack",
                "address": "C0EXAMPLE1",
                "adapter": "second",
                "ttl_s": 3600,
            })
        );
    }

    #[test]
    fn named_adapter_drops_only_the_default_slack_identity() {
        let binding = |kind: &str, adapter: Option<&str>| ChannelBinding {
            kind: kind.into(),
            address: "C0EXAMPLE1".into(),
            adapter: adapter.map(str::to_string),
            allowed_callers: None,
            allowed_approvers: None,
            trigger_label: None,
        };
        assert_eq!(binding("slack", Some("default")).named_adapter(), None);
        assert_eq!(
            binding("slack", Some("second")).named_adapter(),
            Some("second")
        );
        assert_eq!(binding("slack", None).named_adapter(), None);
        // "default" names an identity only on Slack; elsewhere it is a slug.
        assert_eq!(
            binding("email", Some("default")).named_adapter(),
            Some("default")
        );
    }

    #[test]
    fn mint_token_body_omits_the_adapter_when_unknown() {
        // Omission resolves the way the platform did before the identity
        // existed (ADR-0168 decision 3).
        assert_eq!(
            wire(&mint_channel_token_body(
                "email",
                "ops@example.com",
                None,
                3600
            )),
            serde_json::json!({"kind": "email", "address": "ops@example.com", "ttl_s": 3600})
        );
    }

    // @spec ADR-0168 d8
    #[test]
    fn a_resolved_target_from_an_older_api_means_default_and_every_connector() {
        let target: ResolvedTarget =
            serde_json::from_str(r#"{"agent":"acme-bot","env":"prod","slack_channel":null}"#)
                .expect("an API without the fields still decodes");
        assert_eq!(target.identity, DEFAULT_SLACK_IDENTITY);
        assert_eq!(target.connectors, None);
    }

    // @spec ADR-0168 d8
    #[test]
    fn a_resolved_target_carries_the_identity_and_the_allowlist() {
        let target: ResolvedTarget = serde_json::from_str(
            r#"{"agent":"acme-bot","env":"prod","slack_channel":null,
                "identity":"ops-bot","connectors":["grafana"]}"#,
        )
        .unwrap();
        assert_eq!(target.identity, "ops-bot");
        assert_eq!(target.connectors, Some(vec!["grafana".to_string()]));
        let empty: ResolvedTarget =
            serde_json::from_str(r#"{"env":"dev","identity":"default","connectors":[]}"#).unwrap();
        assert_eq!(empty.connectors, Some(Vec::new()));
    }

    // @spec ADR-0168 d8
    #[test]
    fn a_listed_target_decodes_the_same_two_fields() {
        let listed: ListedTargets = serde_json::from_str(
            r#"{"targets":[{"name":"dev","agent":"a","env":"dev","slack_channel":null},
                           {"name":"prod","agent":"b","env":"prod","slack_channel":null,
                            "identity":"ops-bot","connectors":[]}]}"#,
        )
        .unwrap();
        assert_eq!(listed.targets[0].identity, DEFAULT_SLACK_IDENTITY);
        assert_eq!(listed.targets[0].connectors, None);
        assert_eq!(listed.targets[1].identity, "ops-bot");
        assert_eq!(listed.targets[1].connectors, Some(Vec::new()));
    }

    #[test]
    fn https_is_always_secure() {
        assert!(!is_insecure_endpoint("https://api.example.com"));
        assert!(!is_insecure_endpoint("HTTPS://API.EXAMPLE.COM"));
    }

    // #3557: the stored install key replaces the sentinel only on loopback.
    #[test]
    fn stored_key_replaces_the_sentinel_for_a_loopback_destination() {
        use crate::message::DEFAULT_API_KEY;
        for url in [
            "http://localhost:28080",
            "http://LOCALHOST",
            "http://127.0.0.1:28080",
            "http://127.9.8.7:28080",
            "http://[::1]:28080",
        ] {
            assert_eq!(
                api_key_for_destination(url, DEFAULT_API_KEY, || Some("stored-placeholder".into())),
                "stored-placeholder",
                "{url}"
            );
        }
        // Nothing stored, or an empty store value, keeps the sentinel.
        assert_eq!(
            api_key_for_destination("http://localhost:28080", DEFAULT_API_KEY, || None),
            DEFAULT_API_KEY
        );
        assert_eq!(
            api_key_for_destination("http://localhost:28080", DEFAULT_API_KEY, || Some(
                String::new()
            )),
            DEFAULT_API_KEY
        );
    }

    #[test]
    fn stored_key_never_reaches_a_remote_destination() {
        use crate::message::DEFAULT_API_KEY;
        for url in [
            "http://api.example.com",
            "https://api.example.com:8443",
            "http://0.0.0.0:28080",
            "http://api.localhost:28080",
            "http://localhost.example.com",
            "http://10.0.0.5:28080",
            "not a url",
        ] {
            assert_eq!(
                api_key_for_destination(url, DEFAULT_API_KEY, || panic!(
                    "the store must not be read for {url}"
                )),
                DEFAULT_API_KEY,
                "{url}"
            );
        }
    }

    #[test]
    fn an_explicit_key_is_sent_as_given_even_on_loopback() {
        assert_eq!(
            api_key_for_destination("http://127.0.0.1:28080", "explicit-placeholder", || panic!(
                "the store must not be read for an explicit key"
            )),
            "explicit-placeholder"
        );
    }

    #[test]
    fn http_to_loopback_is_allowed() {
        for url in [
            "http://localhost:8000",
            "http://localhost",
            "http://127.0.0.1:8000",
            "http://[::1]:8000",
            "http://0.0.0.0:8000",
            "http://api.localhost",
        ] {
            assert!(!is_insecure_endpoint(url), "expected {url} to be allowed");
        }
    }

    #[test]
    fn http_to_remote_host_is_insecure() {
        for url in [
            "http://api.example.com",
            "http://api.example.com:8000/v1",
            "http://10.0.0.5:8000",
        ] {
            assert!(is_insecure_endpoint(url), "expected {url} to warn");
        }
    }
}

#[cfg(test)]
mod skew_tests {
    use super::is_unrouted;
    use reqwest::StatusCode;

    #[test]
    fn a_bare_fastapi_404_is_read_as_a_missing_endpoint() {
        // This is exactly what an older platform returns for a path it does not
        // route, and it is the only signal that the CLI is newer than the API.
        assert!(is_unrouted(
            StatusCode::NOT_FOUND,
            r#"{"detail":"Not Found"}"#
        ));
    }

    #[test]
    fn a_handler_404_is_not_mistaken_for_a_missing_endpoint() {
        // The endpoint exists and ran; the resource is absent. Telling the
        // operator to upgrade here would send them down entirely the wrong path.
        assert!(!is_unrouted(
            StatusCode::NOT_FOUND,
            r#"{"detail":"version not found"}"#
        ));
        assert!(!is_unrouted(
            StatusCode::NOT_FOUND,
            r#"{"detail":"no target named 'prod' in deploy.yaml. Declared: dev"}"#
        ));
    }

    #[test]
    fn other_statuses_are_never_a_skew_signal() {
        for s in [
            StatusCode::OK,
            StatusCode::UNAUTHORIZED,
            StatusCode::BAD_GATEWAY,
        ] {
            assert!(!is_unrouted(s, r#"{"detail":"Not Found"}"#));
        }
    }

    #[test]
    fn a_non_json_body_is_not_a_skew_signal() {
        // A proxy or ingress can return an HTML 404 that means something else
        // entirely; guessing "upgrade your platform" from it would be wrong.
        assert!(!is_unrouted(StatusCode::NOT_FOUND, "<html>404</html>"));
    }
}
