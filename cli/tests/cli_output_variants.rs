//! Every variant of every `CliOutput` **enum** must have its `to_json()`
//! validated against the schema `cli/schema/index.json` maps it to (issue #965,
//! follow-up to #955).
//!
//! #955 gave `MessageOutcomeOutput` a per-variant exhaustiveness gate, but wired
//! it to that one enum **by name** -- 1 of the 19 `CliOutput` enums. For the other
//! 18 the escape that caused #955 stayed open: an arm whose `to_json()` inlines a
//! payload that does not match the mapped schema fails nothing.
//!
//! This file closes that by discovering the population instead of naming it, in
//! the shape `support/schema_inventory.rs` already uses:
//!
//! 1. A source walk finds every `impl CliOutput for T` in `cli/src`.
//! 2. `enum_variants::variant_names_in_file` reports T's variants; a T with none is a
//!    struct, not an enum, and is out of scope here (its single `to_json()` is
//!    covered by the per-result tests in `json_contract.rs`).
//! 3. `SAMPLES` below carries one constructed instance per variant. The two
//!    coverage tests assert the registry matches the discovered set **by name**
//!    in both directions, so a new enum or a new variant fails loudly rather than
//!    passing vacuously.
//!
//! Why a registry and not more `syn`: discovery is purely syntactic (which is why
//! it is derived), but *constructing* a variant is not -- that needs the field
//! types, which is type inference, the same wall `support/emit_parity.rs`
//! documents. The registry is the seam that supplies instances; the AST supplies
//! the expectation. Neither can drift silently, because each is checked against
//! the other.
//!
//! No production type was widened for test reach (an explicit #965 acceptance
//! criterion): all 19 enums are already `pub` in `pub mod`s, and the two payloads
//! that are not directly constructible here are built through their own
//! `Deserialize` impls rather than by exposing fields.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::OnceLock;

use curie::api::{
    AgentAccessPolicy, ApprovalRecord, ChannelBinding, CodingInstructionsApplication,
    CodingInstructionsStatus, EnrollmentState, HookFireRecord, HookWakeRotation, HookWakeSecret,
    MemoryEntry, MetricPoint, MetricSeries, MetricsSummary, PersonalEnrollmentStatus,
    PersonalEnrollmentTeardown, ScheduleList, Version,
};
use curie::channel_token::ChannelTokenOutput;
use curie::commands::{
    AccessPolicyOutput, AccountLinksOutput, ActionsOutput, ApprovalsOutput, BudgetOutput,
    CallersOutput, ChannelsOutput, CodingInstructionsOutput, CoworkerTeamsBackfillOutput,
    CoworkerTeamsBackfillSummary, DeleteOutput, DirectoryOutput, FactoryAutonomyOutput,
    FactoryProgressOutput, HookFireOutput, HookOutput, KillOutput, MemoryChannel, MemoryOutput,
    MemoryRulesOutput, OverridesOutput, PublicationPolicyOutput, ResetThreadOutput, ResumeOutput,
    SchedulesOutput, SkillApprovalsOutput, SubscriptionOutput, SubscriptionVerb, VersionsOutput,
    WakeKeyOutput, WorkItemsOutput,
};
use curie::comms::CommsOutput;
use curie::factory_intake::FactoryIntakeOutput;
use curie::factory_quickstart::QuickstartOutput;
use curie::github_app::GithubAppOutput;
use curie::installation::ApplyOutput;
use curie::local::{
    LocalDownOutput, LocalRebuildOutput, LocalStatusOutput, LocalUpOutput, ModelMode,
};
use curie::message::MessageOutcomeOutput;
use curie::migrate_store::MigrateStoreOutput;
use curie::observability::{Endpoint, ObservabilityMetricsOutput, ObservabilityOutput};
use curie::ops::{
    ClusterDownOutput, ClusterRollbackOutput, ClusterStatus, ClusterStatusOutput, ClusterUpOutput,
    ClusterUpgradeOutput,
};
use curie::ui::{CliOutput, DryRunPlan};
use syn::visit::Visit;

use crate::support::enum_variants;

// ---------------------------------------------------------------------------
// Discovery: the expectation side, derived from the source AST.
// ---------------------------------------------------------------------------

fn cli_srcs() -> Vec<(String, String)> {
    let dir = format!("{}/src", env!("CARGO_MANIFEST_DIR"));
    let mut paths = Vec::new();
    collect_rs_paths(std::path::Path::new(&dir), &mut paths);
    paths.sort();
    let mut out = Vec::new();
    for path in paths {
        let name = path.file_name().unwrap().to_string_lossy().to_string();
        out.push((name, std::fs::read_to_string(&path).expect("read source")));
    }
    assert!(!out.is_empty(), "cli/src must contain .rs sources");
    out
}

/// Recursively collect every `.rs` file under `dir`, subdirectories included
/// (`cli/src/ops/*.rs` since the ops module split).
fn collect_rs_paths(dir: &std::path::Path, out: &mut Vec<std::path::PathBuf>) {
    for entry in
        std::fs::read_dir(dir).unwrap_or_else(|e| panic!("read_dir {}: {e}", dir.display()))
    {
        let entry = entry.unwrap_or_else(|e| panic!("read_dir entry in {}: {e}", dir.display()));
        let path = entry.path();
        if path.is_dir() {
            collect_rs_paths(&path, out);
        } else if path.extension().and_then(|e| e.to_str()) == Some("rs") {
            out.push(path);
        }
    }
}

/// Every `impl CliOutput for T` where T is declared as an `enum`, mapped to its
/// variant names. Purely syntactic, so it cannot drift from the source.
fn discovered_enums() -> BTreeMap<String, BTreeSet<String>> {
    static DISCOVERED: OnceLock<BTreeMap<String, BTreeSet<String>>> = OnceLock::new();
    DISCOVERED.get_or_init(discover_enums).clone()
}

#[derive(Default)]
struct OutputDeclarations {
    impls: BTreeSet<String>,
    enums: BTreeSet<String>,
}

impl<'ast> Visit<'ast> for OutputDeclarations {
    fn visit_item_impl(&mut self, node: &'ast syn::ItemImpl) {
        if node
            .trait_
            .as_ref()
            .and_then(|(path, _)| path.segments.last())
            .is_some_and(|segment| segment.ident == "CliOutput")
        {
            if let syn::Type::Path(path) = node.self_ty.as_ref() {
                if let Some(segment) = path.path.segments.last() {
                    self.impls.insert(segment.ident.to_string());
                }
            }
        }
        syn::visit::visit_item_impl(self, node);
    }

    fn visit_item_enum(&mut self, node: &'ast syn::ItemEnum) {
        self.enums.insert(node.ident.to_string());
        syn::visit::visit_item_enum(self, node);
    }
}

fn discover_enums() -> BTreeMap<String, BTreeSet<String>> {
    let mut parsed = Vec::new();
    let mut impls = BTreeSet::new();
    for (name, src) in cli_srcs() {
        let file = syn::parse_file(&src).unwrap_or_else(|error| {
            panic!("cannot enumerate CliOutput variants in {name}: {error}")
        });
        let mut declarations = OutputDeclarations::default();
        declarations.visit_file(&file);
        impls.extend(declarations.impls);
        parsed.push((file, declarations.enums));
    }
    assert!(
        !impls.is_empty(),
        "no `impl CliOutput for T` found in cli/src: discovery is broken, so every \
         assertion below would pass vacuously"
    );

    let mut found: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
    for (file, enums) in parsed {
        for name in enums.intersection(&impls) {
            let variants = enum_variants::variant_names_in_file(&file, name);
            found.entry(name.clone()).or_default().extend(variants);
        }
    }
    assert!(
        found.len() > 1,
        "expected many CliOutput enums, found {}: discovery regressed to the \
         single-enum scope #965 exists to replace",
        found.len()
    );
    found
}

// ---------------------------------------------------------------------------
// Samples: the instance side. One constructed value per variant.
// ---------------------------------------------------------------------------

/// `(variant name as spelled in the enum, that variant's `to_json()`)`.
type VariantJson = (&'static str, serde_json::Value);

/// Pair each constructed sample with the variant name it stands for. The name is
/// written next to the constructor, so a mismatch is visible in review and a
/// missing variant is caught by the coverage test rather than by inspection.
macro_rules! samples {
    ($( $variant:literal => $ctor:expr ),* $(,)?) => {
        vec![ $( ($variant, $ctor.to_json()) ),* ]
    };
}

fn autonomy_context() -> curie::commands::AutonomyContext {
    curie::commands::AutonomyContext {
        tier: "cluster",
        agent_id: "agent-1".to_string(),
        connection: Vec::new(),
        policy: curie::commands::AutonomyPolicy::from_value(&serde_json::json!({
            "version": 2,
            "default": {
                "level": 2,
                "updated_by": {"id": "platform-key", "login": "platform key"},
                "updated_at": "2026-12-01T00:00:00Z",
            },
            "workflows": [{
                "repository": {"kind": "github", "host": "github.com", "project_id": "1", "path": "acme/app"},
                "workflow_id": 7,
                "override": "inherit",
                "effective": {"level": 2, "source": "default"},
                "enrolled_at": "2026-12-01T00:00:00Z",
                "updated_by": {"id": "platform-key", "login": "platform key"},
                "updated_at": "2026-12-01T00:00:00Z",
            }],
            "levels": [{"level": 2, "name": "Guided", "description": "Decide details."}],
            "always_ask": "Architectural and unknown scope always ask.",
        }))
        .expect("a valid readback"),
    }
}

fn autonomy_override() -> curie::commands::FactoryAutonomyChange {
    curie::commands::FactoryAutonomyChange::Override {
        repository: curie::commands::AutonomyRepositoryIdentity {
            kind: "github".to_string(),
            host: "github.com".to_string(),
            project_id: "1".to_string(),
        },
        workflow_id: 7,
        value: curie::commands::AutonomyOverride::Level(4),
    }
}

fn plan() -> DryRunPlan {
    DryRunPlan {
        lines: vec!["a planned step".to_string()],
    }
}

fn personal_enrollment(state: EnrollmentState, version: Option<i64>) -> PersonalEnrollmentStatus {
    PersonalEnrollmentStatus {
        state,
        generation: version,
        version,
        teardown: PersonalEnrollmentTeardown {
            pending_runtimes: 1,
            pending_custody_cleanup: 0,
        },
    }
}

fn version() -> Version {
    serde_json::from_value(serde_json::json!({
        "id": "11111111-1111-4111-8111-111111111111",
        "version_label": "v1",
        "commit_sha": "abc1234",
        "created_at": "2026-01-01T00:00:00Z",
    }))
    .expect("Version mirror deserializes from its own wire shape")
}

fn memory_entry() -> MemoryEntry {
    serde_json::from_value(serde_json::json!({
        "index": 0,
        "content": "remembered fact",
        "version": 1,
    }))
    .expect("MemoryEntry mirror deserializes from its own wire shape")
}

fn approval_record() -> ApprovalRecord {
    serde_json::from_value(serde_json::json!({
        "id": "22222222-2222-4222-8222-222222222222",
        "author": "U123",
        "status": "pending",
        "conversation_id": "1700000000.000100",
        "summary": "approve the deploy",
    }))
    .expect("ApprovalRecord mirror deserializes from its own wire shape")
}

fn work_item_outcome() -> Box<curie::api::WorkItemOutcome> {
    Box::new(
        serde_json::from_value(serde_json::json!({
            "id": "33333333-3333-4333-8333-333333333333",
            "agent_id": "44444444-4444-4444-8444-444444444444",
            "origin": "ci_signal",
            "origin_workflow_id": 7,
            "tenant_id": "55555555-5555-4555-8555-555555555555",
            "model_auth_mode": "personal",
            "owner_principal_id": "66666666-6666-4666-8666-666666666666",
            "enrollment_generation": 3,
            "tracker": {
                "kind": "github",
                "host": "github.com",
                "scope_id": "1001",
                "issue_id": "2577",
                "display_key": null,
                "url": "https://github.com/curie-eng/curie/issues/2577"
            },
            "repository": {
                "code_host_kind": "github",
                "host": "github.com",
                "project_id": "1001",
                "path": "curie-eng/curie"
            },
            "cancelled_at": null,
            "created_at": "2026-01-01T00:00:00Z",
            "updated_at": "2026-01-01T00:05:00Z",
            "state": "published",
            "actionable_cause": "",
            "objective": "ship the work-items verb",
            "objective_truncated": false,
            "requester": "U123",
            "pr": {"number": 42, "url": "https://github.com/curie-eng/curie/pull/42", "status": "merged"},
            "publication": {"status": "published", "revision_number": 1, "approval_status": "approved"},
            "correctness": {"asserted": false, "owner": "bundle"},
            "ci": {"state": "passing", "reason": null, "head_sha": "abc1234", "observed_at": "2026-01-01T00:04:00Z"},
            "ci_observation": {
                "status": "observing",
                "head_sha": "abc1234",
                "reason": null,
                "created_at": "2026-01-01T00:03:00Z",
                "expires_at": "2026-01-02T00:03:00Z",
                "observed_at": null
            },
            "requests": [
                {
                    "tenant_id": "55555555-5555-4555-8555-555555555555",
                    "model_auth_mode": "personal",
                    "owner_principal_id": "66666666-6666-4666-8666-666666666666",
                    "enrollment_generation": 3,
                    "sequence": 1,
                    "status": "completed",
                    "created_at": "2026-01-01T00:00:00Z",
                    "wait_deadline": "2026-01-01T00:10:00Z",
                    "started_at": "2026-01-01T00:01:00Z",
                    "execution_deadline": "2026-01-01T00:20:00Z",
                    "terminal_at": "2026-01-01T00:05:00Z",
                    "terminal_cause": "success",
                    "termination_observation": null,
                    "capacity_deferrals": 0,
                    "last_deferral_reason": null
                }
            ],
            "memory_rules": {
                "state": "absent",
                "count": 0,
                "rule_numbers": [],
                "sha256": null,
                "format_version": null
            }
        }))
        .expect("WorkItemOutcome mirror deserializes from its own wire shape"),
    )
}

/// One `ActionOut` row as `GET /actions` serializes it, decoded through the
/// mirror (which drops `prior_state`/`post_state`).
fn action_record() -> curie::api::ActionRecord {
    serde_json::from_value(serde_json::json!({
        "id": "11111111-1111-4111-8111-111111111111",
        "agent_id": "44444444-4444-4444-8444-444444444444",
        "conversation_id": "thread-1",
        "call_id": "call-1",
        "tool": "scale_deployment",
        "arguments": {"name": "web", "replicas": 3},
        "result": {"ok": true},
        "prior_state": {"kid": "kid-1", "ciphertext": "sealed"},
        "post_state": null,
        "target": {"kind": "deployment", "name": "web"},
        "detail": null,
        "gate_approval_id": null,
        "status": "succeeded",
        "dedupe_key": "event-1:call-1",
        "created_at": "2026-01-01T00:00:00Z",
        "completed_at": "2026-01-01T00:00:01Z",
        "undone_at": null,
        "undone_by": null,
        "undoable": true,
    }))
    .expect("ActionRecord mirror deserializes from its own wire shape")
}

/// One `ExecutionOut` row as `GET /action-executions/{id}` serializes it: a
/// refused restore, so the receipt's `code` is populated.
fn action_execution() -> curie::api::ActionExecution {
    serde_json::from_value(serde_json::json!({
        "id": "66666666-6666-4666-8666-666666666666",
        "kind": "restore",
        "state": "refused",
        "agent_id": "44444444-4444-4444-8444-444444444444",
        "connector": "reference-reversible",
        "tool": "restore",
        "subject_action_id": "11111111-1111-4111-8111-111111111111",
        "requested_by": "U123",
        "attempt": 1,
        "lease_owner": null,
        "lease_expires_at": null,
        "refusal_code": "connector_digest_unavailable",
        "failure_code": null,
        "dispatched_at": null,
        "finished_at": "2026-01-01T00:05:00Z",
        "created_at": "2026-01-01T00:04:00Z",
    }))
    .expect("ActionExecution mirror deserializes from its own wire shape")
}

fn work_item_list() -> curie::api::WorkItemList {
    curie::api::WorkItemList {
        items: vec![*work_item_outcome()],
        limit: 50,
        truncated: false,
    }
}

/// Locked `GET /schedules` body, including `last_outcome` `failed`.
fn locked_schedule_list() -> serde_json::Value {
    serde_json::json!({
        "schedules": [
            {
                "agent": "acme-bot",
                "agent_id": "00000000-0000-0000-0000-000000000001",
                "bundle_error": null,
                "hooks": [
                    {
                        "name": "nightly-cleanup",
                        "trigger": "cron",
                        "schedule": "30 2 * * *",
                        "zone": "UTC",
                        "last_fire_at": "2026-09-25T02:30:00Z",
                        "last_outcome": "failed",
                        "last_reason": null,
                        "last_manual_fire_at": null,
                        "last_manual_outcome": null,
                        "last_manual_reason": null,
                        "paused": false
                    }
                ]
            }
        ]
    })
}

fn cluster_status() -> Box<ClusterStatus> {
    Box::new(ClusterStatus {
        namespace: "curie".to_string(),
        revision: "1".to_string(),
        release_state: "deployed".to_string(),
        release_found: true,
        release_missing_note: None,
        pods: Vec::new(),
        ready: 0,
        total: 0,
        unhealthy: Vec::new(),
        warnings: Vec::new(),
        pods_listed: true,
        urls: Vec::new(),
        upgrade: curie::ops::UpgradeStatusView::idle(None),
        delivery: curie::completion_outbox::Report::unknown(),
        credentials: Vec::new(),
        factory_model_auth_mode: None,
    })
}

/// Every discovered enum, with one constructed sample per variant.
fn registry() -> BTreeMap<&'static str, Vec<VariantJson>> {
    let mut m: BTreeMap<&'static str, Vec<VariantJson>> = BTreeMap::new();

    m.insert(
        "KillOutput",
        samples![
            "DryRun" => KillOutput::DryRun(plan()),
            "Done" => KillOutput::Done { agent: "a".to_string(), killed: true },
        ],
    );
    m.insert(
        "ResumeOutput",
        samples![
            "DryRun" => ResumeOutput::DryRun(plan()),
            "Done" => ResumeOutput::Done { agent: "a".to_string(), killed: false },
        ],
    );
    m.insert(
        "BudgetOutput",
        samples![
            "DryRun" => BudgetOutput::DryRun(plan()),
            "Done" => BudgetOutput::Done { agent: "a".to_string(), max_usd_per_run: Some(1.5), max_output_tokens_per_run: Some(64000), defaults: Default::default() },
        ],
    );
    m.insert(
        "OverridesOutput",
        samples![
            "DryRun" => OverridesOutput::DryRun(plan()),
            // Both nullable fields carry a value here, and the null case rides
            // the schema's `["string","null"]` type plus the round-trip tests
            // in api_lifecycle.rs -- a sample per VARIANT is what this gate
            // wants, not a sample per field state.
            "Done" => OverridesOutput::Done {
                agent: "a".to_string(),
                model: Some("kimi-k2".to_string()),
                reviewer_model: Some("claude-opus-5-5".to_string()),
                thinking: Some("adaptive".to_string()),
                execution_deadline_seconds: Some(90),
                runner_resources: None,
                memory_writes: true,
                memory_rule_proposals: true,
                changed: true,
            },
        ],
    );
    m.insert(
        "PublicationPolicyOutput",
        samples![
            "DryRun" => PublicationPolicyOutput::DryRun(plan()),
            "Done" => PublicationPolicyOutput::Done {
                agent: "acme-bot".to_string(),
                publication_policy: "approve".to_string(),
                publication_policy_version: 1,
                publication_draft: false,
                publication_branch_prefix: None,
                changed: false,
            },
        ],
    );
    m.insert(
        "FactoryAutonomyOutput",
        samples![
            "Read" => FactoryAutonomyOutput::Read(autonomy_context()),
            "DryRun" => FactoryAutonomyOutput::DryRun {
                context: autonomy_context(),
                change: curie::commands::FactoryAutonomyChange::Default { level: 3 },
                request: curie::commands::factory_autonomy_request(
                    "agent-1",
                    &curie::commands::FactoryAutonomyChange::Default { level: 3 },
                    2,
                ),
            },
            "Written" => FactoryAutonomyOutput::Written {
                context: autonomy_context(),
                change: autonomy_override(),
                request: curie::commands::factory_autonomy_request("agent-1", &autonomy_override(), 2)
                    .expect("a write"),
                changed: true,
            },
            "Conflict" => FactoryAutonomyOutput::Conflict {
                context: autonomy_context(),
                change: autonomy_override(),
                request: curie::commands::factory_autonomy_request("agent-1", &autonomy_override(), 1)
                    .expect("a write"),
            },
        ],
    );
    m.insert(
        "FactoryProgressOutput",
        samples![
            "DryRun" => FactoryProgressOutput::DryRun(plan()),
            "Done" => FactoryProgressOutput::Done {
                agent: "acme-bot".to_string(),
                factory_slack_channel: Some("C0EXAMPLE1".to_string()),
                factory_public_slack_channel: None,
                changed: false,
            },
        ],
    );
    m.insert(
        "AccessPolicyOutput",
        samples![
            "DryRun" => AccessPolicyOutput::DryRun(plan()),
            "Done" => AccessPolicyOutput::Done {
                agent: "a".to_string(),
                policy: AgentAccessPolicy {
                    agent_id: "00000000-0000-0000-0000-0000000000a1".to_string(),
                    tenant_id: "00000000-0000-0000-0000-000000000001".to_string(),
                    invocation_team_id: Some("00000000-0000-0000-0000-0000000000b1".to_string()),
                    approver_team_id: None,
                    version: 1,
                    updated_at: Some("2026-10-14T00:00:00Z".to_string()),
                },
                changed: true,
            },
        ],
    );
    m.insert(
        "AccountLinksOutput",
        samples![
            "DryRun" => AccountLinksOutput::DryRun(plan()),
            "List" => AccountLinksOutput::List {
                tenant_id: "00000000-0000-0000-0000-000000000001".to_string(),
                links: vec![serde_json::json!({
                    "person_id": "00000000-0000-0000-0000-0000000000c1",
                    "provider": "slack",
                    "account_id": "U0EXAMPLE1",
                    "name": null,
                    "source": "provider_event_verified",
                    "link_id": "00000000-0000-0000-0000-0000000000d1",
                })],
            },
            "Removed" => AccountLinksOutput::Removed {
                tenant_id: "00000000-0000-0000-0000-000000000001".to_string(),
                link_id: "00000000-0000-0000-0000-0000000000d1".to_string(),
                revoked_at: "2026-12-29T00:00:00Z".to_string(),
            },
        ],
    );
    m.insert(
        "CallersOutput",
        samples![
            "DryRun" => CallersOutput::DryRun(plan()),
            // A restricted surface; the open (null list) shape is pinned by
            // cli/tests/callers_verb.rs against the same schema.
            "Done" => CallersOutput::Done {
                agent: "a".to_string(),
                surface: ChannelBinding {
                    kind: "slack".to_string(),
                    address: "C0EXAMPLE1".to_string(),
                    adapter: Some("default".to_string()),
                    allowed_callers: Some(vec!["U0EXAMPLE1".to_string()]),
                    allowed_approvers: None,
                    trigger_label: None,
                },
                changed: true,
            },
        ],
    );
    m.insert(
        "DirectoryOutput",
        samples![
            "DryRun" => DirectoryOutput::DryRun(plan()),
            "Done" => DirectoryOutput::Done {
                tenant_id: "00000000-0000-0000-0000-000000000001".into(),
                resource: "people".into(),
                result: serde_json::json!({"items":[],"next_cursor":null}),
            },
        ],
    );
    m.insert(
        "ChannelsOutput",
        samples![
            "DryRun" => ChannelsOutput::DryRun(plan()),
            // The single Done sample keeps plural coverage while deliberately
            // exercising both row shapes for the optional signal: a legacy stored name
            // carries a warning, while a valid channel ID omits it.
            "Done" => ChannelsOutput::Done {
                agent: "a".to_string(),
                channels: vec![
                    ChannelBinding {
                        kind: "slack".to_string(),
                        address: "#legacy-alerts".to_string(),
                        adapter: None,
                        allowed_callers: None,
                        allowed_approvers: None,
                        trigger_label: None,
                    },
                    // A named, non-default identity (ADR-0168 decision 3)
                    // alongside the default-identity row above, so the schema
                    // gate sees both the present and the omitted `adapter`.
                    ChannelBinding {
                        kind: "slack".to_string(),
                        address: "C0EXAMPLE1".to_string(),
                        adapter: Some("ops-secondary".to_string()),
                        allowed_callers: None,
                        allowed_approvers: None,
                        trigger_label: None,
                    },
                    // Tracker bindings carry `trigger_label`: a named one, and
                    // null where the install label serves the binding (#4361).
                    ChannelBinding {
                        kind: "github".to_string(),
                        address: "acme/widgets".to_string(),
                        adapter: None,
                        allowed_callers: None,
                        allowed_approvers: None,
                        trigger_label: Some("curie-factory-fast".to_string()),
                    },
                    ChannelBinding {
                        kind: "github".to_string(),
                        address: "acme/other".to_string(),
                        adapter: None,
                        allowed_callers: None,
                        allowed_approvers: None,
                        trigger_label: None,
                    },
                ],
                changed: true,
            },
        ],
    );
    m.insert(
        "ResetThreadOutput",
        samples![
            "DryRun" => ResetThreadOutput::DryRun(plan()),
            "Done" => ResetThreadOutput::Done {
                agent: "a".to_string(),
                thread_key: "C1:1700000000.000100".to_string(),
                requested: true,
                released: true,
                route_existed: Some(true),
            },
        ],
    );
    m.insert(
        "DeleteOutput",
        samples![
            "DryRun" => DeleteOutput::DryRun(plan()),
            "Done" => DeleteOutput::Done { agent: "a".to_string() },
        ],
    );
    m.insert(
        "VersionsOutput",
        samples![
            "DryRun" => VersionsOutput::DryRun(plan()),
            "Empty" => VersionsOutput::Empty { agent: "a".to_string() },
            "List" => VersionsOutput::List { agent: "a".to_string(), versions: vec![version()] },
        ],
    );
    m.insert(
        "MemoryOutput",
        samples![
            "DryRun" => MemoryOutput::DryRun(plan()),
            "List" => MemoryOutput::List {
                agent: "a".to_string(), entries: vec![memory_entry()], facts: vec![],
            },
            "Deleted" => MemoryOutput::Deleted {
                agent: "a".to_string(),
                id: "fact-0123456789abcdef0123456789abcdef".to_string(),
                scope: "channel".to_string(),
                channel: Some(MemoryChannel {
                    kind: "slack".to_string(), address: "C0EXAMPLE1".to_string(),
                }),
            },
            "Added" => MemoryOutput::Added {
                agent: "a".to_string(),
                index: 0,
                content: "remembered fact".to_string(),
                source: "operator".to_string(),
                fresh_session_required: true,
                message_verb: "local".to_string(),
            },
        ],
    );
    m.insert(
        "MemoryRulesOutput",
        samples![
            "DryRun" => MemoryRulesOutput::DryRun(plan()),
            "Rules" => MemoryRulesOutput::Rules(
                curie::api::parse_memory_rules(memory_rules_vector("list"))
                    .expect("the recorded rule list parses"),
            ),
            "Changed" => MemoryRulesOutput::Changed {
                verb: curie::commands::MemoryRuleVerb::Accept,
                change: Box::new(
                    curie::api::parse_memory_rule_change(memory_rules_vector("accept_binding"))
                        .expect("the recorded binding accept parses"),
                ),
            },
        ],
    );
    m.insert(
        "ApprovalsOutput",
        samples![
            "DryRun" => ApprovalsOutput::DryRun(plan()),
            "Gates" => ApprovalsOutput::Gates {
                agent: "a".to_string(),
                gated_tools: vec!["Bash".to_string()],
                manifest_unreadable: None,
            },
            "Pending" => ApprovalsOutput::Pending {
                agent: "a".to_string(),
                records: vec![approval_record()],
                routes: Default::default(),
                truncated: false,
            },
            "Resolved" => ApprovalsOutput::Resolved { record: approval_record() },
            "OperatorPrincipal" => ApprovalsOutput::OperatorPrincipal {
                delivery: curie::api::OperatorPrincipalDelivery {
                    token: "operator-token".to_string(),
                    subject: "operator@example.com".to_string(),
                    expires_at: "2026-08-31T12:00:00Z".to_string(),
                },
            },
            "RemediationPrincipal" => ApprovalsOutput::RemediationPrincipal {
                delivery: curie::api::OperatorPrincipalDelivery {
                    token: "remediation-token".to_string(),
                    subject: "operator@example.com".to_string(),
                    expires_at: "2026-08-31T12:00:00Z".to_string(),
                },
            },
            "ConsoleLoginCode" => ApprovalsOutput::ConsoleLoginCode {
                delivery: curie::api::ConsoleLoginCodeDelivery {
                    code: "console-login-code".to_string(),
                    subject: "operator@example.com".to_string(),
                    expires_at: "2026-08-31T12:00:00Z".to_string(),
                },
            },
            // Both binding shapes in one sample so the schema gate sees the
            // resolution/notification split and the optional approvers block.
            // Response deserialization is deliberate: transport fields are
            // write-only and must never be constructible in display output.
            "Routes" => ApprovalsOutput::Routes {
                agent: "a".to_string(),
                routes: serde_json::from_value(serde_json::json!({
                    "deal_desk": {
                        "resolution": {"kind": "slack", "address": "C0EXAMPLE1"},
                        "notification": {"kind": "slack", "address": "C0EXAMPLE2"}
                    },
                    "finance": {
                        "resolution": {"kind": "slack", "address": "C0EXAMPLE3"},
                        "approvers": {"group": "S0FINGRP0"}
                    }
                }))
                .expect("approval route response mirror deserializes its display shape"),
            },
            // #2753. The report is forwarded verbatim from the API, so the
            // sample carries the reporter's full shape: the per-row facts and
            // the declaration skeleton the operator fills in.
            "IdentityReport" => ApprovalsOutput::IdentityReport {
                report: serde_json::json!({
                    "approvals": [{
                        "id": "33333333-3333-3333-3333-333333333333",
                        "agent_id": "11111111-1111-1111-1111-111111111111",
                        "status": "pending",
                        "route": "explicit-reviewers",
                        "reply_kind": "email",
                        "reply_adapter": serde_json::Value::Null,
                        "reply_channel": "ops@example.com",
                        "card_channel": serde_json::Value::Null,
                        "has_reply_placeholder": false,
                        "created_at": "2026-09-18T09:00:00Z",
                        "facts": ["card_identity_missing", "reply_identity_unreconstructable"]
                    }],
                    "declarations": [{
                        "approval_id": "33333333-3333-3333-3333-333333333333",
                        "reply_kind": serde_json::Value::Null,
                        "reply_adapter": serde_json::Value::Null,
                        "actor": serde_json::Value::Null,
                        "reason": serde_json::Value::Null
                    }]
                }),
            },
            "Recovered" => ApprovalsOutput::Recovered {
                outcome: serde_json::from_value(serde_json::json!({
                    "approval_id": "33333333-3333-3333-3333-333333333333",
                    "status": "rejected",
                    "recovery_key": "rk-2753-0001",
                    "reason": "card identity unreconstructable after the upgrade",
                    "actor": "U0OPERATOR",
                    "recovered_at": "2026-09-18T10:00:00Z"
                }))
                .expect("the recovery outcome mirror deserializes ApprovalRecoveryOut"),
            },
        ],
    );
    m.insert(
        "HookFireOutput",
        samples![
            "DryRun" => HookFireOutput::DryRun(plan()),
            "Record" => HookFireOutput::Record(Box::new(
                serde_json::from_value::<HookFireRecord>(serde_json::json!({
                    "id": "22222222-2222-4222-8222-222222222222",
                    "agent_id": "11111111-1111-4111-8111-111111111111",
                    "agent": "acme-bot",
                    "name": "nightly-cleanup",
                    "trigger": "cron",
                    "source": "manual",
                    "reason": null,
                    "slot_utc": "2026-09-26T12:00:00Z",
                    "outcome": "ran",
                    "started_at": "2026-09-26T12:00:00Z",
                    "ended_at": "2026-09-26T12:00:01Z"
                }))
                .unwrap(),
            )),
        ],
    );
    m.insert(
        "WakeKeyOutput",
        samples![
            "DryRun" => WakeKeyOutput::DryRun(plan()),
            "Secret" => WakeKeyOutput::Secret(HookWakeSecret {
                agent_id: "11111111-1111-4111-8111-111111111111".to_string(),
                hook: "queue-ready".to_string(),
                generation: 1,
                secret: "example".to_string(),
            }),
            "Rotation" => WakeKeyOutput::Rotation(HookWakeRotation {
                agent_id: "11111111-1111-4111-8111-111111111111".to_string(),
                hook: "queue-ready".to_string(),
                generation: 2,
            }),
        ],
    );
    m.insert(
        "CodingInstructionsOutput",
        samples![
            "DryRun" => CodingInstructionsOutput::DryRun(plan()),
            "Document" => CodingInstructionsOutput::Document(CodingInstructionsStatus {
                revision: 1,
                sha256: Some("a".repeat(64)),
                format_version: 1,
                byte_length: 4,
                text: Some("text".to_string()),
                updated_at: Some("2026-01-01T00:00:00Z".to_string()),
                tenant_enabled: true,
                application: CodingInstructionsApplication::Available,
            }),
            "Document" => CodingInstructionsOutput::Document(CodingInstructionsStatus {
                revision: 0,
                sha256: None,
                format_version: 1,
                byte_length: 0,
                text: None,
                updated_at: None,
                tenant_enabled: false,
                application: CodingInstructionsApplication::Unavailable,
            }),
        ],
    );
    m.insert(
        "SubscriptionOutput",
        samples![
            "DryRun" => SubscriptionOutput::DryRun(plan()),
            "Status" => SubscriptionOutput::Status(personal_enrollment(EnrollmentState::Absent, None)),
            "Changed" => SubscriptionOutput::Changed {
                action: SubscriptionVerb::Replace,
                previous_version: Some(3),
                enrollment: personal_enrollment(EnrollmentState::Active, Some(4)),
            },
        ],
    );
    m.insert(
        "SchedulesOutput",
        samples![
            "DryRun" => SchedulesOutput::DryRun(plan()),
            "List" => SchedulesOutput::List(
                serde_json::from_value::<ScheduleList>(locked_schedule_list()).unwrap(),
            ),
            "Control" => SchedulesOutput::Control(curie::api::ScheduleControl {
                agent: "acme-bot".to_string(),
                name: "nightly-cleanup".to_string(),
                paused: true,
            }),
        ],
    );
    m.insert(
        "WorkItemsOutput",
        samples![
            "DryRun" => WorkItemsOutput::DryRun(plan()),
            "List" => WorkItemsOutput::List { list: work_item_list() },
            "Detail" => WorkItemsOutput::Detail { item: work_item_outcome() },
        ],
    );
    // @spec ACTION-EXECUTOR-23 @spec ACTION-EXECUTOR-18
    m.insert(
        "ActionsOutput",
        samples![
            "List" => ActionsOutput::List {
                agent: Some("acme-bot".to_string()),
                actions: vec![action_record()],
                truncated: false,
            },
            "Show" => ActionsOutput::Show { action: Box::new(action_record()) },
            "Undo" => ActionsOutput::Undo {
                action_id: "11111111-1111-4111-8111-111111111111".to_string(),
                receipt: serde_json::from_value(serde_json::json!({
                    "execution_id": "66666666-6666-4666-8666-666666666666",
                    "state": "requested",
                }))
                .expect("ActionUndoReceipt mirror deserializes from its own wire shape"),
                tier: "local",
            },
            "Execution" => ActionsOutput::Execution { execution: Box::new(action_execution()) },
        ],
    );
    m.insert(
        "SkillApprovalsOutput",
        samples![
            "Gates" => SkillApprovalsOutput::Gates {
                gates: vec![("Bash".to_string(), "permission".to_string())],
            },
            "Env" => SkillApprovalsOutput::Env {
                env: "CURIE_APPROVAL_REQUIRED_TOOLS=Bash".to_string(),
                restart: "curie skill up --replace".to_string(),
                bundle_note: "declared in the bundle manifest".to_string(),
            },
        ],
    );
    m.insert(
        "ApplyOutput",
        samples![
            "DryRun" => ApplyOutput::DryRun(plan()),
            "Applied" => ApplyOutput::Applied {
                namespace: "acme-bot".to_string(),
                release: "acme-bot".to_string(),
                comms: true,
            },
            "WroteStarter" => ApplyOutput::WroteStarter {
                path: "curie.yaml".to_string(),
            },
        ],
    );
    m.insert(
        "MigrateStoreOutput",
        samples![
            "DryRun" => MigrateStoreOutput::DryRun(plan()),
            "Exported" => MigrateStoreOutput::Exported {
                from: "minio".to_string(),
                to: "rustfs".to_string(),
                objects: 22,
            },
            "Imported" => MigrateStoreOutput::Imported {
                store: "rustfs".to_string(),
                objects: 23,
                missing: vec![],
                added: vec!["bundles/x/new.tar".to_string()],
                staging_kept: false,
            },
        ],
    );
    m.insert(
        "CommsOutput",
        samples![
            "DryRun" => CommsOutput::DryRun(plan()),
            "Done" => CommsOutput::Done { connected: true },
        ],
    );
    m.insert(
        "HookOutput",
        samples![
            "DryRun" => HookOutput::DryRun(plan()),
            "Config" => HookOutput::Config {
                id: "11111111-1111-4111-8111-111111111111".to_string(),
                agent: "acme-bot".to_string(),
                hook_partitions: Some(BTreeMap::new()),
                source_bindings: Some(BTreeMap::new()),
            },
            "Secret" => HookOutput::Secret { secret: "example-secret".to_string() },
        ],
    );
    m.insert(
        "GithubAppOutput",
        samples![
            "DryRun" => GithubAppOutput::DryRun(plan()),
            "Done" => GithubAppOutput::Done { configured: true },
        ],
    );
    m.insert(
        "QuickstartOutput",
        samples![
            "DryRun" => QuickstartOutput::DryRun(plan()),
            "Registration" => QuickstartOutput::Registration {
                context: "kind-curie-factory".to_string(),
                url: "https://github.com/settings/apps/new?name=curie-factory-example".to_string(),
                steps: vec!["Rerun with --app-id and --private-key-file.".to_string()],
                kind_cluster: Some("curie-factory".to_string()),
            },
            "Ready" => QuickstartOutput::Ready {
                context: "kind-curie-factory".to_string(),
                repo: "acme/widgets".to_string(),
                intake: "poll".to_string(),
                app_id: "12345".to_string(),
                slug: "curie-factory-example".to_string(),
                mention: "curie-factory-example".to_string(),
                mention_inferred: true,
                repos: vec!["acme/widgets".to_string()],
                label: "curie-factory".to_string(),
                label_inferred: true,
                runner_image: Some("ghcr.io/curie-eng/curie-dark-factory-runner@sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef".to_string()),
                agent: "dark-factory".to_string(),
                trigger_label: None,
                effective_label: "curie-factory".to_string(),
                deadline_seconds: 3600,
                budget_usd: 25.0,
                output_tokens: 500000,
                credit_remaining_usd: Some(73.49),
            },
            "AgentAdded" => QuickstartOutput::AgentAdded {
                context: "example-context".to_string(),
                agent: "dark-factory-fast".to_string(),
                repos: vec!["acme/widgets".to_string()],
                trigger_label: Some("curie-factory-fast".to_string()),
                effective_label: "curie-factory-fast".to_string(),
                bundle: "/ops/fast-bundle".to_string(),
                runner_image: None,
                deadline_seconds: 3600,
                budget_usd: 1.0,
                output_tokens: 250000,
                credit_remaining_usd: None,
            },
        ],
    );
    m.insert(
        "FactoryIntakeOutput",
        samples![
            "DryRun" => FactoryIntakeOutput::DryRun(plan()),
            "Done" => FactoryIntakeOutput::Done { enabled: true },
            "RepositoriesUpdated" => FactoryIntakeOutput::RepositoriesUpdated { enabled: false, repos: vec!["acme/bot".into()] },
            "ModelAuthModeSet" => FactoryIntakeOutput::ModelAuthModeSet { mode: "personal".into() },
        ],
    );
    m.insert(
        "ChannelTokenOutput",
        samples![
            "DryRun" => ChannelTokenOutput::DryRun(plan()),
            "Minted" => ChannelTokenOutput::Minted {
                agent: "acme-bot".to_string(),
                kind: "email".to_string(),
                address: "ops@example.com".to_string(),
                exp: 1_800_000_000,
                expires_at: "2027-01-15T08:00:00Z".to_string(),
                secret_name: "acme-curie-secrets".to_string(),
                secret_key: "mailChannelToken".to_string(),
            },
            "ShowExp" => ChannelTokenOutput::ShowExp {
                exp: Some(1_800_000_000),
                expires_at: Some("2027-01-15T08:00:00Z".to_string()),
                accepted: true,
                state: "ok".to_string(),
                detail: "mail channel token: ok; expires at 2027-01-15T08:00:00Z; present: true; last ingress status: none".to_string(),
            },
        ],
    );
    m.insert(
        "LocalUpOutput",
        samples![
            "DryRun" => LocalUpOutput::DryRun(plan()),
            "Up" => LocalUpOutput::Up {
                endpoints: vec![("api".to_string(), "http://localhost:28000".to_string())],
                slack: false,
            },
        ],
    );
    m.insert(
        "LocalRebuildOutput",
        samples![
            "DryRun" => LocalRebuildOutput::DryRun(plan()),
            "Rebuilt" => LocalRebuildOutput::Rebuilt {
                service: "curie-worker".to_string(),
                model_mode: ModelMode::LiveFromCredential,
            },
        ],
    );
    m.insert(
        "LocalStatusOutput",
        samples![
            "DryRun" => LocalStatusOutput::DryRun(plan()),
            "Services" => LocalStatusOutput::Services { rows: vec!["curie-api  running".to_string()] },
        ],
    );
    m.insert(
        "LocalDownOutput",
        samples![
            "DryRun" => LocalDownOutput::DryRun(plan()),
            "Aborted" => LocalDownOutput::Aborted,
            "Down" => LocalDownOutput::Down { volumes_wiped: false, reaped: 0 },
        ],
    );
    m.insert(
        "MessageOutcomeOutput",
        samples![
            "Replied" => MessageOutcomeOutput::Replied {
                thread: "1700000000.000100".to_string(),
                reply: "the answer is 42".to_string(),
            },
            "Failed" => MessageOutcomeOutput::Failed {
                thread: "1700000000.000100".to_string(),
                reply: "curie-turn-failure: max-turns\n\nThe run failed (max-turns).".to_string(),
                failure_class: "max-turns".to_string(),
            },
            "NoEdit" => MessageOutcomeOutput::NoEdit { thread: "1700000000.000100".to_string() },
            "AwaitingApproval" => MessageOutcomeOutput::AwaitingApproval {
                thread: "1700000000.000100".to_string(),
                reply: Some("card text".to_string()),
                tier: "workspace",
                agent: None,
                channel: "C123".to_string(),
            },
            "TimedOut" => MessageOutcomeOutput::TimedOut { diagnostics: None, resume_note: None },
            "Enqueued" => MessageOutcomeOutput::Enqueued {
                channel: "C123".to_string(),
                thread: "1700000000.000100".to_string(),
            },
        ],
    );
    m.insert(
        "ObservabilityOutput",
        samples![
            "DryRun" => ObservabilityOutput::DryRun(plan()),
            "Surfaces" => ObservabilityOutput::Surfaces(Vec::<Endpoint>::new()),
        ],
    );
    m.insert(
        "ObservabilityMetricsOutput",
        samples![
            "Summary" => ObservabilityMetricsOutput::Summary(MetricsSummary {
                start: "2026-08-22T00:00:00Z".to_string(),
                end: "2026-08-23T00:00:00Z".to_string(),
                runs: 3,
                latency_p95_ms: 25.0,
                tokens: 42,
                cost_usd: 0.0,
                cost_known: false,
                error_rate: 0.0,
            }),
            "Series" => ObservabilityMetricsOutput::Series(MetricSeries {
                metric: "runs".to_string(),
                granularity: "day".to_string(),
                start: "2026-08-22T00:00:00Z".to_string(),
                end: "2026-08-23T00:00:00Z".to_string(),
                points: vec![MetricPoint {
                    ts: "2026-08-22T00:00:00Z".to_string(),
                    value: 3.0,
                }],
            }),
        ],
    );
    m.insert(
        "ClusterUpOutput",
        samples![
            "DryRun" => ClusterUpOutput::DryRun(plan()),
            "Up" => ClusterUpOutput::Up {
                namespace: "curie".to_string(),
                release: "curie".to_string(),
            },
        ],
    );
    m.insert(
        "ClusterStatusOutput",
        samples![
            "DryRun" => ClusterStatusOutput::DryRun(plan()),
            "Status" => ClusterStatusOutput::Status(cluster_status()),
        ],
    );
    m.insert(
        "ClusterDownOutput",
        samples![
            "DryRun" => ClusterDownOutput::DryRun(plan()),
            "Aborted" => ClusterDownOutput::Aborted,
            "Down" => ClusterDownOutput::Down { release_was_absent: false },
        ],
    );
    m.insert(
        "ClusterRollbackOutput",
        samples![
            "DryRun" => ClusterRollbackOutput::DryRun(plan()),
            "Aborted" => ClusterRollbackOutput::Aborted,
            "RolledBack" => ClusterRollbackOutput::RolledBack {
                from_revision: 21,
                to_revision: 19,
                skipped: vec![20],
                forced: false,
                resumed_interrupted_rollback: false,
            },
        ],
    );
    m.insert(
        "ClusterUpgradeOutput",
        samples![
            "DryRun" => ClusterUpgradeOutput::DryRun(plan()),
            "Completed" => ClusterUpgradeOutput::Completed {
                status: "succeeded".into(),
                phase: "commit".into(),
                target_version: "0.9.0".into(),
                from_version: Some("0.8.6".into()),
                known_good_version: Some("0.9.0".into()),
                resumed: false,
                previous_serving: true,
                unchanged: false,
                plan: vec!["phase plan: 0.8.6 -> 0.9.0".into()],
                convergence: Some(curie::ops::Convergence {
                    exact: true,
                    images: true,
                    generations: true,
                    replicas: true,
                    unavailable_zero: true,
                    hooks_healthy: true,
                    queues_drained: true,
                    manifest_matches: true,
                }),
                canary: Some(curie::ops::Canary { passed: true }),
                fail_forward: None,
                compatibility: None,
            },
        ],
    );

    m.insert(
        "CoworkerTeamsBackfillOutput",
        samples![
            "DryRun" => CoworkerTeamsBackfillOutput::DryRun(plan()),
            "Done" => CoworkerTeamsBackfillOutput::Done(CoworkerTeamsBackfillSummary {
                batches: 2,
                teams_created: 1,
                work_types_created: 2,
                legacy_policies_reconciled: 1,
                work_items_updated: 10,
                work_items_untyped: 2,
                skipped_no_team: 1,
                skipped_deleted_work_type: 1,
                remaining: 0,
            }),
        ],
    );

    m
}

// ---------------------------------------------------------------------------
// The gates.
// ---------------------------------------------------------------------------

#[test]
fn every_cli_output_enum_has_samples() {
    let discovered = discovered_enums();
    let registered: BTreeSet<String> = registry().keys().map(|k| k.to_string()).collect();
    let discovered_names: BTreeSet<String> = discovered.keys().cloned().collect();

    let missing: Vec<&String> = discovered_names.difference(&registered).collect();
    assert!(
        missing.is_empty(),
        "CliOutput enum(s) {missing:?} exist in cli/src but have no samples entry in \
         cli/tests/cli_output_variants.rs, so no variant of theirs reaches the schema \
         gate (#965); add one constructed sample per variant"
    );

    let stale: Vec<&String> = registered.difference(&discovered_names).collect();
    assert!(
        stale.is_empty(),
        "samples registered for {stale:?}, which are no longer CliOutput enums in \
         cli/src: remove the stale entry so the registry cannot drift from the source"
    );
}

#[test]
fn coding_instructions_schema_reports_both_application_states() {
    let schema: serde_json::Value =
        serde_json::from_str(include_str!("../schema/coding-instructions.schema.json"))
            .expect("coding instructions schema parses");
    let validator = jsonschema::validator_for(&schema).expect("schema compiles");
    let registry = registry();
    let samples = registry
        .get("CodingInstructionsOutput")
        .expect("coding instructions samples");
    for (variant, value) in samples {
        assert!(validator.is_valid(value), "{variant}: {value}");
        if value.get("dry_run").is_some() {
            assert!(value.get("application").is_none(), "{value}");
            continue;
        }
        let mut missing = value.clone();
        missing.as_object_mut().unwrap().remove("application");
        assert!(!validator.is_valid(&missing), "{variant}: {missing}");
        let mut other = value.clone();
        other["application"] = serde_json::json!("not-a-state");
        assert!(!validator.is_valid(&other), "{variant}: {other}");
    }
    let states: Vec<_> = samples
        .iter()
        .filter_map(|(_, value)| value.get("application").and_then(|item| item.as_str()))
        .collect();
    assert!(states.contains(&"available"), "{states:?}");
    assert!(states.contains(&"unavailable"), "{states:?}");
}

#[test]
fn every_variant_of_every_cli_output_enum_has_a_sample() {
    let discovered = discovered_enums();
    let registry = registry();

    let mut failures = Vec::new();
    for (name, declared) in &discovered {
        let Some(samples) = registry.get(name.as_str()) else {
            continue; // reported by every_cli_output_enum_has_samples
        };
        let covered: BTreeSet<String> = samples.iter().map(|(v, _)| v.to_string()).collect();
        for uncovered in declared.difference(&covered) {
            failures.push(format!("{name}::{uncovered}"));
        }
        for unknown in covered.difference(declared) {
            failures.push(format!(
                "{name}::{unknown} (sample names a variant that does not exist)"
            ));
        }
    }
    assert!(
        failures.is_empty(),
        "variant(s) {failures:?} are declared in cli/src but have no sample (or name a \
         variant that no longer exists), so their `to_json()` never reaches the schema \
         gate (#965)"
    );
}

#[test]
fn channels_done_sample_covers_warning_present_and_absent_rows() {
    let registry = registry();
    let samples = registry
        .get("ChannelsOutput")
        .expect("ChannelsOutput has variant samples");
    let done = samples
        .iter()
        .find_map(|(variant, value)| (*variant == "Done").then_some(value))
        .expect("ChannelsOutput::Done has a sample");
    let surfaces = done["surfaces"]
        .as_array()
        .expect("ChannelsOutput::Done carries surfaces");

    let legacy = surfaces
        .iter()
        .find(|binding| binding["address"] == "#legacy-alerts")
        .expect("the sample carries the legacy binding");
    assert!(
        legacy
            .get("warning")
            .and_then(serde_json::Value::as_str)
            .is_some(),
        "the legacy row must carry a string warning: {legacy}"
    );

    let valid = surfaces
        .iter()
        .find(|binding| binding["address"] == "C0EXAMPLE1")
        .expect("the sample carries the valid binding");
    assert!(
        valid.get("warning").is_none(),
        "the valid row must omit the warning field: {valid}"
    );
}

#[test]
fn every_variant_sample_validates_against_its_mapped_schema() {
    let index_path = format!("{}/schema/index.json", env!("CARGO_MANIFEST_DIR"));
    let raw = std::fs::read_to_string(&index_path).expect("cli/schema/index.json must exist");
    let index: serde_json::Value = serde_json::from_str(&raw).expect("index.json is valid JSON");
    let results = index["results"].as_array().expect("index.json has results");

    let schema_for = |result: &str| -> Option<String> {
        results.iter().find_map(|e| {
            (e["result"].as_str() == Some(result))
                .then(|| e["schema"].as_str().map(str::to_string))
                .flatten()
        })
    };

    let mut checked = 0usize;
    for (name, samples) in registry() {
        let Some(schema_file) = schema_for(name) else {
            panic!(
                "CliOutput enum {name} has no `results` entry in cli/schema/index.json; \
                 schema_inventory.rs should already have failed on this"
            );
        };
        let path = format!("{}/schema/{}", env!("CARGO_MANIFEST_DIR"), schema_file);
        let schema: serde_json::Value = serde_json::from_str(
            &std::fs::read_to_string(&path).unwrap_or_else(|e| panic!("read {path}: {e}")),
        )
        .unwrap_or_else(|e| panic!("{path} is valid JSON: {e}"));
        let validator = jsonschema::validator_for(&schema).expect("schema compiles");

        for (variant, value) in samples {
            assert!(
                validator.is_valid(&value),
                "{name}::{variant} `to_json()` does not validate against {schema_file}: \
                 {value}\nerrors: {:?}",
                validator
                    .iter_errors(&value)
                    .map(|e| e.to_string())
                    .collect::<Vec<_>>()
            );
            checked += 1;
        }
    }
    assert!(
        checked >= 40,
        "only {checked} variant samples validated; the registry has shrunk unexpectedly \
         and the gate would pass vacuously"
    );
}

/// One recorded API response from `tests/vectors/memory-rules-responses.json`.
fn memory_rules_vector(key: &str) -> serde_json::Value {
    let vector: serde_json::Value = serde_json::from_str(include_str!(
        "../../tests/vectors/memory-rules-responses.json"
    ))
    .expect("the memory rules vector is JSON");
    vector[key].clone()
}
