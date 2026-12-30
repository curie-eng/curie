//! `curie cluster upgrade`: one resumable lifecycle that plans, validates,
//! checks the worker is reachable, checkpoints, migrates, applies, proves
//! exact convergence, runs a canary, and records the new known-good version
//! (issue #2301).
//!
//! Sibling slices this module composes and does not reimplement:
//! - versioned configuration migrations (#2299)
//! - database compatibility windows (#2300)
//! - the kind released-install upgrade CI rung (#2097)
//!
//! `DrainPreflight` is NOT the #2010 drain gate and must not be read as one
//! (issue #2830). It runs before Apply, while the real gate is the chart's
//! pre-upgrade Helm hook Job and only fires once Apply calls `helm upgrade`.
//! All this phase can do ahead of that call is confirm the worker workload is
//! reachable; whether the fleet actually drained is observed afterward, at
//! Converge, from Helm's own retained hook history (`Facet::Drain`, reported
//! as `queues_drained`). Resume after a completed preflight must not repeat
//! it needlessly.

use anyhow::{bail, Context, Result};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::time::{Duration, Instant};

use super::command::{mask_secret, plain, require_on_path, run_capture, CommonOpts, OpsCommand};
use super::verbs::release_fullname_from_values;

// These bound the DrainPreflight worker-reachability probe below, not the
// real #2010 drain gate (that gate's own timeout is
// `worker.upgradeDrain.timeoutSeconds` in the chart).
const DRAIN_TIMEOUT_ENV: &str = "CURIE_UPGRADE_DRAIN_TIMEOUT_SECS";
const DRAIN_TIMEOUT_DEFAULT_SECS: u64 = 30;
const HELM_TIMEOUT_DEFAULT_SECS: u64 = 15 * 60;
const MINIMUM_HELM_TIMEOUT_ANNOTATION: &str = "curie.ai/minimum-helm-timeout-seconds";
const DRAIN_POLL_INTERVAL: Duration = Duration::from_millis(100);
const TEST_FAIL_AT_ENV: &str = "CURIE_UPGRADE_TEST_FAIL_AT";
const TEST_INTERRUPT_AFTER_ENV: &str = "CURIE_UPGRADE_TEST_INTERRUPT_AFTER";
const REPOSITORY_RUNNER_REBUILD_PREFIX: &str = "repository runner rebuild:";

/// Durable phases of a cluster upgrade. Order is load-bearing.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum UpgradePhase {
    Plan,
    Validate,
    /// A worker-reachability check ahead of the real #2010 drain gate, never
    /// an observation of a drain (issue #2830). The `drain` alias keeps a
    /// checkpoint a pre-#2830 binary persisted under the old name resumable.
    #[serde(alias = "drain")]
    DrainPreflight,
    Checkpoint,
    Migrate,
    Apply,
    Converge,
    Canary,
    Commit,
}

impl UpgradePhase {
    pub const ALL: [UpgradePhase; 9] = [
        UpgradePhase::Plan,
        UpgradePhase::Validate,
        UpgradePhase::DrainPreflight,
        UpgradePhase::Checkpoint,
        UpgradePhase::Migrate,
        UpgradePhase::Apply,
        UpgradePhase::Converge,
        UpgradePhase::Canary,
        UpgradePhase::Commit,
    ];

    pub fn as_str(&self) -> &'static str {
        match self {
            UpgradePhase::Plan => "plan",
            UpgradePhase::Validate => "validate",
            UpgradePhase::DrainPreflight => "drain_preflight",
            UpgradePhase::Checkpoint => "checkpoint",
            UpgradePhase::Migrate => "migrate",
            UpgradePhase::Apply => "apply",
            UpgradePhase::Converge => "converge",
            UpgradePhase::Canary => "canary",
            UpgradePhase::Commit => "commit",
        }
    }

    /// Parse the durable phase name used by test-only env hooks.
    pub fn parse(raw: &str) -> Option<UpgradePhase> {
        let raw = raw.trim();
        Self::ALL.into_iter().find(|phase| phase.as_str() == raw)
    }
}

fn is_soak_identity(namespace: &str, release: &str) -> bool {
    matches!(namespace, "curie" | "default") || matches!(release, "curie" | "default")
}

/// Honor `CURIE_UPGRADE_TEST_*` only on a task-owned install. Soak identities
/// refuse the hook before any phase runs.
pub(crate) fn test_hook_phase(opts: &UpgradeOpts, env_name: &str) -> Result<Option<UpgradePhase>> {
    let raw = match std::env::var(env_name) {
        Ok(value) => value,
        Err(_) => return Ok(None),
    };
    if raw.trim().is_empty() {
        return Ok(None);
    }
    if is_soak_identity(&opts.common.namespace, &opts.common.release) {
        bail!(
            "refusing {env_name} against soak namespace '{}' or soak release '{}'; use a task-owned namespace and release",
            opts.common.namespace,
            opts.common.release
        );
    }
    match UpgradePhase::parse(&raw) {
        Some(phase) => Ok(Some(phase)),
        None => bail!("unknown upgrade test phase '{}' in {env_name}", raw.trim()),
    }
}

impl std::fmt::Display for UpgradePhase {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(UpgradePhase::as_str(self))
    }
}

/// Flags for `curie cluster upgrade`.
#[derive(Debug, Clone)]
pub struct UpgradeOpts {
    /// @spec CLUSTER-VALUES-FILES c1-c4: immutable operator values.
    pub file_values: Option<super::PrivateHelmValues>,
    pub common: CommonOpts,
    pub to: String,
    pub chart: UpgradeChart,
    pub yes: bool,
    pub forward_only: bool,
    pub allow_stock_layer_clear: bool,
    pub take_over: Option<String>,
}

/// The chart operand selected before the lifecycle starts, including whether
/// target-specific checks can run without fetching an absent release asset.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum UpgradeChart {
    /// A local directory or packaged archive that is available now.
    AvailableLocal(String),
    /// A repository or OCI reference Helm resolves and pins with `--version`.
    HelmReference(String),
    /// A release archive a network-free dry-run will download before real Apply.
    PendingRelease {
        source_url: String,
        cache_path: String,
    },
}

impl UpgradeChart {
    fn operand(&self) -> &str {
        match self {
            Self::AvailableLocal(chart) | Self::HelmReference(chart) => chart,
            Self::PendingRelease { cache_path, .. } => cache_path,
        }
    }

    fn uses_helm_version(&self) -> bool {
        matches!(self, Self::HelmReference(_))
    }

    fn is_available_local(&self) -> bool {
        matches!(self, Self::AvailableLocal(_))
    }

    fn pending_release(&self) -> Option<(&str, &str)> {
        match self {
            Self::PendingRelease {
                source_url,
                cache_path,
            } => Some((source_url, cache_path)),
            _ => None,
        }
    }
}

/// What `cluster status` reports about the in-flight or last upgrade.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct UpgradeStatusView {
    pub phase: Option<String>,
    pub status: String,
    pub known_good_version: Option<String>,
    pub target_version: Option<String>,
}

impl UpgradeStatusView {
    pub fn idle(known_good_version: Option<String>) -> Self {
        Self {
            phase: None,
            status: "idle".into(),
            known_good_version,
            target_version: None,
        }
    }

    pub fn to_json(&self) -> serde_json::Value {
        serde_json::json!({
            "phase": self.phase,
            "status": self.status,
            "known_good_version": self.known_good_version,
            "target_version": self.target_version,
        })
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct UpgradeRecord {
    target_version: String,
    from_version: Option<String>,
    known_good_version: Option<String>,
    completed: Vec<UpgradePhase>,
    /// Phases passed over without executing: a same-version rerun's
    /// DrainPreflight through Apply, a fresh install's DrainPreflight. Kept
    /// apart from `completed` so the record never claims work that did not
    /// run (#2861); absent from checkpoints older binaries persisted.
    #[serde(default)]
    skipped: Vec<UpgradePhase>,
    /// The phase that stopped the run. `completed` stays the phases that
    /// finished, so cluster status can still name the failure (#3849).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    failed_phase: Option<UpgradePhase>,
    status: String,
    plan: Vec<String>,
    /// Whether the DrainPreflight worker-reachability check has already run
    /// once for this attempt. Not an observation of the real #2010 drain
    /// gate, which `queues_drained` reports from Converge instead.
    drain_completed: bool,
    convergence: Option<Convergence>,
    canary: Option<Canary>,
    /// The runner each layered agent's SandboxTemplate must render, taken
    /// from the layer plan when the record is created (#4321). A resume
    /// re-plans from values Apply already changed, so a cleared agent would
    /// drop out of a fresh plan; the Canary checks this recorded set instead.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    runner_canary: Option<Vec<(String, ExpectedRunner)>>,
    fail_forward: Option<FailForward>,
    resumed: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Convergence {
    pub exact: bool,
    pub images: bool,
    pub generations: bool,
    pub replicas: bool,
    pub unavailable_zero: bool,
    pub hooks_healthy: bool,
    pub queues_drained: bool,
    pub manifest_matches: bool,
}

impl Convergence {
    fn exact_ok() -> Self {
        Self {
            exact: true,
            images: true,
            generations: true,
            replicas: true,
            unavailable_zero: true,
            hooks_healthy: true,
            queues_drained: true,
            manifest_matches: true,
        }
    }

    fn to_json(&self) -> serde_json::Value {
        serde_json::json!({
            "exact": self.exact,
            "images": self.images,
            "generations": self.generations,
            "replicas": self.replicas,
            "unavailable_zero": self.unavailable_zero,
            "hooks_healthy": self.hooks_healthy,
            "queues_drained": self.queues_drained,
            "manifest_matches": self.manifest_matches,
        })
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Canary {
    pub passed: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FailForward {
    pub command: String,
    pub reason: String,
}

/// Agent-facing result of `curie cluster upgrade`.
// Agent-facing `--json` payload; boxing it would churn every match site.
#[allow(clippy::large_enum_variant)]
#[derive(Debug)]
pub enum ClusterUpgradeOutput {
    DryRun(crate::ui::DryRunPlan),
    Completed {
        status: String,
        phase: String,
        target_version: String,
        from_version: Option<String>,
        known_good_version: Option<String>,
        resumed: bool,
        previous_serving: bool,
        unchanged: bool,
        plan: Vec<String>,
        convergence: Option<Convergence>,
        canary: Option<Canary>,
        fail_forward: Option<FailForward>,
        compatibility: Option<serde_json::Value>,
    },
}

impl crate::ui::CliOutput for ClusterUpgradeOutput {
    fn to_json(&self) -> serde_json::Value {
        match self {
            ClusterUpgradeOutput::DryRun(plan) => plan.to_json(),
            ClusterUpgradeOutput::Completed {
                status,
                phase,
                target_version,
                from_version,
                known_good_version,
                resumed,
                previous_serving,
                unchanged,
                plan,
                convergence,
                canary,
                fail_forward,
                compatibility,
            } => {
                let mut v = serde_json::json!({
                    "status": status,
                    "phase": phase,
                    "target_version": target_version,
                    "from_version": from_version,
                    "known_good_version": known_good_version,
                    "resumed": resumed,
                    "previous_serving": previous_serving,
                    "unchanged": unchanged,
                    "plan": plan,
                    "convergence": convergence.as_ref().map(Convergence::to_json),
                    "canary": canary.as_ref().map(|c| serde_json::json!({"passed": c.passed})),
                    "fail_forward": fail_forward.as_ref().map(|f| serde_json::json!({
                        "command": f.command,
                        "reason": f.reason,
                    })),
                    "compatibility": compatibility.clone().unwrap_or(serde_json::Value::Null),
                });
                if let Some(obj) = v.as_object_mut() {
                    if canary.is_none() {
                        obj.insert("canary".into(), serde_json::Value::Null);
                    }
                    if convergence.is_none() {
                        obj.insert("convergence".into(), serde_json::Value::Null);
                    }
                    if fail_forward.is_none() {
                        obj.insert("fail_forward".into(), serde_json::Value::Null);
                    }
                }
                v
            }
        }
    }

    fn render(&self, ui: &crate::ui::Ui) {
        match self {
            ClusterUpgradeOutput::DryRun(plan) => plan.render(ui),
            ClusterUpgradeOutput::Completed {
                status,
                phase,
                target_version,
                known_good_version,
                resumed,
                previous_serving,
                fail_forward,
                plan,
                ..
            } => {
                ui.payload(&format!(
                    "cluster upgrade {status} · phase {phase} · target {target_version} · known-good {}",
                    known_good_version.as_deref().unwrap_or("none")
                ));
                if *resumed {
                    ui.note("resumed from the last durable phase");
                }
                for line in plan {
                    ui.payload_plain(line);
                }
                if *status != "succeeded" && !previous_serving {
                    ui.warn("previous version is not serving; follow the fail-forward path");
                }
                if let Some(ff) = fail_forward {
                    ui.note(&format!("fail-forward: {} ({})", ff.command, ff.reason));
                }
            }
        }
    }
}

/// In-memory host used by the lifecycle tests. The live CLI path uses
/// [`LiveHost`] against helm/kubectl.
pub struct FakeUpgradeHost {
    current: Option<String>,
    known_good: Option<String>,
    record: Option<UpgradeRecord>,
    fail_at: Option<UpgradePhase>,
    interrupt_after: Option<UpgradePhase>,
    secret: Option<String>,
    refuse_schema: bool,
    refuse_config: bool,
    mixed_on_fail: bool,
    canary_ok: bool,
    converge_exact: bool,
    manifest_matches: bool,
    in_flight: Vec<String>,
    retained_values: bool,
    runner_layers: RunnerLayerPlan,
    template_images: Option<ObservedTemplates>,
    apply_error: Option<String>,
    prepare_templates_error: Option<String>,
    reconcile_templates_error: Option<String>,
    applied: bool,
    /// The cluster-changing steps Apply reached, in the order it ran them.
    pub apply_steps: Vec<&'static str>,
    /// Agents whose claims Apply retired (#3422), in retirement order.
    pub retired_claims: Vec<String>,
    pub drain_calls: u32,
    pub mutate_calls: u32,
}

impl FakeUpgradeHost {
    pub fn empty() -> Self {
        Self {
            current: None,
            known_good: None,
            record: None,
            fail_at: None,
            interrupt_after: None,
            secret: None,
            refuse_schema: false,
            refuse_config: false,
            mixed_on_fail: false,
            canary_ok: true,
            converge_exact: true,
            manifest_matches: true,
            in_flight: Vec::new(),
            retained_values: false,
            runner_layers: RunnerLayerPlan::default(),
            template_images: None,
            apply_error: None,
            prepare_templates_error: None,
            reconcile_templates_error: None,
            applied: false,
            apply_steps: Vec::new(),
            retired_claims: Vec::new(),
            drain_calls: 0,
            mutate_calls: 0,
        }
    }

    pub fn installed(version: &str) -> Self {
        let mut h = Self::empty();
        h.current = Some(version.to_string());
        h.known_good = Some(version.to_string());
        h
    }

    pub fn with_known_good(mut self, version: &str) -> Self {
        self.known_good = Some(version.to_string());
        self
    }

    pub fn with_secret(mut self, secret: &str) -> Self {
        self.secret = Some(secret.to_string());
        self
    }

    pub fn fail_at(mut self, phase: UpgradePhase) -> Self {
        self.fail_at = Some(phase);
        self
    }

    pub fn interrupt_after(mut self, phase: UpgradePhase) -> Self {
        self.interrupt_after = Some(phase);
        self
    }

    pub fn refuse_schema(mut self) -> Self {
        self.refuse_schema = true;
        self
    }

    pub fn refuse_config(mut self) -> Self {
        self.refuse_config = true;
        self
    }

    pub fn mixed_versions_on_fail(mut self) -> Self {
        self.mixed_on_fail = true;
        self
    }

    pub fn canary_fails(mut self) -> Self {
        self.canary_ok = false;
        self
    }

    pub fn converge_incomplete(mut self) -> Self {
        self.converge_exact = false;
        self
    }

    pub fn manifest_mismatch(mut self) -> Self {
        self.manifest_matches = false;
        self
    }

    pub fn in_flight(mut self, ids: &[&str]) -> Self {
        self.in_flight = ids.iter().map(|s| (*s).to_string()).collect();
        self
    }

    /// Owner-built agents whose layered runner the upgrade will stop
    /// matching, so it clears them (#3218).
    pub fn with_runner_layer_clears(mut self, agents: &[&str]) -> Self {
        self.runner_layers.clears = agents
            .iter()
            .map(|a| (a.to_string(), LayerClearReason::OwnerBuilt))
            .collect();
        self
    }

    /// What the upgrade does to each layered agent (#4321).
    pub fn with_runner_layer_plan(mut self, plan: RunnerLayerPlan) -> Self {
        self.runner_layers = plan;
        self
    }

    /// The SandboxTemplate images the canary observes for release fullname
    /// `curie`: the platform template, then each `(agent, image)` (#4321).
    /// Unset, the canary compares no templates.
    pub fn with_template_images(mut self, platform: &str, agents: &[(&str, &str)]) -> Self {
        let mut items = vec![("curie-runner".to_string(), Some(platform.to_string()))];
        items.extend(agents.iter().map(|(agent, image)| {
            (
                format!("curie-agent-{agent}-runner"),
                Some(image.to_string()),
            )
        }));
        self.template_images = Some(ObservedTemplates { items });
        self
    }

    pub fn with_retained_values(mut self) -> Self {
        self.retained_values = true;
        self
    }

    /// Helm apply returns this error and does not move the release (#3849).
    pub fn apply_error(mut self, message: &str) -> Self {
        self.apply_error = Some(message.to_string());
        self
    }

    /// Preparing the deployed runner templates ahead of Helm returns this error.
    pub fn prepare_templates_error(mut self, message: &str) -> Self {
        self.prepare_templates_error = Some(message.to_string());
        self
    }

    /// Aligning the deployed runner templates after Helm returns this error.
    pub fn reconcile_templates_error(mut self, message: &str) -> Self {
        self.reconcile_templates_error = Some(message.to_string());
        self
    }

    pub fn clear_interrupt(&mut self) {
        self.interrupt_after = None;
        self.fail_at = None;
    }

    pub fn current_version(&self) -> String {
        self.current.clone().unwrap_or_default()
    }

    pub fn persisted_json(&self) -> String {
        self.record
            .as_ref()
            .map(|r| serde_json::to_string(r).unwrap_or_default())
            .unwrap_or_default()
    }

    pub fn status_view(&self) -> UpgradeStatusView {
        status_from_record(self.record.as_ref(), self.known_good.clone())
    }
}

impl UpgradeDriver for FakeUpgradeHost {
    fn current(&self) -> Option<String> {
        self.current.clone()
    }
    fn set_current(&mut self, version: Option<String>) {
        self.current = version;
    }
    fn known_good(&self) -> Option<String> {
        self.known_good.clone()
    }
    fn set_known_good(&mut self, version: Option<String>) {
        self.known_good = version;
    }
    fn retained_values(&self) -> bool {
        self.retained_values
    }
    fn runner_layer_plan(&self) -> RunnerLayerPlan {
        self.runner_layers.clone()
    }
    fn load_record(&self) -> Option<UpgradeRecord> {
        self.record.clone()
    }
    fn store_record(&mut self, record: UpgradeRecord) -> Result<()> {
        self.record = Some(record);
        Ok(())
    }
    fn secret(&self) -> Option<&str> {
        self.secret.as_deref()
    }
    fn refuse_config(&self) -> bool {
        self.refuse_config
    }
    fn refuse_schema(&self) -> bool {
        self.refuse_schema
    }
    fn drain_preflight_once(&mut self) -> Result<bool> {
        self.drain_calls += 1;
        Ok(self.in_flight.is_empty())
    }
    fn prepare_runner_templates(&mut self) -> Result<()> {
        self.apply_steps.push("prepare runner templates");
        match &self.prepare_templates_error {
            Some(message) => bail!("{message}"),
            None => Ok(()),
        }
    }
    fn apply_target(&mut self, to: &str) -> Result<()> {
        self.mutate_calls += 1;
        self.apply_steps.push("helm upgrade");
        if let Some(message) = &self.apply_error {
            bail!("{message}");
        }
        self.applied = true;
        self.set_current(Some(to.to_string()));
        Ok(())
    }
    fn reconcile_runner_templates(&mut self) -> Result<()> {
        self.apply_steps.push("reconcile runner templates");
        match &self.reconcile_templates_error {
            Some(message) => bail!("{message}"),
            None => Ok(()),
        }
    }
    fn retire_runner_layer_claims(&mut self) -> Result<()> {
        self.apply_steps.push("retire runner layer claims");
        self.retired_claims
            .extend(self.runner_layers.retired_agents());
        Ok(())
    }
    fn observe_convergence(&self) -> Result<ConvergenceVerdict> {
        let mut conv = Convergence::exact_ok();
        if !self.converge_exact {
            conv.exact = false;
            conv.replicas = false;
        }
        if !self.manifest_matches {
            conv.exact = false;
            conv.manifest_matches = false;
        }
        Ok(conv.into())
    }
    fn run_canary(&self, expected: &[(String, ExpectedRunner)]) -> Result<CanaryVerdict> {
        let issues = self
            .template_images
            .as_ref()
            .map(|templates| template_canary_issues("curie", expected, templates))
            .unwrap_or_default();
        Ok(CanaryVerdict {
            canary: Canary {
                passed: self.canary_ok && issues.is_empty(),
            },
            issues,
        })
    }
    fn serving_previous(&self) -> bool {
        if self.mixed_on_fail && self.applied {
            return false;
        }
        match (&self.current, &self.known_good) {
            (Some(cur), Some(kg)) => cur == kg,
            (None, _) => true,
            _ => true,
        }
    }
    fn interrupt_after(&self) -> Option<UpgradePhase> {
        self.interrupt_after
    }
    fn fail_at(&self) -> Option<UpgradePhase> {
        self.fail_at
    }
}

fn status_from_record(
    record: Option<&UpgradeRecord>,
    fallback_known_good: Option<String>,
) -> UpgradeStatusView {
    match record {
        None => UpgradeStatusView::idle(fallback_known_good),
        Some(r) => UpgradeStatusView {
            phase: r
                .failed_phase
                .map(|phase| phase.as_str().to_string())
                .or_else(|| r.completed.last().map(|p| p.as_str().to_string())),
            status: r.status.clone(),
            known_good_version: r.known_good_version.clone().or(fallback_known_good),
            target_version: Some(r.target_version.clone()),
        },
    }
}

fn remaining_after(record: &UpgradeRecord) -> Vec<UpgradePhase> {
    UpgradePhase::ALL
        .into_iter()
        .filter(|p| !record.completed.contains(p) && !record.skipped.contains(p))
        .collect()
}

fn plan_lines(
    opts: &UpgradeOpts,
    from: Option<&str>,
    secret: Option<&str>,
    schema_plan: &[String],
    retained_values: bool,
    runner_layers: &RunnerLayerPlan,
    helm_timeout_seconds: u64,
) -> Vec<String> {
    let apply = helm_upgrade_argv(
        opts,
        &opts.to,
        from.is_none(),
        retained_values.then_some(RETAINED_VALUES_PLACEHOLDER),
        helm_timeout_seconds,
    );
    let from = from.unwrap_or("none");
    let mut lines = vec![
        format!("phase plan: {from} -> {}", opts.to),
        "phase validate: configuration overlay migration and pre-mutation refusals".into(),
        "phase drain_preflight: confirm the worker workload is reachable; the worker upgrade drain gate itself runs later, inside Apply's Helm pre-upgrade hook (issue 2010)".into(),
        "phase checkpoint: persist recoverable release state".into(),
        // The chart's pre-upgrade hook Job owns schema migration and Apply
        // fires it; this phase is only a resumable checkpoint boundary
        // (issue 2588).
        "phase migrate: checkpoint boundary only; the chart's pre-upgrade hook Job \
         performs schema migration during apply"
            .into(),
        apply.join(" "),
    ];
    lines.extend(runner_layers.retired_agents().iter().map(|agent| {
        format!("retire SandboxClaims of agent {agent} whose runner is not the planned layer")
    }));
    lines.extend([
        "phase converge: exact images, generations, replicas, unavailable=0, hooks, queues, manifest"
            .into(),
        "phase canary: target-version smoke".into(),
        "phase commit: record known-good version".into(),
    ]);
    // #2299: the configuration schema version the upgrade moves from and to,
    // then every redacted migration change line (#4322).
    lines.extend(schema_plan.iter().cloned());
    if let Some(secret) = secret {
        lines.push(format!(
            "preserved credential api.credentials={}",
            mask_secret(secret)
        ));
    }
    if let Some(rebound) = runner_layer_rebind_line(runner_layers, &opts.to) {
        lines.push(rebound);
    }
    lines.extend(runner_layer_warnings(runner_layers, opts));
    if let Some((source_url, cache_path)) = opts.chart.pending_release() {
        lines.push(format!(
            "phase validate pending: chart metadata, schema compatibility, and Helm timeout after release chart download from {source_url} to {cache_path}"
        ));
    }
    lines
}

/// The runner reference the upgraded release will render (#3218): the
/// retained overlay's `agentSandbox.runner` fields over the target chart's
/// defaults, with an empty tag meaning the target chart's appVersion.
/// `None` when no image is known.
pub(crate) fn target_runner_ref(
    chart_default: Option<&serde_json::Value>,
    overlay: &serde_json::Value,
    app_version: Option<&str>,
) -> Option<String> {
    let mut runner = serde_json::Map::new();
    for source in [chart_default, Some(overlay)].into_iter().flatten() {
        if let Some(fields) = source
            .pointer("/agentSandbox/runner")
            .and_then(|r| r.as_object())
        {
            for (key, value) in fields {
                if value.is_null() {
                    runner.remove(key);
                } else {
                    runner.insert(key.clone(), value.clone());
                }
            }
        }
    }
    let values = serde_json::json!({"agentSandbox": {"runner": runner}});
    crate::cluster_secrets::effective_runner_ref(&values, app_version)
}

/// Retained repository declarations, with the indices used to replace only
/// their receipt fields in the final Apply document.
fn repository_runner_entries(
    values: &serde_json::Value,
) -> Vec<(usize, usize, &serde_json::Value)> {
    let mut entries = Vec::new();
    if let Some(bindings) = values
        .pointer("/factory/bindings")
        .and_then(serde_json::Value::as_array)
    {
        for (bi, binding) in bindings.iter().enumerate() {
            if let Some(repos) = binding.get("repos").and_then(serde_json::Value::as_array) {
                for (ri, repo) in repos.iter().enumerate() {
                    if repo.get("runner").is_some_and(|runner| !runner.is_null()) {
                        entries.push((bi, ri, repo));
                    }
                }
            }
        }
    }
    entries
}

fn repository_runner_dockerfile(runner: &serde_json::Value) -> Option<&str> {
    runner.get("dockerfile").and_then(serde_json::Value::as_str)
}

/// Recover the recorded registry without confusing its port with an image
/// tag. The registry is everything before the image's last path segment, for
/// catalog and custom receipts alike; a catalog rebuild pushes to
/// `<registry>/curie-repo-runner` whatever name the recorded receipt used.
fn repository_runner_registry(image: &str) -> Result<String> {
    crate::repo_runner::bare_digest(image)?;
    let syntax = regex::Regex::new(
        r"^([A-Za-z0-9][A-Za-z0-9._/:-]*)/([A-Za-z0-9][A-Za-z0-9._-]*)(?::[A-Za-z0-9_][A-Za-z0-9_.-]*)?@sha256:[0-9a-f]{64}$",
    )
    .expect("static repository runner image syntax");
    let captures = syntax
        .captures(image)
        .context("repository runner image must name a digest-pinned registry repository")?;
    Ok(captures[1].to_string())
}

/// Select claims still on an old or unresolved runner after Apply (#4332).
/// The claim's `status.sandbox.name` identifies its pod, whose named `runner`
/// container carries the rendered image. Compare that string exactly as the
/// controller receives it, without resolving tags or digests.
pub(crate) fn runner_layer_retire_claim_names(
    claims: &str,
    pods: &str,
    target_image: &str,
) -> Result<Vec<String>> {
    let claims: serde_json::Value =
        serde_json::from_str(claims).context("SandboxClaim list is not JSON")?;
    let claims = claims
        .get("items")
        .and_then(|items| items.as_array())
        .context("SandboxClaim list has no items")?;
    let pods: serde_json::Value = serde_json::from_str(pods).context("Pod list is not JSON")?;
    let pods = pods
        .get("items")
        .and_then(|items| items.as_array())
        .context("Pod list has no items")?;
    let images: BTreeMap<&str, Option<&str>> = pods
        .iter()
        .filter_map(|pod| {
            let name = pod.pointer("/metadata/name")?.as_str()?;
            let image = pod
                .pointer("/spec/containers")
                .and_then(|containers| containers.as_array())
                .and_then(|containers| {
                    containers.iter().find(|container| {
                        container.get("name").and_then(|name| name.as_str()) == Some("runner")
                    })
                })
                .and_then(|container| container.get("image"))
                .and_then(|image| image.as_str());
            Some((name, image))
        })
        .collect();
    let mut names = Vec::new();
    for claim in claims {
        let name = claim
            .pointer("/metadata/name")
            .and_then(|name| name.as_str())
            .filter(|name| !name.is_empty())
            .context("SandboxClaim has no name")?;
        let image = claim
            .pointer("/status/sandbox/name")
            .and_then(|name| name.as_str())
            .filter(|name| !name.is_empty())
            .and_then(|name| images.get(name))
            .copied()
            .flatten();
        if image != Some(target_image) {
            names.push(name.to_string());
        }
    }
    Ok(names)
}

/// What an upgrade does to each `agentSandbox.runnerImages` binding (#3218,
/// #4321), in agent name order. Rebinds and clears change in the same
/// `helm upgrade`; kept bindings stay as they are.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RunnerLayerPlan {
    /// Stock agents rebound to the layer published for the target version.
    pub rebinds: Vec<(String, String)>,
    /// Agents whose binding is removed, so they run the platform runner.
    pub clears: Vec<(String, LayerClearReason)>,
    /// Bindings the upgrade leaves alone, because the runner does not change.
    pub kept: Vec<(String, String)>,
}

impl RunnerLayerPlan {
    /// Every agent whose binding changes, so whose old-layer or unresolved
    /// claims are retired after Apply, in name order.
    pub fn retired_agents(&self) -> Vec<String> {
        let mut agents: Vec<String> = self
            .rebinds
            .iter()
            .map(|(agent, _)| agent.clone())
            .chain(self.clears.iter().map(|(agent, _)| agent.clone()))
            .collect();
        agents.sort();
        agents
    }

    /// The cleared agents whose layer their owner built.
    pub fn owner_built_clears(&self) -> Vec<String> {
        self.clears
            .iter()
            .filter(|(_, reason)| *reason == LayerClearReason::OwnerBuilt)
            .map(|(agent, _)| agent.clone())
            .collect()
    }

    /// The runner each layered agent's SandboxTemplate must render after the
    /// upgrade, in name order.
    pub fn canary_expectations(&self) -> Vec<(String, ExpectedRunner)> {
        let mut expected: Vec<(String, ExpectedRunner)> = self
            .rebinds
            .iter()
            .chain(self.kept.iter())
            .map(|(agent, image)| (agent.clone(), ExpectedRunner::Image(image.clone())))
            .chain(
                self.clears
                    .iter()
                    .map(|(agent, _)| (agent.clone(), ExpectedRunner::PlatformRunner)),
            )
            .collect();
        expected.sort_by(|a, b| a.0.cmp(&b.0));
        expected
    }

    /// Whether the upgrade changes no binding.
    pub fn is_empty(&self) -> bool {
        self.rebinds.is_empty() && self.clears.is_empty()
    }
}

/// Why an upgrade clears an agent's runner layer instead of rebinding it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LayerClearReason {
    /// The agent's owner built the layer, so only the owner can rebuild it.
    OwnerBuilt,
    /// No dark factory layer is published for the target version.
    StockLayerUnpublished,
    /// The layer published for the target version is built on another runner.
    StockBaseMismatch {
        published_base: String,
        target: String,
    },
    /// The registry could not answer which layer is published.
    StockRegistryUnreachable(String),
    /// The target runner digest is unknown, so no published base can match it.
    TargetRunnerUnknown,
}

/// The runner a layered agent's SandboxTemplate must render after the upgrade.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum ExpectedRunner {
    /// Exactly this digest-pinned layer.
    Image(String),
    /// The platform runner: no per-agent template, or one on the platform image.
    PlatformRunner,
}

/// The registry's answer for the dark factory layer published for `--to`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum StockRunnerLookup {
    /// No affected binding is stock, so the registry was not asked.
    NotNeeded,
    Published(crate::examples::PublishedStockRunner),
    Unpublished,
    Unreachable(String),
}

/// Whether `binding` names the dark factory layer this project publishes:
/// the repository before `@` is exactly the published one. A lookalike
/// repository, another registry, or a tag-only binding is owner-built.
pub(crate) fn is_stock_layer(binding: &str) -> bool {
    binding.split_once('@').is_some_and(|(repository, _)| {
        repository == crate::examples::DARK_FACTORY_RUNNER_REPOSITORY
    })
}

/// The bindings the upgrade changes, given the current and target runners.
fn affected_bindings<'a>(
    bindings: &'a BTreeMap<String, String>,
    current: Option<&str>,
    target: Option<&str>,
) -> Vec<&'a String> {
    let layered: Vec<String> = bindings.keys().cloned().collect();
    let affected = crate::cluster_secrets::layers_stopping_to_match(&layered, current, target);
    bindings
        .keys()
        .filter(|agent| affected.contains(agent))
        .collect()
}

/// Whether planning needs the registry: a target runner is known and some
/// binding the upgrade changes is stock.
pub(crate) fn needs_stock_lookup(
    bindings: &BTreeMap<String, String>,
    current: Option<&str>,
    target: Option<&str>,
) -> bool {
    target.is_some()
        && affected_bindings(bindings, current, target)
            .into_iter()
            .any(|agent| is_stock_layer(&bindings[agent]))
}

/// The pure part of [`LiveHost::compute_runner_layers`] (#3218, #4321). The
/// affected set is [`crate::cluster_secrets::layers_stopping_to_match`]: the
/// deploy guard holds every bound layer on the current runner, so all of them
/// stop matching when the runner changes, and an unknown side counts as a
/// change. An affected stock binding is rebound only to the registry's answer
/// for `--to`, never to its own digest, and only when that layer's base is the
/// target runner (ADR 0173 decision 5). Every other affected binding is planned
/// for clearing; unbindable stock layers refuse Validate unless opted in.
pub(crate) fn plan_runner_layers(
    bindings: &BTreeMap<String, String>,
    current: Option<&str>,
    target: Option<&str>,
    stock: &StockRunnerLookup,
) -> RunnerLayerPlan {
    let affected = affected_bindings(bindings, current, target);
    let mut plan = RunnerLayerPlan::default();
    for (agent, binding) in bindings {
        if !affected.contains(&agent) {
            plan.kept.push((agent.clone(), binding.clone()));
            continue;
        }
        if !is_stock_layer(binding) {
            plan.clears
                .push((agent.clone(), LayerClearReason::OwnerBuilt));
            continue;
        }
        let Some(target) = target else {
            plan.clears
                .push((agent.clone(), LayerClearReason::TargetRunnerUnknown));
            continue;
        };
        let reason = match stock {
            StockRunnerLookup::Published(published)
                if crate::cluster_secrets::same_runner(&published.base_image, target) =>
            {
                plan.rebinds
                    .push((agent.clone(), published.layer_image.clone()));
                continue;
            }
            StockRunnerLookup::Published(published) => LayerClearReason::StockBaseMismatch {
                published_base: published.base_image.clone(),
                target: target.to_string(),
            },
            StockRunnerLookup::Unpublished => LayerClearReason::StockLayerUnpublished,
            StockRunnerLookup::Unreachable(detail) => {
                LayerClearReason::StockRegistryUnreachable(detail.clone())
            }
            StockRunnerLookup::NotNeeded => LayerClearReason::StockRegistryUnreachable(
                "the published layer was not looked up".into(),
            ),
        };
        plan.clears.push((agent.clone(), reason));
    }
    plan
}

/// The plan line naming every agent rebound to the dark factory layer
/// published for `to` (#4321). `None` when there are none.
pub(crate) fn runner_layer_rebind_line(plan: &RunnerLayerPlan, to: &str) -> Option<String> {
    if plan.rebinds.is_empty() {
        return None;
    }
    let pairs: Vec<String> = plan
        .rebinds
        .iter()
        .map(|(agent, image)| format!("{agent}={image}"))
        .collect();
    Some(format!(
        "runner layers rebound: the platform runner changes, so this upgrade binds {} to the \
         dark factory runner layer published for {to}, built on the target runner. After the \
         helm upgrade it retires their SandboxClaims whose runner is not the planned layer, or \
         cannot be resolved, and keeps sandboxes already on the target layer. If a claim, pod \
         or template read fails, it retires all of their claims",
        pairs.join(", ")
    ))
}

/// The Validate refusal for stock layers that cannot be rebound (#4344).
/// Owner-built clears remain the owner's responsibility. `None` when every
/// stock binding can be rebound or kept.
pub(crate) fn stock_runner_layer_refusal(plan: &RunnerLayerPlan, to: &str) -> Option<String> {
    let mut stock: Vec<_> = plan
        .clears
        .iter()
        .filter_map(|(agent, reason)| {
            let (why, remediation): (String, &str) = match reason {
                LayerClearReason::OwnerBuilt => return None,
                LayerClearReason::StockLayerUnpublished => (
                    format!(
                        "the dark factory runner layer for {to} is not published at {}:{to}",
                        crate::examples::DARK_FACTORY_RUNNER_REPOSITORY
                    ),
                    "rerun once that tag is published, or choose a --to whose layer is published",
                ),
                LayerClearReason::StockBaseMismatch {
                    published_base,
                    target,
                } => (
                    format!(
                        "the layer published for {to} is built on {published_base}, not the \
                         target runner {target}"
                    ),
                    "remove the agentSandbox.runner image or digest override from the \
                     installation's values so the target renders the published runner, then rerun",
                ),
                LayerClearReason::StockRegistryUnreachable(detail) => (
                    format!(
                        "the registry could not say which layer is published for {to}: {detail}"
                    ),
                    "restore read access to ghcr.io from this host, then rerun",
                ),
                LayerClearReason::TargetRunnerUnknown => (
                    "the target runner is unknown, so no published layer can be proven to match it"
                        .into(),
                    "set the chart value agentSandbox.runner.digest so the target runner is \
                     known, then rerun",
                ),
            };
            Some((agent, format!("{agent} ({why}; {remediation})")))
        })
        .collect();
    if stock.is_empty() {
        return None;
    }
    stock.sort_by(|a, b| a.0.cmp(b.0));
    let entries: Vec<String> = stock.into_iter().map(|(_, entry)| entry).collect();
    Some(format!(
        "stock runner layer cannot be rebound for {to}: {}. To clear these bindings anyway, \
         so the agents run the platform runner without their layer until rebound, rerun with \
         --allow-stock-layer-clear.",
        entries.join("; ")
    ))
}

/// The operator-facing line naming every stock agent the upgrade clears, why,
/// and the stock remedy (#4321). Owner-built clears stay in
/// [`runner_layer_notice`]. `None` when there are none.
pub(crate) fn stock_runner_layer_notice(
    plan: &RunnerLayerPlan,
    namespace: &str,
    release: &str,
    to: &str,
) -> Option<String> {
    let stock: Vec<String> = plan
        .clears
        .iter()
        .filter_map(|(agent, reason)| {
            let why = match reason {
                LayerClearReason::OwnerBuilt => return None,
                LayerClearReason::StockLayerUnpublished => {
                    format!("the dark factory runner layer for {to} is not published")
                }
                LayerClearReason::StockBaseMismatch {
                    published_base,
                    target,
                } => format!(
                    "the layer published for {to} is built on {published_base}, not the target \
                     runner {target}"
                ),
                LayerClearReason::StockRegistryUnreachable(detail) => {
                    format!(
                        "the registry could not say which layer is published for {to}: {detail}"
                    )
                }
                LayerClearReason::TargetRunnerUnknown => {
                    "the target runner is unknown, so no published layer can be proven to match it"
                        .to_string()
                }
            };
            Some(format!(
                "{agent} ({why}; rebind with `curie cluster factory --namespace {namespace} \
                 --release {release} --runner-image \
                 {agent}={}@sha256:<digest>` using the digest of the layer published for {to}, \
                 or run `curie example dark-factory render --out <dir>` from a curie {to} CLI and \
                 then `curie cluster deploy --namespace {namespace} --release {release} \
                 --plugin-dir <dir> --agent {agent}`)",
                crate::examples::DARK_FACTORY_RUNNER_REPOSITORY
            ))
        })
        .collect();
    if stock.is_empty() {
        return None;
    }
    Some(format!(
        "stock runner layers: the platform runner changes and the dark factory runner layer of \
         these agent(s) cannot be rebound for {to}, so this upgrade clears \
         agentSandbox.runnerImages for them and they run the platform runner WITHOUT their \
         layer until rebound: {}. After the helm \
         upgrade it retires their SandboxClaims whose runner is not the planned layer, or \
         cannot be resolved, and keeps sandboxes already on the target layer. If a claim, pod \
         or template read fails, it retires all of their claims",
        stock.join("; ")
    ))
}

/// The owner-built notice, then the opted-in stock notice, for cleared agents.
fn runner_layer_warnings(plan: &RunnerLayerPlan, opts: &UpgradeOpts) -> Vec<String> {
    let stock_notice = if opts.allow_stock_layer_clear {
        stock_runner_layer_notice(plan, &opts.common.namespace, &opts.common.release, &opts.to)
    } else {
        None
    };
    runner_layer_notice(&plan.owner_built_clears())
        .into_iter()
        .chain(stock_notice)
        .collect()
}

/// The SandboxTemplates of one release as `(name, first container image)`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObservedTemplates {
    items: Vec<(String, Option<String>)>,
}

/// Read `kubectl get sandboxtemplates -o json` into [`ObservedTemplates`].
pub(crate) fn parse_sandbox_templates(raw: &str) -> Result<ObservedTemplates> {
    let list: serde_json::Value =
        serde_json::from_str(raw).context("SandboxTemplate list is not JSON")?;
    let items = list
        .get("items")
        .and_then(|items| items.as_array())
        .context("SandboxTemplate list has no items")?;
    Ok(ObservedTemplates {
        items: items
            .iter()
            .filter_map(|item| {
                let name = item.pointer("/metadata/name")?.as_str()?.to_string();
                let image = item
                    .pointer("/spec/podTemplate/spec/containers/0/image")
                    .and_then(|image| image.as_str())
                    .map(str::to_string);
                Some((name, image))
            })
            .collect(),
    })
}

/// The effective `fullnameOverride` and `nameOverride`, as Helm merges values:
/// a key present in the overlay (even `""` or null) wins over the chart default.
pub(crate) fn effective_name_values(
    chart_defaults: Option<&serde_json::Value>,
    overlay: &serde_json::Value,
) -> serde_json::Value {
    let mut out = serde_json::Map::new();
    for key in ["fullnameOverride", "nameOverride"] {
        if let Some(value) = overlay
            .get(key)
            .or_else(|| chart_defaults.and_then(|defaults| defaults.get(key)))
        {
            out.insert(key.to_string(), value.clone());
        }
    }
    serde_json::Value::Object(out)
}

/// Compare each planned runner with the rendered SandboxTemplates (#4321).
/// Names come from the release's `fullname`, never from the templates that
/// happen to exist: the platform template is exactly `<fullname>-runner` and
/// an agent's is exactly `<fullname>-agent-<agent>-runner`, so `bot` never
/// matches `agent-bot`. A rebound or kept agent needs its template on the
/// planned image. A cleared agent may have no template, but one it has must
/// render the platform image.
pub(crate) fn template_canary_issues(
    fullname: &str,
    expected: &[(String, ExpectedRunner)],
    observed: &ObservedTemplates,
) -> Vec<String> {
    let platform_name = format!("{fullname}-runner");
    let platform = observed
        .items
        .iter()
        .find(|(name, _)| *name == platform_name);
    let shown = |image: Option<&String>| {
        image
            .cloned()
            .unwrap_or_else(|| "no runner image".to_string())
    };
    let mut issues = Vec::new();
    for (agent, runner) in expected {
        if platform.is_none() {
            issues.push(format!(
                "agent {agent}: the platform SandboxTemplate {platform_name} is missing, so the \
                 upgrade cannot confirm its runner"
            ));
            continue;
        }
        let name = format!("{fullname}-agent-{agent}-runner");
        let found = observed.items.iter().find(|(item, _)| *item == name);
        match (runner, found) {
            (ExpectedRunner::Image(image), None) => issues.push(format!(
                "agent {agent}: SandboxTemplate {name} is missing, but the upgrade planned {image}"
            )),
            (ExpectedRunner::Image(image), Some((_, rendered))) => {
                if rendered.as_deref() != Some(image.as_str()) {
                    issues.push(format!(
                        "agent {agent}: SandboxTemplate {name} renders {}, but the upgrade \
                         planned {image}",
                        shown(rendered.as_ref())
                    ));
                }
            }
            (ExpectedRunner::PlatformRunner, None) => {}
            (ExpectedRunner::PlatformRunner, Some((_, rendered))) => {
                let platform_image = platform.and_then(|(_, image)| image.as_ref());
                if rendered.is_none() || rendered.as_ref() != platform_image {
                    issues.push(format!(
                        "agent {agent}: SandboxTemplate {name} renders {}, but the upgrade \
                         planned the platform runner {}",
                        shown(rendered.as_ref()),
                        shown(platform_image)
                    ));
                }
            }
        }
    }
    issues
}

/// The operator-facing line naming every agent whose layered runner stops
/// matching (#3218, ADR 0173 decision 5). `None` when there are none.
pub(crate) fn runner_layer_notice(agents: &[String]) -> Option<String> {
    if agents.is_empty() {
        return None;
    }
    Some(format!(
        "runner layers: the platform runner changes, so the layered runner of agent(s) {} \
         will stop matching. This upgrade clears agentSandbox.runnerImages for them: they run \
         the platform runner WITHOUT their layer until their owners rebuild with `curie build \
         --plugin-dir <dir> --registry <ref>` against the upgraded CLI and redeploy with \
         `curie cluster deploy`. After the helm upgrade it retires their SandboxClaims whose \
         runner is not the planned layer, or cannot be resolved, and keeps sandboxes already on \
         the target layer. If a claim, pod or template read fails, it retires all of their \
         claims. Retired threads start fresh on the platform runner at their next turn",
        agents.join(", ")
    ))
}

fn completed_output(
    record: &UpgradeRecord,
    previous_serving: bool,
    failed_phase: Option<UpgradePhase>,
    compatibility: Option<serde_json::Value>,
) -> ClusterUpgradeOutput {
    let last = record
        .completed
        .last()
        .map(UpgradePhase::as_str)
        .unwrap_or("plan");
    ClusterUpgradeOutput::Completed {
        status: record.status.clone(),
        phase: if record.status == "succeeded" {
            "commit".into()
        } else {
            failed_phase
                .map(|p| p.as_str().to_string())
                .unwrap_or_else(|| last.into())
        },
        target_version: record.target_version.clone(),
        from_version: record.from_version.clone(),
        known_good_version: record.known_good_version.clone(),
        resumed: record.resumed,
        previous_serving,
        unchanged: record.status == "succeeded"
            && record.from_version.as_deref() == Some(record.target_version.as_str()),
        plan: record.plan.clone(),
        convergence: record.convergence.clone(),
        canary: record.canary.clone(),
        fail_forward: record.fail_forward.clone(),
        compatibility,
    }
}

/// Bound a fail-forward reason: the observer can report one line per unhealthy
/// container, and the operator needs a reason, not a log dump.
fn truncate_reason(detail: &str) -> String {
    const LIMIT: usize = 600;
    if detail.chars().count() <= LIMIT {
        return detail.to_string();
    }
    let kept: String = detail.chars().take(LIMIT).collect();
    format!("{kept}... (truncated; run `curie cluster status` for the full observation)")
}

fn fail_forward_for(opts: &UpgradeOpts, previous_serving: bool, reason: &str) -> FailForward {
    let mut args = if previous_serving {
        vec![plain("cluster"), plain("rollback"), plain("--yes")]
    } else {
        vec![
            plain("cluster"),
            plain("upgrade"),
            plain("--to"),
            plain(&opts.to),
        ]
    };
    args.extend([
        plain("--release"),
        plain(&opts.common.release),
        plain("--namespace"),
        plain(&opts.common.namespace),
    ]);
    if let Ok(context) = std::env::var("HELM_KUBECONTEXT") {
        if !context.trim().is_empty() {
            args.push(plain("--context"));
            args.push(plain(context));
        }
    }
    if !previous_serving && opts.chart.pending_release().is_none() {
        args.push(plain("--chart"));
        args.push(plain(opts.chart.operand()));
    }
    FailForward {
        command: OpsCommand::new("curie", args).display(),
        reason: reason.to_string(),
    }
}

#[cfg(test)]
mod fail_forward_tests {
    use super::*;

    fn opts(chart: UpgradeChart) -> UpgradeOpts {
        UpgradeOpts {
            file_values: None,
            common: CommonOpts {
                namespace: "acme-test".into(),
                release: "acme-bot".into(),
                dry_run: false,
            },
            to: "0.9.0".into(),
            chart,
            yes: true,
            forward_only: false,
            allow_stock_layer_clear: false,
            take_over: None,
        }
    }

    struct ContextGuard(Option<String>);

    impl ContextGuard {
        fn set(context: Option<&str>) -> Self {
            let guard = Self(std::env::var("HELM_KUBECONTEXT").ok());
            match context {
                Some(context) => std::env::set_var("HELM_KUBECONTEXT", context),
                None => std::env::remove_var("HELM_KUBECONTEXT"),
            }
            guard
        }
    }

    impl Drop for ContextGuard {
        fn drop(&mut self) {
            match &self.0 {
                Some(context) => std::env::set_var("HELM_KUBECONTEXT", context),
                None => std::env::remove_var("HELM_KUBECONTEXT"),
            }
        }
    }

    #[tokio::test]
    async fn upgrade_recovery_preserves_context_and_available_chart_operand() {
        let _lock = crate::PROCESS_ENV_LOCK.lock().await;
        let _guard = ContextGuard::set(Some("test-context"));
        for chart in [
            UpgradeChart::AvailableLocal("charts/curie".into()),
            UpgradeChart::HelmReference("acme/curie".into()),
        ] {
            let opts = opts(chart);
            let recovery = fail_forward_for(&opts, false, "convergence failed");
            assert_eq!(
                recovery.command,
                format!(
                    "curie cluster upgrade --to 0.9.0 --release acme-bot --namespace acme-test --context test-context --chart {}",
                    opts.chart.operand()
                )
            );
            assert_eq!(recovery.reason, "convergence failed");
        }
    }

    #[tokio::test]
    async fn pending_release_recovery_preserves_context_without_chart() {
        let _lock = crate::PROCESS_ENV_LOCK.lock().await;
        let _guard = ContextGuard::set(Some("test-context"));
        let opts = opts(UpgradeChart::PendingRelease {
            source_url: "https://example.com/curie-0.9.0.tgz".into(),
            cache_path: "/cache/curie-0.9.0.tgz".into(),
        });
        let recovery = fail_forward_for(&opts, false, "convergence failed");
        assert_eq!(
            recovery.command,
            "curie cluster upgrade --to 0.9.0 --release acme-bot --namespace acme-test --context test-context"
        );
    }

    #[tokio::test]
    async fn rollback_recovery_preserves_context_without_chart() {
        let _lock = crate::PROCESS_ENV_LOCK.lock().await;
        let _guard = ContextGuard::set(Some("test-context"));
        let recovery = fail_forward_for(
            &opts(UpgradeChart::AvailableLocal("charts/curie".into())),
            true,
            "migration failed",
        );
        assert_eq!(
            recovery.command,
            "curie cluster rollback --yes --release acme-bot --namespace acme-test --context test-context"
        );
    }

    #[tokio::test]
    async fn recovery_omits_unset_or_blank_context() {
        let _lock = crate::PROCESS_ENV_LOCK.lock().await;
        for context in [None, Some(""), Some("  ")] {
            let _guard = ContextGuard::set(context);
            let opts = opts(UpgradeChart::HelmReference("acme/curie".into()));
            assert_eq!(
                fail_forward_for(&opts, false, "failed").command,
                "curie cluster upgrade --to 0.9.0 --release acme-bot --namespace acme-test --chart acme/curie"
            );
            assert_eq!(
                fail_forward_for(&opts, true, "failed").command,
                "curie cluster rollback --yes --release acme-bot --namespace acme-test"
            );
        }
    }
}

trait UpgradeDriver {
    fn current(&self) -> Option<String>;
    fn set_current(&mut self, version: Option<String>);
    fn known_good(&self) -> Option<String>;
    fn set_known_good(&mut self, version: Option<String>);
    fn load_record(&self) -> Option<UpgradeRecord>;
    /// Persisting the checkpoint is part of the phase, not a side effect: a
    /// lost checkpoint means the next run cannot resume (R5).
    fn store_record(&mut self, record: UpgradeRecord) -> Result<()>;
    fn secret(&self) -> Option<&str> {
        None
    }
    /// The redacted `config schema: <from> -> <to>` plan line (#2299) and the
    /// migration change lines after it (#4322), when a retained configuration
    /// was read and migrated.
    fn schema_plan(&self) -> Vec<String> {
        Vec::new()
    }
    fn recovery_plan(&self) -> Vec<String> {
        Vec::new()
    }
    /// Whether Apply hands Helm a retained values overlay via `-f` (#2863).
    fn retained_values(&self) -> bool {
        false
    }
    /// What this upgrade does to each layered agent (#3218, #4321). Apply
    /// rebinds or clears each changed `agentSandbox.runnerImages.<agent>` in
    /// the same `helm upgrade`.
    fn runner_layer_plan(&self) -> RunnerLayerPlan {
        RunnerLayerPlan::default()
    }
    fn runner_layer_pending(&self) -> Option<String> {
        None
    }
    fn repository_runner_plan_lines(&self) -> Vec<String> {
        Vec::new()
    }
    /// Work Apply finishes before Helm runs (ADR 0216 repository runner
    /// rebuilds). A failure here leaves the release unchanged.
    fn prepare_apply(&mut self) -> Result<()> {
        Ok(())
    }
    /// Make every deployed runner template admissible under the target
    /// release before Helm installs its admission policy. Helm resumes the
    /// worker as its last step, so nothing may be left to do after it that a
    /// claim depends on. A failure here leaves the release unchanged.
    fn prepare_runner_templates(&mut self) -> Result<()> {
        Ok(())
    }
    /// Align every deployed runner template with the chart Helm just applied.
    /// Runs straight after Helm and ahead of every other post-apply step, so
    /// none of them can delay or skip it.
    fn reconcile_runner_templates(&mut self) -> Result<()> {
        Ok(())
    }
    /// Retire the SandboxClaims of every agent [`Self::runner_layer_plan`]
    /// rebinds or clears after Apply (#3422, #4321), so a live thread's next
    /// turn cold-starts on its new runner instead of keeping the old layer.
    fn retire_runner_layer_claims(&mut self) -> Result<()> {
        Ok(())
    }

    fn helm_timeout_seconds(&self) -> u64 {
        HELM_TIMEOUT_DEFAULT_SECS
    }
    fn redact(&self, text: &str) -> String {
        match self.secret() {
            Some(secret) => text.replace(secret, &mask_secret(secret)),
            None => text.to_string(),
        }
    }
    /// A pre-mutation refusal carrying its own operator-facing detail, checked
    /// before the two boolean gates below. [`LiveHost`] answers it; only
    /// [`FakeUpgradeHost`] relies on the boolean defaults.
    fn validate_refusal(&self) -> Option<String> {
        None
    }
    fn refuse_config(&self) -> bool {
        false
    }
    fn refuse_schema(&self) -> bool {
        false
    }
    /// A fresh read of the version the release actually reports. Defaults to
    /// the driver's own bookkeeping; [`LiveHost`] re-reads Helm so Commit
    /// stamps known-good from a post-condition, never from the request.
    fn observed_version(&self) -> Option<String> {
        self.current()
    }
    /// The DrainPreflight worker-reachability check, not an observation of
    /// the real #2010 drain gate (issue #2830). See `LiveHost::live_drain_preflight`.
    fn drain_preflight_once(&mut self) -> Result<bool>;
    fn apply_target(&mut self, to: &str) -> Result<()>;
    fn observe_convergence(&self) -> Result<ConvergenceVerdict>;
    /// The Canary, checking each layered agent's template against `expected`
    /// (the record's stored expectations, or the host plan's when it has none).
    fn run_canary(&self, expected: &[(String, ExpectedRunner)]) -> Result<CanaryVerdict>;
    fn serving_previous(&self) -> bool;
    fn interrupt_after(&self) -> Option<UpgradePhase> {
        None
    }
    fn fail_at(&self) -> Option<UpgradePhase> {
        None
    }
    fn compatibility_decision(&self) -> Option<serde_json::Value> {
        None
    }
}

/// Run the upgrade lifecycle against a host. Tests inject a [`FakeUpgradeHost`].
pub async fn run_lifecycle(
    opts: UpgradeOpts,
    host: &mut FakeUpgradeHost,
) -> Result<ClusterUpgradeOutput> {
    run_lifecycle_inner(opts, host).await
}

async fn run_lifecycle_inner<H: UpgradeDriver>(
    opts: UpgradeOpts,
    host: &mut H,
) -> Result<ClusterUpgradeOutput> {
    if opts.to.trim().is_empty() {
        bail!("--to requires a target version");
    }
    let from = host.current();
    let same_version = from.as_deref() == Some(opts.to.as_str())
        && host.known_good().as_deref() == Some(opts.to.as_str());
    let mut plan = plan_lines(
        &opts,
        from.as_deref(),
        host.secret(),
        &host.schema_plan(),
        host.retained_values(),
        &host.runner_layer_plan(),
        host.helm_timeout_seconds(),
    );
    plan.extend(host.runner_layer_pending());
    plan.extend(host.repository_runner_plan_lines());
    if same_version {
        // #2861: the rerun runs no Helm upgrade, so the plan must not show one.
        plan.retain(|line| {
            !line.starts_with("helm upgrade ")
                && !line.starts_with("kubectl ")
                && !line.starts_with("retire SandboxClaims ")
                && !line.starts_with("phase drain_preflight:")
                && !line.starts_with("phase checkpoint:")
                && !line.starts_with("phase migrate:")
                && !line.starts_with(REPOSITORY_RUNNER_REBUILD_PREFIX)
        });
        if host.validate_refusal().is_none() {
            plan.insert(
                2,
                format!(
                    "phases drain_preflight, checkpoint, migrate, apply skipped: {} is already installed and known-good, so no helm upgrade runs; converge, canary and commit re-verify it",
                    opts.to
                ),
            );
        }
    }
    // Recovery still runs when the serving version is already known good.
    // Insert it after filtering the lifecycle's same-version skipped commands.
    plan.splice(2..2, host.recovery_plan());
    let mut plan: Vec<String> = plan.into_iter().map(|l| host.redact(&l)).collect();

    if opts.common.dry_run {
        // The plan is what the command WILL do, so a dry run that computed the
        // read-only pre-mutation checks must show the refusal the real run
        // would hit at Validate instead of printing a clean nine-phase plan,
        // and must fail like that real run does (#2862).
        let refusal = host.validate_refusal().or_else(|| {
            if host.refuse_config() {
                Some("configuration compatibility check refused the overlay before mutation".into())
            } else if host.refuse_schema() {
                Some("database/application compatibility check refused the target schema before mutation".into())
            } else {
                None
            }
        });
        let refusal = refusal.map(|detail| host.redact(&detail));
        if let Some(detail) = &refusal {
            plan.push(format!("refusal at validate: {detail}"));
        }
        let output = ClusterUpgradeOutput::DryRun(crate::ui::DryRunPlan { lines: plan });
        return match refusal {
            Some(detail) => Err(crate::ui::ui().failed_report(&output, anyhow::anyhow!(detail))),
            None => Ok(output),
        };
    }

    let mut record = match host.load_record() {
        Some(existing)
            if existing.target_version == opts.to && existing.status == "in_progress" =>
        {
            let mut existing = existing;
            existing.resumed = true;
            // Before Apply the plan may have been recomputed (a rerun can see a new
            // chart or registry), so the recorded expectations would be stale.
            if !existing.completed.contains(&UpgradePhase::Apply) {
                existing.runner_canary = Some(host.runner_layer_plan().canary_expectations());
            }
            existing
        }
        Some(existing)
            if existing.target_version != opts.to && existing.status == "in_progress" =>
        {
            bail!(
                "an upgrade to {} is already in progress; resume it or wait",
                existing.target_version
            );
        }
        _ => UpgradeRecord {
            target_version: opts.to.clone(),
            from_version: from.clone(),
            known_good_version: host.known_good(),
            completed: Vec::new(),
            skipped: Vec::new(),
            failed_phase: None,
            status: "in_progress".into(),
            plan: plan.clone(),
            drain_completed: false,
            convergence: None,
            canary: None,
            runner_canary: Some(host.runner_layer_plan().canary_expectations()),
            fail_forward: None,
            resumed: false,
        },
    };

    // Resume after Validate still honors a freshly computed refusal and
    // must not replay DrainPreflight to reach it.
    if host.validate_refusal().is_some() || host.refuse_config() || host.refuse_schema() {
        execute_phase(UpgradePhase::Validate, &opts, host, &mut record)?;
    }

    for phase in remaining_after(&record) {
        if same_version
            && matches!(
                phase,
                UpgradePhase::DrainPreflight
                    | UpgradePhase::Checkpoint
                    | UpgradePhase::Migrate
                    | UpgradePhase::Apply
            )
        {
            record.skipped.push(phase);
            host.store_record(record.clone())?;
            continue;
        }
        if phase == UpgradePhase::DrainPreflight && from.is_none() {
            record.skipped.push(phase);
            host.store_record(record.clone())?;
            continue;
        }

        match execute_phase(phase, &opts, host, &mut record)? {
            PhaseOutcome::Continue => {
                record.completed.push(phase);
                host.store_record(record.clone())?;
                if host.interrupt_after() == Some(phase) {
                    bail!("interrupted after durable phase {}", phase.as_str());
                }
            }
            PhaseOutcome::Failed => {
                record.status = "failed".into();
                record.failed_phase = Some(phase);
                let previous = host.serving_previous();
                if record.fail_forward.is_none() {
                    record.fail_forward = Some(fail_forward_for(
                        &opts,
                        previous,
                        &format!("upgrade failed during {}", phase.as_str()),
                    ));
                }
                // Ruling 8.4: the phase failure is the verdict the operator
                // must act on. A lost checkpoint here must travel beside it,
                // never replace it -- raising with `?` would drop the
                // structured output, the convergence payload and fail-forward.
                if let Err(error) = host.store_record(record.clone()) {
                    if let Some(forward) = record.fail_forward.as_mut() {
                        forward.reason =
                            format!("{}; {}", forward.reason, host.redact(&format!("{error:#}")));
                    }
                }
                return Ok(completed_output(
                    &record,
                    previous,
                    Some(phase),
                    host.compatibility_decision(),
                ));
            }
        }
    }

    record.status = "succeeded".into();
    record.known_good_version = Some(opts.to.clone());
    host.set_known_good(Some(opts.to.clone()));
    host.store_record(record.clone())?;
    Ok(completed_output(
        &record,
        true,
        None,
        host.compatibility_decision(),
    ))
}

/// The terminal failure for a phase whose observer reported `issues`: their
/// redacted, truncated text becomes the reason.
fn issues_fail_forward<H: UpgradeDriver>(
    opts: &UpgradeOpts,
    host: &H,
    phase: &str,
    issues: &[String],
) -> FailForward {
    let detail = truncate_reason(&host.redact(&issues.join("; ")));
    fail_forward_for(
        opts,
        host.serving_previous(),
        &format!("upgrade failed during {phase}: {detail}"),
    )
}

enum PhaseOutcome {
    Continue,
    Failed,
}

fn execute_phase<H: UpgradeDriver>(
    phase: UpgradePhase,
    opts: &UpgradeOpts,
    host: &mut H,
    record: &mut UpgradeRecord,
) -> Result<PhaseOutcome> {
    if host.fail_at() == Some(phase) {
        return Ok(PhaseOutcome::Failed);
    }
    match phase {
        UpgradePhase::Plan => Ok(PhaseOutcome::Continue),
        UpgradePhase::Validate => {
            if let Some(detail) = host.validate_refusal() {
                bail!("{detail}");
            }
            if host.refuse_config() {
                bail!("configuration compatibility check refused the overlay before mutation");
            }
            if host.refuse_schema() {
                bail!("database/application compatibility check refused the target schema before mutation");
            }
            Ok(PhaseOutcome::Continue)
        }
        UpgradePhase::DrainPreflight => {
            if record.drain_completed {
                return Ok(PhaseOutcome::Continue);
            }
            if !host.drain_preflight_once()? {
                record.fail_forward = Some(fail_forward_for(
                    opts,
                    true,
                    "the worker workload could not be confirmed reachable ahead of the drain gate; retry once the cluster API responds",
                ));
                return Ok(PhaseOutcome::Failed);
            }
            record.drain_completed = true;
            Ok(PhaseOutcome::Continue)
        }
        UpgradePhase::Checkpoint => Ok(PhaseOutcome::Continue),
        UpgradePhase::Migrate => Ok(PhaseOutcome::Continue),
        UpgradePhase::Apply => {
            if let Err(error) = host.prepare_apply() {
                // Nothing has reached Helm yet, so the release is unchanged and
                // rollback is the wrong remedy: the operator reruns the upgrade.
                record.fail_forward = Some(fail_forward_for(
                    opts,
                    false,
                    &format!(
                        "repository runner rebuild failed before Helm ran, so installed values are unchanged; fix the cause and rerun the upgrade: {}",
                        truncate_reason(&host.redact(&format!("{error:#}")))
                    ),
                ));
                return Ok(PhaseOutcome::Failed);
            }
            if let Err(error) = host.prepare_runner_templates() {
                record.fail_forward = Some(fail_forward_for(
                    opts,
                    false,
                    &format!(
                        "deployed runner templates could not be prepared for the target admission policy before Helm ran, so the release is unchanged; fix the cause and rerun the upgrade: {}",
                        truncate_reason(&host.redact(&format!("{error:#}")))
                    ),
                ));
                return Ok(PhaseOutcome::Failed);
            }
            if let Err(error) = host.apply_target(&opts.to) {
                // A Helm render or apply error used to leave the checkpoint
                // at migrate / in_progress (#3849). Store the same terminal
                // failure the other phases already record.
                record.fail_forward = Some(fail_forward_for(
                    opts,
                    host.serving_previous(),
                    &format!(
                        "upgrade failed during apply: {}",
                        truncate_reason(&host.redact(&format!("{error:#}")))
                    ),
                ));
                return Ok(PhaseOutcome::Failed);
            }
            // Ahead of claim retirement: its deletes wait on pods, and a
            // deployed template must not stay out of line with the applied
            // chart behind them, or be left that way when one fails.
            if let Err(error) = host.reconcile_runner_templates() {
                record.fail_forward = Some(fail_forward_for(
                    opts,
                    host.serving_previous(),
                    &format!(
                        "upgrade failed during apply: {}",
                        truncate_reason(&host.redact(&format!("{error:#}")))
                    ),
                ));
                return Ok(PhaseOutcome::Failed);
            }
            // #3422: a cleared layer only reaches live threads once their
            // claims are gone, as `cluster deploy` does (#3300).
            if let Err(error) = host.retire_runner_layer_claims() {
                record.fail_forward = Some(fail_forward_for(
                    opts,
                    host.serving_previous(),
                    &format!(
                        "upgrade failed during apply: {}",
                        truncate_reason(&host.redact(&format!("{error:#}")))
                    ),
                ));
                return Ok(PhaseOutcome::Failed);
            }
            Ok(PhaseOutcome::Continue)
        }
        UpgradePhase::Converge => {
            let verdict = host.observe_convergence()?;
            record.convergence = Some(verdict.convergence.clone());
            if !verdict.convergence.exact {
                // Carry the observer's own text (including an unreadable
                // cluster's recovery hint) instead of letting the generic
                // "upgrade failed during converge" replace it.
                if !verdict.issues.is_empty() {
                    record.fail_forward =
                        Some(issues_fail_forward(opts, host, "converge", &verdict.issues));
                }
                return Ok(PhaseOutcome::Failed);
            }
            Ok(PhaseOutcome::Continue)
        }
        UpgradePhase::Canary => {
            let expected = record
                .runner_canary
                .clone()
                .unwrap_or_else(|| host.runner_layer_plan().canary_expectations());
            let verdict = host.run_canary(&expected)?;
            record.canary = Some(verdict.canary.clone());
            if !verdict.canary.passed {
                // Name what the canary saw, as Converge does.
                if !verdict.issues.is_empty() {
                    record.fail_forward =
                        Some(issues_fail_forward(opts, host, "canary", &verdict.issues));
                }
                return Ok(PhaseOutcome::Failed);
            }
            Ok(PhaseOutcome::Continue)
        }
        UpgradePhase::Commit => {
            if record.convergence.as_ref().is_none_or(|c| !c.exact)
                || record.canary.as_ref().is_none_or(|c| !c.passed)
            {
                return Ok(PhaseOutcome::Failed);
            }
            // Ruling 8.11: known-good is a claim about what the cluster is
            // serving, so it is stamped from a post-condition read of the
            // release, never from the requested string.
            let observed = host.observed_version();
            if observed.as_deref() != Some(opts.to.as_str()) {
                let previous = host.serving_previous();
                record.fail_forward = Some(fail_forward_for(
                    opts,
                    previous,
                    &format!(
                        "the release reports {} at commit, not the requested {}",
                        observed.as_deref().unwrap_or("no version"),
                        opts.to
                    ),
                ));
                return Ok(PhaseOutcome::Failed);
            }
            host.set_known_good(observed.clone());
            record.known_good_version = observed;
            Ok(PhaseOutcome::Continue)
        }
    }
}

/// A Converge verdict: the reported sub-flags plus the observer's own issue
/// text. The text is not part of the `--json` convergence payload; it is what
/// the Converge phase puts in `fail_forward.reason` so an actionable recovery
/// string from the observer reaches the operator instead of being replaced by
/// the generic "upgrade failed during converge".
pub struct ConvergenceVerdict {
    pub convergence: Convergence,
    pub issues: Vec<String>,
}

impl From<Convergence> for ConvergenceVerdict {
    fn from(convergence: Convergence) -> Self {
        Self {
            convergence,
            issues: Vec::new(),
        }
    }
}

/// A Canary verdict: the reported `{passed}` plus the issue text the Canary
/// phase puts in `fail_forward.reason` (#4321). The text is not part of the
/// `--json` canary payload.
pub struct CanaryVerdict {
    pub canary: Canary,
    pub issues: Vec<String>,
}

/// Map one convergence observation onto the reported sub-flags. Every field
/// comes from a facet the observer genuinely determined; none is a literal.
fn convergence_from(observation: &super::convergence::Observation) -> Convergence {
    use super::convergence::Facet;
    let replicas = observation.holds(Facet::Replicas);
    Convergence {
        // `exact` is the whole verdict: any issue at all, including a
        // Rollout-facet one that no named flag covers, means not converged.
        exact: observation.issues.is_empty() && !observation.terminal,
        images: observation.holds(Facet::Image),
        generations: observation.holds(Facet::Generation),
        replicas,
        // Its own facet, not an alias of `replicas`: a workload can be
        // mid-rollout while `unavailableReplicas` is genuinely 0, and the
        // --json contract presents these as independent observations.
        unavailable_zero: observation.holds(Facet::Unavailable),
        hooks_healthy: observation.holds(Facet::Hook),
        // Ruling 13: the #2010 drain gate is a Helm pre-upgrade hook Job that
        // fires during Apply, so Converge is the only phase that can see its
        // verdict; DrainPreflight runs earlier and cannot (issue #2830).
        // `record.drain_completed` is DrainPreflight's own exactly-once flag,
        // not a convergence fact, and is deliberately not consulted.
        queues_drained: observation.holds(Facet::Drain),
        manifest_matches: observation.holds(Facet::Manifest),
    }
}

fn checkpoint_name(release: &str) -> String {
    format!("{release}-upgrade-checkpoint")
}

const UPGRADE_HOLDER_ANNOTATION: &str = "curietech.ai/upgrade-holder";
const UPGRADE_ACTION_ANNOTATION: &str = "curietech.ai/upgrade-action";
const UPGRADE_HOLDER_POINTER: &str = "/metadata/annotations/curietech.ai~1upgrade-holder";
const UPGRADE_ACTION_POINTER: &str = "/metadata/annotations/curietech.ai~1upgrade-action";

struct CheckpointObservation {
    resource_version: String,
    annotations: Option<serde_json::Map<String, serde_json::Value>>,
    data_present: bool,
    record: Option<serde_json::Value>,
}

fn parse_checkpoint_observation(output: &str, operation: &str) -> Result<CheckpointObservation> {
    let object: serde_json::Value = serde_json::from_str(output)
        .with_context(|| format!("{operation} returned malformed ConfigMap JSON"))?;
    let metadata = object
        .get("metadata")
        .and_then(serde_json::Value::as_object)
        .with_context(|| format!("{operation} returned no ConfigMap metadata object"))?;
    let resource_version = metadata
        .get("resourceVersion")
        .and_then(serde_json::Value::as_str)
        .filter(|version| !version.is_empty())
        .with_context(|| format!("{operation} returned no usable resourceVersion"))?
        .to_string();
    let annotations = match metadata.get("annotations") {
        None => None,
        Some(value) => Some(
            value
                .as_object()
                .with_context(|| format!("{operation} returned malformed annotations"))?
                .clone(),
        ),
    };
    let (data_present, record) = match object.get("data") {
        None => (false, None),
        Some(value) => {
            let data = value
                .as_object()
                .with_context(|| format!("{operation} returned malformed ConfigMap data"))?;
            (true, data.get("record").cloned())
        }
    };
    Ok(CheckpointObservation {
        resource_version,
        annotations,
        data_present,
        record,
    })
}

fn checkpoint_is_absent(stderr: &str, name: &str) -> bool {
    super::verbs::failure_reason(stderr)
        == format!("Error from server (NotFound): configmaps \"{name}\" not found")
}

fn namespace_is_absent(stderr: &str, namespace: &str) -> bool {
    let reason = super::verbs::failure_reason(stderr);
    reason.contains("(NotFound)")
        && reason.contains(&format!("namespaces \"{namespace}\" not found"))
}

fn create_lost_race(stderr: &str) -> bool {
    let reason = super::verbs::failure_reason(stderr).to_ascii_lowercase();
    reason.contains("conflict")
        || reason.contains("alreadyexists")
        || reason.contains("already exists")
        || reason.contains("object has been modified")
}

/// Attempts for one checkpoint write, including the first. A transient read
/// consumes one attempt and does not issue another write. Pauses sit between
/// attempts: 2s after the first transient failure, 4s after the second (#5412).
const CHECKPOINT_WRITE_ATTEMPTS: u32 = 3;
const CHECKPOINT_RETRY_PAUSES: [Duration; 2] = [Duration::from_secs(2), Duration::from_secs(4)];

/// Transient apiserver and transport failures from `kubectl` (#5412 decision 1).
/// Only the final diagnosis is classified. `was refused` is kubectl's dial
/// wording for the same connection failure as `connection refused`.
fn checkpoint_stderr_is_transient(stderr: &str) -> bool {
    let reason = super::verbs::failure_reason(stderr);
    let permanent = reason.to_ascii_lowercase();
    if permanent.contains("conflict")
        || permanent.contains("forbidden")
        || permanent.contains("notfound")
        || permanent.contains("not found")
        || permanent.contains("test failed")
        || permanent.contains("test operation")
    {
        return false;
    }
    const PHRASES: &[&str] = &[
        "InternalError",
        "ServiceUnavailable",
        "the server is currently unable to handle the request",
        "etcdserver: request timed out",
        "the server was unable to return a response in the time allotted",
        "connection refused",
        "was refused",
        "i/o timeout",
        "unexpected EOF",
    ];
    PHRASES.iter().any(|phrase| reason.contains(phrase))
}

struct CheckpointFailure {
    reason: String,
    diagnostic: String,
    exhausted_transient: bool,
}

enum CheckpointReread {
    Found(CheckpointObservation),
    Absent,
    Transient(String),
    Fatal(String),
}

enum CheckpointWrite {
    /// kubectl returned the patched object.
    Response(String),
    /// The write's stdout was lost, but a reread shows this run's bytes.
    Adopted(CheckpointObservation),
    Failed(CheckpointFailure),
}

fn checkpoint_write_error(
    prefix: &str,
    suffix: &str,
    failure: &CheckpointFailure,
) -> anyhow::Error {
    let head = if failure.exhausted_transient {
        format!("{prefix} after {CHECKPOINT_WRITE_ATTEMPTS} attempts")
    } else {
        prefix.to_string()
    };
    anyhow::Error::msg(format!(
        "{head}: {}; {}{suffix}",
        failure.reason, failure.diagnostic
    ))
}

fn manifest_images(manifest: &str, default_namespace: &str) -> Result<BTreeMap<String, String>> {
    fn collect_container_images(
        value: &serde_json::Value,
        path: &str,
        images: &mut BTreeMap<String, String>,
    ) {
        match value {
            serde_json::Value::Object(fields) => {
                for (key, value) in fields {
                    if matches!(key.as_str(), "containers" | "initContainers") {
                        for container in value.as_array().into_iter().flatten() {
                            if let (Some(name), Some(image)) =
                                (container["name"].as_str(), container["image"].as_str())
                            {
                                images.insert(format!("{path}/{key}/{name}"), image.to_owned());
                            }
                        }
                    } else {
                        collect_container_images(value, &format!("{path}/{key}"), images);
                    }
                }
            }
            serde_json::Value::Array(items) => {
                for (index, item) in items.iter().enumerate() {
                    collect_container_images(item, &format!("{path}/{index}"), images);
                }
            }
            _ => {}
        }
    }
    let mut images = BTreeMap::new();
    for document in serde_norway::Deserializer::from_str(manifest) {
        let object =
            serde_json::Value::deserialize(document).context("chart manifest is malformed")?;
        if object
            .pointer("/metadata/annotations/helm.sh~1hook")
            .is_some()
        {
            continue;
        }
        let kind = object["kind"].as_str().unwrap_or("");
        let name = object
            .pointer("/metadata/name")
            .and_then(serde_json::Value::as_str)
            .unwrap_or("");
        let namespace = object
            .pointer("/metadata/namespace")
            .and_then(serde_json::Value::as_str)
            .unwrap_or(default_namespace);
        if let Some(spec) = object.get("spec") {
            collect_container_images(
                spec,
                &format!("{kind}/{namespace}/{name}/spec"),
                &mut images,
            );
        }
    }
    if images.is_empty() {
        bail!("cannot verify same-version chart image pins: manifest contains no container images");
    }
    Ok(images)
}

struct RepositoryRunnerBuild {
    binding_index: usize,
    repo_index: usize,
    repo: String,
    registry: String,
    spec: crate::repo_runner::RepoRunnerSpec,
}

struct LiveHost {
    opts: UpgradeOpts,
    current: Option<String>,
    known_good: Option<String>,
    /// A failed apply changed live Deployment images or left them unreadable.
    target_applied: bool,
    record: Option<UpgradeRecord>,
    fail_at: Option<UpgradePhase>,
    interrupt_after: Option<UpgradePhase>,
    secret: Option<String>,
    /// The migrated retained overlay approved before the lifecycle runs
    /// (Ruling 8.8). Apply may replace repository receipt fields only after
    /// admitting the complete candidate again with the target Helm render.
    overlay: Option<String>,
    /// Why the configuration migration refused, if it did (#2299, R7).
    config_refusal: Option<String>,
    /// Why a stock runner layer cannot be rebound without consent to clear it.
    runner_layer_refusal: Option<String>,
    /// Why the chart cannot install `--to`, if it cannot (Ruling 2, R1).
    chart_refusal: Option<String>,
    same_version_chart_refusal: Option<String>,
    target_manifest: Option<String>,
    /// The redacted configuration schema plan lines (#2299, #4322).
    schema_plan: Vec<String>,
    /// Redacted schema compatibility decision (#2588).
    schema_decision: Option<serde_json::Value>,
    /// Why the target schema was refused, if it was.
    schema_refusal: Option<String>,
    /// What the upgrade does to each layered agent (#3218, #4321).
    runner_layers: RunnerLayerPlan,
    runner_layer_pending: Option<String>,
    /// One target reference shared by agent-layer and repository planning.
    /// Repository builds require its literal validated digest.
    target_runner: Option<String>,
    repository_runner_builds: Vec<RepositoryRunnerBuild>,
    repository_runner_plan: Vec<String>,
    repository_runner_refusal: Option<String>,
    /// Target chart defaults read once for the shared runner reference and
    /// the chart's template naming rules under the retained overlay.
    chart_defaults: Option<serde_json::Value>,
    /// The target chart's rendered drain budget, computed with the exact
    /// retained overlay that Apply will hand to Helm.
    helm_timeout_seconds: u64,
    timeout_refusal: Option<String>,
    holder: String,
    checkpoint_resource_version: Option<String>,
    checkpoint_data_present: bool,
    checkpoint_record: Option<serde_json::Value>,
    recovery_plan: Vec<String>,
    /// Whether Apply was already complete or unnecessary before this
    /// invocation ran any phase. Set once in `compute_pre_mutation`; unlike
    /// `apply_is_skipped()`, it does not change when this run completes Apply.
    apply_skipped_at_start: bool,
}

/// Ruling 2: Helm SILENTLY IGNORES `--version` for a local directory or
/// packaged chart file -- it renders the chart on disk and says nothing. A
/// `--version` there would be a pin that does nothing while looking like one,
/// so a local chart is pinned by refusing before mutation when its own
/// metadata is not `--to`, and only a ref Helm must resolve carries the flag.
/// The public command dispatch supplies one mandatory chart selection.
fn chart_ref(opts: &UpgradeOpts) -> &str {
    opts.chart.operand()
}

/// The `helm upgrade` argv, ONE definition shared by the plan line and the
/// mutating call so the printed plan cannot drift from the executed command.
/// A ref Helm resolves IS pinned by `--version`; a local path is pinned by
/// `chart_pin_refusal` before Apply ever runs, so it deliberately carries none.
/// `install` adds `--install` for a release that does not exist yet, and
/// `values` is the retained overlay's `-f` operand: the real tempfile path for
/// Apply, [`RETAINED_VALUES_PLACEHOLDER`] for the plan (#2863).
fn helm_upgrade_argv(
    opts: &UpgradeOpts,
    to: &str,
    install: bool,
    values: Option<&str>,
    timeout_seconds: u64,
) -> Vec<String> {
    let chart = chart_ref(opts);
    let mut argv = vec![
        "helm".to_string(),
        "upgrade".into(),
        opts.common.release.clone(),
        chart.to_string(),
        "-n".into(),
        opts.common.namespace.clone(),
        "--wait".into(),
        "--timeout".into(),
        if timeout_seconds == HELM_TIMEOUT_DEFAULT_SECS {
            "15m".into()
        } else {
            format!("{timeout_seconds}s")
        },
    ];
    if opts.chart.uses_helm_version() {
        argv.push("--version".into());
        argv.push(to.to_string());
    }
    if install {
        argv.push("--install".into());
    }
    if let Some(values) = values {
        argv.push("-f".into());
        argv.push(values.to_string());
    }
    // Stale runner bindings are removed from the retained values document
    // before this argv is built (#3849). A `--set key=null` after `-f` is not
    // a deletion: Helm 3.20 keeps the previous digest, and a nil entry fails
    // the chart digest guard before a revision is created.
    argv
}

/// A disabled drain emits no Job. An emitted drain Job must carry an exact,
/// positive integer budget so the CLI can cover the chart's gate and worker
/// grace without guessing from values that Helm may have overridden.
fn parse_target_helm_timeout(rendered: &str) -> Result<u64> {
    let mut timeout = None;
    for document in serde_norway::Deserializer::from_str(rendered) {
        let value = serde_json::Value::deserialize(document)
            .context("target Helm timeout manifest is malformed")?;
        if value.get("kind").and_then(serde_json::Value::as_str) != Some("Job")
            || value
                .pointer("/metadata/labels/app.kubernetes.io~1component")
                .and_then(serde_json::Value::as_str)
                != Some("upgrade-drain")
        {
            continue;
        }
        if timeout.is_some() {
            bail!("target chart rendered more than one upgrade drain Job");
        }
        let annotations = value
            .pointer("/metadata/annotations")
            .and_then(serde_json::Value::as_object)
            .context("target upgrade drain Job has no annotations")?;
        if annotations
            .get("helm.sh/hook")
            .and_then(serde_json::Value::as_str)
            != Some("pre-upgrade")
        {
            bail!("target upgrade drain Job is not a pre-upgrade hook");
        }
        let raw = annotations
            .get(MINIMUM_HELM_TIMEOUT_ANNOTATION)
            .and_then(serde_json::Value::as_str)
            .context("target upgrade drain Job has no minimum Helm timeout annotation")?;
        let seconds = raw
            .parse::<u64>()
            .ok()
            .filter(|seconds| *seconds > 0)
            .context("target upgrade drain Job has an invalid minimum Helm timeout annotation")?;
        timeout = Some(seconds);
    }
    Ok(timeout
        .unwrap_or(HELM_TIMEOUT_DEFAULT_SECS)
        .max(HELM_TIMEOUT_DEFAULT_SECS))
}

/// Stands in for the retained values tempfile in the printed plan, which never
/// carries the path or the overlay contents.
const RETAINED_VALUES_PLACEHOLDER: &str = "<retained-values>";

fn api_workload_missing(stderr: &str) -> bool {
    let lower = stderr.to_lowercase();
    lower.contains("not found") && (lower.contains("deploy") || lower.contains("pod"))
}

/// Serialize the values document Helm will read.
///
/// #2741: Helm parses a `-f` values file with Go's YAML, which resolves the
/// YAML 1.1 boolean set -- `off`, `on`, `yes`, `no`, `y`, `n` -- from a bare
/// scalar. `serde_norway` emits YAML 1.2, where those words are ordinary
/// strings that need no quoting, so a retained string `"off"` went out as
/// `mode: off` and came back into Helm as the boolean `false`. That silently
/// turned `security.gvisor.mode: "off"` into a gVisor requirement the cluster
/// could not satisfy.
///
/// JSON is the fix rather than a quoting rule, because it removes the
/// disagreement instead of enumerating it: every JSON string is quoted by
/// construction, so no scalar word can be re-resolved, while real booleans,
/// numbers and nulls stay themselves. JSON is also a subset of YAML, and Helm
/// parses `-f` by content, not by file extension, so the document it reads is
/// unchanged in every other respect.
fn helm_values_document(values: &serde_json::Value) -> Result<String> {
    serde_json::to_string_pretty(values).context("could not serialize the migrated overlay")
}

/// The Validate refusal for an overlay whose factory trackers and bindings
/// the API would reject (#4622): a dangling tracker reference or two bindings
/// on one tracker scope. `None` when the overlay passes.
fn factory_refusal(overlay: &str) -> Option<String> {
    let values: serde_json::Value = match serde_json::from_str(overlay) {
        Ok(values) => values,
        Err(error) => return Some(format!("retained values overlay is malformed: {error}")),
    };
    crate::factory_intake::check_factory_document(&values).err()
}

fn merge_forward_only(overlay: Option<&str>) -> Result<String> {
    let mut doc: serde_json::Value = match overlay {
        Some(text) if !text.trim().is_empty() => {
            serde_norway::from_str(text).context("overlay YAML is malformed")?
        }
        _ => serde_json::json!({}),
    };
    if doc.is_null() {
        doc = serde_json::json!({});
    }
    let map = doc.as_object_mut().context("overlay is not a mapping")?;
    let api = map
        .entry("api".to_string())
        .or_insert_with(|| serde_json::json!({}));
    if api.is_null() {
        *api = serde_json::json!({});
    }
    let api_map = api.as_object_mut().context("api is not a mapping")?;
    let migrate = api_map
        .entry("migrate".to_string())
        .or_insert_with(|| serde_json::json!({}));
    if migrate.is_null() {
        *migrate = serde_json::json!({});
    }
    let migrate_map = migrate
        .as_object_mut()
        .context("api.migrate is not a mapping")?;
    migrate_map.insert("forwardOnly".into(), serde_json::Value::Bool(true));
    helm_values_document(&doc)
}

impl LiveHost {
    fn new(opts: UpgradeOpts) -> Result<Self> {
        let fail_at = test_hook_phase(&opts, TEST_FAIL_AT_ENV)?;
        let interrupt_after = test_hook_phase(&opts, TEST_INTERRUPT_AFTER_ENV)?;
        if fail_at.is_some() || interrupt_after.is_some() {
            eprintln!(
                "curie upgrade test hook armed fail_at={fail_at:?} interrupt_after={interrupt_after:?}"
            );
        }
        Ok(Self {
            opts: opts.clone(),
            current: None,
            known_good: None,
            target_applied: false,
            record: None,
            fail_at,
            interrupt_after,
            secret: None,
            overlay: None,
            config_refusal: None,
            runner_layer_refusal: None,
            chart_refusal: None,
            same_version_chart_refusal: None,
            target_manifest: None,
            schema_plan: Vec::new(),
            schema_decision: None,
            schema_refusal: None,
            runner_layers: RunnerLayerPlan::default(),
            runner_layer_pending: None,
            target_runner: None,
            repository_runner_builds: Vec::new(),
            repository_runner_plan: Vec::new(),
            repository_runner_refusal: None,
            chart_defaults: None,
            helm_timeout_seconds: HELM_TIMEOUT_DEFAULT_SECS,
            timeout_refusal: None,
            holder: uuid::Uuid::new_v4().to_string(),
            checkpoint_resource_version: None,
            checkpoint_data_present: false,
            checkpoint_record: None,
            recovery_plan: Vec::new(),
            apply_skipped_at_start: false,
        })
    }

    fn run(&self, cmd: &OpsCommand) -> Result<(bool, String, String)> {
        tokio::task::block_in_place(|| tokio::runtime::Handle::current().block_on(run_capture(cmd)))
    }

    fn chart_ref(&self) -> &str {
        chart_ref(&self.opts)
    }

    fn ownership_action(&self) -> String {
        format!("upgrade to {}", self.opts.to)
    }

    fn checkpoint_get_command(&self) -> OpsCommand {
        OpsCommand::new(
            "kubectl",
            vec![
                plain("get"),
                plain("configmap"),
                plain(checkpoint_name(&self.opts.common.release)),
                plain("-n"),
                plain(&self.opts.common.namespace),
                plain("-o"),
                plain("json"),
            ],
        )
    }

    fn checkpoint_diagnostic(&self) -> String {
        let (ok, out, err) = match self.run(&self.checkpoint_get_command()) {
            Ok(result) => result,
            Err(error) => {
                return format!("current checkpoint could not be read: {error:#}");
            }
        };
        if !ok {
            return format!(
                "current checkpoint could not be read: {}",
                super::verbs::failure_reason(&err)
            );
        }
        let object: serde_json::Value = match serde_json::from_str(&out) {
            Ok(object) => object,
            Err(_) => return "current checkpoint response is malformed".into(),
        };
        let display = |value: Option<&serde_json::Value>| match value {
            Some(serde_json::Value::String(value)) => value.clone(),
            Some(_) => "<malformed>".into(),
            None => "<absent>".into(),
        };
        let version = display(object.pointer("/metadata/resourceVersion"));
        let holder = display(
            object
                .pointer("/metadata/annotations")
                .and_then(|annotations| annotations.get(UPGRADE_HOLDER_ANNOTATION)),
        );
        let action = display(
            object
                .pointer("/metadata/annotations")
                .and_then(|annotations| annotations.get(UPGRADE_ACTION_ANNOTATION)),
        );
        format!("current checkpoint resourceVersion {version}, holder {holder}, action {action}")
    }

    fn validate_owned_observation(
        &self,
        observation: &CheckpointObservation,
        operation: &str,
        expected_record: Option<&str>,
    ) -> Result<()> {
        let annotations = observation
            .annotations
            .as_ref()
            .with_context(|| format!("{operation} returned no ownership annotations"))?;
        let holder = annotations
            .get(UPGRADE_HOLDER_ANNOTATION)
            .and_then(serde_json::Value::as_str)
            .with_context(|| format!("{operation} returned no valid holder annotation"))?;
        if holder != self.holder {
            bail!(
                "{operation} returned holder {holder}, not this invocation holder {}",
                self.holder
            );
        }
        let action = annotations
            .get(UPGRADE_ACTION_ANNOTATION)
            .and_then(serde_json::Value::as_str)
            .with_context(|| format!("{operation} returned no valid action annotation"))?;
        if action != self.ownership_action() {
            bail!("{operation} returned an unexpected ownership action");
        }
        if let Some(expected_record) = expected_record {
            if !observation.data_present {
                bail!("{operation} returned no ConfigMap data after the record write");
            }
            let observed_record = observation
                .record
                .as_ref()
                .and_then(serde_json::Value::as_str)
                .with_context(|| format!("{operation} returned no valid checkpoint record"))?;
            if observed_record != expected_record {
                bail!("{operation} returned a different checkpoint record");
            }
        }
        Ok(())
    }

    fn adopt_checkpoint_observation(&mut self, observation: CheckpointObservation) {
        self.checkpoint_resource_version = Some(observation.resource_version);
        self.checkpoint_data_present = observation.data_present;
        self.checkpoint_record = observation.record;
    }

    fn parse_acquired_record(&self) -> Result<Option<UpgradeRecord>> {
        let Some(value) = &self.checkpoint_record else {
            return Ok(None);
        };
        let record = value
            .as_str()
            .context("upgrade checkpoint record is not a string")?;
        serde_json::from_str(record)
            .context("upgrade checkpoint record is malformed")
            .map(Some)
    }

    fn run_checkpoint_patch(&self, patch: &serde_json::Value) -> Result<(bool, String, String)> {
        let tmp = tempfile::NamedTempFile::new().context("upgrade checkpoint patch tempfile")?;
        std::fs::write(tmp.path(), serde_json::to_vec_pretty(patch)?)?;
        let cmd = OpsCommand::new(
            "kubectl",
            vec![
                plain("patch"),
                plain("configmap"),
                plain(checkpoint_name(&self.opts.common.release)),
                plain("-n"),
                plain(&self.opts.common.namespace),
                plain("--type=json"),
                plain("--patch-file"),
                plain(tmp.path().to_string_lossy().into_owned()),
                plain("-o"),
                plain("json"),
            ],
        );
        self.run(&cmd)
    }

    fn annotation_text<'a>(observation: &'a CheckpointObservation, key: &str) -> Option<&'a str> {
        observation
            .annotations
            .as_ref()
            .and_then(|annotations| annotations.get(key))
            .and_then(serde_json::Value::as_str)
    }

    fn holds_written_ownership(&self, observation: &CheckpointObservation) -> bool {
        let action = self.ownership_action();
        Self::annotation_text(observation, UPGRADE_HOLDER_ANNOTATION) == Some(self.holder.as_str())
            && Self::annotation_text(observation, UPGRADE_ACTION_ANNOTATION)
                == Some(action.as_str())
    }

    /// Holder, action, and record equal the bytes this run just tried to write.
    fn intended_record_landed(&self, observation: &CheckpointObservation, record: &str) -> bool {
        self.holds_written_ownership(observation)
            && Self::annotation_text_record(observation) == Some(record)
    }

    fn annotation_text_record(observation: &CheckpointObservation) -> Option<&str> {
        observation
            .record
            .as_ref()
            .and_then(serde_json::Value::as_str)
    }

    /// An ownership patch or create landed when the holder is ours and the
    /// record still equals the record observed before that write. Create
    /// writes no record, so its expected record stays empty. This host has
    /// not adopted the pre-write record yet (#5412).
    fn ownership_write_landed(
        &self,
        observation: &CheckpointObservation,
        expected_record: &Option<serde_json::Value>,
    ) -> bool {
        self.holds_written_ownership(observation) && &observation.record == expected_record
    }

    fn release_landed(&self, observation: &CheckpointObservation) -> bool {
        let annotations = observation.annotations.as_ref();
        let holder_gone = annotations
            .is_none_or(|annotations| !annotations.contains_key(UPGRADE_HOLDER_ANNOTATION));
        let action_gone = annotations
            .is_none_or(|annotations| !annotations.contains_key(UPGRADE_ACTION_ANNOTATION));
        holder_gone && action_gone && observation.record == self.checkpoint_record
    }

    fn reread_checkpoint(&self) -> CheckpointReread {
        let checkpoint = checkpoint_name(&self.opts.common.release);
        let (ok, out, err) = match self.run(&self.checkpoint_get_command()) {
            Ok(result) => result,
            Err(error) => return CheckpointReread::Fatal(format!("{error:#}")),
        };
        if !ok {
            if checkpoint_is_absent(&err, &checkpoint) {
                return CheckpointReread::Absent;
            }
            if checkpoint_stderr_is_transient(&err) {
                return CheckpointReread::Transient(super::verbs::failure_reason(&err).to_string());
            }
            return CheckpointReread::Fatal(super::verbs::failure_reason(&err).to_string());
        }
        match parse_checkpoint_observation(&out, "upgrade checkpoint reread") {
            Ok(observation) => CheckpointReread::Found(observation),
            Err(error) => CheckpointReread::Fatal(format!("{error:#}")),
        }
    }

    fn checkpoint_failure_from(
        &self,
        reason: &str,
        exhausted_transient: bool,
    ) -> CheckpointFailure {
        CheckpointFailure {
            reason: reason.to_string(),
            diagnostic: self.checkpoint_diagnostic(),
            exhausted_transient,
        }
    }

    /// One JSON patch of the checkpoint. A transient 5xx or transport error is
    /// ambiguous: the `test` ops make a blind retry report a false conflict if
    /// the first write committed. Reread first. Adopt when the holder and
    /// record match what this run wrote. Retry the same patch only after a
    /// read shows the resourceVersion is still the one the patch tested. A
    /// transient read is retried by itself and never authorizes another patch.
    /// Anything else is the existing conflict (#5412).
    fn write_checkpoint_patch(
        &mut self,
        patch: &serde_json::Value,
        tested_resource_version: &str,
        matches: impl Fn(&Self, &CheckpointObservation) -> bool,
    ) -> Result<CheckpointWrite> {
        let mut last_reason = String::new();
        let mut reread_only = false;
        let mut saw_transient = false;
        for attempt in 1..=CHECKPOINT_WRITE_ATTEMPTS {
            if !reread_only {
                let (ok, out, err) = self.run_checkpoint_patch(patch)?;
                if ok {
                    return Ok(CheckpointWrite::Response(out));
                }
                let reason = super::verbs::failure_reason(&err).to_string();
                if !checkpoint_stderr_is_transient(&err) {
                    if saw_transient {
                        match self.reread_checkpoint() {
                            CheckpointReread::Found(observation) if matches(self, &observation) => {
                                return Ok(CheckpointWrite::Adopted(observation));
                            }
                            _ => {}
                        }
                    }
                    return Ok(CheckpointWrite::Failed(
                        self.checkpoint_failure_from(&reason, false),
                    ));
                }
                saw_transient = true;
                last_reason = reason;
            }
            if attempt < CHECKPOINT_WRITE_ATTEMPTS {
                std::thread::sleep(CHECKPOINT_RETRY_PAUSES[(attempt as usize) - 1]);
            }
            match self.reread_checkpoint() {
                CheckpointReread::Found(observation) if matches(self, &observation) => {
                    return Ok(CheckpointWrite::Adopted(observation));
                }
                CheckpointReread::Found(observation)
                    if observation.resource_version == tested_resource_version =>
                {
                    reread_only = false;
                }
                CheckpointReread::Found(_) | CheckpointReread::Absent => {
                    return Ok(CheckpointWrite::Failed(
                        self.checkpoint_failure_from(&last_reason, false),
                    ));
                }
                CheckpointReread::Transient(reason) => {
                    last_reason = reason;
                    reread_only = true;
                }
                CheckpointReread::Fatal(message) => {
                    return Ok(CheckpointWrite::Failed(CheckpointFailure {
                        reason: message,
                        diagnostic: self.checkpoint_diagnostic(),
                        exhausted_transient: false,
                    }));
                }
            }
        }
        Ok(CheckpointWrite::Failed(
            self.checkpoint_failure_from(&last_reason, true),
        ))
    }

    fn redact_failure(&self, failure: CheckpointFailure) -> CheckpointFailure {
        CheckpointFailure {
            reason: self.redact(&failure.reason),
            diagnostic: self.redact(&failure.diagnostic),
            exhausted_transient: failure.exhausted_transient,
        }
    }

    fn finish_checkpoint_write(
        &self,
        outcome: CheckpointWrite,
        parse_as: &str,
        parse_context: Option<&str>,
        failure_prefix: &str,
        failure_suffix: &str,
        redact: bool,
    ) -> Result<CheckpointObservation> {
        match outcome {
            CheckpointWrite::Response(out) => {
                let parsed = parse_checkpoint_observation(&out, parse_as);
                match parse_context {
                    Some(context) => parsed.context(context.to_string()),
                    None => parsed,
                }
            }
            CheckpointWrite::Adopted(observation) => Ok(observation),
            CheckpointWrite::Failed(failure) => {
                let failure = if redact {
                    self.redact_failure(failure)
                } else {
                    failure
                };
                Err(checkpoint_write_error(
                    failure_prefix,
                    failure_suffix,
                    &failure,
                ))
            }
        }
    }

    /// Real and dry runs make the same ownership and takeover checks. This
    /// read never creates or patches the checkpoint.
    fn read_ownership(&self) -> Result<Option<CheckpointObservation>> {
        let checkpoint = checkpoint_name(&self.opts.common.release);
        let (ok, out, err) = self.run(&self.checkpoint_get_command())?;
        if !ok {
            if namespace_is_absent(&err, &self.opts.common.namespace) {
                let reason = super::verbs::failure_reason(&err);
                bail!(
                    "namespace {} does not exist, so upgrade ownership cannot be created: {reason}; establish the install with `curie cluster up` first",
                    self.opts.common.namespace,
                );
            }
            if !checkpoint_is_absent(&err, &checkpoint) {
                bail!(
                    "could not read upgrade ownership: {}",
                    super::verbs::failure_reason(&err)
                );
            }
            if self.opts.take_over.is_some() {
                bail!("nothing to take over; run without --take-over");
            }
            return Ok(None);
        }

        let observed = parse_checkpoint_observation(&out, "upgrade ownership read")?;
        let holder = observed
            .annotations
            .as_ref()
            .and_then(|annotations| annotations.get(UPGRADE_HOLDER_ANNOTATION))
            .map(|value| {
                value
                    .as_str()
                    .context("upgrade holder annotation is malformed")
            })
            .transpose()?;
        let action = observed
            .annotations
            .as_ref()
            .and_then(|annotations| annotations.get(UPGRADE_ACTION_ANNOTATION))
            .map(|value| {
                value
                    .as_str()
                    .context("upgrade action annotation is malformed")
            })
            .transpose()?
            .unwrap_or("<unspecified>");
        match (holder, self.opts.take_over.as_deref()) {
            (None, Some(_)) => bail!("nothing to take over; run without --take-over"),
            (Some(holder), Some(expected)) if holder == expected => {
                self.refuse_running_hook_jobs()?;
            }
            (Some(holder), _) => bail!(
                "upgrade ownership is held by {holder} for action {action}; wait for that upgrade to finish, or verify that holder has stopped and no hook Job is running, then rerun with --take-over {holder}"
            ),
            (None, None) => {}
        }
        Ok(Some(observed))
    }

    fn refuse_running_hook_jobs(&self) -> Result<()> {
        let (ok, out, err) = self.run(&super::up::hook_jobs_cmd(&self.opts.common))?;
        if !ok {
            bail!(
                "could not list release hook Jobs before takeover: {}",
                crate::schema_window::redact_probe_text(super::verbs::failure_reason(&err))
            );
        }
        let document: serde_json::Value =
            serde_json::from_str(&out).context("release hook Job list is malformed")?;
        let jobs = document
            .get("items")
            .and_then(serde_json::Value::as_array)
            .context("release hook Job list has no items list")?;
        for job in jobs {
            let metadata = job
                .get("metadata")
                .and_then(serde_json::Value::as_object)
                .context("release hook Job metadata is malformed")?;
            let hook = match metadata.get("annotations") {
                None => None,
                Some(annotations) => annotations
                    .as_object()
                    .context("release hook Job annotations are malformed")?
                    .get("helm.sh/hook")
                    .map(|value| {
                        value
                            .as_str()
                            .context("release hook Job annotation is malformed")
                    })
                    .transpose()?,
            };
            if hook.is_none_or(|hook| hook.is_empty()) {
                continue;
            }
            let active = match job.get("status") {
                None => 0,
                Some(status) => status
                    .as_object()
                    .context("release hook Job status is malformed")?
                    .get("active")
                    .map(|value| {
                        value
                            .as_u64()
                            .context("release hook Job active count is malformed")
                    })
                    .transpose()?
                    .unwrap_or(0),
            };
            if active > 0 {
                let name = metadata
                    .get("name")
                    .and_then(serde_json::Value::as_str)
                    .context("running release hook Job has no name")?;
                bail!(
                    "cannot take over upgrade ownership while release hook Job {name} is running"
                );
            }
        }
        Ok(())
    }

    fn acquire_ownership(&mut self) -> Result<()> {
        let Some(observed) = self.read_ownership()? else {
            return self.create_ownership();
        };
        if let Some(holder) = self.opts.take_over.clone() {
            let tested = observed.resource_version.clone();
            let patch = serde_json::json!([
                {
                    "op": "test",
                    "path": "/metadata/resourceVersion",
                    "value": tested.clone(),
                },
                {
                    "op": "test",
                    "path": UPGRADE_HOLDER_POINTER,
                    "value": holder.clone(),
                },
                {
                    "op": "replace",
                    "path": UPGRADE_HOLDER_POINTER,
                    "value": self.holder,
                },
                {
                    "op": "add",
                    "path": UPGRADE_ACTION_POINTER,
                    "value": self.ownership_action(),
                },
            ]);
            let expected_record = observed.record.clone();
            let outcome = self.write_checkpoint_patch(&patch, &tested, |host, observation| {
                host.ownership_write_landed(observation, &expected_record)
            })?;
            let observation = self.finish_checkpoint_write(
                outcome,
                "upgrade ownership takeover",
                Some("ownership may remain because the server response cannot be trusted"),
                &format!("could not take over upgrade ownership from {holder}"),
                "; inspect the current holder before retrying",
                false,
            )?;
            self.validate_owned_observation(&observation, "upgrade ownership takeover", None)
                .context("ownership may remain because the server response cannot be trusted")?;
            self.recovery_plan
                .push(format!("take over upgrade ownership from {holder}"));
            self.adopt_checkpoint_observation(observation);
            return Ok(());
        }
        let tested = observed.resource_version.clone();
        let patch = match observed.annotations.as_ref() {
            None => serde_json::json!([
                {
                    "op": "test",
                    "path": "/metadata/resourceVersion",
                    "value": tested.clone(),
                },
                {
                    "op": "add",
                    "path": "/metadata/annotations",
                    "value": {
                        (UPGRADE_HOLDER_ANNOTATION): self.holder,
                        (UPGRADE_ACTION_ANNOTATION): self.ownership_action(),
                    },
                },
            ]),
            Some(annotations) => {
                serde_json::json!([
                    {
                        "op": "test",
                        "path": "/metadata/resourceVersion",
                        "value": tested.clone(),
                    },
                    {
                        "op": "test",
                        "path": "/metadata/annotations",
                        "value": annotations,
                    },
                    {
                        "op": "add",
                        "path": UPGRADE_HOLDER_POINTER,
                        "value": self.holder,
                    },
                    {
                        "op": "add",
                        "path": UPGRADE_ACTION_POINTER,
                        "value": self.ownership_action(),
                    },
                ])
            }
        };
        let expected_record = observed.record.clone();
        let outcome = self.write_checkpoint_patch(&patch, &tested, |host, observation| {
            host.ownership_write_landed(observation, &expected_record)
        })?;
        let observation = self.finish_checkpoint_write(
            outcome,
            "upgrade ownership patch",
            Some("ownership may remain because the server response cannot be trusted"),
            "could not acquire upgrade ownership",
            "; wait for the current upgrade to finish, or verify that its holder has stopped before manual recovery",
            false,
        )?;
        self.validate_owned_observation(&observation, "upgrade ownership patch", None)
            .context("ownership may remain because the server response cannot be trusted")?;
        self.adopt_checkpoint_observation(observation);
        Ok(())
    }

    fn create_ownership(&mut self) -> Result<()> {
        let manifest = serde_json::json!({
            "apiVersion": "v1",
            "kind": "ConfigMap",
            "metadata": {
                "name": checkpoint_name(&self.opts.common.release),
                "namespace": self.opts.common.namespace,
                "labels": {
                    "app.kubernetes.io/managed-by": "curie",
                    "curietech.ai/upgrade": "checkpoint",
                },
                "annotations": {
                    (UPGRADE_HOLDER_ANNOTATION): self.holder,
                    (UPGRADE_ACTION_ANNOTATION): self.ownership_action(),
                },
            },
        });
        let tmp = tempfile::NamedTempFile::new().context("upgrade ownership tempfile")?;
        std::fs::write(tmp.path(), serde_json::to_vec_pretty(&manifest)?)?;
        let cmd = OpsCommand::new(
            "kubectl",
            vec![
                plain("create"),
                plain("-f"),
                plain(tmp.path().to_string_lossy().into_owned()),
                plain("-n"),
                plain(&self.opts.common.namespace),
                plain("-o"),
                plain("json"),
            ],
        );
        let mut last_reason = String::new();
        let mut saw_transient = false;
        let mut reread_only = false;
        let mut lost = false;
        for attempt in 1..=CHECKPOINT_WRITE_ATTEMPTS {
            if !reread_only {
                let (ok, out, err) = self.run(&cmd)?;
                if ok {
                    let observation =
                        parse_checkpoint_observation(&out, "upgrade ownership create").context(
                            "ownership may remain because the server response cannot be trusted",
                        )?;
                    self.validate_owned_observation(&observation, "upgrade ownership create", None)
                        .context(
                            "ownership may remain because the server response cannot be trusted",
                        )?;
                    self.adopt_checkpoint_observation(observation);
                    return Ok(());
                }
                if namespace_is_absent(&err, &self.opts.common.namespace) {
                    let reason = super::verbs::failure_reason(&err);
                    bail!(
                        "namespace {} does not exist, so upgrade ownership cannot be created: {reason}; establish the install with `curie cluster up` first",
                        self.opts.common.namespace,
                    );
                }
                let reason = super::verbs::failure_reason(&err).to_string();
                let transient = checkpoint_stderr_is_transient(&err);
                lost = create_lost_race(&err);
                if lost && !saw_transient {
                    let diagnostic = self.checkpoint_diagnostic();
                    bail!(
                        "could not acquire upgrade ownership: {reason}; {diagnostic}; wait for the current upgrade to finish, or verify that its holder has stopped before manual recovery"
                    );
                }
                if !transient && !lost {
                    bail!("could not create upgrade ownership: {reason}");
                }
                saw_transient |= transient;
                last_reason = reason;
            }
            if attempt < CHECKPOINT_WRITE_ATTEMPTS {
                std::thread::sleep(CHECKPOINT_RETRY_PAUSES[(attempt as usize) - 1]);
            }
            match self.reread_checkpoint() {
                CheckpointReread::Found(observation)
                    if self.ownership_write_landed(&observation, &None) =>
                {
                    self.validate_owned_observation(&observation, "upgrade ownership create", None)
                        .context(
                            "ownership may remain because the server response cannot be trusted",
                        )?;
                    self.adopt_checkpoint_observation(observation);
                    return Ok(());
                }
                CheckpointReread::Found(_) | CheckpointReread::Absent if lost => {
                    let diagnostic = self.checkpoint_diagnostic();
                    bail!(
                        "could not acquire upgrade ownership: {last_reason}; {diagnostic}; wait for the current upgrade to finish, or verify that its holder has stopped before manual recovery"
                    );
                }
                CheckpointReread::Found(_) => {
                    let diagnostic = self.checkpoint_diagnostic();
                    bail!(
                        "could not acquire upgrade ownership: {last_reason}; {diagnostic}; wait for the current upgrade to finish, or verify that its holder has stopped before manual recovery"
                    );
                }
                CheckpointReread::Absent => reread_only = false,
                CheckpointReread::Transient(reason) => {
                    last_reason = reason;
                    reread_only = true;
                }
                CheckpointReread::Fatal(message) => {
                    bail!("could not create upgrade ownership: {message}");
                }
            }
        }
        let failure = self.checkpoint_failure_from(&last_reason, true);
        Err(checkpoint_write_error(
            "could not create upgrade ownership",
            "",
            &failure,
        ))
    }

    fn target_chart_metadata(&self) -> Result<serde_json::Value> {
        let chart = self.chart_ref();
        let mut args = vec![plain("show"), plain("chart"), plain(chart)];
        if self.opts.chart.uses_helm_version() {
            args.push(plain("--version"));
            args.push(plain(&self.opts.to));
        }
        let (ok, out, err) = self.run(&OpsCommand::new("helm", args))?;
        if !ok {
            bail!("could not read chart metadata for {chart}: {}", err.trim());
        }
        serde_norway::from_str(&out).context("chart metadata is malformed")
    }

    /// R1: the pre-mutation half of the target pin, for a local chart only.
    fn chart_pin_refusal(&self) -> Option<String> {
        let chart = self.chart_ref();
        if !self.opts.chart.is_available_local() {
            return None;
        }
        let to = &self.opts.to;
        let version = self
            .target_chart_metadata()
            .map(|doc| match doc.get("version") {
                Some(serde_json::Value::String(version)) => Some(version.clone()),
                Some(serde_json::Value::Number(version)) => Some(version.to_string()),
                _ => None,
            });
        match version {
            Ok(Some(version)) if version == *to => None,
            Ok(Some(version)) => Some(format!(
                "chart {chart} declares version {version}, so it cannot install the requested {to}; \
                 point --chart at a chart whose version is {to}, or upgrade --to {version}"
            )),
            Ok(None) => Some(format!(
                "chart {chart} declares no version, so --to {to} cannot be pinned"
            )),
            Err(error) => Some(format!("{error:#}")),
        }
    }

    /// Available pre-mutation refusals and the migrated overlay are computed
    /// ONCE before any phase runs (Ruling 8.8). Apply admits any rebuilt
    /// repository receipts with a final render before replacing that overlay.
    /// A cold release dry-run keeps only target-dependent checks pending;
    /// retained configuration checks still run.
    fn compute_pre_mutation(&mut self) {
        // Record, current and known_good are loaded by now and no phase has
        // run, so this is the state the invocation started from.
        self.apply_skipped_at_start = self.apply_is_skipped();
        match self.retained_overlay() {
            Ok(Some((overlay, schema_plan))) => {
                self.overlay = Some(overlay);
                self.schema_plan = schema_plan;
            }
            Ok(None) => {}
            Err(error) => self.config_refusal = Some(format!("{error:#}")),
        }
        // #4622, ADR 0197: the retained values merged with every
        // --values-file are the document Apply hands Helm, so its forge
        // references are checked here, before any mutation.
        if self.config_refusal.is_none() {
            self.config_refusal = self.overlay.as_deref().and_then(factory_refusal);
        }
        if self.current.is_some() && self.config_refusal.is_none() {
            let caller_configured = self
                .overlay
                .as_deref()
                .and_then(|overlay| serde_json::from_str::<serde_json::Value>(overlay).ok())
                .is_some_and(|values| {
                    let nonblank = |pointer: &str| {
                        values
                            .pointer(pointer)
                            .and_then(serde_json::Value::as_str)
                            .is_some_and(|value| !value.trim().is_empty())
                    };
                    nonblank("/connectorCaller/existingSecret")
                        || (nonblank("/connectorCaller/signingKey")
                            && nonblank("/connectorCaller/verifyKey"))
                });
            if !caller_configured {
                let mut args = vec![
                    plain("cluster"),
                    plain("up"),
                    plain("--namespace"),
                    plain(&self.opts.common.namespace),
                    plain("--release"),
                    plain(&self.opts.common.release),
                ];
                if let Ok(context) = std::env::var("HELM_KUBECONTEXT") {
                    if !context.trim().is_empty() {
                        args.push(plain("--context"));
                        args.push(plain(context));
                    }
                }
                if self.opts.chart.pending_release().is_none() {
                    args.push(plain("--chart"));
                    args.push(plain(self.chart_ref()));
                }
                let corrective = OpsCommand::new("curie", args).display();
                self.config_refusal = Some(format!(
                    "connector_caller_pair_required: installed release must record a nonblank \
                     connectorCaller.existingSecret or both connectorCaller.signingKey and \
                     connectorCaller.verifyKey; run sealed `{corrective}` without --dev to \
                     generate a missing pair before retrying upgrade. To repair a partial pair, \
                     add `--set connectorCaller.existingSecret=<secret-name>` or supply both \
                     connectorCaller.signingKey and connectorCaller.verifyKey"
                ));
                return;
            }
        }
        self.chart_refusal = self.chart_pin_refusal();
        if self.opts.forward_only {
            match merge_forward_only(self.overlay.as_deref()) {
                Ok(overlay) => self.overlay = Some(overlay),
                Err(error) => {
                    if self.config_refusal.is_none() {
                        self.config_refusal = Some(format!("{error:#}"));
                    }
                }
            }
        }
        // #4321 with @spec CLUSTER-VALUES-FILES c3-c4: runner rebinding is
        // part of the effective overlay used by schema admission. Repository
        // receipt changes receive their own final timeout/template render in Apply.
        self.compute_runner_layers();
        self.compute_repository_runners();
        if self.opts.chart.pending_release().is_none() {
            self.compute_schema_compat();
            if self.chart_refusal.is_none()
                && self.config_refusal.is_none()
                && self.schema_refusal.is_none()
            {
                match self.render_target_helm_timeout(self.overlay.as_deref()) {
                    Ok((seconds, manifest)) => {
                        self.helm_timeout_seconds = seconds;
                        self.target_manifest = Some(manifest);
                    }
                    Err(error) => self.timeout_refusal = Some(format!("{error:#}")),
                }
            }
            if self.current.as_deref() == Some(self.opts.to.as_str())
                && self.known_good.as_deref() == Some(self.opts.to.as_str())
                && self.chart_refusal.is_none()
                && self.config_refusal.is_none()
                && self.schema_refusal.is_none()
                && self.timeout_refusal.is_none()
            {
                self.same_version_chart_refusal = self
                    .check_same_version_images()
                    .err()
                    .map(|error| format!("{error:#}"));
            }
        }
    }

    /// What the upgrade does to each layered agent (#3218, #4321).
    ///
    /// The deploy guard guarantees every bound layer was built on the current
    /// installation's runner, so they all stop matching exactly when the
    /// target runner's digest differs from the current one. A release with no
    /// layered agent costs no extra read. Either observed runner being unknown counts
    /// as a change: keeping an old layer under a new worker is the failure this
    /// exists to prevent, and running the platform runner is always servable.
    /// A stock dark factory binding asks the registry for the layer published
    /// for `--to` and is rebound to it when its base is the target runner.
    /// An unobserved target runner in a cold release defers stock rebinding
    /// until chart download and verification by the live run. Otherwise
    /// Validate refuses unless the operator consents to clearing it.
    fn compute_runner_layers(&mut self) {
        let Some(overlay) = self
            .overlay
            .as_deref()
            .and_then(|o| serde_json::from_str::<serde_json::Value>(o).ok())
        else {
            return;
        };
        let mut bindings = crate::cluster_secrets::layered_bindings(&overlay);
        let has_repository_runners = !repository_runner_entries(&overlay).is_empty();
        if bindings.is_empty() && !has_repository_runners {
            return;
        }
        // Preserve ordinary-layer naming on reruns that have no repository
        // runners. Repository reruns use installed naming values in Canary.
        if !has_repository_runners {
            self.chart_defaults = self.target_chart_values();
        }
        // A same-version known-good rerun skips Apply, so no binding can
        // change: every one is kept and Canary checks the retained ones. A
        // transient runner or registry failure must not plan a clear here.
        // A durable Apply likewise needs no target or registry lookup.
        if self.apply_is_skipped() {
            self.runner_layers = RunnerLayerPlan {
                kept: bindings.into_iter().collect(),
                ..RunnerLayerPlan::default()
            };
            return;
        }
        if has_repository_runners {
            self.chart_defaults = self.target_chart_values();
        }
        let app_version = if self.opts.chart.pending_release().is_none() {
            self.target_chart_metadata().ok().and_then(|metadata| {
                metadata
                    .get("appVersion")
                    .and_then(|v| v.as_str())
                    .map(str::to_owned)
            })
        } else {
            None
        };
        let raw_target = target_runner_ref(
            self.chart_defaults.as_ref(),
            &overlay,
            app_version.as_deref(),
        );
        if self.opts.chart.pending_release().is_some() && raw_target.is_none() {
            let stock_agents: Vec<_> = bindings
                .iter()
                .filter(|(_, binding)| is_stock_layer(binding))
                .map(|(agent, _)| agent.as_str())
                .collect();
            if !stock_agents.is_empty() {
                self.runner_layer_pending = Some(format!(
                    "runner layers conditional rebind: {} to the dark factory runner layer \
                     published for {} if the platform runner changes and the published layer \
                     matches the target runner base; the target runner is unobserved until \
                     release chart download, so runner and published-layer compatibility \
                     checks are pending",
                    stock_agents.join(", "),
                    self.opts.to
                ));
            }
            bindings.retain(|_, binding| !is_stock_layer(binding));
            if bindings.is_empty() {
                return;
            }
        }
        let target = if has_repository_runners && self.opts.chart.pending_release().is_none() {
            let pinned = raw_target
                .as_deref()
                .context("the effective target platform runner image is unknown")
                .and_then(|reference| {
                    crate::repo_runner::bare_digest(reference)?;
                    let syntax =
                        regex::Regex::new(r"^[A-Za-z0-9][A-Za-z0-9._/:-]*@sha256:[0-9a-f]{64}$")
                            .expect("static platform runner reference syntax");
                    if !syntax.is_match(reference) {
                        bail!("the effective target platform runner reference is malformed");
                    }
                    tokio::task::block_in_place(|| {
                        tokio::runtime::Handle::current()
                            .block_on(crate::cluster_secrets::pin_runner_reference(reference))
                    })
                });
            match pinned {
                Ok(reference) => Some(reference),
                Err(error) => {
                    self.repository_runner_refusal = Some(format!(
                        "repository runners require the effective target platform runner to carry \
                         a valid literal sha256 digest: {error:#}; retry with \
                         --values-file <values-file> setting agentSandbox.runner.digest to the \
                         chosen target digest. Removing runner image or digest overrides alone \
                         is not sufficient unless the chart defaults still provide a literal \
                         target digest"
                    ));
                    return;
                }
            }
        } else {
            raw_target.and_then(|reference| {
                tokio::task::block_in_place(|| {
                    tokio::runtime::Handle::current()
                        .block_on(crate::cluster_secrets::pin_runner_reference(&reference))
                })
                .ok()
            })
        };
        self.target_runner = target.clone();
        if bindings.is_empty() {
            return;
        }
        let current = tokio::task::block_in_place(|| {
            tokio::runtime::Handle::current()
                .block_on(crate::cluster_secrets::installed_runner(&self.opts.common))
        })
        .ok()
        .map(|(_, pinned)| pinned);
        let stock = if needs_stock_lookup(&bindings, current.as_deref(), target.as_deref()) {
            let published = tokio::task::block_in_place(|| {
                tokio::runtime::Handle::current()
                    .block_on(crate::examples::published_stock_runner(&self.opts.to))
            });
            match published {
                Ok(Some(published)) => StockRunnerLookup::Published(published),
                Ok(None) => StockRunnerLookup::Unpublished,
                Err(error) => StockRunnerLookup::Unreachable(format!("{error:#}")),
            }
        } else {
            StockRunnerLookup::NotNeeded
        };
        self.runner_layers =
            plan_runner_layers(&bindings, current.as_deref(), target.as_deref(), &stock);
        self.runner_layer_refusal = if self.opts.allow_stock_layer_clear {
            None
        } else {
            stock_runner_layer_refusal(&self.runner_layers, &self.opts.to).map(|refusal| {
                if has_repository_runners {
                    format!(
                        "{refusal} Repository runners also require the effective target platform \
                         runner to carry a literal sha256 digest. Removing image or digest \
                         overrides alone is not sufficient unless the chart defaults provide \
                         that digest; use --values-file <values-file> to set \
                         agentSandbox.runner.digest to the chosen target digest."
                    )
                } else {
                    refusal
                }
            })
        };
        if self.runner_layer_refusal.is_some() {
            return;
        }
        if self.runner_layers.is_empty() {
            return;
        }
        let Some(raw) = self.overlay.as_deref() else {
            self.config_refusal = Some(
                "stale runner image bindings could not be removed because the upgrade has no retained values"
                    .into(),
            );
            return;
        };
        let mut values: serde_json::Value = match serde_json::from_str(raw) {
            Ok(values) => values,
            Err(error) => {
                self.config_refusal = Some(format!(
                    "could not read retained values to remove stale runner image bindings: {error}"
                ));
                return;
            }
        };
        let cleared: Vec<String> = self
            .runner_layers
            .clears
            .iter()
            .map(|(agent, _)| agent.clone())
            .collect();
        crate::cluster_secrets::omit_runner_image_bindings(&mut values, &cleared);
        crate::cluster_secrets::rebind_runner_image_bindings(
            &mut values,
            &self.runner_layers.rebinds,
        );
        match helm_values_document(&values) {
            Ok(next) => self.overlay = Some(next),
            Err(error) => {
                self.config_refusal = Some(format!(
                    "could not remove stale runner image bindings before upgrade: {error:#}"
                ));
            }
        }
    }

    fn apply_is_skipped(&self) -> bool {
        let to = Some(self.opts.to.as_str());
        (self.current.as_deref() == to && self.known_good.as_deref() == to)
            || self.record.as_ref().is_some_and(|record| {
                record.target_version == self.opts.to
                    && record.status == "in_progress"
                    && record.completed.contains(&UpgradePhase::Apply)
            })
    }

    /// Plan from the effective overlay after ordinary layer rebinds/clears.
    /// Build inputs stay in memory until the durable Apply phase begins.
    fn compute_repository_runners(&mut self) {
        if self.apply_is_skipped() || self.repository_runner_refusal.is_some() {
            return;
        }
        if let Err(error) = self.plan_repository_runners() {
            self.repository_runner_refusal = Some(format!("{error:#}"));
        }
    }

    fn plan_repository_runners(&mut self) -> Result<()> {
        let Some(raw) = self.overlay.as_deref() else {
            return Ok(());
        };
        let values: serde_json::Value = serde_json::from_str(raw)?;
        let entries = repository_runner_entries(&values);
        if entries.is_empty() {
            return Ok(());
        }
        let pending = self.opts.chart.pending_release().is_some();
        let target_base = if pending {
            None
        } else {
            Some(crate::repo_runner::bare_digest(
                self.target_runner
                    .as_deref()
                    .context("repository runners have no validated target platform runner")?,
            )?)
        };
        for (binding_index, repo_index, repo) in entries {
            let path = repo
                .get("path")
                .and_then(serde_json::Value::as_str)
                .context("a retained repository runner has no repository path")?;
            let runner = &repo["runner"];
            if target_base.as_deref().is_some_and(|base| {
                runner.get("base").and_then(serde_json::Value::as_str) == Some(base)
            }) {
                continue;
            }
            let image = runner
                .get("image")
                .and_then(serde_json::Value::as_str)
                .with_context(|| format!("repository {path} runner has no image"))?;
            if let Some(dockerfile) = repository_runner_dockerfile(runner) {
                let registry = repository_runner_registry(image)
                    .with_context(|| format!("repository {path} manual rebuild registry"))?;
                let command = self.custom_repository_rebuild_command(path, &registry)?;
                self.repository_runner_plan.push(format!(
                    "custom repository runner preserved: {path} declares Dockerfile {dockerfile}; \
                     after this upgrade, from the directory of a repo-runner.yaml spec containing \
                     its retained tools, probes and Dockerfile declaration, run: {command}"
                ));
                continue;
            }
            let mut spec: crate::repo_runner::RepoRunnerSpec = serde_json::from_value(
                serde_json::json!({
                    "tools": runner.get("tools").context("repository runner has no tools")?,
                    "probes": runner.get("probes").cloned().unwrap_or_else(|| serde_json::json!([])),
                }),
            )
            .with_context(|| format!("repository {path} catalog build inputs"))?;
            crate::repo_runner::validate_spec(&spec)
                .with_context(|| format!("repository {path} catalog build inputs"))?;
            spec.tools = crate::repo_runner::selected_entries(&spec)
                .iter()
                .map(|entry| entry.name.clone())
                .collect();
            let registry = repository_runner_registry(image)
                .with_context(|| format!("repository {path} catalog rebuild registry"))?;
            if pending {
                self.repository_runner_plan.push(format!(
                    "phase validate pending: repository runner {path} catalog rebuild in {registry} \
                     depends on the target chart's effective pinned platform runner"
                ));
                continue;
            }
            if !crate::ops::on_path("docker") {
                bail!(
                    "repository {path} requires a catalog runner rebuild, but Docker is not \
                     installed or not on PATH; install Docker and retry"
                );
            }
            let target = self
                .target_runner
                .as_deref()
                .expect("validated target runner");
            self.repository_runner_plan.push(format!(
                "{REPOSITORY_RUNNER_REBUILD_PREFIX} build catalog repository {path} in {registry} \
                 on {target} during Apply, then apply its receipt in the single Helm upgrade"
            ));
            self.repository_runner_builds.push(RepositoryRunnerBuild {
                binding_index,
                repo_index,
                repo: path.to_string(),
                registry,
                spec,
            });
        }
        Ok(())
    }

    fn custom_repository_rebuild_command(&self, repo: &str, registry: &str) -> Result<String> {
        let mut args = vec![
            plain("cluster"),
            plain("factory"),
            plain("--repo-runner"),
            plain(format!("{repo}=repo-runner.yaml")),
            plain("--registry"),
            plain(registry),
            plain("--namespace"),
            plain(&self.opts.common.namespace),
            plain("--release"),
            plain(&self.opts.common.release),
        ];
        if let Ok(context) = std::env::var("HELM_KUBECONTEXT") {
            if !context.trim().is_empty() {
                args.push(plain("--context"));
                args.push(plain(context));
            }
        }
        if self.opts.chart.pending_release().is_none() {
            let chart = if self.opts.chart.is_available_local() {
                std::path::Path::new(self.chart_ref())
                    .canonicalize()
                    .context("resolve the chart for the post-upgrade repository rebuild")?
                    .to_string_lossy()
                    .into_owned()
            } else {
                self.chart_ref().to_string()
            };
            args.push(plain("--chart"));
            args.push(plain(chart));
        }
        Ok(OpsCommand::new("curie", args).display())
    }

    /// The target chart's own default values document, when the chart is
    /// available to read. A pending release asset is not.
    fn target_chart_values(&self) -> Option<serde_json::Value> {
        if self.opts.chart.pending_release().is_some() {
            return None;
        }
        let mut args = vec![plain("show"), plain("values"), plain(self.chart_ref())];
        if self.opts.chart.uses_helm_version() {
            args.push(plain("--version"));
            args.push(plain(&self.opts.to));
        }
        let (ok, out, _) = self.run(&OpsCommand::new("helm", args)).ok()?;
        if !ok {
            return None;
        }
        serde_norway::from_str(&out).ok()
    }

    fn render_target_helm_timeout(&self, overlay: Option<&str>) -> Result<(u64, String)> {
        let manifest = self.render_target_manifest(overlay)?;
        Ok((parse_target_helm_timeout(&manifest)?, manifest))
    }

    fn check_same_version_images(&self) -> Result<()> {
        let requested = self
            .target_manifest
            .as_deref()
            .context("requested chart was not rendered")?;
        let args = vec![
            plain("get"),
            plain("manifest"),
            plain(&self.opts.common.release),
            plain("-n"),
            plain(&self.opts.common.namespace),
        ];
        let (ok, installed, err) = self.run(&OpsCommand::new("helm", args))?;
        if !ok {
            bail!(
                "cannot verify same-version chart image pins: {}",
                crate::schema_window::redact_probe_text(err.trim())
            );
        }
        let requested = manifest_images(requested, &self.opts.common.namespace)?;
        let installed = manifest_images(&installed, &self.opts.common.namespace)?;
        let keys: std::collections::BTreeSet<_> =
            requested.keys().chain(installed.keys()).collect();
        let differences: Vec<_> = keys
            .into_iter()
            .filter_map(|key| {
                let wanted = requested.get(key);
                let current = installed.get(key);
                (wanted != current).then(|| {
                    format!(
                        "{key}: installed {}, requested {}",
                        current.map(String::as_str).unwrap_or("<absent>"),
                        wanted.map(String::as_str).unwrap_or("<absent>")
                    )
                })
            })
            .collect();
        if !differences.is_empty() {
            let shown = differences.len().min(3);
            let preview = differences[..shown].join("\n");
            let example_version = format!(
                "{}-pins.1",
                self.opts.to.split('+').next().unwrap_or_default()
            );
            let package = OpsCommand::new(
                "helm",
                vec![
                    plain("package"),
                    plain("<chart-directory>"),
                    plain("--version"),
                    plain(&example_version),
                ],
            )
            .display();
            let mut example = self.opts.clone();
            example.to = example_version.clone();
            example.chart = UpgradeChart::AvailableLocal(format!("./curie-{example_version}.tgz"));
            let mut upgrade = fail_forward_for(&example, false, "").command;
            if self.opts.file_values.is_some() {
                upgrade.push_str(" --values-file '<values-file>'");
            }
            bail!(
                "same-version upgrade to {} refused: the requested render (chart plus values) \
                 differs from the installed release; differing containers: {} (showing {shown})\n\
                 {preview}\n\
                 Repackage the chart with a distinct chart version, for example a prerelease: \
                 `{package}` then `{upgrade}` (keep the same --values-file inputs), or, if the \
                 change comes from a values file, drop the image change from --values-file.",
                self.opts.to,
                differences.len()
            );
        }
        Ok(())
    }

    fn render_target_manifest(&self, overlay: Option<&str>) -> Result<String> {
        let mut args = vec![
            plain("template"),
            plain(&self.opts.common.release),
            plain(self.chart_ref()),
            plain("-n"),
            plain(&self.opts.common.namespace),
            plain("--is-upgrade"),
        ];
        if self.opts.chart.uses_helm_version() {
            args.push(plain("--version"));
            args.push(plain(&self.opts.to));
        }
        let tmp = tempfile::NamedTempFile::new().context("upgrade values tempfile")?;
        if let Some(overlay) = overlay {
            std::fs::write(tmp.path(), overlay).context("could not write upgrade values")?;
            args.push(plain("-f"));
            args.push(plain(tmp.path().to_string_lossy().into_owned()));
        }
        let (ok, out, err) = self.run(&OpsCommand::new("helm", args))?;
        if !ok {
            bail!(
                "could not render requested chart and values: {}",
                crate::schema_window::redact_probe_text(err.trim())
            );
        }
        Ok(out)
    }

    fn compute_schema_compat(&mut self) {
        let live = match self.probe_live_revision() {
            Ok(rev) => rev,
            Err(reason) => {
                self.store_schema_decision(crate::schema_compat::refuse_with_reason(
                    None,
                    None,
                    Vec::new(),
                    reason,
                    self.opts.forward_only,
                    None,
                ));
                return;
            }
        };
        let source = self.source_head(live.as_deref());
        let target = match self.render_target_metadata() {
            Ok(target) => target,
            Err(reason) => {
                self.store_schema_decision(crate::schema_compat::refuse_with_reason(
                    live.as_deref(),
                    None,
                    Vec::new(),
                    reason,
                    self.opts.forward_only,
                    source.as_deref(),
                ));
                return;
            }
        };
        let pending = match crate::schema_compat::pending_revisions(live.as_deref(), &target) {
            Ok(pending) => pending,
            Err(reason) => {
                self.store_schema_decision(crate::schema_compat::refuse_with_reason(
                    live.as_deref(),
                    Some(&target),
                    Vec::new(),
                    reason,
                    self.opts.forward_only,
                    source.as_deref(),
                ));
                return;
            }
        };
        let decision = crate::schema_compat::plan_upgrade(
            live.as_deref(),
            &target,
            &pending,
            self.opts.forward_only,
            source.as_deref(),
        );
        self.store_schema_decision(decision);
    }

    fn source_head(&self, live: Option<&str>) -> Option<String> {
        crate::schema_window::window_for(self.current.as_deref().unwrap_or(""))
            .map(|window| window.schema_head)
            .or_else(|| live.map(ToOwned::to_owned))
    }

    fn store_schema_decision(&mut self, decision: crate::schema_compat::CompatDecision) {
        if decision.action == "refuse" {
            self.schema_refusal = Some(decision.reason.clone());
        }
        self.schema_decision = Some(crate::schema_compat::render_decision(&decision));
    }

    fn probe_live_revision(&self) -> Result<Option<String>, String> {
        let cmd = super::verbs::live_schema_revision_cmd(&self.opts.common);
        let (ok, out, err) = match self.run(&cmd) {
            Ok(v) => v,
            Err(error) => {
                return Err(crate::schema_window::redact_probe_text(&format!(
                    "{error:#}"
                )));
            }
        };
        if ok {
            return match crate::schema_window::parse_alembic_current_output(&out) {
                Some(rev) => Ok(Some(rev)),
                None if self.current.is_none() => Ok(None),
                None => Err("the API pod did not report a live database revision".into()),
            };
        }
        let redacted = crate::schema_window::redact_probe_text(err.trim());
        if self.current.is_none() && api_workload_missing(&err) {
            return Ok(None);
        }
        Err(if redacted.is_empty() {
            "could not read the live database revision from the API pod".into()
        } else {
            format!("could not read the live database revision from the API pod: {redacted}")
        })
    }

    fn render_target_metadata(&self) -> Result<crate::schema_compat::TargetMetadata, String> {
        let chart = self.chart_ref();
        let mut args = vec![
            plain("template"),
            plain(&self.opts.common.release),
            plain(chart),
            plain("--show-only"),
            plain("templates/schema-compat.yaml"),
            plain("-n"),
            plain(&self.opts.common.namespace),
        ];
        if self.opts.chart.uses_helm_version() {
            args.push(plain("--version"));
            args.push(plain(&self.opts.to));
        }
        // @spec CLUSTER-VALUES-FILES c3-c4: never admit defaults after losing the overlay.
        let _tmp = if let Some(overlay) = &self.overlay {
            let tmp = tempfile::NamedTempFile::new()
                .map_err(|_| "could not prepare target metadata values".to_string())?;
            std::fs::write(tmp.path(), overlay)
                .map_err(|_| "could not write target metadata values".to_string())?;
            args.push(plain("-f"));
            args.push(plain(tmp.path().to_string_lossy().into_owned()));
            Some(tmp)
        } else {
            None
        };
        let cmd = OpsCommand::new("helm", args);
        let (ok, out, err) = match self.run(&cmd) {
            Ok(v) => v,
            Err(error) => {
                return Err(crate::schema_window::redact_probe_text(&format!(
                    "{error:#}"
                )));
            }
        };
        if !ok {
            let redacted = crate::schema_window::redact_probe_text(err.trim());
            return Err(format!(
                "could not render target schema compatibility metadata: {redacted}"
            ));
        }
        crate::schema_compat::parse_target_metadata(&out)
    }

    fn failed_schema_output(&self) -> ClusterUpgradeOutput {
        ClusterUpgradeOutput::Completed {
            status: "failed".into(),
            phase: UpgradePhase::Validate.as_str().into(),
            target_version: self.opts.to.clone(),
            from_version: self.current.clone(),
            known_good_version: self.known_good.clone(),
            resumed: self.record.as_ref().map(|r| r.resumed).unwrap_or(false),
            previous_serving: self.serving_previous(),
            unchanged: false,
            plan: self
                .record
                .as_ref()
                .map(|r| r.plan.clone())
                .unwrap_or_default(),
            convergence: None,
            canary: None,
            fail_forward: None,
            compatibility: self.schema_decision.clone(),
        }
    }

    /// R7: read the serving revision's retained overlay, migrate it (#2299)
    /// and keep the result. A pending newer revision's values are not the
    /// values the real run retains after recovery (#4334).
    /// `Ok(None)` means no values were returned; the installed version still
    /// distinguishes an empty release from a first install.
    fn retained_overlay(&self) -> Result<Option<(String, Vec<String>)>> {
        let Some(history) = self.release_history()? else {
            return Ok(None);
        };
        let revision =
            crate::cluster_secrets::serving_revision(&history, &self.opts.common.release)
                .map_err(anyhow::Error::msg)?;
        let chart = history
            .as_array()
            .and_then(|rows| {
                rows.iter().find(|row| {
                    row["revision"]
                        .as_u64()
                        .or_else(|| row["revision"].as_str()?.parse().ok())
                        == Some(u64::from(revision))
                })
            })
            .and_then(|row| row["chart"].as_str())
            .unwrap_or_default()
            .to_string();
        let values_cmd =
            crate::cluster_secrets::helm_get_json(&self.opts.common, "values", false, revision);
        let (ok, out, err) = self.run(&values_cmd)?;
        if !ok {
            // Fail closed exactly like `cluster up` (`up.rs`
            // `helm_release_is_absent`): only Helm positively reporting that the
            // release does not exist means "nothing retained". Any other stderr
            // that merely mentions "not found" leaves the release state unknown,
            // and treating it as absent would run `helm upgrade` with no `-f`,
            // silently dropping every retained operator value.
            if super::verbs::failure_reason(&err) != "Error: release: not found" {
                bail!("could not read retained helm values: {}", err.trim());
            }
            return if self.opts.file_values.is_some() {
                self.migrate_effective_overlay(serde_json::json!({}), None)
            } else {
                Ok(None)
            };
        }
        if out.trim().is_empty() {
            return if self.opts.file_values.is_some() {
                self.migrate_effective_overlay(serde_json::json!({}), Some((revision, chart)))
            } else {
                Ok(None)
            };
        }
        let values: serde_json::Value = serde_norway::from_str(&out)
            .map_err(|_| anyhow::anyhow!("retained helm values are malformed"))?;
        self.migrate_effective_overlay(values, Some((revision, chart)))
    }

    /// @spec CLUSTER-VALUES-FILES c3: admit the final merged input once.
    fn migrate_effective_overlay(
        &self,
        mut values: serde_json::Value,
        installed: Option<(u32, String)>,
    ) -> Result<Option<(String, Vec<String>)>> {
        let user_values = values.clone();
        if let Some(files) = &self.opts.file_values {
            crate::config_migrate::clear_replaced_secret_refs(&mut values, &files.0);
            super::lint_values::merge_values(&mut values, files.0.clone());
        }
        // Unlike `up.rs`, the installed chart version is known here, so
        // `infer_schema_version` is not guessing when the overlay predates
        // `config.schemaVersion`.
        let factory = if crate::config_migrate::has_legacy_factory_input(&values) {
            let source = if let Some((revision, installed_chart)) = installed {
                let command = crate::cluster_secrets::helm_get_json(
                    &self.opts.common,
                    "values",
                    true,
                    revision,
                );
                let (ok, out, _) = self.run(&command).map_err(|_| {
                    anyhow::anyhow!("installed factory computed values could not be read")
                })?;
                if !ok {
                    bail!("installed factory computed values could not be read");
                }
                let computed_values = serde_json::from_str(&out).map_err(|_| {
                    anyhow::anyhow!("installed factory computed values are malformed")
                })?;
                Some(crate::factory_config_migrate::InstalledFactorySource {
                    revision,
                    installed_chart,
                    user_values,
                    computed_values,
                })
            } else {
                None
            };
            tokio::task::block_in_place(|| {
                tokio::runtime::Handle::current().block_on(
                    crate::factory_config_migrate::resolve_factory_migration_context(
                        &self.opts.common,
                        source.as_ref(),
                        &values,
                    ),
                )
            })?
        } else {
            crate::config_migrate::FactoryMigrationContext::NotRequired
        };
        let outcome = crate::config_migrate::migrate_installed_config(
            values,
            self.current.as_deref(),
            &factory,
        )?;
        // Every line, not just the schema line: the change lines carry names
        // only, and redaction is `redacted_upgrade_plan`'s contract (#4322).
        let schema_plan = crate::config_migrate::redacted_upgrade_plan(&outcome);
        Ok(Some((helm_values_document(&outcome.values)?, schema_plan)))
    }

    /// The chart version of the revision Helm still marks deployed.
    /// A failed upgrade often leaves the previous revision deployed (#3421).
    fn observe_deployed_version(&mut self) {
        self.set_current(self.inspect_version());
    }

    fn release_history(&self) -> Result<Option<serde_json::Value>> {
        let (ok, out, err) = self.run(&super::verbs::helm_history_cmd(&self.opts.common))?;
        if !ok {
            if super::verbs::failure_reason(&err) == "Error: release: not found" {
                return Ok(None);
            }
            bail!(
                "could not read release history: {}",
                crate::schema_window::redact_probe_text(super::verbs::failure_reason(&err))
            );
        }
        serde_json::from_str(&out)
            .context("release history is malformed")
            .map(Some)
    }

    fn version_at_revision(&self, revision: u32) -> Option<String> {
        let cmd =
            crate::cluster_secrets::helm_get_json(&self.opts.common, "metadata", false, revision);
        let (ok, out, _) = self.run(&cmd).ok()?;
        if !ok {
            return None;
        }
        let metadata: serde_json::Value = serde_json::from_str(&out).ok()?;
        metadata
            .get("version")
            .and_then(serde_json::Value::as_str)
            .filter(|version| !version.is_empty())
            .map(ToOwned::to_owned)
    }

    /// The serving revision's chart version. `scripts/check-version-consistency.sh`
    /// is required on every PR and release and asserts Chart.yaml `version` ==
    /// `appVersion` == the CLI version, so this one field is the whole answer
    /// and no appVersion branch is needed (driver Ruling 1). Helm status exposes
    /// a numeric release revision, while Helm metadata exposes the chart version.
    fn inspect_version(&self) -> Option<String> {
        let history = self.release_history().ok()??;
        let revision =
            crate::cluster_secrets::serving_revision(&history, &self.opts.common.release).ok()?;
        self.version_at_revision(revision)
    }

    /// Pending recovery runs after ownership and before retained snapshots or
    /// lifecycle writes. Dry runs perform the same reads and refusals, then
    /// retain the rollback command in their plan without executing it.
    fn recover_pending_revision(&mut self) -> Result<()> {
        let Some(history) = self.release_history()? else {
            return Ok(());
        };
        let rows = history
            .as_array()
            .context("release history did not return a list")?;
        let mut newest = None;
        for row in rows {
            let revision = row
                .get("revision")
                .and_then(serde_json::Value::as_u64)
                .and_then(|revision| u32::try_from(revision).ok())
                .filter(|revision| *revision > 0)
                .context("release history has an invalid revision")?;
            let status = row
                .get("status")
                .and_then(serde_json::Value::as_str)
                .context("release history has an invalid status")?;
            let description = row
                .get("description")
                .and_then(serde_json::Value::as_str)
                .unwrap_or_default();
            if newest.is_none_or(|(previous, _, _)| revision > previous) {
                newest = Some((revision, status, description));
            }
        }
        let Some((revision, status, description)) =
            newest.filter(|(_, status, _)| status.starts_with("pending-"))
        else {
            return Ok(());
        };
        let serving = crate::cluster_secrets::serving_revision(&history, &self.opts.common.release)
            .map_err(anyhow::Error::msg)?;
        let version = self
            .version_at_revision(serving)
            .context("could not read the serving revision's version before pending recovery")?;
        let mut rollback = super::verbs::helm_rollback_cmd(&self.opts.common, serving);
        rollback
            .args
            .extend([plain("--wait"), plain("--timeout"), plain("15m")]);
        let interrupted = (status == "pending-rollback")
            .then(|| super::verbs::interrupted_rollback_target(description))
            .flatten()
            .map(|target| {
                format!(
                    "it is an interrupted rollback to revision {target}; run curie cluster rollback --yes to finish it, or "
                )
            });
        if interrupted.is_some() || self.opts.take_over.is_none() || status != "pending-upgrade" {
            bail!(
                "release {} newest revision {revision} is {status}; serving revision {serving} is version {version}; {}run `{}`, then rerun cluster upgrade",
                self.opts.common.release,
                interrupted.unwrap_or_default(),
                rollback.display()
            );
        }
        self.recovery_plan.push(rollback.display());
        if !self.opts.common.dry_run {
            let (ok, _, err) = self.run(&rollback)?;
            if !ok {
                let reason = crate::schema_window::redact_probe_text(err.trim());
                bail!("pending upgrade rollback failed: {reason}");
            }
        }
        Ok(())
    }

    fn persist_record(&mut self, record: &UpgradeRecord) -> Result<()> {
        let json = serde_json::to_string(record)?;
        if let Some(secret) = &self.secret {
            if json.contains(secret) {
                bail!("refusing to persist an unredacted credential in the upgrade checkpoint");
            }
        }
        let resource_version = self
            .checkpoint_resource_version
            .clone()
            .context("upgrade checkpoint ownership has no trusted resourceVersion")?;
        let record_operation = if self.checkpoint_data_present {
            serde_json::json!({
                "op": "add",
                "path": "/data/record",
                "value": json.clone(),
            })
        } else {
            serde_json::json!({
                "op": "add",
                "path": "/data",
                "value": {"record": json.clone()},
            })
        };
        let patch = serde_json::json!([
            {
                "op": "test",
                "path": "/metadata/resourceVersion",
                "value": resource_version.clone(),
            },
            {
                "op": "test",
                "path": UPGRADE_HOLDER_POINTER,
                "value": self.holder,
            },
            record_operation,
        ]);
        let outcome =
            self.write_checkpoint_patch(&patch, &resource_version, |host, observation| {
                host.intended_record_landed(observation, &json)
            })?;
        let observation = self.finish_checkpoint_write(
            outcome,
            "upgrade checkpoint persistence",
            None,
            "could not persist the upgrade checkpoint",
            "",
            true,
        )?;
        self.validate_owned_observation(
            &observation,
            "upgrade checkpoint persistence",
            Some(&json),
        )?;
        self.adopt_checkpoint_observation(observation);
        Ok(())
    }

    fn release_ownership(&mut self) -> Result<()> {
        let resource_version = self
            .checkpoint_resource_version
            .clone()
            .context("upgrade ownership has no trusted resourceVersion for release")?;
        let patch = serde_json::json!([
            {
                "op": "test",
                "path": "/metadata/resourceVersion",
                "value": resource_version.clone(),
            },
            {
                "op": "test",
                "path": UPGRADE_HOLDER_POINTER,
                "value": self.holder,
            },
            {
                "op": "remove",
                "path": UPGRADE_ACTION_POINTER,
            },
            {
                "op": "remove",
                "path": UPGRADE_HOLDER_POINTER,
            },
        ]);
        let outcome =
            self.write_checkpoint_patch(&patch, &resource_version, |host, observation| {
                host.release_landed(observation)
            })?;
        let observation = match outcome {
            CheckpointWrite::Response(out) => {
                match parse_checkpoint_observation(&out, "upgrade ownership release") {
                    Ok(observation) => observation,
                    Err(error) => {
                        let diagnostic = self.redact(&self.checkpoint_diagnostic());
                        bail!(
                            "could not confirm upgrade ownership release from the server response: {error:#}; {diagnostic}"
                        );
                    }
                }
            }
            CheckpointWrite::Adopted(observation) => observation,
            CheckpointWrite::Failed(failure) => {
                let failure = self.redact_failure(failure);
                return Err(checkpoint_write_error(
                    "could not release upgrade ownership",
                    "",
                    &failure,
                ));
            }
        };
        if let Some(annotations) = observation.annotations.as_ref() {
            if annotations.contains_key(UPGRADE_HOLDER_ANNOTATION)
                || annotations.contains_key(UPGRADE_ACTION_ANNOTATION)
            {
                let diagnostic = self.redact(&self.checkpoint_diagnostic());
                bail!(
                    "could not confirm upgrade ownership release because the server response still contains ownership annotations; {diagnostic}"
                );
            }
        }
        self.adopt_checkpoint_observation(observation);
        self.checkpoint_resource_version = None;
        Ok(())
    }

    fn deployment_images(&self, name: &str) -> Result<BTreeMap<String, String>> {
        let cmd = OpsCommand::new(
            "kubectl",
            vec![
                plain("get"),
                plain("deployment"),
                plain(name),
                plain("-n"),
                plain(&self.opts.common.namespace),
                plain("-o"),
                plain("json"),
            ],
        );
        let (ok, out, err) = self.run(&cmd)?;
        if !ok {
            bail!("could not read Deployment {name}: {}", err.trim());
        }
        let deployment: serde_json::Value =
            serde_json::from_str(&out).context("Deployment image snapshot is malformed")?;
        let pod_spec = deployment
            .pointer("/spec/template/spec")
            .context("Deployment image snapshot has no pod spec")?;
        let mut images = BTreeMap::new();
        for field in ["containers", "initContainers"] {
            let containers = match pod_spec.get(field) {
                Some(value) => value
                    .as_array()
                    .context("Deployment image snapshot has a malformed container list")?,
                None if field == "initContainers" => continue,
                None => bail!("Deployment image snapshot has no containers"),
            };
            if field == "containers" && containers.is_empty() {
                bail!("Deployment image snapshot has no containers");
            }
            for container in containers {
                let name = container
                    .get("name")
                    .and_then(serde_json::Value::as_str)
                    .filter(|name| !name.is_empty())
                    .context("Deployment image snapshot has an unnamed container")?;
                let image = container
                    .get("image")
                    .and_then(serde_json::Value::as_str)
                    .filter(|image| !image.is_empty())
                    .context("Deployment image snapshot has a container without an image")?;
                images.insert(format!("{field}/{name}"), image.to_owned());
            }
        }
        Ok(images)
    }

    fn helm_upgrade(&self, to: &str) -> Result<()> {
        let tmp = tempfile::NamedTempFile::new().context("upgrade values tempfile")?;
        let values = match &self.overlay {
            Some(overlay) => {
                std::fs::write(tmp.path(), overlay)?;
                Some(tmp.path().to_string_lossy().into_owned())
            }
            None => None,
        };
        let args: Vec<_> = helm_upgrade_argv(
            &self.opts,
            to,
            self.current.is_none(),
            values.as_deref(),
            self.helm_timeout_seconds,
        )
        .into_iter()
        .skip(1)
        .map(plain)
        .collect();
        let cmd = OpsCommand::new("helm", args);
        let (ok, _, err) = self.run(&cmd)?;
        if !ok {
            bail!("helm upgrade to {to} failed: {}", err.trim());
        }
        Ok(())
    }

    /// Every build and registry readback finishes before any receipt changes
    /// the retained document. The complete candidate must then pass the same
    /// target Helm render whose bytes and timeout Apply uses.
    fn rebuild_repository_runners(&mut self) -> Result<()> {
        if self.repository_runner_builds.is_empty() {
            return Ok(());
        }
        let base = self
            .target_runner
            .as_deref()
            .context("repository runner rebuilds have no validated target platform runner")?;
        let mut receipts: Vec<(&RepositoryRunnerBuild, crate::repo_runner::RunnerRecord)> =
            Vec::new();
        for request in &self.repository_runner_builds {
            let receipt = if let Some((_, receipt)) = receipts
                .iter()
                .find(|(built, _)| built.registry == request.registry && built.spec == request.spec)
            {
                receipt.clone()
            } else {
                tokio::task::block_in_place(|| {
                    tokio::runtime::Handle::current().block_on(
                        crate::commands::build_catalog_repo_runner(
                            &request.spec,
                            &request.registry,
                            base,
                        ),
                    )
                })
                .with_context(|| format!("rebuild repository runner for {}", request.repo))?
                .runner
            };
            receipts.push((request, receipt));
        }
        let mut candidate: serde_json::Value = serde_json::from_str(
            self.overlay
                .as_deref()
                .context("repository runner rebuilds have no retained values document")?,
        )?;
        for (request, receipt) in receipts {
            let pointer = format!(
                "/factory/bindings/{}/repos/{}/runner",
                request.binding_index, request.repo_index
            );
            let runner = candidate
                .pointer_mut(&pointer)
                .and_then(serde_json::Value::as_object_mut)
                .with_context(|| format!("repository {} lost its retained runner", request.repo))?;
            let digest = crate::repo_runner::bare_digest(&receipt.image)?;
            runner.insert(
                "image".into(),
                serde_json::Value::String(format!(
                    "{}/{}@{digest}",
                    request.registry,
                    crate::repo_runner::IMAGE_NAME
                )),
            );
            runner.insert("base".into(), serde_json::Value::String(receipt.base));
            runner.insert(
                "platformDigests".into(),
                serde_json::to_value(receipt.platform_digests)?,
            );
        }
        let candidate = helm_values_document(&candidate)?;
        let (timeout, manifest) = self.render_target_helm_timeout(Some(&candidate))?;
        self.overlay = Some(candidate);
        self.helm_timeout_seconds = timeout;
        self.target_manifest = Some(manifest);
        Ok(())
    }

    /// Upgrade convergence uses the requested chart under the effective overlay.
    /// Helm history still supplies revision identity and hook outcomes.
    fn live_convergence(&self) -> Result<ConvergenceVerdict> {
        let requested = self
            .target_manifest
            .as_deref()
            .context("requested chart was not rendered")?;
        let observation = tokio::task::block_in_place(|| {
            tokio::runtime::Handle::current().block_on(super::convergence::wait_for_observation(
                &self.opts.common,
                Some(requested),
            ))
        });
        Ok(ConvergenceVerdict {
            convergence: convergence_from(&observation),
            issues: observation.issues.clone(),
        })
    }

    fn live_canary(&self, expected: &[(String, ExpectedRunner)]) -> Result<CanaryVerdict> {
        // R4: re-read here. Apply already set `current` from its own
        // post-condition read, so comparing against `current` would be a
        // self-comparison, and the release can move between the two phases.
        // Convergence is not re-observed: the Converge phase has already
        // failed the run unless it was exact.
        let version_ok = self.inspect_version().as_deref() == Some(self.opts.to.as_str());
        let mut overlay = self
            .overlay
            .as_deref()
            .and_then(|raw| serde_json::from_str::<serde_json::Value>(raw).ok())
            .unwrap_or(serde_json::Value::Null);
        // When Apply ran in this invocation, the overlay is the admitted
        // candidate Helm applied. When it was already skipped at the start
        // of this invocation (a resume after a durable Apply, or a
        // known-good rerun; judged before any phase so completing Apply
        // here does not flip it), the overlay merges the
        // operator's values file over the installed values, so a file still
        // carrying an old receipt would replace the one Helm serves. Check
        // the receipts Helm applied instead, and fail closed if unreadable.
        // The rule does not depend on the overlay: a values file that dropped
        // every runner still leaves the served release carrying catalog
        // templates, so the served document is always the naming and receipt
        // source here.
        if self.apply_skipped_at_start {
            match self.served_user_values() {
                Ok(served) => overlay = served,
                Err(error) => {
                    return Ok(CanaryVerdict {
                        canary: Canary { passed: false },
                        issues: vec![format!(
                            "could not read the serving release's applied repository \
                             receipts: {error:#}"
                        )],
                    });
                }
            }
        }
        let repository_runners = repository_runner_entries(&overlay);
        let has_catalog_runners = repository_runners
            .iter()
            .any(|(_, _, repo)| repository_runner_dockerfile(&repo["runner"]).is_none());
        let needs_installed_names = !repository_runners.is_empty() && self.chart_defaults.is_none();
        let mut issues = if expected.is_empty() && !has_catalog_runners {
            Vec::new()
        } else {
            // #4321 and ADR 0216: agent layers and catalog repository
            // templates must carry their exact planned or retained receipts.
            // An unreadable list fails closed, including after resumed Apply.
            match self.read_sandbox_templates() {
                Ok(observed) => {
                    if has_catalog_runners || needs_installed_names {
                        match self.repository_template_canary_issues(&overlay, &observed) {
                            Ok((fullname, repository_issues)) => {
                                let mut issues =
                                    template_canary_issues(&fullname, expected, &observed);
                                issues.extend(repository_issues);
                                issues
                            }
                            Err(error) => vec![format!(
                                "could not confirm repository SandboxTemplates: {error:#}"
                            )],
                        }
                    } else {
                        template_canary_issues(&self.release_fullname(), expected, &observed)
                    }
                }
                Err(error) => vec![format!(
                    "could not read the release's SandboxTemplates to confirm the planned runner \
                     layers and repository receipts: {error:#}"
                )],
            }
        };
        if let Err(error) = tokio::task::block_in_place(|| {
            tokio::runtime::Handle::current()
                .block_on(super::runner_templates::verify(&self.opts.common))
        }) {
            issues.push(format!(
                "could not confirm platform agent SandboxTemplates: {error:#}; \
                 repair them with `curie cluster up --namespace {} --release {}`, then rerun the upgrade",
                self.opts.common.namespace, self.opts.common.release
            ));
        }
        Ok(CanaryVerdict {
            canary: Canary {
                passed: version_ok && issues.is_empty(),
            },
            issues,
        })
    }

    /// The serving revision's user-supplied values (`helm get values`, not
    /// `--all`): exactly the document Helm applied, without chart defaults.
    fn served_user_values(&self) -> Result<serde_json::Value> {
        let history = self
            .release_history()?
            .context("the release has no serving revision")?;
        let revision =
            crate::cluster_secrets::serving_revision(&history, &self.opts.common.release)
                .map_err(anyhow::Error::msg)?;
        let cmd =
            crate::cluster_secrets::helm_get_json(&self.opts.common, "values", false, revision);
        let (ok, out, err) = self.run(&cmd)?;
        if !ok {
            bail!(
                "could not read installed values: {}",
                crate::schema_window::redact_probe_text(err.trim())
            );
        }
        if out.trim().is_empty() {
            return Ok(serde_json::Value::Null);
        }
        serde_norway::from_str::<serde_json::Value>(&out).context("installed values are malformed")
    }

    /// The release's `curie.fullname` under the retained overlay Apply hands
    /// Helm (#4321). No overlay, or one that does not parse, renders with the
    /// chart defaults, as Helm would.
    fn release_fullname(&self) -> String {
        let overlay = self
            .overlay
            .as_deref()
            .and_then(|raw| serde_norway::from_str::<serde_json::Value>(raw).ok())
            .unwrap_or(serde_json::Value::Null);
        let values = effective_name_values(self.chart_defaults.as_ref(), &overlay);
        release_fullname_from_values(&self.opts.common.release, &values)
    }

    fn repository_template_canary_issues(
        &self,
        overlay: &serde_json::Value,
        observed: &ObservedTemplates,
    ) -> Result<(String, Vec<String>)> {
        // A completed Apply or known-good rerun must not resolve a target
        // chart or runner. Installed computed values supply only the chart's
        // naming defaults; receipts come from `overlay`, which is the applied
        // candidate or, when Apply was skipped, the serving user values.
        let defaults = match &self.chart_defaults {
            Some(defaults) => defaults.clone(),
            None => {
                let history = self
                    .release_history()?
                    .context("the serving release has no template naming values")?;
                let revision =
                    crate::cluster_secrets::serving_revision(&history, &self.opts.common.release)
                        .map_err(anyhow::Error::msg)?;
                let cmd = crate::cluster_secrets::helm_get_json(
                    &self.opts.common,
                    "values",
                    true,
                    revision,
                );
                let (ok, out, err) = self.run(&cmd)?;
                if !ok {
                    bail!(
                        "could not read installed template naming values: {}",
                        crate::schema_window::redact_probe_text(err.trim())
                    );
                }
                serde_norway::from_str::<serde_json::Value>(&out)
                    .context("installed template naming values are malformed")?
            }
        };
        let names = effective_name_values(Some(&defaults), overlay);
        let fullname = release_fullname_from_values(&self.opts.common.release, &names);
        let catalog_runners: Vec<_> = repository_runner_entries(overlay)
            .into_iter()
            .filter(|(_, _, repo)| repository_runner_dockerfile(&repo["runner"]).is_none())
            .collect();
        if catalog_runners.is_empty() {
            return Ok((fullname, Vec::new()));
        }
        let mut egress = defaults
            .pointer("/factory/sandboxEgress")
            .and_then(serde_json::Value::as_object)
            .cloned()
            .unwrap_or_default();
        if let Some(declared) = overlay.pointer("/factory/sandboxEgress") {
            if declared.is_null() {
                egress.clear();
            } else if let Some(fields) = declared.as_object() {
                for (agent, enabled) in fields {
                    if enabled.is_null() {
                        egress.remove(agent);
                    } else {
                        egress.insert(agent.clone(), enabled.clone());
                    }
                }
            }
        }
        let agents: Vec<_> = egress
            .iter()
            .filter(|(_, enabled)| enabled.as_bool() == Some(true))
            .map(|(agent, _)| agent)
            .collect();
        if agents.len() != 1 {
            bail!("repository templates require exactly one true factory.sandboxEgress agent");
        }
        let mut issues = Vec::new();
        for (_, _, repo) in catalog_runners {
            let runner = &repo["runner"];
            let path = repo
                .get("path")
                .and_then(serde_json::Value::as_str)
                .context("catalog repository template has no repository path")?;
            let image = runner
                .get("image")
                .and_then(serde_json::Value::as_str)
                .with_context(|| format!("repository {path} runner has no image"))?;
            let digest = crate::repo_runner::bare_digest(image)?;
            let prefix = &digest["sha256:".len()..][..12];
            let name = format!("{fullname}-agent-{}-img-{prefix}-runner", agents[0]);
            match observed.items.iter().find(|(found, _)| found == &name) {
                None => issues.push(format!(
                    "repository {path}: SandboxTemplate {name} is missing, but its retained \
                     runner receipt requires {image}"
                )),
                Some((_, rendered)) if rendered.as_deref() != Some(image) => {
                    issues.push(format!(
                        "repository {path}: SandboxTemplate {name} renders {}, but its retained \
                         runner receipt requires {image}",
                        rendered.as_deref().unwrap_or("no runner image")
                    ));
                }
                _ => {}
            }
        }
        Ok((fullname, issues))
    }

    /// The release's SandboxTemplates for retirement and the canary (#4321, #4332).
    fn read_sandbox_templates(&self) -> Result<ObservedTemplates> {
        let cmd = OpsCommand::new(
            "kubectl",
            vec![
                plain("-n"),
                plain(&self.opts.common.namespace),
                plain("get"),
                plain(crate::connectors::SANDBOX_TEMPLATE_KIND),
                plain("-l"),
                plain(format!(
                    "app.kubernetes.io/instance={}",
                    self.opts.common.release
                )),
                plain("-o"),
                plain("json"),
            ],
        );
        let (ok, out, err) = self.run(&cmd)?;
        if !ok {
            bail!("`{}` failed: {}", cmd.display(), err.trim());
        }
        parse_sandbox_templates(&out)
    }

    /// Read this agent's claims and the namespace's pods after Apply, so
    /// claims already admitted on the target runner survive retirement
    /// (#4332). Claims are selected by the agent label. Pods are read with no
    /// selector and matched to claims by name only, because pods rendered
    /// from the platform template carry no `curietech.ai/agent` label.
    fn read_runner_layer_retire_claim_names(
        &self,
        agent: &str,
        target_image: &str,
    ) -> Result<Vec<String>> {
        let read = |kind: &str, selector: Option<String>| -> Result<String> {
            let mut args = vec![
                plain("-n"),
                plain(&self.opts.common.namespace),
                plain("get"),
                plain(kind),
            ];
            if let Some(selector) = selector {
                args.push(plain("-l"));
                args.push(plain(selector));
            }
            args.push(plain("-o"));
            args.push(plain("json"));
            let cmd = OpsCommand::new("kubectl", args);
            let (ok, out, err) = self.run(&cmd)?;
            if !ok {
                bail!("`{}` failed: {}", cmd.display(), err.trim());
            }
            Ok(out)
        };
        let claims = read(
            "sandboxclaim",
            Some(format!(
                "{}={agent}",
                crate::docker::CONNECTOR_AGENT_LABEL_KEY
            )),
        )?;
        let pods = read("pods", None)?;
        runner_layer_retire_claim_names(&claims, &pods, target_image)
    }

    /// The DrainPreflight worker-reachability check. The real #2010 drain
    /// gate is the chart's pre-upgrade Job, which fires during Apply and is
    /// observed afterward at Converge (issue #2830) -- this method cannot see
    /// it and does not claim to. It only probes the worker Deployment:
    /// success or a NotFound skip proceeds; any other failure stays pending
    /// until the phase budget expires. Replica counts are not parsed, because
    /// the worker stays scheduled during this preflight.
    fn live_drain_preflight(&self) -> Result<bool> {
        tokio::task::block_in_place(|| {
            let budget = std::env::var(DRAIN_TIMEOUT_ENV)
                .ok()
                .and_then(|value| value.parse::<u64>().ok())
                .unwrap_or(DRAIN_TIMEOUT_DEFAULT_SECS);
            let deadline = Instant::now() + Duration::from_secs(budget);
            let mut probed = false;
            loop {
                let remaining = deadline.saturating_duration_since(Instant::now());
                if probed && remaining.is_zero() {
                    return Ok(false);
                }
                let mut args = vec![
                    plain("get"),
                    plain("deploy"),
                    plain(format!("{}-worker", self.opts.common.release)),
                    plain("-n"),
                    plain(&self.opts.common.namespace),
                ];
                if !remaining.is_zero() {
                    args.push(plain(format!(
                        "--request-timeout={}s",
                        remaining.as_secs().max(1)
                    )));
                }
                let cmd = OpsCommand::new("kubectl", args);
                let (ok, _, err) = self.run(&cmd)?;
                probed = true;
                if let Some(reachable) = drain_preflight_observation(ok, &err) {
                    return Ok(reachable);
                }
                let remaining = deadline.saturating_duration_since(Instant::now());
                if remaining.is_zero() {
                    return Ok(false);
                }
                std::thread::sleep(DRAIN_POLL_INTERVAL.min(remaining));
            }
        })
    }
}

/// Map one worker-reachability probe onto proceed / pending. This is the
/// DrainPreflight decision, not an observation of the real drain gate
/// (issue #2830).
///
/// `Some(true)` is a successful get or a NotFound skip (empty cluster).
/// `None` is still pending, so the caller retries until the phase budget
/// expires. Probe failure is not a terminal `Some(false)`; budget expiry is.
fn drain_preflight_observation(ok: bool, stderr: &str) -> Option<bool> {
    if ok || api_workload_missing(stderr) {
        Some(true)
    } else {
        None
    }
}

impl UpgradeDriver for LiveHost {
    fn current(&self) -> Option<String> {
        self.current.clone()
    }
    fn set_current(&mut self, version: Option<String>) {
        self.current = version;
    }
    fn known_good(&self) -> Option<String> {
        self.known_good.clone()
    }
    fn set_known_good(&mut self, version: Option<String>) {
        self.known_good = version;
    }
    fn load_record(&self) -> Option<UpgradeRecord> {
        self.record.clone()
    }
    fn store_record(&mut self, record: UpgradeRecord) -> Result<()> {
        self.persist_record(&record)?;
        self.record = Some(record);
        Ok(())
    }
    fn schema_plan(&self) -> Vec<String> {
        self.schema_plan.clone()
    }
    fn recovery_plan(&self) -> Vec<String> {
        self.recovery_plan.clone()
    }
    fn retained_values(&self) -> bool {
        self.overlay.is_some()
    }
    fn runner_layer_plan(&self) -> RunnerLayerPlan {
        self.runner_layers.clone()
    }
    fn repository_runner_plan_lines(&self) -> Vec<String> {
        self.repository_runner_plan.clone()
    }

    fn runner_layer_pending(&self) -> Option<String> {
        self.runner_layer_pending.clone()
    }

    fn helm_timeout_seconds(&self) -> u64 {
        self.helm_timeout_seconds
    }
    fn validate_refusal(&self) -> Option<String> {
        self.chart_refusal
            .clone()
            .or_else(|| self.config_refusal.clone())
            .or_else(|| self.same_version_chart_refusal.clone())
            .or_else(|| self.runner_layer_refusal.clone())
            .or_else(|| self.repository_runner_refusal.clone())
            .or_else(|| self.timeout_refusal.clone())
            .or_else(|| self.schema_refusal.clone())
    }
    fn refuse_config(&self) -> bool {
        self.config_refusal.is_some()
    }
    fn refuse_schema(&self) -> bool {
        self.schema_refusal.is_some()
    }
    fn compatibility_decision(&self) -> Option<serde_json::Value> {
        self.schema_decision.clone()
    }
    fn observed_version(&self) -> Option<String> {
        self.inspect_version()
    }
    fn drain_preflight_once(&mut self) -> Result<bool> {
        self.live_drain_preflight()
    }
    fn prepare_apply(&mut self) -> Result<()> {
        self.rebuild_repository_runners()
    }
    fn prepare_runner_templates(&mut self) -> Result<()> {
        tokio::task::block_in_place(|| {
            tokio::runtime::Handle::current()
                .block_on(super::runner_templates::prepare(&self.opts.common))
        })
    }
    fn reconcile_runner_templates(&mut self) -> Result<()> {
        tokio::task::block_in_place(|| {
            tokio::runtime::Handle::current()
                .block_on(super::runner_templates::reconcile(&self.opts.common))
        })
    }
    fn apply_target(&mut self, to: &str) -> Result<()> {
        let fullname = self.release_fullname();
        let deployments =
            ["api", "worker", "ui"].map(|component| format!("{fullname}-{component}"));
        let before = deployments
            .each_ref()
            .map(|name| self.deployment_images(name).ok());
        if let Err(error) = self.helm_upgrade(to) {
            // Read every workload before comparing: Helm can leave mixed images
            // while its history still marks the previous revision deployed.
            let after = deployments
                .each_ref()
                .map(|name| self.deployment_images(name).ok());
            self.target_applied = before
                .iter()
                .zip(&after)
                .any(|(before, after)| after.is_none() || before != after);
            // Helm can fail after it has already moved the deployed revision.
            // Re-read that revision so previous_serving is not the pre-apply cache.
            self.observe_deployed_version();
            if self.target_applied {
                let detail = error.to_string();
                let first_line = detail.lines().next().unwrap_or_default();
                bail!("target manifests are applied; upgrade failed after apply: {first_line}");
            }
            return Err(error);
        }
        // R2: what the release reports, not what was requested, is what was
        // installed. Helm can exit 0 on a revision that never moved.
        let observed = self.inspect_version();
        match observed.as_deref() {
            Some(version) if version == to => {
                self.set_current(observed);
                Ok(())
            }
            Some(version) => bail!(
                "helm upgrade to {to} reported success, but the release still reports {version}"
            ),
            None => {
                bail!("helm upgrade to {to} reported success, but the release reports no version")
            }
        }
    }
    fn retire_runner_layer_claims(&mut self) -> Result<()> {
        let agents = self.runner_layers.retired_agents();
        if agents.is_empty() {
            return Ok(());
        }
        let templates = self.read_sandbox_templates().ok();
        let fullname = self.release_fullname();
        let platform_name = format!("{fullname}-runner");
        for agent in agents {
            let agent_name = format!("{fullname}-agent-{agent}-runner");
            let target_image = templates.as_ref().and_then(|templates| {
                templates
                    .items
                    .iter()
                    .find(|(name, _)| *name == agent_name)
                    .or_else(|| {
                        templates
                            .items
                            .iter()
                            .find(|(name, _)| *name == platform_name)
                    })
                    .and_then(|(_, image)| image.as_deref())
                    .filter(|image| !image.is_empty())
            });
            let names = target_image.and_then(|image| {
                self.read_runner_layer_retire_claim_names(&agent, image)
                    .ok()
            });
            let cmd = match names {
                Some(names) if names.is_empty() => continue,
                Some(names) => {
                    let mut args = vec![
                        plain("-n"),
                        plain(&self.opts.common.namespace),
                        plain("delete"),
                        plain("sandboxclaim"),
                    ];
                    args.extend(names.iter().map(plain));
                    args.extend([plain("--wait=true"), plain("--ignore-not-found=true")]);
                    OpsCommand::new("kubectl", args)
                }
                // Apply already changed the release. An unreadable template,
                // claim or pod list must retain today's retirement guarantee.
                None => crate::cluster_secrets::retire_claims_command(
                    &self.opts.common.namespace,
                    &agent,
                ),
            };
            let (ok, _, err) = self.run(&cmd)?;
            if !ok {
                bail!(
                    "helm upgrade changed the runner layer, but retiring its sandboxes failed \
                     ({}): {}; run `{}` so live threads leave the old layer",
                    cmd.display(),
                    err.trim(),
                    cmd.display()
                );
            }
        }
        Ok(())
    }
    fn observe_convergence(&self) -> Result<ConvergenceVerdict> {
        self.live_convergence()
    }
    fn run_canary(&self, expected: &[(String, ExpectedRunner)]) -> Result<CanaryVerdict> {
        self.live_canary(expected)
    }
    fn serving_previous(&self) -> bool {
        if self.target_applied {
            return false;
        }
        match (&self.current, &self.known_good) {
            (Some(cur), Some(kg)) => cur == kg,
            (None, _) => true,
            _ => true,
        }
    }
    fn fail_at(&self) -> Option<UpgradePhase> {
        self.fail_at
    }
    fn interrupt_after(&self) -> Option<UpgradePhase> {
        self.interrupt_after
    }
}

/// Live `curie cluster upgrade` entry point.
pub async fn upgrade(opts: UpgradeOpts) -> Result<ClusterUpgradeOutput> {
    if !opts.common.dry_run && opts.chart.pending_release().is_some() {
        bail!("a pending release chart is only valid for a dry run; download the chart before starting a real upgrade");
    }
    if opts.common.dry_run {
        require_on_path("helm")?;
        require_on_path("kubectl")?;
        let mut live = LiveHost::new(opts.clone())?;
        live.read_ownership()?;
        if let Some(holder) = &opts.take_over {
            live.recovery_plan
                .push(format!("take over upgrade ownership from {holder}"));
        }
        live.recover_pending_revision()?;
        live.current = live.inspect_version();
        live.known_good = live.current.clone();
        // Retained configuration is available without the target chart, so a
        // dry run always computes it. Chart metadata and schema compatibility
        // run when the selected local chart or Helm reference is available;
        // a cold release asset records those checks as pending instead (#2301).
        live.compute_pre_mutation();
        // A refusing dry run already failed with its plan as the report.
        return run_lifecycle_inner(opts, &mut live).await;
    }

    require_on_path("helm")?;
    require_on_path("kubectl")?;

    if !opts.yes
        && !super::verbs::confirm(&format!(
            "This upgrades release '{}' in namespace '{}' to {}. Continue? [y/N] ",
            opts.common.release, opts.common.namespace, opts.to
        ))?
    {
        bail!("upgrade aborted");
    }

    let mut live = LiveHost::new(opts.clone())?;
    live.acquire_ownership()?;
    let setup = live
        .recover_pending_revision()
        .and_then(|()| live.parse_acquired_record());
    let result = match setup {
        Ok(record) => {
            live.record = record;
            live.current = live.inspect_version();
            live.known_good = live
                .record
                .as_ref()
                .and_then(|record| record.known_good_version.clone())
                .or_else(|| live.current.clone());
            live.compute_pre_mutation();
            for notice in runner_layer_warnings(&live.runner_layers, &opts) {
                crate::ui::ui().warn(&notice);
            }
            run_lifecycle_inner(opts, &mut live).await
        }
        Err(error) => Err(error),
    };
    let result = wrap_schema_refusal(&live, result);
    // Every failed phase exits nonzero. The checkpoint is already the
    // terminal failed record, and ownership is released first (#3849).
    refuse_failed_upgrade(finish_owned_upgrade(&mut live, result))
}

fn refuse_failed_upgrade(result: Result<ClusterUpgradeOutput>) -> Result<ClusterUpgradeOutput> {
    match result {
        Ok(output) => match &output {
            ClusterUpgradeOutput::Completed {
                status,
                phase,
                fail_forward,
                ..
            } if status == "failed" => {
                let reason = fail_forward
                    .as_ref()
                    .map(|item| item.reason.clone())
                    .unwrap_or_else(|| format!("upgrade failed during {phase}"));
                Err(crate::ui::ui().failed_report(&output, anyhow::anyhow!(reason)))
            }
            _ => Ok(output),
        },
        Err(error) => Err(error),
    }
}

fn wrap_schema_refusal(
    live: &LiveHost,
    result: Result<ClusterUpgradeOutput>,
) -> Result<ClusterUpgradeOutput> {
    match result {
        Ok(out) => Ok(out),
        Err(err) if live.schema_refusal.is_some() => {
            Err(crate::ui::ui().failed_report(&live.failed_schema_output(), err))
        }
        Err(err) => Err(err),
    }
}

fn finish_owned_upgrade(
    live: &mut LiveHost,
    result: Result<ClusterUpgradeOutput>,
) -> Result<ClusterUpgradeOutput> {
    let release = live.release_ownership();
    match (result, release) {
        (Ok(output), Ok(())) => Ok(output),
        (Ok(mut output), Err(error)) => {
            let failed = matches!(
                &output,
                ClusterUpgradeOutput::Completed { status, .. } if status == "failed"
            );
            if failed {
                if let ClusterUpgradeOutput::Completed {
                    fail_forward: Some(fail_forward),
                    ..
                } = &mut output
                {
                    fail_forward.reason = format!("{}; {error:#}", fail_forward.reason);
                }
                Err(crate::ui::ui().failed_report(&output, error))
            } else {
                Err(error)
            }
        }
        (Err(error), Ok(())) => Err(error),
        (Err(error), Err(release_error)) => {
            let (message, remedy) = crate::exit::present_error(&error);
            Err(crate::exit::operator_context(
                error,
                format!("{message}; additionally, {release_error:#}"),
                remedy,
            ))
        }
    }
}

/// Load the upgrade status view for `cluster status`.
pub async fn load_upgrade_status(
    namespace: &str,
    release: &str,
    fallback_known_good: Option<String>,
) -> UpgradeStatusView {
    let cmd = OpsCommand::new(
        "kubectl",
        vec![
            plain("get"),
            plain("configmap"),
            plain(checkpoint_name(release)),
            plain("-n"),
            plain(namespace),
            plain("-o"),
            plain("jsonpath={.data.record}"),
        ],
    );
    let (ok, out, _) = match run_capture(&cmd).await {
        Ok(v) => v,
        Err(_) => return UpgradeStatusView::idle(fallback_known_good),
    };
    if !ok || out.trim().is_empty() {
        return UpgradeStatusView::idle(fallback_known_good);
    }
    match serde_json::from_str::<UpgradeRecord>(&out) {
        Ok(record) => status_from_record(Some(&record), fallback_known_good),
        Err(_) => UpgradeStatusView::idle(fallback_known_good),
    }
}

#[cfg(test)]
mod hook_tests {
    use super::*;

    fn opts(namespace: &str, release: &str) -> UpgradeOpts {
        UpgradeOpts {
            file_values: None,
            common: CommonOpts {
                namespace: namespace.into(),
                release: release.into(),
                dry_run: false,
            },
            to: "0.9.0".into(),
            chart: UpgradeChart::AvailableLocal("charts/curie".into()),
            yes: true,
            forward_only: false,
            allow_stock_layer_clear: false,
            take_over: None,
        }
    }

    struct EnvGuard {
        key: &'static str,
    }

    impl Drop for EnvGuard {
        fn drop(&mut self) {
            std::env::remove_var(self.key);
        }
    }

    fn set_env(key: &'static str, value: &str) -> EnvGuard {
        std::env::set_var(key, value);
        EnvGuard { key }
    }

    #[tokio::test]
    async fn unset_or_empty_hook_is_none() {
        let _lock = crate::PROCESS_ENV_LOCK.lock().await;
        std::env::remove_var(TEST_FAIL_AT_ENV);
        let owned = opts("acme-2590", "t2590");
        assert!(test_hook_phase(&owned, TEST_FAIL_AT_ENV)
            .expect("unset hook")
            .is_none());
        let _guard = set_env(TEST_FAIL_AT_ENV, "  ");
        assert!(test_hook_phase(&owned, TEST_FAIL_AT_ENV)
            .expect("empty hook")
            .is_none());
    }

    #[tokio::test]
    async fn soak_namespace_refuses_fail_at() {
        let _lock = crate::PROCESS_ENV_LOCK.lock().await;
        let _guard = set_env(TEST_FAIL_AT_ENV, "apply");
        let err = test_hook_phase(&opts("curie", "t2590"), TEST_FAIL_AT_ENV)
            .expect_err("soak namespace must refuse FAIL_AT");
        let shown = format!("{err:#}");
        assert!(
            shown.contains("soak") && shown.contains(TEST_FAIL_AT_ENV),
            "{shown}"
        );
    }

    #[tokio::test]
    async fn soak_release_refuses_interrupt_after() {
        let _lock = crate::PROCESS_ENV_LOCK.lock().await;
        let _guard = set_env(TEST_INTERRUPT_AFTER_ENV, "checkpoint");
        let err = test_hook_phase(&opts("acme-2590", "curie"), TEST_INTERRUPT_AFTER_ENV)
            .expect_err("soak release must refuse INTERRUPT_AFTER");
        let shown = format!("{err:#}");
        assert!(
            shown.contains("soak") && shown.contains(TEST_INTERRUPT_AFTER_ENV),
            "{shown}"
        );
    }

    #[tokio::test]
    async fn default_namespace_is_soak() {
        let _lock = crate::PROCESS_ENV_LOCK.lock().await;
        let _guard = set_env(TEST_FAIL_AT_ENV, "apply");
        test_hook_phase(&opts("default", "t2590"), TEST_FAIL_AT_ENV)
            .expect_err("namespace default is soak");
    }

    #[tokio::test]
    async fn owned_install_parses_fail_at_apply() {
        let _lock = crate::PROCESS_ENV_LOCK.lock().await;
        let _guard = set_env(TEST_FAIL_AT_ENV, "apply");
        let phase = test_hook_phase(&opts("acme-2590", "t2590"), TEST_FAIL_AT_ENV)
            .expect("owned FAIL_AT")
            .expect("apply");
        assert_eq!(phase, UpgradePhase::Apply);
    }

    #[tokio::test]
    async fn unknown_phase_is_refused() {
        let _lock = crate::PROCESS_ENV_LOCK.lock().await;
        let _guard = set_env(TEST_FAIL_AT_ENV, "not-a-phase");
        let err = test_hook_phase(&opts("acme-2590", "t2590"), TEST_FAIL_AT_ENV)
            .expect_err("unknown phase");
        assert!(format!("{err:#}").contains("unknown upgrade test phase"));
    }
}

#[cfg(test)]
mod drain_preflight_naming_tests {
    use super::*;

    /// Issue #2830: `live_drain_observation`'s old name and the phase's old
    /// `"drain"` label both claimed this check observed a drain it never
    /// watched. Going forward the phase must report its honest name.
    #[test]
    fn drain_preflight_serializes_under_its_honest_name() {
        assert_eq!(UpgradePhase::DrainPreflight.as_str(), "drain_preflight");
        let json = serde_json::to_string(&UpgradePhase::DrainPreflight).expect("serialize");
        assert_eq!(json, "\"drain_preflight\"");
    }

    /// A checkpoint a pre-#2830 binary persisted mid-upgrade carries the old
    /// `"drain"` phase name in its `completed` list. A binary carrying the
    /// rename must still resume it rather than fail to parse the checkpoint.
    #[test]
    fn upgrade_record_deserializes_legacy_drain_phase_name() {
        let legacy = serde_json::json!({
            "target_version": "0.9.0",
            "from_version": "0.8.6",
            "known_good_version": "0.8.6",
            "completed": ["plan", "validate", "drain"],
            "status": "in_progress",
            "plan": [],
            "drain_completed": true,
            "convergence": null,
            "canary": null,
            "fail_forward": null,
            "resumed": false,
        });
        let record: UpgradeRecord =
            serde_json::from_value(legacy).expect("legacy checkpoint must still deserialize");
        assert_eq!(
            record.completed,
            vec![
                UpgradePhase::Plan,
                UpgradePhase::Validate,
                UpgradePhase::DrainPreflight,
            ]
        );
    }

    /// The pure decision `live_drain_preflight` delegates to: a probe failure
    /// stays pending (retried) rather than being treated as "not drained",
    /// since this check never observed drain state to begin with.
    #[test]
    fn drain_preflight_observation_treats_probe_failure_as_pending() {
        assert_eq!(drain_preflight_observation(true, ""), Some(true));
        assert_eq!(
            drain_preflight_observation(
                false,
                "Error from server (NotFound): deployments.apps \"curie-worker\" not found"
            ),
            Some(true),
            "an absent worker Deployment is an empty-cluster skip"
        );
        assert_eq!(
            drain_preflight_observation(false, "connection refused"),
            None,
            "an unreadable API is still pending, not a terminal failure"
        );
    }
}

#[cfg(test)]
mod runner_layer_guard_tests {
    use super::*;
    use std::collections::BTreeMap;

    fn runner_values(fields: serde_json::Value) -> serde_json::Value {
        serde_json::json!({"agentSandbox": {"runner": fields}})
    }

    #[test]
    fn target_runner_ref_layers_overlay_over_chart_default() {
        let chart_default = runner_values(serde_json::json!({
            "image": "ghcr.io/curie-eng/curie-runner",
            "tag": "0.9.0",
        }));
        // The overlay only sets a digest; the image field must still come
        // from the chart default underneath it.
        let overlay = runner_values(serde_json::json!({"digest": "sha256:aaaa"}));
        let reference = target_runner_ref(Some(&chart_default), &overlay, Some("0.9.0"))
            .expect("image known from chart default");
        assert_eq!(reference, "ghcr.io/curie-eng/curie-runner@sha256:aaaa");
    }

    #[test]
    fn target_runner_ref_overlay_null_removes_chart_default_field() {
        let chart_default = runner_values(serde_json::json!({
            "image": "ghcr.io/curie-eng/curie-runner",
            "tag": "0.9.0",
            "digest": "sha256:aaaa",
        }));
        // An explicit null in the overlay clears the chart default's digest,
        // so the tag takes over.
        let overlay = runner_values(serde_json::json!({"digest": null}));
        let reference = target_runner_ref(Some(&chart_default), &overlay, Some("0.9.9"))
            .expect("tag known from chart default");
        assert_eq!(reference, "ghcr.io/curie-eng/curie-runner:0.9.0");
    }

    #[test]
    fn target_runner_ref_empty_tag_uses_chart_app_version() {
        let overlay = runner_values(serde_json::json!({
            "image": "ghcr.io/curie-eng/curie-runner",
            "tag": "",
        }));
        let reference = target_runner_ref(None, &overlay, Some("0.9.5"))
            .expect("chart appVersion backs an empty tag");
        assert_eq!(reference, "ghcr.io/curie-eng/curie-runner:0.9.5");
    }

    #[test]
    fn target_runner_ref_digest_wins_over_tag() {
        let overlay = runner_values(serde_json::json!({
            "image": "ghcr.io/curie-eng/curie-runner",
            "tag": "0.9.0",
            "digest": "sha256:bbbb",
        }));
        let reference = target_runner_ref(None, &overlay, Some("0.9.0")).expect("digest known");
        assert_eq!(reference, "ghcr.io/curie-eng/curie-runner@sha256:bbbb");
    }

    #[test]
    fn target_runner_ref_none_when_no_image_known() {
        let overlay = serde_json::json!({});
        assert_eq!(target_runner_ref(None, &overlay, Some("0.9.0")), None);
    }

    const STOCK_OLD: &str = "ghcr.io/curie-eng/curie-dark-factory-runner@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    const STOCK_NEW: &str = "ghcr.io/curie-eng/curie-dark-factory-runner@sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
    const RUNNER_OLD: &str = "ghcr.io/curie-eng/curie-runner@sha256:1111111111111111111111111111111111111111111111111111111111111111";
    const RUNNER_NEW: &str = "ghcr.io/curie-eng/curie-runner@sha256:2222222222222222222222222222222222222222222222222222222222222222";
    const RUNNER_OTHER: &str = "ghcr.io/curie-eng/curie-runner@sha256:3333333333333333333333333333333333333333333333333333333333333333";
    const OWNER_LAYER: &str = "ghcr.io/acme/acme-bot-runner@sha256:cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc";

    fn retirement_claim(name: &str, sandbox: Option<&str>) -> serde_json::Value {
        // The vendored CRD prints .status.sandbox.name as the claim's sandbox
        // (charts/curie/crds/crd-sandboxclaims.yaml); the worker reads it as
        // the bound pod's name (apps/worker/src/curie_worker/sandbox/k8s.py).
        let mut claim = serde_json::json!({"metadata": {"name": name}});
        if let Some(sandbox) = sandbox {
            claim["status"] = serde_json::json!({"sandbox": {"name": sandbox}});
        }
        claim
    }

    /// A pod with no `curietech.ai/agent` label, as every platform-template
    /// pod is (charts/curie/templates/agent-sandbox.yaml renders that label
    /// only for per-agent templates), so selection must match by name.
    fn retirement_pod(name: &str, containers: &[(&str, &str)]) -> serde_json::Value {
        // Kubernetes PodSpec exposes spec.containers[*].name and image:
        // https://kubernetes.io/docs/reference/kubernetes-api/workload-resources/pod-v1/#PodSpec
        let containers: Vec<serde_json::Value> = containers
            .iter()
            .map(|(name, image)| serde_json::json!({"name": name, "image": image}))
            .collect();
        serde_json::json!({"metadata": {"name": name}, "spec": {"containers": containers}})
    }

    fn retirement_names(
        claims: Vec<serde_json::Value>,
        pods: Vec<serde_json::Value>,
        target: &str,
    ) -> Vec<String> {
        let claims = serde_json::json!({"apiVersion": "v1", "kind": "List", "items": claims});
        let pods = serde_json::json!({"apiVersion": "v1", "kind": "List", "items": pods});
        runner_layer_retire_claim_names(&claims.to_string(), &pods.to_string(), target)
            .expect("claim and pod lists parse")
    }

    /// A namespace-wide pod list: the claims' pods plus unrelated pods on the
    /// old image. One unrelated pod carries the agent label and another shares
    /// the target claim's own name; neither is any claim's sandbox.
    fn namespace_pods(
        old: &str,
        old_image: &str,
        target: &str,
        target_image: &str,
    ) -> Vec<serde_json::Value> {
        let mut labelled = retirement_pod("unrelated-labelled-sandbox", &[("runner", old_image)]);
        labelled["metadata"]["labels"] = serde_json::json!({"curietech.ai/agent": "acme"});
        vec![
            retirement_pod(old, &[("runner", old_image)]),
            retirement_pod(target, &[("sidecar", old_image), ("runner", target_image)]),
            retirement_pod("unrelated-sandbox", &[("runner", old_image)]),
            retirement_pod("acme-target-claim", &[("runner", old_image)]),
            labelled,
        ]
    }

    #[test]
    fn runner_layer_retire_selects_only_claims_on_the_old_layer() {
        let pods = namespace_pods("old-sandbox", STOCK_OLD, "target-sandbox", STOCK_NEW);
        assert!(
            pods[1]["metadata"].get("labels").is_none(),
            "the target-layer pod carries no agent label"
        );
        let names = retirement_names(
            vec![
                retirement_claim("acme-old-claim", Some("old-sandbox")),
                retirement_claim("acme-target-claim", Some("target-sandbox")),
                retirement_claim("acme-unbound-claim", None),
                retirement_claim("acme-missing-pod-claim", Some("missing-sandbox")),
            ],
            pods,
            STOCK_NEW,
        );
        assert_eq!(
            names,
            vec![
                "acme-old-claim",
                "acme-unbound-claim",
                "acme-missing-pod-claim"
            ]
        );
    }

    #[test]
    fn runner_layer_retire_selects_claims_whose_runner_cannot_be_resolved() {
        let names = retirement_names(
            vec![
                retirement_claim("acme-unbound-claim", None),
                serde_json::json!({"metadata": {"name": "acme-no-name-claim"},
                    "status": {"sandbox": {}}}),
                retirement_claim("acme-empty-name-claim", Some("")),
                retirement_claim("acme-missing-pod-claim", Some("missing-sandbox")),
                retirement_claim("acme-no-runner-claim", Some("sidecar-sandbox")),
                retirement_claim("acme-no-image-claim", Some("no-image-sandbox")),
                retirement_claim("acme-target-claim", Some("target-sandbox")),
            ],
            vec![
                retirement_pod("sidecar-sandbox", &[("sidecar", STOCK_NEW)]),
                serde_json::json!({"metadata": {"name": "no-image-sandbox"},
                    "spec": {"containers": [{"name": "runner"}]}}),
                retirement_pod("target-sandbox", &[("runner", STOCK_NEW)]),
            ],
            STOCK_NEW,
        );
        assert_eq!(
            names,
            vec![
                "acme-unbound-claim",
                "acme-no-name-claim",
                "acme-empty-name-claim",
                "acme-missing-pod-claim",
                "acme-no-runner-claim",
                "acme-no-image-claim",
            ]
        );
    }

    #[test]
    fn runner_layer_retire_clear_selects_only_claims_off_the_platform_runner() {
        // The target is the platform runner, whose template renders no agent
        // label, so the surviving pod is found only by name.
        let names = retirement_names(
            vec![
                retirement_claim("acme-owner-layer-claim", Some("old-sandbox")),
                retirement_claim("acme-target-claim", Some("target-sandbox")),
                retirement_claim("acme-unbound-claim", None),
                retirement_claim("acme-missing-pod-claim", Some("missing-sandbox")),
            ],
            namespace_pods("old-sandbox", OWNER_LAYER, "target-sandbox", RUNNER_NEW),
            RUNNER_NEW,
        );
        assert_eq!(
            names,
            vec![
                "acme-owner-layer-claim",
                "acme-unbound-claim",
                "acme-missing-pod-claim"
            ]
        );
    }

    #[test]
    fn runner_layer_retire_compares_the_rendered_image_string_without_resolving_tags() {
        let target = "ghcr.io/acme/acme-runner:0.9.0";
        let names = retirement_names(
            vec![
                retirement_claim("acme-digest-claim", Some("digest-sandbox")),
                retirement_claim("acme-tag-claim", Some("tag-sandbox")),
            ],
            vec![
                retirement_pod(
                    "digest-sandbox",
                    &[("runner", "ghcr.io/acme/acme-runner@sha256:aaaa")],
                ),
                retirement_pod("tag-sandbox", &[("runner", target)]),
            ],
            target,
        );
        assert_eq!(names, vec!["acme-digest-claim"]);
    }

    #[test]
    fn runner_layer_retire_empty_claim_list_selects_nothing() {
        assert!(retirement_names(Vec::new(), Vec::new(), STOCK_NEW).is_empty());
    }

    #[test]
    fn runner_layer_retire_rejects_unreadable_lists_for_label_wide_fallback() {
        let empty = r#"{"items":[]}"#;
        for invalid in ["not JSON", "{}", r#"{"items":null}"#, r#"{"items":{}}"#] {
            assert!(
                runner_layer_retire_claim_names(invalid, empty, STOCK_NEW).is_err(),
                "invalid claim list must trigger fallback: {invalid}"
            );
            assert!(
                runner_layer_retire_claim_names(empty, invalid, STOCK_NEW).is_err(),
                "invalid pod list must trigger fallback: {invalid}"
            );
        }
    }

    fn bindings(pairs: &[(&str, &str)]) -> BTreeMap<String, String> {
        pairs
            .iter()
            .map(|(agent, image)| (agent.to_string(), image.to_string()))
            .collect()
    }

    fn published(base: &str) -> StockRunnerLookup {
        StockRunnerLookup::Published(crate::examples::PublishedStockRunner {
            layer_image: STOCK_NEW.to_string(),
            base_image: base.to_string(),
        })
    }

    fn agents(names: &[&str]) -> Vec<String> {
        names.iter().map(|name| name.to_string()).collect()
    }

    fn owner_clears(names: &[&str]) -> Vec<(String, LayerClearReason)> {
        names
            .iter()
            .map(|name| (name.to_string(), LayerClearReason::OwnerBuilt))
            .collect()
    }

    /// The `kubectl get sandboxtemplates -o json` list for `(name, image)`.
    fn templates(items: &[(&str, &str)]) -> String {
        let items: Vec<serde_json::Value> = items
            .iter()
            .map(|(name, image)| {
                serde_json::json!({
                    "apiVersion": "extensions.agents.x-k8s.io/v1beta1",
                    "kind": "SandboxTemplate",
                    "metadata": {"name": name, "labels": {"app.kubernetes.io/instance": "rel"}},
                    "spec": {"podTemplate": {"spec": {"containers": [
                        {"name": "runner", "image": image}
                    ]}}},
                })
            })
            .collect();
        serde_json::json!({"apiVersion": "v1", "kind": "List", "items": items}).to_string()
    }

    fn issues(expected: &[(String, ExpectedRunner)], items: &[(&str, &str)]) -> Vec<String> {
        issues_for("rel-curie", expected, items)
    }

    /// [`issues`] for a release whose `curie.fullname` is `fullname`.
    fn issues_for(
        fullname: &str,
        expected: &[(String, ExpectedRunner)],
        items: &[(&str, &str)],
    ) -> Vec<String> {
        let observed = parse_sandbox_templates(&templates(items)).expect("template list parses");
        template_canary_issues(fullname, expected, &observed)
    }

    // Migrated from the `layer_clears_from_refs` seam (#3218): the affected
    // set is still `layers_stopping_to_match`, now carried by the planner.
    #[test]
    fn plan_same_runner_digest_clears_nothing() {
        let layered = bindings(&[("agent-a", OWNER_LAYER), ("agent-b", OWNER_LAYER)]);
        let reference = "ghcr.io/curie-eng/curie-runner@sha256:aaaa";
        let plan = plan_runner_layers(
            &layered,
            Some(reference),
            Some(reference),
            &StockRunnerLookup::NotNeeded,
        );
        assert!(
            plan.rebinds.is_empty() && plan.clears.is_empty(),
            "{plan:?}"
        );
        assert!(plan.retired_agents().is_empty());
    }

    #[test]
    fn plan_differing_runner_digest_clears_every_owner_built_layer() {
        let layered = bindings(&[("agent-a", OWNER_LAYER), ("agent-b", OWNER_LAYER)]);
        let current = "ghcr.io/curie-eng/curie-runner@sha256:aaaa";
        let target = "ghcr.io/curie-eng/curie-runner@sha256:bbbb";
        let plan = plan_runner_layers(
            &layered,
            Some(current),
            Some(target),
            &StockRunnerLookup::NotNeeded,
        );
        assert_eq!(plan.clears, owner_clears(&["agent-a", "agent-b"]));
        assert_eq!(plan.retired_agents(), agents(&["agent-a", "agent-b"]));
    }

    #[test]
    fn plan_clears_every_layer_when_either_runner_is_unknown() {
        let layered = bindings(&[("agent-a", OWNER_LAYER)]);
        let reference = "ghcr.io/curie-eng/curie-runner@sha256:aaaa";
        for (current, target) in [(None, Some(reference)), (Some(reference), None)] {
            let plan = plan_runner_layers(&layered, current, target, &StockRunnerLookup::NotNeeded);
            assert_eq!(
                plan.clears,
                owner_clears(&["agent-a"]),
                "{current:?} {target:?}"
            );
            assert!(plan.rebinds.is_empty() && plan.kept.is_empty(), "{plan:?}");
        }
    }

    /// #4321 AC1: a stock binding is rebound to the layer our registry
    /// publishes for `--to`, never to the binding's own digest. Two stock
    /// agents share the one answer.
    #[test]
    fn plan_rebinds_a_stock_layer_on_the_target_base() {
        let layered = bindings(&[("dark-factory", STOCK_OLD), ("night-factory", STOCK_OLD)]);
        let plan = plan_runner_layers(
            &layered,
            Some(RUNNER_OLD),
            Some(RUNNER_NEW),
            &published(RUNNER_NEW),
        );
        assert_eq!(
            plan,
            RunnerLayerPlan {
                rebinds: vec![
                    ("dark-factory".into(), STOCK_NEW.into()),
                    ("night-factory".into(), STOCK_NEW.into()),
                ],
                clears: Vec::new(),
                kept: Vec::new(),
            }
        );
        assert!(!plan.is_empty());
        assert_eq!(
            plan.retired_agents(),
            agents(&["dark-factory", "night-factory"])
        );
        assert!(plan.owner_built_clears().is_empty());
        assert_eq!(
            plan.canary_expectations(),
            vec![
                (
                    "dark-factory".to_string(),
                    ExpectedRunner::Image(STOCK_NEW.into())
                ),
                (
                    "night-factory".to_string(),
                    ExpectedRunner::Image(STOCK_NEW.into())
                ),
            ]
        );
    }

    /// #4321 AC4: a published layer built on another base would run a runner
    /// the worker cannot serve (ADR 0173 decision 5), so it is cleared.
    #[test]
    fn plan_clears_a_stock_layer_built_on_another_base() {
        let layered = bindings(&[("dark-factory", STOCK_OLD)]);
        let plan = plan_runner_layers(
            &layered,
            Some(RUNNER_OLD),
            Some(RUNNER_NEW),
            &published(RUNNER_OTHER),
        );
        assert!(plan.rebinds.is_empty(), "{plan:?}");
        assert_eq!(
            plan.clears,
            vec![(
                "dark-factory".to_string(),
                LayerClearReason::StockBaseMismatch {
                    published_base: RUNNER_OTHER.into(),
                    target: RUNNER_NEW.into(),
                },
            )]
        );
        assert!(plan.owner_built_clears().is_empty());
        assert_eq!(
            plan.canary_expectations(),
            vec![("dark-factory".to_string(), ExpectedRunner::PlatformRunner)]
        );
    }

    #[test]
    fn plan_clears_an_unpublished_stock_layer() {
        let layered = bindings(&[("dark-factory", STOCK_OLD)]);
        let plan = plan_runner_layers(
            &layered,
            Some(RUNNER_OLD),
            Some(RUNNER_NEW),
            &StockRunnerLookup::Unpublished,
        );
        assert_eq!(
            plan.clears,
            vec![(
                "dark-factory".to_string(),
                LayerClearReason::StockLayerUnpublished
            )]
        );
        assert_eq!(plan.retired_agents(), agents(&["dark-factory"]));
    }

    #[test]
    fn plan_clears_a_stock_layer_when_the_registry_is_unreachable() {
        let layered = bindings(&[("dark-factory", STOCK_OLD)]);
        let plan = plan_runner_layers(
            &layered,
            Some(RUNNER_OLD),
            Some(RUNNER_NEW),
            &StockRunnerLookup::Unreachable("connection refused".into()),
        );
        assert_eq!(
            plan.clears,
            vec![(
                "dark-factory".to_string(),
                LayerClearReason::StockRegistryUnreachable("connection refused".into()),
            )]
        );
        assert!(plan.rebinds.is_empty(), "{plan:?}");
    }

    /// With no target digest there is nothing to prove a published base
    /// against, so the planner clears without asking the registry.
    #[test]
    fn plan_clears_a_stock_layer_when_the_target_runner_is_unknown() {
        let layered = bindings(&[("dark-factory", STOCK_OLD)]);
        assert!(!needs_stock_lookup(&layered, Some(RUNNER_OLD), None));
        let plan = plan_runner_layers(
            &layered,
            Some(RUNNER_OLD),
            None,
            &StockRunnerLookup::NotNeeded,
        );
        assert_eq!(
            plan.clears,
            vec![(
                "dark-factory".to_string(),
                LayerClearReason::TargetRunnerUnknown
            )]
        );
    }

    #[test]
    fn plan_clears_an_owner_built_layer() {
        let layered = bindings(&[("acme-bot", OWNER_LAYER), ("dark-factory", STOCK_OLD)]);
        let plan = plan_runner_layers(
            &layered,
            Some(RUNNER_OLD),
            Some(RUNNER_NEW),
            &published(RUNNER_NEW),
        );
        assert_eq!(plan.clears, owner_clears(&["acme-bot"]));
        assert_eq!(
            plan.rebinds,
            vec![("dark-factory".to_string(), STOCK_NEW.to_string())]
        );
        assert_eq!(plan.owner_built_clears(), agents(&["acme-bot"]));
        // Rebinds and clears both retire claims, merged in name order.
        assert_eq!(plan.retired_agents(), agents(&["acme-bot", "dark-factory"]));
        assert_eq!(
            plan.canary_expectations(),
            vec![
                ("acme-bot".to_string(), ExpectedRunner::PlatformRunner),
                (
                    "dark-factory".to_string(),
                    ExpectedRunner::Image(STOCK_NEW.into())
                ),
            ]
        );
    }

    /// A same-runner upgrade touches nothing, but the canary still checks
    /// every binding it kept (edge case 3).
    #[test]
    fn plan_is_empty_when_the_runner_is_unchanged() {
        let layered = bindings(&[("acme-bot", OWNER_LAYER), ("dark-factory", STOCK_OLD)]);
        assert!(!needs_stock_lookup(
            &layered,
            Some(RUNNER_NEW),
            Some(RUNNER_NEW)
        ));
        let plan = plan_runner_layers(
            &layered,
            Some(RUNNER_NEW),
            Some(RUNNER_NEW),
            &StockRunnerLookup::NotNeeded,
        );
        assert!(plan.is_empty(), "{plan:?}");
        assert!(plan.rebinds.is_empty() && plan.clears.is_empty());
        assert_eq!(
            plan.kept,
            vec![
                ("acme-bot".to_string(), OWNER_LAYER.to_string()),
                ("dark-factory".to_string(), STOCK_OLD.to_string()),
            ]
        );
        assert!(plan.retired_agents().is_empty());
        assert_eq!(
            plan.canary_expectations(),
            vec![
                (
                    "acme-bot".to_string(),
                    ExpectedRunner::Image(OWNER_LAYER.into())
                ),
                (
                    "dark-factory".to_string(),
                    ExpectedRunner::Image(STOCK_OLD.into())
                ),
            ]
        );
        assert_eq!(runner_layer_rebind_line(&plan, "0.12.3"), None);
        assert_eq!(runner_layer_notice(&plan.owner_built_clears()), None);
        assert_eq!(
            stock_runner_layer_notice(&plan, "ns", "rel", "0.12.3"),
            None
        );
    }

    #[test]
    fn needs_stock_lookup_only_for_affected_stock_bindings() {
        let stock = bindings(&[("dark-factory", STOCK_OLD)]);
        let owner = bindings(&[("acme-bot", OWNER_LAYER)]);
        assert!(needs_stock_lookup(
            &stock,
            Some(RUNNER_OLD),
            Some(RUNNER_NEW)
        ));
        // An unknown installed runner counts as changed (edge case 1).
        assert!(needs_stock_lookup(&stock, None, Some(RUNNER_NEW)));
        assert!(!needs_stock_lookup(
            &stock,
            Some(RUNNER_NEW),
            Some(RUNNER_NEW)
        ));
        assert!(!needs_stock_lookup(&stock, Some(RUNNER_OLD), None));
        assert!(!needs_stock_lookup(
            &owner,
            Some(RUNNER_OLD),
            Some(RUNNER_NEW)
        ));
        assert!(!needs_stock_lookup(
            &BTreeMap::new(),
            None,
            Some(RUNNER_NEW)
        ));
    }

    /// #4321 AC5: only the exact repository we publish to is stock. A
    /// lookalike, another registry, or a tag-only binding is owner-built and
    /// never triggers a lookup, even when the registry would answer.
    #[test]
    fn lookalike_repository_is_owner_built() {
        assert!(is_stock_layer(STOCK_OLD));
        for lookalike in [
            "ghcr.io/curie-eng/curie-dark-factory-runner-fork@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
            "ghcr.io/curie-eng/curie-dark-factory-runnerx@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
            "docker.io/curie-eng/curie-dark-factory-runner@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
            "ghcr.io/curie-eng/curie-dark-factory-runner:0.12.2",
        ] {
            assert!(!is_stock_layer(lookalike), "{lookalike}");
            let layered = bindings(&[("dark-factory", lookalike)]);
            assert!(
                !needs_stock_lookup(&layered, Some(RUNNER_OLD), Some(RUNNER_NEW)),
                "{lookalike}"
            );
            for lookup in [StockRunnerLookup::NotNeeded, published(RUNNER_NEW)] {
                let plan =
                    plan_runner_layers(&layered, Some(RUNNER_OLD), Some(RUNNER_NEW), &lookup);
                assert_eq!(plan.clears, owner_clears(&["dark-factory"]), "{lookalike}");
                assert!(plan.rebinds.is_empty(), "{lookalike}: {plan:?}");
            }
        }
    }

    /// AC7: the v0.12.3 owner-built notice, byte for byte.
    #[test]
    fn owner_notice_text_is_unchanged() {
        assert_eq!(
            runner_layer_notice(&["a".to_string()]).as_deref(),
            Some(
                "runner layers: the platform runner changes, so the layered runner of agent(s) a \
                 will stop matching. This upgrade clears agentSandbox.runnerImages for them: they \
                 run the platform runner WITHOUT their layer until their owners rebuild with \
                 `curie build --plugin-dir <dir> --registry <ref>` against the upgraded CLI and \
                 redeploy with `curie cluster deploy`. After the helm upgrade it \
                 retires their SandboxClaims whose runner is not the planned layer, or cannot be \
                 resolved, and keeps sandboxes already on the target layer. If a claim, pod or \
                 template read fails, it retires all of their claims. Retired threads start fresh \
                 on the platform runner at their next turn"
            )
        );
        assert_eq!(runner_layer_notice(&[]), None);
    }

    #[test]
    fn rebind_line_names_each_agent_and_its_digest_pinned_image() {
        let plan = RunnerLayerPlan {
            rebinds: vec![("dark-factory".into(), STOCK_NEW.into())],
            clears: owner_clears(&["acme-bot"]),
            kept: Vec::new(),
        };
        let line = runner_layer_rebind_line(&plan, "0.12.3").expect("one rebind");
        assert!(line.starts_with("runner layers rebound:"), "{line}");
        assert!(
            !line.starts_with("runner layers:"),
            "the owner notice prefix must stay unique: {line}"
        );
        assert!(
            line.contains(&format!("dark-factory={STOCK_NEW}")),
            "{line}"
        );
        assert!(!line.contains("acme-bot"), "{line}");
    }

    /// #4321 AC4: a stock agent that cannot be rebound is told its reason and
    /// the stock remedy, never the owner-built `curie build` one.
    #[test]
    fn stock_refusal_ignores_rebinds_kept_bindings_and_owner_built_clears() {
        for plan in [
            RunnerLayerPlan::default(),
            RunnerLayerPlan {
                rebinds: vec![("dark-factory".into(), STOCK_NEW.into())],
                ..RunnerLayerPlan::default()
            },
            RunnerLayerPlan {
                kept: vec![("dark-factory".into(), STOCK_OLD.into())],
                ..RunnerLayerPlan::default()
            },
            RunnerLayerPlan {
                clears: owner_clears(&["acme-bot"]),
                ..RunnerLayerPlan::default()
            },
        ] {
            assert_eq!(stock_runner_layer_refusal(&plan, "0.12.3"), None);
        }
    }

    #[test]
    fn stock_refusal_has_each_exact_reason_and_remediation() {
        for (reason, detail) in [
            (
                LayerClearReason::StockLayerUnpublished,
                "the dark factory runner layer for 0.12.3 is not published at \
                 ghcr.io/curie-eng/curie-dark-factory-runner:0.12.3; rerun once that tag is \
                 published, or choose a --to whose layer is published"
                    .to_string(),
            ),
            (
                LayerClearReason::StockBaseMismatch {
                    published_base: RUNNER_OTHER.into(),
                    target: RUNNER_NEW.into(),
                },
                format!(
                    "the layer published for 0.12.3 is built on {RUNNER_OTHER}, not the target \
                     runner {RUNNER_NEW}; remove the agentSandbox.runner image or digest override \
                     from the installation's values so the target renders the published runner, \
                     then rerun"
                ),
            ),
            (
                LayerClearReason::StockRegistryUnreachable("connection refused".into()),
                "the registry could not say which layer is published for 0.12.3: connection \
                 refused; restore read access to ghcr.io from this host, then rerun"
                    .to_string(),
            ),
            (
                LayerClearReason::TargetRunnerUnknown,
                "the target runner is unknown, so no published layer can be proven to match it; \
                 set the chart value agentSandbox.runner.digest so the target runner is known, \
                 then rerun"
                    .to_string(),
            ),
        ] {
            let plan = RunnerLayerPlan {
                clears: vec![("dark-factory".into(), reason)],
                ..RunnerLayerPlan::default()
            };
            assert_eq!(
                stock_runner_layer_refusal(&plan, "0.12.3"),
                Some(format!(
                    "stock runner layer cannot be rebound for 0.12.3: dark-factory ({detail}). \
                     To clear these bindings anyway, so the agents run the platform runner \
                     without their layer until rebound, rerun with --allow-stock-layer-clear."
                ))
            );
        }
    }

    #[test]
    fn stock_refusal_orders_agents_and_omits_owner_built_agents() {
        let plan = RunnerLayerPlan {
            clears: vec![
                (
                    "night-factory".into(),
                    LayerClearReason::TargetRunnerUnknown,
                ),
                ("acme-bot".into(), LayerClearReason::OwnerBuilt),
                (
                    "dark-factory".into(),
                    LayerClearReason::StockLayerUnpublished,
                ),
            ],
            ..RunnerLayerPlan::default()
        };
        let refusal = stock_runner_layer_refusal(&plan, "0.12.3").expect("stock refusal");
        assert_eq!(
            refusal,
            "stock runner layer cannot be rebound for 0.12.3: dark-factory (the dark factory \
             runner layer for 0.12.3 is not published at \
             ghcr.io/curie-eng/curie-dark-factory-runner:0.12.3; rerun once that tag is \
             published, or choose a --to whose layer is published); night-factory (the target \
             runner is unknown, so no published layer can be proven to match it; set the chart \
             value agentSandbox.runner.digest so the target runner is known, then rerun). \
             To clear these bindings anyway, so the agents run the platform runner without \
             their layer until rebound, rerun with --allow-stock-layer-clear."
        );
        assert!(!refusal.contains("acme-bot"), "{refusal}");
    }

    #[test]
    fn stock_notice_names_reason_and_stock_remedy_not_curie_build() {
        let plan = RunnerLayerPlan {
            rebinds: Vec::new(),
            clears: vec![
                ("acme-bot".into(), LayerClearReason::OwnerBuilt),
                (
                    "dark-factory".into(),
                    LayerClearReason::StockLayerUnpublished,
                ),
                (
                    "night-factory".into(),
                    LayerClearReason::StockRegistryUnreachable("connection refused".into()),
                ),
                (
                    "sky-factory".into(),
                    LayerClearReason::StockBaseMismatch {
                        published_base: RUNNER_OTHER.into(),
                        target: RUNNER_NEW.into(),
                    },
                ),
                ("sun-factory".into(), LayerClearReason::TargetRunnerUnknown),
            ],
            kept: Vec::new(),
        };
        let notice = stock_runner_layer_notice(&plan, "ns", "rel", "0.12.3").expect("stock clears");
        assert!(notice.starts_with("stock runner layers:"), "{notice}");
        for agent in [
            "dark-factory",
            "night-factory",
            "sky-factory",
            "sun-factory",
        ] {
            assert!(notice.contains(agent), "{agent}: {notice}");
            assert!(
                notice.contains(&format!(
                    "--runner-image {agent}=ghcr.io/curie-eng/curie-dark-factory-runner@sha256:<digest>"
                )),
                "{agent}: {notice}"
            );
            assert!(
                notice.contains(&format!("--agent {agent}")),
                "{agent}: {notice}"
            );
        }
        assert!(
            !notice.contains("acme-bot"),
            "owner-built stays in its own line: {notice}"
        );
        // Each reason.
        assert!(notice.contains("not published"), "{notice}");
        assert!(notice.contains("connection refused"), "{notice}");
        assert!(notice.contains("registry"), "{notice}");
        assert!(
            notice.contains("sha256:3333"),
            "the published base: {notice}"
        );
        assert!(
            notice.contains("sha256:2222"),
            "the target runner: {notice}"
        );
        assert!(notice.contains("target runner is unknown"), "{notice}");
        assert!(notice.contains("0.12.3"), "{notice}");
        // The stock remedy, spelled from `ClusterAction::Factory`,
        // `DarkFactoryAction::Render` and `ClusterAction::Deploy`.
        assert!(
            notice.contains(
                "curie cluster factory --namespace ns --release rel --runner-image \
                 dark-factory=ghcr.io/curie-eng/curie-dark-factory-runner@sha256:<digest>"
            ),
            "{notice}"
        );
        assert!(
            notice.contains("curie example dark-factory render --out <dir>"),
            "{notice}"
        );
        assert!(
            notice.contains(
                "curie cluster deploy --namespace ns --release rel --plugin-dir <dir> --agent dark-factory"
            ),
            "{notice}"
        );
        assert!(!notice.contains("curie build --plugin-dir"), "{notice}");

        // The owner line for the same plan lists only the owner-built agent.
        let owner = runner_layer_notice(&plan.owner_built_clears()).expect("owner clear");
        assert!(
            owner.contains("agent(s) acme-bot will stop matching"),
            "{owner}"
        );
        assert!(!owner.contains("factory"), "{owner}");

        let owner_only = RunnerLayerPlan {
            clears: owner_clears(&["acme-bot"]),
            ..RunnerLayerPlan::default()
        };
        assert_eq!(
            stock_runner_layer_notice(&owner_only, "ns", "rel", "0.12.3"),
            None
        );
    }

    /// #4321 AC6: the canary compares each planned runner with the rendered
    /// SandboxTemplate, by exact template name.
    #[test]
    fn template_canary_accepts_a_rebound_template_on_the_planned_layer() {
        let expected = [(
            "dark-factory".to_string(),
            ExpectedRunner::Image(STOCK_NEW.into()),
        )];
        assert!(issues(
            &expected,
            &[
                ("rel-curie-runner", RUNNER_NEW),
                ("rel-curie-agent-dark-factory-runner", STOCK_NEW),
            ]
        )
        .is_empty());
    }

    #[test]
    fn template_canary_flags_a_rebound_template_that_is_missing_or_off_plan() {
        let expected = [(
            "dark-factory".to_string(),
            ExpectedRunner::Image(STOCK_NEW.into()),
        )];
        let missing = issues(&expected, &[("rel-curie-runner", RUNNER_NEW)]);
        assert_eq!(missing.len(), 1, "{missing:?}");
        assert!(missing[0].contains("dark-factory"), "{missing:?}");
        assert!(
            missing[0].contains("rel-curie-agent-dark-factory-runner"),
            "{missing:?}"
        );
        assert!(missing[0].contains("missing"), "{missing:?}");
        assert!(missing[0].contains(STOCK_NEW), "{missing:?}");

        let off_plan = issues(
            &expected,
            &[
                ("rel-curie-runner", RUNNER_NEW),
                ("rel-curie-agent-dark-factory-runner", RUNNER_NEW),
            ],
        );
        assert_eq!(off_plan.len(), 1, "{off_plan:?}");
        assert!(off_plan[0].contains("dark-factory"), "{off_plan:?}");
        assert!(off_plan[0].contains(RUNNER_NEW), "observed: {off_plan:?}");
        assert!(off_plan[0].contains(STOCK_NEW), "expected: {off_plan:?}");
    }

    /// A cleared agent whose only per-agent key was `runnerImages` gets no
    /// template from `curie.agentSandboxPoolAgents` and runs the platform
    /// template, so absence is fine. A per-agent template still on a layer is
    /// not.
    #[test]
    fn template_canary_checks_cleared_agents_against_the_platform_runner() {
        let expected = [("acme-bot".to_string(), ExpectedRunner::PlatformRunner)];
        assert!(issues(&expected, &[("rel-curie-runner", RUNNER_NEW)]).is_empty());
        assert!(issues(
            &expected,
            &[
                ("rel-curie-runner", RUNNER_NEW),
                ("rel-curie-agent-acme-bot-runner", RUNNER_NEW),
            ]
        )
        .is_empty());
        let stale = issues(
            &expected,
            &[
                ("rel-curie-runner", RUNNER_NEW),
                ("rel-curie-agent-acme-bot-runner", OWNER_LAYER),
            ],
        );
        assert_eq!(stale.len(), 1, "{stale:?}");
        assert!(stale[0].contains("acme-bot"), "{stale:?}");
        assert!(stale[0].contains(OWNER_LAYER), "{stale:?}");

        let no_platform = issues(&expected, &[]);
        assert!(
            !no_platform.is_empty(),
            "a cleared agent needs the platform template"
        );
    }

    #[test]
    fn template_canary_matches_template_names_exactly() {
        let image = STOCK_NEW;
        let items = [
            ("rel-curie-runner", RUNNER_NEW),
            ("rel-curie-agent-bot-runner", image),
        ];
        let bot = [("bot".to_string(), ExpectedRunner::Image(image.into()))];
        assert!(issues(&bot, &items).is_empty());
        // `agent-bot` must find `rel-curie-agent-agent-bot-runner`, not the
        // `bot` agent's template whose name ends the same way.
        let agent_bot = [("agent-bot".to_string(), ExpectedRunner::Image(image.into()))];
        let found = issues(&agent_bot, &items);
        assert_eq!(found.len(), 1, "{found:?}");
        assert!(found[0].contains("missing"), "{found:?}");
        // And the reverse: only `rel-curie-agent-agent-bot-runner` exists.
        let only_agent_bot = [
            ("rel-curie-runner", RUNNER_NEW),
            ("rel-curie-agent-agent-bot-runner", image),
        ];
        assert!(issues(&agent_bot, &only_agent_bot).is_empty());
        assert_eq!(issues(&bot, &only_agent_bot).len(), 1);
    }

    #[test]
    fn parse_sandbox_templates_rejects_malformed_json() {
        assert!(parse_sandbox_templates("{").is_err());
        assert!(parse_sandbox_templates("not json").is_err());
    }

    /// #4321 review: the canary names templates from the chart's own
    /// `curie.fullname` (charts/curie/templates/_helpers.tpl), never from a
    /// suffix heuristic over whatever templates happen to exist.
    #[test]
    fn release_fullname_follows_the_chart_helper() {
        let none = serde_json::json!({});
        assert_eq!(release_fullname_from_values("rel", &none), "rel-curie");
        assert_eq!(release_fullname_from_values("curie", &none), "curie");
        assert_eq!(
            release_fullname_from_values("my-curie-prod", &none),
            "my-curie-prod"
        );
        assert_eq!(
            release_fullname_from_values("rel", &serde_json::json!({"nameOverride": "acme"})),
            "rel-acme"
        );
        // `contains $name .Release.Name` uses the override name, not "curie".
        assert_eq!(
            release_fullname_from_values("acme-prod", &serde_json::json!({"nameOverride": "acme"})),
            "acme-prod"
        );
        assert_eq!(
            release_fullname_from_values(
                "curie-prod",
                &serde_json::json!({"nameOverride": "acme"})
            ),
            "curie-prod-acme"
        );
        assert_eq!(
            release_fullname_from_values(
                "rel",
                &serde_json::json!({"fullnameOverride": "acme-runner"})
            ),
            "acme-runner"
        );
        // fullnameOverride wins over nameOverride.
        assert_eq!(
            release_fullname_from_values(
                "rel",
                &serde_json::json!({"fullnameOverride": "acme-runner", "nameOverride": "x"})
            ),
            "acme-runner"
        );
        // An empty override is falsy in the template, so it falls through.
        assert_eq!(
            release_fullname_from_values(
                "rel",
                &serde_json::json!({"fullnameOverride": "", "nameOverride": ""})
            ),
            "rel-curie"
        );
        // trunc 63, then trimSuffix "-" removes exactly one trailing dash.
        let long = format!("{}-{}", "a".repeat(62), "b".repeat(7));
        assert_eq!(long.len(), 70);
        assert_eq!(
            release_fullname_from_values("rel", &serde_json::json!({"fullnameOverride": long})),
            "a".repeat(62)
        );
        let double_dash = format!("{}--{}", "a".repeat(61), "z".repeat(10));
        assert_eq!(
            release_fullname_from_values(
                "rel",
                &serde_json::json!({"fullnameOverride": double_dash})
            ),
            format!("{}-", "a".repeat(61))
        );
        let long_release = "r".repeat(70);
        assert_eq!(
            release_fullname_from_values(&long_release, &none),
            "r".repeat(63)
        );
        // With no override it is exactly `cluster deploy`'s fullname.
        let dash_at_63 = format!("{}-x", "p".repeat(62));
        for release in [
            "rel",
            "curie",
            "curieish",
            "my-curie-prod",
            "acme-prod",
            "platform",
            long_release.as_str(),
            dash_at_63.as_str(),
        ] {
            assert_eq!(
                release_fullname_from_values(release, &none),
                super::super::verbs::chart_fullname(release).as_str(),
                "{release}"
            );
        }
    }

    /// #4321 review P2: `fullnameOverride: acme-runner` renders
    /// `acme-runner-runner` and `acme-runner-agent-<agent>-runner`. Exactly one
    /// `-runner` belongs to the template, so a correct rebind passes.
    #[test]
    fn template_canary_honours_a_fullname_ending_in_runner() {
        let expected = [(
            "dark-factory".to_string(),
            ExpectedRunner::Image(STOCK_NEW.into()),
        )];
        let rendered = [
            ("acme-runner-runner", RUNNER_NEW),
            ("acme-runner-agent-dark-factory-runner", STOCK_NEW),
        ];
        assert!(
            issues_for("acme-runner", &expected, &rendered).is_empty(),
            "{:?}",
            issues_for("acme-runner", &expected, &rendered)
        );

        // And a cleared agent's real template is the one checked.
        let cleared = [("acme-bot".to_string(), ExpectedRunner::PlatformRunner)];
        let stale = issues_for(
            "acme-runner",
            &cleared,
            &[
                ("acme-runner-runner", RUNNER_NEW),
                ("acme-runner-agent-acme-bot-runner", OWNER_LAYER),
            ],
        );
        assert_eq!(stale.len(), 1, "{stale:?}");
        assert!(
            stale[0].contains("acme-runner-agent-acme-bot-runner"),
            "{stale:?}"
        );
        assert!(stale[0].contains(OWNER_LAYER), "{stale:?}");
    }

    /// #4321 review P1: with the platform template gone and a stale per-agent
    /// template left behind, that agent template is not mistaken for the
    /// platform one, so a cleared agent cannot pass on an absent name.
    #[test]
    fn template_canary_flags_a_missing_platform_template_beside_a_stale_agent_template() {
        let expected = [("old".to_string(), ExpectedRunner::PlatformRunner)];
        let found = issues_for(
            "rel-curie",
            &expected,
            &[("rel-curie-agent-old-runner", OWNER_LAYER)],
        );
        assert!(
            found.iter().any(|issue| issue.contains("missing")
                && (issue.contains("rel-curie-runner") || issue.contains("platform"))),
            "the missing platform template must be named: {found:?}"
        );
    }

    fn effective_fullname(defaults: serde_json::Value, overlay: serde_json::Value) -> String {
        release_fullname_from_values("rel", &effective_name_values(Some(&defaults), &overlay))
    }

    #[test]
    fn empty_fullname_override_in_overlay_beats_chart_default() {
        let defaults = serde_json::json!({"fullnameOverride": "acme-runner"});
        let overlay = serde_json::json!({"fullnameOverride": ""});
        assert_eq!(effective_fullname(defaults, overlay), "rel-curie");
    }

    #[test]
    fn null_fullname_override_in_overlay_deletes_chart_default() {
        let defaults = serde_json::json!({"fullnameOverride": "acme-runner"});
        let overlay = serde_json::json!({"fullnameOverride": null});
        assert_eq!(effective_fullname(defaults, overlay), "rel-curie");
    }

    #[test]
    fn absent_fullname_override_in_overlay_falls_back_to_chart_default() {
        let defaults = serde_json::json!({"fullnameOverride": "acme-runner"});
        let overlay = serde_json::json!({"other": "x"});
        assert_eq!(effective_fullname(defaults, overlay), "acme-runner");
    }

    #[test]
    fn empty_name_override_in_overlay_beats_chart_default() {
        let defaults = serde_json::json!({"nameOverride": "acme"});
        let overlay = serde_json::json!({"nameOverride": ""});
        assert_eq!(effective_fullname(defaults, overlay), "rel-curie");
    }

    #[test]
    fn null_name_override_in_overlay_deletes_chart_default() {
        let defaults = serde_json::json!({"nameOverride": "acme"});
        let overlay = serde_json::json!({"nameOverride": null});
        assert_eq!(effective_fullname(defaults, overlay), "rel-curie");
    }

    #[test]
    fn absent_name_override_in_overlay_falls_back_to_chart_default() {
        let defaults = serde_json::json!({"nameOverride": "acme"});
        let overlay = serde_json::json!({});
        assert_eq!(effective_fullname(defaults, overlay), "rel-acme");
    }
}

#[cfg(test)]
mod factory_refusal_tests {
    use super::factory_refusal;

    fn overlay(bindings: serde_json::Value) -> String {
        serde_json::to_string_pretty(&serde_json::json!({
            "config": {"schemaVersion": "0.9.0"},
            "factory": {
                "trackers": [
                    {"name": "jira", "kind": "jira_cloud", "host": "example.atlassian.net"},
                    {"name": "jira-site", "kind": "jira_cloud", "host": " Example.Atlassian.NET "},
                ],
                "bindings": bindings,
            }
        }))
        .expect("overlay serializes")
    }

    #[test]
    fn a_merged_overlay_with_two_bindings_on_one_scope_refuses_at_validate() {
        let refusal = factory_refusal(&overlay(serde_json::json!([
            {"name": "jira", "tracker": "jira", "trackerScopeId": "s"},
            {"name": "example", "tracker": "jira-site", "trackerScopeId": "s"},
        ])))
        .expect("refused");
        for needle in [
            "jira and example",
            "jira_cloud on example.atlassian.net",
            "trackerScopeId s",
        ] {
            assert!(refusal.contains(needle), "{needle}: {refusal}");
        }
    }

    #[test]
    fn a_merged_overlay_with_one_binding_per_scope_passes() {
        assert_eq!(
            factory_refusal(&overlay(serde_json::json!([
                {"name": "jira", "tracker": "jira", "trackerScopeId": "s"},
                {"name": "example", "tracker": "jira-site", "trackerScopeId": "t"},
            ]))),
            None
        );
        assert_eq!(factory_refusal("{}"), None);
    }
}

#[cfg(test)]
mod checkpoint_retry_tests {
    use super::checkpoint_stderr_is_transient;

    /// #5412 decision 1. Each phrase is the whole stderr or sits inside a
    /// longer kubectl line. `was refused` is kubectl's dial wording for the
    /// same failure as `connection refused`.
    #[test]
    fn each_listed_apiserver_and_transport_phrase_is_transient() {
        let samples = [
            "Error from server (InternalError): an error on the server (\"\") has prevented the request from succeeding",
            "Error from server (ServiceUnavailable): apiserver is restarting",
            "Error from server (ServiceUnavailable): the server is currently unable to handle the request",
            "Error from server: etcdserver: request timed out",
            "Error from server (Timeout): the server was unable to return a response in the time allotted",
            "dial tcp 10.0.0.1:6443: connect: connection refused",
            "The connection to the server 10.0.0.1:6443 was refused - did you specify the right host or port?",
            "net/http: request canceled (Client.Timeout exceeded while awaiting headers): i/o timeout",
            "http2: server sent GOAWAY and closed the connection; unexpected EOF",
        ];
        for sample in samples {
            assert!(
                checkpoint_stderr_is_transient(sample),
                "expected transient: {sample}"
            );
        }
    }

    /// Conflict, Forbidden, NotFound, and a failed JSON Patch test stay fatal
    /// even when the wording is only the driver's short patch error.
    #[test]
    fn conflict_forbidden_notfound_and_a_failed_test_op_are_permanent() {
        let samples = [
            "Error from server (Conflict): Operation cannot be fulfilled on configmaps \"rel-upgrade-checkpoint\": the object has been modified",
            "Error from server (Forbidden): configmaps \"rel-upgrade-checkpoint\" is forbidden: User cannot patch resource \"configmaps\"",
            "Error from server (NotFound): configmaps \"rel-upgrade-checkpoint\" not found",
            "Error from server (Conflict): the JSON Patch test operation failed at /metadata/resourceVersion",
            "the request failed because a test operation did not succeed",
            "test failed at /metadata/resourceVersion",
            "error: could not patch the checkpoint ConfigMap",
        ];
        for sample in samples {
            assert!(
                !checkpoint_stderr_is_transient(sample),
                "expected permanent: {sample}"
            );
        }
    }

    #[test]
    fn earlier_transient_warning_does_not_override_the_final_permanent_error() {
        for error in [
            "Error from server (BadRequest): invalid JSON patch",
            "Error from server (Invalid): ConfigMap is invalid (422)",
        ] {
            let stderr = format!("warning: connection refused on an earlier attempt\n{error}\n");
            assert!(!checkpoint_stderr_is_transient(&stderr), "{stderr}");
        }
    }

    /// A conflict line that also mentions a 5xx phrase is still a conflict.
    #[test]
    fn a_permanent_reason_wins_over_a_transient_phrase_in_the_same_stderr() {
        let stderr = "warning: retrying\nError from server (Conflict): InternalError was already applied by another writer\n";
        assert!(!checkpoint_stderr_is_transient(stderr));
    }
}
