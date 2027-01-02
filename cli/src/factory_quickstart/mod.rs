//! `curie factory quickstart`: from no cluster to a labelled issue that the
//! dark factory can turn into a pull request (#3749, ADR 0187).
//!
//! The command chains kind (only when no kube context is targeted), `cluster
//! up` with gVisor off on that kind path, the printed App registration link,
//! and on the second run the App setup, polling intake, and the published
//! dark factory deploy. A current context that is not a kind context (`kind-`
//! prefix) is confirmed in a terminal and refused without one. An explicit
//! `--context` is not asked. It never opens a browser and never runs `gh`.

use std::io::{IsTerminal, Write};
use std::path::{Path, PathBuf};
use std::process::{Output, Stdio};

use anyhow::Result;

use crate::api_requests::ChannelBindingWrite;
use crate::exit::CliError;
use crate::factory_intake::{intake_values, FactoryIntakeOpts};
use crate::ops::{require_on_path, CommonOpts};
use crate::ui::DryRunPlan;

mod bitbucket_cloud;
mod bitbucket_dc;
mod github;
mod gitlab;
mod instance;
mod jira_bitbucket;
mod jira_cloud;
mod linear;
pub mod local;
mod native;

pub use github::{deploy_args, intake_args, registration_steps, RerunTarget};
pub use gitlab::{gitlab_entries, gitlab_web_base, GitlabFacts, GITLAB_DEFAULT_URL};
pub use instance::{
    code_host_trust_name, forge_binding_name, forge_entry_name, forge_secret_name,
    normalized_api_url, ObjectWrite, Observation, SecretUse, MANAGED_BY, MANAGED_BY_LABEL,
    RELEASE_LABEL,
};
pub use jira_cloud::{preflight as jira_preflight, TrackerPlan};
pub use linear::{preflight as linear_preflight, DEFAULT_API_URL as LINEAR_DEFAULT_API_URL};

/// `list` of the recorded values with `entry` put in by identity (#4620):
/// the same-named entry of the same identity is replaced, a new name is
/// appended, and a name or identity the release changed since the run
/// resolved its entries refuses.
pub fn put_forge_entry(
    recorded: &serde_json::Value,
    list: &str,
    entry: &serde_json::Value,
) -> Result<serde_json::Value> {
    instance::put_entry(recorded, list, entry)
}

/// The recorded `list` entry with `planned`'s identity (kind and host for a
/// forge entry), whatever its name (#4620).
pub fn recorded_forge_entry<'a>(
    recorded: &'a serde_json::Value,
    list: &str,
    planned: &serde_json::Value,
) -> Option<&'a serde_json::Value> {
    instance::recorded_identity(recorded, list, planned)
}

pub const DEFAULT_KIND_NAME: &str = "curie-factory";
pub const DEFAULT_K3S_CONTEXT: &str = "default";
pub const K3S_KUBECONFIG_PATH: &str = "/etc/rancher/k3s/k3s.yaml";
pub const K3S_INSTALL_CMD: &str = "curl -sfL https://get.k3s.io | INSTALL_K3S_EXEC=\"--disable traefik --disable servicelb --disable metrics-server --write-kubeconfig-mode 644\" sh -";

/// Local cluster provider created when no kubeconfig context is targeted.
#[derive(Debug, Clone, Copy, PartialEq, Eq, clap::ValueEnum)]
pub enum ClusterProvider {
    Kind,
    K3s,
    K3d,
}

impl ClusterProvider {
    pub fn as_str(self) -> &'static str {
        match self {
            ClusterProvider::Kind => "kind",
            ClusterProvider::K3s => "k3s",
            ClusterProvider::K3d => "k3d",
        }
    }

    pub fn context_name(self, cluster_name: &str) -> String {
        match self {
            ClusterProvider::Kind => kind_context_name(cluster_name),
            ClusterProvider::K3s => DEFAULT_K3S_CONTEXT.to_string(),
            ClusterProvider::K3d => k3d_context_name(cluster_name),
        }
    }

    pub fn install_command_preview(
        self,
        cluster_name: &str,
        k3s_already_installed: bool,
    ) -> String {
        match self {
            ClusterProvider::K3s if k3s_already_installed => {
                "use existing k3s cluster (context: default)".to_string()
            }
            ClusterProvider::K3s => K3S_INSTALL_CMD.to_string(),
            ClusterProvider::K3d => format!("k3d {}", k3d_create_args(cluster_name).join(" ")),
            ClusterProvider::Kind => format!("kind create cluster --name {cluster_name}"),
        }
    }
}

pub fn k3d_context_name(name: &str) -> String {
    format!("k3d-{name}")
}

pub fn k3d_create_args(name: &str) -> Vec<String> {
    vec![
        "cluster".into(),
        "create".into(),
        name.into(),
        "--k3s-arg".into(),
        "--disable=traefik@server:0".into(),
        "--k3s-arg".into(),
        "--disable=servicelb@server:0".into(),
        "--k3s-arg".into(),
        "--disable=metrics-server@server:0".into(),
    ]
}

/// Decode `/proc/mounts` octal escapes (such as `\040` for space and `\134`
/// for backslash) into a human-readable string for error messages.
fn unescape_proc_mount_line(line: &str) -> String {
    let bytes = line.as_bytes();
    let mut out = String::with_capacity(line.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'\\' && i + 3 < bytes.len() {
            let digits = &bytes[i + 1..i + 4];
            if digits.iter().all(|b| (b'0'..=b'7').contains(b)) {
                let val = (digits[0] - b'0') * 64 + (digits[1] - b'0') * 8 + (digits[2] - b'0');
                out.push(val as char);
                i += 4;
                continue;
            }
        }
        let ch = line[i..].chars().next().unwrap();
        out.push(ch);
        i += ch.len_utf8();
    }
    out
}

/// Kubelet's ContainerManager parses `/proc/mounts` expecting 6 whitespace-
/// separated fields per line. WSL2 with Docker Desktop mounted under
/// `C:\Program Files\Docker\...` emits an unescaped space (7 fields), causing
/// native host k3s to crash on startup.
pub fn malformed_proc_mount_entries(contents: &str) -> Vec<String> {
    contents
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty())
        .filter_map(|line| {
            let count = line.split_whitespace().count();
            (count != 6).then(|| {
                let readable = unescape_proc_mount_line(line);
                format!("Example ({count} fields): \"{readable}\"")
            })
        })
        .collect()
}

pub fn has_malformed_proc_mounts(contents: &str) -> bool {
    !malformed_proc_mount_entries(contents).is_empty()
}

/// Pure host facts probed once per run for k3s applicability.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct HostK3sProbe {
    pub is_linux: bool,
    pub has_k3s: bool,
    pub systemd_running: bool,
    pub is_root: bool,
    pub has_sudo: bool,
    pub malformed_proc_mounts: Vec<String>,
}

/// Whether the current host can install and run single-node k3s.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct K3sAvailability {
    pub applicable: bool,
    pub already_installed: bool,
    pub reason: String,
    pub detail: Option<String>,
}

impl Default for K3sAvailability {
    fn default() -> Self {
        Self {
            applicable: false,
            already_installed: false,
            reason: "k3s is not available on this host".into(),
            detail: None,
        }
    }
}

/// Probed host capabilities passed into pure planning functions so planner
/// output is deterministic and independent of the host running unit tests.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct HostClusterEnv {
    pub k3s: K3sAvailability,
    pub has_k3d: bool,
}

impl HostClusterEnv {
    pub fn detect() -> Self {
        Self {
            k3s: detect_k3s_availability(),
            has_k3d: crate::ops::on_path("k3d"),
        }
    }
}

/// Pure applicability probe so unit tests can cover Linux, macOS, WSL2, and
/// unprivileged environments deterministically. Host compatibility checks run
/// before `has_k3s` so a broken or stopped k3s binary on an incompatible host
/// (such as WSL2 with malformed `/proc/mounts`) falls back cleanly.
pub fn k3s_availability_from(probe: HostK3sProbe) -> K3sAvailability {
    if !probe.is_linux {
        return K3sAvailability {
            applicable: false,
            already_installed: false,
            reason: "k3s is only supported natively on Linux".into(),
            detail: None,
        };
    }
    if !probe.malformed_proc_mounts.is_empty() {
        let count = probe.malformed_proc_mounts.len();
        let noun = if count == 1 { "entry" } else { "entries" };
        return K3sAvailability {
            applicable: false,
            already_installed: false,
            reason: format!(
                "host /proc/mounts has {count} {noun} without the 6 fields kubelet expects, common on WSL2 with Docker Desktop"
            ),
            detail: Some(probe.malformed_proc_mounts[0].clone()),
        };
    }
    if !probe.systemd_running {
        return K3sAvailability {
            applicable: false,
            already_installed: false,
            reason: "systemd is not running as PID 1 on this host".into(),
            detail: None,
        };
    }
    if probe.has_k3s {
        return K3sAvailability {
            applicable: true,
            already_installed: true,
            reason: "k3s is already installed on this host".into(),
            detail: None,
        };
    }
    if !probe.is_root && !probe.has_sudo {
        return K3sAvailability {
            applicable: false,
            already_installed: false,
            reason: "k3s installation requires root or sudo".into(),
            detail: None,
        };
    }
    K3sAvailability {
        applicable: true,
        already_installed: false,
        reason: "Linux host with systemd and root/sudo detected".into(),
        detail: None,
    }
}

pub fn detect_k3s_availability() -> K3sAvailability {
    let is_linux = cfg!(target_os = "linux");
    let has_k3s = crate::ops::on_path("k3s");
    let systemd_running = std::path::Path::new("/run/systemd/system").is_dir();
    let is_root = std::process::Command::new("id")
        .arg("-u")
        .output()
        .is_ok_and(|out| out.status.success() && out.stdout.trim_ascii() == b"0");
    let has_sudo = crate::ops::on_path("sudo");
    let malformed_proc_mounts = std::fs::read_to_string("/proc/mounts")
        .map(|contents| malformed_proc_mount_entries(&contents))
        .unwrap_or_default();
    k3s_availability_from(HostK3sProbe {
        is_linux,
        has_k3s,
        systemd_running,
        is_root,
        has_sudo,
        malformed_proc_mounts,
    })
}

/// Choose the local cluster provider when no context is targeted.
pub fn resolve_cluster_provider(
    explicit: Option<ClusterProvider>,
    env: &HostClusterEnv,
) -> (ClusterProvider, String) {
    if let Some(provider) = explicit {
        return (
            provider,
            format!("--cluster-provider {} was passed", provider.as_str()),
        );
    }
    if env.k3s.applicable {
        (ClusterProvider::K3s, env.k3s.reason.clone())
    } else if env.has_k3d {
        (
            ClusterProvider::K3d,
            format!("k3d is installed; {}", env.k3s.reason),
        )
    } else {
        (ClusterProvider::Kind, env.k3s.reason.clone())
    }
}

/// Refuse an explicit `--cluster-provider` the chosen context would make
/// meaningless: a current context is where the install goes, so no cluster is
/// created. The context an earlier run with the same flag created passes, so a
/// rerun still works. `kubeconfig` tells k3s's `default` context from the same
/// name in another file.
fn refuse_ignored_cluster_provider(
    provider: Option<ClusterProvider>,
    current: Option<&str>,
    kind_name: &str,
    kubeconfig: Option<&std::ffi::OsStr>,
) -> Result<()> {
    let (Some(provider), Some(current)) = (provider, current) else {
        return Ok(());
    };
    let own_context = current == provider.context_name(kind_name)
        && (provider != ClusterProvider::K3s || kubeconfig_targets_k3s(kubeconfig));
    if own_context {
        return Ok(());
    }
    let name = provider.as_str();
    let fix = format!(
        "To install there, drop --cluster-provider and pass --context {current}. To create a {name} cluster, run `kubectl config unset current-context` first"
    );
    Err(CliError::usage(format!(
        "--cluster-provider {name} has no effect: the current Kubernetes context is {current}, and quickstart installs there instead of creating a {name} cluster. {fix}"
    ))
    .with_fix(fix)
    .into())
}

/// Isolate `KUBECONFIG` to `/etc/rancher/k3s/k3s.yaml` so subsequent
/// `curie cluster`, `helm`, and `kubectl` calls target k3s's `default` context
/// and never pick up a `default` context defined in an ambient `KUBECONFIG`
/// or `~/.kube/config`.
pub(super) fn ensure_k3s_kubeconfig_in_env() {
    std::env::set_var("KUBECONFIG", K3S_KUBECONFIG_PATH);
}

/// Whether the kubeconfig list resolves to `/etc/rancher/k3s/k3s.yaml` first
/// (ignoring any `current-context` pin file prepended by `kube_context`).
fn kubeconfig_targets_k3s(kubeconfig: Option<&std::ffi::OsStr>) -> bool {
    let Some(raw) = kubeconfig.filter(|v| !v.is_empty()) else {
        return false;
    };
    let k3s_path = Path::new(K3S_KUBECONFIG_PATH);
    std::env::split_paths(raw)
        .find(|p| !crate::kube_context::is_pin_file(p))
        .is_some_and(|p| p == k3s_path)
}

/// Prefix a printed command with `KUBECONFIG=/etc/rancher/k3s/k3s.yaml ` when
/// the k3s provider is selected or the active `KUBECONFIG` targets the k3s
/// kubeconfig file, so pasting it in another shell cannot hit a different
/// `default` context.
pub(super) fn with_k3s_kubeconfig_prefix(
    command: &str,
    local_provider: Option<ClusterProvider>,
) -> String {
    if local_provider == Some(ClusterProvider::K3s)
        || kubeconfig_targets_k3s(std::env::var_os("KUBECONFIG").as_deref())
    {
        format!("KUBECONFIG={K3S_KUBECONFIG_PATH} {command}")
    } else {
        command.to_string()
    }
}

/// Prefix any `Rerun: ` command in `steps` with the k3s `KUBECONFIG` when
/// `local_provider` is k3s or the active `KUBECONFIG` targets k3s.
pub(super) fn prefix_k3s_rerun_steps(
    steps: &mut [String],
    local_provider: Option<ClusterProvider>,
) {
    for step in steps {
        if let Some(rest) = step.strip_prefix("Rerun: ") {
            *step = format!(
                "Rerun: {}",
                with_k3s_kubeconfig_prefix(rest, local_provider)
            );
        }
    }
}

fn is_local_cluster_create_action(action: &Action) -> bool {
    matches!(
        action,
        Action::External { program, args }
            if (program == "kind" && args.first().is_some_and(|arg| arg == "create"))
                || (program == "k3d" && args.first().is_some_and(|arg| arg == "cluster"))
                || program == "sh"
    )
}

fn external_step_label(program: &str, args: &[String]) -> &'static str {
    if program == "kind" && args.first().is_some_and(|arg| arg == "create") {
        "Creating kind cluster"
    } else if program == "k3d" && args.first().is_some_and(|arg| arg == "cluster") {
        "Creating k3d cluster"
    } else if program == "sh" {
        "Installing k3s cluster"
    } else {
        "Scaling CoreDNS"
    }
}

pub(super) fn creates_local_cluster(actions: &[Action]) -> bool {
    actions.iter().any(is_local_cluster_create_action)
}
pub const DEFAULT_MODEL: &str = "z-ai/glm-5.3-flash";
pub const ANTHROPIC_DEFAULT_MODEL: &str = "claude-sonnet-5-6";
pub const DEFAULT_DEADLINE_SECONDS: u32 = 10800;
/// The session ceiling for a Claude model on an Anthropic key. Runs of our own
/// factory use 9 to 193 million tokens, mostly cache reads, which is about 3 to
/// 21 USD at Claude Sonnet prices.
pub const DEFAULT_BUDGET_USD: f64 = 25.0;
/// The earlier quickstart default. A rerun reads it on an agent as a ceiling
/// nobody chose, and replaces it.
pub const LEGACY_BUDGET_USD: f64 = 5.0;
/// The session ceiling for a model that is not Claude. The agent SDK enforces
/// the ceiling on its own estimate, which prices such a model far above its
/// provider: a run that cost 0.34 USD reached 5 USD and stopped. Runs of our
/// own factory pass 100 million tokens, so the ceiling has to leave room for
/// them. The output token allowance, the execution deadline and the key's own
/// credit limit still bound a run.
pub const UNPRICED_MODEL_BUDGET_USD: f64 = 1000.0;
/// Per-run output token allowance for factory agents, the implementer and its
/// reviewers together (#4939). The generic platform default stays 100000; the
/// factory deploys with this larger one.
pub const DEFAULT_OUTPUT_TOKENS_PER_RUN: u64 = 500_000;
/// The earlier quickstart default, sized for the implementer alone. A rerun replaces it like [`LEGACY_BUDGET_USD`].
pub const LEGACY_OUTPUT_TOKENS_PER_RUN: u64 = 250_000;
pub const DEFAULT_AGENT: &str = "dark-factory";
pub const GVISOR_OFF_SET: &str = "security.gvisor.mode=off";
pub const POLL_INTAKE: &str = "poll";
/// Display model matching the dark-factory bundle's `progress/phases.json`.
/// The runner resolves the reviewers' `opus` alias from the credential and override.
pub const REVIEWER_MODEL: &str = "openai/gpt-6.2-sol";
/// The OpenRouter credit one factory run should have available (#3935).
pub const RUN_CREDIT_USD: f64 = 5.0;

#[derive(Debug, Clone)]
pub struct QuickstartOpts {
    pub repos: Vec<String>,
    pub app_id: Option<String>,
    pub private_key_file: Option<PathBuf>,
    pub context: Option<String>,
    pub namespace: String,
    pub release: String,
    pub org: Option<String>,
    pub kind_name: String,
    pub cluster_provider: Option<ClusterProvider>,
    pub local: bool,
    pub observability: bool,
    pub build: bool,
    pub model: Option<String>,
    pub execution_deadline_seconds: u32,
    /// `--execution-deadline` as the operator passed it. `--local` keeps the
    /// deadline an agent already has when this is None.
    pub execution_deadline_flag: Option<u32>,
    /// `--budget`. None selects the ceiling from the model ([`quickstart_budget`]).
    pub budget_usd: Option<f64>,
    /// `--output-tokens`. None keeps the agent's allowance, or sets
    /// [`DEFAULT_OUTPUT_TOKENS_PER_RUN`] on a new one.
    pub output_tokens: Option<u64>,
    /// The agent to deploy (`--agent`, default [`DEFAULT_AGENT`]).
    pub agent: String,
    /// The trigger label for this agent's GitHub bindings (`--label`).
    pub label: Option<String>,
    /// An operator bundle deployed as given (`--plugin-dir`).
    pub plugin_dir: Option<PathBuf>,
    pub chart: String,
    /// `--chart` was passed, so `chart` is the operator's and the deploy
    /// uses it too.
    pub chart_explicit: bool,
    /// The published full commit image tags to install (`--candidate`).
    pub candidate: Option<PublishedCandidate>,
    pub dry_run: bool,
    pub forge: ForgeFlags,
}

/// `--budget` and `--output-tokens` as the operator passed them, empty when the
/// quickstart chooses both.
pub fn limit_flags(budget: Option<f64>, output_tokens: Option<u64>) -> Vec<String> {
    let budget = budget.map(|usd| ("--budget", budget_display(usd)));
    let tokens = output_tokens.map(|tokens| ("--output-tokens", tokens.to_string()));
    budget
        .into_iter()
        .chain(tokens)
        .flat_map(|(flag, value)| [flag.to_string(), value])
        .collect()
}

/// A candidate whose seven published image tags were all resolved before
/// dispatch can fetch a chart. Constructed only by [`resolve_candidate`].
#[derive(Debug, Clone)]
pub struct PublishedCandidate {
    commit: String,
    runner: crate::examples::PublishedStockRunner,
}

pub async fn resolve_candidate(commit: &str) -> Result<PublishedCandidate> {
    let commit = parse_candidate_commit(commit).map_err(CliError::usage)?;
    let runner = github::resolve_candidate_runner(&commit).await?;
    Ok(PublishedCandidate { commit, runner })
}

const CANDIDATE_TAG_KEYS: [&str; 6] = [
    "api.image.tag",
    "dispatcher.image.tag",
    "mailAdapter.image.tag",
    "worker.image.tag",
    "ui.image.tag",
    "agentSandbox.runner.tag",
];

/// Clap validates this before dispatch can fetch a chart or contact a peer.
pub fn parse_candidate_commit(commit: &str) -> std::result::Result<String, String> {
    if commit.len() == 40
        && commit
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
    {
        Ok(commit.to_string())
    } else {
        Err("--candidate requires a full 40 character lowercase hex commit; only full commit tags are published".into())
    }
}

fn candidate_install_settings(commit: &str) -> Vec<String> {
    CANDIDATE_TAG_KEYS
        .iter()
        .flat_map(|key| {
            [
                format!("{key}=sha-{commit}"),
                format!("{}.digest=", key.trim_end_matches(".tag")),
            ]
        })
        .collect()
}

/// The factory intake a serving release records (#4362 decision 2), read from
/// the `factory.*` values `cluster factory` writes and `api.githubRepoAllowlist`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecordedIntake {
    pub app_id: String,
    /// The GitHub tracker label: the effective label of a binding with none.
    pub install_label: String,
    pub repo_allowlist: Vec<String>,
    /// The Secret and data key holding the App private key.
    pub pem_secret: String,
    pub pem_secret_key: String,
}

/// One agent's GitHub binding on the serving release, as the API lists it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AgentBinding {
    pub agent: String,
    pub repo: String,
    /// `None` is served by the install label.
    pub trigger_label: Option<String>,
}

/// The github entry of a `factory.codeHosts` or `factory.trackers` list.
fn github_entry<'a>(factory: &'a serde_json::Value, list: &str) -> Option<&'a serde_json::Value> {
    factory
        .get(list)?
        .as_array()?
        .iter()
        .find(|entry| entry.get("kind").and_then(|v| v.as_str()) == Some("github"))
}

fn non_empty_str(value: Option<&serde_json::Value>) -> Option<String> {
    match value? {
        serde_json::Value::String(text) if !text.is_empty() => Some(text.clone()),
        serde_json::Value::Number(number) => Some(number.to_string()),
        _ => None,
    }
}

/// The recorded factory intake in a release's user values, or `None` unless
/// all of it is there: `factory.enabled` true, a non-empty `factory.intake`, a
/// github tracker with a label, and a github code host whose credential names
/// the App id and its key Secret.
pub fn recorded_intake(values: &serde_json::Value) -> Option<RecordedIntake> {
    let factory = values.get("factory")?;
    if factory.get("enabled") != Some(&serde_json::Value::Bool(true)) {
        return None;
    }
    non_empty_str(factory.get("intake"))?;
    let install_label = non_empty_str(github_entry(factory, "trackers")?.get("label"))?;
    let credential = github_entry(factory, "codeHosts")?.get("credential")?;
    let app_id = non_empty_str(credential.get("appId"))?;
    let pem_secret = non_empty_str(credential.get("existingSecret"))?;
    let pem_secret_key = non_empty_str(credential.get("existingSecretKey"))
        .unwrap_or_else(|| crate::github_app::DEFAULT_APP_KEY_DATA_KEY.to_string());
    let repo_allowlist = values
        .pointer("/api/githubRepoAllowlist")
        .and_then(|v| v.as_array())
        .map(|list| {
            list.iter()
                .filter_map(|v| v.as_str().map(str::to_string))
                .collect()
        })
        .unwrap_or_default();
    Some(RecordedIntake {
        app_id,
        install_label,
        repo_allowlist,
        pem_secret,
        pem_secret_key,
    })
}

/// The code host the factory publishes to (`--code-host`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, clap::ValueEnum)]
pub enum CodeHostKind {
    #[default]
    Github,
    Gitlab,
    BitbucketCloud,
    BitbucketDc,
}

/// The tracker the factory takes issues from (`--tracker`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, clap::ValueEnum)]
pub enum TrackerKind {
    #[default]
    Github,
    Gitlab,
    JiraCloud,
    Linear,
}

/// A tracker reached through one configured binding rather than per
/// repository: an agent is bound to it with one `<surface>=<binding>`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BindingTracker {
    Jira,
    Linear,
}

impl BindingTracker {
    /// The `--tracker` this flag set selects, when it is binding scoped.
    pub fn of(tracker: TrackerKind) -> Option<Self> {
        match tracker {
            TrackerKind::JiraCloud => Some(Self::Jira),
            TrackerKind::Linear => Some(Self::Linear),
            TrackerKind::Github | TrackerKind::Gitlab => None,
        }
    }

    /// The agent surface kind that names a binding of this tracker.
    pub fn surface(self) -> &'static str {
        match self {
            Self::Jira => "jira",
            Self::Linear => "linear",
        }
    }

    /// The tracker's short name in messages.
    pub fn title(self) -> &'static str {
        match self {
            Self::Jira => "Jira",
            Self::Linear => "Linear",
        }
    }

    /// The credential `--token-file` holds.
    pub fn credential(self) -> &'static str {
        match self {
            Self::Jira => "Jira API token",
            Self::Linear => "Linear API key",
        }
    }

    /// The product name in plan lines.
    pub fn product(self) -> &'static str {
        match self {
            Self::Jira => "Jira Cloud",
            Self::Linear => "Linear",
        }
    }
}

/// The tracker binding an agent is bound through instead of one GitHub
/// surface per repository.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TrackerSurface {
    pub kind: BindingTracker,
    pub binding: String,
}

impl TrackerSurface {
    pub fn new(kind: BindingTracker, binding: impl Into<String>) -> Self {
        Self {
            kind,
            binding: binding.into(),
        }
    }

    /// `<surface>=<binding>`, as `cluster surfaces --add` takes it.
    pub fn spec(&self) -> String {
        format!("{}={}", self.kind.surface(), self.binding)
    }
}

/// The forge selection and the flags only a non-GitHub forge reads. GitHub
/// takes its URL and credential from the App (`--app-id`,
/// `--private-key-file`), so it refuses these.
#[derive(Debug, Clone, Default)]
pub struct ForgeFlags {
    pub code_host: CodeHostKind,
    pub tracker: TrackerKind,
    pub forge_url: Option<String>,
    pub token_file: Option<PathBuf>,
    pub ca_file: Option<PathBuf>,
    pub review_accounts: Vec<String>,
    /// The account a Jira token authenticates as (`--forge-username`).
    pub forge_username: Option<String>,
    /// Jira or Linear accounts allowed to start work (`--start-account`).
    pub start_accounts: Vec<String>,
    /// The Jira group allowed to start work (`--start-group`).
    pub start_group: Option<String>,
    /// The Jira URL beside a Bitbucket code host (`--tracker-url`), whose
    /// URL is `--forge-url`.
    pub tracker_url: Option<String>,
    /// The Jira token file beside a Bitbucket code host
    /// (`--tracker-token-file`), whose token is `--token-file`.
    pub tracker_token_file: Option<PathBuf>,
}

/// One port of a forge egress entry, as the chart's `egress[].ports` reads it.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct EgressPort {
    pub protocol: &'static str,
    pub port: u16,
}

/// One `factory.codeHosts[]` / `factory.trackers[]` `egress` entry (#4397).
/// `host` records the hostname a route was resolved from; the chart ignores it.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct EgressEntry {
    pub cidr: String,
    pub ports: Vec<EgressPort>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub host: Option<String>,
}

/// The egress entries for one forge `target` on TCP `ports`. An IP or CIDR
/// passes through (an IP as a host route). A hostname is resolved here, on
/// the operator's machine, by `resolve` to one host route per address with
/// the hostname recorded; a name that resolves to nothing is refused.
pub fn forge_egress_entries(
    target: &str,
    ports: &[u16],
    resolve: impl Fn(&str) -> Result<Vec<std::net::IpAddr>>,
) -> Result<Vec<EgressEntry>> {
    use std::net::IpAddr;
    let ports: Vec<EgressPort> = ports
        .iter()
        .map(|&port| EgressPort {
            protocol: "TCP",
            port,
        })
        .collect();
    let host_route = |ip: IpAddr| match ip {
        IpAddr::V4(_) => format!("{ip}/32"),
        IpAddr::V6(_) => format!("{ip}/128"),
    };
    let entry = |cidr: String, host: Option<String>| EgressEntry {
        cidr,
        ports: ports.clone(),
        host,
    };
    if let Ok(ip) = target.parse::<IpAddr>() {
        return Ok(vec![entry(host_route(ip), None)]);
    }
    if let Some((addr, prefix)) = target.split_once('/') {
        let ip: IpAddr = addr.parse().map_err(|_| {
            CliError::usage(format!(
                "forge egress {target:?} is not an IP, CIDR or hostname"
            ))
        })?;
        let max = if ip.is_ipv4() { 32 } else { 128 };
        match prefix.parse::<u8>() {
            Ok(bits) if bits <= max => return Ok(vec![entry(format!("{ip}/{bits}"), None)]),
            _ => {
                return Err(CliError::usage(format!(
                    "forge egress {target:?} has an invalid prefix length"
                ))
                .into())
            }
        }
    }
    let mut addresses = resolve(target).map_err(|error| {
        CliError::failure(format!("could not resolve forge host {target}: {error:#}"))
    })?;
    let mut seen = std::collections::HashSet::new();
    addresses.retain(|ip| seen.insert(*ip));
    if addresses.is_empty() {
        return Err(CliError::failure(format!(
            "forge host {target} resolved to no address, so no egress can be written for it"
        ))
        .with_fix("pass the host's IP or CIDR instead, or fix its DNS")
        .into());
    }
    Ok(addresses
        .into_iter()
        .map(|ip| entry(host_route(ip), Some(target.to_string())))
        .collect())
}

/// The addresses `host` resolves to on the operator's machine, for
/// [`forge_egress_entries`].
pub(super) fn resolve_host(host: &str) -> Result<Vec<std::net::IpAddr>> {
    use std::net::ToSocketAddrs;
    Ok((host, 0).to_socket_addrs()?.map(|addr| addr.ip()).collect())
}

/// Reads the access token from `token_file`, trimmed. The value is never
/// put into an error.
pub(super) fn read_token(token_file: &Path) -> Result<String> {
    let raw = std::fs::read_to_string(token_file).map_err(|error| {
        CliError::failure(format!(
            "could not read the token file {}: {error}",
            token_file.display()
        ))
    })?;
    let token = raw.trim();
    if token.is_empty() {
        return Err(
            CliError::usage(format!("the token file {} is empty", token_file.display())).into(),
        );
    }
    Ok(token.to_string())
}

/// A client with the forge probes' 5 second connect and 15 second request
/// timeouts, trusting `ca_file` when given.
pub(super) fn http_client(ca_file: Option<&Path>) -> Result<reqwest::Client> {
    let mut builder = reqwest::Client::builder()
        .connect_timeout(std::time::Duration::from_secs(5))
        .timeout(std::time::Duration::from_secs(15));
    if let Some(ca_file) = ca_file {
        let pem = std::fs::read(ca_file).map_err(|error| {
            CliError::failure(format!(
                "could not read --ca-file {}: {error}",
                ca_file.display()
            ))
        })?;
        let certificate = reqwest::Certificate::from_pem(&pem).map_err(|error| {
            CliError::usage(format!(
                "--ca-file {} is not a PEM certificate: {error}",
                ca_file.display()
            ))
        })?;
        builder = builder.add_root_certificate(certificate);
    }
    builder.build().map_err(|error| {
        CliError::failure(format!("could not build an HTTP client: {error}")).into()
    })
}

/// Refuses `--candidate` on a non-GitHub code host. Pure, so it runs before
/// the candidate's published images are resolved: the GitHub path installs
/// those images, while a GitLab or Bitbucket quickstart binds the release's own.
pub fn check_candidate_forge(forge: &ForgeFlags, candidate: Option<&str>) -> Result<()> {
    if candidate.is_some() && forge.code_host != CodeHostKind::Github {
        let kind = clap::ValueEnum::to_possible_value(&forge.code_host)
            .map(|value| value.get_name().to_string())
            .unwrap_or_default();
        return Err(CliError::usage(format!(
            "--candidate installs published images through the GitHub quickstart; --code-host {kind} binds the release's own images"
        ))
        .with_fix("drop --candidate, or install the candidate with `curie cluster up` before the quickstart")
        .into());
    }
    Ok(())
}

/// Refuses a forge selection this build cannot run. Pure: it reads no file,
/// network, or cluster, so the caller runs it before resolving the chart.
/// GitHub refuses the non-GitHub flags; any other kind is routed to its module.
pub fn select_forge(forge: &ForgeFlags) -> Result<()> {
    match (forge.code_host, forge.tracker) {
        (CodeHostKind::Github, TrackerKind::Linear) => linear::check(forge),
        (code_host, TrackerKind::Linear) => Err(linear::pairing_refusal(code_host)),
        (CodeHostKind::Github, TrackerKind::Github) => {
            let shared = [
                ("--forge-url", forge.forge_url.is_some()),
                ("--token-file", forge.token_file.is_some()),
                ("--ca-file", forge.ca_file.is_some()),
                ("--review-account", !forge.review_accounts.is_empty()),
                ("--forge-username", forge.forge_username.is_some()),
                ("--start-account", !forge.start_accounts.is_empty()),
                ("--start-group", forge.start_group.is_some()),
                ("--tracker-url", forge.tracker_url.is_some()),
                ("--tracker-token-file", forge.tracker_token_file.is_some()),
            ];
            match shared.iter().find(|(_, set)| *set) {
                Some((flag, _)) => Err(CliError::usage(format!(
                    "{flag} applies only to a non-github --code-host or --tracker; GitHub uses the App from --app-id and --private-key-file"
                ))
                .with_fix(format!("remove {flag}, or pass the --code-host or --tracker it is for"))
                .into()),
                None => Ok(()),
            }
        }
        // GitLab pairs only with itself, on either side.
        (CodeHostKind::Gitlab, _) | (CodeHostKind::Github, TrackerKind::Gitlab) => {
            gitlab::check(forge)
        }
        // Bitbucket pairs only with Jira Cloud; each module refuses the rest.
        (CodeHostKind::BitbucketCloud, _) => bitbucket_cloud::check(forge),
        (CodeHostKind::BitbucketDc, _) => bitbucket_dc::check(forge),
        (CodeHostKind::Github, TrackerKind::JiraCloud) => jira_cloud::check(forge),
    }
}

#[derive(Debug, Clone)]
pub struct PlanInput {
    pub repos: Vec<String>,
    pub app_id: Option<String>,
    pub private_key_file: Option<String>,
    pub explicit_context: Option<String>,
    pub current_context: Option<String>,
    pub kind_name: String,
    pub cluster_provider: Option<ClusterProvider>,
    pub host_env: HostClusterEnv,
    pub existing_kind_clusters: Vec<String>,
    pub existing_k3d_clusters: Vec<String>,
    pub namespace: String,
    pub release: String,
    pub model: String,
    pub org: Option<String>,
    pub execution_deadline_seconds: u32,
    pub budget_usd: f64,
    pub output_tokens: u64,
    /// The limits the operator passed ([`limit_flags`]).
    pub limit_flags: Vec<String>,
    pub chart: String,
    pub credential_in_env: bool,
    pub release_has_real_model: bool,
    /// `--chart` was passed; `cluster deploy` then gets it as well.
    pub chart_explicit: bool,
    pub interactive: bool,
    /// What the plan knows about the release `cluster up` would install.
    pub release_read: ReleaseRead,
    /// The agent to deploy.
    pub agent: String,
    /// The trigger label for this agent's bindings; `None` is the install label.
    pub label: Option<String>,
    /// An operator bundle deployed as given; `None` renders the published one.
    pub plugin_dir: Option<PathBuf>,
    /// `--model` was passed, which the add agent path refuses.
    pub model_explicit: bool,
    /// The factory intake the serving release records, if any.
    pub recorded: Option<RecordedIntake>,
    /// The GitHub bindings the serving release holds, read once.
    pub bindings: Vec<AgentBinding>,
    /// The operator bundle's locked runner image; `None` is the platform runner.
    pub runner_image: Option<String>,
    /// The Jira or Linear tracker this agent is bound through (`--tracker
    /// jira-cloud` or `--tracker linear`); `None` binds each repository's
    /// GitHub surface.
    pub tracker: Option<TrackerPlan>,
}

/// What the plan knows about the release `cluster up` would install (#4626).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReleaseRead {
    /// The release was read and already runs the target chart and values.
    AtTarget,
    /// The release was read and differs, or nothing is targeted yet.
    NotAtTarget,
    /// `--dry-run` did not read the release. `recorded_model_kept`: no
    /// `--model` and no explicit credential, so a release recording a real
    /// model keeps that model instead of the planned one.
    Unread { recorded_model_kept: bool },
}

/// Whether the plan runs `cluster up` (#4626).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ClusterUpStep {
    /// The add agent path runs no `cluster up`.
    NotPlanned,
    /// The release is already at the target, so `cluster up` is left out.
    Skipped,
    /// `cluster up` runs.
    Run,
    /// `--dry-run` did not read the release: a live run skips `cluster up`
    /// when the release is at the target and runs it otherwise.
    UnlessAtTarget { recorded_model_kept: bool },
}

/// Which run this is (#4362 decision 2).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum QuickstartPath {
    /// No App flags and no recorded intake: print the App registration link.
    Register,
    /// App flags passed: install, intake, and deploy the agent.
    Install,
    /// No App flags on a release that records intake: add the agent to it.
    AddAgent,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CredentialDecision {
    /// Use the key already in the environment. Do not prompt.
    UseEnv,
    /// The release already runs a real model. Do not prompt.
    PreserveRecorded,
    /// Ask once, immediately before `cluster up`.
    PromptOnce,
    /// No key, no recorded model, and no terminal.
    RefuseNonInteractive,
    /// The add agent path runs no `cluster up`, so it needs no key.
    NotNeeded,
}

#[derive(Debug, Clone)]
pub enum Action {
    External {
        program: String,
        args: Vec<String>,
    },
    Cluster {
        args: Vec<String>,
    },
    Register {
        org: Option<String>,
        repos: Vec<String>,
        context: String,
        namespace: String,
        release: String,
        model: String,
        /// `--agent`, `--label`, and `--plugin-dir` when not their defaults.
        rerun_flags: Vec<String>,
    },
    Intake(Box<FactoryIntakeOpts>),
    /// Apply the tracker token Secret and write the Jira or Linear tracker
    /// and binding.
    Tracker(Box<TrackerPlan>),
    /// Enroll an added agent for forge egress (`bind_forge_egress`).
    ForgeEgress {
        agent: String,
    },
    /// Configure the selected agent's factory runner environment.
    RunnerEnv {
        agent: String,
    },
    /// Create the trigger label on each repository that lacks it.
    TriggerLabel {
        label: String,
        repos: Vec<String>,
    },
    Deploy {
        context: String,
        namespace: String,
        release: String,
        repos: Vec<String>,
        deadline_seconds: u32,
        budget_usd: f64,
        output_tokens: u64,
        limit_flags: Vec<String>,
        agent: String,
        label: Option<String>,
        /// The operator bundle; `None` renders the published dark factory.
        bundle: Option<PathBuf>,
        /// The operator bundle's locked runner image; `None` is the platform runner.
        runner_image: Option<String>,
        /// Repositories this agent already holds under the requested effective
        /// label. Their `surfaces --add` is skipped so a rerun is idempotent.
        bound: Vec<String>,
        /// The Jira or Linear binding the agent is bound through instead of
        /// one GitHub surface per repository.
        tracker_binding: Option<TrackerSurface>,
        /// The operator's `--chart`, passed on to `cluster deploy`; `None`
        /// lets it resolve its default chart.
        chart: Option<String>,
    },
}

#[derive(Debug, Clone)]
pub struct Planned {
    pub context: String,
    /// Why `context` was selected. `--dry-run` prints this before any step.
    pub context_reason: String,
    pub kind_cluster: Option<String>,
    /// Set when no kube context was targeted and a local provider was selected.
    pub local_provider: Option<ClusterProvider>,
    pub credential: CredentialDecision,
    pub actions: Vec<Action>,
    /// Whether the plan runs `cluster up`.
    pub cluster_up: ClusterUpStep,
    pub path: QuickstartPath,
    pub agent: String,
    pub release: String,
    /// The release's namespace, named by the conditional `cluster up` lines.
    pub namespace: String,
}

#[derive(Debug)]
pub enum QuickstartOutput {
    DryRun(DryRunPlan),
    Registration {
        context: String,
        url: String,
        steps: Vec<String>,
        kind_cluster: Option<String>,
    },
    Ready {
        context: String,
        repo: String,
        intake: String,
        app_id: String,
        slug: String,
        mention: String,
        mention_inferred: bool,
        repos: Vec<String>,
        label: String,
        label_inferred: bool,
        /// `None` when the agent runs the platform runner.
        runner_image: Option<String>,
        agent: String,
        /// The agent's own binding label; `None` when the install label serves it.
        trigger_label: Option<String>,
        /// The label that starts this agent's work.
        effective_label: String,
        deadline_seconds: u32,
        budget_usd: f64,
        output_tokens: u64,
        /// OpenRouter credit left to the model credential, when it was read.
        credit_remaining_usd: Option<f64>,
    },
    /// An agent added to a release that already records factory intake.
    AgentAdded {
        context: String,
        agent: String,
        repos: Vec<String>,
        trigger_label: Option<String>,
        effective_label: String,
        /// `published`, or the operator bundle directory.
        bundle: String,
        /// `None` when the agent runs the platform runner.
        runner_image: Option<String>,
        deadline_seconds: u32,
        budget_usd: f64,
        output_tokens: u64,
        credit_remaining_usd: Option<f64>,
    },
}

impl QuickstartOutput {
    /// The closing `cluster access` line for a finished install, printed by the
    /// caller after the result is emitted: it needs the release's namespace and
    /// name, which the result does not carry.
    pub fn console_access_hint(&self, namespace: &str, release: &str) -> Option<String> {
        match self {
            Self::Ready { context, .. } | Self::AgentAdded { context, .. } => {
                Some(console_access_hint(context, namespace, release))
            }
            _ => None,
        }
    }
}

impl crate::ui::CliOutput for QuickstartOutput {
    fn to_json(&self) -> serde_json::Value {
        match self {
            Self::DryRun(plan) => plan.to_json(),
            Self::Registration {
                context,
                url,
                steps,
                kind_cluster,
            } => serde_json::json!({
                "phase": "register",
                "context": context,
                "kind_cluster": kind_cluster,
                "github_app_registration_url": url,
                "steps": steps,
            }),
            Self::Ready {
                context,
                repo,
                intake,
                app_id,
                slug,
                mention,
                mention_inferred,
                repos,
                label,
                label_inferred,
                runner_image,
                agent,
                trigger_label,
                effective_label,
                deadline_seconds,
                budget_usd,
                output_tokens,
                credit_remaining_usd,
            } => serde_json::json!({
                "phase": "ready",
                "context": context,
                "repo": repo,
                "intake": intake,
                "github_app": {
                    "app_id": app_id,
                    "slug": slug,
                    "mention": mention,
                    "mention_inferred": mention_inferred,
                    "repos": repos,
                    "label": label,
                    "label_inferred": label_inferred,
                },
                "runner_image": runner_image,
                "agent": agent,
                "trigger_label": trigger_label,
                "effective_label": effective_label,
                "execution_deadline_seconds": deadline_seconds,
                "budget_usd": budget_usd,
                "output_tokens_per_run": output_tokens,
                "reviewer_model": REVIEWER_MODEL,
                "run_credit_usd": RUN_CREDIT_USD,
                "credit_remaining_usd": credit_remaining_usd,
            }),
            Self::AgentAdded {
                context,
                agent,
                repos,
                trigger_label,
                effective_label,
                bundle,
                runner_image,
                deadline_seconds,
                budget_usd,
                output_tokens,
                credit_remaining_usd,
            } => serde_json::json!({
                "phase": "agent_added",
                "context": context,
                "agent": agent,
                "repos": repos,
                "trigger_label": trigger_label,
                "effective_label": effective_label,
                "bundle": bundle,
                "runner_image": runner_image,
                "execution_deadline_seconds": deadline_seconds,
                "budget_usd": budget_usd,
                "output_tokens_per_run": output_tokens,
                "credit_remaining_usd": credit_remaining_usd,
            }),
        }
    }

    fn render(&self, ui: &crate::ui::Ui) {
        match self {
            Self::DryRun(plan) => plan.render(ui),
            Self::Registration { url, steps, .. } => {
                ui.payload("No App id was passed. Register the factory App, then rerun:");
                ui.payload_plain(url);
                for (index, step) in steps.iter().enumerate() {
                    ui.payload_plain(&format!("{}. {step}", index + 1));
                }
            }
            Self::Ready {
                context,
                repo,
                intake,
                slug,
                mention,
                mention_inferred,
                repos,
                label,
                label_inferred,
                runner_image,
                agent,
                effective_label,
                deadline_seconds,
                budget_usd,
                output_tokens,
                credit_remaining_usd,
                ..
            } => {
                let mention_note = if *mention_inferred {
                    "the factory default"
                } else {
                    "set explicitly"
                };
                let label_note = if *label_inferred {
                    "inferred"
                } else {
                    "set explicitly"
                };
                ui.payload(&format!(
                    "Factory quickstart ready on context {context} for {repo}."
                ));
                ui.payload(&format!(
                    "Intake {intake}. App {slug}. Mention {mention} ({mention_note}). Label {label} ({label_note}). Allowlist {}.",
                    repos.join(", ")
                ));
                ui.payload(&format!(
                    "Deployed {agent} from {}. Label {effective_label} starts its work. Execution deadline {deadline_seconds}s. Publication auto. Budget {budget_usd} USD. Output allowance {output_tokens} tokens per run.",
                    runner_source(runner_image.as_deref())
                ));
                // Worded apart from the pre-deploy low-credit warning.
                let credit_left = credit_remaining_usd
                    .map(|left| format!(" The key has {left:.2} USD left."))
                    .unwrap_or_default();
                ui.payload(&format!(
                    "Reviewers run {REVIEWER_MODEL}. Plan on {} USD of OpenRouter credit per run.{credit_left}",
                    budget_display(RUN_CREDIT_USD)
                ));
            }
            Self::AgentAdded {
                context,
                agent,
                repos,
                effective_label,
                bundle,
                runner_image,
                deadline_seconds,
                budget_usd,
                output_tokens,
                credit_remaining_usd,
                ..
            } => {
                ui.payload(&format!(
                    "Added {agent} to the factory install on context {context} for {}.",
                    repos.join(", ")
                ));
                ui.payload(&format!(
                    "Label {effective_label} starts its work. Bundle {bundle} on {}. Execution deadline {deadline_seconds}s. Publication auto. Budget {budget_usd} USD. Output allowance {output_tokens} tokens per run.",
                    runner_source(runner_image.as_deref())
                ));
                if let Some(left) = credit_remaining_usd {
                    ui.payload(&format!(
                        "The model key has {left:.2} USD of OpenRouter credit left."
                    ));
                }
            }
        }
    }
}

/// "image X" or "the platform runner", for the human output.
fn runner_source(image: Option<&str>) -> String {
    match image {
        Some(image) => image.to_string(),
        None => "the platform runner".to_string(),
    }
}

pub fn validate_repo(repo: &str) -> Result<()> {
    let Some((owner, name)) = repo.split_once('/') else {
        return Err(
            CliError::usage(format!("--repo {repo:?} is not owner/name"))
                .with_fix("pass the GitHub repository as owner/name, for example acme/widgets")
                .into(),
        );
    };
    let ok = |part: &str| {
        !part.is_empty()
            && !part.contains('/')
            && part
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_' || c == '.')
    };
    if !ok(owner) || !ok(name) {
        return Err(
            CliError::usage(format!("--repo {repo:?} is not owner/name"))
                .with_fix("pass the GitHub repository as owner/name, for example acme/widgets")
                .into(),
        );
    }
    Ok(())
}

/// Validates the quickstart repository list: at least one entry, each
/// owner/name, and no repository named twice (GitHub names are case
/// insensitive).
pub fn validate_repos(repos: &[String]) -> Result<()> {
    if repos.is_empty() {
        return Err(CliError::usage("--repo names no repository")
            .with_fix("pass the GitHub repositories as owner/name, for example --repo acme/widgets")
            .into());
    }
    let mut seen: Vec<String> = Vec::with_capacity(repos.len());
    for repo in repos {
        validate_repo(repo)?;
        let key = repo.to_ascii_lowercase();
        if seen.contains(&key) {
            return Err(
                CliError::usage(format!("--repo names {repo:?} more than once"))
                    .with_fix("list each GitHub repository once in --repo")
                    .into(),
            );
        }
        seen.push(key);
    }
    Ok(())
}

/// "a/x", "a/x and b/y", "a/x, b/y and c/z".
fn repos_prose(repos: &[String]) -> String {
    match repos {
        [] => String::new(),
        [only] => only.clone(),
        [head @ .., last] => format!("{} and {last}", head.join(", ")),
    }
}

pub fn validate_model_credential(key: &str) -> Result<()> {
    if ["sk-or-", "sk-ant-"]
        .iter()
        .any(|prefix| key.starts_with(*prefix) && key.len() > prefix.len())
    {
        return Ok(());
    }
    Err(
        CliError::usage("the model credential is not an Anthropic or OpenRouter credential")
            .with_fix("set CURIE_CREDENTIALS to an Anthropic API key starting with sk-ant- or an OpenRouter key starting with sk-or-")
            .into(),
    )
}

/// Preserve an explicit model, otherwise select the effective credential's default.
pub fn quickstart_model(model: Option<&str>, credential: Option<&str>) -> String {
    model
        .unwrap_or_else(|| {
            if credential.is_some_and(|key| key.starts_with("sk-ant-")) {
                ANTHROPIC_DEFAULT_MODEL
            } else {
                DEFAULT_MODEL
            }
        })
        .to_string()
}

/// Preserve an explicit `--budget`, otherwise select the session ceiling that
/// fits `model`, the one the deployed agent runs. An id with a `/` is an
/// OpenRouter one, and there the reviewers run [`REVIEWER_MODEL`], which the
/// SDK prices too high as well.
pub fn quickstart_budget(budget: Option<f64>, model: &str) -> f64 {
    let claude = ["claude", "sonnet", "opus", "haiku", "fable"]
        .iter()
        .any(|name| model.to_ascii_lowercase().contains(name));
    budget.unwrap_or(if claude && !model.contains('/') {
        DEFAULT_BUDGET_USD
    } else {
        UNPRICED_MODEL_BUDGET_USD
    })
}

/// The ceiling to write for the agent being deployed. Without `--budget`, a
/// ceiling somebody set on it stays, and its own model override decides before
/// the release's model. [`LEGACY_BUDGET_USD`] counts as unset.
fn deploy_budget(budget: Option<f64>, planned: f64, held: &HeldAgent) -> f64 {
    if let Some(budget) = budget {
        return budget;
    }
    match held.max_usd {
        Some(limit) if limit != LEGACY_BUDGET_USD => limit,
        _ => held
            .agent
            .model
            .as_deref()
            .map_or(planned, |model| quickstart_budget(None, model)),
    }
}

/// The output token allowance to write. Without `--output-tokens`, one somebody
/// set on the agent stays. [`LEGACY_OUTPUT_TOKENS_PER_RUN`] counts as unset.
fn deploy_output_tokens(output_tokens: Option<u64>, held: &HeldAgent) -> u64 {
    output_tokens
        .or(held
            .max_output_tokens
            .filter(|held| *held != LEGACY_OUTPUT_TOKENS_PER_RUN))
        .unwrap_or(DEFAULT_OUTPUT_TOKENS_PER_RUN)
}

/// The plan line for the limits that were not passed. A plan doesn't read the
/// agent, so its budget command shows the defaults, which an agent with limits
/// of its own does not get. `None` when both were passed.
fn kept_limits_line(limit_flags: &[String]) -> Option<String> {
    let (flags, kept): (Vec<&str>, Vec<String>) = [
        (
            "--budget",
            format!("its USD limit, unless that is the old default {LEGACY_BUDGET_USD}"),
        ),
        (
            "--output-tokens",
            format!(
                "its output token limit, unless that is the old default {LEGACY_OUTPUT_TOKENS_PER_RUN}"
            ),
        ),
    ]
    .into_iter()
    .filter(|(flag, _)| !limit_flags.iter().any(|passed| passed == flag))
    .unzip();
    if flags.is_empty() {
        return None;
    }
    Some(format!(
        "without {}, an agent that already exists keeps {}",
        flags.join(" and "),
        kept.join(", and ")
    ))
}

/// The model a release records, when it records one.
pub(super) fn recorded_model(values: &serde_json::Value) -> Option<&str> {
    values
        .pointer("/agentSandbox/runner/model")
        .and_then(|value| value.as_str())
        .filter(|value| !value.is_empty())
}

pub fn credential_decision(
    credential_in_env: bool,
    release_has_real_model: bool,
    interactive: bool,
) -> CredentialDecision {
    if credential_in_env {
        CredentialDecision::UseEnv
    } else if release_has_real_model {
        CredentialDecision::PreserveRecorded
    } else if interactive {
        CredentialDecision::PromptOnce
    } else {
        CredentialDecision::RefuseNonInteractive
    }
}

pub fn kind_context_name(kind_name: &str) -> String {
    format!("kind-{kind_name}")
}

/// Kind writes kubeconfig contexts as `kind-<cluster>`. The same prefix selects
/// the gVisor-off path.
fn is_kind_context(name: &str) -> bool {
    name.starts_with("kind-")
}

/// k3d writes kubeconfig contexts as `k3d-<cluster>`.
fn is_k3d_context(name: &str) -> bool {
    name.starts_with("k3d-")
}

/// How to reach the Console and Langfuse of the release quickstart installs
/// or confirms. It makes no claim about the release's service type: a release
/// that already matched the target is not reinstalled and keeps what it
/// recorded, and `cluster access` forwards both service types. The values are
/// shell-quoted because a kubeconfig context is any name, not only `kind-*`.
fn console_access_hint(context: &str, namespace: &str, release: &str) -> String {
    use crate::ops::shell_quote;
    let mut command = format!("curie cluster access --context {}", shell_quote(context));
    for (flag, value) in [("--namespace", namespace), ("--release", release)] {
        if value != "curie" {
            command.push_str(&format!(" {flag} {}", shell_quote(value)));
        }
    }
    let command = with_k3s_kubeconfig_prefix(&command, None);
    format!(
        "To open the Console and Langfuse on localhost, run `{command}`. It forwards them while it runs."
    )
}

/// Confirm before installing onto any ambient `current-context` cluster
/// (including `kind-*` contexts) unless `--context` was explicitly passed.
pub(super) fn unconfirmed_existing_context<'a>(
    explicit: Option<&'a str>,
    current: Option<&'a str>,
) -> Option<&'a str> {
    match (explicit, current) {
        (None, Some(name)) => Some(name),
        _ => None,
    }
}

fn is_affirmative(line: &str) -> bool {
    matches!(line.trim(), "y" | "Y" | "yes" | "Yes")
}

fn read_confirmation_line(prompt: &str) -> Result<String> {
    eprint!("{prompt}");
    let _ = std::io::stderr().flush();
    let mut line = String::new();
    std::io::stdin()
        .read_line(&mut line)
        .map_err(|err| CliError::failure(format!("reading confirmation from stdin: {err}")))?;
    Ok(line)
}

fn unconfirmed_context_error(name: &str) -> anyhow::Error {
    CliError::usage(format!(
        "refusing to install into existing Kubernetes context {name} without confirmation because stdin is not a terminal. Pass --context {name} to proceed"
    ))
    .with_fix(format!("rerun with --context {name}"))
    .into()
}

fn context_confirmation_line(name: &str, line: &str) -> Result<()> {
    if is_affirmative(line) {
        return Ok(());
    }
    Err(CliError::usage(format!(
        "refusing to install into Kubernetes context {name} without confirmation. Pass --context {name} to proceed"
    ))
    .with_fix(format!("rerun with --context {name}"))
    .into())
}

pub(super) fn confirm_existing_context(name: &str, interactive: bool) -> Result<()> {
    if !interactive {
        return Err(unconfirmed_context_error(name));
    }
    let line = read_confirmation_line(&format!(
        "Existing Kubernetes context {name} is active. Install Curie into it? [y/N] "
    ))?;
    context_confirmation_line(name, &line)
}

fn provider_confirmation_line(provider: ClusterProvider, line: &str) -> Result<()> {
    if is_affirmative(line) {
        return Ok(());
    }
    let name = provider.as_str();
    Err(CliError::usage(format!(
        "refusing to create a local {name} cluster without confirmation. Pass --cluster-provider {name} to proceed"
    ))
    .with_fix(format!("rerun with --cluster-provider {name}"))
    .into())
}

fn confirm_cluster_provider(
    provider: ClusterProvider,
    reason: &str,
    command: &str,
    interactive: bool,
) -> Result<()> {
    let name = provider.as_str();
    if !interactive {
        return Err(CliError::usage(
            "no Kubernetes context is set and this is not an interactive run; pass --cluster-provider to proceed"
        )
        .with_fix(format!("rerun with --cluster-provider {name}"))
        .into());
    }
    eprintln!("No Kubernetes context is set. Selected local cluster provider: {name} ({reason}).");
    eprintln!("Command: {command}");
    let line = read_confirmation_line(&format!(
        "Proceed with creating this {name} cluster? [y/N] "
    ))?;
    provider_confirmation_line(provider, &line)
}

fn context_reason(
    explicit: Option<&str>,
    current: Option<&str>,
    context: &str,
    create_local: bool,
    cluster_name: &str,
    provider: Option<(ClusterProvider, &str)>,
) -> String {
    if explicit.is_some() {
        format!("Kubernetes context: {context} because --context was passed")
    } else if let Some(name) = current {
        if is_kind_context(name) {
            format!(
                "Kubernetes context: {context} because the current context is a kind context; a terminal must confirm before install, and a non-terminal run stops until --context {context} is passed"
            )
        } else {
            format!(
                "Kubernetes context: {context} because it is the current context and it is not a kind context; a terminal must confirm before install, and a non-terminal run stops until --context {context} is passed"
            )
        }
    } else if let Some((ClusterProvider::K3s, reason)) = provider {
        format!(
            "Kubernetes context: {context} because no current context is set, so k3s is selected ({reason})"
        )
    } else if let Some((ClusterProvider::K3d, reason)) = provider {
        if create_local {
            format!(
                "Kubernetes context: {context} because no current context is set, so k3d is selected ({reason})"
            )
        } else {
            format!(
                "Kubernetes context: {context} because no current context is set and k3d cluster {cluster_name} already exists"
            )
        }
    } else if create_local {
        let extra = provider
            .map(|(_, reason)| format!(" ({reason})"))
            .unwrap_or_default();
        format!(
            "Kubernetes context: {context} because no current context is set, so kind cluster {cluster_name} is created{extra}"
        )
    } else {
        format!(
            "Kubernetes context: {context} because no current context is set and kind cluster {cluster_name} already exists"
        )
    }
}

/// Where the published bundle renders for `agent`. The default agent's path
/// is the one every earlier quickstart used.
pub fn bundle_dir(namespace: &str, release: &str, agent: &str) -> PathBuf {
    std::env::temp_dir()
        .join(format!("curie-factory-quickstart-{namespace}-{release}"))
        .join(agent)
}

/// Decision 5.1 and 5.2 of #4362: the agent is a valid per-agent resource
/// name and the label passes the `surfaces --label` rule.
pub fn validate_agent_flags(agent: &str, label: Option<&str>) -> Result<()> {
    crate::cluster_secrets::validate_agent_resource_name(agent).map_err(|error| {
        anyhow::Error::from(
            CliError::usage(format!("--agent {agent:?} is refused: {error:#}")).with_fix(
                "pass a lowercase DNS label of at most 40 characters other than self, for example --agent dark-factory-fast",
            ),
        )
    })?;
    if let Some(label) = label {
        crate::commands::valid_trigger_label(label)?;
    }
    Ok(())
}

/// `--model` and `--org` configure the install, so the add agent path refuses
/// them (#4362 decision 3).
pub fn refuse_install_flags(model_explicit: bool, org: Option<&str>) -> Result<()> {
    if model_explicit {
        return Err(CliError::usage(
            "--model configures the install, not an added agent, and this release already records factory intake; change the install's model with `curie cluster up --model <MODEL>`",
        )
        .with_fix("drop --model and rerun")
        .into());
    }
    if org.is_some() {
        return Err(CliError::usage(
            "--org picks where the factory App is registered, and this release already records an App; manage it with `curie cluster github-app`",
        )
        .with_fix("drop --org and rerun")
        .into());
    }
    Ok(())
}

/// True when an allowlist entry admits `repo`: the same name, or `owner/*`.
fn allowlist_admits(allowlist: &[String], repo: &str) -> bool {
    let owner = repo.split_once('/').map(|(owner, _)| owner);
    allowlist.iter().any(|entry| {
        entry.eq_ignore_ascii_case(repo)
            || entry
                .strip_suffix("/*")
                .is_some_and(|wild| owner.is_some_and(|owner| owner.eq_ignore_ascii_case(wild)))
    })
}

/// Decision 5.4: every repository is admitted by the recorded allowlist.
fn check_recorded_allowlist(input: &PlanInput, recorded: &RecordedIntake) -> Result<()> {
    let missing: Vec<&String> = input
        .repos
        .iter()
        .filter(|repo| !allowlist_admits(&recorded.repo_allowlist, repo))
        .collect();
    if missing.is_empty() {
        return Ok(());
    }
    let mut entries = recorded.repo_allowlist.clone();
    entries.extend(missing.iter().map(|repo| repo.to_string()));
    let missing: Vec<String> = missing.into_iter().cloned().collect();
    Err(CliError::usage(format!(
        "the factory install on release {} does not admit {}; widen its allowlist with `curie cluster factory --repo {}`, then rerun",
        input.release,
        repos_prose(&missing),
        entries.join(",")
    ))
    .with_fix(format!(
        "run curie cluster factory --repo {} and rerun",
        entries.join(",")
    ))
    .into())
}

/// Decision 5.7: an install path run must not drop a recorded allowlist entry.
fn check_allowlist_kept(input: &PlanInput, recorded: &RecordedIntake) -> Result<()> {
    let dropped: Vec<String> = recorded
        .repo_allowlist
        .iter()
        .filter(|entry| {
            !input
                .repos
                .iter()
                .any(|repo| repo.eq_ignore_ascii_case(entry))
        })
        .cloned()
        .collect();
    if dropped.is_empty() {
        return Ok(());
    }
    let mut repos = input.repos.clone();
    repos.extend(dropped.iter().cloned());
    Err(CliError::usage(format!(
        "the intake would replace the recorded allowlist and drop {}, which another agent may serve",
        repos_prose(&dropped)
    ))
    .with_fix(format!("rerun with --repo {}", repos.join(",")))
    .into())
}

/// Decision 5.5: a binding's effective label is its own label or the install
/// label. Another agent may not hold the requested effective label on a
/// repository, and this agent's own binding there must already carry it.
fn check_bindings(input: &PlanInput) -> Result<()> {
    check_agent_bindings(
        "cluster",
        &input.agent,
        input.label.as_deref(),
        input.recorded.as_ref().map(|r| r.install_label.as_str()),
        &input.repos,
        &input.bindings,
    )
}

/// [`check_bindings`] on what the API of either tier lists. `tier` names the
/// command that removes a surface.
fn check_agent_bindings(
    tier: &str,
    agent: &str,
    label: Option<&str>,
    install: Option<&str>,
    repos: &[String],
    bindings: &[AgentBinding],
) -> Result<()> {
    let requested = label.or(install);
    for repo in repos {
        for binding in bindings
            .iter()
            .filter(|binding| binding.repo.eq_ignore_ascii_case(repo))
        {
            let held = binding.trigger_label.as_deref().or(install);
            let shown = |label: Option<&str>| label.unwrap_or("the install label").to_string();
            if binding.agent == agent {
                if held != requested {
                    return Err(CliError::usage(format!(
                        "agent {agent} already holds github={repo} under label {}, not {}; run `curie {tier} surfaces {agent} --remove github={repo}`, then rerun. An agent's only surface cannot be removed; in that case pass a new --agent",
                        shown(held),
                        shown(requested),
                    ))
                    .with_fix(format!(
                        "run curie {tier} surfaces {agent} --remove github={repo} and rerun"
                    ))
                    .into());
                }
            } else if held == requested {
                return Err(CliError::usage(format!(
                    "agent {} already serves {repo} under label {}; pass --label with a label no other agent uses on {repo}",
                    binding.agent,
                    shown(held)
                ))
                .with_fix("rerun with a distinct --label <LABEL>")
                .into());
            }
        }
    }
    Ok(())
}

/// The repositories this agent already holds a GitHub binding on. Run after
/// `check_bindings`, which refuses an own binding under another effective
/// label, so each of these already carries the requested one.
fn already_bound(input: &PlanInput) -> Vec<String> {
    input
        .repos
        .iter()
        .filter(|repo| {
            input.bindings.iter().any(|binding| {
                binding.agent == input.agent && binding.repo.eq_ignore_ascii_case(repo)
            })
        })
        .cloned()
        .collect()
}

/// The flags a register path rerun carries: an agent other than the default,
/// and whatever the operator passed.
fn rerun_flags(input: &PlanInput) -> Vec<String> {
    let mut flags = Vec::new();
    if input.agent != DEFAULT_AGENT {
        flags.extend(["--agent".to_string(), input.agent.clone()]);
    }
    if let Some(label) = &input.label {
        flags.extend(["--label".to_string(), label.clone()]);
    }
    if let Some(dir) = &input.plugin_dir {
        flags.extend(["--plugin-dir".to_string(), dir.display().to_string()]);
    }
    flags.extend(input.limit_flags.iter().cloned());
    flags
}

/// True when helm user values show a real model install (`fakeModel: false`).
pub fn release_has_real_model(values: &serde_json::Value) -> bool {
    values.pointer("/agentSandbox/runner/fakeModel") == Some(&serde_json::json!(false))
}

/// Where the install steps run and what `cluster up` installs.
pub(super) struct InstallTarget<'a> {
    pub explicit_context: Option<&'a str>,
    pub current_context: Option<&'a str>,
    pub kind_name: &'a str,
    pub cluster_provider: Option<ClusterProvider>,
    pub host_env: &'a HostClusterEnv,
    pub existing_kind_clusters: &'a [String],
    pub existing_k3d_clusters: &'a [String],
    pub namespace: &'a str,
    pub release: &'a str,
    pub model: &'a str,
    pub chart: &'a str,
    pub release_read: ReleaseRead,
    /// The add agent path never touches the cluster underneath the release.
    pub add_agent: bool,
}

/// The selected context and the kind and `cluster up` steps every forge's
/// quickstart runs ahead of its own.
pub(super) struct InstallSteps {
    pub context: String,
    /// Why `context` was selected. `--dry-run` prints this before any step.
    pub context_reason: String,
    pub kind_cluster: Option<String>,
    /// Set when no kube context was targeted and a local provider was selected.
    pub local_provider: Option<ClusterProvider>,
    pub actions: Vec<Action>,
    /// Whether the plan runs `cluster up`.
    pub cluster_up: ClusterUpStep,
}

pub(super) fn install_steps(target: &InstallTarget<'_>) -> InstallSteps {
    let untargeted = target.explicit_context.is_none() && target.current_context.is_none();
    let provider_choice = if !target.add_agent && untargeted {
        Some(resolve_cluster_provider(
            target.cluster_provider,
            target.host_env,
        ))
    } else {
        None
    };
    let local_provider = provider_choice.as_ref().map(|(provider, _)| *provider);
    let use_k3s = local_provider == Some(ClusterProvider::K3s);
    let use_k3d = local_provider == Some(ClusterProvider::K3d);
    let context = target
        .explicit_context
        .or(target.current_context)
        .map(str::to_string)
        .unwrap_or_else(|| {
            local_provider
                .unwrap_or(ClusterProvider::Kind)
                .context_name(target.kind_name)
        });
    // Kind is created only when nothing is targeted and kind is selected. A
    // kind context, including the one this command created on a previous run,
    // still gets gVisor off and the CoreDNS scale. A remote context does not.
    let kind_target =
        !target.add_agent && !use_k3s && !use_k3d && (untargeted || is_kind_context(&context));
    let k3d_target = !target.add_agent && (use_k3d || is_k3d_context(&context));
    let kind_cluster = kind_target.then(|| {
        if is_kind_context(&context) {
            context.trim_start_matches("kind-").to_string()
        } else {
            target.kind_name.to_string()
        }
    });
    let create_kind = untargeted
        && kind_cluster
            .as_ref()
            .is_some_and(|name| !target.existing_kind_clusters.iter().any(|c| c == name));
    let create_k3d = use_k3d
        && !target
            .existing_k3d_clusters
            .iter()
            .any(|c| c == target.kind_name);

    let mut actions = Vec::new();
    if use_k3s {
        if !target.host_env.k3s.already_installed {
            actions.push(Action::External {
                program: "sh".into(),
                args: vec!["-ec".into(), K3S_INSTALL_CMD.into()],
            });
        }
    } else if use_k3d {
        if create_k3d {
            actions.push(Action::External {
                program: "k3d".into(),
                args: k3d_create_args(target.kind_name),
            });
        }
    } else if let Some(name) = &kind_cluster {
        if create_kind {
            actions.push(Action::External {
                program: "kind".into(),
                args: vec![
                    "create".into(),
                    "cluster".into(),
                    "--name".into(),
                    name.clone(),
                ],
            });
        }
        actions.push(Action::External {
            program: "kubectl".into(),
            args: vec![
                "--context".into(),
                context.clone(),
                "-n".into(),
                "kube-system".into(),
                "scale".into(),
                "deployment/coredns".into(),
                "--replicas=1".into(),
            ],
        });
    }

    let mut up = vec![
        "cluster".into(),
        "up".into(),
        "--context".into(),
        context.clone(),
        "--namespace".into(),
        target.namespace.to_string(),
        "--release".into(),
        target.release.to_string(),
        "--model".into(),
        target.model.to_string(),
        "--chart".into(),
        target.chart.to_string(),
    ];
    // Quickstart is also how organisations stand up shared factory clusters, so
    // every install it runs keeps the console and Langfuse ClusterIP, reached
    // on demand with `curie cluster access`, which holds loopback
    // port-forwards only while it runs.
    up.push("--no-expose".into());
    if kind_target || use_k3s || k3d_target {
        up.push("--set".into());
        up.push(GVISOR_OFF_SET.into());
    }
    // ADR 0114 and ADR 0193 keep install-fact inference inside `cluster up`.
    // The skip stays here: quickstart does not invoke `cluster up` when the
    // release is already that chart and these values. An unread release
    // (`--dry-run`, #4626) keeps the action as the `otherwise` branch.
    let cluster_up = if target.add_agent {
        ClusterUpStep::NotPlanned
    } else {
        match target.release_read {
            ReleaseRead::AtTarget => ClusterUpStep::Skipped,
            ReleaseRead::NotAtTarget => ClusterUpStep::Run,
            ReleaseRead::Unread {
                recorded_model_kept,
            } => ClusterUpStep::UnlessAtTarget {
                recorded_model_kept,
            },
        }
    };
    if matches!(
        cluster_up,
        ClusterUpStep::Run | ClusterUpStep::UnlessAtTarget { .. }
    ) {
        actions.push(Action::Cluster { args: up });
    }
    let cluster_name = if use_k3d {
        target.kind_name
    } else {
        kind_cluster.as_deref().unwrap_or(&context)
    };
    let context_reason = context_reason(
        target.explicit_context,
        target.current_context,
        &context,
        if use_k3d { create_k3d } else { create_kind },
        cluster_name,
        provider_choice
            .as_ref()
            .map(|(provider, reason)| (*provider, reason.as_str())),
    );
    InstallSteps {
        context,
        context_reason,
        kind_cluster,
        local_provider,
        actions,
        cluster_up,
    }
}

pub fn quickstart_plan(input: &PlanInput) -> Result<Planned> {
    validate_repos(&input.repos)?;
    validate_agent_flags(&input.agent, input.label.as_deref())?;
    let finishing = match (&input.app_id, &input.private_key_file) {
        (None, None) => false,
        (Some(id), Some(path)) => {
            if id.is_empty() || !id.chars().all(|c| c.is_ascii_digit()) {
                return Err(CliError::usage(format!("--app-id {id:?} is not a number"))
                    .with_fix("pass the numeric App ID from the App's settings page")
                    .into());
            }
            if path.is_empty() {
                return Err(CliError::usage("--private-key-file is empty")
                    .with_fix("pass the .pem file downloaded from the App's settings page")
                    .into());
            }
            true
        }
        _ => {
            return Err(CliError::usage(
                "--app-id and --private-key-file go together; pass both or neither",
            )
            .with_fix("add the missing --app-id <ID> or --private-key-file <PATH>")
            .into());
        }
    };
    if input.kind_name.is_empty()
        || !input
            .kind_name
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '-')
    {
        return Err(CliError::usage(format!(
            "--kind-name {:?} is not a kind cluster name",
            input.kind_name
        ))
        .with_fix("pass a name of letters, digits, and hyphens, or omit --kind-name")
        .into());
    }
    if !input.interactive {
        if let Some(name) = unconfirmed_existing_context(
            input.explicit_context.as_deref(),
            input.current_context.as_deref(),
        ) {
            return Err(unconfirmed_context_error(name));
        }
    }
    let path = match (finishing, &input.recorded) {
        (true, _) => QuickstartPath::Install,
        (false, Some(_)) => QuickstartPath::AddAgent,
        (false, None) => QuickstartPath::Register,
    };
    // A recorded Jira or Linear tracker and binding serve every agent bound
    // to them, so on either path one that differs from this run is refused
    // before any mutation (#4620), and the entries are written only when the
    // release lacks one.
    let write_tracker = match &input.tracker {
        Some(tracker) => jira_cloud::check_recorded(tracker, &input.release)?,
        None => false,
    };
    // #4362 decision 5, in order, before any mutation.
    if let (QuickstartPath::AddAgent, Some(recorded)) = (path, &input.recorded) {
        refuse_install_flags(input.model_explicit, input.org.as_deref())?;
        check_recorded_allowlist(input, recorded)?;
    }
    // A Jira or Linear agent holds no GitHub surface, so the GitHub binding
    // rules do not apply to it.
    if input.tracker.is_none() {
        check_bindings(input)?;
    }
    if let (QuickstartPath::Install, Some(recorded)) = (path, &input.recorded) {
        check_allowlist_kept(input, recorded)?;
    }
    let add_agent = path == QuickstartPath::AddAgent;

    let InstallSteps {
        context,
        context_reason,
        kind_cluster,
        local_provider,
        mut actions,
        cluster_up,
    } = install_steps(&InstallTarget {
        explicit_context: input.explicit_context.as_deref(),
        current_context: input.current_context.as_deref(),
        kind_name: &input.kind_name,
        cluster_provider: input.cluster_provider,
        host_env: &input.host_env,
        existing_kind_clusters: &input.existing_kind_clusters,
        existing_k3d_clusters: &input.existing_k3d_clusters,
        namespace: &input.namespace,
        release: &input.release,
        model: &input.model,
        chart: &input.chart,
        release_read: input.release_read,
        add_agent,
    });

    let bundle = input.plugin_dir.clone();
    let deploy = Action::Deploy {
        context: context.clone(),
        namespace: input.namespace.clone(),
        release: input.release.clone(),
        repos: input.repos.clone(),
        deadline_seconds: input.execution_deadline_seconds,
        budget_usd: input.budget_usd,
        output_tokens: input.output_tokens,
        limit_flags: input.limit_flags.clone(),
        agent: input.agent.clone(),
        label: input.label.clone(),
        runner_image: bundle.as_ref().and(input.runner_image.clone()),
        bundle,
        // Empty when no release serves yet, so a fresh install still binds.
        bound: if input.tracker.is_some() {
            Vec::new()
        } else {
            already_bound(input)
        },
        tracker_binding: input.tracker.as_ref().map(TrackerPlan::surface),
        chart: input.chart_explicit.then(|| input.chart.clone()),
    };
    let tracker = input
        .tracker
        .as_ref()
        .filter(|_| write_tracker)
        .map(|tracker| Action::Tracker(Box::new(tracker.clone())));
    match path {
        QuickstartPath::Install => {
            actions.push(Action::Intake(Box::new(github::finish_intake_opts(
                input, &context,
            ))));
            // The intake writes the GitHub entries whole, so the tracker's
            // follow.
            actions.extend(tracker);
            // The intake creates the install label; an agent label is ours.
            if let Some(label) = &input.label {
                actions.push(Action::TriggerLabel {
                    label: label.clone(),
                    repos: input.repos.clone(),
                });
            }
            actions.push(Action::RunnerEnv {
                agent: input.agent.clone(),
            });
            actions.push(deploy);
        }
        QuickstartPath::AddAgent => {
            let install = input.recorded.as_ref().map(|r| r.install_label.clone());
            actions.extend(tracker);
            actions.push(Action::ForgeEgress {
                agent: input.agent.clone(),
            });
            if let Some(label) = input.label.clone().or(install) {
                actions.push(Action::TriggerLabel {
                    label,
                    repos: input.repos.clone(),
                });
            }
            actions.push(Action::RunnerEnv {
                agent: input.agent.clone(),
            });
            actions.push(deploy);
        }
        QuickstartPath::Register => {
            actions.push(Action::Register {
                org: input.org.clone(),
                repos: input.repos.clone(),
                context: context.clone(),
                namespace: input.namespace.clone(),
                release: input.release.clone(),
                model: input.model.clone(),
                rerun_flags: rerun_flags(input),
            });
        }
    }

    Ok(Planned {
        context,
        context_reason,
        kind_cluster,
        local_provider,
        credential: if add_agent {
            CredentialDecision::NotNeeded
        } else {
            credential_decision(
                input.credential_in_env,
                input.release_has_real_model,
                input.interactive,
            )
        },
        actions,
        cluster_up,
        path,
        agent: input.agent.clone(),
        release: input.release.clone(),
        namespace: input.namespace.clone(),
    })
}

/// The intake line's runner clause: the published layer, an operator bundle's
/// locked image, or the platform runner (#4362 decision 9.2).
fn intake_runner_clause(opts: &FactoryIntakeOpts) -> String {
    match &opts.runner_binding {
        Some(binding) if binding.image == github::PUBLISHED_RUNNER_PENDING => {
            "the same helm upgrade binds the dark factory runner image".to_string()
        }
        Some(binding) => format!(
            "the same helm upgrade binds runner image {} for {}",
            binding.image, binding.agent
        ),
        None => format!(
            "no runner image is bound, so {} runs the platform runner",
            opts.forge_egress.join(",")
        ),
    }
}

pub fn describe(planned: &Planned) -> Vec<String> {
    let add_agent = planned.path == QuickstartPath::AddAgent;
    let toolchain = if add_agent
        || planned
            .actions
            .iter()
            .any(|action| matches!(action, Action::Intake(_)))
    {
        crate::factory_toolchain::PLAN_NOTE
    } else {
        crate::factory_toolchain::SKIPPED_NOTE
    };
    let mut lines = vec![toolchain.into(), planned.context_reason.clone()];
    if add_agent {
        lines.push(format!(
            "add agent {} to the factory install on release {}: skip cluster up, App registration, and intake",
            planned.agent, planned.release
        ));
    }
    lines.push(credential_line(&planned.credential, planned.cluster_up));
    if planned.cluster_up == ClusterUpStep::Skipped {
        lines.push(SKIPPED_CLUSTER_UP_LINE.to_string());
    }
    for action in &planned.actions {
        match action {
            Action::External { .. } | Action::Cluster { .. } => {
                lines.extend(install_action_lines(
                    action,
                    planned.cluster_up,
                    &planned.release,
                    &planned.namespace,
                ));
            }
            Action::Register {
                org,
                repos,
                context,
                namespace,
                release,
                model,
                rerun_flags,
            } => {
                let org_note = org
                    .as_ref()
                    .map(|org| format!(" for organization {org}"))
                    .unwrap_or_default();
                lines.push(format!(
                    "print the GitHub App registration link{org_note} and the rerun steps for {}; apply no intake",
                    repos_prose(repos)
                ));
                let mut steps = registration_steps(&RerunTarget {
                    repos,
                    context,
                    namespace,
                    release,
                    model,
                    org: org.as_deref(),
                });
                github::carry_rerun_flags(&mut steps, rerun_flags);
                prefix_k3s_rerun_steps(&mut steps, planned.local_provider);
                lines.extend(steps);
            }
            Action::Intake(opts) => {
                let values = intake_values(opts);
                let intake = values
                    .pointer("/factory/intake")
                    .and_then(|v| v.as_str())
                    .unwrap_or("");
                lines.push(format!(
                    "configure factory intake factory.intake={intake} for {} with --app-id {} --private-key-file {} and no webhook secret; {}",
                    opts.repos.join(","),
                    opts.app_id.as_deref().unwrap_or(""),
                    opts.private_key_file
                        .as_ref()
                        .map(|p| p.display().to_string())
                        .unwrap_or_default(),
                    intake_runner_clause(opts)
                ));
            }
            Action::Tracker(tracker) => {
                lines.push(tracker_line(tracker));
            }
            Action::ForgeEgress { agent } => {
                lines.push(forge_egress_line(agent));
            }
            Action::RunnerEnv { agent } => {
                lines.push(format!(
                    "configure agentSandbox.runnerEnv.{agent}.CLAUDE_CODE_MAX_OUTPUT_TOKENS=16000 with helm upgrade --reuse-values unless the release already records that string; preserve sibling values"
                ));
            }
            Action::TriggerLabel { label, repos } => {
                lines.push(format!(
                    "create the trigger label {label} on {} where it is missing",
                    repos_prose(repos)
                ));
            }
            Action::Deploy {
                context,
                namespace,
                release,
                repos,
                deadline_seconds,
                budget_usd,
                output_tokens,
                limit_flags,
                agent,
                label,
                bundle,
                runner_image,
                bound,
                tracker_binding,
                chart,
            } => {
                lines.push(bundle_line(bundle.as_deref(), runner_image.as_deref()));
                lines.push(initial_agent_line(
                    agent,
                    &github::initial_binding(repos, tracker_binding.as_ref(), label.as_deref()),
                ));
                let dir = match bundle {
                    None => bundle_dir(namespace, release, agent),
                    Some(dir) => dir.clone(),
                };
                lines.extend(
                    agent_settings(
                        agent,
                        context,
                        namespace,
                        release,
                        *deadline_seconds,
                        *budget_usd,
                        *output_tokens,
                    )
                    .into_iter()
                    .map(|(args, _)| format!("curie {}", args.join(" "))),
                );
                lines.extend(kept_limits_line(limit_flags));
                for args in deploy_args(
                    context,
                    namespace,
                    release,
                    repos,
                    agent,
                    label.as_deref(),
                    &dir,
                    bound,
                    tracker_binding.as_ref(),
                    chart.as_deref(),
                ) {
                    lines.push(format!("curie {}", args.join(" ")));
                }
                for repo in bound {
                    lines.push(skip_bound_line(agent, repo));
                }
            }
        }
    }
    lines
}

fn initial_agent_line(agent: &str, binding: &ChannelBindingWrite) -> String {
    let label = match &binding.trigger_label {
        Some(label) => format!("label {label}"),
        None => "the tracker default label".to_string(),
    };
    format!(
        "create agent {agent} only if absent, with initial surface {}={} and {label}; preserve an existing agent",
        binding.kind, binding.address
    )
}

async fn ensure_factory_agent(
    common: &CommonOpts,
    agent: &str,
    binding: ChannelBindingWrite,
    repo_full_name: Option<&str>,
) -> Result<HeldAgent> {
    let env = |name: &str| std::env::var(name).ok().filter(|value| !value.is_empty());
    let (url, key, port_forward) = crate::commands::resolve_cluster_conn(
        env("CURIE_API_URL"),
        env("CURIE_API_KEY"),
        &common.namespace,
        &common.release,
        false,
    )
    .await?;
    let client = crate::api::ApiClient::new(&url, &key)?;
    let result = held_factory_agent(&client, agent, binding, repo_full_name).await;
    drop(port_forward);
    result
}

/// The agent named `agent`, created when it is missing, with its limits.
async fn held_factory_agent(
    client: &crate::api::ApiClient,
    agent: &str,
    binding: ChannelBindingWrite,
    repo_full_name: Option<&str>,
) -> Result<HeldAgent> {
    let agent = client
        .find_or_create_agent(agent, binding, repo_full_name)
        .await?;
    let budget = client.get_budget(&agent.id).await?;
    Ok(HeldAgent {
        agent,
        max_usd: budget.max_usd_per_day,
        max_output_tokens: budget.max_output_tokens_per_run,
    })
}

/// Every GitHub binding of `agents`.
fn github_bindings(agents: Vec<crate::api::Agent>) -> Vec<AgentBinding> {
    agents
        .into_iter()
        .flat_map(|agent| {
            let name = agent.name;
            agent
                .channels
                .into_iter()
                .filter(|binding| binding.kind == "github")
                .map(move |binding| AgentBinding {
                    agent: name.clone(),
                    repo: binding.address,
                    trigger_label: binding.trigger_label,
                })
        })
        .collect()
}

/// The agent a quickstart deploys to, with the limits it has now.
struct HeldAgent {
    agent: crate::api::Agent,
    max_usd: Option<f64>,
    max_output_tokens: Option<u64>,
}

/// The trigger label stored on the surface `agent` already holds on
/// `kind=address`: `None` when it holds no such surface, `Some(None)` when it
/// holds one that stores no label (the tracker label serves it). A rerun
/// without `--label` keeps such a surface as it is (#4620).
fn held_surface_label(
    agent: &crate::api::Agent,
    kind: &str,
    address: &str,
) -> Option<Option<String>> {
    agent
        .channels
        .iter()
        .find(|channel| channel.kind == kind && channel.address == address)
        .map(|channel| channel.trigger_label.clone())
}

/// The stored label of the surface a rerun keeps: `Some` only when no `--label`
/// was passed and `agent` already holds `kind=address`.
fn surface_to_keep(
    agent: &crate::api::Agent,
    kind: &str,
    address: &str,
    label: Option<&str>,
) -> Option<Option<String>> {
    match label {
        None => held_surface_label(agent, kind, address),
        Some(_) => None,
    }
}

/// The dry-run plan line for the surfaces step a label-less rerun skips.
fn keep_surface_plan_line(kind: &str, address: &str) -> String {
    format!("without --label, skip the {kind}={address} surfaces step when the agent already holds that surface, and keep its stored trigger label")
}

/// The progress note for a surface a rerun keeps instead of adding again.
fn kept_surface_line(agent: &str, kind: &str, address: &str) -> String {
    format!("keeping the {kind}={address} surface agent {agent} already holds, with its stored trigger label")
}

/// The plan line for enrolling `agent` for forge egress.
fn forge_egress_line(agent: &str) -> String {
    format!(
        "enroll {agent} for forge egress: helm upgrade --reset-then-reuse-values --set factory.sandboxEgress.{agent}=true unless the release already records it; the API does not roll"
    )
}

/// The plan line for the bundle a deploy ships: the published dark factory
/// when `bundle` is `None`, else the operator bundle as given.
fn bundle_line(bundle: Option<&Path>, runner_image: Option<&str>) -> String {
    match (bundle, runner_image) {
        (None, _) => format!(
            "render the dark factory and deploy the published {} image",
            crate::examples::DARK_FACTORY_RUNNER_REPOSITORY
        ),
        (Some(dir), Some(image)) => format!(
            "deploy the operator bundle {} as given with its locked runner image {image}",
            dir.display()
        ),
        (Some(dir), None) => format!(
            "deploy the operator bundle {} as given on the platform runner: it declares no runner layer",
            dir.display()
        ),
    }
}

/// The `cluster overrides`, `publication-policy` and `budget` argvs that
/// precede a bundle upload, each with its progress step.
fn agent_settings(
    agent: &str,
    context: &str,
    namespace: &str,
    release: &str,
    deadline_seconds: u32,
    budget_usd: f64,
    output_tokens: u64,
) -> Vec<(Vec<String>, &'static str)> {
    let settings: [(&str, Vec<String>, &str); 3] = [
        (
            "overrides",
            vec!["--execution-deadline".into(), deadline_seconds.to_string()],
            "Setting execution deadline",
        ),
        (
            "publication-policy",
            vec!["--policy".into(), "auto".into()],
            "Setting publication policy",
        ),
        (
            "budget",
            vec![
                "--limit".into(),
                budget_display(budget_usd),
                "--output-tokens".into(),
                output_tokens.to_string(),
            ],
            "Setting factory budget",
        ),
    ];
    settings
        .into_iter()
        .map(|(verb, extra, step)| {
            (
                cluster_agent(verb, agent, context, namespace, release, &extra),
                step,
            )
        })
        .collect()
}

/// The plan line for a release already at the target chart and values.
const SKIPPED_CLUSTER_UP_LINE: &str =
    "skip cluster up: the release is already at the target chart and values";

/// The plan line for the model credential decision. An unread release
/// (`--dry-run`, #4626) may record a real model, so a prompt or a refusal is
/// stated as conditional on it.
fn credential_line(decision: &CredentialDecision, cluster_up: ClusterUpStep) -> String {
    let clause = credential_decision_clause(decision);
    match (cluster_up, decision) {
        (
            ClusterUpStep::UnlessAtTarget { .. },
            CredentialDecision::PromptOnce | CredentialDecision::RefuseNonInteractive,
        ) => format!(
            "model credential: if the release records a real model, keep it (no prompt); otherwise {clause}"
        ),
        _ => format!("model credential: {clause}"),
    }
}

/// The clause after `model credential: ` for a credential decision.
fn credential_decision_clause(decision: &CredentialDecision) -> &'static str {
    match decision {
        CredentialDecision::UseEnv => "use CURIE_CREDENTIALS (no prompt)",
        CredentialDecision::PreserveRecorded => {
            "keep the real model already recorded on the release (no prompt)"
        }
        CredentialDecision::PromptOnce => {
            "prompt once for an Anthropic API key (sk-ant-) or OpenRouter key (sk-or-) before cluster up"
        }
        CredentialDecision::RefuseNonInteractive => {
            "refuse because CURIE_CREDENTIALS is unset, the release has no real model, and stdin is not a terminal"
        }
        CredentialDecision::NotNeeded => {
            "not needed; the release keeps the model it records (no prompt)"
        }
    }
}

/// Index of the `--model` value in a quickstart `cluster up` argv.
fn cluster_up_model_index(args: &[String]) -> usize {
    args.iter()
        .position(|arg| arg == "--model")
        .expect("quickstart cluster up always specifies its model")
        + 1
}

/// The plan lines for the install steps: the skipped `cluster up` line when
/// the release is already at the target, then each install action.
fn install_plan_lines(
    cluster_up: ClusterUpStep,
    actions: &[Action],
    release: &str,
    namespace: &str,
) -> Vec<String> {
    let mut lines = Vec::new();
    if cluster_up == ClusterUpStep::Skipped {
        lines.push(SKIPPED_CLUSTER_UP_LINE.to_string());
    }
    lines.extend(
        actions
            .iter()
            .flat_map(|action| install_action_lines(action, cluster_up, release, namespace)),
    );
    lines
}

/// The plan lines for a kind, kubectl or `cluster up` step; empty for any
/// other action. Under an unread release (`--dry-run`, #4626) `cluster up` is
/// the `otherwise` branch of the decision a live run makes after reading
/// release `release` in namespace `namespace`.
fn install_action_lines(
    action: &Action,
    cluster_up: ClusterUpStep,
    release: &str,
    namespace: &str,
) -> Vec<String> {
    match action {
        Action::External { program, args } => vec![format!("{program} {}", args.join(" "))],
        Action::Cluster { args } => match cluster_up {
            ClusterUpStep::UnlessAtTarget {
                recorded_model_kept,
            } => {
                let keep = if recorded_model_kept {
                    " and keep the model the release records"
                } else {
                    ""
                };
                let mut lines = vec![
                    format!("release {release} in namespace {namespace} was not read under --dry-run; a live run reads it and decides whether cluster up runs"),
                    format!("if the release already runs the target chart and values: skip cluster up{keep}"),
                ];
                if recorded_model_kept {
                    let model = &args[cluster_up_model_index(args)];
                    lines.push(format!("if the release records a real model, cluster up keeps that model and its credential in place of --model {model}"));
                }
                lines.push(format!("otherwise: curie {}", args.join(" ")));
                lines
            }
            _ => vec![format!("curie {}", args.join(" "))],
        },
        _ => Vec::new(),
    }
}

/// Runs one kind, kubectl or `cluster up` step. `prompted_model` replaces the
/// `cluster up` model when the credential was prompted for.
/// Runs one install step. `mark` is the release write mark a `cluster up`
/// child records on its Helm write, so the caller adopts exactly that
/// write's revision.
async fn run_install_action(
    action: &Action,
    prompted_model: Option<&String>,
    mark: Option<&instance::ReleaseWriteMark>,
) -> Result<()> {
    match action {
        Action::External { program, args } => {
            let step = external_step_label(program, args);
            if program == "sh" && std::io::stdin().is_terminal() {
                run_interactive_program(program, args, step).await?;
            } else {
                run_program(program, args, step).await?;
            }
            if program == "sh" {
                ensure_k3s_kubeconfig_in_env();
            }
            Ok(())
        }
        Action::Cluster { args } => {
            // Prompted credentials become available only immediately before
            // this action. Resolve again so an omitted model follows that key.
            let mut args = args.clone();
            if let Some(model) = prompted_model {
                let model_index = cluster_up_model_index(&args);
                args[model_index] = model.clone();
            }
            run_self(&args, "Installing Curie", None, mark)
                .await
                .map(|_| ())
        }
        _ => Err(CliError::failure("not an install step").into()),
    }
}

/// The plan line for the tracker action.
pub fn tracker_line(plan: &TrackerPlan) -> String {
    format!(
        "Write the {} tracker and binding `{}` and Secret {}",
        plan.kind.product(),
        plan.binding_name,
        plan.secret_name
    )
}

/// The plan line for a repository whose binding is already in place.
pub fn skip_bound_line(agent: &str, repo: &str) -> String {
    format!("skip binding github={repo}: agent {agent} already holds it under the requested label")
}

pub fn plan_touches_forbidden_tool(lines: &[String]) -> Option<String> {
    for line in lines {
        let lower = line.to_ascii_lowercase();
        // Prose may say "Open the link". Flag a browser or gh invocation, not that sentence.
        if lower.starts_with("gh ")
            || lower.starts_with("xdg-open")
            || lower.contains(" xdg-open")
            || lower.contains(" gh ")
            || lower.contains("webbrowser")
        {
            return Some(line.clone());
        }
    }
    None
}

fn check_prerequisites(
    explicit_context: Option<&str>,
    current_context: Option<&str>,
    provider: Option<ClusterProvider>,
    k3s_already_installed: bool,
    mut on_path: impl FnMut(&str) -> bool,
) -> Result<()> {
    let mut required: Vec<(&str, &str)> = Vec::new();
    if explicit_context.is_none() && current_context.is_none() {
        match provider.unwrap_or(ClusterProvider::Kind) {
            ClusterProvider::Kind => {
                required.push(("docker", "https://docs.docker.com/get-docker/"));
                required.push((
                    "kind",
                    "https://kind.sigs.k8s.io/docs/user/quick-start/#installation",
                ));
            }
            ClusterProvider::K3d => {
                required.push(("docker", "https://docs.docker.com/get-docker/"));
                required.push(("k3d", "https://k3d.io/#installation"));
            }
            ClusterProvider::K3s => {
                if !k3s_already_installed {
                    required.push(("curl", "https://curl.se/download.html"));
                    required.push(("sh", "https://docs.k3s.io/quick-start"));
                }
            }
        }
    }
    required.push(("kubectl", "https://kubernetes.io/docs/tasks/tools/"));
    required.push(("helm", "https://helm.sh/docs/intro/install/"));
    let missing: Vec<String> = required
        .iter()
        .filter(|(tool, _)| !on_path(tool))
        .map(|(tool, url)| format!("{tool}: {url}"))
        .collect();
    if missing.is_empty() {
        return Ok(());
    }
    Err(CliError::failure(format!(
        "missing required tools on PATH: {}",
        missing.join("; ")
    ))
    .with_fix("install the listed tools using their official guides, add them to PATH, and rerun")
    .into())
}

/// True when `metadata` names `chart_version` and `values` already hold the
/// quickstart install: the requested model, a real model, and gVisor off on a
/// kind target.
pub fn quickstart_release_matches(
    chart_version: &str,
    metadata: &serde_json::Value,
    values: &serde_json::Value,
    model: &str,
    kind_target: bool,
) -> bool {
    let deployed = metadata
        .get("version")
        .and_then(|value| value.as_str())
        .filter(|version| !version.is_empty())
        .or_else(|| {
            metadata
                .get("chart")
                .and_then(|value| value.as_str())
                .and_then(|chart| chart.rsplit_once('-').map(|(_, version)| version))
        });
    if deployed != Some(chart_version) {
        return false;
    }
    let recorded_model = values
        .pointer("/agentSandbox/runner/model")
        .and_then(|value| value.as_str());
    let real_model =
        values.pointer("/agentSandbox/runner/fakeModel") == Some(&serde_json::json!(false));
    let gvisor_off = values
        .pointer("/security/gvisor/mode")
        .and_then(|value| value.as_str())
        == Some("off");
    recorded_model == Some(model) && real_model && (!kind_target || gvisor_off)
}

async fn capture_helm_json(cmd: &crate::ops::OpsCommand) -> Result<Option<serde_json::Value>> {
    let (ok, stdout, _) = crate::ops::run_capture(cmd).await?;
    if !ok {
        return Ok(None);
    }
    Ok(serde_json::from_str(&stdout).ok())
}

/// The revision a release is serving, with its user values and metadata.
pub(super) struct ReleaseSnapshot {
    pub values: serde_json::Value,
    pub metadata: serde_json::Value,
    pub revision: u32,
}

/// Values and metadata of the revision the release is serving. `None` when
/// helm has no `deployed` revision: a failed install can still carry the
/// target chart and values, and that must not count as installed (#3934).
async fn deployed_release_snapshot(common: &CommonOpts) -> Result<Option<ReleaseSnapshot>> {
    let Some(history) = capture_helm_json(&crate::ops::helm_history_cmd(common)).await? else {
        return Ok(None);
    };
    let revision = match crate::cluster_secrets::serving_revision(&history, &common.release) {
        Ok(revision) => revision,
        Err(_) => return Ok(None),
    };
    let values = capture_helm_json(&crate::cluster_secrets::helm_get_json(
        common, "values", false, revision,
    ))
    .await?;
    let metadata = capture_helm_json(&crate::cluster_secrets::helm_get_json(
        common, "metadata", false, revision,
    ))
    .await?;
    Ok(match (values, metadata) {
        (Some(values), Some(metadata)) => Some(ReleaseSnapshot {
            values,
            metadata,
            revision,
        }),
        _ => None,
    })
}

/// Reads the release for the planners (#4626). `add_agent` plans no cluster
/// up, so it reads nothing. A dry run does not read the release, so the plan
/// states the live skip decision as a condition; a live run with a target
/// reads it. `preserve_recorded_model` and `explicit_credential_absent` come
/// from one read of the credential environment by the caller.
async fn read_release(
    opts: &QuickstartOpts,
    targeted: Option<&str>,
    add_agent: bool,
    model: String,
    preserve_recorded_model: bool,
    explicit_credential_absent: bool,
) -> Result<(ReleaseRead, String)> {
    match targeted {
        Some(_) if opts.dry_run && !add_agent => Ok((
            ReleaseRead::Unread {
                recorded_model_kept: opts.model.is_none() && explicit_credential_absent,
            },
            model,
        )),
        Some(context) if !opts.dry_run && !add_agent => {
            let (at_target, model) = release_matches_quickstart_target(
                opts,
                &model,
                preserve_recorded_model,
                is_kind_context(context) || is_k3d_context(context),
            )
            .await?;
            Ok((
                if at_target {
                    ReleaseRead::AtTarget
                } else {
                    ReleaseRead::NotAtTarget
                },
                model,
            ))
        }
        _ => Ok((ReleaseRead::NotAtTarget, model)),
    }
}

async fn release_matches_quickstart_target(
    opts: &QuickstartOpts,
    model: &str,
    preserve_recorded_model: bool,
    kind_target: bool,
) -> Result<(bool, String)> {
    let common = CommonOpts {
        namespace: opts.namespace.clone(),
        release: opts.release.clone(),
        dry_run: false,
    };
    let chart_version = crate::ops::chart_version(&opts.chart).await?;
    let Some(ReleaseSnapshot {
        values, metadata, ..
    }) = deployed_release_snapshot(&common).await?
    else {
        return Ok((false, model.to_string()));
    };
    // With no local credential the release keeps its recorded key. Keep its
    // model too, so an Anthropic rerun cannot install an OpenRouter-only id.
    let model = if preserve_recorded_model {
        recorded_model(&values).unwrap_or(model)
    } else {
        model
    };
    let candidate_matches = match &opts.candidate {
        Some(candidate) => {
            let tag = format!("sha-{}", candidate.commit);
            CANDIDATE_TAG_KEYS.iter().all(|key| {
                let tag_matches = values
                    .pointer(&format!("/{}", key.replace('.', "/")))
                    .and_then(serde_json::Value::as_str)
                    == Some(tag.as_str());
                let digest_matches = match values.pointer(&format!(
                    "/{}/digest",
                    key.trim_end_matches(".tag").replace('.', "/")
                )) {
                    None => false,
                    Some(serde_json::Value::String(digest)) => {
                        digest.is_empty()
                            || (*key == "agentSandbox.runner.tag"
                                && crate::cluster_secrets::reference_digest(
                                    &candidate.runner.base_image,
                                ) == Some(digest.as_str()))
                    }
                    _ => false,
                };
                tag_matches && digest_matches
            })
        }
        None => true,
    };
    let matches = candidate_matches
        && quickstart_release_matches(&chart_version, &metadata, &values, model, kind_target);
    Ok((matches, model.to_string()))
}

/// Runs the quickstart for the selected forge: GitLab as both code host and
/// tracker, a Bitbucket code host with the Jira Cloud tracker, or GitHub with
/// a GitHub, Jira Cloud or Linear tracker composed into the GitHub flow. The
/// selection is checked again here so a caller that skipped
/// [`select_forge`] still cannot run the flow for a kind this build does not
/// install.
pub async fn quickstart(opts: QuickstartOpts) -> Result<QuickstartOutput> {
    if opts.local {
        return local::quickstart(opts).await;
    }
    select_forge(&opts.forge)?;
    if opts.context.is_none() && opts.cluster_provider.is_some() {
        refuse_ignored_cluster_provider(
            opts.cluster_provider,
            crate::kube_context::current_context_name().as_deref(),
            &opts.kind_name,
            std::env::var_os("KUBECONFIG").as_deref(),
        )?;
    }
    match opts.forge.code_host {
        CodeHostKind::Gitlab => gitlab::quickstart(opts).await,
        CodeHostKind::BitbucketCloud | CodeHostKind::BitbucketDc => {
            jira_bitbucket::quickstart(opts).await
        }
        CodeHostKind::Github => github::quickstart(opts).await,
    }
}

async fn release_model_recorded(opts: &QuickstartOpts) -> Result<bool> {
    let common = CommonOpts {
        namespace: opts.namespace.clone(),
        release: opts.release.clone(),
        dry_run: false,
    };
    // `Ok(None)` is helm reporting the release does not exist yet. Any other
    // failure stays an error so a rerun does not prompt as if no model was set.
    Ok(match crate::ops::fetch_release_values(&common).await? {
        Some(values) => release_has_real_model(&values),
        None => false,
    })
}

/// The key whose OpenRouter credit to check. An explicit key wins because
/// `cluster up` deploys it. The saved key counts only when the release records
/// no model; otherwise `cluster up` keeps the release's recorded key (#3848)
/// and the saved key's balance would belong to a different key.
pub fn credit_check_key(
    explicit: Option<String>,
    saved: Option<String>,
    release_has_real_model: bool,
) -> Option<String> {
    explicit.or(if release_has_real_model { None } else { saved })
}

/// The model base URL name the worker reads. Quickstart has no flag for it.
const MODEL_BASE_URL_ENV: &str = "CURIE_MODEL_BASE_URL";
/// Exact host the server treats as OpenRouter. A subdomain is a different host.
const OPENROUTER_HOST: &str = "openrouter.ai";
/// Where a release can record the model base URL. The chart has no
/// first-class field; operators set this name in extraEnv.
const RELEASE_MODEL_BASE_POINTERS: [&str; 2] =
    ["/worker/extraEnv", "/agentSandbox/runner/extraEnv"];

/// Explicit model base URLs quickstart could read, plus whether one was
/// named without a value it could read.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ModelEndpoints {
    pub urls: Vec<String>,
    /// A recorded name had no readable value, such as a valueFrom entry.
    /// That skips the probe for every key.
    pub unreadable: bool,
    /// Helm failed while reading the release. The recorded endpoint is then
    /// unknown. An OpenRouter key may still be probed; every other key is not.
    pub release_read_failed: bool,
}

/// The pre-deploy credit read, or a static reason it was not attempted.
/// The reason names no URL and no credential.
#[derive(Debug, PartialEq)]
pub enum QuickstartCredit {
    Balance(Option<f64>),
    NotChecked(&'static str),
}

/// Reads OpenRouter credit for a quickstart deploy, or reports why it did not.
///
/// A request is made only when `key` is not an Anthropic credential and every
/// explicit model base URL has host `openrouter.ai`, or when no base URL is
/// set and `key` starts with `sk-or-`. An Anthropic credential, including an
/// OAuth token, is never sent, whatever host is recorded. A name whose value
/// cannot be read skips every key. A failed release read skips every key that
/// is not `sk-or-`. `CURIE_OPENROUTER_API_URL` redirects an allowed request.
/// It is not a model endpoint, and it never authorizes a probe on its own.
/// Any other case returns [`QuickstartCredit::NotChecked`] and makes no request.
pub async fn read_quickstart_openrouter_credit(
    key: &str,
    endpoints: &ModelEndpoints,
) -> Result<QuickstartCredit> {
    if let Some(reason) = credit_skip_reason(key, endpoints) {
        return Ok(QuickstartCredit::NotChecked(reason));
    }
    Ok(QuickstartCredit::Balance(
        crate::openrouter_credit::remaining_credit_usd(key).await?,
    ))
}

fn credit_skip_reason(key: &str, endpoints: &ModelEndpoints) -> Option<&'static str> {
    // The runner refuses to forward an Anthropic credential, including an
    // OAuth token, to a third-party endpoint. An OpenRouter host does not
    // authorize sending that credential.
    if key.starts_with("sk-ant-") {
        return Some("the credential is for Anthropic");
    }
    if endpoints.unreadable {
        return Some("the model endpoint is set but its host could not be read");
    }
    // A failed release read hides the endpoint the install recorded. Only an
    // OpenRouter key may still be probed, and only by the rules below.
    if endpoints.release_read_failed && !key.starts_with("sk-or-") {
        return Some("the model endpoint is set but its host could not be read");
    }
    if endpoints.urls.is_empty() {
        if key.starts_with("sk-or-") {
            return None;
        }
        return Some("the model endpoint is not known to be OpenRouter");
    }
    for url in &endpoints.urls {
        match model_base_host(url) {
            Some(host) if host == OPENROUTER_HOST => {}
            Some(_) => return Some("the model endpoint is not OpenRouter"),
            None => return Some("the model endpoint is set but its host could not be read"),
        }
    }
    None
}

fn model_base_host(raw: &str) -> Option<String> {
    let host = reqwest::Url::parse(raw.trim())
        .ok()?
        .host_str()?
        .trim_end_matches('.')
        .to_ascii_lowercase();
    if host.is_empty() {
        None
    } else {
        Some(host)
    }
}

fn collect_release_model_bases(endpoints: &mut ModelEndpoints, values: &serde_json::Value) {
    for pointer in RELEASE_MODEL_BASE_POINTERS {
        let Some(entries) = values
            .pointer(pointer)
            .and_then(serde_json::Value::as_array)
        else {
            continue;
        };
        for entry in entries {
            if entry.get("name").and_then(serde_json::Value::as_str) != Some(MODEL_BASE_URL_ENV) {
                continue;
            }
            match entry.get("value").and_then(serde_json::Value::as_str) {
                Some(value) if !value.trim().is_empty() => {
                    endpoints.urls.push(value.trim().to_string());
                }
                _ => endpoints.unreadable = true,
            }
        }
    }
}

/// `CURIE_MODEL_BASE_URL` in this process, then the same name in the release
/// the deploy targets. A missing release contributes nothing. A failed release
/// read is recorded so the probe is skipped unless the key is `sk-or-`.
pub async fn deployment_model_endpoints(namespace: &str, release: &str) -> ModelEndpoints {
    let mut endpoints = ModelEndpoints::default();
    if let Ok(value) = std::env::var(MODEL_BASE_URL_ENV) {
        let trimmed = value.trim();
        if !trimmed.is_empty() {
            endpoints.urls.push(trimmed.to_string());
        }
    }
    let common = CommonOpts {
        namespace: namespace.to_string(),
        release: release.to_string(),
        dry_run: false,
    };
    match crate::ops::fetch_release_values(&common).await {
        Ok(Some(values)) => collect_release_model_bases(&mut endpoints, &values),
        Ok(None) => {}
        Err(_) => endpoints.release_read_failed = true,
    }
    endpoints
}

/// Warns before deploy when the model credential has less OpenRouter credit
/// than one factory run needs, because a reviewer refused for credit ends the
/// run (#3935). Never fails the command; returns the credit left when known.
///
/// The credential is sent only to OpenRouter, and only when the deployment
/// endpoint is OpenRouter and the credential is not an Anthropic key. A failed
/// release read skips the probe unless the key is an OpenRouter key. Every
/// other case prints why credit was not checked and makes no request.
async fn check_credit(opts: &QuickstartOpts, release_has_real_model: bool) -> Option<f64> {
    let ui = crate::ui::ui();
    let key = match credit_check_key(
        crate::ops::explicit_model_credential_env(),
        crate::ops::saved_model_credential(),
        release_has_real_model,
    ) {
        Some(key) => key,
        None if release_has_real_model => {
            ui.note("OpenRouter credit not checked: the deployed key is the one recorded in the cluster");
            return None;
        }
        None => {
            ui.note("OpenRouter credit not checked: no local model credential");
            return None;
        }
    };
    let endpoints = deployment_model_endpoints(&opts.namespace, &opts.release).await;
    match read_quickstart_openrouter_credit(&key, &endpoints).await {
        Ok(QuickstartCredit::NotChecked(reason)) => {
            ui.note(&format!("OpenRouter credit not checked: {reason}"));
            None
        }
        Ok(QuickstartCredit::Balance(Some(left))) => {
            if left < RUN_CREDIT_USD {
                ui.warn(&format!(
                    "OpenRouter credit left: {left:.2} USD, below the {} USD one factory run needs. The reviewers run {REVIEWER_MODEL}. Add credit at https://openrouter.ai/settings/credits before labelling an issue.",
                    budget_display(RUN_CREDIT_USD)
                ));
            }
            Some(left)
        }
        Ok(QuickstartCredit::Balance(None)) => {
            ui.note("OpenRouter credit not checked: the key has no limit and the account balance is not readable");
            None
        }
        Err(error) => {
            // The error is built without the key; the replace is a backstop.
            let reason = format!("{error:#}").replace(&key, "<key>");
            ui.note(&format!("OpenRouter credit not checked: {reason}"));
            None
        }
    }
}

fn budget_display(value: f64) -> String {
    if value.fract() == 0.0 {
        format!("{}", value as i64)
    } else {
        value.to_string()
    }
}

fn cluster_agent(
    verb: &str,
    agent: &str,
    context: &str,
    namespace: &str,
    release: &str,
    extra: &[String],
) -> Vec<String> {
    let mut args = vec![
        "cluster".into(),
        verb.into(),
        agent.into(),
        "--context".into(),
        context.into(),
        "--namespace".into(),
        namespace.into(),
        "--release".into(),
        release.into(),
    ];
    args.extend(extra.iter().cloned());
    args
}

fn ensure_credential(decision: &CredentialDecision) -> Result<()> {
    match decision {
        CredentialDecision::UseEnv => {
            let key = crate::ops::model_credential_env()?.unwrap_or_default();
            validate_model_credential(&key)?;
            Ok(())
        }
        CredentialDecision::PreserveRecorded | CredentialDecision::NotNeeded => Ok(()),
        CredentialDecision::PromptOnce => {
            if !std::io::stdin().is_terminal() {
                return Err(CliError::usage(
                    "model credential needed and stdin is not a terminal",
                )
                .with_fix(
                    "set CURIE_CREDENTIALS to an Anthropic API key starting with sk-ant- or an OpenRouter key starting with sk-or- and rerun",
                )
                .into());
            }
            eprint!("Anthropic or OpenRouter API key: ");
            let _ = std::io::stderr().flush();
            let key = rpassword::read_password().map_err(|err| {
                CliError::usage(format!("could not read the model credential: {err}"))
                    .with_fix("set CURIE_CREDENTIALS to an Anthropic API key starting with sk-ant- or an OpenRouter key starting with sk-or-")
            })?;
            let key = key.trim().to_string();
            validate_model_credential(&key)?;
            // The child `cluster up` reads this env. The value stays out of argv.
            std::env::set_var("CURIE_CREDENTIALS", key);
            Ok(())
        }
        CredentialDecision::RefuseNonInteractive => Err(CliError::usage(
            "model credential needed and stdin is not a terminal",
        )
        .with_fix("set CURIE_CREDENTIALS to an Anthropic API key starting with sk-ant- or an OpenRouter key starting with sk-or- and rerun")
        .into()),
    }
}

#[derive(Debug, Default)]
pub(super) struct LocalClusterPrep {
    pub existing_kind_clusters: Vec<String>,
    pub existing_k3d_clusters: Vec<String>,
}

/// Resolve which local cluster provider to use when no kubeconfig context is
/// targeted, prompt for confirmation on interactive runs (or refuse without
/// `--cluster-provider` when non-interactive), and list existing local
/// clusters for the selected provider.
pub(super) async fn prepare_local_cluster_provider(
    opts: &QuickstartOpts,
    current: Option<&str>,
    host_env: &HostClusterEnv,
    add_agent: bool,
    real_interactive: bool,
) -> Result<LocalClusterPrep> {
    if opts.context.is_some() || current.is_some() || add_agent {
        return Ok(LocalClusterPrep::default());
    }
    let (provider, reason) = resolve_cluster_provider(opts.cluster_provider, host_env);
    if !opts.dry_run && provider == ClusterProvider::K3s && !host_env.k3s.applicable {
        let mut msg = format!(
            "--cluster-provider k3s cannot be used on this host:\n  {}.",
            host_env.k3s.reason
        );
        if let Some(detail) = &host_env.k3s.detail {
            msg.push_str(&format!("\n  {detail}"));
        }
        return Err(CliError::usage(msg)
            .with_fix(
                "pass --cluster-provider k3d or --cluster-provider kind, or target an existing cluster with --context <name>",
            )
            .into());
    }
    if !opts.dry_run && (real_interactive || opts.cluster_provider.is_none()) {
        let cmd = provider.install_command_preview(&opts.kind_name, host_env.k3s.already_installed);
        confirm_cluster_provider(provider, &reason, &cmd, real_interactive)?;
    }
    match provider {
        ClusterProvider::Kind => {
            let existing_kind_clusters = match kind_clusters().await {
                Ok(clusters) => clusters,
                Err(err) if opts.dry_run => {
                    crate::ui::ui().note(&format!("kind was not queried: {err:#}"));
                    Vec::new()
                }
                Err(err) => return Err(err),
            };
            Ok(LocalClusterPrep {
                existing_kind_clusters,
                existing_k3d_clusters: Vec::new(),
            })
        }
        ClusterProvider::K3d => {
            let existing_k3d_clusters = match k3d_clusters().await {
                Ok(clusters) => clusters,
                Err(err) if opts.dry_run => {
                    crate::ui::ui().note(&format!("k3d was not queried: {err:#}"));
                    Vec::new()
                }
                Err(err) => return Err(err),
            };
            Ok(LocalClusterPrep {
                existing_kind_clusters: Vec::new(),
                existing_k3d_clusters,
            })
        }
        ClusterProvider::K3s => {
            if !opts.dry_run && host_env.k3s.already_installed {
                ensure_k3s_kubeconfig_in_env();
            }
            Ok(LocalClusterPrep::default())
        }
    }
}

async fn k3d_clusters() -> Result<Vec<String>> {
    require_on_path("k3d")?;
    let output = tokio::process::Command::new("k3d")
        .args(["cluster", "list", "--no-headers"])
        .output()
        .await
        .map_err(|err| CliError::failure(format!("k3d cluster list failed: {err}")))?;
    if !output.status.success() {
        return Err(CliError::failure(format!(
            "k3d cluster list failed: {}",
            String::from_utf8_lossy(&output.stderr).trim()
        ))
        .into());
    }
    Ok(String::from_utf8_lossy(&output.stdout)
        .lines()
        .filter_map(|line| line.split_whitespace().next())
        .filter(|name| !name.is_empty())
        .map(str::to_string)
        .collect())
}

async fn kind_clusters() -> Result<Vec<String>> {
    require_on_path("kind")?;
    let output = tokio::process::Command::new("kind")
        .args(["get", "clusters"])
        .output()
        .await
        .map_err(|err| CliError::failure(format!("kind get clusters failed: {err}")))?;
    if !output.status.success() {
        return Err(CliError::failure(format!(
            "kind get clusters failed: {}",
            String::from_utf8_lossy(&output.stderr).trim()
        ))
        .into());
    }
    Ok(String::from_utf8_lossy(&output.stdout)
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty())
        .map(str::to_string)
        .collect())
}

/// Runs this binary as a child. `fence` is the observation a GitHub intake
/// child fences its Secret writes and Helm upgrade on (#4620).
async fn run_self(
    args: &[String],
    step: &str,
    fence: Option<&Observation>,
    mark: Option<&instance::ReleaseWriteMark>,
) -> Result<serde_json::Value> {
    let program = std::env::current_exe().map_err(|err| {
        CliError::failure(format!("cannot locate the curie binary to continue: {err}"))
    })?;
    // Structured child results let intake cross the same process boundary as
    // the other steps. Plain captured diagnostics retain every inference while
    // parent plumbing controls whether the full child detail is shown.
    let mut args = args.to_vec();
    args.extend([
        "--json".into(),
        "--debug".into(),
        "--color".into(),
        "never".into(),
    ]);
    let output = run_command(&program, &args, step, fence, mark).await?;
    serde_json::from_slice(&output.stdout).map_err(|error| {
        step_error(
            &program,
            &args,
            step,
            CliError::failure(format!("child result was not JSON: {error}")).into(),
            None,
        )
    })
}

async fn run_program(program: &str, args: &[String], step: &str) -> Result<()> {
    require_on_path(program)?;
    run_command(Path::new(program), args, step, None, None).await?;
    Ok(())
}

/// Run an external command with inherited stdio on interactive terminals so
/// interactive prompts (such as `sudo` inside the k3s installer) remain visible.
async fn run_interactive_program(program: &str, args: &[String], step: &str) -> Result<()> {
    require_on_path(program)?;
    let ui = crate::ui::ui();
    ui.note(step);
    ui.plumbing(&format!("+ {program} {}", args.join(" ")));
    let status = tokio::process::Command::new(program)
        .args(args)
        .status()
        .await
        .map_err(|error| {
            step_error(
                Path::new(program),
                args,
                step,
                CliError::failure(format!("failed to start: {error}")).into(),
                None,
            )
        })?;
    if !status.success() {
        let detail = status
            .code()
            .map(|code| format!("exited with status {code}"))
            .unwrap_or_else(|| "terminated by signal".to_string());
        return Err(step_error(
            Path::new(program),
            args,
            step,
            CliError::failure(detail).into(),
            None,
        ));
    }
    Ok(())
}

fn step_error(
    program: &Path,
    args: &[String],
    step: &str,
    source: anyhow::Error,
    fix: Option<&str>,
) -> anyhow::Error {
    let paths = regex::Regex::new(r#"(^|[\s\"'`(])(?:/|~/)[^\s\"'`<>),;]+"#)
        .expect("static quickstart path redaction pattern");
    let redact = |text: &str| {
        let mut text = text.to_string();
        if program.is_absolute() {
            text = text.replace(&program.display().to_string(), "curie");
        }
        for pair in args.windows(2) {
            if pair[0] == "--chart" || pair[0] == "--plugin-dir" {
                text = text.replace(
                    &pair[1],
                    if pair[0] == "--chart" {
                        "<chart>"
                    } else {
                        "<bundle>"
                    },
                );
            }
        }
        paths
            .replace_all(&text, "$1<path>")
            .split_whitespace()
            .collect::<Vec<_>>()
            .join(" ")
    };
    let fix = redact(
        &fix.map(str::to_string)
            .unwrap_or_else(|| default_step_fix(step)),
    );
    let cause = redact(&source.to_string().replace("Error:", ""));
    let message = format!("{step} failed: {cause}");
    let source = crate::exit::with_json_payload(
        source.context(format!("{} {}", program.display(), args.join(" "))),
        serde_json::json!({ "error": message, "fix": fix }),
    );
    crate::exit::operator_context(source, message, Some(fix))
}

fn default_step_fix(step: &str) -> String {
    if step == "Creating kind cluster" {
        return "kind failed before Curie installation; on Apple Silicon, test the node image and follow https://github.com/curie-eng/curie/blob/main/docs/guides/factory-quickstart-reference.md#kind-node-startup-recovery, then rerun the original quickstart command with the recovered cluster's --context".into();
    }
    format!("rerun curie factory quickstart with --debug to inspect {step}; address the reported cause and rerun; completed steps are safe to repeat")
}

async fn run_command(
    program: &Path,
    args: &[String],
    step: &str,
    fence: Option<&Observation>,
    mark: Option<&instance::ReleaseWriteMark>,
) -> Result<Output> {
    let ui = crate::ui::ui();
    ui.note(step);
    ui.plumbing(&format!("+ {} {}", program.display(), args.join(" ")));
    let mut cmd = tokio::process::Command::new(program);
    cmd.args(args).stdout(Stdio::piped()).stderr(Stdio::piped());
    // Only the mark this run hands over names a child's release write.
    cmd.env_remove(crate::ops::QUICKSTART_RELEASE_WRITE_ENV);
    if let Some(mark) = mark {
        cmd.env(crate::ops::QUICKSTART_RELEASE_WRITE_ENV, mark.as_str());
    }
    if args.first().map(String::as_str) == Some("cluster")
        && args.get(1).map(String::as_str) == Some("factory")
    {
        // Poll quickstart has no webhook secret, just as its in-process plan.
        cmd.env_remove(crate::factory_intake::WEBHOOK_SECRET_ENV);
        // Only the observation this run hands over fences the intake child.
        cmd.env_remove(instance::INTAKE_FENCE_ENV);
        if let Some(fence) = fence {
            cmd.env(instance::INTAKE_FENCE_ENV, fence.intake_fence_json());
        }
    }
    if args.first().map(String::as_str) == Some("cluster")
        && args.get(1).map(String::as_str) == Some("up")
    {
        // The child is still `cluster up`. Quickstart does not grow `--adopt`;
        // this tells that child to name a remedy the quickstart command can use.
        cmd.env(crate::ops::QUICKSTART_NAMESPACE_HINT_ENV, "1");
    }
    let output = cmd.output().await.map_err(|error| {
        step_error(
            program,
            args,
            step,
            CliError::failure(format!("failed to start: {error}")).into(),
            None,
        )
    })?;
    let stderr = String::from_utf8_lossy(&output.stderr);
    let stdout = String::from_utf8_lossy(&output.stdout);
    for line in stderr.lines() {
        if line.starts_with("Kubernetes context:") {
            continue;
        }
        // ADR 0114 Decision 4 requires each detected inference to stay visible,
        // even when the wrapper hides the child's other successful output.
        if line.starts_with("inferred ") {
            ui.note(line);
        } else {
            ui.plumbing(line);
        }
    }
    for line in stdout.lines() {
        ui.plumbing(line);
    }
    if !output.status.success() {
        let json: Option<serde_json::Value> = serde_json::from_slice(&output.stdout).ok();
        let message = json
            .as_ref()
            .and_then(|value| value.get("error"))
            .and_then(|value| value.as_str());
        // Some children report only the process status in JSON. Their final
        // captured failure diagnostic carries the actual tool rejection.
        let diagnostic = stderr.lines().rev().find_map(|line| {
            line.split_once(" failed: ")
                .or_else(|| line.split_once("Error: "))
                .map(|(_, cause)| cause)
        });
        let message = match message {
            Some(message) if message.contains("exited nonzero") => {
                diagnostic.unwrap_or(message).to_string()
            }
            Some(message) => message.to_string(),
            None => diagnostic
                .map(str::to_string)
                .unwrap_or_else(|| format!("{}{}", stderr.trim(), stdout.trim())),
        };
        let class = match output.status.code() {
            Some(2) => crate::exit::ExitClass::Usage,
            Some(3) => crate::exit::ExitClass::Transient,
            Some(4) => crate::exit::ExitClass::Unsupported,
            _ => crate::exit::ExitClass::Failure,
        };
        let fix = json
            .as_ref()
            .and_then(|value| value.get("fix"))
            .and_then(|value| value.as_str());
        let source = CliError {
            message,
            fix: fix.map(str::to_string),
            class,
        }
        .into();
        return Err(step_error(program, args, step, source, fix));
    }
    Ok(output)
}

#[cfg(test)]
mod tests {
    use super::*;

    const KIND_CONTEXT: &str = "kind-curie-factory";
    const REMOTE_CONTEXT: &str = "remote-cluster";
    const ODD_CONTEXT: &str = "prod west; id";
    const TEST_CONTEXT: &str = "scratch-cluster";

    fn agent_holding(kind: &str, address: &str, label: Option<&str>) -> crate::api::Agent {
        serde_json::from_value(serde_json::json!({
            "id": "agent-1",
            "name": "acme-second",
            "memory": false,
            "channels": [{"kind": kind, "address": address, "trigger_label": label}],
        }))
        .unwrap()
    }

    #[test]
    fn a_label_less_rerun_keeps_a_held_labelled_surface() {
        let agent = agent_holding("gitlab", "grp/proj", Some("second-agent-only"));
        assert_eq!(
            surface_to_keep(&agent, "gitlab", "grp/proj", None),
            Some(Some("second-agent-only".to_string()))
        );
        let unlabelled = agent_holding("gitlab", "grp/proj", None);
        assert_eq!(
            surface_to_keep(&unlabelled, "gitlab", "grp/proj", None),
            Some(None)
        );
    }

    #[test]
    fn a_case_only_address_difference_is_not_a_held_surface() {
        let agent = agent_holding("gitlab", "grp/proj", Some("second-agent-only"));
        assert_eq!(surface_to_keep(&agent, "gitlab", "Grp/Proj", None), None);
        assert_eq!(surface_to_keep(&agent, "GitLab", "grp/proj", None), None);
    }

    #[test]
    fn an_explicit_label_or_a_missing_surface_still_adds() {
        let agent = agent_holding("gitlab", "grp/proj", Some("second-agent-only"));
        assert_eq!(
            surface_to_keep(&agent, "gitlab", "grp/proj", Some("second-agent-only")),
            None
        );
        assert_eq!(surface_to_keep(&agent, "gitlab", "grp/other", None), None);
        assert_eq!(surface_to_keep(&agent, "jira", "grp/proj", None), None);
    }

    fn base() -> PlanInput {
        PlanInput {
            repos: vec!["acme/widgets".to_string()],
            app_id: None,
            private_key_file: None,
            explicit_context: None,
            current_context: None,
            kind_name: DEFAULT_KIND_NAME.into(),
            cluster_provider: Some(ClusterProvider::Kind),
            host_env: HostClusterEnv::default(),
            existing_kind_clusters: Vec::new(),
            existing_k3d_clusters: Vec::new(),
            namespace: "curie".into(),
            release: "curie".into(),
            model: DEFAULT_MODEL.into(),
            org: None,
            execution_deadline_seconds: DEFAULT_DEADLINE_SECONDS,
            budget_usd: quickstart_budget(None, DEFAULT_MODEL),
            output_tokens: DEFAULT_OUTPUT_TOKENS_PER_RUN,
            limit_flags: Vec::new(),
            chart: "charts/curie".into(),
            credential_in_env: false,
            release_has_real_model: false,
            chart_explicit: false,
            interactive: true,
            release_read: ReleaseRead::NotAtTarget,
            agent: DEFAULT_AGENT.into(),
            label: None,
            plugin_dir: None,
            model_explicit: false,
            recorded: None,
            bindings: Vec::new(),
            runner_image: None,
            tracker: None,
        }
    }

    #[test]
    fn a_matching_release_skips_cluster_up_and_a_model_change_does_not() {
        let metadata = serde_json::json!({"version": "0.12.2", "chart": "curie-0.12.2"});
        let values = serde_json::json!({
            "security": {"gvisor": {"mode": "off"}},
            "agentSandbox": {"runner": {"model": DEFAULT_MODEL, "fakeModel": false}}
        });
        assert!(quickstart_release_matches(
            "0.12.2",
            &metadata,
            &values,
            DEFAULT_MODEL,
            true
        ));
        assert!(!quickstart_release_matches(
            "0.12.1",
            &metadata,
            &values,
            DEFAULT_MODEL,
            true
        ));
        assert!(!quickstart_release_matches(
            "0.12.2",
            &metadata,
            &values,
            "other/model",
            true
        ));
        let mut drifted = values.clone();
        drifted["security"]["gvisor"]["mode"] = serde_json::json!("auto");
        assert!(!quickstart_release_matches(
            "0.12.2",
            &metadata,
            &drifted,
            DEFAULT_MODEL,
            true
        ));
        assert!(quickstart_release_matches(
            "0.12.2",
            &metadata,
            &drifted,
            DEFAULT_MODEL,
            false
        ));
        let mut input = base();
        input.release_read = ReleaseRead::AtTarget;
        input.current_context = Some("kind-curie-factory".into());
        let lines = describe(&quickstart_plan(&input).unwrap());
        let text = lines.join("\n");
        assert!(text.contains("skip cluster up"), "{text}");
        assert!(!text.contains("curie cluster up"), "{text}");
    }

    #[test]
    fn all_prerequisites_present_accepts_both_cluster_paths() {
        for (explicit, current, provider, k3s_installed, expected) in [
            (
                None,
                None,
                Some(ClusterProvider::Kind),
                false,
                vec!["docker", "kind", "kubectl", "helm"],
            ),
            (
                None,
                None,
                Some(ClusterProvider::K3d),
                false,
                vec!["docker", "k3d", "kubectl", "helm"],
            ),
            (
                None,
                None,
                Some(ClusterProvider::K3s),
                false,
                vec!["curl", "sh", "kubectl", "helm"],
            ),
            (
                None,
                None,
                Some(ClusterProvider::K3s),
                true,
                vec!["kubectl", "helm"],
            ),
            (
                Some("acme-cluster"),
                None,
                None,
                false,
                vec!["kubectl", "helm"],
            ),
            (
                None,
                Some("acme-cluster"),
                None,
                false,
                vec!["kubectl", "helm"],
            ),
        ] {
            let mut checked = Vec::new();
            check_prerequisites(explicit, current, provider, k3s_installed, |tool| {
                checked.push(tool.to_string());
                true
            })
            .unwrap();
            assert_eq!(checked, expected);
        }
    }

    #[test]
    fn one_missing_prerequisite_names_the_tool_and_official_install_url() {
        for (explicit, current) in [
            (None, None),
            (Some("acme-cluster"), None),
            (None, Some("acme-cluster")),
        ] {
            let error = check_prerequisites(
                explicit,
                current,
                Some(ClusterProvider::Kind),
                false,
                |tool| tool != "helm",
            )
            .unwrap_err();
            let message = error.to_string();
            assert!(message.contains("helm"), "{message}");
            assert!(
                message.contains("https://helm.sh/docs/intro/install/"),
                "{message}"
            );
            assert!(!message.contains("docker"), "{message}");
            assert!(!message.contains("kind"), "{message}");
            assert!(!message.contains("kubectl"), "{message}");
        }
    }

    #[test]
    fn missing_kind_path_prerequisites_are_reported_together() {
        let error = check_prerequisites(None, None, Some(ClusterProvider::Kind), false, |tool| {
            tool == "helm"
        })
        .unwrap_err();
        let message = error.to_string();
        for expected in [
            "docker",
            "https://docs.docker.com/get-docker/",
            "kind",
            "https://kind.sigs.k8s.io/docs/user/quick-start/#installation",
            "kubectl",
            "https://kubernetes.io/docs/tasks/tools/",
        ] {
            assert!(message.contains(expected), "{message}");
        }
        assert!(!message.contains("https://helm.sh/"), "{message}");
    }

    #[test]
    fn missing_existing_context_prerequisites_are_reported_together() {
        for (explicit, current) in [(Some("acme-cluster"), None), (None, Some("acme-cluster"))] {
            let error = check_prerequisites(explicit, current, None, false, |_| false).unwrap_err();
            let message = error.to_string();
            for expected in [
                "kubectl",
                "https://kubernetes.io/docs/tasks/tools/",
                "helm",
                "https://helm.sh/docs/intro/install/",
            ] {
                assert!(message.contains(expected), "{message}");
            }
            assert!(!message.contains("docker"), "{message}");
            assert!(!message.contains("kind"), "{message}");
        }
    }

    #[test]
    fn targeted_contexts_accept_missing_docker_and_kind_including_kind_contexts() {
        for (explicit, current) in [
            (Some("acme-cluster"), None),
            (None, Some("acme-cluster")),
            (Some("kind-acme-cluster"), None),
            (None, Some("kind-acme-cluster")),
        ] {
            check_prerequisites(explicit, current, None, false, |tool| {
                matches!(tool, "kubectl" | "helm")
            })
            .unwrap();
        }
    }

    #[test]
    fn k3s_and_k3d_prerequisites_do_not_require_kind() {
        check_prerequisites(None, None, Some(ClusterProvider::K3s), false, |tool| {
            matches!(tool, "curl" | "sh" | "kubectl" | "helm")
        })
        .unwrap();
        check_prerequisites(None, None, Some(ClusterProvider::K3s), true, |tool| {
            matches!(tool, "kubectl" | "helm")
        })
        .unwrap();
        check_prerequisites(None, None, Some(ClusterProvider::K3d), false, |tool| {
            matches!(tool, "docker" | "k3d" | "kubectl" | "helm")
        })
        .unwrap();
    }

    #[test]
    fn no_context_creates_kind_with_gvisor_off_and_stops_at_the_link() {
        let planned = quickstart_plan(&base()).unwrap();
        let lines = describe(&planned);
        let text = lines.join("\n");
        assert!(
            text.contains("kind create cluster --name curie-factory"),
            "{text}"
        );
        assert!(
            text.contains("scale deployment/coredns --replicas=1"),
            "{text}"
        );
        assert!(
            text.contains(&format!("--context {KIND_CONTEXT}")),
            "{text}"
        );
        assert!(text.contains("--set security.gvisor.mode=off"), "{text}");
        assert!(text.contains("--model z-ai/glm-5.3-flash"), "{text}");
        assert!(
            text.contains("print the GitHub App registration link"),
            "{text}"
        );
        assert!(!text.contains("cluster deploy"), "{text}");
        assert!(plan_touches_forbidden_tool(&lines).is_none(), "{text}");
    }

    /// Quickstart keeps the console and Langfuse ClusterIP on every path: the
    /// kind path it creates, an existing kind cluster, and a targeted
    /// non-kind context. Only the kind paths also turn gVisor off.
    #[test]
    fn every_quickstart_path_installs_with_no_expose() {
        let text = describe(&quickstart_plan(&base()).unwrap()).join("\n");
        assert!(
            text.contains("--chart charts/curie --no-expose --set security.gvisor.mode=off"),
            "{text}"
        );
        let mut remote = base();
        remote.explicit_context = Some("remote-cluster".into());
        let text = describe(&quickstart_plan(&remote).unwrap()).join("\n");
        assert!(text.contains("--chart charts/curie --no-expose"), "{text}");
        assert!(!text.contains("security.gvisor.mode=off"), "{text}");
        let mut existing_kind = base();
        existing_kind.explicit_context = Some(KIND_CONTEXT.into());
        let text = describe(&quickstart_plan(&existing_kind).unwrap()).join("\n");
        assert!(
            text.contains("--chart charts/curie --no-expose --set security.gvisor.mode=off"),
            "{text}"
        );
    }

    /// The GitLab and Jira installs end in `AgentAdded`, not `Ready`, and they
    /// run the same `cluster up`, so they close with the access line too.
    #[test]
    fn an_agent_added_result_closes_with_the_access_hint() {
        let added = QuickstartOutput::AgentAdded {
            context: "remote-cluster".into(),
            agent: DEFAULT_AGENT.into(),
            repos: vec!["acme/widgets".into()],
            trigger_label: None,
            effective_label: "factory".into(),
            bundle: "published".into(),
            runner_image: None,
            deadline_seconds: DEFAULT_DEADLINE_SECONDS,
            budget_usd: DEFAULT_BUDGET_USD,
            output_tokens: DEFAULT_OUTPUT_TOKENS_PER_RUN,
            credit_remaining_usd: None,
        };
        let hint = added.console_access_hint("curie", "curie").unwrap();
        assert!(
            hint.contains(&format!(
                "`curie cluster access --context {REMOTE_CONTEXT}`"
            )),
            "{hint}"
        );
    }

    #[test]
    fn the_access_hint_names_the_context_on_every_context() {
        let hint = console_access_hint(KIND_CONTEXT, "curie", "curie");
        assert!(
            hint.contains(&format!("`curie cluster access --context {KIND_CONTEXT}`")),
            "{hint}"
        );
        let hint = console_access_hint(REMOTE_CONTEXT, "curie", "curie");
        assert!(
            hint.contains(&format!(
                "`curie cluster access --context {REMOTE_CONTEXT}`"
            )),
            "{hint}"
        );
        // A namespace or release that is not the default must be in the command,
        // or the command it prints addresses a different release.
        let hint = console_access_hint(KIND_CONTEXT, "factory", "acme");
        assert!(
            hint.contains(&format!(
                "`curie cluster access --context {KIND_CONTEXT} --namespace factory --release acme`"
            )),
            "{hint}"
        );
        // A context is any kubeconfig name, so the copy-paste command quotes it.
        let hint = console_access_hint(ODD_CONTEXT, "curie", "curie");
        let quoted = format!("'{ODD_CONTEXT}'");
        assert!(
            hint.contains(&format!("`curie cluster access --context {quoted}`")),
            "{hint}"
        );
    }

    #[test]
    fn an_existing_kind_cluster_is_not_created_again() {
        let mut input = base();
        input.existing_kind_clusters = vec!["curie-factory".into()];
        let text = describe(&quickstart_plan(&input).unwrap()).join("\n");
        assert!(!text.contains("kind create"), "{text}");
        assert!(text.contains("already exists"), "{text}");
        assert!(!text.contains("is created"), "{text}");
        assert!(
            text.contains("scale deployment/coredns --replicas=1"),
            "{text}"
        );
        assert!(text.contains("--set security.gvisor.mode=off"), "{text}");
    }

    #[test]
    fn an_explicit_context_skips_kind_and_does_not_force_gvisor_off() {
        let mut input = base();
        let context = "remote-cluster";
        input.explicit_context = Some(context.into());
        let text = describe(&quickstart_plan(&input).unwrap()).join("\n");
        assert!(!text.contains("kind "), "{text}");
        assert!(!text.contains("security.gvisor.mode=off"), "{text}");
        assert!(text.contains(&format!("--context {context}")), "{text}");
        assert!(text.contains("registration link"), "{text}");
    }

    #[test]
    fn a_current_context_skips_kind_the_same_way() {
        let mut input = base();
        input.current_context = Some(TEST_CONTEXT.into());
        let text = describe(&quickstart_plan(&input).unwrap()).join("\n");
        assert!(!text.contains("kind create"), "{text}");
        assert!(
            text.contains(&format!("--context {TEST_CONTEXT}")),
            "{text}"
        );
        assert!(text.contains("must confirm"), "{text}");
        assert!(!text.contains("security.gvisor.mode=off"), "{text}");
    }

    #[test]
    fn a_declined_context_confirmation_names_the_context_flag() {
        let context = "work-cluster";
        let err = context_confirmation_line(context, "n").unwrap_err();
        let shown = format!("{err:#}");
        assert!(shown.contains(&format!("--context {context}")), "{shown}");
        assert!(context_confirmation_line(context, "y").is_ok());
        assert!(context_confirmation_line(context, "yes").is_ok());
        assert!(context_confirmation_line(context, "").is_err());
    }

    #[test]
    fn an_existing_kind_context_requires_confirmation_without_explicit_flag() {
        assert_eq!(
            unconfirmed_existing_context(None, Some(KIND_CONTEXT)),
            Some(KIND_CONTEXT)
        );
        assert_eq!(
            unconfirmed_existing_context(Some(KIND_CONTEXT), Some(KIND_CONTEXT)),
            None
        );
        let mut input = base();
        input.current_context = Some(KIND_CONTEXT.into());
        let text = describe(&quickstart_plan(&input).unwrap()).join("\n");
        assert!(text.contains("must confirm"), "{text}");
    }

    #[test]
    fn k3s_availability_and_provider_resolution_cover_host_shapes() {
        let valid_mounts = "/dev/sda1 / ext4 rw,relatime 0 0\nproc /proc proc rw,nosuid 0 0\n";
        assert!(!has_malformed_proc_mounts(valid_mounts));
        let wsl_mounts = "C:\\134Program\\040Files\\134Docker\\134Docker\\134resources /Docker/host 9p rw,aname=drvfs;path=C:\\Program Files\\Docker\\Docker\\resources 0 0\n";
        assert!(has_malformed_proc_mounts(wsl_mounts));

        let linux_ready = k3s_availability_from(HostK3sProbe {
            is_linux: true,
            systemd_running: true,
            has_sudo: true,
            ..Default::default()
        });
        assert!(linux_ready.applicable);
        assert!(!linux_ready.already_installed);
        let env_ready = HostClusterEnv {
            k3s: linux_ready,
            has_k3d: true,
        };
        assert_eq!(
            resolve_cluster_provider(None, &env_ready).0,
            ClusterProvider::K3s
        );
        assert_eq!(
            resolve_cluster_provider(Some(ClusterProvider::Kind), &env_ready).0,
            ClusterProvider::Kind
        );
        assert_eq!(
            resolve_cluster_provider(Some(ClusterProvider::K3d), &env_ready).0,
            ClusterProvider::K3d
        );

        let existing_k3s = k3s_availability_from(HostK3sProbe {
            is_linux: true,
            has_k3s: true,
            systemd_running: true,
            ..Default::default()
        });
        assert!(existing_k3s.applicable);
        assert!(existing_k3s.already_installed);

        // Even if a broken k3s binary is on PATH, malformed /proc/mounts falls back.
        let wsl_malformed = k3s_availability_from(HostK3sProbe {
            is_linux: true,
            has_k3s: true,
            systemd_running: true,
            has_sudo: true,
            malformed_proc_mounts: malformed_proc_mount_entries(wsl_mounts),
            ..Default::default()
        });
        assert!(!wsl_malformed.applicable);
        assert!(wsl_malformed.reason.contains("/proc/mounts"));
        let detail = wsl_malformed.detail.as_deref().unwrap_or_default();
        assert!(
            detail.starts_with(
                "Example (7 fields): \"C:\\Program Files\\Docker\\Docker\\resources /Docker/host"
            ) && detail.ends_with('"')
                && !detail.contains("\\134")
                && !detail.contains("\\040"),
            "{detail}"
        );
        assert_eq!(
            resolve_cluster_provider(
                None,
                &HostClusterEnv {
                    k3s: wsl_malformed.clone(),
                    has_k3d: true,
                }
            )
            .0,
            ClusterProvider::K3d
        );
        assert_eq!(
            resolve_cluster_provider(
                None,
                &HostClusterEnv {
                    k3s: wsl_malformed,
                    has_k3d: false,
                }
            )
            .0,
            ClusterProvider::Kind
        );

        let macos = k3s_availability_from(HostK3sProbe {
            is_linux: false,
            has_k3s: true,
            has_sudo: true,
            ..Default::default()
        });
        assert!(!macos.applicable);
        assert_eq!(
            resolve_cluster_provider(
                None,
                &HostClusterEnv {
                    k3s: macos.clone(),
                    has_k3d: true,
                }
            )
            .0,
            ClusterProvider::K3d
        );
        assert_eq!(
            resolve_cluster_provider(
                None,
                &HostClusterEnv {
                    k3s: macos,
                    has_k3d: false,
                }
            )
            .0,
            ClusterProvider::Kind
        );

        let no_systemd = k3s_availability_from(HostK3sProbe {
            is_linux: true,
            has_k3s: true,
            is_root: true,
            has_sudo: true,
            ..Default::default()
        });
        assert!(!no_systemd.applicable);
        assert_eq!(
            resolve_cluster_provider(
                None,
                &HostClusterEnv {
                    k3s: no_systemd,
                    has_k3d: false,
                }
            )
            .0,
            ClusterProvider::Kind
        );

        let no_sudo = k3s_availability_from(HostK3sProbe {
            is_linux: true,
            systemd_running: true,
            ..Default::default()
        });
        assert!(!no_sudo.applicable);
        assert_eq!(
            resolve_cluster_provider(
                None,
                &HostClusterEnv {
                    k3s: no_sudo,
                    has_k3d: false,
                }
            )
            .0,
            ClusterProvider::Kind
        );
    }

    #[test]
    fn k3d_provider_targets_k3d_context_without_kind_or_coredns_scale() {
        let mut input = base();
        input.cluster_provider = Some(ClusterProvider::K3d);
        let planned = quickstart_plan(&input).unwrap();
        assert_eq!(planned.context, k3d_context_name(DEFAULT_KIND_NAME));
        assert!(planned.kind_cluster.is_none());
        assert_eq!(planned.local_provider, Some(ClusterProvider::K3d));
        let text = describe(&planned).join("\n");
        assert!(!text.contains("kind create"), "{text}");
        assert!(!text.contains("scale deployment/coredns"), "{text}");
        assert!(text.contains("k3d cluster create curie-factory"), "{text}");
        assert!(text.contains("--set security.gvisor.mode=off"), "{text}");
    }

    #[test]
    fn existing_k3d_cluster_is_reused_and_k3d_context_rerun_keeps_gvisor_off() {
        let mut reused = base();
        reused.cluster_provider = Some(ClusterProvider::K3d);
        reused.existing_k3d_clusters = vec![DEFAULT_KIND_NAME.into()];
        let planned = quickstart_plan(&reused).unwrap();
        let text = describe(&planned).join("\n");
        assert!(!text.contains("k3d cluster create"), "{text}");
        assert!(
            text.contains("k3d cluster curie-factory already exists"),
            "{text}"
        );
        assert!(text.contains("--set security.gvisor.mode=off"), "{text}");

        let mut rerun = base();
        rerun.explicit_context = Some(k3d_context_name(DEFAULT_KIND_NAME));
        let rerun_text = describe(&quickstart_plan(&rerun).unwrap()).join("\n");
        assert!(!rerun_text.contains("k3d cluster create"), "{rerun_text}");
        assert!(
            rerun_text.contains("--set security.gvisor.mode=off"),
            "{rerun_text}"
        );
    }

    #[test]
    fn provider_confirmation_accepts_yes_and_refuses_other_input() {
        let err = provider_confirmation_line(ClusterProvider::K3s, "n").unwrap_err();
        let shown = format!("{err:#}");
        assert!(shown.contains("--cluster-provider k3s"), "{shown}");
        assert!(provider_confirmation_line(ClusterProvider::K3s, "y").is_ok());
        assert!(provider_confirmation_line(ClusterProvider::Kind, "yes").is_ok());
        assert!(provider_confirmation_line(ClusterProvider::Kind, "").is_err());
    }

    #[test]
    fn k3s_provider_targets_default_context_without_kind_or_coredns_scale() {
        let mut input = base();
        input.cluster_provider = Some(ClusterProvider::K3s);
        let planned = quickstart_plan(&input).unwrap();
        assert_eq!(planned.context, DEFAULT_K3S_CONTEXT);
        assert!(planned.kind_cluster.is_none());
        assert_eq!(planned.local_provider, Some(ClusterProvider::K3s));
        let text = describe(&planned).join("\n");
        assert!(!text.contains("kind create"), "{text}");
        assert!(!text.contains("scale deployment/coredns"), "{text}");
        assert!(text.contains("--set security.gvisor.mode=off"), "{text}");
        assert!(text.contains("get.k3s.io"), "{text}");
    }

    #[test]
    fn k3s_kubeconfig_env_isolates_k3s_from_existing_default_context() {
        let _lock = crate::PROCESS_ENV_LOCK.blocking_lock();
        let dir = tempfile::tempdir().unwrap();
        let ambient = dir.path().join("kubeconfig");
        std::fs::write(
            &ambient,
            "apiVersion: v1\nkind: Config\ncontexts:\n- name: default\n  context:\n    cluster: real-cluster\n",
        )
        .unwrap();
        let k3s_doc = serde_json::json!({
            "current-context": "default",
            "contexts": [
                {"name": "default", "context": {"cluster": "k3s-cluster"}}
            ]
        });
        let ambient_doc: serde_json::Value =
            serde_norway::from_str(&std::fs::read_to_string(&ambient).unwrap()).unwrap();

        let prev_kubeconfig = std::env::var_os("KUBECONFIG");
        let prev_home = std::env::var_os("HOME");
        std::env::set_var("KUBECONFIG", &ambient);
        std::env::set_var("HOME", dir.path());

        ensure_k3s_kubeconfig_in_env();
        let resulting = std::env::var_os("KUBECONFIG").unwrap_or_default();

        match prev_kubeconfig {
            Some(v) => std::env::set_var("KUBECONFIG", v),
            None => std::env::remove_var("KUBECONFIG"),
        }
        match prev_home {
            Some(v) => std::env::set_var("HOME", v),
            None => std::env::remove_var("HOME"),
        }

        let paths: Vec<PathBuf> = std::env::split_paths(&resulting).collect();
        let docs: Vec<serde_json::Value> = paths
            .iter()
            .map(|p| {
                if p == Path::new(K3S_KUBECONFIG_PATH) {
                    k3s_doc.clone()
                } else {
                    ambient_doc.clone()
                }
            })
            .collect();
        let merged = crate::kube_context::merge_kubeconfigs(&docs);
        let target = crate::kube_context::select_target(&merged, Some(DEFAULT_K3S_CONTEXT))
            .unwrap()
            .unwrap();
        assert_eq!(
            target.cluster, "k3s-cluster",
            "k3s kubeconfig must resolve to k3s-cluster, not {}",
            target.cluster
        );
        assert_eq!(
            paths,
            vec![PathBuf::from(K3S_KUBECONFIG_PATH)],
            "k3s must isolate KUBECONFIG to {K3S_KUBECONFIG_PATH}, got {paths:?}"
        );
    }

    #[test]
    fn k3s_dry_run_rerun_names_k3s_kubeconfig() {
        let mut input = base();
        input.cluster_provider = Some(ClusterProvider::K3s);
        let planned = quickstart_plan(&input).unwrap();
        let lines = describe(&planned);
        let rerun = lines
            .iter()
            .find(|line| line.starts_with("Rerun:"))
            .unwrap();
        assert!(
            rerun.starts_with(&format!(
                "Rerun: KUBECONFIG={K3S_KUBECONFIG_PATH} curie factory quickstart "
            )),
            "expected dry-run rerun to prefix KUBECONFIG, got: {rerun}"
        );
    }

    #[test]
    fn k3s_console_access_hint_names_k3s_kubeconfig() {
        let _lock = crate::PROCESS_ENV_LOCK.blocking_lock();
        let prev = std::env::var_os("KUBECONFIG");
        let pin = crate::kube_context::pin_file_path(Path::new("/tmp"), 1000, DEFAULT_K3S_CONTEXT);
        let pinned = std::env::join_paths([&pin, Path::new(K3S_KUBECONFIG_PATH)]).unwrap();

        std::env::set_var("KUBECONFIG", K3S_KUBECONFIG_PATH);
        let raw_hint = console_access_hint(DEFAULT_K3S_CONTEXT, "curie", "curie");

        std::env::set_var("KUBECONFIG", &pinned);
        let pinned_hint = console_access_hint(DEFAULT_K3S_CONTEXT, "curie", "curie");

        match prev {
            Some(v) => std::env::set_var("KUBECONFIG", v),
            None => std::env::remove_var("KUBECONFIG"),
        }

        let expected = format!(
            "`KUBECONFIG={K3S_KUBECONFIG_PATH} curie cluster access --context {DEFAULT_K3S_CONTEXT}`"
        );
        assert!(raw_hint.contains(&expected), "{raw_hint}");
        assert!(pinned_hint.contains(&expected), "{pinned_hint}");
    }

    #[test]
    fn a_rerun_accepts_the_cluster_provider_that_made_the_current_context() {
        let k3s_file = std::ffi::OsStr::new(K3S_KUBECONFIG_PATH);
        let check = |provider, current, kubeconfig| {
            refuse_ignored_cluster_provider(Some(provider), current, DEFAULT_KIND_NAME, kubeconfig)
        };
        assert!(check(ClusterProvider::Kind, Some("kind-curie-factory"), None).is_ok());
        assert!(check(ClusterProvider::K3d, Some("k3d-curie-factory"), None).is_ok());
        assert!(check(ClusterProvider::K3s, Some("default"), Some(k3s_file)).is_ok());
        assert!(check(ClusterProvider::K3s, None, None).is_ok());
        assert!(check(ClusterProvider::K3s, Some("default"), None).is_err());
        assert!(check(ClusterProvider::K3s, Some("kind-curie-factory"), None).is_err());
    }

    #[test]
    fn a_kube_context_named_local_keeps_its_access_hint() {
        let added = QuickstartOutput::AgentAdded {
            context: "local".into(),
            agent: DEFAULT_AGENT.into(),
            repos: vec!["acme/widgets".into()],
            trigger_label: None,
            effective_label: "curie-factory".into(),
            bundle: "published".into(),
            runner_image: None,
            deadline_seconds: DEFAULT_DEADLINE_SECONDS,
            budget_usd: DEFAULT_BUDGET_USD,
            output_tokens: DEFAULT_OUTPUT_TOKENS_PER_RUN,
            credit_remaining_usd: None,
        };
        let hint = added.console_access_hint("curie", "curie");
        assert!(hint.is_some_and(|hint| hint.contains("cluster access")));
    }

    #[test]
    fn k3s_second_rerun_keeps_k3s_kubeconfig_prefix() {
        let _lock = crate::PROCESS_ENV_LOCK.blocking_lock();
        let prev = std::env::var_os("KUBECONFIG");
        std::env::set_var("KUBECONFIG", K3S_KUBECONFIG_PATH);

        let mut input = base();
        input.current_context = Some(DEFAULT_K3S_CONTEXT.into());
        input.cluster_provider = None;
        input.interactive = true;
        let planned = quickstart_plan(&input).unwrap();
        let lines = describe(&planned);

        match prev {
            Some(v) => std::env::set_var("KUBECONFIG", v),
            None => std::env::remove_var("KUBECONFIG"),
        }

        assert!(planned.local_provider.is_none());
        let rerun = lines
            .iter()
            .find(|line| line.starts_with("Rerun:"))
            .unwrap();
        assert!(
            rerun.starts_with(&format!(
                "Rerun: KUBECONFIG={K3S_KUBECONFIG_PATH} curie factory quickstart "
            )),
            "expected second rerun to keep KUBECONFIG prefix, got: {rerun}"
        );
    }

    #[test]
    fn the_second_run_enables_polling_and_deploys_the_published_image() {
        let mut input = base();
        input.app_id = Some("12345".into());
        input.private_key_file = Some("/keys/app.pem".into());
        input.explicit_context = Some("kind-curie-factory".into());
        input.credential_in_env = true;
        let planned = quickstart_plan(&input).unwrap();
        assert!(planned.actions.iter().any(|action| matches!(
            action,
            Action::Intake(opts) if opts.intake.as_deref() == Some("poll")
                && opts.webhook_secret.is_none()
                && opts.repos == vec!["acme/widgets".to_string()]
        )));
        let lines = describe(&planned);
        let text = lines.join("\n");
        assert!(text.contains("factory.intake=poll"), "{text}");
        assert!(text.contains("no webhook secret"), "{text}");
        assert!(
            text.contains("ghcr.io/curie-eng/curie-dark-factory-runner"),
            "{text}"
        );
        assert!(text.contains("--agent dark-factory"), "{text}");
        assert!(text.contains("--env prod"), "{text}");
        assert!(text.contains("--repo acme/widgets"), "{text}");
        assert!(text.contains("--add github=acme/widgets"), "{text}");
        assert!(text.contains("--execution-deadline 10800"), "{text}");
        assert!(text.contains("--policy auto"), "{text}");
        assert!(text.contains("--limit 1000"), "{text}");
        assert!(text.contains("use CURIE_CREDENTIALS (no prompt)"), "{text}");
        assert!(!text.contains("registration link"), "{text}");
        assert!(plan_touches_forbidden_tool(&lines).is_none(), "{text}");
    }

    #[test]
    fn registration_steps_name_the_rerun_and_no_browser_tool() {
        let steps = registration_steps(&RerunTarget {
            repos: &["acme/widgets".to_string()],
            context: "kind-curie-factory",
            namespace: "factory-ns",
            release: "factory",
            model: DEFAULT_MODEL,
            org: None,
        });
        let text = steps.join("\n");
        assert!(text.contains(&format!(
            "curie factory quickstart --repo acme/widgets --context {KIND_CONTEXT} --namespace factory-ns --release factory --app-id <APP_ID> --private-key-file <PATH.pem>"
        )));
        assert!(!text.contains("--model"));
        assert!(!text.to_ascii_lowercase().contains("gh "));
        assert!(!text.contains("webhook secret"));
        let url = crate::factory_app::registration_url(None, "curie-factory-abcdef12");
        assert!(url.contains("webhook_active=false"), "{url}");
    }

    #[test]
    fn the_printed_rerun_keeps_an_explicit_context() {
        let mut input = base();
        input.budget_usd = UNPRICED_MODEL_BUDGET_USD;
        let context = "remote-cluster";
        input.explicit_context = Some(context.into());
        input.namespace = "acme".into();
        input.release = "trial".into();
        let text = describe(&quickstart_plan(&input).unwrap()).join("\n");
        assert!(
            text.contains(&format!(
                "--repo acme/widgets --context {context} --namespace acme --release trial --app-id"
            )),
            "{text}"
        );
        let rerun = text
            .lines()
            .find(|line| line.starts_with("Rerun:"))
            .unwrap();
        assert!(!rerun.contains("--model"), "{rerun}");
        assert!(!text.contains("kind create"), "{text}");
        assert!(!rerun.contains("--budget"), "{rerun}");
        // A limit that was passed is carried even when it equals the default:
        // without it the rerun would keep what the agent has.
        input.limit_flags =
            limit_flags(Some(input.budget_usd), Some(DEFAULT_OUTPUT_TOKENS_PER_RUN));
        let text = describe(&quickstart_plan(&input).unwrap()).join("\n");
        assert!(
            text.contains(" --budget 1000 --output-tokens 500000 --app-id"),
            "{text}"
        );
    }

    #[test]
    fn a_recorded_model_is_not_prompted_again() {
        assert_eq!(
            credential_decision(false, true, true),
            CredentialDecision::PreserveRecorded
        );
        assert_eq!(
            credential_decision(true, false, true),
            CredentialDecision::UseEnv
        );
        assert_eq!(
            credential_decision(false, false, true),
            CredentialDecision::PromptOnce
        );
        assert_eq!(
            credential_decision(false, false, false),
            CredentialDecision::RefuseNonInteractive
        );
    }

    /// The agent SDK prices only Claude models, so every other model needs a
    /// ceiling its estimate doesn't reach in an ordinary run.
    #[test]
    fn the_session_ceiling_follows_the_model_unless_it_is_passed() {
        for model in [ANTHROPIC_DEFAULT_MODEL, "claude-opus-5-5", "sonnet", "opus"] {
            assert_eq!(
                quickstart_budget(None, model),
                DEFAULT_BUDGET_USD,
                "{model}"
            );
        }
        // With an OpenRouter key the GPT reviewers are overpriced, even when a
        // Claude model writes the code.
        for model in [
            DEFAULT_MODEL,
            "deepseek/deepseek-v4.1-flash-1214",
            "anthropic/claude-sonnet-5.6",
        ] {
            assert_eq!(
                quickstart_budget(None, model),
                UNPRICED_MODEL_BUDGET_USD,
                "{model}"
            );
        }
        for model in [ANTHROPIC_DEFAULT_MODEL, DEFAULT_MODEL] {
            assert_eq!(quickstart_budget(Some(20.0), model), 20.0, "{model}");
        }
    }

    fn held_agent_fixture(model: Option<&str>, max_usd: Option<f64>) -> HeldAgent {
        let agent = serde_json::from_value(serde_json::json!({
            "id": "agent-fixture", "name": "dark-factory", "channels": [],
            "memory": false, "model": model
        }))
        .unwrap();
        HeldAgent {
            agent,
            max_usd,
            max_output_tokens: None,
        }
    }

    #[test]
    fn a_rerun_keeps_an_output_allowance_somebody_set() {
        let mut held = held_agent_fixture(None, None);
        assert_eq!(
            deploy_output_tokens(None, &held),
            DEFAULT_OUTPUT_TOKENS_PER_RUN
        );
        // The 250000 every earlier quickstart wrote is not a choice.
        held.max_output_tokens = Some(250_000);
        assert_eq!(deploy_output_tokens(None, &held), 500_000);
        assert_eq!(deploy_output_tokens(Some(250_000), &held), 250_000);
        for chosen in [100_000, 249_999, 400_000, 800_000] {
            held.max_output_tokens = Some(chosen);
            assert_eq!(deploy_output_tokens(None, &held), chosen);
            assert_eq!(deploy_output_tokens(Some(300_000), &held), 300_000);
        }
    }

    #[test]
    fn a_rerun_keeps_a_ceiling_somebody_set_and_follows_the_agents_own_model() {
        let other = UNPRICED_MODEL_BUDGET_USD;
        // A new agent, or one that still has the 5 USD every quickstart wrote.
        for max_usd in [None, Some(5.0)] {
            let held = held_agent_fixture(None, max_usd);
            assert_eq!(deploy_budget(None, other, &held), other);
            assert_eq!(deploy_budget(None, DEFAULT_BUDGET_USD, &held), 25.0);
        }
        for chosen in [10.0, 25.0, 1000.0] {
            let held = held_agent_fixture(None, Some(chosen));
            assert_eq!(deploy_budget(None, other, &held), chosen);
        }
        assert_eq!(
            deploy_budget(Some(5.0), other, &held_agent_fixture(None, Some(10.0))),
            5.0
        );
        let claude = held_agent_fixture(Some(ANTHROPIC_DEFAULT_MODEL), None);
        assert_eq!(deploy_budget(None, other, &claude), DEFAULT_BUDGET_USD);
        let glm = held_agent_fixture(Some(DEFAULT_MODEL), None);
        assert_eq!(deploy_budget(None, DEFAULT_BUDGET_USD, &glm), other);
        assert_eq!(
            deploy_budget(
                Some(20.0),
                other,
                &held_agent_fixture(Some("sonnet"), Some(10.0))
            ),
            20.0
        );
    }

    #[test]
    fn factory_quickstart_accepts_direct_anthropic_and_openrouter_credentials() {
        // These are synthetic prefix shapes accepted by the runner's
        // sdk_auth.py, including the subscription OAuth shape it supports.
        for key in [
            "sk-or-PLACEHOLDER",
            "sk-ant-api03-PLACEHOLDER",
            "sk-ant-oat01-PLACEHOLDER",
        ] {
            assert!(validate_model_credential(key).is_ok());
        }
    }

    #[test]
    fn factory_quickstart_rejects_invalid_and_empty_credential_prefixes() {
        for key in ["", "sk-or-", "sk-ant-", "sk-ant", "invalid-credential"] {
            assert!(validate_model_credential(key).is_err());
        }
    }

    #[test]
    fn a_malformed_repo_or_half_an_app_pair_is_refused() {
        let mut input = base();
        input.repos = vec!["acme".to_string()];
        assert!(quickstart_plan(&input).is_err());
        input.repos = vec!["acme/widgets".to_string()];
        input.app_id = Some("12".into());
        assert!(quickstart_plan(&input).is_err());
        input.private_key_file = Some("/tmp/app.pem".into());
        input.app_id = Some("nope".into());
        assert!(quickstart_plan(&input).is_err());
    }

    #[test]
    fn real_model_detection_reads_fake_model_false_only() {
        assert!(release_has_real_model(
            &serde_json::json!({"agentSandbox": {"runner": {"fakeModel": false}}})
        ));
        assert!(!release_has_real_model(
            &serde_json::json!({"agentSandbox": {"runner": {"fakeModel": true}}})
        ));
        assert!(!release_has_real_model(&serde_json::json!({})));
    }

    fn multi_repo_input() -> PlanInput {
        let mut input = base();
        input.repos = vec!["a/x".to_string(), "b/y".to_string()];
        input.app_id = Some("12345".into());
        input.private_key_file = Some("/keys/app.pem".into());
        input.explicit_context = Some("kind-curie-factory".into());
        input.credential_in_env = true;
        input
    }

    #[test]
    fn quickstart_multi_repo_plan_intakes_both_deploys_first_and_binds_each() {
        let planned = quickstart_plan(&multi_repo_input()).unwrap();
        let both = vec!["a/x".to_string(), "b/y".to_string()];
        assert!(planned
            .actions
            .iter()
            .any(|action| matches!(action, Action::Intake(opts) if opts.repos == both)));
        assert!(planned
            .actions
            .iter()
            .any(|action| matches!(action, Action::Deploy { repos, .. } if *repos == both)));
        let lines = describe(&planned);
        let text = lines.join("\n");
        let deploy: Vec<&String> = lines
            .iter()
            .filter(|l| l.starts_with("curie cluster deploy "))
            .collect();
        assert_eq!(deploy.len(), 1, "{text}");
        assert!(
            deploy[0].ends_with("--env prod --repo a/x"),
            "{}",
            deploy[0]
        );
        assert!(!deploy[0].contains("b/y"), "{}", deploy[0]);
        let surfaces: Vec<&String> = lines
            .iter()
            .filter(|l| l.starts_with("curie cluster surfaces "))
            .collect();
        assert_eq!(surfaces.len(), 2, "{text}");
        assert!(surfaces[0].ends_with("--add github=a/x"), "{}", surfaces[0]);
        assert!(surfaces[1].ends_with("--add github=b/y"), "{}", surfaces[1]);
        assert!(
            text.contains("factory intake factory.intake=poll for a/x,b/y with"),
            "{text}"
        );
    }

    #[test]
    fn quickstart_multi_repo_single_repo_plan_is_unchanged() {
        let mut input = base();
        input.app_id = Some("12345".into());
        input.private_key_file = Some("/keys/app.pem".into());
        input.explicit_context = Some("kind-curie-factory".into());
        input.credential_in_env = true;
        let lines = describe(&quickstart_plan(&input).unwrap());
        let dir = bundle_dir("curie", "curie", DEFAULT_AGENT);
        // The complete ordered single-repository plan, retaining the stable deadline fix.
        let expected: Vec<String> = vec![
            crate::factory_toolchain::PLAN_NOTE.to_string(),
            format!("Kubernetes context: {KIND_CONTEXT} because --context was passed"),
            "model credential: use CURIE_CREDENTIALS (no prompt)".to_string(),
            format!("kubectl --context {KIND_CONTEXT} -n kube-system scale deployment/coredns --replicas=1"),
            format!("curie cluster up --context {KIND_CONTEXT} --namespace curie --release curie --model z-ai/glm-5.3-flash --chart charts/curie --no-expose --set security.gvisor.mode=off"),
            "configure factory intake factory.intake=poll for acme/widgets with --app-id 12345 --private-key-file /keys/app.pem and no webhook secret; the same helm upgrade binds the dark factory runner image".to_string(),
            "configure agentSandbox.runnerEnv.dark-factory.CLAUDE_CODE_MAX_OUTPUT_TOKENS=16000 with helm upgrade --reuse-values unless the release already records that string; preserve sibling values".to_string(),
            "render the dark factory and deploy the published ghcr.io/curie-eng/curie-dark-factory-runner image".to_string(),
            "create agent dark-factory only if absent, with initial surface github=acme/widgets and the tracker default label; preserve an existing agent".to_string(),
            format!("curie cluster overrides dark-factory --context {KIND_CONTEXT} --namespace curie --release curie --execution-deadline 10800"),
            format!("curie cluster publication-policy dark-factory --context {KIND_CONTEXT} --namespace curie --release curie --policy auto"),
            format!("curie cluster budget dark-factory --context {KIND_CONTEXT} --namespace curie --release curie --limit 1000 --output-tokens 500000"),
            "without --budget and --output-tokens, an agent that already exists keeps its USD limit, unless that is the old default 5, and its output token limit, unless that is the old default 250000".to_string(),
            format!("curie cluster deploy --context {KIND_CONTEXT} --namespace curie --release curie --plugin-dir {} --agent dark-factory --env prod --repo acme/widgets", dir.display()),
            format!("curie cluster surfaces dark-factory --context {KIND_CONTEXT} --namespace curie --release curie --add github=acme/widgets"),
        ];
        assert_eq!(lines, expected);
        let ready = QuickstartOutput::Ready {
            context: "kind-curie-factory".into(),
            repo: "acme/widgets".into(),
            intake: POLL_INTAKE.into(),
            app_id: "12345".into(),
            slug: "acme-factory".into(),
            mention: "@acme-factory".into(),
            mention_inferred: true,
            repos: vec!["acme/widgets".to_string()],
            label: "factory".into(),
            label_inferred: true,
            runner_image: Some("runner:dev".into()),
            agent: DEFAULT_AGENT.into(),
            trigger_label: None,
            effective_label: "factory".into(),
            deadline_seconds: DEFAULT_DEADLINE_SECONDS,
            budget_usd: DEFAULT_BUDGET_USD,
            output_tokens: DEFAULT_OUTPUT_TOKENS_PER_RUN,
            credit_remaining_usd: None,
        };
        assert!(
            ready.console_access_hint("curie", "curie").is_some_and(
                |hint| hint.contains("curie cluster access --context kind-curie-factory")
            )
        );
        let json = crate::ui::CliOutput::to_json(&ready);
        assert_eq!(json["repo"], "acme/widgets");
        assert_eq!(
            json["github_app"]["repos"],
            serde_json::json!(["acme/widgets"])
        );
        let steps = registration_steps(&RerunTarget {
            repos: &["acme/widgets".to_string()],
            context: "kind-curie-factory",
            namespace: "curie",
            release: "curie",
            model: DEFAULT_MODEL,
            org: None,
        });
        assert_eq!(
            steps[2],
            "Click Install App and install it on acme/widgets."
        );
        assert_eq!(
            steps[3],
            format!("Rerun: curie factory quickstart --repo acme/widgets --context {KIND_CONTEXT} --app-id <APP_ID> --private-key-file <PATH.pem>")
        );
    }

    #[test]
    fn quickstart_multi_repo_rejects_a_duplicate_and_an_invalid_entry() {
        let mut input = base();
        input.repos = vec!["a/x".to_string(), "A/X".to_string()];
        let err = quickstart_plan(&input).unwrap_err();
        let shown = format!("{err:#}");
        assert!(shown.contains("A/X"), "{shown}");
        input.repos = vec!["a/x".to_string(), "b/y".to_string(), "a/x".to_string()];
        let shown = format!("{:#}", quickstart_plan(&input).unwrap_err());
        assert!(shown.contains("a/x"), "{shown}");
        for bad in [
            vec!["a/x".to_string(), "bogus".to_string()],
            vec!["a/x".to_string(), String::new()],
            vec!["a/x".to_string(), "b/y/z".to_string()],
            Vec::new(),
        ] {
            input.repos = bad.clone();
            assert!(quickstart_plan(&input).is_err(), "{bad:?}");
        }
        // A trailing comma in `--repo a/x,` reaches the plan as an empty entry.
        input.repos = "a/x,".split(',').map(str::to_string).collect();
        assert!(quickstart_plan(&input).is_err());
        // Two distinct repositories still plan.
        input.repos = vec!["a/x".to_string(), "b/y".to_string()];
        assert!(quickstart_plan(&input).is_ok());
    }

    #[test]
    fn quickstart_multi_repo_intake_passes_one_repo_flag_per_entry() {
        let planned = quickstart_plan(&multi_repo_input()).unwrap();
        let intake = planned
            .actions
            .iter()
            .find_map(|action| match action {
                Action::Intake(opts) => Some(opts),
                _ => None,
            })
            .expect("intake action");
        let args = intake_args("kind-curie-factory", intake, "ghcr.io/x/runner:1");
        let repo_values: Vec<&str> = args
            .iter()
            .enumerate()
            .filter(|(_, a)| a.as_str() == "--repo")
            .map(|(i, _)| args[i + 1].as_str())
            .collect();
        assert_eq!(repo_values, ["a/x", "b/y"], "{args:?}");
        assert!(!args.iter().any(|a| a.contains(',')), "{args:?}");
        assert_eq!(&args[..2], ["cluster", "factory"]);
        let pos = |flag: &str| args.iter().position(|a| a == flag).unwrap();
        assert_eq!(args[pos("--context") + 1], "kind-curie-factory");
        assert_eq!(args[pos("--intake") + 1], "poll");
        assert_eq!(args[pos("--app-id") + 1], "12345");
        assert_eq!(args[pos("--private-key-file") + 1], "/keys/app.pem");
        assert_eq!(
            args[pos("--runner-image") + 1],
            "dark-factory=ghcr.io/x/runner:1"
        );
    }

    #[test]
    fn quickstart_multi_repo_deploy_binds_every_repository_and_deploys_the_first() {
        let repos = vec!["a/x".to_string(), "b/y".to_string()];
        let context = "ctx";
        let argvs = deploy_args(
            context,
            "ns",
            "rel",
            &repos,
            DEFAULT_AGENT,
            None,
            &bundle_dir("ns", "rel", DEFAULT_AGENT),
            &[],
            None,
            None,
        );
        assert_eq!(argvs.len(), 3, "{argvs:?}");
        assert_eq!(&argvs[0][..2], ["cluster", "deploy"]);
        let repo_flags: Vec<&str> = argvs[0]
            .iter()
            .enumerate()
            .filter(|(_, a)| a.as_str() == "--repo")
            .map(|(i, _)| argvs[0][i + 1].as_str())
            .collect();
        assert_eq!(repo_flags, ["a/x"], "{:?}", argvs[0]);
        assert_eq!(argvs[0].last().unwrap(), "a/x");
        assert!(argvs[0]
            .windows(2)
            .any(|w| w == ["--agent", "dark-factory"]));
        assert!(argvs[0].windows(2).any(|w| w == ["--env", "prod"]));
        let expected = |repo: &str| {
            cluster_agent(
                "surfaces",
                DEFAULT_AGENT,
                context,
                "ns",
                "rel",
                &["--add".to_string(), format!("github={repo}")],
            )
        };
        assert_eq!(argvs[1], expected("a/x"));
        assert_eq!(argvs[2], expected("b/y"));
        assert_eq!(
            argvs[1],
            [
                "cluster",
                "surfaces",
                "dark-factory",
                "--context",
                context,
                "--namespace",
                "ns",
                "--release",
                "rel",
                "--add",
                "github=a/x"
            ]
        );
        // One repository keeps one deploy and one surfaces argv.
        assert_eq!(
            deploy_args(
                context,
                "ns",
                "rel",
                &repos[..1],
                DEFAULT_AGENT,
                None,
                &bundle_dir("ns", "rel", DEFAULT_AGENT),
                &[],
                None,
                None,
            )
            .len(),
            2
        );
    }

    #[test]
    fn quickstart_multi_repo_registration_names_every_repository() {
        let repos = vec!["a/x".to_string(), "b/y".to_string()];
        let steps = registration_steps(&RerunTarget {
            repos: &repos,
            context: "kind-curie-factory",
            namespace: "curie",
            release: "curie",
            model: DEFAULT_MODEL,
            org: None,
        });
        let install = steps
            .iter()
            .find(|s| s.starts_with("Click Install App"))
            .unwrap();
        assert!(
            install.contains("a/x") && install.contains("b/y"),
            "{install}"
        );
        assert!(install.contains("a/x and b/y"), "{install}");
        let rerun = steps.iter().find(|s| s.starts_with("Rerun:")).unwrap();
        assert!(
            rerun.starts_with(&format!(
                "Rerun: curie factory quickstart --repo a/x,b/y --context {KIND_CONTEXT}"
            )),
            "{rerun}"
        );
        // The first pass (no App id) prints the same through describe().
        let mut input = base();
        input.repos = repos;
        let text = describe(&quickstart_plan(&input).unwrap()).join("\n");
        assert!(text.contains("--repo a/x,b/y --context"), "{text}");
        assert!(text.contains("a/x and b/y"), "{text}");
    }

    // #4397 AC 6: the egress-write helper shared by the per-forge modules. An
    // IP or CIDR passes through; a hostname resolves on this machine to one
    // host route per address, with the hostname recorded beside it.
    fn egress_json(entries: &[EgressEntry]) -> serde_json::Value {
        serde_json::to_value(entries).expect("egress entries serialize to chart values")
    }

    #[test]
    fn forge_egress_entries_resolves_a_hostname_to_host_routes_and_records_the_host() {
        let resolve = |host: &str| -> Result<Vec<std::net::IpAddr>> {
            assert_eq!(host, "git.internal.example");
            Ok(vec![
                "10.20.0.5".parse().unwrap(),
                "10.20.0.6".parse().unwrap(),
                "fd12:3456::7".parse().unwrap(),
            ])
        };
        let entries = forge_egress_entries("git.internal.example", &[8443, 22], resolve)
            .expect("a resolving hostname gives host routes");
        let ports = serde_json::json!([
            {"protocol": "TCP", "port": 8443},
            {"protocol": "TCP", "port": 22}
        ]);
        assert_eq!(
            egress_json(&entries),
            serde_json::json!([
                {"cidr": "10.20.0.5/32", "ports": ports, "host": "git.internal.example"},
                {"cidr": "10.20.0.6/32", "ports": ports, "host": "git.internal.example"},
                {"cidr": "fd12:3456::7/128", "ports": ports, "host": "git.internal.example"},
            ])
        );
    }

    #[test]
    fn forge_egress_entries_passes_an_ip_and_a_cidr_through() {
        let never = |host: &str| -> Result<Vec<std::net::IpAddr>> {
            panic!("an address must not be resolved, got {host}")
        };
        let ports = serde_json::json!([{"protocol": "TCP", "port": 443}]);
        for (target, cidr) in [
            ("10.20.0.5", "10.20.0.5/32"),
            ("192.168.40.0/24", "192.168.40.0/24"),
            ("2001:db8::9", "2001:db8::9/128"),
            ("2001:db8:1::/48", "2001:db8:1::/48"),
        ] {
            let entries = forge_egress_entries(target, &[443], never)
                .unwrap_or_else(|error| panic!("{target}: {error:#}"));
            assert_eq!(
                egress_json(&entries),
                serde_json::json!([{"cidr": cidr, "ports": ports}]),
                "{target} passes through with no host recorded"
            );
        }
    }

    #[test]
    fn forge_egress_entries_refuses_a_name_that_resolves_to_nothing() {
        let nothing = |_: &str| -> Result<Vec<std::net::IpAddr>> { Ok(Vec::new()) };
        let error = forge_egress_entries("gone.internal.example", &[443], nothing)
            .expect_err("a hostname with no address must be refused");
        assert!(
            format!("{error:#}").contains("gone.internal.example"),
            "the refusal names the hostname: {error:#}"
        );
        let failing =
            |_: &str| -> Result<Vec<std::net::IpAddr>> { Err(anyhow::anyhow!("NXDOMAIN")) };
        let error = forge_egress_entries("gone.internal.example", &[443], failing)
            .expect_err("a resolver failure must be refused");
        assert!(
            format!("{error:#}").contains("gone.internal.example"),
            "{error:#}"
        );
    }

    #[test]
    fn the_finishing_intake_enrolls_the_deployed_agent_for_forge_egress() {
        // The quickstart writes factory.sandboxEgress.<agent> for the agent it
        // deploys and no CIDR list: GitHub egress is the chart's built-in set.
        let mut input = base();
        input.app_id = Some("12345".into());
        input.private_key_file = Some("/keys/app.pem".into());
        input.explicit_context = Some("kind-curie-factory".into());
        let planned = quickstart_plan(&input).unwrap();
        let intake = planned
            .actions
            .iter()
            .find_map(|action| match action {
                Action::Intake(opts) => Some(opts),
                _ => None,
            })
            .expect("the finishing pass has an intake action");
        assert_eq!(intake.forge_egress, vec![DEFAULT_AGENT.to_string()]);
        let values = intake_values(intake);
        assert_eq!(
            values["factory"]["sandboxEgress"],
            serde_json::json!({ (DEFAULT_AGENT): true }),
            "{values}"
        );
        let args = intake_args("kind-curie-factory", intake, "ghcr.io/x/runner:1");
        let flag = args
            .iter()
            .position(|a| a == "--forge-egress")
            .unwrap_or_else(|| panic!("the intake subprocess must pass --forge-egress: {args:?}"));
        assert_eq!(args[flag + 1], DEFAULT_AGENT, "{args:?}");
        assert!(!args.iter().any(|a| a == "--github-api-egress"), "{args:?}");
    }

    // ---- #4362: a second agent through the quickstart ----

    fn recorded() -> RecordedIntake {
        RecordedIntake {
            app_id: "12345".into(),
            install_label: "curie-factory".into(),
            repo_allowlist: vec!["acme/widgets".into()],
            pem_secret: "factory-app".into(),
            pem_secret_key: "private-key.pem".into(),
        }
    }

    fn binding(agent: &str, repo: &str, label: Option<&str>) -> AgentBinding {
        AgentBinding {
            agent: agent.into(),
            repo: repo.into(),
            trigger_label: label.map(str::to_string),
        }
    }

    /// A release that records factory intake, no App flags: the add agent path.
    fn add_input() -> PlanInput {
        let mut input = base();
        input.explicit_context = Some(TEST_CONTEXT.into());
        input.namespace = "factory-ns".into();
        input.release = "factory".into();
        input.credential_in_env = true;
        input.agent = "dark-factory-fast".into();
        input.label = Some("curie-factory-fast".into());
        input.recorded = Some(recorded());
        input
    }

    fn plan_text(input: &PlanInput) -> String {
        describe(&quickstart_plan(input).unwrap()).join("\n")
    }

    fn refusal(input: &PlanInput) -> String {
        format!("{:#}", quickstart_plan(input).unwrap_err())
    }

    #[test]
    fn agent_add_path_plans_no_kind_coredns_cluster_up_registration_or_intake() {
        let mut input = add_input();
        input.plugin_dir = Some("/ops/fast-bundle".into());
        let planned = quickstart_plan(&input).unwrap();
        assert!(planned.kind_cluster.is_none());
        assert!(!planned.actions.iter().any(|action| matches!(
            action,
            Action::External { .. }
                | Action::Cluster { .. }
                | Action::Register { .. }
                | Action::Intake(_)
        )));
        let text = describe(&planned).join("\n");
        assert!(
            text.contains("add agent dark-factory-fast to the factory install on release factory: skip cluster up, App registration, and intake"),
            "{text}"
        );
        for banned in [
            "kind create",
            "coredns",
            "curie cluster up",
            "registration link",
            "factory.intake=",
        ] {
            assert!(!text.contains(banned), "{banned}: {text}");
        }
        let order: Vec<usize> = [
            "configure agentSandbox.runnerEnv.dark-factory-fast.CLAUDE_CODE_MAX_OUTPUT_TOKENS=16000",
            "cluster overrides dark-factory-fast",
            "cluster publication-policy dark-factory-fast",
            "cluster budget dark-factory-fast",
            "cluster deploy",
            "cluster surfaces dark-factory-fast",
        ]
        .iter()
        .map(|needle| {
            text.find(needle)
                .unwrap_or_else(|| panic!("{needle}: {text}"))
        })
        .collect();
        assert!(order.windows(2).all(|pair| pair[0] < pair[1]), "{text}");
        assert!(text.contains("--agent dark-factory-fast"), "{text}");
        assert!(text.contains("--plugin-dir /ops/fast-bundle"), "{text}");
        assert!(
            text.contains("--add github=acme/widgets --label curie-factory-fast"),
            "{text}"
        );
        // Liveness: the same input without recorded intake is the register path.
        let mut register = add_input();
        register.recorded = None;
        let planned = quickstart_plan(&register).unwrap();
        assert!(planned
            .actions
            .iter()
            .any(|action| matches!(action, Action::Register { .. })));
        // The add path also applies to the default agent name.
        let mut default = add_input();
        default.agent = DEFAULT_AGENT.into();
        default.label = None;
        let text = plan_text(&default);
        assert!(
            text.contains("add agent dark-factory to the factory install"),
            "{text}"
        );
    }

    #[test]
    fn agent_same_effective_label_on_another_agent_is_refused_naming_it() {
        let mut input = add_input();
        input.bindings = vec![binding(
            "dark-factory-fast",
            "acme/widgets",
            Some("curie-factory-fast"),
        )];
        input.agent = "dark-factory-dup".into();
        let error = refusal(&input);
        assert!(error.contains("dark-factory-fast"), "{error}");
        assert!(error.contains("--label"), "{error}");
        // Liveness: a different label on the same repository plans.
        input.label = Some("curie-factory-dup".into());
        quickstart_plan(&input).unwrap();
        // Liveness: the same label on another repository plans.
        input.label = Some("curie-factory-fast".into());
        input.bindings = vec![binding(
            "dark-factory-fast",
            "acme/other",
            Some("curie-factory-fast"),
        )];
        quickstart_plan(&input).unwrap();
    }

    #[test]
    fn agent_explicit_label_equal_to_install_label_beside_null_binding_is_refused() {
        let mut input = add_input();
        input.bindings = vec![binding("dark-factory", "acme/widgets", None)];
        input.label = Some("curie-factory".into());
        let error = refusal(&input);
        assert!(error.contains("dark-factory"), "{error}");
        // The omitted label is the install label too.
        input.label = None;
        let error = refusal(&input);
        assert!(error.contains("dark-factory"), "{error}");
        // Liveness: a distinct label beside the null binding plans.
        input.label = Some("curie-factory-fast".into());
        quickstart_plan(&input).unwrap();
    }

    #[test]
    fn agent_own_binding_same_label_plans() {
        let mut input = add_input();
        input.bindings = vec![binding(
            "dark-factory-fast",
            "acme/widgets",
            Some("curie-factory-fast"),
        )];
        let skip = skip_bound_line("dark-factory-fast", "acme/widgets");
        let text = plan_text(&input);
        assert!(!text.contains("--add github=acme/widgets"), "{text}");
        assert!(text.contains(&skip), "{text}");
        // An own null binding equals an explicit install label: the plan
        // still deploys and never POSTs the label the API would refuse.
        input.bindings = vec![binding("dark-factory-fast", "acme/widgets", None)];
        input.label = Some("curie-factory".into());
        let planned = quickstart_plan(&input).unwrap();
        let Some(Action::Deploy {
            context,
            namespace,
            release,
            repos,
            agent,
            label,
            bound,
            ..
        }) = planned
            .actions
            .iter()
            .find(|action| matches!(action, Action::Deploy { .. }))
        else {
            panic!("no deploy action: {:?}", planned.actions);
        };
        assert_eq!(bound, &["acme/widgets".to_string()]);
        let argvs = deploy_args(
            context,
            namespace,
            release,
            repos,
            agent,
            label.as_deref(),
            Path::new("/bundle"),
            bound,
            None,
            None,
        );
        assert_eq!(argvs.len(), 1, "{argvs:?}");
        assert_eq!(&argvs[0][..2], ["cluster", "deploy"]);
        let text = describe(&planned).join("\n");
        assert!(text.contains("cluster deploy"), "{text}");
        assert!(
            !text.contains("cluster surfaces dark-factory-fast"),
            "{text}"
        );
        assert!(text.contains(&skip), "{text}");
        input.label = None;
        let text = plan_text(&input);
        assert!(!text.contains("--add github=acme/widgets"), "{text}");
        assert!(text.contains(&skip), "{text}");
        // Liveness: only the held repository is skipped; a new one still binds.
        let mut wider = add_input();
        wider.repos = vec!["acme/widgets".into(), "acme/other".into()];
        wider.recorded.as_mut().unwrap().repo_allowlist = wider.repos.clone();
        wider.bindings = vec![binding(
            "dark-factory-fast",
            "acme/widgets",
            Some("curie-factory-fast"),
        )];
        let text = plan_text(&wider);
        assert!(!text.contains("--add github=acme/widgets"), "{text}");
        assert!(
            text.contains("--add github=acme/other --label curie-factory-fast"),
            "{text}"
        );
        assert!(text.contains(&skip), "{text}");
    }

    #[test]
    fn install_path_rerun_skips_the_binding_the_agent_already_holds() {
        let mut input = add_input();
        input.app_id = Some("12345".into());
        input.private_key_file = Some("/keys/app.pem".into());
        input.bindings = vec![binding("dark-factory-fast", "acme/widgets", None)];
        input.label = Some("curie-factory".into());
        let planned = quickstart_plan(&input).unwrap();
        assert_eq!(planned.path, QuickstartPath::Install);
        let skip = skip_bound_line("dark-factory-fast", "acme/widgets");
        let text = describe(&planned).join("\n");
        assert!(!text.contains("--add github=acme/widgets"), "{text}");
        assert!(text.contains(&skip), "{text}");
        // Liveness: a fresh install with no bindings still binds.
        input.bindings = Vec::new();
        let text = describe(&quickstart_plan(&input).unwrap()).join("\n");
        assert!(text.contains("--add github=acme/widgets"), "{text}");
        assert!(!text.contains(&skip), "{text}");
    }

    #[test]
    fn agent_own_binding_other_label_is_refused_naming_surfaces_remove() {
        let mut input = add_input();
        input.bindings = vec![binding(
            "dark-factory-fast",
            "acme/widgets",
            Some("old-label"),
        )];
        let error = refusal(&input);
        assert!(
            error.contains("curie cluster surfaces dark-factory-fast --remove github=acme/widgets"),
            "{error}"
        );
        // Null binding against a distinct requested label is the same refusal.
        input.bindings = vec![binding("dark-factory-fast", "acme/widgets", None)];
        let error = refusal(&input);
        assert!(error.contains("--remove github=acme/widgets"), "{error}");
        // Liveness: after the remove (no binding) it plans.
        input.bindings = Vec::new();
        quickstart_plan(&input).unwrap();
    }

    #[test]
    fn agent_repo_outside_recorded_allowlist_is_refused() {
        let mut input = add_input();
        input.repos = vec!["acme/widgets".into(), "acme/gadgets".into()];
        let error = refusal(&input);
        assert!(
            error.contains("curie cluster factory --repo acme/widgets,acme/gadgets"),
            "{error}"
        );
        // Liveness: an owner wildcard admits it.
        input.recorded.as_mut().unwrap().repo_allowlist = vec!["acme/*".into()];
        quickstart_plan(&input).unwrap();
    }

    #[test]
    fn agent_install_path_dropping_a_recorded_allowlist_entry_is_refused() {
        let mut input = add_input();
        input.app_id = Some("12345".into());
        input.private_key_file = Some("/keys/app.pem".into());
        input.recorded.as_mut().unwrap().repo_allowlist =
            vec!["acme/widgets".into(), "acme/gadgets".into()];
        let error = refusal(&input);
        assert!(error.contains("acme/gadgets"), "{error}");
        // Liveness: listing every recorded entry plans an intake.
        input.repos = vec!["acme/widgets".into(), "acme/gadgets".into()];
        let planned = quickstart_plan(&input).unwrap();
        assert!(planned
            .actions
            .iter()
            .any(|action| matches!(action, Action::Intake(_))));
    }

    #[test]
    fn agent_invalid_name_self_and_labels_are_refused() {
        let long = "a".repeat(41);
        for name in ["Bad_Name", "self", "", long.as_str(), "-lead"] {
            let mut input = add_input();
            input.agent = name.into();
            let error = refusal(&input);
            assert!(error.contains("agent"), "{name:?}: {error}");
        }
        let too_long = "l".repeat(51);
        for label in [
            "has space",
            "",
            too_long.as_str(),
            "curie-factory:x",
            "base:main",
            "repo:acme",
        ] {
            let mut input = add_input();
            input.label = Some(label.into());
            let error = refusal(&input);
            assert!(error.contains("--label"), "{label:?}: {error}");
        }
        // The name check runs on the register path as well.
        let mut input = base();
        input.agent = "self".into();
        assert!(quickstart_plan(&input).is_err());
        // Liveness: a valid 40 character name and a 50 character label plan.
        let mut input = add_input();
        input.agent = "a".repeat(40);
        input.label = Some("l".repeat(50));
        quickstart_plan(&input).unwrap();
    }

    #[test]
    fn agent_model_and_org_are_refused_on_add_path() {
        let mut input = add_input();
        input.model_explicit = true;
        let error = refusal(&input);
        assert!(error.contains("curie cluster up --model"), "{error}");
        let mut input = add_input();
        input.org = Some("acme".into());
        let error = refusal(&input);
        assert!(error.contains("curie cluster github-app"), "{error}");
        // Liveness: the register path still accepts both.
        let mut input = base();
        input.model_explicit = true;
        input.org = Some("acme".into());
        quickstart_plan(&input).unwrap();
    }

    #[test]
    fn agent_locked_runner_yields_runner_image_flag() {
        let mut input = base();
        input.app_id = Some("12345".into());
        input.private_key_file = Some("/keys/app.pem".into());
        input.explicit_context = Some("kind-curie-factory".into());
        input.agent = "dark-factory-fast".into();
        input.plugin_dir = Some("/ops/fast-bundle".into());
        input.runner_image = Some("registry.example/fast-runner@sha256:abc".into());
        let planned = quickstart_plan(&input).unwrap();
        let intake = planned
            .actions
            .iter()
            .find_map(|action| match action {
                Action::Intake(opts) => Some(opts),
                _ => None,
            })
            .expect("the install path has an intake");
        assert_eq!(intake.forge_egress, vec!["dark-factory-fast".to_string()]);
        assert_eq!(
            intake.runner_binding,
            Some(crate::factory_intake::RunnerImageBinding {
                agent: "dark-factory-fast".into(),
                image: "registry.example/fast-runner@sha256:abc".into(),
            })
        );
        let args = intake_args(
            "kind-curie-factory",
            intake,
            "registry.example/fast-runner@sha256:abc",
        );
        let flag = args.iter().position(|a| a == "--runner-image").unwrap();
        assert_eq!(
            args[flag + 1],
            "dark-factory-fast=registry.example/fast-runner@sha256:abc"
        );
        let text = describe(&planned).join("\n");
        assert!(
            text.contains("registry.example/fast-runner@sha256:abc"),
            "{text}"
        );
        // Liveness: a bundle with no runner passes no --runner-image and says
        // the platform runner serves the agent.
        input.runner_image = None;
        let planned = quickstart_plan(&input).unwrap();
        let intake = planned
            .actions
            .iter()
            .find_map(|action| match action {
                Action::Intake(opts) => Some(opts),
                _ => None,
            })
            .unwrap();
        assert!(intake.runner_binding.is_none());
        let text = describe(&planned).join("\n");
        assert!(text.contains("platform runner"), "{text}");
        assert!(!text.contains("curie-dark-factory-runner"), "{text}");
    }

    #[test]
    fn agent_bundle_without_runner_yields_platform_runner_line() {
        let mut input = add_input();
        input.plugin_dir = Some("/ops/fast-bundle".into());
        let text = plan_text(&input);
        assert!(text.contains("platform runner"), "{text}");
        assert!(!text.contains("--runner-image"), "{text}");
        // Liveness: a locked image names itself instead of the platform runner.
        input.runner_image = Some("registry.example/fast-runner@sha256:abc".into());
        let text = plan_text(&input);
        assert!(
            text.contains("registry.example/fast-runner@sha256:abc"),
            "{text}"
        );
        assert!(!text.contains("platform runner"), "{text}");
    }

    #[test]
    fn agent_bundle_dir_differs_per_agent_and_is_unchanged_for_default() {
        let default = bundle_dir("ns", "rel", DEFAULT_AGENT);
        let fast = bundle_dir("ns", "rel", "dark-factory-fast");
        assert_ne!(default, fast);
        assert_eq!(
            default,
            std::env::temp_dir()
                .join("curie-factory-quickstart-ns-rel")
                .join("dark-factory")
        );
        assert_eq!(fast.parent(), default.parent());
        assert_eq!(fast.file_name().unwrap(), "dark-factory-fast");
    }

    #[test]
    fn agent_register_rerun_line_carries_non_default_flags() {
        let mut input = base();
        input.explicit_context = Some("remote-cluster".into());
        input.agent = "dark-factory-fast".into();
        input.label = Some("curie-factory-fast".into());
        input.plugin_dir = Some("/ops/fast-bundle".into());
        let text = plan_text(&input);
        let rerun = text.lines().find(|l| l.starts_with("Rerun:")).unwrap();
        for flag in [
            "--agent dark-factory-fast",
            "--label curie-factory-fast",
            "--plugin-dir /ops/fast-bundle",
        ] {
            assert!(rerun.contains(flag), "{flag}: {rerun}");
        }
        // Liveness: defaults add none of the three flags.
        let mut input = base();
        input.explicit_context = Some("remote-cluster".into());
        let text = plan_text(&input);
        let rerun = text.lines().find(|l| l.starts_with("Rerun:")).unwrap();
        for flag in ["--agent", "--label", "--plugin-dir"] {
            assert!(!rerun.contains(flag), "{flag}: {rerun}");
        }
    }

    #[test]
    fn agent_add_path_binds_forge_egress_before_deploy() {
        let text = plan_text(&add_input());
        let egress = text
            .lines()
            .position(|l| l.contains("factory.sandboxEgress.dark-factory-fast"))
            .unwrap_or_else(|| panic!("no forge egress line: {text}"));
        let deploy = text
            .lines()
            .position(|l| l.contains("cluster deploy"))
            .unwrap();
        assert!(egress < deploy, "{text}");
        // The install path enrolls through the intake instead and plans no
        // separate bind.
        let mut input = base();
        input.app_id = Some("12345".into());
        input.private_key_file = Some("/keys/app.pem".into());
        input.explicit_context = Some("kind-curie-factory".into());
        let text = plan_text(&input);
        assert!(
            !text.contains("factory.sandboxEgress.dark-factory "),
            "{text}"
        );
    }

    #[test]
    fn agent_recorded_intake_reads_the_factory_block() {
        let values = serde_json::json!({
            "factory": {
                "enabled": true,
                "intake": "poll",
                "trackers": [{"kind": "github", "label": "curie-factory"}],
                "codeHosts": [{"kind": "github", "credential": {
                    "appId": "12345",
                    "existingSecret": "factory-app",
                    "existingSecretKey": "private-key.pem"
                }}]
            },
            "api": {"githubRepoAllowlist": ["acme/widgets"]}
        });
        assert_eq!(recorded_intake(&values), Some(recorded()));
        // Liveness: each missing piece is "not recorded".
        for pointer in [
            "/factory/enabled",
            "/factory/intake",
            "/factory/trackers/0/label",
            "/factory/codeHosts/0/credential/appId",
            "/factory/codeHosts/0/credential/existingSecret",
        ] {
            let mut broken = values.clone();
            let (parent, key) = pointer.rsplit_once('/').unwrap();
            let slot = broken.pointer_mut(parent).unwrap();
            if let Some(list) = slot.as_array_mut() {
                list.clear();
            } else {
                slot.as_object_mut().unwrap().remove(key);
            }
            assert_eq!(recorded_intake(&broken), None, "{pointer}");
        }
        // The removed api.* factory keys are not the record. Their names come
        // from the chart's guard file, the only place allowed to spell them.
        let mut api = serde_json::json!({
            "githubAppId": "12345",
            "githubAppExistingSecret": "factory-app"
        });
        let removed: Vec<&str> =
            include_str!("../../../charts/curie/files/legacy-factory-keys.yaml")
                .lines()
                .filter_map(|line| line.trim().strip_prefix("- api."))
                .collect();
        assert!(removed.len() >= 3, "{removed:?}");
        for key in removed {
            api[key] = serde_json::json!(true);
        }
        let legacy = serde_json::json!({ "api": api });
        assert_eq!(recorded_intake(&legacy), None);
    }

    /// #4939: the factory budget step carries the per-run output allowance
    /// beside the daily dollar limit, so `cluster budget` sets both. The
    /// default allowance is 500000 tokens; an operator value replaces it.
    #[test]
    fn agent_settings_budget_step_sets_dollar_limit_and_output_allowance() {
        assert_eq!(DEFAULT_OUTPUT_TOKENS_PER_RUN, 500_000);
        for (output_tokens, shown) in [
            (DEFAULT_OUTPUT_TOKENS_PER_RUN, "500000"),
            (400_000, "400000"),
        ] {
            let settings = agent_settings(
                "dark-factory",
                "kind-curie-factory",
                "curie",
                "curie",
                DEFAULT_DEADLINE_SECONDS,
                DEFAULT_BUDGET_USD,
                output_tokens,
            );
            let budget: Vec<&(Vec<String>, &str)> = settings
                .iter()
                .filter(|(_, step)| *step == "Setting factory budget")
                .collect();
            assert_eq!(budget.len(), 1, "{settings:?}");
            let argv = &budget[0].0;
            assert_eq!(argv[..3], ["cluster", "budget", "dark-factory"], "{argv:?}");
            let tail = &argv[argv.len() - 4..];
            assert_eq!(
                tail,
                ["--limit", "25", "--output-tokens", shown],
                "{argv:?}"
            );
            assert_eq!(
                argv.iter().filter(|arg| *arg == "--output-tokens").count(),
                1,
                "{argv:?}"
            );
        }
    }
}
